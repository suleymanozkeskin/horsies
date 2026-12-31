//! Races of two relays over the held calls of a caller's transaction.
//!
//! The commands of one transaction are applied in the order of their calls: a
//! relay that meets the oldest queued command of a transaction in the hands
//! of another relay leaves the whole transaction to that relay, and takes the
//! next transaction. The other relay is a session of the test that holds the
//! command row as the relay's lock statement does.
//!
//! A signal whose run does not exist reads the queues for the start of that
//! run. A start that another relay finishes between those reads is found by
//! the last read of the run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::support::{caller_signal, checkout_statement, signals_fixture, APPROVAL, DURABLE};
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::outbox::{
    ensure_app_outbox_schema, outbox_signal_in_tx, signal_in_caller_tx, start_in_caller_tx,
    AppOutbox,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::signals::{PreparedSignal, SignalDedup};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PreparedWorkflowStart, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};
use perennial_core_worker::worker::relay::{
    apply_outbox_row_to_perennial, fetch_app_outbox_page, relay_same_db_commands, AppOutboxRow,
    OutboxApplyOutcome, PassPosition, RelayPassReport,
};

/// The connections of the pool on the separate app database.
const APP_POOL_SIZE: u32 = 2;

/// The rows that the test reads from the outbox.
const OUTBOX_PAGE: usize = 10;

/// One held call of a caller's transaction on the Perennial database.
enum HeldCall<'a> {
    Start(&'a PreparedWorkflowStart),
    Signal(&'a PreparedSignal),
}

fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

/// A start of [`DURABLE`], with the id of its run.
fn prepared_start(h: &GraphTestHarness) -> PreparedWorkflowStart {
    let item = WorkflowStartItem::new(DURABLE, Some(1), h.workflow_class_id, b"{}".to_vec());
    prepare_workflow_start(&item, &Default::default()).expect("a valid start")
}

/// A signal to `run`, which the call did not find.
fn signal_to_a_run_not_found(h: &GraphTestHarness, run: Uuid) -> PreparedSignal {
    caller_signal(h, run, DURABLE, APPROVAL, SignalDedup::ByRequestId)
        .for_run_not_yet_located(h.workflow_class_id)
}

/// Holds `calls` in one caller's transaction, in their order, and commits it.
async fn hold_in_one_transaction(h: &GraphTestHarness, calls: &[HeldCall<'_>]) {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let log = StatementLog::Off;
    for call in calls {
        let held = match call {
            HeldCall::Start(start) => {
                start_in_caller_tx(&mut tx, log, main_database(), start, deadline).await
            }
            HeldCall::Signal(signal) => {
                signal_in_caller_tx(&mut tx, log, main_database(), None, signal, deadline).await
            }
        };
        let _call = held.expect("a held call");
    }
    tx.commit(deadline).await.expect("commit the caller");
}

/// Another relay that has locked the command `command_id` and has not ended
/// its transaction.
async fn relay_that_holds(h: &GraphTestHarness, command_id: Uuid) -> Holder {
    let relay = Holder::connect(h.db.url()).await;
    relay.begin().await;
    let locked = relay
        .query(
            "SELECT 1 FROM perennial.perennial_caller_commands WHERE command_id = $1 FOR UPDATE",
            &[&command_id],
        )
        .await;
    assert_eq!(locked.len(), 1, "the command {command_id} is held");
    relay
}

/// One relay pass, which must not wait for the other relay.
async fn relay_pass(h: &GraphTestHarness) -> RelayPassReport {
    let pass = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH);
    finishes_without_waiting("a relay pass", pass)
        .await
        .expect("a relay pass")
}

/// The queued commands, in the order of a pass.
async fn queued_commands(observer: &Client) -> Vec<Uuid> {
    ids(
        observer,
        "SELECT command_id FROM perennial.perennial_caller_commands \
         WHERE state = 1 ORDER BY queued_at, command_id",
    )
    .await
}

/// The request ids of the signals of the installation, in arrival order.
async fn arrived_signals(observer: &Client) -> Vec<Uuid> {
    ids(
        observer,
        "SELECT request_id FROM perennial.perennial_workflow_run_signals ORDER BY signal_seq",
    )
    .await
}

async fn ids(observer: &Client, sql: &str) -> Vec<Uuid> {
    observer
        .query(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn a_relay_leaves_a_transaction_to_the_relay_that_applies_its_start_and_takes_the_next_transaction(
) {
    let h = signals_fixture().await;
    let observer = h.db.connect().await;
    let start = prepared_start(&h);
    let signal = signal_to_a_run_not_found(&h, start.workflow_run_id);
    hold_in_one_transaction(&h, &[HeldCall::Start(&start), HeldCall::Signal(&signal)]).await;
    let of_the_next_transaction = prepared_start(&h);
    hold_in_one_transaction(&h, &[HeldCall::Start(&of_the_next_transaction)]).await;

    let first_relay = relay_that_holds(&h, start.workflow_run_id).await;
    let beside = relay_pass(&h).await;
    assert_eq!(
        queued_commands(&observer).await,
        [start.workflow_run_id, signal.request_id],
        "the signal stays queued behind the start that the other relay holds: {beside:?}"
    );
    assert_eq!((beside.applied, beside.refused.len()), (1, 0));
    assert!(
        beside.waiting_for_start.is_empty(),
        "the pass does not read the signal: {beside:?}"
    );

    first_relay.rollback().await;
    let after = relay_pass(&h).await;
    assert_eq!((after.applied, after.refused.len()), (2, 0), "{after:?}");
    assert_eq!(arrived_signals(&observer).await, [signal.request_id]);
    h.teardown().await;
}

#[tokio::test]
async fn two_signals_of_one_transaction_arrive_in_the_order_of_their_calls_beside_a_second_relay() {
    let h = signals_fixture().await;
    let observer = h.db.connect().await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let signal = || caller_signal(&h, run, DURABLE, APPROVAL, SignalDedup::ByRequestId);
    let (first, second) = (signal(), signal());
    hold_in_one_transaction(&h, &[HeldCall::Signal(&first), HeldCall::Signal(&second)]).await;

    let first_relay = relay_that_holds(&h, first.request_id).await;
    let beside = relay_pass(&h).await;
    assert_eq!(
        arrived_signals(&observer).await,
        Vec::<Uuid>::new(),
        "the second signal waits for the first, which the other relay holds: {beside:?}"
    );

    first_relay.rollback().await;
    let after = relay_pass(&h).await;
    assert_eq!((after.applied, after.refused.len()), (2, 0), "{after:?}");
    assert_eq!(
        arrived_signals(&observer).await,
        [first.request_id, second.request_id]
    );
    h.teardown().await;
}

/// Writes `signal` into `outbox` in a caller's transaction of its own, and
/// reads its row back, as a relay pass reads its page.
async fn outbox_row_of(
    app_pool: &CorePool,
    outbox: &AppOutbox,
    signal: &PreparedSignal,
) -> AppOutboxRow {
    let deadline = app_pool.caller_work_deadline();
    let mut conn = checkout_batch(app_pool, checkout_statement(), deadline)
        .await
        .expect("a connection on the app database");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let _call = outbox_signal_in_tx(&mut tx, StatementLog::Off, outbox, None, signal, deadline)
        .await
        .expect("the outbox signal");
    tx.commit(deadline).await.expect("commit the caller");
    drop(conn);
    let position = PassPosition::Start;
    let mut rows =
        fetch_app_outbox_page(app_pool, outbox, StatementLog::Off, position, OUTBOX_PAGE)
            .await
            .expect("read the outbox")
            .into_rows();
    assert_eq!(rows.len(), 1, "one signal is queued");
    rows.remove(0)
}

#[tokio::test]
async fn a_signal_finds_the_run_that_another_relay_started_after_its_first_read() {
    let h = signals_fixture().await;
    let observer = h.db.connect().await;
    let app_db = TestDatabase::create_empty().await;
    let app_observer = app_db.connect().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), APP_POOL_SIZE);
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse("orders").expect("a database name"),
    );
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let start = prepared_start(&h);
    let signal = signal_to_a_run_not_found(&h, start.workflow_run_id);
    let row = outbox_row_of(&app_pool, &outbox, &signal).await;

    // The relay did not find the run and waits for its read of the outbox.
    let gate = Holder::connect(app_db.url()).await;
    gate.begin().await;
    gate.batch("LOCK TABLE public.perennial_app_outbox IN ACCESS EXCLUSIVE MODE")
        .await;
    let log = StatementLog::Off;
    let source = (&app_pool, &outbox);
    let (applied, ()) = tokio::join!(
        apply_outbox_row_to_perennial(&h.pool, source, log, None, None, &row),
        async {
            let _relay = wait_until_blocked_by(&app_observer, gate.pid(), LockWait::Relation).await;
            let started = start_workflow(
                &h.pool,
                log,
                NoticeDrain::LeaveInOutbox,
                &start,
                StartMode::Fresh,
            )
            .await;
            assert!(started.is_ok(), "the start of the other relay: {started:?}");
            gate.rollback().await;
        }
    );
    assert_eq!(
        applied.expect("the apply of the signal"),
        OutboxApplyOutcome::Applied
    );
    assert_eq!(arrived_signals(&observer).await, [signal.request_id]);
    app_pool.close();
    app_db.drop().await;
    h.teardown().await;
}
