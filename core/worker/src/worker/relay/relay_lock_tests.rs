//! Live tests of the relay lock of a separate app database: two relays of one
//! outbox apply each row once, in queue order; a relay that meets the lock
//! held ends its pass without waiting; a holder that crashes releases the
//! lock at its transaction's end.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::{
    fetch_app_outbox_page, relay_app_outbox, PassPosition, RelayLockMeeting,
    CLAIM_OUTBOX_COMMAND_SLOT,
};
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::{LOCK_NS_APP_OUTBOX_RELAY, RELAY_BATCH};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    ensure_app_outbox_schema, outbox_send_in_tx, AppOutbox, FIXTURE_RETENTION,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;

/// The app database of the outbox.
const APP_DATABASE: &str = "orders_app";
/// The task that each outbox row sends.
const ROW_TASK: &str = "plain_task";
/// The caller command kind of a task send.
const TASK_SEND_KIND: i16 = 3;
/// The longest wait for a lock in the transaction of the holder.
const LOCK_WAIT: &str = "2s";
/// The connections of each relay's app database pool.
const APP_POOL_SIZE: u32 = 2;
/// The rows of the two-relay test: more than one page and one pass.
const TWO_RELAY_ROWS: usize = 150;
/// The rows of the held-lock test.
const HELD_LOCK_ROWS: usize = 3;
/// The passes of one relay loop at most.
const RELAY_PASSES: usize = 2_000;
/// The pause of a relay loop after a pass that met the relay lock held: the
/// wait for the next wake.
const NEXT_WAKE_PAUSE: Duration = Duration::from_millis(2);
/// The longest a pass may take while another session holds the relay lock:
/// a pass that waited for the holder would never end within it.
const NO_WAIT_BOUND: Duration = Duration::from_secs(10);
/// The reads of `pg_stat_activity` that wait for a crashed holder's backend
/// to end, and the pause between two.
const BACKEND_END_READS: u32 = 400;
const BACKEND_END_PAUSE: Duration = Duration::from_millis(25);

/// One worker's relay: its Perennial database pool and its app database pool.
struct Relay {
    perennial: CorePool,
    app: CorePool,
}

impl Relay {
    fn new(perennial_url: &str, app_url: &str) -> Self {
        Self {
            perennial: session_core_pool_for_test_url(perennial_url, APP_POOL_SIZE),
            app: session_core_pool_for_test_url(app_url, APP_POOL_SIZE),
        }
    }
}

/// The Perennial fixture, the app database with its installed outbox, and two
/// relays.
struct World {
    fx: TaskSendFixture,
    app_db: TestDatabase,
    outbox: AppOutbox,
    relays: [Arc<Relay>; 2],
}

async fn world() -> World {
    let fx = TaskSendFixture::new().await;
    let app_db = TestDatabase::create_empty().await;
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse(APP_DATABASE).expect("an app database name"),
    );
    let relays = [
        Arc::new(Relay::new(fx.pool.url(), app_db.url())),
        Arc::new(Relay::new(fx.pool.url(), app_db.url())),
    ];
    ensure_app_outbox_schema(&relays[0].app, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    World {
        fx,
        app_db,
        outbox,
        relays,
    }
}

/// Queues `rows` task sends in one caller transaction; answers their command
/// ids in queue order (ascending, minted one millisecond apart).
async fn queue_rows(w: &World, rows: usize) -> Vec<Uuid> {
    let base_micros = w.fx.db_now().await.timestamp_millis();
    let app = &w.relays[0].app;
    let deadline = app.caller_work_deadline();
    let statement = &w.outbox.statements().fetch_first_page;
    let mut conn = checkout_batch(app, statement, deadline)
        .await
        .expect("an app database connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let mut ids = Vec::with_capacity(rows);
    for row in 0..rows {
        let offset = i64::try_from(row).expect("a row number");
        let mut item = TaskSendItem::new(
            ROW_TASK,
            w.fx.period_14d_class,
            format!("{{\"row\":{row}}}").into_bytes(),
        );
        let id = mint_task_id_at(base_micros + offset).expect("a task run id");
        item.task_run_id = Some(id);
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
        let _call = outbox_send_in_tx(
            &mut tx,
            StatementLog::Off,
            &w.outbox,
            &prepared,
            FIXTURE_RETENTION,
            deadline,
        )
        .await
        .expect("an outbox row");
        ids.push(id);
    }
    tx.commit(deadline).await.expect("commit the outbox rows");
    ids
}

async fn outbox_is_empty(relay: &Relay, outbox: &AppOutbox) -> bool {
    fetch_app_outbox_page(
        &relay.app,
        outbox,
        StatementLog::Off,
        PassPosition::Start,
        1,
    )
    .await
    .expect("read the outbox")
    .into_rows()
    .is_empty()
}

/// What one relay loop did.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    applied: usize,
    already_applied: usize,
    passes_at_the_lock: usize,
    failed_or_deferred: usize,
}

/// Runs passes until the outbox is empty; a pass that met the relay lock
/// held waits [`NEXT_WAKE_PAUSE`] before the next, as a relay waits for its
/// next wake.
async fn relay_until_empty(relay: &Relay, outbox: &AppOutbox) -> Tally {
    let mut tally = Tally::default();
    for _ in 0..RELAY_PASSES {
        let report = relay_app_outbox(
            &relay.perennial,
            &relay.app,
            outbox,
            StatementLog::Off,
            None,
            None,
            RELAY_BATCH,
        )
        .await
        .expect("a relay pass");
        tally.applied += report.applied;
        tally.already_applied += report.already_applied_cleaned;
        tally.failed_or_deferred += report.failed.len() + report.transient_deferred;
        if outbox_is_empty(relay, outbox).await {
            return tally;
        }
        match report.relay_lock {
            RelayLockMeeting::HeldByAnotherRelay { .. } => {
                tally.passes_at_the_lock += 1;
                tokio::time::sleep(NEXT_WAKE_PAUSE).await;
            }
            RelayLockMeeting::NotMet => {}
        }
    }
    panic!("the outbox kept rows after {RELAY_PASSES} passes");
}

/// The task runs of [`ROW_TASK`].
async fn relayed_runs(w: &World) -> i64 {
    perennial_core_store::test_support::connect(w.fx.pool.url())
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs t JOIN perennial.perennial_task_names n \
             ON n.task_name_id = t.task_name_id WHERE n.name = $1",
            &[&ROW_TASK],
        )
        .await
        .expect("count the relayed runs")
        .get(0)
}

/// The command rows of `ids` in the order of the transactions that applied
/// them (each row's `xmin` is the id of its apply transaction, assigned by
/// the claim's insert under the relay lock). The commands of one group have one
/// transaction: its list has them in the order of their ids.
async fn commands_in_apply_order(w: &World, ids: &[Uuid]) -> Vec<Uuid> {
    perennial_core_store::test_support::connect(w.fx.pool.url())
        .await
        .query(
            "SELECT command_id FROM perennial.perennial_caller_commands \
             WHERE command_id = ANY($1) AND state = 2 ORDER BY xmin::text::bigint, command_id",
            &[&ids],
        )
        .await
        .expect("read the applied commands")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_relays_of_one_app_outbox_apply_each_row_once_and_in_queue_order() {
    let w = world().await;
    let ids = queue_rows(&w, TWO_RELAY_ROWS).await;
    let loops: Vec<_> = w
        .relays
        .iter()
        .map(|relay| {
            let (relay, outbox) = (Arc::clone(relay), w.outbox.clone());
            tokio::spawn(async move { relay_until_empty(&relay, &outbox).await })
        })
        .collect();
    let mut tallies = Vec::with_capacity(loops.len());
    for relay_loop in loops {
        tallies.push(relay_loop.await.expect("a relay loop"));
    }
    let applied: usize = tallies.iter().map(|tally| tally.applied).sum();
    assert_eq!(applied, TWO_RELAY_ROWS, "{tallies:?}");
    assert!(
        tallies.iter().all(|tally| tally.failed_or_deferred == 0),
        "{tallies:?}"
    );
    let rows = i64::try_from(TWO_RELAY_ROWS).expect("a row count");
    assert_eq!(relayed_runs(&w).await, rows, "each row makes one task run");
    assert_eq!(
        commands_in_apply_order(&w, &ids).await,
        ids,
        "the relays apply the rows in queue order: {tallies:?}"
    );
    w.app_db.drop().await;
}

/// The backend id of `client`'s session.
async fn backend_pid(client: &tokio_postgres::Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the backend id")
        .get(0)
}

/// Waits until the backend `pid` has ended on the server of `url`.
async fn wait_until_backend_ends(url: &str, pid: i32) {
    let observer = perennial_core_store::test_support::connect(url).await;
    for _ in 0..BACKEND_END_READS {
        let open: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = $1",
                &[&pid],
            )
            .await
            .expect("read the backend")
            .get(0);
        if open == 0 {
            return;
        }
        tokio::time::sleep(BACKEND_END_PAUSE).await;
    }
    panic!("backend {pid} of the crashed holder did not end");
}

async fn one_pass(relay: &Relay, outbox: &AppOutbox) -> super::RelayPassReport {
    let pass = relay_app_outbox(
        &relay.perennial,
        &relay.app,
        outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    );
    tokio::time::timeout(NO_WAIT_BOUND, pass)
        .await
        .expect("the pass ends without waiting for the holder of the relay lock")
        .expect("a relay pass")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_skips_a_held_relay_lock_without_waiting_and_a_crashed_holder_releases_it() {
    let w = world().await;
    let ids = queue_rows(&w, HELD_LOCK_ROWS).await;
    let holder = perennial_core_store::test_support::connect(w.fx.pool.url()).await;
    let holder_pid = backend_pid(&holder).await;
    holder
        .batch_execute("BEGIN")
        .await
        .expect("begin the holder");
    let claimed = holder
        .query_one(
            CLAIM_OUTBOX_COMMAND_SLOT.sql(),
            &[
                &ids[0],
                &TASK_SEND_KIND,
                &LOCK_NS_APP_OUTBOX_RELAY,
                &APP_DATABASE,
                &LOCK_WAIT,
            ],
        )
        .await
        .expect("the holder claims the oldest row's slot");
    let held: (bool, bool) = (claimed.get(0), claimed.get(1));
    assert_eq!(held, (true, true), "the holder holds the lock and the slot");
    let relay = &w.relays[1];
    let skipped = one_pass(relay, &w.outbox).await;
    assert_eq!(
        skipped.relay_lock,
        RelayLockMeeting::HeldByAnotherRelay { command_id: ids[0] }
    );
    assert_eq!(skipped.total_processed(), 0);
    assert_eq!(skipped.transient_deferred, 0);
    assert!(skipped.failed.is_empty());
    assert_eq!(relayed_runs(&w).await, 0);
    drop(holder);
    wait_until_backend_ends(w.fx.pool.url(), holder_pid).await;
    let relayed = one_pass(relay, &w.outbox).await;
    assert_eq!(relayed.relay_lock, RelayLockMeeting::NotMet);
    assert_eq!(relayed.applied, HELD_LOCK_ROWS, "{relayed:?}");
    assert!(outbox_is_empty(relay, &w.outbox).await);
    let rows = i64::try_from(HELD_LOCK_ROWS).expect("a row count");
    assert_eq!(relayed_runs(&w).await, rows, "each row makes one task run");
    w.app_db.drop().await;
}
