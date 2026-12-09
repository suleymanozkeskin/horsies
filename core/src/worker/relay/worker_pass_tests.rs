//! Live PostgreSQL tests of a worker's relay: the recovery turn of a
//! [`WorkerCoordinator`] with one separate app database relays its outbox and
//! the held commands of the horsies database; a failure that retrying does
//! not clear is reported and leaves its command queued without blocking the
//! commands after it; the worker's shutdown closes the relay pools.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::{AppDatabaseRelayOutcome, AppOutboxPools, RelayError, RelayFailedStep};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::SendMode;
use crate::broker::error::BrokerError;
use crate::broker::outbox::{
    call_answer_horsies, call_answer_outbox, ensure_app_outbox_schema, outbox_send_in_tx,
    outbox_signal_in_tx, outbox_start_in_tx, send_in_caller_tx, AppliedCommandOutcome,
    CallAnswerOutcome, CallerSendOutcome, DeferredCallRecord,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::terminalization::EndBatchOptions;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::config::app_databases::{AppDatabaseLocation, AppDatabaseName, AppDatabases};
use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::core::task::send_types::SendOnce;
use crate::core::PostgresConfig;
use crate::db::{
    CheckoutFailure, ConnectionEnvironment, CorePool, IsolationLevel, LoopWork, NotSentCause,
    PoolRole, StatementFailure, TypedStatement,
};
use crate::test_support::TestDatabase;
use crate::worker::claim_pass::{RegisteredTaskBodies, RegisteredWorkflowVersions};
use crate::worker::finalize_batch::CloseReport;
use crate::worker::recovery::{ReaperPassOptions, ReaperPassReport};
use crate::worker::worker::{WorkerCoordinator, WorkerCoordinatorConfig};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("worker_pass_tests_checkout", "SELECT 1", &[]);

/// The separate app database of these tests.
fn orders() -> AppDatabaseName {
    AppDatabaseName::parse("orders").expect("name")
}

/// The app database on the horsies database, for held calls.
fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

/// A horsies database (the default tasks and graphs, and `wf.sig` with the
/// signal `ask`), one separate app database with its outbox, a pool on it
/// for the caller's transactions, and a worker that relays it.
struct RelayWorld {
    h: GraphTestHarness,
    app_db: TestDatabase,
    app_pool: CorePool,
    worker: WorkerCoordinator,
}

async fn relay_world() -> RelayWorld {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("ask", 4));
    let h = GraphTestHarness::new(cfg).await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
    ensure_app_outbox_schema(&app_pool, StatementLog::Off)
        .await
        .expect("install the outbox");
    let declared = AppDatabases::new([
        ("main", AppDatabaseLocation::SameAsHorsiesDatabase),
        ("orders", AppDatabaseLocation::separate(app_db.url())),
    ])
    .expect("app databases");
    let app_outboxes = AppOutboxPools::open(
        &declared,
        &PostgresConfig::from_database_url(h.db.url()),
        LoopWork::NoLoops,
        &ConnectionEnvironment::isolated(),
    )
    .expect("relay pools");
    let worker = WorkerCoordinator::new(
        Arc::clone(&h.pool),
        Arc::new(session_core_pool_for_test_url(h.db.url(), 2)),
        StatementLog::Off,
        None,
        None,
        app_outboxes,
        worker_config(&h),
    );
    RelayWorld {
        h,
        app_db,
        app_pool,
        worker,
    }
}

/// A worker that serves no route: only its recovery turn runs here.
fn worker_config(h: &GraphTestHarness) -> WorkerCoordinatorConfig {
    WorkerCoordinatorConfig {
        worker_id: h.ids.worker_id,
        routes: Vec::new(),
        isolated_routes: HashMap::new(),
        registered_bodies: RegisteredTaskBodies::default(),
        wake_up_routes: Vec::new(),
        wake_up_isolated_routes: HashMap::new(),
        registered_workflow_versions: RegisteredWorkflowVersions::default(),
        wake_up_policy: None,
        claim_limit: 1,
        claim_lease: Duration::from_secs(60),
        end_batch_flushers: NonZeroUsize::MIN,
        end_batch_queue_capacity: 16,
        end_batch_options: EndBatchOptions::default(),
        end_write_span: Duration::from_secs(30),
        owner_death_span: Duration::from_secs(30),
        reaper_options: ReaperPassOptions::default(),
    }
}

fn task_send(
    h: &GraphTestHarness,
    key: Option<&str>,
) -> crate::core::history::enqueue::PreparedTaskSend {
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{\"order\":1}".to_vec());
    item.once = key.map(|key| SendOnce::new(key, 3600).expect("once"));
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send")
}

fn workflow_start(h: &GraphTestHarness) -> crate::workflow_engine::start::PreparedWorkflowStart {
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    prepare_workflow_start(&item, &Default::default()).expect("prepare start")
}

fn signal_to(h: &GraphTestHarness, run: Uuid) -> crate::workflow_engine::signals::PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected_workflow_name: "wf.sig".to_owned(),
        signal_name: "ask".to_owned(),
        payload: b"\"now\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    };
    prepare_signal(request, SignalSender::Caller).expect("prepare signal")
}

/// One outbox call of the app, in a caller's transaction of its own.
enum OutboxCall<'a> {
    Send(&'a crate::core::history::enqueue::PreparedTaskSend),
    Start(&'a crate::workflow_engine::start::PreparedWorkflowStart),
    Signal(&'a crate::workflow_engine::signals::PreparedSignal),
}

/// Commits `call` in its own caller's transaction on the app database: the
/// outbox rows keep the order of the calls.
async fn commit_outbox_call(world: &RelayWorld, call: OutboxCall<'_>) -> DeferredCallRecord {
    let deadline = world.app_pool.caller_work_deadline();
    let mut conn = checkout_batch(&world.app_pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let log = StatementLog::Off;
    let record = match call {
        OutboxCall::Send(item) => outbox_send_in_tx(&mut tx, log, orders(), item, deadline).await,
        OutboxCall::Start(item) => outbox_start_in_tx(&mut tx, log, orders(), item, deadline).await,
        OutboxCall::Signal(item) => {
            outbox_signal_in_tx(&mut tx, log, orders(), None, item, deadline).await
        }
    }
    .expect("outbox call");
    tx.commit(deadline).await.expect("commit");
    record
}

/// Holds one keyed send in its own caller's transaction on the horsies database.
async fn hold_keyed_send(
    h: &GraphTestHarness,
    item: &crate::core::history::enqueue::PreparedTaskSend,
) -> DeferredCallRecord {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let held = send_in_caller_tx(
        &mut tx,
        StatementLog::Off,
        main_database(),
        item,
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("held send");
    tx.commit(deadline).await.expect("commit");
    match held {
        CallerSendOutcome::Deferred { call, .. } => call,
        CallerSendOutcome::Written { .. } => panic!("a keyed send is held"),
    }
}

async fn outbox_answer(world: &RelayWorld, call: &DeferredCallRecord) -> CallAnswerOutcome {
    call_answer_outbox(
        &world.h.pool,
        &world.app_pool,
        StatementLog::Off,
        &orders(),
        call,
    )
    .await
    .expect("answer")
}

async fn held_answer(world: &RelayWorld, call: &DeferredCallRecord) -> CallAnswerOutcome {
    call_answer_horsies(&world.h.pool, StatementLog::Off, &main_database(), call)
        .await
        .expect("answer")
}

async fn outbox_ids(world: &RelayWorld) -> Vec<Uuid> {
    world
        .app_db
        .client()
        .query(
            "SELECT command_id FROM horsies_app_outbox ORDER BY queued_at, command_id",
            &[],
        )
        .await
        .expect("outbox")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn recovery_turn(world: &RelayWorld) -> ReaperPassReport {
    world
        .worker
        .run_recovery_turn(Instant::now())
        .await
        .expect("recovery turn")
}

/// The relay report of the app database `orders` in a recovery turn.
fn orders_relay(report: &ReaperPassReport) -> &super::RelayPassReport {
    match report.app_database_relays.as_slice() {
        [only] if only.database == orders() => match &only.outcome {
            AppDatabaseRelayOutcome::Relayed(relayed) => relayed,
            AppDatabaseRelayOutcome::BatchReadFailed(error) => {
                panic!("the outbox read failed: {error}")
            }
        },
        other => panic!("one relay of `orders` expected, got {other:?}"),
    }
}

#[tokio::test]
async fn a_worker_relays_a_held_task_send_and_a_held_workflow_start_from_its_separate_app_database()
{
    let world = relay_world().await;
    let send = task_send(&world.h, None);
    let start = workflow_start(&world.h);
    let sent = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
    let started = commit_outbox_call(&world, OutboxCall::Start(&start)).await;
    assert_eq!(
        outbox_answer(&world, &sent).await,
        CallAnswerOutcome::NotYetApplied
    );
    assert_eq!(
        outbox_answer(&world, &started).await,
        CallAnswerOutcome::NotYetApplied
    );

    let report = recovery_turn(&world).await;
    let relayed = orders_relay(&report);
    assert_eq!((relayed.applied, relayed.transient_deferred), (2, 0));
    assert!(relayed.failed.is_empty() && relayed.stopped_by_retryable_failure.is_none());

    assert_eq!(
        outbox_answer(&world, &sent).await,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskSent {
            task_run_id: send.task_run_id,
        })
    );
    assert_eq!(
        outbox_answer(&world, &started).await,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowStarted {
            workflow_run_id: start.workflow_run_id,
        })
    );
    let client = world.h.db.client();
    let task_runs: i64 = client
        .query_one(
            "SELECT count(*) FROM horsies_attempt_queue WHERE task_run_id = $1",
            &[&send.task_run_id],
        )
        .await
        .expect("attempt entry")
        .get(0);
    let wake_ups: i64 = client
        .query_one(
            "SELECT count(*) FROM horsies_wake_up_queue WHERE workflow_run_id = $1",
            &[&start.workflow_run_id],
        )
        .await
        .expect("wake-up entry")
        .get(0);
    assert_eq!(
        (task_runs, wake_ups),
        (1, 1),
        "the run of each call is queued"
    );
    assert!(
        outbox_ids(&world).await.is_empty(),
        "each relayed row is deleted"
    );
    world.h.teardown().await;
    world.app_db.drop().await;
}

/// Refuses the insert of the queue entry or signal row of the given ids with
/// SQLSTATE P0001 (`raise_exception`), which retrying does not clear.
async fn refuse_rows(h: &GraphTestHarness, task_runs: &[Uuid], workflow_run: Uuid, request: Uuid) {
    let tasks: Vec<String> = task_runs.iter().map(Uuid::to_string).collect();
    let sql = format!(
        "CREATE FUNCTION relay_test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'relay test refuses this row of %', TG_TABLE_NAME; END $$; \
         CREATE TRIGGER relay_test_refuse BEFORE INSERT ON horsies_attempt_queue FOR EACH ROW \
         WHEN (NEW.task_run_id IN ('{}')) EXECUTE FUNCTION relay_test_refuse(); \
         CREATE TRIGGER relay_test_refuse BEFORE INSERT ON horsies_wake_up_queue FOR EACH ROW \
         WHEN (NEW.workflow_run_id = '{workflow_run}') EXECUTE FUNCTION relay_test_refuse(); \
         CREATE TRIGGER relay_test_refuse BEFORE INSERT ON horsies_workflow_run_signals \
         FOR EACH ROW WHEN (NEW.request_id = '{request}') EXECUTE FUNCTION relay_test_refuse();",
        tasks.join("', '"),
    );
    h.db.client()
        .batch_execute(&sql)
        .await
        .expect("refusing triggers");
}

async fn stop_refusing_rows(h: &GraphTestHarness) {
    h.db.client()
        .batch_execute("DROP FUNCTION relay_test_refuse() CASCADE")
        .await
        .expect("drop the refusing triggers");
}

/// The command ids of the failures of a pass, each at the apply step with a
/// database refusal that retrying does not clear.
fn failed_applies(relayed: &super::RelayPassReport) -> Vec<Uuid> {
    relayed
        .failed
        .iter()
        .map(|failure| {
            assert_eq!(failure.step, RelayFailedStep::Apply);
            assert!(
                matches!(
                    &failure.cause,
                    RelayError::Broker(BrokerError::Statement(_))
                ),
                "a statement refusal: {:?}",
                failure.cause
            );
            assert!(!failure.cause.is_retryable(), "{}", failure.cause);
            assert!(failure.cause.to_string().contains("relay test refuses"));
            failure.command_id
        })
        .collect()
}

/// The calls of the failure test: per family (task send, workflow start,
/// signal) a call whose apply the database refuses, written first, and one
/// that applies; and a refused and an applied held keyed send.
struct FamilyCalls {
    /// Refused send, start and signal, then the applied ones, in outbox order.
    outbox: Vec<DeferredCallRecord>,
    refused_outbox_ids: Vec<Uuid>,
    /// The refused held send, then the applied one.
    held: [DeferredCallRecord; 2],
    refused_held_id: Uuid,
}

async fn write_family_calls(world: &RelayWorld) -> FamilyCalls {
    let h = &world.h;
    let sig_run = h.start_graph("wf.sig", 1, b"{}").await;
    let (bad_send, good_send) = (task_send(h, None), task_send(h, None));
    let (bad_start, good_start) = (workflow_start(h), workflow_start(h));
    let (bad_signal, good_signal) = (signal_to(h, sig_run), signal_to(h, sig_run));
    let (bad_held, good_held) = (task_send(h, Some("held-1")), task_send(h, Some("held-2")));
    let task_runs = [bad_send.task_run_id, bad_held.task_run_id];
    refuse_rows(
        h,
        &task_runs,
        bad_start.workflow_run_id,
        bad_signal.request_id,
    )
    .await;
    let mut outbox = Vec::new();
    for call in [
        OutboxCall::Send(&bad_send),
        OutboxCall::Start(&bad_start),
        OutboxCall::Signal(&bad_signal),
        OutboxCall::Send(&good_send),
        OutboxCall::Start(&good_start),
        OutboxCall::Signal(&good_signal),
    ] {
        outbox.push(commit_outbox_call(world, call).await);
    }
    let held = [
        hold_keyed_send(h, &bad_held).await,
        hold_keyed_send(h, &good_held).await,
    ];
    FamilyCalls {
        outbox,
        refused_outbox_ids: vec![
            bad_send.task_run_id,
            bad_start.workflow_run_id,
            bad_signal.request_id,
        ],
        held,
        refused_held_id: bad_held.task_run_id,
    }
}

/// Each refused call is not applied yet; each other call is applied.
async fn assert_refused_calls_wait_and_the_others_applied(world: &RelayWorld, calls: &FamilyCalls) {
    for call in &calls.outbox[..3] {
        assert_eq!(
            outbox_answer(world, call).await,
            CallAnswerOutcome::NotYetApplied
        );
    }
    for call in &calls.outbox[3..] {
        let answer = outbox_answer(world, call).await;
        assert!(
            matches!(answer, CallAnswerOutcome::Applied(_)),
            "{answer:?}"
        );
    }
    let [refused, applied] = &calls.held;
    assert_eq!(
        held_answer(world, refused).await,
        CallAnswerOutcome::NotYetApplied
    );
    let answer = held_answer(world, applied).await;
    assert!(
        matches!(answer, CallAnswerOutcome::Applied(_)),
        "{answer:?}"
    );
}

#[tokio::test]
async fn a_relayed_command_that_fails_without_a_retry_is_reported_stays_queued_and_does_not_block_the_commands_after_it(
) {
    let world = relay_world().await;
    let calls = write_family_calls(&world).await;

    let report = recovery_turn(&world).await;
    let same_db = report.relay.as_ref().expect("the relay ran");
    assert_eq!(failed_applies(same_db), vec![calls.refused_held_id]);
    assert_eq!((same_db.applied, same_db.transient_deferred), (1, 0));
    let relayed = orders_relay(&report);
    assert_eq!(failed_applies(relayed), calls.refused_outbox_ids);
    assert_eq!((relayed.applied, relayed.transient_deferred), (3, 0));
    assert!(relayed.stopped_by_retryable_failure.is_none());
    let left = outbox_ids(&world).await;
    assert_eq!(
        left, calls.refused_outbox_ids,
        "each failed row stays in the outbox"
    );
    assert_refused_calls_wait_and_the_others_applied(&world, &calls).await;

    let again = recovery_turn(&world).await;
    let reported_again = failed_applies(orders_relay(&again));
    assert_eq!(
        reported_again, calls.refused_outbox_ids,
        "reported at every pass"
    );
    stop_refusing_rows(&world.h).await;
    let cleared = recovery_turn(&world).await;
    let relayed = orders_relay(&cleared);
    assert_eq!((relayed.applied, relayed.failed.len()), (3, 0));
    let same_db = cleared.relay.as_ref().expect("the relay ran");
    assert_eq!((same_db.applied, same_db.failed.len()), (1, 0));
    assert!(outbox_ids(&world).await.is_empty());
    world.h.teardown().await;
    world.app_db.drop().await;
}

#[tokio::test]
async fn shutting_down_the_worker_closes_the_relay_pools_of_its_app_databases() {
    let world = relay_world().await;
    let report = recovery_turn(&world).await;
    assert_eq!(orders_relay(&report).total_processed(), 0);

    assert_eq!(world.worker.shutdown().await, CloseReport::FlushersDrained);
    let report = recovery_turn(&world).await;
    let [only] = report.app_database_relays.as_slice() else {
        panic!("one relay of `orders` expected");
    };
    assert!(
        matches!(
            &only.outcome,
            AppDatabaseRelayOutcome::BatchReadFailed(RelayError::Broker(BrokerError::Statement(
                StatementFailure::NotSent {
                    cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed {
                        role: PoolRole::AppOutboxRelay
                    }),
                    ..
                }
            )))
        ),
        "{:?}",
        only.outcome
    );
    world.h.teardown().await;
    world.app_db.drop().await;
}
