//! Live PostgreSQL tests of a worker's relay: a [`WorkerCoordinator`] with
//! one separate app database relays its outbox (its own relay, woken as its
//! relay wake says) and the held commands of the Perennial database (its
//! recovery turn; a served worker has a relay loop for them); a failure that
//! retrying does not clear is reported and leaves its command queued without
//! blocking the commands of other transactions, even when more such commands
//! than one pass tries sit at the head of a queue; the worker's shutdown closes
//! the relay pools. The world of these tests also serves the relay wake tests
//! (`wake_tests`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    relay_outbox, AppDatabaseRelayOutcome, AppDatabaseRelayReport, AppOutboxRelays, PassLimits,
    RelayError, RelayFailedStep, RelayInputs, RelayPassReport, RelayWalk,
};
use crate::worker::claim_pass::{RegisteredTaskBodies, RegisteredWorkflowVersions};
use crate::worker::connection_fit::{SessionPoolTerm, WorkerConnectionNeed};
use crate::worker::finalize_batch::CloseReport;
use crate::worker::recovery::{
    run_reaper_pass, ReaperPassContext, ReaperPassMemory, ReaperPassOptions, ReaperPassReport,
    ReaperRelayInputs, StepOutcome, TaskEndDeadWorkerReleaser,
};
use crate::worker::worker::{WorkerCoordinator, WorkerCoordinatorConfig};
use perennial_core_db::db::{
    CheckoutFailure, ConnectionEnvironment, CorePool, IsolationLevel, LoopWork, NotSentCause,
    PoolRole, StatementFailure, TypedStatement,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::app_databases::{
    AppDatabaseLocation, AppDatabaseName, AppDatabases, OutboxSchema, RelayPollEvery, RelayWake,
    SeparateAppDatabase,
};
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::SendMode;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::{
    call_answer_outbox, call_answer_perennial, ensure_app_outbox_schema, outbox_send_in_tx,
    outbox_signal_in_tx, outbox_start_in_tx, send_in_caller_tx, AppOutbox, AppliedCommandOutcome,
    CallAnswerOutcome, CallRefusedAtApply, CallerSendOutcome, DeferredCallRecord,
    FIXTURE_RETENTION,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::terminalization::EndBatchOptions;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("worker_pass_tests_checkout", "SELECT 1", &[]);

/// The longest a test waits for the relay to apply a call.
pub(super) const RELAY_WAIT_BOUND: Duration = Duration::from_secs(15);

/// The pause between two answer reads while a test waits for the relay.
const ANSWER_POLL_PAUSE: Duration = Duration::from_millis(20);

/// The separate app database of these tests.
pub(super) fn orders() -> AppDatabaseName {
    AppDatabaseName::parse("orders").expect("name")
}

/// The app database on the Perennial database, for held calls.
fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

/// The relay wake of the world's app database.
#[derive(Debug, Clone, Copy)]
pub(super) enum WorldWake {
    ListenOnDatabaseUrl,
    /// A session URL of the same database (another `application_name`).
    ListenOnSessionUrlOfTheSameDatabase,
    Poll(Duration),
}

impl WorldWake {
    fn relay_wake(self, app_url: &str) -> RelayWake {
        match self {
            WorldWake::ListenOnDatabaseUrl => RelayWake::ListenOnDatabaseUrl,
            WorldWake::ListenOnSessionUrlOfTheSameDatabase => RelayWake::ListenOnSessionUrl {
                session_url: with_application_name(app_url, "relay_session"),
            },
            WorldWake::Poll(every) => RelayWake::Poll {
                every: RelayPollEvery::parse(every).expect("interval"),
            },
        }
    }
}

/// `url` with `application_name` added: the same database under another URL.
pub(super) fn with_application_name(url: &str, application_name: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}application_name={application_name}")
}

/// A Perennial database (the default tasks and graphs, and `wf.sig` with the
/// signal `ask`), one separate app database with its outbox in `schema`, a
/// pool on it for the caller's transactions, and a worker that relays it.
pub(super) struct RelayWorld {
    pub(super) h: GraphTestHarness,
    pub(super) app_db: TestDatabase,
    pub(super) app_pool: CorePool,
    /// The outbox as the app declares it: a call notifies when the relay
    /// listens.
    pub(super) outbox: AppOutbox,
    pub(super) worker: WorkerCoordinator,
}

/// The world with an outbox in `public` whose relay polls every 100 ms.
async fn relay_world() -> RelayWorld {
    relay_world_with(
        WorldWake::Poll(Duration::from_millis(100)),
        OutboxSchema::public(),
    )
    .await
}

/// The world whose app database relay wakes as `wake` says, with its outbox
/// in `schema` (created when it is not `public`).
pub(super) async fn relay_world_with(wake: WorldWake, schema: OutboxSchema) -> RelayWorld {
    let app_db = TestDatabase::create_empty().await;
    let wake = wake.relay_wake(app_db.url());
    relay_world_on(app_db, wake, schema).await
}

/// The world on the app database `app_db`, whose relay wakes as `wake` says.
pub(super) async fn relay_world_on(
    app_db: TestDatabase,
    wake: RelayWake,
    schema: OutboxSchema,
) -> RelayWorld {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("ask", 4));
    let h = GraphTestHarness::new(cfg).await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
    if schema != OutboxSchema::public() {
        app_db
            .client()
            .batch_execute(&format!("CREATE SCHEMA {}", schema.quoted()))
            .await
            .expect("create the outbox schema");
    }
    let declared = SeparateAppDatabase::new(app_db.url(), schema, wake);
    let outbox = AppOutbox::of_declaration(orders(), &declared);
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let app_databases = AppDatabases::new([
        ("main", AppDatabaseLocation::SameAsEngineDatabase),
        ("orders", AppDatabaseLocation::Separate(declared)),
    ])
    .expect("app databases");
    let relays = start_relays(&app_databases, h.db.url())
        .await
        .expect("the relays start");
    let worker = WorkerCoordinator::new(
        Arc::clone(&h.pool),
        Arc::new(session_core_pool_for_test_url(h.db.url(), 2)),
        StatementLog::Off,
        None,
        perennial_core_store::broker::pools::open_pools_for_test_url(h.db.url()),
        relays,
        worker_config(&h).await,
    );
    RelayWorld {
        h,
        app_db,
        app_pool,
        outbox,
        worker,
    }
}

/// The worker's own connections in these tests: parent pool 2, listener 1,
/// beat 1.
pub(super) fn test_worker_own_connections() -> WorkerConnectionNeed {
    WorkerConnectionNeed {
        parent_pool: 2,
        session_pool: SessionPoolTerm::SharedWithWorkerPool,
        listener: 1,
        worker_beat: 1,
        child_pools: Vec::new(),
    }
}

/// Starts the relays of `app_databases` for a worker of the Perennial
/// database at `perennial_url`.
pub(super) async fn start_relays(
    app_databases: &AppDatabases,
    perennial_url: &str,
) -> Result<AppOutboxRelays, super::AppOutboxRelayRefused> {
    AppOutboxRelays::start(
        app_databases,
        &PostgresConfig::from_database_url(perennial_url),
        &test_worker_own_connections(),
        LoopWork::NoLoops,
        &ConnectionEnvironment::isolated(),
    )
    .await
}

impl RelayWorld {
    pub(super) async fn teardown(self) {
        self.worker.app_outbox_relays().close();
        self.app_pool.close();
        self.h.teardown().await;
        self.app_db.drop().await;
    }
}

/// A worker that serves no route: only its relays and recovery turn run.
async fn worker_config(h: &GraphTestHarness) -> WorkerCoordinatorConfig {
    WorkerCoordinatorConfig {
        registration: perennial_core_store::test_support::registries::registration_of(
            &h.pool,
            h.ids.worker_id,
        )
        .await,
        routes: Vec::new(),
        isolated_routes: HashMap::new(),
        registered_bodies: RegisteredTaskBodies::default(),
        wake_up_routes: Vec::new(),
        registered_workflow_versions: RegisteredWorkflowVersions::default(),
        segment_limits: HashMap::new(),
        wake_up_policy: None,
        claim_limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        claim_lease: Duration::from_secs(60),
        max_claim_renew_age: Duration::from_secs(180),
        end_batch_flushers: NonZeroUsize::MIN,
        end_batch_queue_capacity: 16,
        end_batch_options: EndBatchOptions::default(),
        held_ends: crate::worker::held_ends::test_held_ends(),
        owner_death_span: Duration::from_secs(30),
        reaper_options: ReaperPassOptions::default(),
        live_wake_ups: crate::worker::cancel_router::LiveWakeUps::default(),
    }
}

/// Runs `body` while the worker's relays run, then stops them.
pub(super) async fn with_running_relays(world: &RelayWorld, body: impl Future<Output = ()>) {
    let stop = CancellationToken::new();
    let relays = world.worker.run_app_outbox_relays(&stop);
    let body = async {
        body.await;
        stop.cancel();
    };
    let (ended, ()) = tokio::join!(relays, body);
    ended.expect("the relays end at the stop");
}

/// Waits until the relay applied `call` (its answer is `Applied`), at most
/// `bound`; returns the time it waited.
///
/// Panics when the bound passes first.
pub(super) async fn wait_until_applied(
    world: &RelayWorld,
    call: &DeferredCallRecord,
    bound: Duration,
) -> Duration {
    let started = Instant::now();
    loop {
        let answer = outbox_answer(world, call).await;
        match answer {
            CallAnswerOutcome::Applied(_) => return started.elapsed(),
            CallAnswerOutcome::NotYetApplied => {}
            other @ (CallAnswerOutcome::RefusedAtApply(_)
            | CallAnswerOutcome::NotCommittedYet
            | CallAnswerOutcome::NotCommitted
            | CallAnswerOutcome::OutcomeUnknowable(_)) => {
                panic!("the call {} has the answer {other:?}", call.command_id)
            }
        }
        assert!(
            started.elapsed() < bound,
            "the relay did not apply {} within {bound:?}",
            call.command_id
        );
        tokio::time::sleep(ANSWER_POLL_PAUSE).await;
    }
}

pub(super) fn task_send(
    h: &GraphTestHarness,
    key: Option<&str>,
) -> perennial_core_store::history::enqueue::PreparedTaskSend {
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{\"order\":1}".to_vec());
    item.once = key.map(|key| SendOnce::new(key, 3600).expect("once"));
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send")
}

fn workflow_start(
    h: &GraphTestHarness,
) -> perennial_core_store::workflow_engine::start::PreparedWorkflowStart {
    let item = WorkflowStartItem::new("wf.main", Some(1), h.workflow_class_id, b"{}".to_vec());
    prepare_workflow_start(&item, &Default::default()).expect("prepare start")
}

fn signal_to(
    h: &GraphTestHarness,
    run: Uuid,
) -> perennial_core_store::workflow_engine::signals::PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "wf.sig".to_owned(),
        ),
        signal_name: "ask".to_owned(),
        payload: b"\"now\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    };
    prepare_signal(request, SignalSender::Caller).expect("prepare signal")
}

/// One outbox call of the app, in a caller's transaction of its own.
pub(super) enum OutboxCall<'a> {
    Send(&'a perennial_core_store::history::enqueue::PreparedTaskSend),
    Start(&'a perennial_core_store::workflow_engine::start::PreparedWorkflowStart),
    Signal(&'a perennial_core_store::workflow_engine::signals::PreparedSignal),
}

/// Commits `call` in its own caller's transaction on the app database, into
/// the world's outbox: the outbox rows keep the order of the calls.
pub(super) async fn commit_outbox_call(
    world: &RelayWorld,
    call: OutboxCall<'_>,
) -> DeferredCallRecord {
    commit_outbox_call_into(world, &world.outbox, call).await
}

/// Commits `call` as [`commit_outbox_call`] does, into `outbox`: an outbox of
/// the same table with another notice simulates a lost notice.
pub(super) async fn commit_outbox_call_into(
    world: &RelayWorld,
    outbox: &AppOutbox,
    call: OutboxCall<'_>,
) -> DeferredCallRecord {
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
        OutboxCall::Send(item) => {
            outbox_send_in_tx(&mut tx, log, outbox, item, FIXTURE_RETENTION, deadline).await
        }
        OutboxCall::Start(item) => {
            outbox_start_in_tx(&mut tx, log, outbox, item, FIXTURE_RETENTION, deadline).await
        }
        OutboxCall::Signal(item) => {
            outbox_signal_in_tx(&mut tx, log, outbox, None, item, deadline).await
        }
    }
    .expect("outbox call");
    tx.commit(deadline).await.expect("commit");
    record
}

/// Holds one keyed send in its own caller's transaction on the Perennial database.
pub(super) async fn hold_keyed_send(
    h: &GraphTestHarness,
    item: &perennial_core_store::history::enqueue::PreparedTaskSend,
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

pub(super) async fn outbox_answer(
    world: &RelayWorld,
    call: &DeferredCallRecord,
) -> CallAnswerOutcome {
    call_answer_outbox(
        &world.h.pool,
        &world.app_pool,
        StatementLog::Off,
        &world.outbox,
        call,
    )
    .await
    .expect("answer")
}

pub(super) async fn held_answer(
    world: &RelayWorld,
    call: &DeferredCallRecord,
) -> CallAnswerOutcome {
    call_answer_perennial(&world.h.pool, StatementLog::Off, &main_database(), call)
        .await
        .expect("answer")
}

/// The command ids in the world's outbox table, oldest first.
pub(super) async fn outbox_ids(world: &RelayWorld) -> Vec<Uuid> {
    let sql = format!(
        "SELECT command_id FROM {}.perennial_app_outbox ORDER BY queued_at, command_id",
        world.outbox.schema().quoted()
    );
    world
        .app_db
        .client()
        .query(&sql, &[])
        .await
        .expect("outbox")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn recovery_turn(world: &RelayWorld) -> ReaperPassReport {
    let report = world
        .worker
        .run_recovery_turn(Instant::now(), &CancellationToken::new())
        .await;
    let failures = report.failures();
    assert!(failures.is_empty(), "{failures:?}");
    report
}

/// One relay pass over each app database, as each relay runs at a wake.
async fn app_outbox_pass(world: &RelayWorld) -> Vec<AppDatabaseRelayReport> {
    world
        .worker
        .app_outbox_relays()
        .relay_each_once(&world.h.pool, None)
        .await
}

/// The next pass of `walk` over the outbox of the app database `orders`.
async fn next_outbox_pass(world: &RelayWorld, walk: &mut RelayWalk) -> RelayPassReport {
    let inputs = RelayInputs {
        log: StatementLog::Off,
        notice_pump: None,
        codec: None,
    };
    let limits = PassLimits {
        stop: &CancellationToken::new(),
        most_tries: RELAY_BATCH,
    };
    let source = (&world.app_pool, &world.outbox);
    relay_outbox(&world.h.pool, source, inputs, limits, walk)
        .await
        .expect("a relay pass over the outbox")
}

/// The report of the app database `orders` in one pass.
fn orders_relay(reports: &[AppDatabaseRelayReport]) -> &RelayPassReport {
    match reports {
        [only] => match &only.outcome {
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

    with_running_relays(&world, async {
        let _waited = wait_until_applied(&world, &sent, RELAY_WAIT_BOUND).await;
        let _waited = wait_until_applied(&world, &started, RELAY_WAIT_BOUND).await;
    })
    .await;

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
            "SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&send.task_run_id],
        )
        .await
        .expect("attempt entry")
        .get(0);
    let wake_ups: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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
    world.teardown().await;
}

/// Refuses the insert of the queue entry or signal row of the given ids with
/// SQLSTATE P0001 (`raise_exception`), which retrying does not clear.
async fn refuse_rows(h: &GraphTestHarness, task_runs: &[Uuid], workflow_run: Uuid, request: Uuid) {
    let tasks: Vec<String> = task_runs.iter().map(Uuid::to_string).collect();
    let sql = format!(
        "CREATE FUNCTION relay_test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'relay test refuses this row of %', TG_TABLE_NAME; END $$; \
         CREATE TRIGGER relay_test_refuse BEFORE INSERT ON perennial.perennial_attempt_queue FOR EACH ROW \
         WHEN (NEW.task_run_id IN ('{}')) EXECUTE FUNCTION relay_test_refuse(); \
         CREATE TRIGGER relay_test_refuse BEFORE INSERT ON perennial.perennial_wake_up_queue FOR EACH ROW \
         WHEN (NEW.workflow_run_id = '{workflow_run}') EXECUTE FUNCTION relay_test_refuse(); \
         CREATE TRIGGER relay_test_refuse BEFORE INSERT ON perennial.perennial_workflow_run_signals \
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
fn failed_applies(relayed: &RelayPassReport) -> Vec<Uuid> {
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
    let same_db = report.relay.done().expect("the relay ran");
    assert_eq!(failed_applies(same_db), vec![calls.refused_held_id]);
    assert_eq!((same_db.applied, same_db.transient_deferred), (1, 0));
    let reports = app_outbox_pass(&world).await;
    let relayed = orders_relay(&reports);
    assert_eq!(failed_applies(relayed), calls.refused_outbox_ids);
    assert_eq!((relayed.applied, relayed.transient_deferred), (3, 0));
    assert!(relayed.stopped_by_retryable_failure.is_none());
    let left = outbox_ids(&world).await;
    assert_eq!(
        left, calls.refused_outbox_ids,
        "each failed row stays in the outbox"
    );
    assert_refused_calls_wait_and_the_others_applied(&world, &calls).await;

    let again = app_outbox_pass(&world).await;
    let reported_again = failed_applies(orders_relay(&again));
    assert_eq!(
        reported_again, calls.refused_outbox_ids,
        "reported at every pass"
    );
    stop_refusing_rows(&world.h).await;
    let cleared = app_outbox_pass(&world).await;
    let relayed = orders_relay(&cleared);
    assert_eq!((relayed.applied, relayed.failed.len()), (3, 0));
    let cleared_same_db = recovery_turn(&world).await;
    let same_db = cleared_same_db.relay.done().expect("the relay ran");
    assert_eq!((same_db.applied, same_db.failed.len()), (1, 0));
    assert!(outbox_ids(&world).await.is_empty());
    world.teardown().await;
}

/// The calls of the head-of-queue tests: per source, [`RELAY_BATCH`] task
/// sends at the head of the queue whose apply the database refuses, then
/// one send behind them that applies: one call more than one pass tries.
struct HeadOfQueueCalls {
    /// The outbox rows that fail for good, in outbox order.
    failing_outbox_ids: Vec<Uuid>,
    behind_outbox: DeferredCallRecord,
    /// The held commands that fail for good, in queue order.
    failing_held_ids: Vec<Uuid>,
    behind_held: DeferredCallRecord,
}

async fn write_head_of_queue_calls(world: &RelayWorld) -> HeadOfQueueCalls {
    let h = &world.h;
    let failing_outbox: Vec<_> = (0..RELAY_BATCH).map(|_| task_send(h, None)).collect();
    let failing_held: Vec<_> = (0..RELAY_BATCH)
        .map(|index| task_send(h, Some(&format!("head-{index}"))))
        .collect();
    let failing_outbox_ids: Vec<Uuid> = failing_outbox.iter().map(|s| s.task_run_id).collect();
    let failing_held_ids: Vec<Uuid> = failing_held.iter().map(|s| s.task_run_id).collect();
    let refused = [failing_outbox_ids.clone(), failing_held_ids.clone()].concat();
    refuse_rows(h, &refused, Uuid::nil(), Uuid::nil()).await;
    for send in &failing_outbox {
        let _call = commit_outbox_call(world, OutboxCall::Send(send)).await;
    }
    let behind_outbox = commit_outbox_call(world, OutboxCall::Send(&task_send(h, None))).await;
    for send in &failing_held {
        let _call = hold_keyed_send(h, send).await;
    }
    let behind_held = hold_keyed_send(h, &task_send(h, Some("behind"))).await;
    HeadOfQueueCalls {
        failing_outbox_ids,
        behind_outbox,
        failing_held_ids,
        behind_held,
    }
}

#[tokio::test]
async fn commands_that_fail_for_good_at_the_head_of_a_queue_never_keep_the_command_behind_them_from_the_relay(
) {
    let world = relay_world().await;
    let calls = write_head_of_queue_calls(&world).await;
    let mut walk = RelayWalk::default();

    let first = next_outbox_pass(&world, &mut walk).await;
    assert_eq!(failed_applies(&first), calls.failing_outbox_ids);
    assert_eq!((first.applied, first.transient_deferred), (0, 0));
    assert!(first.asks_for_another_pass(), "a call waits behind them");
    let second = next_outbox_pass(&world, &mut walk).await;
    assert_eq!((second.applied, second.failed.len()), (1, 0));
    let answer = outbox_answer(&world, &calls.behind_outbox).await;
    assert!(
        matches!(answer, CallAnswerOutcome::Applied(_)),
        "{answer:?}"
    );
    let report = recovery_turn(&world).await;
    let same_db = report.relay.done().expect("the relay ran");
    assert_eq!(failed_applies(same_db), calls.failing_held_ids);
    assert_eq!((same_db.applied, same_db.transient_deferred), (0, 0));
    let next_turn = recovery_turn(&world).await;
    let same_db = next_turn.relay.done().expect("the relay ran");
    assert_eq!((same_db.applied, same_db.failed.len()), (1, 0));
    let answer = held_answer(&world, &calls.behind_held).await;
    assert!(
        matches!(answer, CallAnswerOutcome::Applied(_)),
        "{answer:?}"
    );

    let again = next_outbox_pass(&world, &mut walk).await;
    assert_eq!(
        failed_applies(&again),
        calls.failing_outbox_ids,
        "every failing row is reported at every walk"
    );
    assert_eq!(again.applied, 0);
    let report_again = recovery_turn(&world).await;
    let same_db_again = report_again.relay.done().expect("the relay ran");
    assert_eq!(failed_applies(same_db_again), calls.failing_held_ids);
    assert_eq!(outbox_ids(&world).await, calls.failing_outbox_ids);
    world.teardown().await;
}

/// The relay loop keeps its walk between its passes.
#[tokio::test]
async fn a_running_relay_applies_the_call_behind_more_failing_calls_than_one_pass_tries() {
    let world = relay_world().await;
    let calls = write_head_of_queue_calls(&world).await;
    with_running_relays(&world, async {
        let _waited = wait_until_applied(&world, &calls.behind_outbox, RELAY_WAIT_BOUND).await;
    })
    .await;
    assert_eq!(outbox_ids(&world).await, calls.failing_outbox_ids);
    world.teardown().await;
}

/// A served worker has a relay loop. Its recovery turn relays nothing, so held
/// commands that take long never hold up the recovery of a dead worker.
#[tokio::test]
async fn the_recovery_turn_of_a_served_worker_leaves_the_held_commands_to_the_relay_loop() {
    let world = relay_world().await;
    let held = hold_keyed_send(&world.h, &task_send(&world.h, Some("held-1"))).await;
    let pools = perennial_core_store::broker::pools::open_pools_for_test_url(world.h.db.url());
    let context = ReaperPassContext {
        main_pool: &world.h.pool,
        session_pool: &world.h.pool,
        log: StatementLog::Off,
        self_worker_id: Some(world.h.ids.worker_id),
        release_hook: &TaskEndDeadWorkerReleaser::new(pools),
        relay_inputs: ReaperRelayInputs { codec: None },
        stop: &CancellationToken::new(),
    };
    let options = ReaperPassOptions::of_a_served_worker();
    let mut memory = ReaperPassMemory::new();
    let report = run_reaper_pass(context, &mut memory, Instant::now(), &options).await;
    assert!(
        matches!(report.relay, StepOutcome::Off),
        "{:?}",
        report.relay
    );
    assert_eq!(
        held_answer(&world, &held).await,
        CallAnswerOutcome::NotYetApplied
    );
    world.teardown().await;
}

/// The run of a relayed call rings its route at the apply. No claim loop runs
/// here, which would send the owed notices at each of its turns: the relay sends
/// them itself, so an idle worker claims the run at once.
#[tokio::test]
async fn the_relay_of_an_app_database_sends_the_doorbell_of_the_run_that_it_made() {
    let world = relay_world().await;
    let send = task_send(&world.h, None);
    with_running_relays(&world, async {
        let call = commit_outbox_call(&world, OutboxCall::Send(&send)).await;
        let _waited = wait_until_applied(&world, &call, RELAY_WAIT_BOUND).await;
        let applied = Instant::now();
        while owed_notices(&world.h).await > 0 {
            assert!(
                applied.elapsed() < Duration::from_secs(2),
                "the notices of the applied call are still owed"
            );
            tokio::time::sleep(ANSWER_POLL_PAUSE).await;
        }
    })
    .await;
    world.teardown().await;
}

/// The notices that no drain has sent.
async fn owed_notices(h: &GraphTestHarness) -> i64 {
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox",
            &[],
        )
        .await
        .expect("read the owed notices")
        .get(0)
}

#[tokio::test]
async fn shutting_down_the_worker_closes_the_relay_pools_of_its_app_databases() {
    let world = relay_world().await;
    let reports = app_outbox_pass(&world).await;
    assert_eq!(orders_relay(&reports).total_processed(), 0);

    assert_eq!(
        world.worker.shutdown().await.batcher,
        CloseReport::FlushersDrained
    );
    let reports = app_outbox_pass(&world).await;
    let [only] = reports.as_slice() else {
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
    world.teardown().await;
}

/// A start of the signal workflow `wf.sig` whose run id the call names.
fn signal_workflow_start(
    h: &GraphTestHarness,
) -> perennial_core_store::workflow_engine::start::PreparedWorkflowStart {
    let item = WorkflowStartItem::new("wf.sig", Some(1), h.workflow_class_id, b"{}".to_vec());
    prepare_workflow_start(&item, &Default::default()).expect("prepare start")
}

#[tokio::test]
async fn a_signal_to_a_run_that_starts_in_the_same_callers_transaction_finds_its_run_when_the_relay_applies_it(
) {
    let world = relay_world().await;
    let start = signal_workflow_start(&world.h);
    // The class that holds the call is another class than the class of the
    // run, as it is for a call that does not know its run.
    let holding_class = world.h.task_class_id;
    assert_ne!(holding_class, world.h.workflow_class_id);
    let signal = signal_to(&world.h, start.workflow_run_id).for_run_not_yet_located(holding_class);
    assert_eq!(
        signal.target_knowledge(),
        perennial_core_store::workflow_engine::signals::SignalTargetKnowledge::NotYetLocated
    );
    let started = commit_outbox_call(&world, OutboxCall::Start(&start)).await;
    let signaled = commit_outbox_call(&world, OutboxCall::Signal(&signal)).await;

    with_running_relays(&world, async {
        let _waited = wait_until_applied(&world, &started, RELAY_WAIT_BOUND).await;
        let _waited = wait_until_applied(&world, &signaled, RELAY_WAIT_BOUND).await;
    })
    .await;

    let answer = outbox_answer(&world, &signaled).await;
    let CallAnswerOutcome::Applied(AppliedCommandOutcome::SignalSent { receiver, .. }) = answer
    else {
        panic!("the signal is applied: {answer:?}");
    };
    assert_eq!(receiver.workflow_run_id, start.workflow_run_id);
    assert_eq!(receiver.retention_class_id, world.h.workflow_class_id);
    let delivered: i64 = world
        .h
        .db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
            &[&start.workflow_run_id],
        )
        .await
        .expect("the signal rows")
        .get(0);
    assert_eq!(
        delivered, 1,
        "the signal reached the run that the start made"
    );
    world.teardown().await;
}

#[tokio::test]
async fn a_signal_to_a_run_that_never_starts_is_refused_at_apply_as_run_not_found() {
    let world = relay_world().await;
    let nowhere = mint_workflow_id().expect("a run id");
    let signal = signal_to(&world.h, nowhere).for_run_not_yet_located(world.h.workflow_class_id);
    let held = commit_outbox_call(&world, OutboxCall::Signal(&signal)).await;

    with_running_relays(&world, async {
        let started = Instant::now();
        loop {
            match outbox_answer(&world, &held).await {
                CallAnswerOutcome::NotYetApplied => {}
                CallAnswerOutcome::RefusedAtApply(refusal) => {
                    assert!(
                        matches!(
                            refusal,
                            CallRefusedAtApply::RunNotFound { .. }
                                | CallRefusedAtApply::RunNotFoundMayStillCommit { .. }
                        ),
                        "{refusal:?}"
                    );
                    break;
                }
                other @ (CallAnswerOutcome::Applied(_)
                | CallAnswerOutcome::NotCommittedYet
                | CallAnswerOutcome::NotCommitted
                | CallAnswerOutcome::OutcomeUnknowable(_)) => {
                    panic!("the answer of the held signal: {other:?}")
                }
            }
            assert!(
                started.elapsed() < RELAY_WAIT_BOUND,
                "the relay did not answer"
            );
            tokio::time::sleep(ANSWER_POLL_PAUSE).await;
        }
    })
    .await;
    world.teardown().await;
}
