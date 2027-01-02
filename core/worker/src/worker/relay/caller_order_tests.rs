//! Live PostgreSQL tests of a held signal and the call that starts its run.
//! The signal stays queued while a queued command can make the run, and it
//! arrives when the run exists: for each form of a held start, with the calls
//! queued on the Perennial database and in the outbox of a separate app
//! database, and for a signal whose transaction began before the transaction
//! of the start. A call that stays queued holds back the later calls of its
//! transaction. The question that the relay asks before it refuses a signal
//! (the `start_of_run` module) is tested for each kind of a queued command.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::start_of_run::{StartOfRun, StartQueues, START_BATCHES_SEARCHED};
use super::worker_pass_tests::{relay_world_with, RelayWorld, WorldWake};
use super::{relay_app_outbox, relay_same_db_commands, RelayPassReport, WaitingSignal};
use perennial_core_db::db::{IsolationLevel, Transaction, TypedStatement, WorkDeadline};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::core::config::app_databases::{AppDatabaseName, OutboxSchema};
use perennial_core_model::core::defaults::{LOCK_NS_WORKFLOW_RUN, RELAY_BATCH};
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::outbox::{
    outbox_signal_in_tx, outbox_signal_or_start_in_tx, outbox_start_batch_in_tx,
    outbox_start_in_tx, signal_in_caller_tx, signal_or_start_in_caller_tx,
    start_batch_in_caller_tx, start_in_caller_tx, AppOutbox, OutboxError, FIXTURE_RETENTION,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, prepare_signal_or_start, PreparedSignal, PreparedSignalOrStart, SignalDedup,
    SignalMatchKey, SignalOrStartRequest, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, prepare_workflow_start_batch, PreparedWorkflowStart,
    PreparedWorkflowStartBatch, WorkflowStartBatch, WorkflowStartItem,
};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("caller_order_tests_checkout", "SELECT 1", &[]);

/// The workflow of the relay world with a signal, and that signal.
const WORKFLOW: &str = "wf.sig";
const SIGNAL: &str = "ask";

/// Where the calls of a caller's transaction are queued.
#[derive(Debug, Clone, Copy)]
enum Queue {
    /// The held commands of the Perennial database.
    PerennialDatabase,
    /// The outbox of the separate app database.
    AppOutbox,
}

/// The forms of a held call that starts a workflow run.
#[derive(Debug, Clone, Copy)]
enum StartForm {
    Start,
    SecondRunOfABatch,
    SignalOrStart,
}

const START_FORMS: [StartForm; 3] = [
    StartForm::Start,
    StartForm::SecondRunOfABatch,
    StartForm::SignalOrStart,
];

/// A prepared call that starts the run that a signal names.
enum StartCall {
    Start(Box<PreparedWorkflowStart>),
    Batch(PreparedWorkflowStartBatch),
    SignalOrStart(Box<PreparedSignalOrStart>),
}

impl StartCall {
    fn of(h: &GraphTestHarness, form: StartForm) -> Self {
        let item = start_item(h);
        match form {
            StartForm::Start => Self::Start(Box::new(
                prepare_workflow_start(&item, &Default::default()).expect("a valid start"),
            )),
            StartForm::SecondRunOfABatch => Self::Batch(
                prepare_workflow_start_batch(
                    &WorkflowStartBatch::new(vec![item, start_item(h)]),
                    &Default::default(),
                )
                .expect("a valid batch"),
            ),
            StartForm::SignalOrStart => {
                let mut keyed = item;
                keyed.once = Some(SendOnce::new("order-7", 3600).expect("a key"));
                let request = SignalOrStartRequest {
                    start: prepare_workflow_start(&keyed, &Default::default())
                        .expect("a valid keyed start"),
                    signal_name: SIGNAL.to_owned(),
                    payload: b"\"first\"".to_vec(),
                    match_key: SignalMatchKey::NoKey,
                    dedup: SignalDedup::ByRequestId,
                };
                Self::SignalOrStart(Box::new(
                    prepare_signal_or_start(request, SignalSender::Caller)
                        .expect("a valid signal-or-start"),
                ))
            }
        }
    }

    /// The command id of the held call.
    fn command_id(&self) -> Uuid {
        match self {
            Self::Start(start) => start.workflow_run_id,
            Self::Batch(batch) => batch.items[0].workflow_run_id,
            Self::SignalOrStart(call) => call.new_run_id(),
        }
    }

    /// The run that the signal names: the last run of the call.
    fn run(&self) -> Uuid {
        match self {
            Self::Start(start) => start.workflow_run_id,
            Self::Batch(batch) => batch.items[1].workflow_run_id,
            Self::SignalOrStart(call) => call.new_run_id(),
        }
    }

    /// Holds the call in the caller's transaction on the Perennial database.
    async fn hold(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<(), OutboxError> {
        let log = StatementLog::Off;
        let main = main_database();
        let held = match self {
            Self::Start(start) => start_in_caller_tx(tx, log, main, start, deadline).await,
            Self::Batch(batch) => {
                start_batch_in_caller_tx(tx, log, main, batch, None, deadline).await
            }
            Self::SignalOrStart(call) => {
                signal_or_start_in_caller_tx(tx, log, main, None, call, deadline).await
            }
        };
        held.map(|_call| ())
    }

    /// Writes the call into `outbox` in the caller's transaction there.
    async fn write_to_outbox(
        &self,
        tx: &mut Transaction<'_>,
        outbox: &AppOutbox,
        deadline: WorkDeadline,
    ) -> Result<(), OutboxError> {
        let log = StatementLog::Off;
        let retention = FIXTURE_RETENTION;
        let written = match self {
            Self::Start(start) => {
                outbox_start_in_tx(tx, log, outbox, start, retention, deadline).await
            }
            Self::Batch(batch) => {
                outbox_start_batch_in_tx(tx, log, outbox, batch, None, retention, deadline).await
            }
            Self::SignalOrStart(call) => {
                outbox_signal_or_start_in_tx(tx, log, outbox, None, call, retention, deadline).await
            }
        };
        written.map(|_call| ())
    }
}

/// The relay world whose app database relay does not run by itself.
async fn world() -> RelayWorld {
    let wake = WorldWake::Poll(Duration::from_secs(1));
    relay_world_with(wake, OutboxSchema::public()).await
}

fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

fn start_item(h: &GraphTestHarness) -> WorkflowStartItem {
    WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, b"{}".to_vec())
}

/// A signal to `run`, which the call did not find.
fn signal_to_a_run_not_found(h: &GraphTestHarness, run: Uuid) -> PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            WORKFLOW.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"\"second\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    prepare_signal(request, SignalSender::Caller)
        .expect("a valid signal")
        .for_run_not_yet_located(h.workflow_class_id)
}

/// A call of a caller's transaction.
enum Call<'a> {
    Start(&'a StartCall),
    Signal(&'a PreparedSignal),
}

impl Call<'_> {
    /// Holds the call in the caller's transaction on the Perennial database.
    async fn hold(&self, tx: &mut Transaction<'_>, deadline: WorkDeadline) {
        match self {
            Self::Start(start) => start.hold(tx, deadline).await.expect("the held start"),
            Self::Signal(signal) => {
                let (log, main) = (StatementLog::Off, main_database());
                let _call = signal_in_caller_tx(tx, log, main, None, signal, deadline)
                    .await
                    .expect("the held signal");
            }
        }
    }

    /// Writes the call into `outbox` in the caller's transaction there.
    async fn write_to_outbox(
        &self,
        tx: &mut Transaction<'_>,
        outbox: &AppOutbox,
        deadline: WorkDeadline,
    ) {
        match self {
            Self::Start(start) => start
                .write_to_outbox(tx, outbox, deadline)
                .await
                .expect("the outbox start"),
            Self::Signal(signal) => {
                let log = StatementLog::Off;
                let _call = outbox_signal_in_tx(tx, log, outbox, None, signal, deadline)
                    .await
                    .expect("the outbox signal");
            }
        }
    }
}

/// Commits `calls`, in this order, in one caller's transaction on the database
/// of `queue`.
async fn commit_in_one_transaction(world: &RelayWorld, queue: Queue, calls: &[Call<'_>]) {
    let pool = match queue {
        Queue::PerennialDatabase => world.h.pool.as_ref(),
        Queue::AppOutbox => &world.app_pool,
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    for call in calls {
        match queue {
            Queue::PerennialDatabase => call.hold(&mut tx, deadline).await,
            Queue::AppOutbox => {
                call.write_to_outbox(&mut tx, &world.outbox, deadline).await;
            }
        }
    }
    tx.commit(deadline).await.expect("commit the caller");
}

/// One relay pass over `queue`.
async fn relay_pass(world: &RelayWorld, queue: Queue) -> RelayPassReport {
    let perennial = world.h.pool.as_ref();
    let log = StatementLog::Off;
    let relayed = match queue {
        Queue::PerennialDatabase => {
            relay_same_db_commands(perennial, log, None, None, RELAY_BATCH).await
        }
        Queue::AppOutbox => {
            let app = &world.app_pool;
            relay_app_outbox(perennial, app, &world.outbox, log, None, None, RELAY_BATCH).await
        }
    };
    relayed.expect("a relay pass")
}

/// Refuses the first wake-up of `run` with SQLSTATE P0001, which retrying
/// does not clear: the apply of the command that starts `run` fails and the
/// command stays queued.
async fn refuse_first_wake_up(h: &GraphTestHarness, run: Uuid) {
    let sql = format!(
        "CREATE FUNCTION relay_test_refuse_wake_up() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'the test refuses the first wake-up of %', NEW.workflow_run_id; \
         END $$; \
         CREATE TRIGGER relay_test_refuse_wake_up BEFORE INSERT ON perennial.perennial_wake_up_queue \
         FOR EACH ROW WHEN (NEW.workflow_run_id = '{run}') \
         EXECUTE FUNCTION relay_test_refuse_wake_up();"
    );
    h.db.client()
        .batch_execute(&sql)
        .await
        .expect("refuse the first wake-up");
}

async fn accept_wake_ups(h: &GraphTestHarness) {
    h.db.client()
        .batch_execute("DROP FUNCTION relay_test_refuse_wake_up() CASCADE")
        .await
        .expect("accept the wake-ups again");
}

/// The signals with the request id of `signal` that its run received.
async fn arrivals(h: &GraphTestHarness, signal: &PreparedSignal) -> i64 {
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
             WHERE workflow_run_id = $1 AND request_id = $2",
            &[&signal.target().workflow_run_id, &signal.request_id],
        )
        .await
        .expect("read the signals of the run")
        .get(0)
}

/// Commits a start of `form` and then, in another transaction, a signal to its
/// run. Relays them while the apply of the start fails, and again when it does
/// not.
async fn a_signal_waits_for_its_failing_start(world: &RelayWorld, queue: Queue, form: StartForm) {
    let h = &world.h;
    let start = StartCall::of(h, form);
    let signal = signal_to_a_run_not_found(h, start.run());
    refuse_first_wake_up(h, start.run()).await;
    commit_in_one_transaction(world, queue, &[Call::Start(&start)]).await;
    commit_in_one_transaction(world, queue, &[Call::Signal(&signal)]).await;

    let failing = relay_pass(world, queue).await;
    assert_eq!(
        failed_commands(&failing),
        [start.command_id()],
        "{queue:?}, {form:?}"
    );
    assert_eq!(
        failing.waiting_for_start,
        [WaitingSignal {
            command_id: signal.request_id,
            workflow_run_id: start.run(),
        }],
        "the signal waits for its start ({queue:?}, {form:?}): {failing:?}"
    );
    assert_eq!(failing.total_processed(), 0, "{queue:?}, {form:?}");

    accept_wake_ups(h).await;
    let passed = relay_pass(world, queue).await;
    assert_eq!(
        (passed.applied, passed.refused.len()),
        (2, 0),
        "{queue:?}, {form:?}: {passed:?}"
    );
    assert_eq!(arrivals(h, &signal).await, 1, "{queue:?}, {form:?}");
}

/// The commands of a pass that failed, in pass order.
fn failed_commands(pass: &RelayPassReport) -> Vec<Uuid> {
    pass.failed.iter().map(|failed| failed.command_id).collect()
}

/// A start, a signal to its run and a second start in one transaction, and a
/// third start in the next one. The apply of the first start fails.
async fn the_calls_behind_a_failing_call_of_their_transaction_wait(
    world: &RelayWorld,
    queue: Queue,
) {
    let h = &world.h;
    let start = || StartCall::of(h, StartForm::Start);
    let (failing, second, of_the_next_transaction) = (start(), start(), start());
    let signal = signal_to_a_run_not_found(h, failing.run());
    refuse_first_wake_up(h, failing.run()).await;
    let calls = [
        Call::Start(&failing),
        Call::Signal(&signal),
        Call::Start(&second),
    ];
    commit_in_one_transaction(world, queue, &calls).await;
    commit_in_one_transaction(world, queue, &[Call::Start(&of_the_next_transaction)]).await;

    let first = relay_pass(world, queue).await;
    assert_eq!(failed_commands(&first), [failing.command_id()], "{queue:?}");
    assert_eq!(
        first.applied, 1,
        "the call of the next transaction is applied, and no later call of the failing one \
         ({queue:?}): {first:?}"
    );
    assert!(
        first.waiting_for_start.is_empty(),
        "the pass does not try the signal ({queue:?}): {first:?}"
    );
    assert!(run_exists(h, of_the_next_transaction.run()).await);
    assert!(!run_exists(h, second.run()).await, "{queue:?}");

    accept_wake_ups(h).await;
    let passed = relay_pass(world, queue).await;
    assert_eq!((passed.applied, passed.refused.len()), (3, 0), "{queue:?}");
    assert_eq!(arrivals(h, &signal).await, 1, "{queue:?}");
}

/// A signal to a run that another session holds locked, as an open database
/// step of the run does, and a start behind it in its transaction. The next
/// transaction holds another start.
async fn a_signal_to_a_locked_run_waits_with_its_transaction(world: &RelayWorld, queue: Queue) {
    let h = &world.h;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let signal = signal_to_a_run_not_found(h, run);
    let start = || StartCall::of(h, StartForm::Start);
    let (behind, of_the_next_transaction) = (start(), start());
    let calls = [Call::Signal(&signal), Call::Start(&behind)];
    commit_in_one_transaction(world, queue, &calls).await;
    commit_in_one_transaction(world, queue, &[Call::Start(&of_the_next_transaction)]).await;
    let step = h.db.connect().await;
    step.batch_execute("BEGIN").await.expect("begin the step");
    let _locked = step
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("lock the run");

    let beside = relay_pass(world, queue).await;
    let out_of_time = beside.ran_out_of_time.iter();
    let waiting: Vec<Uuid> = out_of_time.map(|failed| failed.command_id).collect();
    assert_eq!(waiting, [signal.request_id], "{queue:?}: {beside:?}");
    assert_eq!(beside.applied, 1, "{queue:?}: {beside:?}");
    assert!(run_exists(h, of_the_next_transaction.run()).await);
    assert!(
        !run_exists(h, behind.run()).await,
        "a later call of the transaction of the signal ({queue:?})"
    );

    step.batch_execute("COMMIT").await.expect("end the step");
    let after = relay_pass(world, queue).await;
    assert_eq!((after.applied, after.refused.len()), (2, 0), "{queue:?}");
    assert_eq!(arrivals(h, &signal).await, 1, "{queue:?}");
}

#[tokio::test]
async fn a_signal_to_a_locked_run_does_not_hold_up_the_calls_of_the_other_transactions() {
    let world = world().await;
    for queue in [Queue::PerennialDatabase, Queue::AppOutbox] {
        a_signal_to_a_locked_run_waits_with_its_transaction(&world, queue).await;
    }
    world.teardown().await;
}

async fn run_exists(h: &GraphTestHarness, run: Uuid) -> bool {
    h.db.client()
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = $1)",
            &[&run],
        )
        .await
        .expect("look for the run")
        .get(0)
}

#[tokio::test]
async fn a_call_that_stays_queued_holds_back_the_later_calls_of_its_transaction_only() {
    let world = world().await;
    for queue in [Queue::PerennialDatabase, Queue::AppOutbox] {
        the_calls_behind_a_failing_call_of_their_transaction_wait(&world, queue).await;
    }
    world.teardown().await;
}

#[tokio::test]
async fn a_held_signal_waits_while_the_start_of_its_run_fails_and_arrives_after_the_start() {
    let world = world().await;
    for form in START_FORMS {
        a_signal_waits_for_its_failing_start(&world, Queue::PerennialDatabase, form).await;
    }
    world.teardown().await;
}

#[tokio::test]
async fn an_outbox_signal_waits_while_the_start_of_its_run_fails_and_arrives_after_the_start() {
    let world = world().await;
    for form in START_FORMS {
        a_signal_waits_for_its_failing_start(&world, Queue::AppOutbox, form).await;
    }
    world.teardown().await;
}

#[tokio::test]
async fn a_signal_whose_transaction_began_before_the_transaction_of_its_start_arrives() {
    let world = world().await;
    let h = &world.h;
    let start = StartCall::of(h, StartForm::Start);
    let signal = signal_to_a_run_not_found(h, start.run());
    let deadline = h.pool.caller_work_deadline();
    let isolation = IsolationLevel::ReadCommitted;
    let mut signal_conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut signal_tx = signal_conn
        .begin(isolation, deadline)
        .await
        .expect("begin the transaction of the signal");
    let mut start_conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a second connection");
    let mut start_tx = start_conn
        .begin(isolation, deadline)
        .await
        .expect("begin the transaction of the start");
    start
        .hold(&mut start_tx, deadline)
        .await
        .expect("the held start");
    start_tx.commit(deadline).await.expect("commit the start");
    let main = main_database();
    let log = StatementLog::Off;
    let _call = signal_in_caller_tx(&mut signal_tx, log, main, None, &signal, deadline)
        .await
        .expect("the held signal");
    signal_tx.commit(deadline).await.expect("commit the signal");

    let first = relay_pass(&world, Queue::PerennialDatabase).await;
    assert_eq!(
        (
            first.applied,
            first.refused.len(),
            first.waiting_for_start.len()
        ),
        (1, 0, 1),
        "the pass meets the signal before the start: {first:?}"
    );
    assert!(first.asks_for_another_pass());
    let second = relay_pass(&world, Queue::PerennialDatabase).await;
    assert_eq!((second.applied, second.refused.len()), (1, 0), "{second:?}");
    assert_eq!(arrivals(h, &signal).await, 1);
    world.teardown().await;
}

/// Queues `count` held commands of `kind`, at least one, with new command ids
/// and the payload `payload`; answers the id of the last.
async fn queue_commands(h: &GraphTestHarness, kind: i16, count: i64, payload: &[u8]) -> Uuid {
    let ids: Vec<Uuid> = (0..count)
        .map(|_| mint_workflow_id().expect("a command id"))
        .collect();
    let _inserted =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_caller_commands \
                 (command_id, queued_at, kind, state, payload) \
                 SELECT id, now(), $2, 1, $3 FROM unnest($1::uuid[]) AS id",
                &[&ids, &kind, &payload],
            )
            .await
            .expect("queue the commands");
    ids.last().copied().expect("at least one command")
}

async fn start_among_held_commands(h: &GraphTestHarness, run: Uuid) -> StartOfRun {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let start = StartQueues::HeldCommands
        .start_of(&mut tx, StatementLog::Off, run, deadline)
        .await
        .expect("the look at the queued commands");
    tx.commit(deadline).await.expect("commit");
    start
}

#[tokio::test]
async fn a_queued_start_signal_or_start_or_rerun_makes_the_run_of_its_command_id() {
    let world = world().await;
    let h = &world.h;
    for (kind, start) in [
        (1, StartOfRun::Queued),
        (2, StartOfRun::NotQueued),
        (3, StartOfRun::NotQueued),
        (4, StartOfRun::NotQueued),
        (5, StartOfRun::Queued),
        (6, StartOfRun::NotQueued),
        (7, StartOfRun::NotQueued),
        (8, StartOfRun::Queued),
    ] {
        let command_id = queue_commands(h, kind, 1, b"payload").await;
        let found = start_among_held_commands(h, command_id).await;
        assert_eq!(found, start, "kind {kind}");
    }
    let applied = queue_commands(h, 1, 1, b"payload").await;
    let _applied =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_caller_commands \
                 SET state = 2, applied_at = now(), answer = 1, payload = NULL \
                 WHERE command_id = $1",
                &[&applied],
            )
            .await
            .expect("apply the start");
    assert_eq!(
        start_among_held_commands(h, applied).await,
        StartOfRun::NotQueued,
        "an applied start makes no run later"
    );
    world.teardown().await;
}

#[tokio::test]
async fn a_queued_batch_makes_the_runs_in_its_payload_and_too_many_batches_count_as_the_start() {
    let world = world().await;
    let h = &world.h;
    let run = mint_workflow_id().expect("a run id");
    let _other = queue_commands(h, 6, START_BATCHES_SEARCHED - 1, b"other runs").await;
    assert_eq!(
        start_among_held_commands(h, run).await,
        StartOfRun::NotQueued,
        "no searched batch holds the run"
    );
    let mut payload = b"head ".to_vec();
    payload.extend_from_slice(run.as_bytes());
    payload.extend_from_slice(b" tail");
    let batch = queue_commands(h, 6, 1, &payload).await;
    let _unsearched =
        h.db.client()
            .execute(
                "DELETE FROM perennial.perennial_caller_commands \
             WHERE command_id = (SELECT min(command_id::text)::uuid \
                                 FROM perennial.perennial_caller_commands WHERE command_id <> $1)",
                &[&batch],
            )
            .await
            .expect("remove one other batch");
    assert_eq!(
        start_among_held_commands(h, run).await,
        StartOfRun::Queued,
        "a batch below the bound holds the run"
    );
    let elsewhere = mint_workflow_id().expect("a run id");
    assert_eq!(
        start_among_held_commands(h, elsewhere).await,
        StartOfRun::NotQueued
    );
    let _at_the_bound = queue_commands(h, 6, 1, b"other runs").await;
    assert_eq!(
        start_among_held_commands(h, elsewhere).await,
        StartOfRun::Queued,
        "with as many batches as one look searches, the look cannot tell"
    );
    world.teardown().await;
}
