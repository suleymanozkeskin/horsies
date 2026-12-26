//! Live PostgreSQL tests of the time of a call in its caller's transaction: a
//! call that runs long after its transaction began, with the times that count
//! from the call, and a read of the answer of a held call while its caller
//! commits.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;

use chrono::{DateTime, Duration, Utc};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::{
    call_answer_horsies, encode_start_payload, hold_starts_in_caller, send_in_caller_tx,
    signal_in_caller_tx, signal_or_start_in_caller_tx, test_definition_of, CallAnswerOutcome,
    CallerCommandKind, CallerSendOutcome, DeferredCallRecord, DeferredVerb, HeldCallOrigin,
    HeldWrite, Keying, OutcomeUnknowableReason, CALLER_TRANSACTION_STATUS,
};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::SendMode;
use crate::broker::registries::WorkflowRunDeadline;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::RELAY_BATCH;
use crate::core::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendDeadline, TaskSendDue,
    TaskSendItem,
};
use crate::core::history::identity::uuid7::{mint_task_id, mint_task_id_at};
use crate::core::history::rerun::caller::OwnTransaction;
use crate::core::task::send_types::{DeadlineScope, SendOnce};
use crate::db::step_gate::{with_step_gate, SessionIndex, StepArrival, StepGate};
use crate::db::{IsolationLevel, SqlScript, Transaction, TypedStatement, WorkDeadline};
use crate::operations::caller::runner::CallerRun;
use crate::worker::relay::relay_same_db_commands;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    prepare_signal, prepare_signal_or_start, PreparedSignal, PreparedSignalOrStart, SignalDedup,
    SignalMatchKey, SignalOrStartRequest, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
    WorkflowStartItem,
};
use crate::workflow_engine::start_statement::inline::apply_start_inline_in_caller;
use crate::workflow_engine::start_statement::StartLineage;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("caller_timing_tests_checkout", "SELECT 1", &[]);

static SAVEPOINT_BEFORE_THE_ITEM: SqlScript = SqlScript::new(
    "caller_timing_tests_savepoint",
    "SAVEPOINT caller_timing_tests_item",
);
static ROLL_BACK_THE_ITEM: SqlScript = SqlScript::new(
    "caller_timing_tests_roll_back",
    "ROLLBACK TO SAVEPOINT caller_timing_tests_item",
);

/// The workflow of these tests, and its signal.
const WORKFLOW: &str = "wf.sig";
const SIGNAL: &str = "ask";
/// A workflow whose version ends its runs [`AFTER_THE_CALL`] after they are due.
const TIMED_WORKFLOW: &str = "wf.timed";
/// The delay, or the relative deadline, of a call.
const AFTER_THE_CALL: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// How long the transactions of the clock tests are open before their call.
const OPEN_FOR_MINUTES: i64 = 60;

/// The calls of a caller's transaction on the horsies database whose client
/// makes the id of a run or of a call.
#[derive(Debug, Clone, Copy)]
enum Form {
    InlineSend,
    HeldSend,
    InlineStart,
    HeldStart,
    HeldSignal,
    HeldSignalOrStart,
}

const FORMS: [Form; 6] = [
    Form::InlineSend,
    Form::HeldSend,
    Form::InlineStart,
    Form::HeldStart,
    Form::HeldSignal,
    Form::HeldSignalOrStart,
];

async fn harness() -> GraphTestHarness {
    let timed = WorkflowSpecConfig::graph(TIMED_WORKFLOW)
        .with_run_deadline(WorkflowRunDeadline::AfterDue(AFTER_THE_CALL));
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(WORKFLOW).with_signal(SIGNAL, 4))
        .with_workflow(timed);
    GraphTestHarness::new(cfg).await
}

fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

fn key() -> SendOnce {
    SendOnce::new("order-7", 3_600).expect("a key")
}

fn send_of(h: &GraphTestHarness, id: Uuid, once: Option<SendOnce>) -> PreparedTaskSend {
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{}".to_vec());
    item.task_run_id = Some(id);
    item.once = once;
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send")
}

fn start_of(h: &GraphTestHarness, id: Uuid, once: Option<SendOnce>) -> PreparedWorkflowStart {
    let mut item = WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(id);
    item.once = once;
    prepare_workflow_start(&item, &Default::default()).expect("a valid start")
}

fn signal_of(h: &GraphTestHarness, id: Uuid) -> PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: mint_task_id().expect("a run id"),
            retention_class_id: h.workflow_class_id,
        },
        expected: crate::workflow_engine::durable::expected_run::ExpectedWorkflowRun::named(
            WORKFLOW.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: id,
    };
    prepare_signal(request, SignalSender::Caller).expect("a valid signal")
}

fn signal_or_start_of(h: &GraphTestHarness, id: Uuid) -> PreparedSignalOrStart {
    let request = SignalOrStartRequest {
        start: start_of(h, id, Some(key())),
        signal_name: SIGNAL.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    prepare_signal_or_start(request, SignalSender::Caller).expect("a valid signal-or-start")
}

/// Runs the call `form` with the id `id` in the open transaction `tx`. Gives
/// the text of its error.
async fn call_in(
    tx: &mut Transaction<'_>,
    h: &GraphTestHarness,
    form: Form,
    id: Uuid,
    deadline: WorkDeadline,
) -> Result<(), String> {
    let (log, main) = (StatementLog::Off, main_database());
    let ended = match form {
        Form::InlineSend | Form::HeldSend => {
            let once = matches!(form, Form::HeldSend).then(key);
            let item = send_of(h, id, once);
            send_in_caller_tx(tx, log, main, &item, SendMode::Fresh, deadline)
                .await
                .map(|_outcome| ())
        }
        Form::HeldSignal => {
            let signal = signal_of(h, id);
            signal_in_caller_tx(tx, log, main, None, &signal, deadline)
                .await
                .map(|_held| ())
        }
        Form::HeldSignalOrStart => {
            let call = signal_or_start_of(h, id);
            signal_or_start_in_caller_tx(tx, log, main, None, &call, deadline)
                .await
                .map(|_held| ())
        }
        Form::InlineStart => return start_inline(tx, &start_of(h, id, None), deadline).await,
        Form::HeldStart => return hold_start(tx, &start_of(h, id, Some(key())), deadline).await,
    };
    ended.map_err(|error| format!("{error:?}"))
}

async fn start_inline(
    tx: &mut Transaction<'_>,
    start: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<(), String> {
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    match apply_start_inline_in_caller(&mut run, start, StartLineage::Caller).await {
        Ok(_written) => Ok(()),
        Err(error) => Err(format!("{error:?}")),
    }
}

async fn hold_start(
    tx: &mut Transaction<'_>,
    start: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<(), String> {
    let starts = std::slice::from_ref(start);
    let payload = encode_start_payload(start, HeldCallOrigin::Caller).expect("a payload");
    let held = HeldWrite {
        command_id: start.workflow_run_id,
        verb: DeferredVerb::of(CallerCommandKind::WorkflowStart, Keying::Keyed),
        payload: &payload,
        definition: test_definition_of(starts),
    };
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    match hold_starts_in_caller(&mut run, &held, starts).await {
        Ok(_caller_transaction) => Ok(()),
        Err(error) => Err(format!("{error:?}")),
    }
}

/// Runs the call `form` with the id `id` in a transaction of its own, which
/// rolls back.
async fn call(h: &GraphTestHarness, form: Form, id: Uuid) -> Result<(), String> {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let ended = call_in(&mut tx, h, form, id, deadline).await;
    let _rolled_back = tx.rollback(deadline).await;
    ended
}

/// Lets each transaction have begun [`OPEN_FOR_MINUTES`] before its first
/// statement, as a call sees a transaction that is open for so long. The clock
/// of the database is right.
async fn let_transactions_be_old(h: &GraphTestHarness) {
    h.db.client()
        .batch_execute(&format!(
            "CREATE OR REPLACE FUNCTION horsies.horsies_now() RETURNS timestamptz \
             LANGUAGE sql STABLE PARALLEL SAFE \
             AS 'SELECT now() - interval ''{OPEN_FOR_MINUTES} minutes'''"
        ))
        .await
        .expect("move the start of the transactions");
}

#[tokio::test]
async fn a_call_late_in_a_long_transaction_is_not_refused_as_the_call_of_a_wrong_client_clock() {
    let h = harness().await;
    let_transactions_be_old(&h).await;
    for form in FORMS {
        let made_at_the_call = mint_task_id().expect("an id");
        assert_eq!(call(&h, form, made_at_the_call).await, Ok(()), "{form:?}");
    }
    h.teardown().await;
}

/// The id is made more than the allowed skew before the transaction began, or
/// more than it after the call.
#[tokio::test]
async fn the_id_of_a_wrong_client_clock_is_refused_in_a_long_transaction_too() {
    let h = harness().await;
    let_transactions_be_old(&h).await;
    for form in FORMS {
        for minutes_from_the_call in [-OPEN_FOR_MINUTES - 6, 6] {
            let at = Utc::now() + Duration::minutes(minutes_from_the_call);
            let id = mint_task_id_at(at.timestamp_millis()).expect("an id");
            let refused = call(&h, form, id).await;
            assert!(
                matches!(&refused, Err(error) if error.contains("ClientClockSkewTooLarge")),
                "{form:?} at {minutes_from_the_call} minutes: {refused:?}"
            );
        }
    }
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The times that count from a call
// ---------------------------------------------------------------------------

/// An unkeyed call, which writes its run in the caller's transaction.
enum InlineCall {
    Send(Box<PreparedTaskSend>),
    Start(Box<PreparedWorkflowStart>),
}

impl InlineCall {
    /// A send with the changes of `change`.
    fn send(h: &GraphTestHarness, change: fn(&mut TaskSendItem)) -> Self {
        let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{}".to_vec());
        change(&mut item);
        let config = PrepareSendConfig::default();
        Self::Send(Box::new(
            prepare_task_send(&item, &config).expect("a valid send"),
        ))
    }

    /// A start of `workflow` with the changes of `change`.
    fn start(h: &GraphTestHarness, workflow: &str, change: fn(&mut WorkflowStartItem)) -> Self {
        let class = h.workflow_class_id;
        let mut item = WorkflowStartItem::new(workflow, Some(1), class, b"{}".to_vec());
        change(&mut item);
        Self::Start(Box::new(
            prepare_workflow_start(&item, &Default::default()).expect("a valid start"),
        ))
    }

    /// Runs the call in a caller's transaction of its own, which commits. Gives
    /// its run.
    async fn commit(&self, h: &GraphTestHarness) -> Uuid {
        let deadline = h.pool.caller_work_deadline();
        let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
            .await
            .expect("a connection");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin the caller's transaction");
        let run = match self {
            Self::Send(send) => {
                let (log, main) = (StatementLog::Off, main_database());
                let mode = SendMode::Fresh;
                let _written = send_in_caller_tx(&mut tx, log, main, send, mode, deadline)
                    .await
                    .expect("the inline send");
                send.task_run_id
            }
            Self::Start(start) => {
                let started = start_inline(&mut tx, start, deadline).await;
                assert_eq!(started, Ok(()));
                start.workflow_run_id
            }
        };
        tx.commit(deadline).await.expect("commit the caller");
        run
    }
}

/// Each call that gives its run a time [`AFTER_THE_CALL`], with the read of
/// that time.
fn calls_with_a_time(h: &GraphTestHarness) -> [(&'static str, InlineCall, &'static str); 5] {
    let run_deadline = "SELECT deadline FROM horsies.horsies_workflow_runs WHERE id = $1";
    [
        (
            "the delay of a send",
            InlineCall::send(h, |item| {
                item.due = TaskSendDue::AfterDelay(AFTER_THE_CALL);
            }),
            "SELECT due_at FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        ),
        (
            "the deadline of a send",
            InlineCall::send(h, |item| {
                item.deadline = Some(TaskSendDeadline::AfterDue {
                    duration: AFTER_THE_CALL,
                    scope: DeadlineScope::BeforeFirstAttempt,
                });
            }),
            "SELECT deadline FROM horsies.horsies_attempt_queue WHERE task_run_id = $1",
        ),
        (
            "the delay of a start",
            InlineCall::start(h, WORKFLOW, |item| {
                item.due = WorkflowStartDue::AfterDelay(AFTER_THE_CALL);
            }),
            "SELECT due_at FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
        ),
        (
            "the deadline of a start",
            InlineCall::start(h, WORKFLOW, |item| {
                item.deadline = WorkflowStartDeadline::AfterDue(AFTER_THE_CALL);
            }),
            run_deadline,
        ),
        (
            "the run deadline of a version",
            InlineCall::start(h, TIMED_WORKFLOW, |_item| {}),
            run_deadline,
        ),
    ]
}

async fn database_time(h: &GraphTestHarness) -> DateTime<Utc> {
    h.db.client()
        .query_one("SELECT clock_timestamp()", &[])
        .await
        .expect("read the clock of the database")
        .get(0)
}

/// A job opens its transaction, works for an hour, and then sends a reminder in
/// 30 minutes.
#[tokio::test]
async fn a_delay_and_a_relative_deadline_count_from_a_call_late_in_a_long_transaction() {
    let h = harness().await;
    let_transactions_be_old(&h).await;
    let length = Duration::from_std(AFTER_THE_CALL).expect("a length");
    for (name, call, read) in calls_with_a_time(&h) {
        let before = database_time(&h).await;
        let run = call.commit(&h).await;
        let after = database_time(&h).await;
        let row = h.db.client().query_one(read, &[&run]).await;
        let stored: DateTime<Utc> = row.expect("read the time of the run").get(0);
        assert!(
            before + length <= stored && stored <= after + length,
            "{name}: {stored} for a call between {before} and {after}"
        );
    }
    h.teardown().await;
}

/// Every clock read of the database is this many hours ahead from now on, as the
/// relay reads it after no worker ran for so long.
const RELAY_IS_LATE_HOURS: i64 = 2;

async fn let_the_relay_be_late(h: &GraphTestHarness) {
    h.db.client()
        .batch_execute(&format!(
            "CREATE OR REPLACE FUNCTION horsies.horsies_now() RETURNS timestamptz \
             LANGUAGE sql STABLE PARALLEL SAFE \
             AS 'SELECT now() + interval ''{RELAY_IS_LATE_HOURS} hours'''; \
             CREATE OR REPLACE FUNCTION horsies.horsies_clock_timestamp() RETURNS timestamptz \
             LANGUAGE sql VOLATILE PARALLEL SAFE \
             AS 'SELECT clock_timestamp() + interval ''{RELAY_IS_LATE_HOURS} hours'''"
        ))
        .await
        .expect("move the clock of the database");
}

/// A keyed send with the delay `delay` and a keyed start with the delay `delay`
/// and a deadline of the same length after it, held in one committed transaction.
async fn hold_delayed_calls(h: &GraphTestHarness, delay: std::time::Duration) -> (Uuid, Uuid) {
    let mut send = send_of(h, mint_task_id().expect("an id"), Some(key()));
    send.due = TaskSendDue::AfterDelay(delay);
    let mut start = start_of(h, mint_task_id().expect("an id"), Some(key()));
    start.due = WorkflowStartDue::AfterDelay(delay);
    start.deadline = WorkflowStartDeadline::AfterDue(delay);
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let (log, main) = (StatementLog::Off, main_database());
    let _held = send_in_caller_tx(&mut tx, log, main, &send, SendMode::Fresh, deadline)
        .await
        .expect("the held send");
    assert_eq!(hold_start(&mut tx, &start, deadline).await, Ok(()));
    tx.commit(deadline).await.expect("commit the caller");
    (send.task_run_id, start.workflow_run_id)
}

async fn relay_both(h: &GraphTestHarness) {
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("the relay pass");
    assert_eq!(report.applied, 2, "{report:?}");
}

async fn time_of_run(h: &GraphTestHarness, read: &str, run: Uuid) -> DateTime<Utc> {
    let row = h.db.client().query_one(read, &[&run]).await;
    row.expect("read the time of the run").get(0)
}

const DUE_OF_SEND: &str = "SELECT due_at FROM horsies.horsies_attempt_queue WHERE task_run_id = $1";
const DUE_OF_START: &str =
    "SELECT due_at FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1";

/// A reminder in three hours was held for two hours: it comes three hours after
/// the call, and not five.
#[tokio::test]
async fn a_delay_of_a_held_call_counts_from_the_call_and_not_from_its_late_relay() {
    let h = harness().await;
    let delay = std::time::Duration::from_secs(3 * 3_600);
    let length = Duration::from_std(delay).expect("a length");
    let before = database_time(&h).await - Duration::seconds(1);
    let (sent, started) = hold_delayed_calls(&h, delay).await;
    let after = database_time(&h).await + Duration::seconds(1);
    let_the_relay_be_late(&h).await;
    relay_both(&h).await;

    let deadline_of_start = "SELECT deadline FROM horsies.horsies_workflow_runs WHERE id = $1";
    for (name, read, run, from_call) in [
        ("the send", DUE_OF_SEND, sent, length),
        ("the start", DUE_OF_START, started, length),
        ("the deadline", deadline_of_start, started, length * 2),
    ] {
        let stored = time_of_run(&h, read, run).await;
        assert!(
            before + from_call <= stored && stored <= after + from_call,
            "{name}: {stored} for a call between {before} and {after}"
        );
    }
    h.teardown().await;
}

/// The delay of the calls passed while nothing relayed them: both are due at once.
#[tokio::test]
async fn a_held_call_whose_delay_passed_before_its_relay_is_due_at_once() {
    let h = harness().await;
    let delay = std::time::Duration::from_secs(90 * 60);
    let (sent, started) = hold_delayed_calls(&h, delay).await;
    let_the_relay_be_late(&h).await;
    relay_both(&h).await;

    let relayed_at = database_time(&h).await + Duration::hours(RELAY_IS_LATE_HOURS);
    for (name, read, run) in [
        ("the send", DUE_OF_SEND, sent),
        ("the start", DUE_OF_START, started),
    ] {
        let due_at = time_of_run(&h, read, run).await;
        assert!(due_at <= relayed_at, "{name}: {due_at} after {relayed_at}");
    }
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// The answer of a held call beside the commit of its caller
// ---------------------------------------------------------------------------

/// The one gated session of a test: the read of the answer.
const READER: SessionIndex = SessionIndex(0);

fn release(arrival: StepArrival) {
    arrival
        .release
        .send(())
        .expect("the read waits at its gate");
}

/// Runs `read`, and `meanwhile` before the statement `statement` of `read`.
/// Gives the answer of `read`.
async fn overtaken_before<T>(
    statement: &'static str,
    read: impl Future<Output = T>,
    meanwhile: impl Future<Output = ()>,
) -> T {
    let (arrivals, mut arrived) = mpsc::channel(1);
    let gated = with_step_gate(StepGate::new(READER, arrivals), read);
    let (answer, ()) = tokio::join!(gated, async {
        let at_statement = loop {
            let next = arrived
                .recv()
                .await
                .unwrap_or_else(|| panic!("the read ended before its statement {statement}"));
            match next.statement == statement {
                true => break next,
                false => release(next),
            }
        };
        meanwhile.await;
        release(at_statement);
        while let Some(next) = arrived.recv().await {
            release(next);
        }
    });
    answer
}

/// Holds a keyed send in the open transaction `tx`.
async fn hold_send(
    tx: &mut Transaction<'_>,
    h: &GraphTestHarness,
    deadline: WorkDeadline,
) -> DeferredCallRecord {
    let item = send_of(h, mint_task_id().expect("an id"), Some(key()));
    let (log, main) = (StatementLog::Off, main_database());
    match send_in_caller_tx(tx, log, main, &item, SendMode::Fresh, deadline)
        .await
        .expect("the held send")
    {
        CallerSendOutcome::Deferred { call, .. } => call,
        CallerSendOutcome::Written { .. } => panic!("a keyed send is held"),
    }
}

#[tokio::test]
async fn an_answer_that_is_read_while_the_caller_commits_finds_the_held_call() {
    let h = harness().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let call = hold_send(&mut tx, &h, deadline).await;
    let main = main_database();

    let read = call_answer_horsies(&h.pool, StatementLog::Off, &main, &call);
    let answer = overtaken_before(CALLER_TRANSACTION_STATUS.name(), read, async {
        tx.commit(deadline).await.expect("commit the caller");
    })
    .await;

    assert_eq!(
        answer.expect("the answer of the held call"),
        CallAnswerOutcome::NotYetApplied
    );
    drop(conn);
    h.teardown().await;
}

/// One item of a job fails after its held send. The job rolls the item back to
/// a savepoint, goes on, and commits its transaction.
#[tokio::test]
async fn a_held_call_that_its_caller_rolled_back_to_a_savepoint_is_not_committed() {
    let h = harness().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    tx.run_script(&SAVEPOINT_BEFORE_THE_ITEM, deadline)
        .await
        .expect("set the savepoint");
    let call = hold_send(&mut tx, &h, deadline).await;
    tx.run_script(&ROLL_BACK_THE_ITEM, deadline)
        .await
        .expect("roll back to the savepoint");
    let main = main_database();
    let while_open = call_answer_horsies(&h.pool, StatementLog::Off, &main, &call)
        .await
        .expect("the answer while the transaction is open");
    assert_eq!(while_open, CallAnswerOutcome::NotCommittedYet);
    tx.commit(deadline).await.expect("commit the caller");
    drop(conn);

    let answer = call_answer_horsies(&h.pool, StatementLog::Off, &main, &call)
        .await
        .expect("the answer of the held call");

    assert_eq!(answer, CallAnswerOutcome::NotCommitted);
    h.teardown().await;
}

/// The sweep of the applied commands deletes a record and moves its mark past
/// the call.
#[tokio::test]
async fn a_held_call_of_a_committed_caller_whose_record_the_sweep_can_have_deleted_has_no_answer() {
    let h = harness().await;
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin the caller's transaction");
    let call = hold_send(&mut tx, &h, deadline).await;
    tx.commit(deadline).await.expect("commit the caller");
    drop(conn);
    let lost =
        h.db.client()
            .execute(
                "DELETE FROM horsies.horsies_caller_commands WHERE command_id = $1",
                &[&call.command_id],
            )
            .await
            .expect("delete the record of the call");
    assert_eq!(lost, 1);
    let _marked =
        h.db.client()
            .execute(
                "INSERT INTO horsies.horsies_sweep_marks (record_kind, deleted_below) \
                 VALUES (1, clock_timestamp() + interval '1 hour') \
                 ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
                &[],
            )
            .await
            .expect("move the mark of the sweep");

    let answer = call_answer_horsies(&h.pool, StatementLog::Off, &main_database(), &call)
        .await
        .expect("the answer of the held call");

    assert!(
        matches!(
            answer,
            CallAnswerOutcome::OutcomeUnknowable(
                OutcomeUnknowableReason::CallerTransactionCommittedRecordAbsent { .. }
            )
        ),
        "{answer:?}"
    );
    h.teardown().await;
}
