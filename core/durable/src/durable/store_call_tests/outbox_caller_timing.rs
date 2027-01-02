//! The tests of `broker::outbox::caller_timing_tests` that use the layer durable.

use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::outbox_caller_timing::{
    database_time, harness, hold_start, key, main_database, send_of, start_of, AFTER_THE_CALL,
    SIGNAL, TEST_CHECKOUT, TIMED_WORKFLOW, WORKFLOW,
};
use chrono::{DateTime, Duration, Utc};
use perennial_core_db::db::{IsolationLevel, SqlScript, Transaction, WorkDeadline};
use perennial_core_db::db_test_support::overtaken::overtaken_before;
use perennial_core_model::core::task::send_types::DeadlineScope;
use perennial_core_store::broker::caller_transaction::runner::CallerRun;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::SendMode;
use perennial_core_store::broker::outbox::{
    call_answer_perennial, send_in_caller_tx, signal_in_caller_tx, signal_or_start_in_caller_tx,
    CallAnswerOutcome, CallerSendOutcome, DeferredCallRecord, OutcomeUnknowableReason,
    CALLER_TRANSACTION_STATUS,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendDeadline, TaskSendDue,
    TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::{mint_task_id, mint_task_id_at};
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::workflow_engine::signals::signal_or_start::{
    prepare_signal_or_start, PreparedSignalOrStart, SignalOrStartRequest,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, PreparedSignal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
    WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::inline::apply_start_inline_in_caller;
use perennial_core_store::workflow_engine::start_statement::StartLineage;
use uuid::Uuid;

static SAVEPOINT_BEFORE_THE_ITEM: SqlScript = SqlScript::new(
    "caller_timing_tests_savepoint",
    "SAVEPOINT caller_timing_tests_item",
);

static ROLL_BACK_THE_ITEM: SqlScript = SqlScript::new(
    "caller_timing_tests_roll_back",
    "ROLLBACK TO SAVEPOINT caller_timing_tests_item",
);

/// How long the transactions of the clock tests are open before their call.
const OPEN_FOR_MINUTES: i64 = 60;

/// The calls of a caller's transaction on the Perennial database whose client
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

fn signal_of(h: &GraphTestHarness, id: Uuid) -> PreparedSignal {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: mint_task_id().expect("a run id"),
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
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
            "CREATE OR REPLACE FUNCTION perennial.perennial_now() RETURNS timestamptz \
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
    let run_deadline = "SELECT deadline FROM perennial.perennial_workflow_runs WHERE id = $1";
    [
        (
            "the delay of a send",
            InlineCall::send(h, |item| {
                item.due = TaskSendDue::AfterDelay(AFTER_THE_CALL);
            }),
            "SELECT due_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        ),
        (
            "the deadline of a send",
            InlineCall::send(h, |item| {
                item.deadline = Some(TaskSendDeadline::AfterDue {
                    duration: AFTER_THE_CALL,
                    scope: DeadlineScope::BeforeFirstAttempt,
                });
            }),
            "SELECT deadline FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        ),
        (
            "the delay of a start",
            InlineCall::start(h, WORKFLOW, |item| {
                item.due = WorkflowStartDue::AfterDelay(AFTER_THE_CALL);
            }),
            "SELECT due_at FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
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

// ---------------------------------------------------------------------------
// The answer of a held call beside the commit of its caller
// ---------------------------------------------------------------------------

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

    let read = call_answer_perennial(&h.pool, StatementLog::Off, &main, &call);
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
    let while_open = call_answer_perennial(&h.pool, StatementLog::Off, &main, &call)
        .await
        .expect("the answer while the transaction is open");
    assert_eq!(while_open, CallAnswerOutcome::NotCommittedYet);
    tx.commit(deadline).await.expect("commit the caller");
    drop(conn);

    let answer = call_answer_perennial(&h.pool, StatementLog::Off, &main, &call)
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
                "DELETE FROM perennial.perennial_caller_commands WHERE command_id = $1",
                &[&call.command_id],
            )
            .await
            .expect("delete the record of the call");
    assert_eq!(lost, 1);
    let _marked =
        h.db.client()
            .execute(
                "INSERT INTO perennial.perennial_sweep_marks (record_kind, deleted_below) \
                 VALUES (1, clock_timestamp() + interval '1 hour') \
                 ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
                &[],
            )
            .await
            .expect("move the mark of the sweep");

    let answer = call_answer_perennial(&h.pool, StatementLog::Off, &main_database(), &call)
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
