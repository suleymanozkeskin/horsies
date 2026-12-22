//! Live PostgreSQL tests of the time of a call in its caller's transaction: a
//! call that runs long after its transaction began, and a read of the answer
//! of a held call while its caller commits.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;

use chrono::{Duration, Utc};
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
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendItem,
};
use crate::core::history::identity::uuid7::{mint_task_id, mint_task_id_at};
use crate::core::history::rerun::caller::OwnTransaction;
use crate::core::task::send_types::SendOnce;
use crate::db::step_gate::{with_step_gate, SessionIndex, StepArrival, StepGate};
use crate::db::{IsolationLevel, Transaction, TypedStatement, WorkDeadline};
use crate::operations::caller::runner::CallerRun;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    prepare_signal, prepare_signal_or_start, PreparedSignal, PreparedSignalOrStart, SignalDedup,
    SignalMatchKey, SignalOrStartRequest, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PreparedWorkflowStart, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::inline::apply_start_inline_in_caller;
use crate::workflow_engine::start_statement::StartLineage;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("caller_timing_tests_checkout", "SELECT 1", &[]);

/// The workflow of these tests, and its signal.
const WORKFLOW: &str = "wf.sig";
const SIGNAL: &str = "ask";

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
    let workflow = WorkflowSpecConfig::graph(WORKFLOW).with_signal(SIGNAL, 4);
    GraphTestHarness::new(HarnessConfig::default().with_workflow(workflow)).await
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
        expected_workflow_name: Some(WORKFLOW.to_owned()),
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

#[tokio::test]
async fn a_held_call_of_a_committed_caller_without_its_record_has_no_answer() {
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
            .expect("lose the record of the call");
    assert_eq!(lost, 1);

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
