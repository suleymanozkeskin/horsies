//! Live PostgreSQL tests of a recorded send, start and signal-or-start whose
//! argument the core refuses. The step records the `InvalidCallCode` and the
//! `CallField` that the conversion of the refusal gives, and the replay in the
//! next wake-up reads the same code and field from the record.

use crate::durable::frontier::DurableContext;
use crate::durable::recorded_calls::{
    DurableSignalOrStartRequest, RecordedRunRefusal, RecordedSend, RecordedSignalOrStart,
    RecordedSignalOrStartRefusal, RecordedStart, RecordedStartWithSignalRefusal,
};
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::signals::{
    approval, count, request, send, turn, until_hour, BodyFuture,
};
use crate::durable_test_support::signals_calls::{calls_fixture, keyed_start, park};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::refusal::CallField;
use perennial_core_store::history::enqueue::{TaskSendDeadline, TaskSendItem};
use perennial_core_store::workflow_engine::signals::{SignalDedup, SignalMatchKey};
use perennial_core_store::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartItem};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The durable function that makes the recorded calls.
const CALLER: &str = "dur.sig";

/// The failed steps of a run whose call recorded a refused argument.
const REFUSED_ARGUMENT_STEPS: &str =
    "SELECT count(*) FROM perennial.perennial_workflow_run_steps s \
     JOIN perennial.perennial_error_codes c ON c.error_code_id = s.outcome_error_code_id \
     WHERE s.workflow_run_id = $1 AND s.state = 5 AND c.code = 'STEP_INPUT_REFUSED'";

/// A time before the clock of every test database: a deadline at this time
/// is not after the due time of a call that is due now.
const LONG_AGO: &str = "2000-01-01T00:00:00Z";

/// One recorded call that the core refuses for an argument.
#[derive(Debug, Clone)]
enum RefusedCall {
    Send(TaskSendItem),
    Start(WorkflowStartItem),
    SignalOrStart(DurableSignalOrStartRequest),
}

/// The code and the field of each refusal that the calls of one wake-up read.
type Seen = Arc<Mutex<Vec<Vec<(InvalidCallCode, CallField)>>>>;

/// Makes `call` and gives the code and the field of its recorded refusal.
///
/// Panics: the call answers anything but a refused argument.
async fn refusal_of(
    ctx: &mut DurableContext,
    call: RefusedCall,
) -> Result<(InvalidCallCode, CallField), DurableBodyError> {
    let refused = match call {
        RefusedCall::Send(item) => match ctx.send(item).await? {
            RecordedSend::Refused(RecordedRunRefusal::InvalidCall { code, field, .. }) => {
                (code, field)
            }
            other => panic!("expected a refused argument of the send, got {other:?}"),
        },
        RefusedCall::Start(item) => match ctx.start(item).await? {
            RecordedStart::Refused(RecordedRunRefusal::InvalidCall { code, field, .. }) => {
                (code, field)
            }
            other => panic!("expected a refused argument of the start, got {other:?}"),
        },
        RefusedCall::SignalOrStart(request) => match ctx.signal_or_start(request).await? {
            RecordedSignalOrStart::Refused(RecordedSignalOrStartRefusal::Start(
                RecordedStartWithSignalRefusal::InvalidCall { code, field, .. },
            )) => (code, field),
            other => {
                panic!("expected a refused argument of the signal-or-start, got {other:?}")
            }
        },
    };
    Ok(refused)
}

/// Makes each call of `calls`, notes the refusals, then waits for `approval`.
async fn calls_then_waits(
    ctx: &mut DurableContext,
    calls: Vec<RefusedCall>,
    seen: Seen,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut refusals = Vec::with_capacity(calls.len());
    for call in calls {
        refusals.push(refusal_of(ctx, call).await?);
    }
    seen.lock().expect("seen").push(refusals);
    ctx.wait_first(&[approval()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

fn calls_turn(
    calls: &[RefusedCall],
    seen: &Seen,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    let (calls, seen) = (calls.to_vec(), Arc::clone(seen));
    move |ctx| Box::pin(calls_then_waits(ctx, calls, seen))
}

/// Makes `calls` in a wake-up of [`CALLER`], then signals the run and replays
/// them in its next wake-up. Gives the refusals of both wake-ups.
async fn refusals_of_the_call_and_the_replay(
    h: &GraphTestHarness,
    calls: &[RefusedCall],
) -> Vec<Vec<(InvalidCallCode, CallField)>> {
    let caller = h.start_graph(CALLER, 1, b"{}").await;
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    park(h, calls_turn(calls, &seen)).await;
    let recorded = i64::try_from(calls.len()).expect("a count of calls");
    assert_eq!(
        count(h, REFUSED_ARGUMENT_STEPS, caller).await,
        recorded,
        "each call records its refusal"
    );
    send(h, request(h, caller, CALLER, "approval", b"1"))
        .await
        .expect("delivered");
    let done = turn(h, calls_turn(calls, &seen)).await;
    assert!(
        matches!(done.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        done.outcome
    );
    assert_eq!(
        count(h, REFUSED_ARGUMENT_STEPS, caller).await,
        recorded,
        "the replay records nothing again"
    );
    let refusals = seen.lock().expect("seen").clone();
    assert_eq!(refusals.len(), 2, "the call and its replay");
    refusals
}

fn long_ago() -> chrono::DateTime<chrono::Utc> {
    LONG_AGO.parse().expect("a fixed time")
}

/// The send is due now, so only the statement that reads the clock of the
/// database finds that its `start_by` is not after its due time.
#[tokio::test]
async fn a_recorded_send_refused_at_its_statement_gives_its_code_and_field_on_the_call_and_the_replay(
) {
    let h = calls_fixture().await;
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"\"sent\"".to_vec());
    item.deadline = Some(TaskSendDeadline::At {
        instant: long_ago(),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let refusals = refusals_of_the_call_and_the_replay(&h, &[RefusedCall::Send(item)]).await;
    let refused = (InvalidCallCode::DeadlineNotAfterDueTime, CallField::StartBy);
    assert_eq!(refusals, vec![vec![refused], vec![refused]]);
    h.teardown().await;
}

/// The first start has a deadline of no length, which the core refuses before
/// any statement; the second is due now with a deadline long ago, which the
/// statement refuses.
#[tokio::test]
async fn a_recorded_start_refused_for_its_deadline_gives_its_code_and_field_on_the_call_and_the_replay(
) {
    let h = calls_fixture().await;
    let mut no_length =
        WorkflowStartItem::new("dur.peer", Some(1), h.workflow_class_id, b"{}".to_vec());
    no_length.deadline = WorkflowStartDeadline::AfterDue(Duration::ZERO);
    let mut passed = no_length.clone();
    passed.deadline = WorkflowStartDeadline::At(long_ago());
    let calls = [RefusedCall::Start(no_length), RefusedCall::Start(passed)];
    let refusals = refusals_of_the_call_and_the_replay(&h, &calls).await;
    let refused = (
        InvalidCallCode::DeadlineNotAfterDueTime,
        CallField::Deadline,
    );
    assert_eq!(
        refusals,
        vec![vec![refused, refused], vec![refused, refused]]
    );
    h.teardown().await;
}

fn signal_or_start_call(
    start: WorkflowStartItem,
    signal_name: &str,
) -> DurableSignalOrStartRequest {
    DurableSignalOrStartRequest {
        start,
        signal_name: signal_name.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    }
}

/// The first call refuses the deadline of its start, the second the empty
/// name of its signal, and the third a start with no key.
#[tokio::test]
async fn a_recorded_signal_or_start_refused_for_an_argument_gives_its_code_and_field_on_the_call_and_the_replay(
) {
    let h = calls_fixture().await;
    let mut no_length = keyed_start(&h, "dur.peer", "no-length", b"{}");
    no_length.deadline = WorkflowStartDeadline::AfterDue(Duration::ZERO);
    let mut no_key = keyed_start(&h, "dur.peer", "no-key", b"{}");
    no_key.once = None;
    let calls = [
        RefusedCall::SignalOrStart(signal_or_start_call(no_length, "ask")),
        RefusedCall::SignalOrStart(signal_or_start_call(
            keyed_start(&h, "dur.peer", "no-name", b"{}"),
            "",
        )),
        RefusedCall::SignalOrStart(signal_or_start_call(no_key, "ask")),
    ];
    let refusals = refusals_of_the_call_and_the_replay(&h, &calls).await;
    let refused = vec![
        (
            InvalidCallCode::DeadlineNotAfterDueTime,
            CallField::Deadline,
        ),
        (InvalidCallCode::NameInvalid, CallField::Payload),
        (InvalidCallCode::TextSizeOutOfRange, CallField::Key),
    ];
    assert_eq!(refusals, vec![refused.clone(), refused]);
    h.teardown().await;
}
