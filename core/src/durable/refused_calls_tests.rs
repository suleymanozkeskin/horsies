//! A context call that the core refuses, and a body that hides the refusal and
//! goes on. When the type of the call has no outcome for a refusal, the run is
//! quarantined with the refused call. When the refusal is an answer of the
//! call, each replay gives it again. A step whose deadline passed before its
//! start, or whose input is over the limit, is not refused: it ends failed, and
//! each replay reads that end.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use uuid::Uuid;

use super::context_wire_tests::{
    advance_past_the_sleep, app_with_database_steps, run_with, SLEEP_MICROS,
};
use super::database_step::DatabaseStepTx;
use super::host_contract_tests::{echo_request, journal, or_pend};
use super::replay::DurableReplayOp;
use super::semantics_tests::{send_approval, unblock};
use super::tests::DurableFixture;
use super::waits::{ReceivedSignal, SignalArrival, WaitFirstAnswer, WaitMember, WaitUntil};
use super::{
    CallInput, DurableBodyError, DurableBodyResult, DurableChildRequest, DurableHandle,
    DurableSleepRequest, DurableStepOutcome, DurableTaskBatch, DurableTaskBatchItem,
    DurableTaskRequest, DurableTurnOutcome, InlineStepConfig,
};
use crate::host::{
    AppCode, ContextCallName, DatabaseStepBody, DatabaseStepCall, DatabaseStepConfig,
    DatabaseStepFuture, DurableBody, DurableBodyFuture, DurableContextHandle,
};
use perennial_core_model::catalog::{
    BuiltInCode, DeadlineCause, InvalidCallCode, QuarantineReason,
};
use perennial_core_model::core::defaults::START_STEPS_ITEM_MAXIMUM;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendDeadline;
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalSendRequest,
};
use perennial_core_store::workflow_engine::start::ChildRunDeadline;
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

/// One context call, which gives the text of its refusal.
type RefusedCall = fn(DurableContextHandle) -> Pin<Box<dyn Future<Output = String> + Send>>;

/// A refused call, with its name and the code of the refusal.
struct Refused {
    name: ContextCallName,
    code: InvalidCallCode,
    call: RefusedCall,
}

impl Refused {
    fn new(name: ContextCallName, code: InvalidCallCode, call: RefusedCall) -> Self {
        Self { name, code, call }
    }
}

/// The text of the refusal that the body got, or of the other answer.
fn heard<T: Debug>(answer: Result<T, DurableBodyError>) -> String {
    match answer {
        Err(DurableBodyError::InvalidCall(cause)) => cause.text_with_code(),
        other => format!("{other:?}"),
    }
}

/// A plain value of one byte over the default limit of a stored value.
fn over_the_limit() -> Vec<u8> {
    let limit =
        usize::try_from(perennial_core_model::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES)
            .expect("the limit fits memory");
    vec![b'1'; limit + 1]
}

/// A batch start of one good item and one item with `input` and `deadline`.
async fn start_two(
    ctx: DurableContextHandle,
    input: Vec<u8>,
    deadline: Option<TaskSendDeadline>,
) -> String {
    let item = |plain_input: Vec<u8>, deadline| DurableTaskBatchItem {
        plain_input: plain_input.into(),
        priority_override: None,
        limit_key_json: None,
        end_hooks: Vec::new(),
        deadline,
    };
    let batch = DurableTaskBatch {
        task_name: "work.echo".to_owned(),
        items: vec![item(b"1".to_vec(), None), item(input, deadline)],
        items_after: 0,
        candidates:
            perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
    };
    heard(ctx.start_steps(batch).await)
}

/// The first item of a list with one item more than a list may have.
async fn start_a_part_of_too_many(ctx: DurableContextHandle) -> String {
    let batch = DurableTaskBatch {
        task_name: "work.echo".to_owned(),
        items: vec![DurableTaskBatchItem {
            plain_input: b"1".to_vec().into(),
            priority_override: None,
            limit_key_json: None,
            end_hooks: Vec::new(),
            deadline: None,
        }],
        items_after: START_STEPS_ITEM_MAXIMUM,
        candidates:
            perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
    };
    heard(ctx.start_steps(batch).await)
}

/// A database step body that a refused call never runs.
struct NeverRuns;

impl DatabaseStepBody for NeverRuns {
    fn run<'a, 'tx>(
        &self,
        _tx: DatabaseStepTx<'a, 'tx>,
        _plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        panic!("the step of a refused call runs no body")
    }
}

fn app() -> Arc<AppCode> {
    let name = RegisteredName::new("work.db".to_owned()).expect("a name");
    let body: Arc<dyn DatabaseStepBody> = Arc::new(NeverRuns);
    app_with_database_steps(BTreeMap::from([(name, body)]))
}

/// Calls of a step or a child whose deadline has no length: no clock makes
/// such a deadline a usable one.
fn starts_with_a_deadline_of_zero_length() -> Vec<Refused> {
    let too_early = InvalidCallCode::DeadlineNotAfterDueTime;
    vec![
        Refused::new(ContextCallName::StartStep, too_early, |ctx| {
            let mut request = echo_request();
            request.deadline = Some(TaskSendDeadline::AfterDue {
                duration: Duration::ZERO,
                scope: DeadlineScope::BeforeFirstAttempt,
            });
            Box::pin(async move { heard(ctx.start_step(request).await) })
        }),
        Refused::new(ContextCallName::StartSteps, too_early, |ctx| {
            let deadline = TaskSendDeadline::AfterDue {
                duration: Duration::ZERO,
                scope: DeadlineScope::BeforeFirstAttempt,
            };
            Box::pin(start_two(ctx, b"2".to_vec(), Some(deadline)))
        }),
        Refused::new(ContextCallName::StartChild, too_early, |ctx| {
            let mut request = DurableChildRequest::new("dur.child", b"{}".to_vec());
            request.deadline = ChildRunDeadline::AfterDue(Duration::ZERO);
            Box::pin(async move { heard(ctx.start_child(request).await) })
        }),
    ]
}

/// Calls that name what the segment or the workflow does not have, lists of steps
/// with too few or too many items, and a reply over the limit of a stored value.
fn calls_on_what_is_not_there() -> Vec<Refused> {
    vec![
        Refused::new(
            ContextCallName::StartSteps,
            InvalidCallCode::CountOutOfRange,
            |ctx| {
                let nothing = DurableTaskBatch {
                    task_name: "work.echo".to_owned(),
                    items: Vec::new(),
                    items_after: 0,
                    candidates:
                        perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
                };
                Box::pin(async move { heard(ctx.start_steps(nothing).await) })
            },
        ),
        Refused::new(
            ContextCallName::StartSteps,
            InvalidCallCode::CountOutOfRange,
            |ctx| Box::pin(start_a_part_of_too_many(ctx)),
        ),
        Refused::new(
            ContextCallName::StopSteps,
            InvalidCallCode::StepNotInSegment,
            |ctx| {
                let of_another_run = DurableHandle {
                    step_seq: 9,
                    kind: DurableStepKind::QueuedTask,
                    task_run_id: None,
                    child_workflow_run_id: None,
                };
                Box::pin(async move { heard(ctx.stop_steps(vec![of_another_run]).await) })
            },
        ),
        Refused::new(
            ContextCallName::Publish,
            InvalidCallCode::PublishedValueNotDeclared,
            |ctx| {
                Box::pin(async move {
                    heard(ctx.publish("not_declared".to_owned(), b"1".to_vec()).await)
                })
            },
        ),
        Refused::new(
            ContextCallName::Publish,
            InvalidCallCode::ValueTooLarge,
            |ctx| {
                Box::pin(
                    async move { heard(ctx.publish("status".to_owned(), over_the_limit()).await) },
                )
            },
        ),
        Refused::new(
            ContextCallName::Reply,
            InvalidCallCode::ValueTooLarge,
            |ctx| {
                let received = ReceivedSignal {
                    signal_seq: 1,
                    payload: Vec::new(),
                    match_key: None,
                    sent_at: Utc::now(),
                    dedup_digest: Uuid::from_u128(7),
                };
                Box::pin(async move { heard(ctx.reply(received, over_the_limit()).await) })
            },
        ),
    ]
}

/// The `until` of the waits of these tests.
fn a_minute() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::AfterDuration {
        duration_micros: SLEEP_MICROS,
    })
}

/// A wait for the first signal of `name` with a match key of `key_bytes` bytes.
async fn wait_for_signal(ctx: DurableContextHandle, name: &str, key_bytes: usize) -> String {
    let member = WaitMember::Signal(SignalArrival::Declared {
        name: name.to_owned(),
        match_key: SignalMatchKey::Key("k".repeat(key_bytes)),
    });
    heard(ctx.wait_first(vec![member], a_minute()).await)
}

/// Waits and a sleep whose arguments the core refuses.
fn waits_with_a_refused_argument() -> Vec<Refused> {
    vec![
        Refused::new(
            ContextCallName::WaitFirst,
            InvalidCallCode::TextSizeOutOfRange,
            |ctx| Box::pin(wait_for_signal(ctx, "approval", 256)),
        ),
        Refused::new(
            ContextCallName::WaitFirst,
            InvalidCallCode::SignalNotDeclared,
            |ctx| Box::pin(wait_for_signal(ctx, "not_declared", 1)),
        ),
        Refused::new(
            ContextCallName::WaitAll,
            InvalidCallCode::CountOutOfRange,
            |ctx| {
                Box::pin(
                    async move { heard(ctx.wait_all(Vec::new(), Vec::new(), a_minute()).await) },
                )
            },
        ),
        Refused::new(
            ContextCallName::Sleep,
            InvalidCallCode::DurationOutOfRange,
            |ctx| {
                let nothing = DurableSleepRequest::after(Duration::ZERO);
                Box::pin(async move { heard(ctx.sleep(nothing).await) })
            },
        ),
    ]
}

/// A body that hides the refusal of `call`, reads the time, sleeps a minute and
/// completes. `answers` gets what the call gave in each wake-up.
fn hides_the_refusal_and_goes_on(
    call: RefusedCall,
    answers: Arc<Mutex<Vec<String>>>,
) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let answers = Arc::clone(&answers);
        Box::pin(async move {
            let answer = call(ctx.clone()).await;
            answers.lock().expect("the lock").push(answer);
            let _time = ctx.now().await;
            let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
            let _slept = or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// Runs the next wake-up of `run`. It ends with a quarantine that names the
/// call of `refused` and the code of its refusal, and the journal is empty.
async fn assert_quarantined_with_the_refused_call(
    fx: &DurableFixture,
    run: Uuid,
    refused: &Refused,
    body: &dyn DurableBody,
) {
    let code = refused.code.as_str();
    assert_wake_up_quarantines_with(fx, run, (refused.name, code), body).await;
    let call = refused.name.text();
    let recorded = journal(fx, run).await;
    assert!(recorded.is_empty(), "ctx.{call} ({code}): {recorded:?}");
}

/// Runs the next wake-up of `run`. It ends with a quarantine that names the
/// refused call and the code of its refusal.
async fn assert_wake_up_quarantines_with(
    fx: &DurableFixture,
    run: Uuid,
    (name, code): (ContextCallName, &str),
    body: &dyn DurableBody,
) {
    let report = run_with(fx, &app(), body).await;
    let call = name.text();
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::WorkflowCodeRaised,
                ..
            }
        ),
        "ctx.{call} ({code}): {:?}",
        report.outcome
    );
    let detail = fx.quarantine_text(run).await;
    assert!(
        detail.contains(&format!("ctx.{call} is refused: "))
            && detail.contains(&format!("({code})")),
        "ctx.{call} ({code}): {detail}"
    );
}

/// Runs each call of `calls` in a body that hides its refusal. The run is
/// quarantined with the refused call and the later calls record nothing, so the
/// replay after an unblock meets the same call at the same place.
async fn assert_each_quarantines_its_run(calls: Vec<Refused>) {
    let fx = DurableFixture::new().await;
    for refused in calls {
        let run = fx.start_parent(b"{}").await;
        let body = hides_the_refusal_and_goes_on(refused.call, Arc::default());
        assert_quarantined_with_the_refused_call(&fx, run, &refused, &body).await;
        unblock(&fx, run).await;
        assert_quarantined_with_the_refused_call(&fx, run, &refused, &body).await;
    }
}

#[tokio::test]
async fn a_hidden_refusal_of_a_deadline_of_zero_length_quarantines_the_run() {
    assert_each_quarantines_its_run(starts_with_a_deadline_of_zero_length()).await;
}

#[tokio::test]
async fn a_hidden_refusal_of_a_stop_a_publish_or_a_reply_quarantines_the_run() {
    assert_each_quarantines_its_run(calls_on_what_is_not_there()).await;
}

#[tokio::test]
async fn a_hidden_refusal_of_a_wait_or_a_sleep_quarantines_the_run() {
    assert_each_quarantines_its_run(waits_with_a_refused_argument()).await;
}

/// A run that no database holds: the arguments of a call are checked first.
fn some_run() -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: Uuid::from_u128(7),
        retention_class_id: 1,
    }
}

/// Sends a signal with these keys.
async fn signal(
    ctx: DurableContextHandle,
    match_key: SignalMatchKey,
    dedup: SignalDedup,
) -> String {
    let request = SignalSendRequest {
        target: some_run(),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::any(),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key,
        dedup,
        request_id: mint_task_id().expect("an id"),
    };
    heard(ctx.signal(request).await)
}

/// Signals whose match key or dedup key is over its bound.
fn signals_with_a_refused_argument() -> Vec<Refused> {
    let too_long = InvalidCallCode::TextSizeOutOfRange;
    vec![
        Refused::new(ContextCallName::Signal, too_long, |ctx| {
            let key = SignalMatchKey::Key("k".repeat(256));
            Box::pin(signal(ctx, key, SignalDedup::ByRequestId))
        }),
        Refused::new(ContextCallName::Signal, too_long, |ctx| {
            let key = SignalDedup::ByKey("k".repeat(256));
            Box::pin(signal(ctx, SignalMatchKey::NoKey, key))
        }),
    ]
}

/// Commands on another run whose reason, window or version is refused.
fn commands_with_a_refused_argument() -> Vec<Refused> {
    vec![
        Refused::new(
            ContextCallName::RequestEnd,
            InvalidCallCode::TextSizeOutOfRange,
            |ctx| {
                let window = Duration::from_secs(1);
                Box::pin(
                    async move { heard(ctx.request_end(some_run(), window, String::new()).await) },
                )
            },
        ),
        Refused::new(
            ContextCallName::CommandWorkflowRun,
            InvalidCallCode::TextSizeOutOfRange,
            |ctx| {
                let pause = WorkflowRunCommandAction::Pause;
                Box::pin(async move {
                    heard(
                        ctx.command_workflow_run(some_run(), pause, String::new())
                            .await,
                    )
                })
            },
        ),
        Refused::new(
            ContextCallName::CommandWorkflowRun,
            InvalidCallCode::CountOutOfRange,
            |ctx| {
                let action = WorkflowRunCommandAction::MoveToVersion { version: 0 };
                Box::pin(async move {
                    let reason = "a move".to_owned();
                    heard(ctx.command_workflow_run(some_run(), action, reason).await)
                })
            },
        ),
        Refused::new(
            ContextCallName::CancelTaskRun,
            InvalidCallCode::TextSizeOutOfRange,
            |ctx| {
                let target = TaskRunLocation {
                    task_run_id: Uuid::from_u128(8),
                    retention_class_id: 1,
                };
                Box::pin(async move {
                    let scope = CancelScope::StopIfRunning;
                    heard(ctx.cancel_task_run(target, scope, String::new()).await)
                })
            },
        ),
    ]
}

/// The body handles the refusal of a signal or a command, and the run completes
/// over two wake-ups. The arguments are checked before the call takes a step
/// number, so the replay gives the same refusal and the journal holds the later
/// calls only.
#[tokio::test]
async fn a_refusal_that_is_an_answer_is_the_same_at_the_replay_and_the_run_completes() {
    let calls = signals_with_a_refused_argument()
        .into_iter()
        .chain(commands_with_a_refused_argument());
    for refused in calls {
        // The clock of the database moves on, so each round has a database of its own.
        let fx = DurableFixture::new().await;
        let call = refused.name.text();
        let run = fx.start_parent(b"{}").await;
        let answers = Arc::new(Mutex::new(Vec::new()));
        let body = hides_the_refusal_and_goes_on(refused.call, Arc::clone(&answers));
        let first = run_with(&fx, &app(), &body).await;
        assert!(
            matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
            "ctx.{call}: {:?}",
            first.outcome
        );
        advance_past_the_sleep(&fx).await;
        let second = run_with(&fx, &app(), &body).await;
        assert!(
            matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
            "ctx.{call}: {:?} with {}",
            second.outcome,
            fx.quarantine_text(run).await
        );
        let answers = answers.lock().expect("the lock").clone();
        let code = format!("({})", refused.code.as_str());
        assert_eq!(answers.len(), 2, "ctx.{call}: {answers:?}");
        assert_eq!(answers[0], answers[1], "ctx.{call}");
        assert!(answers[0].ends_with(&code), "ctx.{call}: {answers:?}");
        let steps: Vec<(i32, i16)> = journal(&fx, run)
            .await
            .iter()
            .map(|step| (step.0, step.1))
            .collect();
        let time = DurableStepKind::RecordedValue.to_db_code();
        let sleep = DurableStepKind::Sleep.to_db_code();
        assert_eq!(steps, [(1, time), (2, sleep)], "ctx.{call}");
    }
}

/// A call that takes a step number and gives the body an answer with no record
/// of the step would leave a hole that no replay can pass. The run is
/// quarantined with the call and the number, and the later call records nothing.
#[tokio::test]
async fn a_call_that_leaves_its_step_number_without_a_record_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let records_nothing = ctx.run_call(ContextCallName::Now, |context| {
                Box::pin(async move {
                    let _number = context.advance_cursor(&DurableReplayOp::Now).await?;
                    Ok(())
                })
            });
            let _hidden = records_nothing.await;
            let _later = ctx.new_id().await;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    };
    let report = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::JournalMismatch,
                ..
            }
        ),
        "{:?}",
        report.outcome
    );
    let detail = fx.quarantine_text(run).await;
    assert!(
        detail.contains("ctx.now took step 1 and left no record of it"),
        "{detail}"
    );
    let recorded = journal(&fx, run).await;
    assert!(recorded.is_empty(), "{recorded:?}");
}

/// How often a body replies to the signal that it took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Replies {
    Once,
    Twice,
}

/// A body that takes a signal and replies to it. It hides the refusal of its
/// second reply, reads the time, sleeps a minute and completes.
fn replies_to_an_approval(replies: Replies) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let approval = WaitMember::Signal(SignalArrival::Declared {
                name: "approval".to_owned(),
                match_key: SignalMatchKey::NoKey,
            });
            let answer = or_pend(ctx.wait_first(vec![approval], a_minute()).await).await?;
            let WaitFirstAnswer::SignalReceived { signal, .. } = answer else {
                panic!("the approval answers the wait: {answer:?}")
            };
            ctx.reply(signal.clone(), b"\"first\"".to_vec()).await?;
            match replies {
                Replies::Once => {}
                Replies::Twice => {
                    let _hidden = ctx.reply(signal, b"\"second\"".to_vec()).await;
                }
            }
            let _time = ctx.now().await;
            let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
            or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// A second reply to one signal writes nothing, so the run is quarantined with
/// the refused call at each replay, and code that replies once goes on after
/// an unblock.
#[tokio::test]
async fn a_hidden_second_reply_quarantines_the_run_until_the_code_replies_once() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let twice = replies_to_an_approval(Replies::Twice);
    let waits = run_with(&fx, &app(), &twice).await;
    assert!(
        matches!(waits.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?}",
        waits.outcome
    );
    send_approval(&fx, run).await;

    let succeeded = DurableStepState::Succeeded.to_db_code();
    let wait = (1, DurableStepKind::WaitFirst.to_db_code(), succeeded);
    let first_reply = (2, DurableStepKind::SignalReply.to_db_code(), succeeded);
    for _wake_up in 0..2 {
        let refused = (ContextCallName::Reply, "SIGNAL_ALREADY_REPLIED");
        assert_wake_up_quarantines_with(&fx, run, refused, &twice).await;
        assert_eq!(journal(&fx, run).await, [wait, first_reply]);
        unblock(&fx, run).await;
    }

    let once = replies_to_an_approval(Replies::Once);
    let goes_on = run_with(&fx, &app(), &once).await;
    assert!(
        matches!(goes_on.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?} with {}",
        goes_on.outcome,
        fx.quarantine_text(run).await
    );
    advance_past_the_sleep(&fx).await;
    let ends = run_with(&fx, &app(), &once).await;
    assert!(
        matches!(ends.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?} with {}",
        ends.outcome,
        fx.quarantine_text(run).await
    );
}

/// A task step whose named deadline was an hour ago.
fn late_echo() -> DurableTaskRequest {
    let mut request = echo_request();
    request.deadline = Some(TaskSendDeadline::At {
        instant: Utc::now() - chrono::Duration::hours(1),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    request
}

/// A body that starts a late step and reads its end, runs another late step,
/// sleeps a minute and completes. `ends` gets the two ends of each wake-up.
fn runs_two_late_steps(ends: Arc<Mutex<Vec<[DurableStepOutcome; 2]>>>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let ends = Arc::clone(&ends);
        Box::pin(async move {
            let started = ctx.start_step(late_echo()).await?;
            let of_the_started = or_pend(ctx.await_step(started).await).await?;
            let of_the_run = or_pend(ctx.run_step(late_echo()).await).await?;
            ends.lock()
                .expect("the lock")
                .push([of_the_started, of_the_run]);
            let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
            or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// The clock decides that a named deadline passed before the start of its step,
/// so the call is not refused. The step ends failed with the cause that a graph
/// node has for the same fact, no task run is written, and the replay reads the
/// recorded end.
#[tokio::test]
async fn a_step_whose_named_deadline_passed_before_its_start_ends_failed_at_each_replay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let ends = Arc::new(Mutex::new(Vec::new()));
    let body = runs_two_late_steps(Arc::clone(&ends));
    let first = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?} with {}",
        first.outcome,
        fx.quarantine_text(run).await
    );
    advance_past_the_sleep(&fx).await;
    let second = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?} with {}",
        second.outcome,
        fx.quarantine_text(run).await
    );

    let ends = ends.lock().expect("the lock").clone();
    assert_eq!(ends.len(), 2, "one entry for each wake-up: {ends:?}");
    assert_eq!(ends[0], ends[1], "the replay gives the recorded ends");
    for end in &ends[0] {
        assert!(
            matches!(
                end,
                DurableStepOutcome::Failed {
                    error_code,
                    ended_at: Some(_),
                    deadline_cause: Some(DeadlineCause::DeadlinePassedBeforeAttempt),
                    ..
                } if error_code == "DEADLINE_PASSED_BEFORE_ATTEMPT"
            ),
            "{end:?}"
        );
    }
    let failed = DurableStepState::Failed.to_db_code();
    let task_step = DurableStepKind::QueuedTask.to_db_code();
    let sleep = (
        3,
        DurableStepKind::Sleep.to_db_code(),
        DurableStepState::Succeeded.to_db_code(),
    );
    assert_eq!(
        journal(&fx, run).await,
        [(1, task_step, failed), (2, task_step, failed), sleep]
    );
    assert_eq!(task_runs_of(&fx, run).await, 0);
}

/// The ends of one step of each kind whose input is over the limit: a queued step,
/// the second item of a list, a child, an inline step and a database step.
async fn ends_of_oversized_starts(
    ctx: &DurableContextHandle,
) -> Result<Vec<DurableStepOutcome>, DurableBodyError> {
    let echo = DurableTaskRequest::new("work.echo", over_the_limit());
    let queued = ctx.start_step(echo).await?;
    let item = DurableTaskBatchItem {
        plain_input: over_the_limit().into(),
        priority_override: None,
        limit_key_json: None,
        end_hooks: Vec::new(),
        deadline: None,
    };
    let list = DurableTaskBatch {
        task_name: "work.echo".to_owned(),
        items: vec![item],
        items_after: 0,
        candidates:
            perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
    };
    let listed = ctx.start_steps(list).await?;
    let child = DurableChildRequest::new("dur.child", over_the_limit());
    let child = ctx.start_child(child).await?;
    let mut ends = Vec::new();
    for handle in [vec![queued], listed, vec![child]].concat() {
        ends.push(or_pend(ctx.await_step(handle).await).await?);
    }
    let inline = ctx.inline_step(
        "work.inline".to_owned(),
        over_the_limit(),
        InlineStepConfig::default(),
        Vec::new(),
        |input| async move { Ok(input) },
    );
    ends.push(inline.await?);
    let in_transaction = DatabaseStepCall {
        task_name: "work.db".to_owned(),
        plain_input: over_the_limit().into(),
        config: DatabaseStepConfig::default(),
        end_hooks: Vec::new(),
    };
    ends.push(ctx.run_database_step(in_transaction).await?);
    Ok(ends)
}

/// A body that notes the ends of its oversized starts, sleeps and completes.
fn notes_oversized_starts(ends: Arc<Mutex<Vec<Vec<DurableStepOutcome>>>>) -> impl DurableBody {
    move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let ends = Arc::clone(&ends);
        Box::pin(async move {
            let of_this_wake_up = ends_of_oversized_starts(&ctx).await?;
            ends.lock().expect("the lock").push(of_this_wake_up);
            let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
            or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    }
}

/// An input over the limit of a stored value ends its step as failed, as at a
/// node of a graph: the body decides what follows. The end is in the record, so
/// the replay gives it again after an operator raised the limit.
#[tokio::test]
async fn a_step_with_an_oversized_input_ends_failed_and_the_replay_keeps_that_end() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let ends = Arc::new(Mutex::new(Vec::new()));
    let body = notes_oversized_starts(Arc::clone(&ends));
    let first = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(first.outcome, DurableTurnOutcome::Suspend { .. }),
        "{:?} with {}",
        first.outcome,
        fx.quarantine_text(run).await
    );
    fx.db
        .client()
        .batch_execute(
            "UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 16777216",
        )
        .await
        .expect("raise the limit");
    advance_past_the_sleep(&fx).await;
    let second = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?} with {}",
        second.outcome,
        fx.quarantine_text(run).await
    );

    let ends = ends.lock().expect("the lock").clone();
    assert_eq!(ends.len(), 2, "one entry for each wake-up: {ends:?}");
    assert_eq!(ends[0], ends[1], "the replay gives the recorded ends");
    let refused = BuiltInCode::StepInputRefused.as_str();
    for end in &ends[0] {
        assert!(
            matches!(
                end,
                DurableStepOutcome::Failed { error_code, error_message: Some(message), .. }
                    if error_code == refused && message.contains("is above the limit of")
            ),
            "{end:?}"
        );
    }
    let failed = DurableStepState::Failed.to_db_code();
    let kinds = [
        DurableStepKind::QueuedTask,
        DurableStepKind::QueuedTask,
        DurableStepKind::ChildWorkflow,
        DurableStepKind::InlineTask,
        DurableStepKind::DatabaseTask,
    ];
    let steps: Vec<(i32, i16, i16)> = (1..)
        .zip(kinds.map(|kind| (kind.to_db_code(), failed)))
        .map(|(step_seq, (kind, state))| (step_seq, kind, state))
        .collect();
    assert_eq!(journal(&fx, run).await[..5], steps);
    assert_eq!(task_runs_of(&fx, run).await, 0);
}

/// A child with an input over the limit has no run, but its handle names the id
/// that the run would have, as for each other refused child: in the first wake-up
/// and in the replay. A client makes the ref of the child from it.
#[tokio::test]
async fn the_handle_of_a_child_with_an_oversized_input_names_the_same_run_at_each_replay() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let handles = Arc::new(Mutex::new(Vec::new()));
    let body = {
        let handles = Arc::clone(&handles);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let handles = Arc::clone(&handles);
            Box::pin(async move {
                let child = DurableChildRequest::new("dur.child", over_the_limit());
                let handle = ctx.start_child(child).await?;
                handles.lock().expect("the lock").push(handle);
                let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
                or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let _suspended = run_with(&fx, &app(), &body).await;
    advance_past_the_sleep(&fx).await;
    let second = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?} with {}",
        second.outcome,
        fx.quarantine_text(run).await
    );
    let handles = handles.lock().expect("the lock").clone();
    assert_eq!(handles.len(), 2, "one for each wake-up");
    assert!(handles[0].child_workflow_run_id.is_some(), "{handles:?}");
    assert_eq!(handles[0], handles[1]);
}

/// How a body starts work whose target the definitions do not hold.
#[derive(Debug, Clone, Copy)]
enum UnlistedStart {
    Step,
    List,
    Child,
    Inline,
    Database,
}

impl UnlistedStart {
    const ALL: [Self; 5] = [
        Self::Step,
        Self::List,
        Self::Child,
        Self::Inline,
        Self::Database,
    ];

    /// Starts the work with an input over the limit.
    async fn call(self, ctx: &DurableContextHandle) -> Result<(), DurableBodyError> {
        let task = || "work.not_defined".to_owned();
        match self {
            Self::Step => {
                let request = DurableTaskRequest::new(task(), over_the_limit());
                let _step = ctx.start_step(request).await?;
            }
            Self::List => {
                let item = DurableTaskBatchItem {
                    plain_input: over_the_limit().into(),
                    priority_override: None,
                    limit_key_json: None,
                    end_hooks: Vec::new(),
                    deadline: None,
                };
                let list = DurableTaskBatch {
                    task_name: task(),
                    items: vec![item],
                    items_after: 0,
                    candidates:
                        perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
                };
                let _steps = ctx.start_steps(list).await?;
            }
            Self::Child => {
                let child = DurableChildRequest::new("dur.not_defined", over_the_limit());
                let _child = ctx.start_child(child).await?;
            }
            Self::Inline => {
                let config = InlineStepConfig::default();
                let echo = |input| async move { Ok(input) };
                let _end = ctx
                    .inline_step(task(), over_the_limit(), config, Vec::new(), echo)
                    .await?;
            }
            Self::Database => {
                let step = DatabaseStepCall {
                    task_name: task(),
                    plain_input: over_the_limit().into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                };
                let _end = ctx.run_database_step(step).await?;
            }
        }
        Ok(())
    }
}

/// A target outside the definitions holds the run in each form of a start, also
/// when the input is over the limit: the wrong definition does not hide behind the
/// refused input, and no step is written.
#[tokio::test]
async fn an_oversized_input_does_not_hide_a_target_outside_the_definitions() {
    let fx = DurableFixture::new().await;
    for start in UnlistedStart::ALL {
        let run = fx.start_parent(b"{}").await;
        let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
            Box::pin(async move {
                start.call(&ctx).await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        };
        let report = run_with(&fx, &app(), &body).await;
        assert!(
            matches!(
                report.outcome,
                DurableTurnOutcome::Quarantined {
                    reason: QuarantineReason::StepNotInDefinitions,
                    ..
                }
            ),
            "{start:?}: {:?} with {}",
            report.outcome,
            fx.quarantine_text(run).await
        );
        assert!(journal(&fx, run).await.is_empty(), "{start:?} wrote a step");
    }
}

/// The queued starts and the child start of `ctx`, each with an input above the
/// stored maximum, and their ends.
async fn ends_of_starts_above_the_maximum(
    ctx: &DurableContextHandle,
) -> Result<Vec<DurableStepOutcome>, DurableBodyError> {
    let above = || CallInput::AboveStoredMaximum;
    let queued = ctx
        .start_step(DurableTaskRequest::new("work.echo", above()))
        .await?;
    let item = DurableTaskBatchItem {
        plain_input: above(),
        priority_override: None,
        limit_key_json: None,
        end_hooks: Vec::new(),
        deadline: None,
    };
    let list = DurableTaskBatch {
        task_name: "work.echo".to_owned(),
        items: vec![item],
        items_after: 0,
        candidates:
            perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
    };
    let listed = ctx.start_steps(list).await?;
    let child = ctx
        .start_child(DurableChildRequest::new("dur.child", above()))
        .await?;
    let mut ends = Vec::new();
    for handle in [vec![queued], listed, vec![child]].concat() {
        ends.push(or_pend(ctx.await_step(handle).await).await?);
    }
    Ok(ends)
}

/// A client does not write an input above the stored maximum to its end: it names
/// the fact only. The step ends as one above the limit does, and the replay finds
/// the same call.
#[tokio::test]
async fn a_start_with_an_input_above_the_stored_maximum_ends_failed_and_the_replay_keeps_that_end()
{
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let ends = Arc::new(Mutex::new(Vec::new()));
    let body = {
        let ends = Arc::clone(&ends);
        move |ctx: DurableContextHandle| -> DurableBodyFuture {
            let ends = Arc::clone(&ends);
            Box::pin(async move {
                let of_this_wake_up = ends_of_starts_above_the_maximum(&ctx).await?;
                ends.lock().expect("the lock").push(of_this_wake_up);
                let minute = Duration::from_micros(SLEEP_MICROS.unsigned_abs());
                or_pend(ctx.sleep(DurableSleepRequest::after(minute)).await).await?;
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        }
    };
    let _suspended = run_with(&fx, &app(), &body).await;
    advance_past_the_sleep(&fx).await;
    let second = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(second.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?} with {}",
        second.outcome,
        fx.quarantine_text(run).await
    );
    let ends = ends.lock().expect("the lock").clone();
    assert_eq!(ends.len(), 2, "one entry for each wake-up: {ends:?}");
    assert_eq!(ends[0], ends[1], "the replay gives the recorded ends");
    for end in &ends[0] {
        assert!(
            matches!(
                end,
                DurableStepOutcome::Failed { error_code, error_message: Some(message), .. }
                    if error_code == BuiltInCode::StepInputRefused.as_str()
                        && message.contains("the most that one value can have")
            ),
            "{end:?}"
        );
    }
    assert_eq!(task_runs_of(&fx, run).await, 0);
}

/// The number of task runs of the steps of `run`.
async fn task_runs_of(fx: &DurableFixture, run: Uuid) -> i64 {
    fx.db
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the task runs")
        .get(0)
}

/// Sends a waiting `work.echo` task run, advances the database clock by 2 days,
/// drops its earlier `perennial_task_run_ends` leaf, and runs a maintenance pass
/// (which covers today and ahead, not the earlier window).
async fn send_waiting_echo_with_dropped_earlier_ends_leaf(fx: &DurableFixture) -> TaskRunLocation {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
    use perennial_core_store::history::commands::CoverageOptions;
    use perennial_core_store::history::ddl::runtime_names::period_leaf_name;
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    use perennial_core_store::history::periods::uuid_utc_date;

    let item = TaskSendItem::new("work.echo", fx.task_rc_id, b"{}".to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepared");
    let task_run_id = match send_task(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sent")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let lower_id: Uuid = fx
        .db
        .client()
        .query_one(
            "SELECT lower_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&fx.task_rc_id, &task_run_id],
        )
        .await
        .expect("find covering range")
        .get(0);
    let lower_date = uuid_utc_date(lower_id).expect("range lower date");
    let ends_leaf =
        period_leaf_name("perennial_task_run_ends", fx.task_rc_id, lower_date).expect("leaf name");

    fx.db
        .client()
        .execute(
            "SELECT perennial.perennial_test_clock_advance(interval '2 days')",
            &[],
        )
        .await
        .expect("advance test clock");
    fx.db
        .client()
        .batch_execute(&format!("DROP TABLE perennial.{};", ends_leaf.as_str()))
        .await
        .expect("drop earlier end leaf");
    let _report =
        ensure_partition_coverage(&fx.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("maintenance covers today and ahead");
    TaskRunLocation {
        task_run_id,
        retention_class_id: fx.task_rc_id,
    }
}

/// Cancelling a waiting task run whose `perennial_task_run_ends` leaf is lost in
/// an earlier open window quarantines the calling durable workflow run with
/// `STEP_START_DEPLOYMENT_PROBLEM` (`DATABASE_PARTITION_MISSING`) instead of
/// deferring forever.
#[tokio::test]
async fn a_durable_cancel_of_a_task_run_with_an_uncovered_lost_end_leaf_quarantines_the_run() {
    use perennial_core_model::catalog::{DeployCode, WorkflowRunState};

    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let target = send_waiting_echo_with_dropped_earlier_ends_leaf(&fx).await;

    let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _cancelled = ctx
                .cancel_task_run(
                    target,
                    CancelScope::StopIfRunning,
                    "earlier-leaf-lost".to_owned(),
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    };

    let report = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(
            report.outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::StepStartDeploymentProblem,
                ..
            }
        ),
        "{:?} with {}",
        report.outcome,
        fx.quarantine_text(run).await
    );
    assert_eq!(
        fx.read_run_state_and_quarantine(run).await,
        (
            WorkflowRunState::Quarantined.to_db_code(),
            Some(QuarantineReason::StepStartDeploymentProblem.to_db_code()),
        )
    );
    let detail = fx.quarantine_text(run).await;
    let stored: serde_json::Value = serde_json::from_str(&detail).expect("detail is JSON");
    assert_eq!(
        stored["reason"], "STEP_START_DEPLOYMENT_PROBLEM",
        "{detail}"
    );
    assert_eq!(stored["step_seq"], 1, "{detail}");
    assert_eq!(stored["call"], "CANCEL_TASK_RUN", "{detail}");
    assert_eq!(
        stored["deploy_code"],
        DeployCode::DatabasePartitionMissing.as_str(),
        "{detail}"
    );
}

/// Sends a waiting `work.echo` task run in today's open window and drops its
/// `perennial_task_run_ends` leaf while maintenance still covers that window.
async fn send_waiting_echo_with_dropped_todays_ends_leaf(fx: &DurableFixture) -> TaskRunLocation {
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::enqueue_task::{
        send_task, NoticeDrain, SendItemOutcome, SendMode,
    };
    use perennial_core_store::history::ddl::runtime_names::period_leaf_name;
    use perennial_core_store::history::enqueue::{
        prepare_task_send, PrepareSendConfig, TaskSendItem,
    };
    use perennial_core_store::history::periods::uuid_utc_date;

    let item = TaskSendItem::new("work.echo", fx.task_rc_id, b"{}".to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepared");
    let task_run_id = match send_task(
        &fx.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("sent")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let lower_id: Uuid = fx
        .db
        .client()
        .query_one(
            "SELECT lower_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&fx.task_rc_id, &task_run_id],
        )
        .await
        .expect("find covering range")
        .get(0);
    let lower_date = uuid_utc_date(lower_id).expect("range lower date");
    let ends_leaf =
        period_leaf_name("perennial_task_run_ends", fx.task_rc_id, lower_date).expect("leaf name");
    fx.db
        .client()
        .batch_execute(&format!("DROP TABLE perennial.{};", ends_leaf.as_str()))
        .await
        .expect("drop today end leaf");
    TaskRunLocation {
        task_run_id,
        retention_class_id: fx.task_rc_id,
    }
}

/// Cancelling a waiting task run whose `perennial_task_run_ends` leaf is missing
/// in today's maintenance-covered window defers via
/// `DeferredCallCause::TaskRunEndLeafMissing` (suspending with a due time, no
/// quarantine) and succeeds once maintenance recreates the leaf.
#[tokio::test]
async fn a_durable_cancel_of_a_task_run_with_a_covered_missing_end_leaf_defers_and_succeeds_after_maintenance(
) {
    use crate::durable::recorded_calls::RecordedTaskRunCancel;
    use perennial_core_store::broker::core_rows::StatementLog;
    use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
    use perennial_core_store::history::commands::CoverageOptions;

    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let target = send_waiting_echo_with_dropped_todays_ends_leaf(&fx).await;

    let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let cancelled = ctx
                .cancel_task_run(
                    target,
                    CancelScope::StopIfRunning,
                    "covered-leaf-missing".to_owned(),
                )
                .await?;
            assert!(
                matches!(cancelled, RecordedTaskRunCancel::Applied { .. }),
                "expected Applied after maintenance, got {cancelled:?}"
            );
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    };

    let deferred = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(
            deferred.outcome,
            DurableTurnOutcome::Suspend {
                steps_recorded: 0,
                next_due_at: Some(_),
            }
        ),
        "covered missing end leaf must defer with due time: {:?}",
        deferred.outcome
    );

    let _report =
        ensure_partition_coverage(&fx.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("maintenance recreates today end leaf");
    fx.db
        .client()
        .execute(
            "SELECT perennial.perennial_test_clock_advance(interval '60 seconds')",
            &[],
        )
        .await
        .expect("advance clock past defer delay");

    let completed = run_with(&fx, &app(), &body).await;
    assert!(
        matches!(completed.outcome, DurableTurnOutcome::Completed { .. }),
        "expected Completed after maintenance, got {:?}",
        completed.outcome
    );
}
