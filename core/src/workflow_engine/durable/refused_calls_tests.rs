//! A context call that the core refuses, and a body that hides the refusal and
//! goes on. When the type of the call has no outcome for a refusal, the run is
//! quarantined with the refused call. When the refusal is an answer of the
//! call, each replay gives it again.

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
use super::semantics_tests::unblock;
use super::tests::DurableFixture;
use super::waits::{ReceivedSignal, SignalArrival, WaitMember, WaitUntil};
use super::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableHandle, DurableSleepRequest,
    DurableStepKind, DurableTaskRequest, DurableTurnOutcome, InlineStepConfig,
};
use crate::broker::task_run_cancel::CancelScope;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{InvalidCallCode, QuarantineReason};
use crate::core::history::enqueue::TaskSendDeadline;
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::task::DeadlineScope;
use crate::host::{
    AppCode, ContextCallName, DatabaseStepBody, DatabaseStepCall, DatabaseStepConfig,
    DatabaseStepFuture, DurableBody, DurableBodyFuture, DurableContextHandle,
};
use crate::refusal::RegisteredName;
use crate::workflow_engine::change_waiters::TaskRunLocation;
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::signals::{SignalDedup, SignalMatchKey, SignalSendRequest};
use crate::workflow_engine::start::WorkflowStartDeadline;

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
    let limit = usize::try_from(crate::core::defaults::DEFAULT_STORED_VALUE_LIMIT_BYTES)
        .expect("the limit fits memory");
    vec![b'1'; limit + 1]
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

/// Calls of a step or a child whose input is over the limit of a stored value.
fn starts_with_an_oversized_input() -> Vec<Refused> {
    let too_large = InvalidCallCode::ValueTooLarge;
    vec![
        Refused::new(ContextCallName::StartStep, too_large, |ctx| {
            let request = DurableTaskRequest::new("work.echo", over_the_limit());
            Box::pin(async move { heard(ctx.start_step(request).await) })
        }),
        Refused::new(ContextCallName::StartChild, too_large, |ctx| {
            let request = DurableChildRequest::new("dur.child", over_the_limit());
            Box::pin(async move { heard(ctx.start_child(request).await) })
        }),
        Refused::new(ContextCallName::RunInlineStep, too_large, |ctx| {
            Box::pin(async move {
                let step = ctx.inline_step(
                    "work.inline".to_owned(),
                    over_the_limit(),
                    InlineStepConfig::default(),
                    Vec::new(),
                    |input| async move { Ok(input) },
                );
                heard(step.await)
            })
        }),
        Refused::new(ContextCallName::RunDatabaseStep, too_large, |ctx| {
            let step = DatabaseStepCall {
                task_name: "work.db".to_owned(),
                plain_input: over_the_limit(),
                config: DatabaseStepConfig::default(),
                end_hooks: Vec::new(),
            };
            Box::pin(async move { heard(ctx.run_database_step(step).await) })
        }),
    ]
}

/// Calls of a step or a child whose deadline is before its start.
fn starts_after_their_deadline() -> Vec<Refused> {
    let too_early = InvalidCallCode::DeadlineNotAfterDueTime;
    vec![
        Refused::new(ContextCallName::StartStep, too_early, |ctx| {
            let mut request = echo_request();
            request.deadline = Some(TaskSendDeadline::At {
                instant: Utc::now() - chrono::Duration::hours(1),
                scope: DeadlineScope::BeforeFirstAttempt,
            });
            Box::pin(async move { heard(ctx.start_step(request).await) })
        }),
        Refused::new(ContextCallName::StartChild, too_early, |ctx| {
            let mut request = DurableChildRequest::new("dur.child", b"{}".to_vec());
            request.deadline = WorkflowStartDeadline::At(Utc::now() - chrono::Duration::hours(1));
            Box::pin(async move { heard(ctx.start_child(request).await) })
        }),
    ]
}

/// Calls that name what the segment or the workflow does not have, and a reply
/// over the limit of a stored value.
fn calls_on_what_is_not_there() -> Vec<Refused> {
    vec![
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
    let report = run_with(fx, &app(), body).await;
    let call = refused.name.text();
    let code = refused.code.as_str();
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
    let recorded = journal(fx, run).await;
    assert!(recorded.is_empty(), "ctx.{call} ({code}): {recorded:?}");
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
async fn a_hidden_refusal_of_an_oversized_step_input_quarantines_the_run() {
    assert_each_quarantines_its_run(starts_with_an_oversized_input()).await;
}

#[tokio::test]
async fn a_hidden_refusal_of_a_deadline_before_the_start_quarantines_the_run() {
    assert_each_quarantines_its_run(starts_after_their_deadline()).await;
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
        expected_workflow_name: None,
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
    let fx = DurableFixture::new().await;
    let calls = signals_with_a_refused_argument()
        .into_iter()
        .chain(commands_with_a_refused_argument());
    for refused in calls {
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
