//! The calls of the client that go through the core: each builds its request (`wire`), runs it through the link, and
//! maps the answer and the refusal to the v9 types.

use std::time::Duration;

use chrono::{DateTime, Utc};
use horsies_core::client::CancellationToken;
use horsies_core::operations::reads::{
    ExpectedDefinition, ReadTaskState, TaskWaitAnswer, PublicTaskRunEnd, PublicTaskRunLifecycle,
    PublicTaskRunState,
};
use horsies_core::operations::reads::task_wait::WaitTaskRun;
use horsies_core::operations::sends::task_send::{SendItemOutcome, SendTask};
use horsies_core::operations::reads::{TaskRunEndCause as CoreEndCause, TaskRunOrigin};

use crate::app::*;
use crate::definitions::{HorsiesError, Once, TaskCall, Value};
use crate::refusal_map::{any_refusal_of_struct, refusal_of, FromAnyRefusal};
use crate::results::*;
use crate::runs::*;
use crate::wire;

// ---------------------------------------------------------------------------------------------------------------------
// serve
// ---------------------------------------------------------------------------------------------------------------------

/// Runs the worker of `client` until a stop signal (`SIGINT` or `SIGTERM`) or a drain request.
pub(crate) async fn serve(client: &Client) -> Result<WorkerStopped, InfrastructureRefusal> {
    let stop = CancellationToken::new();
    let signals = tokio::spawn(wait_for_stop_signal(stop.clone()));
    let served = crate::link::with_v9_defects(client.shared.link.core().serve(stop)).await;
    signals.abort();
    match served {
        Ok(stopped) => Ok(WorkerStopped {
            cause: match stopped.cause {
                horsies_core::client::WorkerStopCause::StopSignal => WorkerStopCause::StopSignal,
                horsies_core::client::WorkerStopCause::DrainRequest => WorkerStopCause::DrainRequest,
            },
            stopped_at: stopped.stopped_at,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

#[cfg(unix)]
async fn wait_for_stop_signal(stop: CancellationToken) {
    use tokio::signal::unix::{signal, SignalKind};
    let (Ok(mut interrupt), Ok(mut terminate)) = (signal(SignalKind::interrupt()), signal(SignalKind::terminate())) else {
        return;
    };
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    stop.cancel();
}

#[cfg(not(unix))]
async fn wait_for_stop_signal(stop: CancellationToken) {
    if tokio::signal::ctrl_c().await.is_ok() {
        stop.cancel();
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// send of a task
// ---------------------------------------------------------------------------------------------------------------------

/// The run of a send answer, as the typed ref of `call`.
fn sent_ref<In: Value, T: Value, E: HorsiesError>(task_name: &'static str, id: uuid::Uuid) -> TaskRunRef<In, T, E> {
    TaskRunRef::of_parts(
        TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
        task_name.to_owned(),
        RefCodec::typed(),
    )
}

/// Sends `call`, with the idempotency key `key` when it has one. `R` is the refusal enum of the call.
pub(crate) async fn send_task<In: Value, T: Value, E: HorsiesError, R: FromAnyRefusal>(
    client: &Client,
    call: TaskCall<In, T, E>,
    key: Option<Once>,
) -> Result<Sent<TaskRunRef<In, T, E>>, R> {
    let name = if key.is_some() { CallName::Send } else { CallName::Send };
    let request = match wire::send_task_request(&client.shared.registry, &call, key.as_ref(), name) {
        Ok(request) => request,
        Err(invalid) => return Err(any_refusal_of_struct(AnyRefusalKind::InvalidCall(invalid))),
    };
    let answer = match client.shared.link.run::<SendTask>(request).await {
        Ok(answer) => answer,
        Err(refusal) => return Err(refusal_of(refusal)),
    };
    let (id, replayed) = match answer.item {
        SendItemOutcome::Sent { task_run_id, .. } => (task_run_id, false),
        SendItemOutcome::Replayed { task_run_id, .. } => (task_run_id, true),
    };
    Ok(Sent { run: sent_ref(call.task_name(), id), replayed })
}

// ---------------------------------------------------------------------------------------------------------------------
// the reads of a task run
// ---------------------------------------------------------------------------------------------------------------------

fn expected_of(name: &str) -> Result<ExpectedDefinition, InvalidCall> {
    match name.is_empty() {
        true => Ok(ExpectedDefinition::Any),
        false => Ok(ExpectedDefinition::Named(wire::registered_name(CallName::Wait, "run", name)?)),
    }
}

fn subject_of_run(call: CallName, id: &TaskRunId) -> RefusalSubject {
    RefusalSubject { call, target: Some(RefusalTarget::Run(RunId::Task(id.clone()))) }
}

fn value_erased(call: CallName, id: &TaskRunId) -> ValueErased {
    ValueErased { subject: subject_of_run(call, id), detail: "the key of the value was destroyed".to_owned() }
}

/// The value of a stored value, or the refusal that it is erased.
fn read_stored<V>(
    call: CallName,
    id: &TaskRunId,
    stored: Option<horsies_core::operations::reads::DecodedValue>,
    read: fn(&[u8]) -> Result<V, String>,
) -> Result<V, ReadStoredError> {
    match stored {
        Some(horsies_core::operations::reads::DecodedValue::Decoded(bytes)) => {
            read(&bytes).map_err(|cause| crate::link::defect(format!("{call:?}"), format!("a stored value does not read as its type: {cause}")))
        }
        Some(horsies_core::operations::reads::DecodedValue::Erased(_)) => Err(ReadStoredError::Erased(value_erased(call, id))),
        None => crate::link::defect(format!("{call:?}"), "an ended run holds no stored value".to_owned()),
    }
}

enum ReadStoredError {
    Erased(ValueErased),
}

/// `Client::wait` of a task run.
pub(crate) async fn wait_task<In, T, E>(client: &Client, run: &TaskRunRef<In, T, E>, max_wait: Duration) -> Result<T, TaskWaitError<E>> {
    let expected = match expected_of(run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(TaskWaitError::Refused(refusal_from_struct(invalid))),
    };
    let request = WaitTaskRun { run: run.id().to_core(), expected, max_wait };
    let answer = match client.shared.link.run::<WaitTaskRun>(request).await {
        Ok(answer) => answer,
        Err(refusal) => return Err(TaskWaitError::Refused(refusal_of(refusal))),
    };
    match answer {
        TaskWaitAnswer::TimedOut { last_state } => {
            Err(TaskWaitError::WaitTimedOut(WaitTimedOut { state: crate::mirror::task_run_state_code_of_core(last_state) }))
        }
        TaskWaitAnswer::Ended(end) => task_end(run, *end),
    }
}

fn task_end<In, T, E>(run: &TaskRunRef<In, T, E>, end: PublicTaskRunEnd) -> Result<T, TaskWaitError<E>> {
    use horsies_core::catalog::RunEndKind as Kind;
    let codec = run.codec();
    match end.outcome {
        Kind::Completed => match read_stored(CallName::Wait, run.id(), end.result, codec.value) {
            Ok(value) => Ok(value),
            Err(ReadStoredError::Erased(erased)) => Err(TaskWaitError::ValueErased(erased)),
        },
        Kind::Failed => match end.cause {
            CoreEndCause::DeclaredError(_) => {
                let data = end.error_data;
                let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
                match data {
                    Some(horsies_core::operations::reads::DecodedValue::Decoded(bytes)) => match (codec.error)(&text(&bytes)) {
                        Ok(error) => Err(TaskWaitError::Failed(error)),
                        Err(cause) => crate::link::defect("wait".to_owned(), format!("a stored error does not read as its type: {cause}")),
                    },
                    Some(horsies_core::operations::reads::DecodedValue::Erased(_)) => Err(TaskWaitError::ValueErased(value_erased(CallName::Wait, run.id()))),
                    None => crate::link::defect("wait".to_owned(), "a declared error holds no data".to_owned()),
                }
            }
            CoreEndCause::BuiltIn(code) => Err(TaskWaitError::SystemFailure(SystemFailure {
                code: FailureCode::BuiltIn(crate::mirror::built_in_code_of_core(code)),
                detail: end.error_message.unwrap_or_default(),
                ended_at: end.ended_at,
            })),
            other @ (CoreEndCause::NoCause | CoreEndCause::Cancel(_) | CoreEndCause::StoppedAtStopRequest | CoreEndCause::Deadline(_)) => {
                crate::link::defect("wait".to_owned(), format!("a failed task run has the end cause {other:?}"))
            }
        },
        Kind::Cancelled => match end.cause {
            CoreEndCause::Cancel(cause) => {
                Err(TaskWaitError::Cancelled(Cancelled { cause: crate::mirror::cancel_cause_of_core(cause), ended_at: end.ended_at }))
            }
            other @ (CoreEndCause::NoCause | CoreEndCause::BuiltIn(_) | CoreEndCause::StoppedAtStopRequest | CoreEndCause::Deadline(_) | CoreEndCause::DeclaredError(_)) => {
                crate::link::defect("wait".to_owned(), format!("a cancelled task run has the end cause {other:?}"))
            }
        },
        Kind::DeadlinePassed => match end.cause {
            CoreEndCause::Deadline(cause) => Err(TaskWaitError::DeadlinePassed(DeadlinePassed {
                cause: crate::mirror::deadline_cause_of_core(cause),
                ended_at: end.ended_at,
            })),
            other @ (CoreEndCause::NoCause | CoreEndCause::BuiltIn(_) | CoreEndCause::Cancel(_) | CoreEndCause::StoppedAtStopRequest | CoreEndCause::DeclaredError(_)) => {
                crate::link::defect("wait".to_owned(), format!("a deadline-passed task run has the end cause {other:?}"))
            }
        },
    }
}

/// `Client::state` of a task run.
pub(crate) async fn state_task<In, T, E>(client: &Client, run: &TaskRunRef<In, T, E>) -> Result<TaskRunState, ReadRefusal> {
    let expected = match expected_of(run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    let request = ReadTaskState { run: run.id().to_core(), expected };
    match client.shared.link.run::<ReadTaskState>(request).await {
        Ok(state) => Ok(task_run_state_of(state)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn origin_of(facts: &horsies_core::operations::reads::PublicTaskRunFacts) -> Origin {
    let workflow = |id: Option<uuid::Uuid>| id.map(|id| RunId::Workflow(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))));
    match (facts.origin, facts) {
        (TaskRunOrigin::Send, _) => Origin::SentByCaller,
        (TaskRunOrigin::ScheduleFire, facts) => Origin::ScheduledFire {
            schedule: facts.schedule_name.clone().unwrap_or_default(),
            fire_time: facts.fire_time.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
        },
        (TaskRunOrigin::Rerun, facts) => Origin::RerunOf {
            source: RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(facts.rerun_of_task_run_id.unwrap_or_default()))),
        },
        (TaskRunOrigin::WorkflowStep, facts) => Origin::SentByRun {
            run: workflow(facts.workflow_run_id).unwrap_or(RunId::Workflow(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid::Uuid::nil())))),
            step: facts.step_seq.and_then(|step| u32::try_from(step).ok()),
        },
        (TaskRunOrigin::StepHook | TaskRunOrigin::RunHook, facts) => Origin::EndHookOf {
            run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(facts.workflow_run_id.unwrap_or_default())),
            step: facts.step_seq.and_then(|step| u32::try_from(step).ok()),
        },
        (TaskRunOrigin::SentByDurableFunction, facts) => Origin::SentByRun {
            run: workflow(facts.sent_by_workflow_run_id).unwrap_or(RunId::Workflow(WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid::Uuid::nil())))),
            step: facts.sent_by_step_seq.and_then(|step| u32::try_from(step).ok()),
        },
    }
}

fn task_run_state_of(state: PublicTaskRunState) -> TaskRunState {
    let facts = &state.run;
    let (code, end) = match &state.state {
        PublicTaskRunLifecycle::Live(live) => (crate::mirror::task_run_state_code_of_core(live.state_code), None),
        PublicTaskRunLifecycle::Ended(ended) => (TaskRunStateCode::Ended, Some(crate::mirror::run_end_kind_of_core(ended.outcome))),
    };
    let limit_place = match &state.state {
        PublicTaskRunLifecycle::Live(live) => crate::mirror::limit_place_of_core(live.limit_place),
        PublicTaskRunLifecycle::Ended(_) => LimitPlace::NoRunLimit,
    };
    TaskRunState {
        state: code,
        task_name: facts.task_name.clone(),
        queue: match &facts.queue {
            horsies_core::operations::reads::RunQueue::Named(name) => Some(name.clone()),
            horsies_core::operations::reads::RunQueue::NotQueued => None,
        },
        origin: origin_of(facts),
        sent_at: facts.sent_at,
        due_at: facts.due_at,
        deadline: facts.deadline,
        idempotency_key: match &facts.idempotency_key {
            Some(horsies_core::operations::reads::RunKeyText::Decoded(text)) => Some(text.clone()),
            Some(horsies_core::operations::reads::RunKeyText::Erased(_)) | None => None,
        },
        operation_key: facts.operation_key.to_text(),
        priority: u8::try_from(facts.priority).unwrap_or(u8::MAX),
        limit_place,
        trace_id: facts.trace_id.map(|id| id.to_string()),
        end,
    }
}

/// `Client::wait` of a workflow run.
pub(crate) async fn wait_workflow<In, T, E>(client: &Client, run: &WorkflowRunRef<In, T, E>, max_wait: Duration) -> Result<T, WorkflowWaitError<E>> {
    todo!()
}

/// `Client::state` of a workflow run.
pub(crate) async fn state_workflow<In, T, E>(client: &Client, run: &WorkflowRunRef<In, T, E>) -> Result<WorkflowRunState, ReadRefusal> {
    todo!()
}

fn refusal_from_struct<R: FromAnyRefusal>(invalid: InvalidCall) -> R {
    any_refusal_of_struct(AnyRefusalKind::InvalidCall(invalid))
}

pub(crate) use crate::refusal_map::AnyRefusal as AnyRefusalKind;
