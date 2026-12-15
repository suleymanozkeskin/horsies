//! The state and the wait of a workflow run, read through the core.

use std::time::Duration;

use horsies_core::definitions::WorkflowForm as CoreForm;
use horsies_core::operations::reads::public_state::{PublicWorkflowRunEnd, PublicWorkflowRunState};
use horsies_core::operations::reads::{
    DecodedValue, ReadWorkflowState, StepFailureCode, WaitWorkflowRun, WorkflowWaitAnswer,
};
use horsies_core::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use horsies_core::operations::sends::workflow_start::{StartWorkflow, StartWorkflowBatch};

use crate::app::*;
use crate::calls::{expected_for, refusal_from_struct};
use crate::context::SignaledOrStarted;
use crate::definitions::{HorsiesError, Once, SignalCall, Value, WorkflowCall};
use crate::refusal_map::{refusal_of, refusal_of_repairable, FromAnyRefusal};
use crate::results::*;
use crate::runs::*;
use crate::wire;

pub(crate) async fn start_workflow<In: Value, T: Value, E: HorsiesError, R: FromAnyRefusal>(
    client: &Client,
    call: WorkflowCall<In, T, E>,
    key: Option<Once>,
) -> Result<Started<WorkflowRunRef<In, T, E>>, R> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    start_workflow_on(&runner, &client.shared.specs, call, key).await
}

pub(crate) async fn start_workflow_on<In: Value, T: Value, E: HorsiesError, R: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    specs: &crate::registry::CallSpecs,
    call: WorkflowCall<In, T, E>,
    key: Option<Once>,
) -> Result<Started<WorkflowRunRef<In, T, E>>, R> {
    let request = match wire::start_workflow_request(specs, &call, key.as_ref(), CallName::Start) {
        Ok(request) => request,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    let name = call.workflow_name();
    let version = call.workflow_version();
    match runner.run::<StartWorkflow>(request).await {
        Ok(answered) => Ok(crate::repair::started_of(
            name,
            version,
            &answered.answer.item,
        )),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &crate::repair::started_repair::<In, T, E>(name, version),
        )),
    }
}

pub(crate) async fn start_workflow_batch<In: Value, T: Value, E: HorsiesError>(
    client: &Client,
    items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
) -> Result<
    BatchSent<Started<WorkflowRunRef<In, T, E>>>,
    BatchError<BatchSent<Started<WorkflowRunRef<In, T, E>>>>,
> {
    let calls: Vec<(&WorkflowCall<In, T, E>, Option<&Once>)> =
        items.iter().map(|item| (item.call(), item.key())).collect();
    let request = match wire::start_workflow_batch_request(&client.shared.specs, &calls) {
        Ok(request) => request,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    let (workflow_name, version) = match items.first() {
        Some(first) => (
            first.call().workflow_name(),
            first.call().workflow_version(),
        ),
        None => crate::link::defect(
            "start_batch".to_owned(),
            "a batch request was built from no item".to_owned(),
        ),
    };
    let repair = crate::repair::Repair::new(move |answer| match answer {
        horsies_core::operations::repeat::RepeatedAnswer::WorkflowStartBatch(answered) => {
            BatchSent {
                answers: answered
                    .answer
                    .items
                    .into_iter()
                    .map(|item| {
                        crate::repair::started_of::<In, T, E>(workflow_name, version, &item)
                    })
                    .collect(),
            }
        }
        other => crate::link::defect(
            "start_batch".to_owned(),
            format!("the repeat of a lost batch answered another call: {other:?}"),
        ),
    });
    match client.shared.link.run::<StartWorkflowBatch>(request).await {
        Ok(answered) => Ok(BatchSent {
            answers: answered
                .answer
                .items
                .into_iter()
                .map(|item| crate::repair::started_of::<In, T, E>(workflow_name, version, &item))
                .collect(),
        }),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair)),
    }
}

pub(crate) async fn signal_workflow<In, T, E, P: Value, R: Send + 'static>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    signal: SignalCall<P, R>,
) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    signal_workflow_on(&runner, run, signal).await
}

pub(crate) async fn signal_workflow_on<In, T, E, P: Value, R: Send + 'static>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    signal: SignalCall<P, R>,
) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
    let request = match wire::signal_workflow_request(run, signal) {
        Ok(request) => request,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    match runner.run::<SignalWorkflow>(request).await {
        Ok(answer) => Ok(crate::convert::signal_sent_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &crate::repair::signal_repair::<R>(),
        )),
    }
}

pub(crate) async fn signal_or_start<
    In: Value,
    T: Value,
    E: HorsiesError,
    P: Value,
    R: Send + 'static,
>(
    client: &Client,
    call: WorkflowCall<In, T, E>,
    key: Once,
    signal: SignalCall<P, R>,
) -> Result<
    SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
    SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    signal_or_start_on(&runner, &client.shared.specs, call, key, signal).await
}

pub(crate) async fn signal_or_start_on<
    In: Value,
    T: Value,
    E: HorsiesError,
    P: Value,
    R: Send + 'static,
>(
    runner: &crate::link::CallRunner,
    specs: &crate::registry::CallSpecs,
    call: WorkflowCall<In, T, E>,
    key: Once,
    signal: SignalCall<P, R>,
) -> Result<
    SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
    SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
> {
    let workflow_name = call.workflow_name();
    let version = call.workflow_version();
    let request = match wire::signal_or_start_request(specs, &call, &key, signal) {
        Ok(request) => request,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    match runner.run::<SignalOrStartWorkflow>(request).await {
        Ok(answer) => Ok(crate::convert::signal_or_start_of(
            workflow_name,
            version,
            answer,
        )),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &crate::repair::signal_or_start_repair::<In, T, E, R>(workflow_name, version),
        )),
    }
}

fn workflow_run_of(id: uuid::Uuid) -> WorkflowRunId {
    WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id))
}

fn version_of(version: i16) -> u16 {
    match u16::try_from(version) {
        Ok(version) => version,
        Err(_) => crate::link::defect(
            "workflow state".to_owned(),
            format!("a stored workflow version {version} is below zero"),
        ),
    }
}

/// The v9 state of a workflow run.
pub(crate) fn state_of(state: &PublicWorkflowRunState) -> WorkflowRunState {
    let facts = &state.run;
    let run = workflow_run_of(facts.workflow_run_id);
    WorkflowRunState {
        state: crate::mirror::workflow_run_state_code_of_core(facts.state_code),
        workflow_name: facts.workflow_name.clone(),
        form: match facts.form {
            CoreForm::Graph => WorkflowForm::Graph,
            CoreForm::DurableFunction => WorkflowForm::DurableFunction,
        },
        allowed_commands: facts
            .allowed_commands
            .iter()
            .copied()
            .map(crate::mirror::workflow_command_of_core)
            .collect(),
        workflow_version: version_of(facts.version),
        origin: crate::convert::origin_of(&facts.origin),
        started_at: facts.started_at,
        due_at: facts.due_at,
        deadline: facts.deadline,
        limit_place: crate::mirror::limit_place_of_core(facts.limit_place),
        idempotency_key: crate::convert::run_key_text_of(&facts.idempotency_key),
        pause_reason: facts.pause_reason.map(crate::mirror::pause_reason_of_core),
        quarantine: facts
            .quarantine
            .as_ref()
            .map(|quarantine| crate::convert::quarantine_of(&run, quarantine)),
        end_requested_at: facts.end_requested_at,
        end_window_ends_at: facts.end_window_ends_at,
        pending_version_move: facts.pending_version.map(version_of),
        trace_id: facts.trace_id.map(|id| id.to_string()),
        end: facts.end_kind.map(crate::mirror::run_end_kind_of_core),
    }
}

/// `Client::state` of a workflow run.
pub(crate) async fn state_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
) -> Result<WorkflowRunState, ReadRefusal> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    state_workflow_on(&runner, run).await
}

pub(crate) async fn state_workflow_on<In, T, E>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
) -> Result<WorkflowRunState, ReadRefusal> {
    let expected = match expected_for(CallName::State, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    match runner
        .run::<ReadWorkflowState>(ReadWorkflowState {
            run: run.id().to_core(),
            expected,
        })
        .await
    {
        Ok(state) => Ok(state_of(&state)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn value_erased(run: &WorkflowRunId) -> ValueErased {
    ValueErased {
        subject: RefusalSubject {
            call: CallName::Wait,
            target: Some(RefusalTarget::Run(RunId::Workflow(run.clone()))),
        },
        detail: "the key of the value was destroyed".to_owned(),
    }
}

/// `Client::wait` of a workflow run.
pub(crate) async fn wait_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    max_wait: Duration,
) -> Result<T, WorkflowWaitError<E>> {
    let expected = match expected_for(CallName::Wait, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(WorkflowWaitError::Refused(refusal_from_struct(invalid))),
    };
    let max_wait = match wire::max_wait(CallName::Wait, max_wait) {
        Ok(max_wait) => max_wait,
        Err(invalid) => return Err(WorkflowWaitError::Refused(refusal_from_struct(invalid))),
    };
    let answer = match client
        .shared
        .link
        .run::<WaitWorkflowRun>(WaitWorkflowRun {
            run: run.id().to_core(),
            expected,
            max_wait,
        })
        .await
    {
        Ok(answer) => answer,
        Err(refusal) => return Err(WorkflowWaitError::Refused(refusal_of(refusal))),
    };
    match answer {
        WorkflowWaitAnswer::TimedOut { state } => {
            Err(WorkflowWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            }))
        }
        WorkflowWaitAnswer::Ended(state) => workflow_end(run, &state),
    }
}

fn workflow_end<In, T, E>(
    run: &WorkflowRunRef<In, T, E>,
    state: &PublicWorkflowRunState,
) -> Result<T, WorkflowWaitError<E>> {
    let codec = run.codec();
    let Some(end) = &state.end else {
        crate::link::defect(
            "wait".to_owned(),
            "WaitWorkflowRun answered Ended with no end record".to_owned(),
        )
    };
    match end {
        PublicWorkflowRunEnd::Completed { value, .. } => match value {
            Some(DecodedValue::Decoded(bytes)) => match (codec.value)(bytes) {
                Ok(value) => Ok(value),
                Err(cause) => crate::link::defect(
                    "wait".to_owned(),
                    format!("a stored value does not read as its type: {cause}"),
                ),
            },
            Some(DecodedValue::Erased(_)) => {
                Err(WorkflowWaitError::ValueErased(value_erased(run.id())))
            }
            None => crate::link::defect(
                "wait".to_owned(),
                "a completed workflow run holds no stored value".to_owned(),
            ),
        },
        PublicWorkflowRunEnd::Failed { data, .. } => match data {
            Some(DecodedValue::Decoded(bytes)) => {
                match (codec.error)(&String::from_utf8_lossy(bytes)) {
                    Ok(error) => Err(WorkflowWaitError::Failed(error)),
                    Err(cause) => crate::link::defect(
                        "wait".to_owned(),
                        format!("a stored error does not read as its type: {cause}"),
                    ),
                }
            }
            Some(DecodedValue::Erased(_)) => {
                Err(WorkflowWaitError::ValueErased(value_erased(run.id())))
            }
            None => crate::link::defect(
                "wait".to_owned(),
                "a declared workflow error holds no data".to_owned(),
            ),
        },
        PublicWorkflowRunEnd::SystemFailure {
            code,
            message,
            ended_at,
        } => {
            let code = match code {
                StepFailureCode::BuiltIn(code) => {
                    FailureCode::BuiltIn(crate::mirror::built_in_code_of_core(*code))
                }
                StepFailureCode::Workflow(cause) => {
                    FailureCode::Workflow(crate::mirror::workflow_failure_cause_of_core(*cause))
                }
            };
            Err(WorkflowWaitError::SystemFailure(SystemFailure {
                code,
                detail: message.clone().unwrap_or_default(),
                ended_at: *ended_at,
            }))
        }
        PublicWorkflowRunEnd::Cancelled { cause, ended_at } => {
            Err(WorkflowWaitError::Cancelled(Cancelled {
                cause: crate::mirror::cancel_cause_of_core(*cause),
                ended_at: *ended_at,
            }))
        }
        PublicWorkflowRunEnd::DeadlinePassed { cause, ended_at } => {
            Err(WorkflowWaitError::DeadlinePassed(DeadlinePassed {
                cause: crate::mirror::deadline_cause_of_core(*cause),
                ended_at: *ended_at,
            }))
        }
        PublicWorkflowRunEnd::EndJoinNotMet {
            not_completed,
            total,
            ended_at,
        } => Err(WorkflowWaitError::EndJoinNotMet(EndJoinNotMet {
            not_completed: not_completed.clone(),
            total: *total,
            ended_at: *ended_at,
        })),
        PublicWorkflowRunEnd::EndJoinNotMetErased { .. } => {
            Err(WorkflowWaitError::ValueErased(value_erased(run.id())))
        }
    }
}

fn workflow_rerun_error_of<S>(
    error: crate::app::WorkflowRerunError<()>,
    repair: &crate::repair::Repair<S>,
) -> crate::app::WorkflowRerunError<S> {
    use crate::app::WorkflowRerunError;
    match error {
        WorkflowRerunError::RerunRefusedSourceCompleted(e) => {
            WorkflowRerunError::RerunRefusedSourceCompleted(e)
        }
        WorkflowRerunError::RerunRefusedSourceNotEnded(e) => {
            WorkflowRerunError::RerunRefusedSourceNotEnded(e)
        }
        WorkflowRerunError::RerunSourceIsChild(e) => WorkflowRerunError::RerunSourceIsChild(e),
        WorkflowRerunError::RunLimitFull(e) => WorkflowRerunError::RunLimitFull(e),
        WorkflowRerunError::OutcomeUnknown(lost) => {
            WorkflowRerunError::OutcomeUnknown(lost.repairable_by(Some(repair.clone())))
        }
        WorkflowRerunError::Refused(e) => WorkflowRerunError::Refused(e),
    }
}

fn keyed_workflow_rerun_error_of<S>(
    error: crate::app::KeyedWorkflowRerunError<()>,
    repair: &crate::repair::Repair<S>,
) -> crate::app::KeyedWorkflowRerunError<S> {
    use crate::app::KeyedWorkflowRerunError;
    match error {
        KeyedWorkflowRerunError::RerunRefusedSourceCompleted(e) => {
            KeyedWorkflowRerunError::RerunRefusedSourceCompleted(e)
        }
        KeyedWorkflowRerunError::RerunRefusedSourceNotEnded(e) => {
            KeyedWorkflowRerunError::RerunRefusedSourceNotEnded(e)
        }
        KeyedWorkflowRerunError::RerunSourceIsChild(e) => {
            KeyedWorkflowRerunError::RerunSourceIsChild(e)
        }
        KeyedWorkflowRerunError::KeyConflict(e) => KeyedWorkflowRerunError::KeyConflict(e),
        KeyedWorkflowRerunError::RunLimitFull(e) => KeyedWorkflowRerunError::RunLimitFull(e),
        KeyedWorkflowRerunError::OutcomeUnknown(lost) => {
            KeyedWorkflowRerunError::OutcomeUnknown(lost.repairable_by(Some(repair.clone())))
        }
        KeyedWorkflowRerunError::Refused(e) => KeyedWorkflowRerunError::Refused(e),
    }
}

/// `Client::rerun` of a workflow run.
pub(crate) async fn rerun_workflow<In, T, E>(
    client: &Client,
    source: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<
    Started<WorkflowRunRef<In, T, E>>,
    crate::app::WorkflowRerunError<Started<WorkflowRunRef<In, T, E>>>,
> {
    let request = match wire::rerun_workflow_request(source, None, reason) {
        Ok(request) => request,
        Err(invalid) => {
            return Err(crate::app::WorkflowRerunError::Refused(
                ReadRefusal::InvalidCall(invalid),
            ));
        }
    };
    let repair = crate::repair::workflow_rerun_repair(source);
    match client
        .shared
        .link
        .run::<horsies_core::operations::sends::workflow_start::RerunWorkflowRun>(request)
        .await
    {
        Ok(answered) => Ok(crate::repair::workflow_rerun_of(source, &answered.answer)),
        Err(refusal) => Err(workflow_rerun_error_of(
            refusal_of::<crate::app::WorkflowRerunError<()>>(refusal),
            &repair,
        )),
    }
}

/// `Client::rerun_keyed` of a workflow run.
pub(crate) async fn rerun_workflow_keyed<In, T, E>(
    client: &Client,
    source: &WorkflowRunRef<In, T, E>,
    key: Once,
    reason: &str,
) -> Result<
    Started<WorkflowRunRef<In, T, E>>,
    crate::app::KeyedWorkflowRerunError<Started<WorkflowRunRef<In, T, E>>>,
> {
    let request = match wire::rerun_workflow_request(source, Some(&key), reason) {
        Ok(request) => request,
        Err(invalid) => {
            return Err(crate::app::KeyedWorkflowRerunError::Refused(
                ReadRefusal::InvalidCall(invalid),
            ));
        }
    };
    let repair = crate::repair::workflow_rerun_repair(source);
    match client
        .shared
        .link
        .run::<horsies_core::operations::sends::workflow_start::RerunWorkflowRun>(request)
        .await
    {
        Ok(answered) => Ok(crate::repair::workflow_rerun_of(source, &answered.answer)),
        Err(refusal) => Err(keyed_workflow_rerun_error_of(
            refusal_of::<crate::app::KeyedWorkflowRerunError<()>>(refusal),
            &repair,
        )),
    }
}
