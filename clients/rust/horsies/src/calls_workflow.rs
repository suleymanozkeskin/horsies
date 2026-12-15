//! The state and the wait of a workflow run, read through the core.

use std::time::Duration;

use horsies_core::definitions::WorkflowForm as CoreForm;
use horsies_core::operations::reads::public_state::{PublicWorkflowRunEnd, PublicWorkflowRunState};
use horsies_core::operations::reads::{
    DecodedValue, ReadWorkflowState, StepFailureCode, WaitWorkflowRun, WorkflowWaitAnswer,
};

use crate::app::*;
use crate::calls::{expected_for, refusal_from_struct};
use crate::refusal_map::refusal_of;
use crate::results::*;
use crate::runs::*;
use crate::wire;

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
    let expected = match expected_for(CallName::State, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    match client
        .shared
        .link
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
