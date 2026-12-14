//! The state and the wait of a workflow run, read through the core.

use std::time::Duration;

use horsies_core::catalog::{RunEndKind as CoreEnd, WorkflowOrigin};
use horsies_core::definitions::WorkflowForm as CoreForm;
use horsies_core::operations::reads::public_state::{
    PublicWorkflowRunFacts, PublicWorkflowRunState,
};
use horsies_core::operations::reads::{
    DecodedValue, ReadWorkflowState, ResolvedEndCause, RunKeyText, WaitWorkflowRun,
    WorkflowRunFailureCause, WorkflowWaitAnswer,
};

use crate::app::*;
use crate::calls::{expected_for, refusal_from_struct};
use crate::refusal_map::refusal_of;
use crate::results::*;
use crate::runs::*;

/// A fact that a stored run of its kind holds. A run without it is a defect of the core.
fn required<T>(what: &str, fact: Option<T>) -> T {
    match fact {
        Some(fact) => fact,
        None => crate::link::defect(
            "workflow state".to_owned(),
            format!("a stored workflow run holds no {what}"),
        ),
    }
}

fn step_of(step: Option<i32>) -> Option<u32> {
    step.map(|step| match u32::try_from(step) {
        Ok(step) => step,
        Err(_) => crate::link::defect(
            "workflow state".to_owned(),
            format!("a stored step number {step} is below zero"),
        ),
    })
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

fn origin_of(facts: &PublicWorkflowRunFacts) -> Origin {
    match facts.origin {
        WorkflowOrigin::CallerStart => Origin::SentByCaller,
        WorkflowOrigin::ScheduleFire => Origin::ScheduledFire {
            schedule: required("schedule name", facts.schedule_name.clone()),
            fire_time: required("fire time", facts.fire_time),
        },
        WorkflowOrigin::ChildStart => Origin::SentByRun {
            run: RunId::Workflow(workflow_run_of(required(
                "parent run",
                facts.parent_workflow_run_id,
            ))),
            step: step_of(facts.parent_step_seq),
        },
        WorkflowOrigin::Rerun => Origin::RerunOf {
            source: RunId::Workflow(workflow_run_of(required(
                "source run",
                facts.rerun_of_workflow_run_id,
            ))),
        },
        WorkflowOrigin::DurableStart => Origin::SentByRun {
            run: RunId::Workflow(workflow_run_of(required(
                "starting run",
                facts.started_by_workflow_run_id,
            ))),
            step: step_of(facts.started_by_step_seq),
        },
        WorkflowOrigin::EndHook => Origin::EndHookOf {
            run: workflow_run_of(required("hooked run", facts.hook_of_workflow_run_id)),
            step: step_of(facts.hook_of_step_seq),
        },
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
        origin: origin_of(facts),
        started_at: facts.started_at,
        due_at: facts.due_at,
        deadline: facts.deadline,
        limit_place: match crate::mirror::limit_place_of_core(facts.limit_place) {
            LimitPlace::NoRunLimit => None,
            held @ (LimitPlace::HoldsPlace
            | LimitPlace::WaitsForPlace
            | LimitPlace::ArrivesWhenDue) => Some(held),
        },
        idempotency_key: match &facts.idempotency_key {
            Some(RunKeyText::Decoded(text)) => Some(text.clone()),
            Some(RunKeyText::Erased(_)) | None => None,
        },
        pause_reason: facts.pause_reason.map(crate::mirror::pause_reason_of_core),
        quarantine: facts.quarantine.as_ref().map(|quarantine| {
            let mut mapped = crate::convert::quarantine_of(quarantine);
            mapped.id = QuarantineId::of_core_in(&run, quarantine.id);
            mapped
        }),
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
    let ended_at = required("end time", state.run.ended_at);
    match required("end kind", state.run.end_kind) {
        CoreEnd::Completed => match &state.result_or_error {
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
        CoreEnd::Failed => workflow_failure(run, state, ended_at),
        CoreEnd::Cancelled => match &state.end_cause {
            Some(ResolvedEndCause::Cancel(cause)) => Err(WorkflowWaitError::Cancelled(Cancelled {
                cause: crate::mirror::cancel_cause_of_core(*cause),
                ended_at,
            })),
            other => crate::link::defect(
                "wait".to_owned(),
                format!("a cancelled workflow run has the end cause {other:?}"),
            ),
        },
        CoreEnd::DeadlinePassed => match &state.end_cause {
            Some(ResolvedEndCause::Deadline(cause)) => {
                Err(WorkflowWaitError::DeadlinePassed(DeadlinePassed {
                    cause: crate::mirror::deadline_cause_of_core(*cause),
                    ended_at,
                }))
            }
            other => crate::link::defect(
                "wait".to_owned(),
                format!("a deadline-passed workflow run has the end cause {other:?}"),
            ),
        },
    }
}

fn workflow_failure<In, T, E>(
    run: &WorkflowRunRef<In, T, E>,
    state: &PublicWorkflowRunState,
    ended_at: chrono::DateTime<chrono::Utc>,
) -> Result<T, WorkflowWaitError<E>> {
    let system = |code: FailureCode, detail: String| {
        WorkflowWaitError::SystemFailure(SystemFailure {
            code,
            detail,
            ended_at,
        })
    };
    let Some(failure) = &state.failure else {
        return match &state.end_cause {
            Some(ResolvedEndCause::FailedByCommand { issuer, reason }) => {
                let cause = match issuer {
                    horsies_core::operations::reads::FailCommandIssuer::Operator => {
                        WorkflowFailureCause::FailedByOperator
                    }
                    horsies_core::operations::reads::FailCommandIssuer::Run => {
                        WorkflowFailureCause::FailedByRun
                    }
                };
                Err(system(FailureCode::Workflow(cause), reason.clone()))
            }
            other => crate::link::defect(
                "wait".to_owned(),
                format!("a failed workflow run holds no failure and has the end cause {other:?}"),
            ),
        };
    };
    let detail = failure.message.clone().unwrap_or_default();
    match &failure.cause {
        WorkflowRunFailureCause::Declared(_) => match &failure.data {
            Some(DecodedValue::Decoded(bytes)) => {
                match (run.codec().error)(&String::from_utf8_lossy(bytes)) {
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
        WorkflowRunFailureCause::BuiltIn(code) => Err(system(
            FailureCode::BuiltIn(crate::mirror::built_in_code_of_core(*code)),
            detail,
        )),
        WorkflowRunFailureCause::FailedByOperator => Err(system(
            FailureCode::Workflow(WorkflowFailureCause::FailedByOperator),
            detail,
        )),
        WorkflowRunFailureCause::FailedByRun => Err(system(
            FailureCode::Workflow(WorkflowFailureCause::FailedByRun),
            detail,
        )),
        WorkflowRunFailureCause::EndJoinNotMet {
            not_completed,
            total,
        } => Err(WorkflowWaitError::EndJoinNotMet(EndJoinNotMet {
            not_completed: not_completed.clone(),
            total: *total,
            ended_at,
        })),
    }
}
