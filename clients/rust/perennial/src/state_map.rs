//! The conversion of the answers of the core that reads give (states, ends, attempts, steps, run summaries, command
//! answers) to the v10 types. Each function is pure: it reads the core value and builds the v10 value. A core fact
//! that no v10 state can hold is a defect of the core and panics with a [`PerennialDefect`](crate::PerennialDefect).

use perennial_core::definitions::WorkflowForm as CoreForm;
use perennial_core::operations::commands::types::CommandApplied as CoreCommandApplied;
use perennial_core::operations::reads::public_state::{
    PublicQuarantine, PublicRunOrigin, PublicStepOutcome, PublicTaskAttempt, PublicTaskRunEnd,
    PublicTaskRunState, PublicWorkflowRunEnd, PublicWorkflowRunState, PublicWorkflowStep,
};
use perennial_core::operations::reads::{
    DecodedValue, RunKeyText, StepFailureCode, TaskAttemptEntryStatus,
    TaskRunEndCause as CoreEndCause, WorkflowStepKind, WorkflowStepState,
};

use crate::code_sets::*;
use crate::definitions::BuiltInCode;
use crate::error_codec::{EndReasonWire, EndWire};
use crate::link::{built_in_code_of_core, defect, narrowed};
use crate::mirror;
use crate::outcomes::{CommandApplied, NotCompleted, StepError};
use crate::reasons::*;
use crate::run_ops::StoredErrorUnread;
use crate::runs::*;

/// `CommandApplied` of a core command answer.
pub(crate) fn command_applied_of(answer: CoreCommandApplied) -> CommandApplied {
    match answer {
        CoreCommandApplied::Applied { applied_at, .. } => CommandApplied::Applied { applied_at },
        CoreCommandApplied::AlreadyInTargetState => CommandApplied::AlreadyInTargetState,
    }
}

/// The id of a workflow run from the uuid of the core.
pub(crate) fn workflow_run_of(id: uuid::Uuid) -> WorkflowRunId {
    WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(id))
}

/// The id of a task run from the uuid of the core.
pub(crate) fn task_run_of(id: uuid::Uuid) -> TaskRunId {
    TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(id))
}

/// A stored workflow version as `u16`. A version below zero is a defect of the stored data.
pub(crate) fn version_of(version: i16) -> u16 {
    match u16::try_from(version) {
        Ok(version) => version,
        Err(_) => defect(
            "workflow state".to_owned(),
            format!("a stored workflow version {version} is below zero"),
        ),
    }
}

pub(crate) fn origin_of(origin: &PublicRunOrigin) -> Origin {
    match origin {
        PublicRunOrigin::SentByCaller => Origin::SentByCaller,
        PublicRunOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => Origin::ScheduledFire {
            schedule: schedule.clone(),
            fire_time: *fire_time,
        },
        PublicRunOrigin::SentByRun { run, step } => Origin::SentByRun {
            run_id: crate::refusal_map::run_id_of(*run),
            step: *step,
        },
        PublicRunOrigin::RerunOf { source } => Origin::RerunOf {
            source: crate::refusal_map::run_id_of(*source),
        },
        PublicRunOrigin::EndHookOf { run, step } => Origin::EndHookOf {
            run_id: WorkflowRunId::of_core(*run),
            step: *step,
        },
    }
}

pub(crate) fn run_key_of(key: &Option<RunKeyText>) -> RunKey {
    match key {
        Some(RunKeyText::Decoded(text)) => RunKey::Value(text.clone()),
        Some(RunKeyText::Erased(_)) => RunKey::Erased,
        None => RunKey::NotKeyed,
    }
}

pub(crate) fn quarantine_of(run: &WorkflowRunId, quarantine: &PublicQuarantine) -> Quarantine {
    Quarantine {
        id: QuarantineId::of_core_in(run, quarantine.id),
        reason: mirror::quarantine_reason_of_core(quarantine.reason),
        detail: quarantine.detail.clone(),
        since: quarantine.since,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Task run state
// ---------------------------------------------------------------------------------------------------------------------

fn task_open_code(code: TaskRunStateCode) -> TaskRunOpenCode {
    match code {
        TaskRunStateCode::Waiting => TaskRunOpenCode::Waiting,
        TaskRunStateCode::WaitsForWorkflowRun => TaskRunOpenCode::WaitsForWorkflowRun,
        TaskRunStateCode::Claimed => TaskRunOpenCode::Claimed,
        TaskRunStateCode::Running => TaskRunOpenCode::Running,
        TaskRunStateCode::Cancelling => TaskRunOpenCode::Cancelling,
        TaskRunStateCode::Ended => defect(
            "task run state".to_owned(),
            "a live run has the state code Ended".to_owned(),
        ),
    }
}

/// The state of a task run as the v10 union: open (with its code) or ended (with its end).
pub(crate) fn task_run_state_of(state: &PublicTaskRunState) -> TaskRunFacts {
    use perennial_core::operations::reads::public_state::PublicTaskRunLifecycle as Lifecycle;
    let facts = &state.run;
    let status = match &state.state {
        Lifecycle::Live(live) => TaskRunState::Open(TaskRunOpen {
            code: task_open_code(mirror::task_run_state_code_of_core(live.state_code)),
        }),
        Lifecycle::Ended(ended) => TaskRunState::Ended(RunEnded {
            end: mirror::run_end_kind_of_core(ended.outcome),
        }),
    };
    let queue = match &facts.queue {
        perennial_core::operations::reads::RunQueue::Named(name) => {
            TaskRunQueue::OnQueue(OnQueue { name: name.clone() })
        }
        perennial_core::operations::reads::RunQueue::InlineStep => TaskRunQueue::InlineStepRun,
        perennial_core::operations::reads::RunQueue::DatabaseStep => TaskRunQueue::DatabaseStepRun,
    };
    TaskRunFacts {
        state: status,
        task_name: facts.task_name.clone(),
        queue,
        origin: origin_of(&facts.origin),
        sent_at: facts.sent_at,
        due_at: facts.due_at,
        start_by: facts.deadline,
        idempotency_key: run_key_of(&facts.idempotency_key),
        operation_key: facts.operation_key.to_text(),
        priority: narrowed::<_, u8>("task run state", facts.priority),
        limit_place: mirror::limit_place_of_core(state.limit_place),
        trace_id: facts.trace_id.map(|id| id.to_string()),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Workflow run state
// ---------------------------------------------------------------------------------------------------------------------

fn workflow_status_of(state: &PublicWorkflowRunState, run: &WorkflowRunId) -> WorkflowRunState {
    let facts = &state.run;
    let code = mirror::workflow_run_state_code_of_core(facts.state_code);
    let pause = || match facts.pause_reason {
        Some(reason) => mirror::pause_reason_of_core(reason),
        None => defect(
            "workflow run state".to_owned(),
            format!("the run {run} is paused and has no pause reason"),
        ),
    };
    let quarantine = || match &facts.quarantine {
        Some(quarantine) => quarantine_of(run, quarantine),
        None => defect(
            "workflow run state".to_owned(),
            format!("the run {run} is quarantined and has no quarantine"),
        ),
    };
    match code {
        WorkflowRunStateCode::Active => WorkflowRunState::Open(WorkflowRunOpen {
            code: WorkflowRunOpenCode::Active,
        }),
        WorkflowRunStateCode::Ending => WorkflowRunState::Open(WorkflowRunOpen {
            code: WorkflowRunOpenCode::Ending,
        }),
        WorkflowRunStateCode::Paused => WorkflowRunState::Paused(WorkflowRunPaused {
            pause_reason: pause(),
        }),
        WorkflowRunStateCode::Quarantined => {
            WorkflowRunState::Quarantined(WorkflowRunQuarantined {
                code: WorkflowRunQuarantinedCode::Quarantined,
                quarantine: quarantine(),
            })
        }
        WorkflowRunStateCode::QuarantinedWhileEnding => {
            WorkflowRunState::Quarantined(WorkflowRunQuarantined {
                code: WorkflowRunQuarantinedCode::QuarantinedWhileEnding,
                quarantine: quarantine(),
            })
        }
        WorkflowRunStateCode::QuarantinedWhilePaused => {
            WorkflowRunState::QuarantinedWhilePaused(WorkflowRunQuarantinedWhilePaused {
                quarantine: quarantine(),
                pause_reason: pause(),
            })
        }
        WorkflowRunStateCode::Ended => match facts.end_kind {
            Some(end) => WorkflowRunState::Ended(RunEnded {
                end: mirror::run_end_kind_of_core(end),
            }),
            None => defect(
                "workflow run state".to_owned(),
                format!("the run {run} is ended and has no end kind"),
            ),
        },
    }
}

/// The state of a workflow run.
pub(crate) fn workflow_run_state_of(state: &PublicWorkflowRunState) -> WorkflowRunFacts {
    let facts = &state.run;
    let run = workflow_run_of(facts.workflow_run_id);
    WorkflowRunFacts {
        state: workflow_status_of(state, &run),
        workflow_name: facts.workflow_name.clone(),
        form: match facts.form {
            CoreForm::Graph => WorkflowForm::Graph,
            CoreForm::DurableFunction => WorkflowForm::DurableFunction,
        },
        allowed_commands: facts
            .allowed_commands
            .iter()
            .copied()
            .map(mirror::workflow_command_of_core)
            .collect(),
        workflow_version: version_of(facts.version),
        origin: origin_of(&facts.origin),
        started_at: facts.started_at,
        due_at: facts.due_at,
        deadline: facts.deadline,
        limit_place: mirror::limit_place_of_core(facts.limit_place),
        idempotency_key: run_key_of(&facts.idempotency_key),
        end_requested_at: facts.end_requested_at,
        end_window_ends_at: facts.end_window_ends_at,
        pending_version_move: facts.pending_version.map(version_of),
        trace_id: facts.trace_id.map(|id| id.to_string()),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Ends
// ---------------------------------------------------------------------------------------------------------------------

/// How a stored end reads: the value, the data of the declared error, or the end that gives `NotCompleted`.
/// Borrows or moves the decoded bytes so wait and step reads never copy large payloads.
pub(crate) enum EndRead<'a> {
    Value(std::borrow::Cow<'a, [u8]>),
    Declared {
        code: std::borrow::Cow<'a, str>,
        data: std::borrow::Cow<'a, [u8]>,
    },
    /// A declared error that the core stored with its code alone, because its data was over the stored value limit.
    DeclaredWithoutData {
        code: std::borrow::Cow<'a, str>,
    },
    Other(EndWire),
    /// A value of the end was erased (its key was destroyed).
    Erased,
    /// The stored cause envelope of the end is absent or does not decode.
    Unreadable(String),
}

fn returned_failed_outcome_end<'a>(
    _call: &str,
    message: Option<&str>,
    data: Option<&DecodedValue>,
    ended_at: crate::runs::Timestamp,
) -> EndRead<'a> {
    match data {
        Some(DecodedValue::Erased(_)) => EndRead::Erased,
        Some(DecodedValue::Decoded(bytes)) => {
            match crate::error_codec::returned_outcome_from_bytes(bytes) {
                Ok(cause) => match message {
                    Some(detail) => EndRead::Other(EndWire::FailedOutcomeReturned {
                        cause,
                        detail: detail.to_owned(),
                        ended_at,
                    }),
                    None => EndRead::Unreadable(
                        "a FAILED_OUTCOME_RETURNED end holds no message".to_owned(),
                    ),
                },
                Err(cause) => EndRead::Unreadable(format!(
                    "the returned failed outcome has no valid cause envelope: {cause}"
                )),
            }
        }
        None => {
            EndRead::Unreadable("a FAILED_OUTCOME_RETURNED end holds no cause envelope".to_owned())
        }
    }
}

/// The end with the declared error `code` and its stored data, borrowing `data` without cloning.
pub(crate) fn declared_end<'a>(code: &'a str, data: Option<&'a DecodedValue>) -> EndRead<'a> {
    match data {
        Some(DecodedValue::Erased(_)) => EndRead::Erased,
        Some(DecodedValue::Decoded(bytes)) => EndRead::Declared {
            code: std::borrow::Cow::Borrowed(code),
            data: std::borrow::Cow::Borrowed(bytes.as_slice()),
        },
        None => EndRead::DeclaredWithoutData {
            code: std::borrow::Cow::Borrowed(code),
        },
    }
}

/// Owned counterpart of [`declared_end`]: moves `code` and `data` without copying.
pub(crate) fn declared_end_owned(code: String, data: Option<DecodedValue>) -> EndRead<'static> {
    match data {
        Some(DecodedValue::Erased(_)) => EndRead::Erased,
        Some(DecodedValue::Decoded(bytes)) => EndRead::Declared {
            code: std::borrow::Cow::Owned(code),
            data: std::borrow::Cow::Owned(bytes),
        },
        None => EndRead::DeclaredWithoutData {
            code: std::borrow::Cow::Owned(code),
        },
    }
}

/// The end of a task run, moving decoded payload bytes without copying.
pub(crate) fn task_end_read(end: PublicTaskRunEnd) -> EndRead<'static> {
    use perennial_core::catalog::RunEndKind as Kind;
    match end.outcome {
        Kind::Completed => match end.result {
            Some(DecodedValue::Erased(_)) => EndRead::Erased,
            Some(DecodedValue::Decoded(bytes)) => EndRead::Value(std::borrow::Cow::Owned(bytes)),
            None => defect(
                "wait".to_owned(),
                "a completed task run holds no stored value".to_owned(),
            ),
        },
        Kind::Failed => match end.cause {
            CoreEndCause::DeclaredError(code) => {
                declared_end_owned(code.code.as_str().to_owned(), end.error_data)
            }
            CoreEndCause::BuiltIn(code) => {
                let client_code = built_in_code_of_core(code);
                if client_code == BuiltInCode::FailedOutcomeReturned {
                    return returned_failed_outcome_end(
                        "wait",
                        end.error_message.as_deref(),
                        end.error_data.as_ref(),
                        end.ended_at,
                    );
                }
                EndRead::Other(EndWire::BuiltInFailure {
                    cause: FailureCause::from(client_code),
                    detail: end.error_message,
                    ended_at: end.ended_at,
                })
            }
            other @ (CoreEndCause::NoCause
            | CoreEndCause::Cancel(_)
            | CoreEndCause::StoppedAtStopRequest
            | CoreEndCause::Deadline(_)) => defect(
                "wait".to_owned(),
                format!("a failed task run has the end cause {other:?}"),
            ),
        },
        Kind::Cancelled => match end.cause {
            CoreEndCause::Cancel(cause) => EndRead::Other(EndWire::Cancelled {
                cause: mirror::cancel_cause_of_core(cause),
                ended_at: end.ended_at,
            }),
            other @ (CoreEndCause::NoCause
            | CoreEndCause::BuiltIn(_)
            | CoreEndCause::StoppedAtStopRequest
            | CoreEndCause::Deadline(_)
            | CoreEndCause::DeclaredError(_)) => defect(
                "wait".to_owned(),
                format!("a cancelled task run has the end cause {other:?}"),
            ),
        },
        Kind::DeadlinePassed => match end.cause {
            CoreEndCause::Deadline(cause) => EndRead::Other(EndWire::DeadlinePassed {
                cause: mirror::deadline_cause_of_core(cause),
                ended_at: end.ended_at,
            }),
            other @ (CoreEndCause::NoCause
            | CoreEndCause::BuiltIn(_)
            | CoreEndCause::Cancel(_)
            | CoreEndCause::StoppedAtStopRequest
            | CoreEndCause::DeclaredError(_)) => defect(
                "wait".to_owned(),
                format!("a deadline-passed task run has the end cause {other:?}"),
            ),
        },
    }
}

fn failure_cause_of(code: &StepFailureCode) -> FailureCause {
    match code {
        StepFailureCode::BuiltIn(code) => FailureCause::from(built_in_code_of_core(*code)),
        StepFailureCode::Workflow(cause) => {
            FailureCause::from(mirror::workflow_failure_cause_of_core(*cause))
        }
    }
}

/// The end of a workflow run, moving decoded payload bytes without copying.
pub(crate) fn workflow_end_read(end: PublicWorkflowRunEnd) -> EndRead<'static> {
    match end {
        PublicWorkflowRunEnd::Completed { value, .. } => match value {
            Some(DecodedValue::Erased(_)) => EndRead::Erased,
            Some(DecodedValue::Decoded(bytes)) => EndRead::Value(std::borrow::Cow::Owned(bytes)),
            None => defect(
                "wait".to_owned(),
                "a completed workflow run holds no stored value".to_owned(),
            ),
        },
        PublicWorkflowRunEnd::Failed {
            code,
            message,
            data,
            ended_at,
        } => {
            if code == "FAILED_OUTCOME_RETURNED" {
                return returned_failed_outcome_end(
                    "wait",
                    message.as_deref(),
                    data.as_ref(),
                    ended_at,
                );
            }
            declared_end_owned(code, data)
        }
        PublicWorkflowRunEnd::SystemFailure {
            code,
            message,
            ended_at,
        } => EndRead::Other(EndWire::BuiltInFailure {
            cause: failure_cause_of(&code),
            detail: message,
            ended_at,
        }),
        PublicWorkflowRunEnd::Cancelled { cause, ended_at } => EndRead::Other(EndWire::Cancelled {
            cause: mirror::cancel_cause_of_core(cause),
            ended_at,
        }),
        PublicWorkflowRunEnd::DeadlinePassed { cause, ended_at } => {
            EndRead::Other(EndWire::DeadlinePassed {
                cause: mirror::deadline_cause_of_core(cause),
                ended_at,
            })
        }
        PublicWorkflowRunEnd::EndJoinNotMet {
            not_completed,
            total,
            ended_at,
        } => EndRead::Other(EndWire::EndJoinNotMet {
            not_completed,
            total,
            ended_at,
        }),
        PublicWorkflowRunEnd::EndJoinNotMetErased { .. } => EndRead::Erased,
    }
}

/// The outcome of a stored end of a step, borrowing decoded payload bytes without copying.
pub(crate) fn step_end_read<'a>(
    outcome: &'a PublicStepOutcome,
    ended_at: crate::runs::Timestamp,
) -> EndRead<'a> {
    match outcome {
        PublicStepOutcome::Succeeded {
            value: DecodedValue::Erased(_),
        } => EndRead::Erased,
        PublicStepOutcome::Succeeded {
            value: DecodedValue::Decoded(bytes),
        } => EndRead::Value(std::borrow::Cow::Borrowed(bytes.as_slice())),
        PublicStepOutcome::Failed {
            code,
            message,
            data,
            ..
        } => {
            if code == "FAILED_OUTCOME_RETURNED" {
                return returned_failed_outcome_end(
                    "step",
                    message.as_deref(),
                    data.as_ref(),
                    ended_at,
                );
            }
            declared_end(code, data.as_ref())
        }
        PublicStepOutcome::SystemFailure { code, message } => {
            EndRead::Other(EndWire::BuiltInFailure {
                cause: failure_cause_of(code),
                detail: message.clone(),
                ended_at,
            })
        }
        PublicStepOutcome::Cancelled { cause } => EndRead::Other(EndWire::Cancelled {
            cause: mirror::cancel_cause_of_core(*cause),
            ended_at,
        }),
        PublicStepOutcome::DeadlinePassed { cause } => EndRead::Other(EndWire::DeadlinePassed {
            cause: mirror::deadline_cause_of_core(*cause),
            ended_at,
        }),
        PublicStepOutcome::EndJoinNotMet {
            not_completed,
            total,
        } => EndRead::Other(EndWire::EndJoinNotMet {
            not_completed: not_completed.clone(),
            total: *total,
            ended_at,
        }),
        PublicStepOutcome::EndJoinNotMetErased { .. } => EndRead::Erased,
        PublicStepOutcome::NodeSkipped { node } => {
            EndRead::Other(EndWire::NodeSkipped { node: node.clone() })
        }
        PublicStepOutcome::ChildStepKeptRunning {
            child,
            parent_ended_at,
        } => EndRead::Other(EndWire::ChildStepKeptRunning {
            child: workflow_run_of(*child),
            parent_ended_at: *parent_ended_at,
        }),
        PublicStepOutcome::SignalConsumed { payload, .. } => match payload {
            Some(DecodedValue::Erased(_)) => EndRead::Erased,
            Some(DecodedValue::Decoded(bytes)) => {
                EndRead::Value(std::borrow::Cow::Borrowed(bytes.as_slice()))
            }
            None => EndRead::Value(std::borrow::Cow::Borrowed(b"null")),
        },
    }
}

/// The result of an end read for a value type `T` and a declared error `E`: the value, the declared error, the end
/// reason, or the fact that a value was erased or does not read.
pub(crate) enum EndResult<T, E, N> {
    Outcome(Result<T, StepError<E, N>>),
    Erased,
    Unreadable(String),
    /// The end is a declared error with this code, which the error type `E` does not name.
    UnknownErrorCode(String),
    /// The end has a reason that the reason set `N` does not list; the text names it.
    OutsideReasons(String),
}

/// Reads an end with the readers of its types, for `call`: the subject of an end reason names it. A stored value or
/// error that does not read as its type is [`EndResult::Unreadable`]: another version of the definition wrote it.
pub(crate) fn end_result_of<T, E, N: EndReasonWire>(
    call: CallName,
    end: EndRead<'_>,
    read_value: fn(&[u8]) -> Result<T, String>,
    read_error: fn(&str, &str) -> Result<E, StoredErrorUnread>,
) -> EndResult<T, E, N> {
    match end {
        EndRead::Erased => EndResult::Erased,
        EndRead::Unreadable(cause) => EndResult::Unreadable(cause),
        EndRead::Value(bytes) => match read_value(&bytes) {
            Ok(value) => EndResult::Outcome(Ok(value)),
            Err(cause) => EndResult::Unreadable(format!(
                "the stored value does not read as its type: {cause}"
            )),
        },
        EndRead::Declared { code, data } => {
            match read_error(&code, &String::from_utf8_lossy(&data)) {
                Ok(error) => EndResult::Outcome(Err(StepError::Failed(error))),
                Err(StoredErrorUnread::CodeNotDeclared) => {
                    EndResult::UnknownErrorCode(code.into_owned())
                }
                Err(StoredErrorUnread::DataUnreadable(cause)) => EndResult::Unreadable(format!(
                    "the stored error `{code}` does not read as its type: {cause}"
                )),
            }
        }
        // The code is read first: an error that the type does not declare is that fact, also with no data.
        EndRead::DeclaredWithoutData { code } => match read_error(&code, "null") {
            Err(StoredErrorUnread::CodeNotDeclared) => {
                EndResult::UnknownErrorCode(code.into_owned())
            }
            Ok(_) | Err(StoredErrorUnread::DataUnreadable(_)) => EndResult::Unreadable(format!(
                "the declared error `{code}` is stored with no data: its data was over the stored value limit"
            )),
        },
        EndRead::Other(wire) => match N::from_wire(wire) {
            Ok(reason) => EndResult::Outcome(Err(StepError::NotCompleted(NotCompleted {
                reason: reason.read_by(call),
            }))),
            Err(cause) => EndResult::OutsideReasons(cause),
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Attempts
// ---------------------------------------------------------------------------------------------------------------------

fn ended_by_of(ended_by: Option<perennial_core::catalog::EndedBy>) -> EndedBy {
    match ended_by {
        Some(perennial_core::catalog::EndedBy::Worker) => EndedBy::Worker,
        Some(perennial_core::catalog::EndedBy::Recovery) | None => EndedBy::Recovery,
    }
}

/// The data state of a declared error in an attempt: no data, encoded data, or data erased by retention.
///
/// Errors: why the stored bytes are no UTF-8 text. A value codec of the app that has another key gives such bytes.
fn attempt_error_data_of(error_data: &Option<DecodedValue>) -> Result<EncodedErrorData, String> {
    match error_data {
        None => Ok(EncodedErrorData::NoData),
        Some(DecodedValue::Erased(_)) => Ok(EncodedErrorData::Erased(ErrorDataErased)),
        Some(DecodedValue::Decoded(bytes)) => match String::from_utf8(bytes.clone()) {
            Ok(text) => Ok(EncodedErrorData::Encoded(EncodedValue {
                size_bytes: bytes.len() as u64,
                text,
            })),
            Err(cause) => Err(format!(
                "the stored data of a declared error is no UTF-8 text: {cause}"
            )),
        },
    }
}

/// How an attempt ended. Errors: why the data of its error does not read.
fn attempt_end_of(entry: &PublicTaskAttempt, ended_at: Timestamp) -> Result<AttemptEnd, String> {
    let end = match &entry.cause {
        CoreEndCause::NoCause => AttemptEnd::Completed { ended_at },
        CoreEndCause::DeclaredError(code) => AttemptEnd::Failed {
            error: EncodedError {
                code: code.code.as_str().to_owned(),
                data: attempt_error_data_of(&entry.error_data)?,
            },
            ended_at,
        },
        CoreEndCause::BuiltIn(code) => AttemptEnd::EndedByEngine {
            code: AttemptEndCode::BuiltIn(built_in_code_of_core(*code)),
            ended_by: ended_by_of(entry.ended_by),
            ended_at,
        },
        CoreEndCause::Cancel(cause) => AttemptEnd::Cancelled {
            cause: mirror::cancel_cause_of_core(*cause),
            ended_at,
        },
        CoreEndCause::StoppedAtStopRequest => defect(
            "attempts".to_owned(),
            "the attempts read gives the stop request end as its cancel cause, never as StoppedAtStopRequest"
                .to_owned(),
        ),
        CoreEndCause::Deadline(cause) => AttemptEnd::EndedByEngine {
            code: AttemptEndCode::DeadlinePassed(mirror::deadline_cause_of_core(*cause)),
            ended_by: ended_by_of(entry.ended_by),
            ended_at,
        },
    };
    Ok(end)
}

/// The facts of one attempt: open while the attempt is live, released at a drain, or ended. A row of the attempts read
/// always has a worker and a claim time; the read does not list an attempt that no worker claimed. A row without one
/// is a defect of the core.
///
/// Errors: why the data of the error of the attempt does not read.
pub(crate) fn attempt_facts_of(entry: &PublicTaskAttempt) -> Result<AttemptFacts, String> {
    let number = narrowed::<_, u32>("attempts", entry.attempt);
    let Some(worker_id) = entry.worker_id else {
        defect(
            "attempts".to_owned(),
            format!("the attempt {number} has no worker, which the attempts read always gives"),
        )
    };
    let worker = WorkerId::of_core(perennial_core::text_forms::WorkerIdText(worker_id));
    let claims = narrowed::<_, u32>("attempts", entry.claims);
    let Some(claimed_at) = entry.claimed_at else {
        defect(
            "attempts".to_owned(),
            format!("the attempt {number} has no claim time, which the attempts read always gives"),
        )
    };
    match entry.status {
        TaskAttemptEntryStatus::Live(_) => Ok(AttemptFacts::Open(AttemptOpen {
            number,
            worker,
            claims,
            claimed_at,
            began_at: entry.began_at,
        })),
        TaskAttemptEntryStatus::ReleasedAtDrain => {
            let (Some(began_at), Some(released_at)) = (entry.began_at, entry.ended_at) else {
                defect(
                    "attempts".to_owned(),
                    format!(
                        "the drain release of the attempt {number} has no begin time or no release time"
                    ),
                )
            };
            Ok(AttemptFacts::ReleasedAtDrain(AttemptReleasedAtDrain {
                number,
                worker,
                claims,
                claimed_at,
                began_at,
                released_at,
            }))
        }
        TaskAttemptEntryStatus::Superseded | TaskAttemptEntryStatus::Final(_) => {
            let Some(ended_at) = entry.ended_at else {
                defect(
                    "attempts".to_owned(),
                    "an ended attempt record is missing ended_at".to_owned(),
                )
            };
            Ok(AttemptFacts::Ended(AttemptEnded {
                number,
                worker,
                claims,
                claimed_at,
                began_at: entry.began_at,
                ended_how: entry.ended_how.map(built_in_code_of_core),
                exit_kind: entry.exit_kind.map(mirror::child_process_exit_kind_of_core),
                exit_value: entry.exit_value,
                end: attempt_end_of(entry, ended_at)?,
            }))
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Steps
// ---------------------------------------------------------------------------------------------------------------------

fn step_kind_of(kind: WorkflowStepKind) -> StepKind {
    match kind {
        WorkflowStepKind::QueuedTask => StepKind::Task,
        WorkflowStepKind::InlineTask => StepKind::InlineTask,
        WorkflowStepKind::DatabaseTask => StepKind::DatabaseStep,
        WorkflowStepKind::ChildWorkflow => StepKind::Child,
        WorkflowStepKind::Sleep => StepKind::Sleep,
        WorkflowStepKind::SignalWait => StepKind::SignalWait,
        WorkflowStepKind::RecordedCommand => StepKind::RecordedCommand,
        WorkflowStepKind::PublishedValue => StepKind::PublishedValue,
        WorkflowStepKind::RecordedValue => StepKind::RecordedValue,
        WorkflowStepKind::SignalReply => StepKind::Reply,
        WorkflowStepKind::RecordedRead => StepKind::RecordedRead,
        WorkflowStepKind::SignalOrStart => StepKind::SignalOrStart,
        WorkflowStepKind::WaitForFirst => StepKind::WaitForFirst,
        WorkflowStepKind::WaitForAll => StepKind::WaitForAll,
        WorkflowStepKind::StopSteps => StepKind::StopSteps,
        WorkflowStepKind::Signal => StepKind::Signal,
        WorkflowStepKind::Join => StepKind::Join,
        WorkflowStepKind::Send => StepKind::Send,
        WorkflowStepKind::Start => StepKind::Start,
    }
}

/// Whether a step of this kind can make a run of its own. Decided by the kind alone, never by an absent id.
enum StepKindRun {
    /// The kind makes a task run or a workflow run (a task, a child, a send, a start, a signal, a command on a run).
    MayMakeRun,
    /// The kind never has a run (a sleep, a wait, a join, a recorded value or read).
    NeverHasRun,
}

fn step_kind_run(kind: StepKind) -> StepKindRun {
    match kind {
        StepKind::Task
        | StepKind::InlineTask
        | StepKind::DatabaseStep
        | StepKind::Child
        | StepKind::Send
        | StepKind::Start
        | StepKind::Signal
        | StepKind::SignalOrStart
        | StepKind::RecordedCommand => StepKindRun::MayMakeRun,
        StepKind::Sleep
        | StepKind::SignalWait
        | StepKind::Join
        | StepKind::PublishedValue
        | StepKind::RecordedValue
        | StepKind::WaitForFirst
        | StepKind::WaitForAll
        | StepKind::StopSteps
        | StepKind::RecordedRead
        | StepKind::Reply => StepKindRun::NeverHasRun,
    }
}

fn step_run_id_of(step: &PublicWorkflowStep) -> Option<RunId> {
    if let Some(id) = step.task_run_id {
        return Some(RunId::Task(task_run_of(id)));
    }
    step.child_workflow_run_id
        .or(step.target_workflow_run_id)
        .map(|id| RunId::Workflow(workflow_run_of(id)))
}

/// The run of an open step. A kind that never has a run says so; a kind that may make one has it, or has not made it
/// yet.
fn open_step_run_of(step: &PublicWorkflowStep, kind: StepKind) -> OpenStepRun {
    match (step_kind_run(kind), step_run_id_of(step)) {
        (StepKindRun::MayMakeRun, Some(run)) => OpenStepRun::StepHasRun(StepHasRun { run_id: run }),
        (StepKindRun::MayMakeRun, None) => OpenStepRun::StepRunNotMadeYet,
        (StepKindRun::NeverHasRun, None) => OpenStepRun::StepHasNoRun,
        (StepKindRun::NeverHasRun, Some(run)) => step_kind_has_run_defect(step, kind, &run),
    }
}

/// The run of an ended step. A step of a kind that may make a run and holds none ended without making one (a call that
/// was refused).
fn ended_step_run_of(step: &PublicWorkflowStep, kind: StepKind) -> StepRun {
    match (step_kind_run(kind), step_run_id_of(step)) {
        (StepKindRun::MayMakeRun, Some(run)) => StepRun::StepHasRun(StepHasRun { run_id: run }),
        (StepKindRun::MayMakeRun, None) | (StepKindRun::NeverHasRun, None) => StepRun::StepHasNoRun,
        (StepKindRun::NeverHasRun, Some(run)) => step_kind_has_run_defect(step, kind, &run),
    }
}

fn step_kind_has_run_defect(step: &PublicWorkflowStep, kind: StepKind, run: &RunId) -> ! {
    defect(
        "steps".to_owned(),
        format!(
            "the step {} of the kind {kind:?} never has a run, and the core gave it the run {run:?}",
            step.step_seq
        ),
    )
}

/// The facts of a step as the closed union by state: open, ended, skipped, or kept running.
pub(crate) fn step_facts_of(step: &PublicWorkflowStep) -> StepFacts {
    let number = narrowed::<_, u32>("steps", step.step_seq);
    let node = step.node_id.clone();
    let kind = step_kind_of(step.kind);
    let recorded_at = step.recorded_at;
    let ended = || match step.end {
        Some(end) => StepFacts::Ended(StepEnded {
            number,
            node: node.clone(),
            kind,
            run: ended_step_run_of(step, kind),
            recorded_at,
            ended_at: step.ended_at.unwrap_or_else(|| {
                defect(
                    "steps".to_owned(),
                    format!("the step {number} is ended and has no end time"),
                )
            }),
            end: mirror::run_end_kind_of_core(end),
        }),
        None => defect(
            "steps".to_owned(),
            format!("the step {number} is ended and has no end kind"),
        ),
    };
    let open = |code: StepOpenCode| {
        StepFacts::Open(StepOpen {
            number,
            state: code,
            node: node.clone(),
            kind,
            run: open_step_run_of(step, kind),
            recorded_at,
        })
    };
    match step.state {
        WorkflowStepState::Pending => open(StepOpenCode::Pending),
        WorkflowStepState::Ready => open(StepOpenCode::Ready),
        WorkflowStepState::Started => open(StepOpenCode::Started),
        WorkflowStepState::Succeeded | WorkflowStepState::Failed | WorkflowStepState::Cancelled => {
            ended()
        }
        WorkflowStepState::Skipped => StepFacts::Skipped(StepSkipped {
            number,
            node,
            kind,
            recorded_at,
        }),
        WorkflowStepState::KeptRunning => match &step.outcome {
            Some(PublicStepOutcome::ChildStepKeptRunning {
                child,
                parent_ended_at,
            }) => StepFacts::KeptRunning(StepKeptRunning {
                number,
                node,
                kind,
                child: workflow_run_of(*child),
                recorded_at,
                parent_ended_at: *parent_ended_at,
            }),
            Some(
                PublicStepOutcome::Succeeded { .. }
                | PublicStepOutcome::Failed { .. }
                | PublicStepOutcome::SignalConsumed { .. }
                | PublicStepOutcome::SystemFailure { .. }
                | PublicStepOutcome::Cancelled { .. }
                | PublicStepOutcome::DeadlinePassed { .. }
                | PublicStepOutcome::EndJoinNotMet { .. }
                | PublicStepOutcome::EndJoinNotMetErased { .. }
                | PublicStepOutcome::NodeSkipped { .. },
            )
            | None => defect(
                "steps".to_owned(),
                format!("the kept step {number} has no record of the end of the parent"),
            ),
        },
    }
}

#[cfg(test)]
mod attempt_tests {
    use chrono::{TimeZone, Utc};

    use super::*;

    fn at(second: u32) -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 18, 10, 0, second)
            .single()
            .expect("an instant")
    }

    fn row(status: TaskAttemptEntryStatus) -> PublicTaskAttempt {
        PublicTaskAttempt {
            attempt: 1,
            status,
            claims: 2,
            worker_id: Some(7),
            claimed_at: Some(at(1)),
            began_at: Some(at(2)),
            ended_at: Some(at(3)),
            retry_due_at: None,
            ended_by: None,
            ended_how: None,
            exit_kind: None,
            exit_value: None,
            cause: CoreEndCause::NoCause,
            error_code: None,
            error_message: None,
            error_data: None,
        }
    }

    #[test]
    fn a_drain_release_row_reads_as_an_attempt_released_at_a_drain_with_its_release_time() {
        let facts = attempt_facts_of(&row(TaskAttemptEntryStatus::ReleasedAtDrain))
            .expect("the attempt reads");
        match &facts {
            AttemptFacts::ReleasedAtDrain(released) => {
                assert_eq!(released.number, 1);
                assert_eq!(released.claims, 2);
                assert_eq!(released.claimed_at, at(1));
                assert_eq!(released.began_at, at(2));
                assert_eq!(released.released_at, at(3));
            }
            other => panic!("expected ReleasedAtDrain, got {other:?}"),
        }
        assert_eq!(facts.began_at(), Some(at(2)));
        assert_eq!(facts.to_string(), "RELEASED_AT_DRAIN");
    }

    fn defect_of(attempt: PublicTaskAttempt) -> crate::PerennialDefect {
        std::panic::catch_unwind(|| attempt_facts_of(&attempt))
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .map(|boxed| *boxed)
            .expect("a PerennialDefect")
    }

    #[test]
    fn an_attempt_row_without_a_worker_or_a_claim_time_is_a_defect_that_names_the_fact() {
        let mut no_worker = row(TaskAttemptEntryStatus::ReleasedAtDrain);
        no_worker.worker_id = None;
        assert!(defect_of(no_worker).cause.contains("no worker"));
        let mut no_claim = row(TaskAttemptEntryStatus::ReleasedAtDrain);
        no_claim.claimed_at = None;
        assert!(defect_of(no_claim).cause.contains("no claim time"));
    }

    #[test]
    fn a_drain_release_row_without_a_begin_time_is_a_defect() {
        let mut no_begin = row(TaskAttemptEntryStatus::ReleasedAtDrain);
        no_begin.began_at = None;
        assert!(defect_of(no_begin).cause.contains("begin time"));
    }

    #[test]
    fn a_returned_failed_outcome_end_with_no_or_invalid_cause_data_is_unreadable_not_a_defect() {
        let ended_at = chrono::Utc::now();
        assert!(matches!(
            returned_failed_outcome_end("WAIT", Some("outer"), None, ended_at),
            EndRead::Unreadable(_)
        ));
        let invalid = DecodedValue::Decoded(b"not json".to_vec());
        assert!(matches!(
            returned_failed_outcome_end("WAIT", None, Some(&invalid), ended_at),
            EndRead::Unreadable(_)
        ));
    }

    fn final_row_ended_by(cause: CoreEndCause) -> PublicTaskAttempt {
        PublicTaskAttempt {
            ended_by: Some(perennial_core::catalog::EndedBy::Recovery),
            cause,
            ..row(TaskAttemptEntryStatus::Final(
                perennial_core::catalog::RunEndKind::Failed,
            ))
        }
    }

    #[test]
    fn an_attempt_ended_by_a_passed_deadline_reads_with_its_deadline_cause() {
        let ended = attempt_facts_of(&final_row_ended_by(CoreEndCause::Deadline(
            perennial_core::catalog::DeadlineCause::DeadlinePassedWaitingForLimitPlace,
        )))
        .expect("the attempt reads");
        assert_eq!(
            ended.to_string(),
            "ENDED BY_ENGINE DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
        );
    }

    #[test]
    fn an_attempt_ended_by_a_built_in_code_reads_with_that_code() {
        let ended = attempt_facts_of(&final_row_ended_by(CoreEndCause::BuiltIn(
            perennial_core::catalog::BuiltInCode::TaskStuck,
        )))
        .expect("the attempt reads");
        assert_eq!(ended.to_string(), "ENDED BY_ENGINE TASK_STUCK");
    }

    #[test]
    fn a_returned_failed_outcome_end_with_no_message_is_unreadable_not_an_empty_message() {
        let envelope = DecodedValue::Decoded(
            br#"{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcome","code":"UNHANDLED_EXCEPTION","message":null,"data_text":null,"ended_at_micros":null,"cause":null}"#.to_vec(),
        );
        assert!(matches!(
            returned_failed_outcome_end("step", None, Some(&envelope), chrono::Utc::now()),
            EndRead::Unreadable(_)
        ));
    }

    #[test]
    fn a_failed_attempt_keeps_its_error_data_state_encoded_erased_or_absent() {
        assert_eq!(attempt_error_data_of(&None), Ok(EncodedErrorData::NoData));
        assert_eq!(
            attempt_error_data_of(&Some(DecodedValue::Decoded(br#"{"cents":5}"#.to_vec()))),
            Ok(EncodedErrorData::Encoded(EncodedValue {
                text: r#"{"cents":5}"#.to_owned(),
                size_bytes: 11,
            }))
        );
        let erased = DecodedValue::Erased(perennial_core::values::ValueErased {
            role: perennial_core::values::CodecRole::ErrorData,
            root: perennial_core::values::CodecRoot::task_run(uuid::Uuid::nil()),
        });
        assert_eq!(
            attempt_error_data_of(&Some(erased)),
            Ok(EncodedErrorData::Erased(ErrorDataErased))
        );
    }

    #[test]
    fn error_data_of_an_attempt_that_is_no_text_is_unreadable_not_a_defect() {
        let cause = attempt_error_data_of(&Some(DecodedValue::Decoded(vec![0xff, 0xfe])))
            .expect_err("the bytes start no UTF-8 sequence");
        assert!(cause.contains("no UTF-8 text"), "{cause}");
    }

    #[test]
    fn end_reads_move_or_borrow_decoded_payload_bytes_without_copying() {
        let now = chrono::Utc::now();

        let task_bytes = vec![b'1'; 65_536];
        let task_ptr = task_bytes.as_ptr() as usize;
        let task_end = PublicTaskRunEnd {
            task_run_id: uuid::Uuid::nil(),
            origin: perennial_core::operations::reads::TaskRunOrigin::Send,
            outcome: perennial_core::catalog::RunEndKind::Completed,
            ended_by: perennial_core::catalog::EndedBy::Worker,
            ended_at: now,
            final_attempt: Some(1),
            claims: Some(1),
            worker_id: Some(1),
            claimed_at: Some(now),
            began_at: Some(now),
            ended_how: None,
            exit_kind: None,
            exit_value: None,
            cause: CoreEndCause::NoCause,
            error_code: None,
            error_message: None,
            result: Some(DecodedValue::Decoded(task_bytes)),
            error_data: None,
        };
        match task_end_read(task_end) {
            EndRead::Value(bytes) => assert_eq!(bytes.as_ptr() as usize, task_ptr),
            other => panic!("expected Value, got {:?}", std::mem::discriminant(&other)),
        }

        let wf_bytes = vec![b'2'; 65_536];
        let wf_ptr = wf_bytes.as_ptr() as usize;
        let wf_end = PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(wf_bytes)),
            ended_at: now,
        };
        match workflow_end_read(wf_end) {
            EndRead::Value(bytes) => assert_eq!(bytes.as_ptr() as usize, wf_ptr),
            other => panic!("expected Value, got {:?}", std::mem::discriminant(&other)),
        }

        let step_bytes = vec![b'3'; 65_536];
        let step_ptr = step_bytes.as_ptr() as usize;
        let step_outcome = PublicStepOutcome::Succeeded {
            value: DecodedValue::Decoded(step_bytes),
        };
        match step_end_read(&step_outcome, now) {
            EndRead::Value(bytes) => assert_eq!(bytes.as_ptr() as usize, step_ptr),
            other => panic!("expected Value, got {:?}", std::mem::discriminant(&other)),
        }
    }

    #[test]
    fn opaque_ids_store_typed_core_values_inline_and_keep_opaque_text_forms() {
        use crate::runs::{FeedPosition, TaskRunId, WorkerId, WorkflowRunId};
        assert_eq!(std::mem::size_of::<TaskRunId>(), 16);
        assert_eq!(std::mem::size_of::<WorkflowRunId>(), 16);
        assert_eq!(std::mem::size_of::<WorkerId>(), 4);
        assert_eq!(std::mem::size_of::<FeedPosition>(), 16);

        let uuid = uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0011);
        let id = TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(uuid));
        assert_eq!(id.to_core().uuid(), uuid);
        let text = id.to_string();
        assert!(text.starts_with("tr_"), "{text}");
        assert_eq!(text.parse::<TaskRunId>().expect("round-trips"), id);
        assert!(format!("{id:?}").contains(&text));
    }
}
