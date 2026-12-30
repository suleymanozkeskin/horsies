//! The public state of a workflow run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use perennial_core_model::core::trace_carrier::TraceIdHex;
use uuid::Uuid;

use crate::broker::public_state::PublicRunOrigin;
use crate::broker::workflow_reads::{
    LiveWakeUpFacts, StepFailureCode, WorkflowRunDetail, WorkflowRunFailureCause, WorkflowRunRecord,
};
use crate::history::reads::detail::{DecodedValue, RunKeyText};
use crate::workflow_engine::hooks::end_cause::ResolvedEndCause;
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::workflow_engine::quarantine::render_quarantine_detail;
use perennial_core_model::catalog::{
    CancelCause, DeadlineCause, EndingTaskPolicy, GraphBuildStage, LimitPlace, PauseReason,
    QuarantineReason, RunEndKind, WakeUpQueueState, WorkflowCommand, WorkflowFailureCause,
    WorkflowRunState, WorkflowRunStateCode,
};
use perennial_core_model::core::cut_text::cut_text_to_bytes;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::QUARANTINE_DETAIL_MAXIMUM;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::value_codec::ValueErased;

/// The current quarantine of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicQuarantine {
    pub id: QuarantineId,
    pub reason: QuarantineReason,
    /// The words of the detail, at most `QUARANTINE_DETAIL_MAXIMUM` bytes: a
    /// longer text is cut and ends with the truncation mark.
    pub detail: String,
    pub since: DateTime<Utc>,
}

/// The facts of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicWorkflowRunFacts {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
    pub origin: PublicRunOrigin,
    pub idempotency_key: Option<RunKeyText>,
    pub depth: i16,
    pub state: WorkflowRunState,
    pub state_code: WorkflowRunStateCode,
    pub allowed_commands: Vec<WorkflowCommand>,
    pub end_kind: Option<RunEndKind>,
    pub limit_place: LimitPlace,
    pub build_stage: Option<GraphBuildStage>,
    pub segment: Option<i32>,
    pub segment_first_seq: Option<i32>,
    pub open_steps: i32,
    pub failed_steps: i32,
    pub pause_reason: Option<PauseReason>,
    pub pause_event_seq: Option<i64>,
    pub quarantine: Option<PublicQuarantine>,
    pub pending_version: Option<i16>,
    pub end_requested_at: Option<DateTime<Utc>>,
    pub intended_end: Option<WorkflowRunState>,
    pub ending_task_policy: Option<EndingTaskPolicy>,
    /// The trace id as the log records write it: 32 lowercase hex digits.
    pub trace_id: Option<TraceIdHex>,
    pub started_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub ending_started_at: Option<DateTime<Utc>>,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub wake_up_began_at: Option<DateTime<Utc>>,
    pub wake_up_worker_id: Option<i32>,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
}

/// The facts of the live wake-up of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicLiveWakeUp {
    pub state: WakeUpQueueState,
    pub due_at: DateTime<Utc>,
    pub arrives_at: Option<DateTime<Utc>>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub parked_at: Option<DateTime<Utc>>,
    pub deadline: Option<DateTime<Utc>>,
    pub worker_id: Option<i32>,
    pub priority: i16,
}

/// How an ended workflow run ended, with the data of its kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicWorkflowRunEnd {
    /// The run completed. `value` is `None` for a graph run with no completed
    /// output node.
    Completed {
        value: Option<DecodedValue>,
        ended_at: DateTime<Utc>,
    },
    /// The run failed with a declared error code.
    Failed {
        code: String,
        message: Option<String>,
        data: Option<DecodedValue>,
        ended_at: DateTime<Utc>,
    },
    /// The run failed with a code that Perennial wrote (a built-in code,
    /// `FAILED_BY_OPERATOR`, or `FAILED_BY_RUN`).
    SystemFailure {
        code: StepFailureCode,
        message: Option<String>,
        ended_at: DateTime<Utc>,
    },
    /// The run ended cancelled.
    Cancelled {
        cause: CancelCause,
        ended_at: DateTime<Utc>,
    },
    /// The run's deadline passed before it ended.
    DeadlinePassed {
        cause: DeadlineCause,
        ended_at: DateTime<Utc>,
    },
    /// A graph run ended because its `completes_when` end join was not met.
    EndJoinNotMet {
        not_completed: Vec<String>,
        total: u32,
        ended_at: DateTime<Utc>,
    },
    /// A graph run ended with an unmet end join whose stored detail was erased.
    EndJoinNotMetErased {
        erased: ValueErased,
        ended_at: DateTime<Utc>,
    },
}

/// The public state of a workflow run: the answer of `state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicWorkflowRunState {
    pub run: PublicWorkflowRunFacts,
    pub live_wake_up: Option<PublicLiveWakeUp>,
    /// How an ended run ended, with the data of its kind. `None`: the run has
    /// not ended.
    pub end: Option<PublicWorkflowRunEnd>,
}

impl From<&ListedQuarantine> for PublicQuarantine {
    fn from(quarantine: &ListedQuarantine) -> Self {
        Self {
            id: quarantine.id,
            reason: quarantine.detail.reason(),
            detail: cut_text_to_bytes(
                &render_quarantine_detail(&quarantine.detail),
                QUARANTINE_DETAIL_MAXIMUM,
            ),
            since: quarantine.since,
        }
    }
}

impl TryFrom<&WorkflowRunRecord> for PublicWorkflowRunFacts {
    type Error = &'static str;

    fn try_from(run: &WorkflowRunRecord) -> Result<Self, Self::Error> {
        let origin = PublicRunOrigin::from_workflow(run)?;
        Ok(Self {
            workflow_run_id: run.workflow_run_id,
            root_workflow_run_id: run.root_workflow_run_id,
            workflow_name: run.workflow_name.clone(),
            version: run.version,
            form: run.form,
            origin,
            idempotency_key: run.idempotency_key.clone(),
            depth: run.depth,
            state: run.state,
            state_code: run.state_code,
            allowed_commands: run.allowed_commands.to_vec(),
            end_kind: run.end_kind,
            limit_place: run.limit_place,
            build_stage: run.build_stage,
            segment: run.segment,
            segment_first_seq: run.segment_first_seq,
            open_steps: run.open_steps,
            failed_steps: run.failed_steps,
            pause_reason: run.pause_reason,
            pause_event_seq: run.pause_event_seq,
            quarantine: run.quarantine.as_ref().map(PublicQuarantine::from),
            pending_version: run.pending_version,
            end_requested_at: run.end_requested_at,
            intended_end: run.intended_end,
            ending_task_policy: run.ending_task_policy,
            trace_id: run.trace_id.map(TraceIdHex::of_uuid),
            started_at: run.started_at,
            due_at: run.due_at,
            ended_at: run.ended_at,
            ending_started_at: run.ending_started_at,
            deadline: run.deadline,
            end_window_ends_at: run.end_window_ends_at,
            wake_up_began_at: run.wake_up_began_at,
            wake_up_worker_id: run.wake_up_worker_id,
            wake_up_crash_count: run.wake_up_crash_count,
            wake_up_suspect_count: run.wake_up_suspect_count,
        })
    }
}

impl From<&LiveWakeUpFacts> for PublicLiveWakeUp {
    fn from(live: &LiveWakeUpFacts) -> Self {
        Self {
            state: live.state,
            due_at: live.due_at,
            arrives_at: live.arrives_at,
            claimed_at: live.claimed_at,
            parked_at: live.parked_at,
            deadline: live.deadline,
            worker_id: live.worker_id,
            priority: live.priority,
        }
    }
}

impl PublicWorkflowRunEnd {
    /// Builds the typed end of an ended run from its stored detail.
    /// `Ok(None)`: the run has not ended. `Err`: the stored end contradicts
    /// the schema invariants.
    pub fn from_detail(detail: &WorkflowRunDetail) -> Result<Option<Self>, &'static str> {
        let Some(end_kind) = detail.run.end_kind else {
            return Ok(None);
        };
        let Some(ended_at) = detail.run.ended_at else {
            return Err("an ended workflow run has no ended_at");
        };
        match end_kind {
            RunEndKind::Completed => Ok(Some(Self::Completed {
                value: detail.result_or_error.clone(),
                ended_at,
            })),
            RunEndKind::Failed => failed_end_of(detail, ended_at).map(Some),
            RunEndKind::Cancelled => match &detail.end_cause {
                Some(ResolvedEndCause::Cancel(cause)) => Ok(Some(Self::Cancelled {
                    cause: *cause,
                    ended_at,
                })),
                Some(
                    ResolvedEndCause::NoCause
                    | ResolvedEndCause::StoredError
                    | ResolvedEndCause::FailedByCommand { .. }
                    | ResolvedEndCause::Deadline(_),
                )
                | None => Err("a cancelled workflow run has no cancel cause"),
            },
            RunEndKind::DeadlinePassed => match &detail.end_cause {
                Some(ResolvedEndCause::Deadline(cause)) => Ok(Some(Self::DeadlinePassed {
                    cause: *cause,
                    ended_at,
                })),
                Some(
                    ResolvedEndCause::NoCause
                    | ResolvedEndCause::StoredError
                    | ResolvedEndCause::FailedByCommand { .. }
                    | ResolvedEndCause::Cancel(_),
                )
                | None => Err("an expired workflow run has no deadline cause"),
            },
        }
    }
}

/// The typed end of a failed workflow run from its stored failure envelope.
fn failed_end_of_failure(
    failure: &crate::broker::workflow_reads::WorkflowRunFailureRead,
    ended_at: DateTime<Utc>,
) -> PublicWorkflowRunEnd {
    match &failure.cause {
        WorkflowRunFailureCause::Declared(_) => PublicWorkflowRunEnd::Failed {
            code: failure.code.clone(),
            message: failure.message.clone(),
            data: failure.data.clone(),
            ended_at,
        },
        WorkflowRunFailureCause::BuiltIn(
            perennial_core_model::catalog::BuiltInCode::FailedOutcomeReturned,
        ) => PublicWorkflowRunEnd::Failed {
            code: failure.code.clone(),
            message: failure.message.clone(),
            data: failure.data.clone(),
            ended_at,
        },
        WorkflowRunFailureCause::BuiltIn(code) => PublicWorkflowRunEnd::SystemFailure {
            code: StepFailureCode::BuiltIn(*code),
            message: failure.message.clone(),
            ended_at,
        },
        WorkflowRunFailureCause::FailedByOperator => PublicWorkflowRunEnd::SystemFailure {
            code: StepFailureCode::Workflow(WorkflowFailureCause::FailedByOperator),
            message: failure.message.clone(),
            ended_at,
        },
        WorkflowRunFailureCause::FailedByRun => PublicWorkflowRunEnd::SystemFailure {
            code: StepFailureCode::Workflow(WorkflowFailureCause::FailedByRun),
            message: failure.message.clone(),
            ended_at,
        },
        WorkflowRunFailureCause::EndJoinNotMet {
            not_completed,
            total,
        } => PublicWorkflowRunEnd::EndJoinNotMet {
            not_completed: not_completed.clone(),
            total: *total,
            ended_at,
        },
        WorkflowRunFailureCause::EndJoinNotMetErased(erased) => {
            PublicWorkflowRunEnd::EndJoinNotMetErased {
                erased: *erased,
                ended_at,
            }
        }
    }
}

/// Builds the typed end of a failed workflow run.
fn failed_end_of(
    detail: &WorkflowRunDetail,
    ended_at: DateTime<Utc>,
) -> Result<PublicWorkflowRunEnd, &'static str> {
    if let Some(failure) = &detail.failure {
        return Ok(failed_end_of_failure(failure, ended_at));
    }
    if let Some(ResolvedEndCause::FailedByCommand { issuer, reason }) = &detail.end_cause {
        return Ok(PublicWorkflowRunEnd::SystemFailure {
            code: StepFailureCode::Workflow(issuer.failure_cause()),
            message: Some(reason.clone()),
            ended_at,
        });
    }
    Err("a failed workflow run stores no failure envelope and no fail command cause")
}

impl TryFrom<&WorkflowRunDetail> for PublicWorkflowRunState {
    type Error = &'static str;

    fn try_from(detail: &WorkflowRunDetail) -> Result<Self, Self::Error> {
        let end = PublicWorkflowRunEnd::from_detail(detail)?;
        Ok(Self {
            run: PublicWorkflowRunFacts::try_from(&detail.run)?,
            live_wake_up: detail.live_wake_up.as_ref().map(PublicLiveWakeUp::from),
            end,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::workflow_reads::{WorkflowRunFailureCause, WorkflowRunFailureRead};

    #[test]
    fn a_failed_outcome_returned_end_with_no_data_is_failed_not_a_system_failure() {
        let end = failed_end_of_failure(
            &WorkflowRunFailureRead {
                code: "FAILED_OUTCOME_RETURNED".to_owned(),
                cause: WorkflowRunFailureCause::BuiltIn(
                    perennial_core_model::catalog::BuiltInCode::FailedOutcomeReturned,
                ),
                message: Some("outer".to_owned()),
                data: None,
            },
            Utc::now(),
        );
        assert!(matches!(
            end,
            PublicWorkflowRunEnd::Failed { ref code, data: None, .. }
                if code == "FAILED_OUTCOME_RETURNED"
        ));
    }
}
