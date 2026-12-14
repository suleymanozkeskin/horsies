//! The public state of a workflow run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::telemetry::trace_carrier::TraceIdHex;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::registries::WorkflowForm;
use crate::broker::schedules::ScheduleFiredBy;
use crate::broker::workflow_reads::{
    LiveWakeUpFacts, WorkflowRunDetail, WorkflowRunFailureRead, WorkflowRunRecord,
};
use crate::catalog::{
    EndingTaskPolicy, GraphBuildStage, LimitPlace, PauseReason, QuarantineReason, RunEndKind,
    WakeUpQueueState, WorkflowCommand, WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode,
};
use crate::core::cut_text::cut_text_to_bytes;
use crate::core::defaults::QUARANTINE_DETAIL_MAXIMUM;
use crate::core::history::reads::detail::{DecodedValue, RunKeyText};
use crate::workflow_engine::hooks::end_cause::ResolvedEndCause;
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::workflow_engine::quarantine::{render_quarantine_detail, QuarantineId};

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
    pub parent_workflow_run_id: Option<Uuid>,
    pub parent_step_seq: Option<i32>,
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
    pub origin: WorkflowOrigin,
    pub schedule_name: Option<String>,
    pub fire_time: Option<DateTime<Utc>>,
    pub fired_by: Option<ScheduleFiredBy>,
    pub skipped_before: Option<i32>,
    pub rerun_of_workflow_run_id: Option<Uuid>,
    pub started_by_workflow_run_id: Option<Uuid>,
    pub started_by_step_seq: Option<i32>,
    pub hook_of_workflow_run_id: Option<Uuid>,
    pub hook_of_step_seq: Option<i32>,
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

/// The public state of a workflow run: the answer of `state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicWorkflowRunState {
    pub run: PublicWorkflowRunFacts,
    pub live_wake_up: Option<PublicLiveWakeUp>,
    /// The decoded output of a completed run, or the raw error payload of a
    /// failed run that has no structured error.
    pub result_or_error: Option<DecodedValue>,
    /// The structured error of a run that failed with one.
    pub failure: Option<WorkflowRunFailureRead>,
    /// Why an ended run ended as it did. `None`: the run has not ended.
    pub end_cause: Option<ResolvedEndCause>,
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

impl From<&WorkflowRunRecord> for PublicWorkflowRunFacts {
    fn from(run: &WorkflowRunRecord) -> Self {
        Self {
            workflow_run_id: run.workflow_run_id,
            root_workflow_run_id: run.root_workflow_run_id,
            parent_workflow_run_id: run.parent_workflow_run_id,
            parent_step_seq: run.parent_step_seq,
            workflow_name: run.workflow_name.clone(),
            version: run.version,
            form: run.form,
            origin: run.origin,
            schedule_name: run.schedule_name.clone(),
            fire_time: run.fire_time,
            fired_by: run.fired_by,
            skipped_before: run.skipped_before,
            rerun_of_workflow_run_id: run.rerun_of_workflow_run_id,
            started_by_workflow_run_id: run.started_by_workflow_run_id,
            started_by_step_seq: run.started_by_step_seq,
            hook_of_workflow_run_id: run.hook_of_workflow_run_id,
            hook_of_step_seq: run.hook_of_step_seq,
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
        }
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

impl From<&WorkflowRunDetail> for PublicWorkflowRunState {
    fn from(detail: &WorkflowRunDetail) -> Self {
        Self {
            run: PublicWorkflowRunFacts::from(&detail.run),
            live_wake_up: detail.live_wake_up.as_ref().map(PublicLiveWakeUp::from),
            result_or_error: detail.result_or_error.clone(),
            failure: detail.failure.clone(),
            end_cause: detail.end_cause.clone(),
        }
    }
}
