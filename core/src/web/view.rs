//! The JSON views of the web routes: one frozen record per read, built from
//! the typed read results. A view carries ids, codes, counts and times. Of a
//! value of the app it carries the size, or that it was erased. The one value
//! that a view shows is a published value (`run_parts`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use perennial_core_model::catalog::{
    AttemptEndedBy, ChildProcessExitKind, GraphBuildStage, LimitPlace, PauseReason,
    QuarantineReason, RunEndKind, TaskRunStateCode, WakeUpQueueState, WorkflowCommand,
    WorkflowOrigin, WorkflowRunState, WorkflowRunStateCode,
};
use perennial_core_model::core::declarations::{
    PlaceReuse, PlaceReuseStart, RunLimitWhenFull, WorkflowForm,
};
use perennial_core_model::core::defaults::{DEFAULT_MAX_STEPS_PER_SEGMENT, PAGE_MAXIMUM};
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_store::broker::ops::limit_list::ListedLimit;
use perennial_core_store::broker::ops::workflow_view::StepFacts;
use perennial_core_store::broker::output_chunks::cut_outputs::CutOutputList;
use perennial_core_store::broker::schedules::{
    ScheduleFiringState, ScheduleOwner, ScheduleRecord, ScheduleTarget,
};
use perennial_core_store::broker::workflow_history::WakeUpRow;
use perennial_core_store::broker::workflow_reads::{
    LiveWakeUpFacts, WorkflowListEntry, WorkflowListPage, WorkflowRunDetail,
    WorkflowRunFailureRead, WorkflowRunRecord, WorkflowStepKind, WorkflowStepState,
};
use perennial_core_store::history::reads::detail::RunKeyText;
use perennial_core_store::history::reads::{
    DecodedValue, LiveAttemptFacts, TaskAttemptEntryStatus, TaskListEntry, TaskListPage,
    TaskRunAttemptEntry, TaskRunDetail, TaskRunEndRecord, TaskRunLifecycleState,
};
use perennial_core_store::workflow_engine::graph_runtime::{DecodedGraphShape, GraphNodeKind};
use perennial_core_store::workflow_engine::join_tree::GraphJoinTree;
use perennial_core_store::workflow_engine::quarantine::detail::{
    render_quarantine_detail, QuarantineDetail,
};
use perennial_core_store::workflow_engine::quarantine::list::{QuarantinedRun, QuarantinedRunPage};
use perennial_core_store::workflow_engine::quarantine::live_call::{
    CodeAtStep, LiveCall, LiveCallNames,
};

use super::commands::RunningSteps;
use super::common::ApiError;
use super::run_parts::{EndHookView, OpenWaitView, PublishedValueView, SignalView};
use super::schedule_fires::next_fires as coming_fires;
use super::started_by::{task_run_starter, workflow_run_starter, StartedByView};
use super::time_text::{
    optional_task_run, optional_utc, optional_workflow_run, task_run, utc, utc_list, workflow_run,
    workflow_run_text, RunIdView,
};

/// A stored value as a view shows it: its size, or its erasure. The value
/// itself is never in a view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ValueView {
    /// Bytes are stored; `bytes` counts the stored form.
    Stored { bytes: usize },
    /// The key of the run tree was destroyed.
    Erased,
}

impl ValueView {
    pub(crate) fn of(value: &DecodedValue) -> Self {
        match value {
            DecodedValue::Decoded(bytes) => Self::Stored { bytes: bytes.len() },
            DecodedValue::Erased(_) => Self::Erased,
        }
    }
}

fn value_of(value: Option<&DecodedValue>) -> Option<ValueView> {
    value.map(ValueView::of)
}

fn form_text(form: WorkflowForm) -> &'static str {
    match form {
        WorkflowForm::Graph => "GRAPH",
        WorkflowForm::DurableFunction => "DURABLE_FUNCTION",
    }
}

fn when_full_text(when_full: RunLimitWhenFull) -> &'static str {
    match when_full {
        RunLimitWhenFull::Wait => "WAIT",
        RunLimitWhenFull::Refuse => "REFUSE",
    }
}

fn owner_text(owner: ScheduleOwner) -> &'static str {
    match owner {
        ScheduleOwner::Code => "CODE",
        ScheduleOwner::Data => "DATA",
    }
}

fn firing_text(state: ScheduleFiringState) -> &'static str {
    match state {
        ScheduleFiringState::Firing => "FIRING",
        ScheduleFiringState::Paused => "PAUSED",
    }
}

// ---- task runs ----

#[derive(Debug, Serialize)]
pub(crate) struct TaskEntryView {
    #[serde(serialize_with = "task_run")]
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub task_name: String,
    /// `None`: the run of a step inside a wake-up, which has no queue.
    pub queue_name: Option<String>,
    /// The current attempt, or the one that ended the run.
    pub attempt: Option<i16>,
    pub worker_id: Option<i32>,
    #[serde(serialize_with = "optional_utc")]
    pub claimed_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub began_at: Option<DateTime<Utc>>,
    pub error_code: Option<String>,
    pub origin: TaskRunOrigin,
    pub priority: i16,
    pub max_attempts: i16,
    #[serde(serialize_with = "utc")]
    pub sent_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    /// The latest time at which an attempt of the run may begin.
    #[serde(serialize_with = "optional_utc")]
    pub start_by: Option<DateTime<Utc>>,
    pub state: TaskRunStateCode,
    pub end_outcome: Option<RunEndKind>,
    #[serde(serialize_with = "optional_utc")]
    pub ended_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_task_run")]
    pub rerun_of_task_run_id: Option<Uuid>,
}

impl From<&TaskListEntry> for TaskEntryView {
    fn from(entry: &TaskListEntry) -> Self {
        Self {
            task_run_id: entry.task_run_id,
            retention_class_id: entry.retention_class_id,
            task_name: entry.task_name.clone(),
            queue_name: entry.queue.name().map(str::to_owned),
            attempt: entry.attempt,
            worker_id: entry.worker_id,
            claimed_at: entry.claimed_at,
            began_at: entry.began_at,
            error_code: entry.error_code.clone(),
            origin: entry.origin,
            priority: entry.priority,
            max_attempts: entry.max_attempts,
            sent_at: entry.sent_at,
            due_at: entry.due_at,
            start_by: entry.deadline,
            state: entry.state_code,
            end_outcome: entry.end_outcome,
            ended_at: entry.ended_at,
            rerun_of_task_run_id: entry.rerun_of_task_run_id,
        }
    }
}

/// One page of a list: its rows, the cursor of the next page, and whether a
/// next page exists.
#[derive(Debug, Serialize)]
pub(crate) struct PageView<T> {
    pub entries: Vec<T>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

pub(crate) fn task_page(page: &TaskListPage, cursor: Option<String>) -> PageView<TaskEntryView> {
    PageView {
        entries: page.entries.iter().map(TaskEntryView::from).collect(),
        next_cursor: cursor,
        has_more: page.has_more,
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct LiveAttemptView {
    pub state: &'static str,
    pub state_code: TaskRunStateCode,
    pub limit_place: LimitPlace,
    pub attempt: i16,
    pub claims: i16,
    pub suspect_count: i16,
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_utc")]
    pub arrives_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub claimed_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub begun_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub lease_until: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub stop_requested_at: Option<DateTime<Utc>>,
    pub worker_id: Option<i32>,
    pub claim_generation: Option<i64>,
}

impl From<&LiveAttemptFacts> for LiveAttemptView {
    fn from(live: &LiveAttemptFacts) -> Self {
        Self {
            state: live.state.as_str(),
            state_code: live.state_code,
            limit_place: live.limit_place,
            attempt: live.attempt,
            claims: live.claims,
            suspect_count: live.suspect_count,
            due_at: live.due_at,
            arrives_at: live.arrives_at,
            claimed_at: live.claimed_at,
            begun_at: live.begun_at,
            lease_until: live.lease_until,
            stop_requested_at: live.stop_requested_at,
            worker_id: live.worker_id,
            claim_generation: live.claim_generation,
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct EndedRunView {
    pub outcome: RunEndKind,
    pub ended_by: AttemptEndedBy,
    #[serde(serialize_with = "utc")]
    pub ended_at: DateTime<Utc>,
    pub final_attempt: Option<i16>,
    pub claims: Option<i16>,
    pub worker_id: Option<i32>,
    #[serde(serialize_with = "optional_utc")]
    pub began_at: Option<DateTime<Utc>>,
    pub exit_kind: Option<&'static str>,
    pub exit_value: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub result: Option<ValueView>,
    pub error_data: Option<ValueView>,
}

impl From<&TaskRunEndRecord> for EndedRunView {
    fn from(end: &TaskRunEndRecord) -> Self {
        Self {
            outcome: end.outcome,
            ended_by: end.ended_by,
            ended_at: end.ended_at,
            final_attempt: end.final_attempt,
            claims: end.claims,
            worker_id: end.worker_id,
            began_at: end.began_at,
            exit_kind: end.exit_kind.map(ChildProcessExitKind::as_str),
            exit_value: end.exit_value,
            error_code: end.error_code.clone(),
            error_message: end.error_message.clone(),
            result: value_of(end.result.as_ref()),
            error_data: value_of(end.error_data.as_ref()),
        }
    }
}

/// The lifecycle of a task run: a live attempt, or its end.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum LifecycleView {
    Live(LiveAttemptView),
    Ended(EndedRunView),
}

#[derive(Debug, Serialize)]
pub(crate) struct TaskRunView {
    #[serde(serialize_with = "task_run")]
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub task_name: String,
    pub queue_name: Option<String>,
    pub run_limit_id: Option<i32>,
    pub priority: i16,
    pub max_attempts: i16,
    pub origin: TaskRunOrigin,
    #[serde(serialize_with = "optional_workflow_run")]
    pub workflow_run_id: Option<Uuid>,
    pub step_seq: Option<i32>,
    pub started_by: StartedByView,
    #[serde(serialize_with = "optional_task_run")]
    pub rerun_of_task_run_id: Option<Uuid>,
    #[serde(serialize_with = "optional_task_run")]
    pub rerun_root_task_run_id: Option<Uuid>,
    pub trace_id: Option<Uuid>,
    #[serde(serialize_with = "utc")]
    pub sent_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    /// The latest time at which an attempt of the run may begin.
    #[serde(serialize_with = "optional_utc")]
    pub start_by: Option<DateTime<Utc>>,
    pub lifecycle: LifecycleView,
}

impl TaskRunView {
    /// The view of `detail`.
    ///
    /// Errors: `STORED_ROW_REFUSED` for a row that lacks a fact of its origin.
    pub(crate) fn of(detail: &TaskRunDetail) -> Result<Self, ApiError> {
        let run = &detail.run;
        let lifecycle = match &detail.state {
            TaskRunLifecycleState::Live(live) => LifecycleView::Live(live.into()),
            TaskRunLifecycleState::Ended(end) => LifecycleView::Ended(end.as_ref().into()),
        };
        Ok(Self {
            task_run_id: run.task_run_id,
            retention_class_id: run.retention_class_id,
            task_name: run.task_name.clone(),
            queue_name: run.queue.name().map(str::to_owned),
            run_limit_id: run.run_limit_id,
            priority: run.priority,
            max_attempts: run.max_attempts,
            origin: run.origin,
            workflow_run_id: run.workflow_run_id,
            step_seq: run.step_seq,
            started_by: task_run_starter(run)?,
            rerun_of_task_run_id: run.rerun_of_task_run_id,
            rerun_root_task_run_id: run.rerun_root_task_run_id,
            trace_id: run.trace_id,
            sent_at: run.sent_at,
            due_at: run.due_at,
            start_by: run.deadline,
            lifecycle,
        })
    }
}

/// Where an attempt stands: queued or running, released at a drain, replaced
/// by a retry, or the final attempt of an ended run.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum AttemptStatusView {
    Live { state: &'static str },
    ReleasedAtDrain,
    Superseded,
    Final { outcome: RunEndKind },
}

#[derive(Debug, Serialize)]
pub(crate) struct AttemptView {
    pub attempt: i16,
    pub status: AttemptStatusView,
    pub claims: i16,
    pub worker_id: Option<i32>,
    #[serde(serialize_with = "optional_utc")]
    pub claimed_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub began_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub ended_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub retry_due_at: Option<DateTime<Utc>>,
    pub ended_by: Option<AttemptEndedBy>,
    pub exit_kind: Option<&'static str>,
    pub exit_value: Option<i32>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

impl From<&TaskRunAttemptEntry> for AttemptView {
    fn from(entry: &TaskRunAttemptEntry) -> Self {
        let status = match entry.status {
            TaskAttemptEntryStatus::Live(state) => AttemptStatusView::Live {
                state: state.as_str(),
            },
            TaskAttemptEntryStatus::ReleasedAtDrain => AttemptStatusView::ReleasedAtDrain,
            TaskAttemptEntryStatus::Superseded => AttemptStatusView::Superseded,
            TaskAttemptEntryStatus::Final(outcome) => AttemptStatusView::Final { outcome },
        };
        Self {
            attempt: entry.attempt,
            status,
            claims: entry.claims,
            worker_id: entry.worker_id,
            claimed_at: entry.claimed_at,
            began_at: entry.began_at,
            ended_at: entry.ended_at,
            retry_due_at: entry.retry_due_at,
            ended_by: entry.ended_by,
            exit_kind: entry.exit_kind.map(ChildProcessExitKind::as_str),
            exit_value: entry.exit_value,
            error_code: entry.error_code.clone(),
            error_message: entry.error_message.clone(),
        }
    }
}

/// The live output of one attempt that was cut.
#[derive(Debug, Serialize)]
pub(crate) struct CutOutputView {
    pub attempt: i16,
    /// The number of the last stored chunk; 0 when no chunk was stored.
    pub last_chunk: i32,
}

/// What the database holds of the live output of a task run.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum TaskOutputView {
    /// The partition of the output exists. `cuts` has the attempts whose output was cut, in their
    /// order.
    Stored { cuts: Vec<CutOutputView> },
    /// The partition of the output does not exist. The view names no cause: retention can have
    /// dropped it, or somebody did it by hand.
    Gone { partition: String },
}

impl From<CutOutputList> for TaskOutputView {
    fn from(found: CutOutputList) -> Self {
        match found {
            CutOutputList::Listed(cuts) => Self::Stored {
                cuts: cuts
                    .iter()
                    .map(|cut| CutOutputView {
                        attempt: cut.attempt,
                        last_chunk: cut.last_chunk,
                    })
                    .collect(),
            },
            CutOutputList::MissingLeaf { leaf_name } => Self::Gone {
                partition: leaf_name,
            },
        }
    }
}

/// The detail of a task run: the run, its attempts, its live output and its published values.
#[derive(Debug, Serialize)]
pub(crate) struct TaskDetailView {
    pub run: TaskRunView,
    pub attempts: Vec<AttemptView>,
    pub output: TaskOutputView,
    pub published_values: Vec<PublishedValueView>,
}

// ---- durable functions and graphs ----

#[derive(Debug, Serialize)]
pub(crate) struct WorkflowEntryView {
    #[serde(serialize_with = "workflow_run")]
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub workflow_name: String,
    pub version: i16,
    pub form: &'static str,
    pub origin: WorkflowOrigin,
    pub depth: i16,
    pub state: WorkflowRunState,
    pub state_code: WorkflowRunStateCode,
    pub end_kind: Option<RunEndKind>,
    pub limit_place: LimitPlace,
    pub build_stage: Option<GraphBuildStage>,
    #[serde(serialize_with = "utc")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_utc")]
    pub deadline: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub ended_at: Option<DateTime<Utc>>,
}

impl From<&WorkflowListEntry> for WorkflowEntryView {
    fn from(entry: &WorkflowListEntry) -> Self {
        Self {
            workflow_run_id: entry.workflow_run_id,
            retention_class_id: entry.retention_class_id,
            workflow_name: entry.workflow_name.clone(),
            version: entry.version,
            form: form_text(entry.form),
            origin: entry.origin,
            depth: entry.depth,
            state: entry.state,
            state_code: entry.state_code,
            end_kind: entry.end_kind,
            limit_place: entry.limit_place,
            build_stage: entry.build_stage,
            started_at: entry.started_at,
            due_at: entry.due_at,
            deadline: entry.deadline,
            ended_at: entry.ended_at,
        }
    }
}

pub(crate) fn workflow_page(
    page: &WorkflowListPage,
    cursor: Option<String>,
) -> PageView<WorkflowEntryView> {
    PageView {
        entries: page.entries.iter().map(WorkflowEntryView::from).collect(),
        next_cursor: cursor,
        has_more: page.has_more,
    }
}

/// The wake-up of a durable function run, or of a graph run's engine turn.
#[derive(Debug, Serialize)]
pub(crate) struct WakeUpView {
    pub queue_state: WakeUpQueueState,
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_utc")]
    pub claimed_at: Option<DateTime<Utc>>,
    pub claim_generation: Option<i64>,
    pub worker_id: Option<i32>,
    pub priority: i16,
}

impl From<&LiveWakeUpFacts> for WakeUpView {
    fn from(live: &LiveWakeUpFacts) -> Self {
        Self {
            queue_state: live.state,
            due_at: live.due_at,
            claimed_at: live.claimed_at,
            claim_generation: live.claim_generation,
            worker_id: live.worker_id,
            priority: live.priority,
        }
    }
}

/// The wake-up counters that the run row keeps, whether or not a wake-up is
/// queued.
#[derive(Debug, Serialize)]
pub(crate) struct WakeUpCountersView {
    pub generation: Option<i64>,
    pub crash_count: i16,
    pub suspect_count: i16,
    pub worker_id: Option<i32>,
    #[serde(serialize_with = "optional_utc")]
    pub began_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub(crate) struct FailureView {
    pub code: String,
    pub message: Option<String>,
    pub data: Option<ValueView>,
}

impl From<&WorkflowRunFailureRead> for FailureView {
    fn from(failure: &WorkflowRunFailureRead) -> Self {
        Self {
            code: failure.code.clone(),
            message: failure.message.clone(),
            data: value_of(failure.data.as_ref()),
        }
    }
}

/// The warn line of a durable function segment that has reached its fill
/// threshold: the active segment, its recorded steps, and its declared limit.
#[derive(Debug, Serialize)]
pub(crate) struct SegmentFillWarningView {
    pub segment: i32,
    pub steps_used: i32,
    pub step_limit: i32,
}

/// Engine tuning: the fill level of a durable function segment at which the
/// run view warns. Raising it warns later; lowering it warns earlier. It
/// changes no engine decision and no record.
const SEGMENT_FILL_WARNING_NUMERATOR: u32 = 4;
const SEGMENT_FILL_WARNING_DENOMINATOR: u32 = 5;

/// The fill warning of `detail`'s active segment, when its recorded steps
/// reach the threshold of the declared limit of its version.
pub(crate) fn segment_fill_warning(
    detail: &WorkflowRunDetail,
    steps: &[StepFacts],
    limits: &BTreeMap<(String, i16), u32>,
) -> Option<SegmentFillWarningView> {
    let segment = detail.run.segment?;
    let first_seq = detail.run.segment_first_seq?;
    let steps_used = steps
        .iter()
        .filter(|step| step.step_seq > first_seq)
        .map(|step| step.step_seq.saturating_sub(first_seq))
        .max()
        .unwrap_or(0);
    let limit = limits
        .get(&(detail.run.workflow_name.clone(), detail.run.version))
        .copied()
        .unwrap_or(DEFAULT_MAX_STEPS_PER_SEGMENT);
    let used_scaled =
        u64::from(steps_used.unsigned_abs()) * u64::from(SEGMENT_FILL_WARNING_DENOMINATOR);
    let limit_scaled = u64::from(limit) * u64::from(SEGMENT_FILL_WARNING_NUMERATOR);
    if used_scaled < limit_scaled {
        return None;
    }
    Some(SegmentFillWarningView {
        segment,
        steps_used,
        step_limit: i32::try_from(limit).unwrap_or(i32::MAX),
    })
}

/// The wait line of a run whose open child step runs the quarantined child
/// `child`, with the child in the API text form of a run id.
pub(crate) fn quarantined_child_wait(
    child: Uuid,
) -> Result<String, perennial_core_model::core::id_texts::TextFormError> {
    let child = workflow_run_text(child)?;
    Ok(format!("waiting on a quarantined child run {child}"))
}

/// One wake-up that ended of a workflow run.
#[derive(Debug, Serialize)]
pub(crate) struct WakeUpTurnView {
    pub generation: i64,
    #[serde(serialize_with = "utc")]
    pub began_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub ended_at: DateTime<Utc>,
    pub worker_id: i32,
    pub steps_recorded: i32,
    pub ended_how: &'static str,
    pub exit_kind: Option<&'static str>,
    pub exit_value: Option<i32>,
}

impl From<&WakeUpRow> for WakeUpTurnView {
    fn from(row: &WakeUpRow) -> Self {
        Self {
            generation: row.generation,
            began_at: row.began_at,
            ended_at: row.ended_at,
            worker_id: row.worker_id,
            steps_recorded: row.steps_recorded,
            ended_how: row.ended_how.as_str(),
            exit_kind: row.exit_kind.map(ChildProcessExitKind::as_str),
            exit_value: row.exit_value,
        }
    }
}

/// The most wake-up turns, and the most signals, of a detail view: the newest
/// of each. The same bound as a list page, so a view holds at most one page of
/// each and says when it left older ones out.
pub(crate) const NEWEST_ROWS_MAXIMUM: usize = PAGE_MAXIMUM;

#[derive(Debug, Serialize)]
pub(crate) struct WorkflowRunView {
    #[serde(serialize_with = "workflow_run")]
    pub workflow_run_id: Uuid,
    #[serde(serialize_with = "workflow_run")]
    pub root_workflow_run_id: Uuid,
    #[serde(serialize_with = "optional_workflow_run")]
    pub parent_workflow_run_id: Option<Uuid>,
    pub parent_step_seq: Option<i32>,
    pub retention_class_id: i16,
    pub workflow_name: String,
    pub version: i16,
    pub form: &'static str,
    pub origin: WorkflowOrigin,
    pub started_by: StartedByView,
    pub idempotency_key: Option<String>,
    pub idempotency_key_erased: bool,
    pub depth: i16,
    pub state: WorkflowRunState,
    pub state_code: WorkflowRunStateCode,
    pub allowed_commands: Vec<WorkflowCommand>,
    pub end_kind: Option<RunEndKind>,
    pub limit_place: LimitPlace,
    pub build_stage: Option<GraphBuildStage>,
    pub segment: Option<i32>,
    pub open_steps: i32,
    pub failed_steps: i32,
    pub pause_reason: Option<PauseReason>,
    pub quarantine_reason: Option<QuarantineReason>,
    pub quarantine_detail: Option<String>,
    /// The step that the quarantine names; `None` for a run that is not
    /// quarantined and for a reason that names no step.
    pub quarantine_step_seq: Option<i32>,
    /// What the code does now at that step, for a replay that differs from the
    /// record. `None` for every other reason.
    pub quarantine_code_now: Option<CodeAtStepView>,
    /// The id of the current quarantine, which an unblock names.
    pub quarantine_id: Option<i64>,
    #[serde(serialize_with = "optional_utc")]
    pub quarantined_at: Option<DateTime<Utc>>,
    pub wait_summary: Option<String>,
    pub limit_place_warning: Option<String>,
    pub segment_fill_warning: Option<SegmentFillWarningView>,
    pub intended_end: Option<WorkflowRunState>,
    /// What the ending of the run does to its running steps. `None`: the run
    /// did not enter an ending.
    pub running_steps: Option<RunningSteps>,
    pub pending_version_id: Option<i32>,
    pub run_limit_id: Option<i32>,
    pub trace_id: Option<Uuid>,
    #[serde(serialize_with = "utc")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub due_at: DateTime<Utc>,
    #[serde(serialize_with = "optional_utc")]
    pub ended_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub deadline: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub wake_up: Option<WakeUpView>,
    pub wake_up_counters: WakeUpCountersView,
    pub result: Option<ValueView>,
    pub failure: Option<FailureView>,
}

/// The warning of a quarantined run that still holds the place of its run
/// limit. Pure.
fn limit_place_warning(run: &WorkflowRunRecord) -> Option<String> {
    match run.state.is_quarantined() && run.limit_place == LimitPlace::HoldsPlace {
        true => Some("limit place held by a quarantined run".to_owned()),
        false => None,
    }
}

impl WorkflowRunView {
    /// The view of `detail`.
    ///
    /// Errors: `STORED_ROW_REFUSED` for a row that lacks a fact of its origin.
    pub(crate) fn of(detail: &WorkflowRunDetail) -> Result<Self, ApiError> {
        let run = &detail.run;
        let (idempotency_key, idempotency_key_erased) = match &run.idempotency_key {
            None => (None, false),
            Some(RunKeyText::Decoded(text)) => (Some(text.clone()), false),
            Some(RunKeyText::Erased(_)) => (None, true),
        };
        let quarantine = run.quarantine.as_ref();
        Ok(Self {
            workflow_run_id: run.workflow_run_id,
            root_workflow_run_id: run.root_workflow_run_id,
            parent_workflow_run_id: run.parent_workflow_run_id,
            parent_step_seq: run.parent_step_seq,
            retention_class_id: run.retention_class_id,
            workflow_name: run.workflow_name.clone(),
            version: run.version,
            form: form_text(run.form),
            origin: run.origin,
            started_by: workflow_run_starter(run)?,
            idempotency_key,
            idempotency_key_erased,
            depth: run.depth,
            state: run.state,
            state_code: run.state_code,
            allowed_commands: run.allowed_commands.to_vec(),
            end_kind: run.end_kind,
            limit_place: run.limit_place,
            build_stage: run.build_stage,
            segment: run.segment,
            open_steps: run.open_steps,
            failed_steps: run.failed_steps,
            pause_reason: run.pause_reason,
            quarantine_reason: run.quarantine_reason,
            quarantine_detail: quarantine.map(|held| render_quarantine_detail(&held.detail)),
            quarantine_step_seq: quarantine.and_then(|held| quarantined_step(&held.detail)),
            quarantine_code_now: quarantine.and_then(|held| CodeAtStepView::of(&held.detail)),
            quarantine_id: quarantine.map(|held| held.id.event_seq()),
            quarantined_at: run.quarantined_at,
            wait_summary: None,
            limit_place_warning: limit_place_warning(run),
            segment_fill_warning: None,
            intended_end: run.intended_end,
            running_steps: run.ending_task_policy.map(RunningSteps::from),
            pending_version_id: run.pending_version_id,
            run_limit_id: run.run_limit_id,
            trace_id: run.trace_id,
            started_at: run.started_at,
            due_at: run.due_at,
            ended_at: run.ended_at,
            deadline: run.deadline,
            end_window_ends_at: run.end_window_ends_at,
            wake_up: detail.live_wake_up.as_ref().map(WakeUpView::from),
            wake_up_counters: WakeUpCountersView {
                generation: run.wake_up_generation,
                crash_count: run.wake_up_crash_count,
                suspect_count: run.wake_up_suspect_count,
                worker_id: run.wake_up_worker_id,
                began_at: run.wake_up_began_at,
            },
            result: value_of(detail.result_or_error.as_ref()),
            failure: detail.failure.as_ref().map(FailureView::from),
        })
    }
}

/// The child workflow run of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct ChildRunView {
    pub state: WorkflowRunState,
    pub open_steps: i32,
    pub ended_steps: i32,
    /// The ended steps that failed.
    pub failed_steps: i32,
}

/// The turn of the run that recorded a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum StepTurnView {
    /// A turn that ended and that the detail lists.
    Ended { generation: i64 },
    /// The turn has not ended.
    Running,
    /// The turn ended before the oldest turn that the detail lists.
    OlderThanListed,
}

impl StepTurnView {
    /// The turn of `step`, from the newest turns of its run in the order of
    /// their time. A step names the turn that recorded it, and a turn is
    /// listed from its end: a step of no listed turn is newer than all of
    /// them, or older. Pure.
    pub(super) fn of(step: &StepFacts, turns: &[WakeUpRow]) -> Self {
        let listed = turns
            .iter()
            .find(|turn| turn.span_id == step.wake_up_span_id);
        match (listed, turns.last()) {
            (Some(turn), _) => Self::Ended {
                generation: turn.generation,
            },
            (None, Some(newest)) if step.recorded_at < newest.ended_at => Self::OlderThanListed,
            (None, Some(_) | None) => Self::Running,
        }
    }

    fn of_indexed(
        step: &StepFacts,
        by_span: &std::collections::HashMap<i64, i64>,
        newest_ended_at: Option<DateTime<Utc>>,
    ) -> Self {
        match (by_span.get(&step.wake_up_span_id), newest_ended_at) {
            (Some(&generation), _) => Self::Ended { generation },
            (None, Some(newest)) if step.recorded_at < newest => Self::OlderThanListed,
            (None, Some(_) | None) => Self::Running,
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct StepView {
    pub step_seq: i32,
    pub node_id: Option<String>,
    pub kind: &'static str,
    pub state: &'static str,
    /// The task of its task run, or the workflow of the run that it started
    /// or signalled.
    pub name: Option<String>,
    /// The name of the value that a publish step published.
    pub published_name: Option<String>,
    /// The segment of a durable function that recorded it.
    pub segment: Option<i32>,
    pub turn: StepTurnView,
    /// The steps that a wait waits for.
    pub wait_members: Vec<i32>,
    pub child: Option<ChildRunView>,
    #[serde(serialize_with = "optional_task_run")]
    pub task_run_id: Option<Uuid>,
    #[serde(serialize_with = "optional_workflow_run")]
    pub child_workflow_run_id: Option<Uuid>,
    #[serde(serialize_with = "optional_utc")]
    pub due_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub ended_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "utc")]
    pub recorded_at: DateTime<Utc>,
    pub remaining_dependencies: Option<i16>,
    /// The code of the error of a failed step.
    pub error_code: Option<String>,
}

impl StepView {
    /// The view of `step` in a run with the graph `shape`. `None`: the run is
    /// a durable function run, whose steps have no node.
    fn of_turn(step: &StepFacts, shape: Option<&DecodedGraphShape>, turn: StepTurnView) -> Self {
        Self {
            step_seq: step.step_seq,
            node_id: shape
                .and_then(|shape| shape.node(step.step_seq))
                .map(|node| node.node_id.clone()),
            kind: step_kind_text(step.kind),
            state: step_state_text(step.state),
            name: step.name.clone(),
            published_name: step.published_name.clone(),
            segment: step.segment,
            turn,
            wait_members: step.wait_members.clone(),
            child: step.child.map(|child| ChildRunView {
                state: child.state,
                open_steps: child.open_steps,
                ended_steps: child.ended_steps,
                failed_steps: child.failed_steps,
            }),
            task_run_id: step.task_run_id,
            child_workflow_run_id: step.child_workflow_run_id,
            due_at: step.due_at,
            started_at: step.started_at,
            ended_at: step.ended_at,
            recorded_at: step.recorded_at,
            remaining_dependencies: step.remaining_dependencies,
            error_code: step.error_code.clone(),
        }
    }
}

/// The views of `steps`, with the node names of the graph `shape` and the
/// turns that recorded them.
pub(crate) fn step_views(
    steps: &[StepFacts],
    shape: Option<&DecodedGraphShape>,
    turns: &[WakeUpRow],
) -> Vec<StepView> {
    if turns.len() <= 8 || steps.len() <= 1 {
        return steps
            .iter()
            .map(|step| StepView::of_turn(step, shape, StepTurnView::of(step, turns)))
            .collect();
    }
    let mut by_span = std::collections::HashMap::with_capacity(turns.len());
    for turn in turns {
        let _existing = by_span.entry(turn.span_id).or_insert(turn.generation);
    }
    let newest_ended_at = turns.last().map(|turn| turn.ended_at);
    steps
        .iter()
        .map(|step| {
            StepView::of_turn(
                step,
                shape,
                StepTurnView::of_indexed(step, &by_span, newest_ended_at),
            )
        })
        .collect()
}

/// The step that a quarantine names. `None`: its reason is about no one step.
/// Pure.
pub(super) fn quarantined_step(detail: &QuarantineDetail) -> Option<i32> {
    match detail {
        QuarantineDetail::JournalMismatch { step_seq, .. }
        | QuarantineDetail::StepInputChanged { step_seq, .. }
        | QuarantineDetail::StepNotInDefinitions { step_seq, .. }
        | QuarantineDetail::SegmentFull { step_seq, .. }
        | QuarantineDetail::EndHookTargetNotInDefinitions { step_seq, .. }
        | QuarantineDetail::StepStartDeploymentProblem { step_seq, .. }
        | QuarantineDetail::ObservedRunNotInDefinitions { step_seq, .. }
        | QuarantineDetail::SentRunNotInDefinitions { step_seq, .. }
        | QuarantineDetail::DurableSuspendSwallowed {
            suspended_step: step_seq,
            ..
        } => Some(*step_seq),
        QuarantineDetail::WorkflowCodeRaised { .. }
        | QuarantineDetail::WakeUpCrashLimitReached { .. }
        | QuarantineDetail::RecordUnreadable { .. }
        | QuarantineDetail::WakeUpEndNotRecorded { .. }
        | QuarantineDetail::NewSegmentVersionNotRegistered { .. }
        | QuarantineDetail::DatabaseStatementRefused { .. }
        | QuarantineDetail::NewSegmentDropsBufferedSignal { .. }
        | QuarantineDetail::NewSegmentChangesRunLimit { .. }
        | QuarantineDetail::ReturnTypeMismatch { .. }
        | QuarantineDetail::ReturnNotATaskResult { .. }
        | QuarantineDetail::ReturnValueNotStorable { .. }
        | QuarantineDetail::ReturnTextNotJson { .. }
        | QuarantineDetail::ResultDoesNotReadBack { .. }
        | QuarantineDetail::ResultRefusedByValueCodec { .. }
        | QuarantineDetail::GraphBuildRefused { .. } => None,
    }
}

/// What the code of a run does now at the step where its record differs.
#[derive(Debug, Serialize)]
#[serde(tag = "does", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum CodeAtStepView {
    /// It makes this call. The fields are the ones of a recorded step.
    MakesCall {
        kind: &'static str,
        name: Option<String>,
        /// The version of a child run that the code asks for.
        version: Option<i16>,
        /// The first steps that a stop names.
        stopped_steps: Vec<i32>,
        /// How many steps the stop names.
        stopped_step_count: u32,
    },
    /// It returned before the step.
    Returned,
    /// Its context call took the step and left no record.
    LeftNoRecord { call: String },
}

impl CodeAtStepView {
    /// The view of what `detail` says of the code. `None`: a reason that is no
    /// difference of a replay. Pure.
    fn of(detail: &QuarantineDetail) -> Option<Self> {
        let (QuarantineDetail::JournalMismatch { code_now, .. }
        | QuarantineDetail::StepInputChanged { code_now, .. }) = detail
        else {
            return None;
        };
        Some(match code_now {
            CodeAtStep::MakesCall { call } => Self::of_call(call),
            CodeAtStep::Returned => Self::Returned,
            CodeAtStep::LeftNoRecord { call } => Self::LeftNoRecord {
                call: call.as_str().to_owned(),
            },
        })
    }

    fn of_call(call: &LiveCall) -> Self {
        let (name, version, stopped_steps, stopped_step_count) = match &call.names {
            LiveCallNames::Nothing => (None, None, Vec::new(), 0),
            LiveCallNames::Name { name } => (Some(name), None, Vec::new(), 0),
            LiveCallNames::WorkflowVersion { name, version } => {
                (Some(name), Some(*version), Vec::new(), 0)
            }
            LiveCallNames::Steps { count, first } => (None, None, first.clone(), *count),
        };
        Self::MakesCall {
            kind: step_kind_text(call.step_kind.as_read()),
            name: name.map(|name| name.as_str().to_owned()),
            version,
            stopped_steps,
            stopped_step_count,
        }
    }
}

pub(super) const fn step_kind_text(kind: WorkflowStepKind) -> &'static str {
    match kind {
        WorkflowStepKind::QueuedTask => "QUEUED_TASK",
        WorkflowStepKind::InlineTask => "INLINE_TASK",
        WorkflowStepKind::DatabaseTask => "DATABASE_TASK",
        WorkflowStepKind::ChildWorkflow => "CHILD_WORKFLOW",
        WorkflowStepKind::Sleep => "SLEEP",
        WorkflowStepKind::SignalWait => "SIGNAL_WAIT",
        WorkflowStepKind::RecordedCommand => "RECORDED_COMMAND",
        WorkflowStepKind::PublishedValue => "PUBLISHED_VALUE",
        WorkflowStepKind::RecordedValue => "RECORDED_VALUE",
        WorkflowStepKind::SignalReply => "SIGNAL_REPLY",
        WorkflowStepKind::RecordedRead => "RECORDED_READ",
        WorkflowStepKind::SignalOrStart => "SIGNAL_OR_START",
        WorkflowStepKind::WaitForFirst => "WAIT_FOR_FIRST",
        WorkflowStepKind::WaitForAll => "WAIT_FOR_ALL",
        WorkflowStepKind::StopSteps => "STOP_STEPS",
        WorkflowStepKind::Signal => "SIGNAL",
        WorkflowStepKind::Join => "JOIN",
        WorkflowStepKind::Send => "SEND",
        WorkflowStepKind::Start => "START",
    }
}

pub(super) const fn step_state_text(state: WorkflowStepState) -> &'static str {
    match state {
        WorkflowStepState::Pending => "PENDING",
        WorkflowStepState::Ready => "READY",
        WorkflowStepState::Started => "STARTED",
        WorkflowStepState::Succeeded => "SUCCEEDED",
        WorkflowStepState::Failed => "FAILED",
        WorkflowStepState::Skipped => "SKIPPED",
        WorkflowStepState::Cancelled => "CANCELLED",
        WorkflowStepState::KeptRunning => "KEPT_RUNNING",
    }
}

#[cfg(test)]
mod view_allocation_tests {
    use super::*;

    #[test]
    fn step_kind_and_state_text_allocate_zero_heap_blocks() {
        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        for code in 1..=19 {
            let kind = WorkflowStepKind::from_db_code(code).expect("valid kind");
            let text = step_kind_text(kind);
            assert!(!text.is_empty());
        }
        for code in 1..=8 {
            let state = WorkflowStepState::from_db_code(code).expect("valid state");
            let text = step_state_text(state);
            assert!(!text.is_empty());
        }
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(after - before, 0);
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct GraphNodeView {
    pub step_seq: i32,
    pub node_id: String,
    pub kind: &'static str,
    /// The steps that this node waits for, with whether a failure of that
    /// step still lets this node run.
    pub depends_on: Vec<GraphEdgeView>,
}

#[derive(Debug, Serialize)]
pub(crate) struct GraphEdgeView {
    pub from_step_seq: i32,
    pub allow_failure: bool,
}

fn graph_kind_text(kind: &GraphNodeKind) -> &'static str {
    match kind {
        GraphNodeKind::Task(_) => "TASK",
        GraphNodeKind::ChildWorkflow(_) => "CHILD_WORKFLOW",
        GraphNodeKind::Sleep(_) => "SLEEP",
        GraphNodeKind::SignalWait(_) => "SIGNAL_WAIT",
        GraphNodeKind::Join => "JOIN",
    }
}

/// The edges that a node waits on. A node with no wait tree (a root of the
/// graph) waits on nothing: it has no edge, and the list is empty by that
/// fact, not by a default. Pure.
fn edges_of(waits_for: Option<&GraphJoinTree>) -> Vec<GraphEdgeView> {
    match waits_for {
        None => Vec::new(),
        Some(tree) => tree
            .distinct_edges()
            .into_iter()
            .map(|(from_step_seq, allow_failure)| GraphEdgeView {
                from_step_seq,
                allow_failure,
            })
            .collect(),
    }
}

pub(crate) fn graph_nodes(shape: &DecodedGraphShape) -> Vec<GraphNodeView> {
    shape
        .nodes
        .iter()
        .map(|node| GraphNodeView {
            step_seq: node.step_seq,
            node_id: node.node_id.clone(),
            kind: graph_kind_text(&node.kind),
            depends_on: edges_of(node.waits_for.as_ref()),
        })
        .collect()
}

/// The detail of a workflow run: the run, its steps, for a graph its shape,
/// and what the run waits for, received, published and started at its end.
#[derive(Debug, Serialize)]
pub(crate) struct WorkflowDetailView {
    pub run: WorkflowRunView,
    /// The nodes of a graph, or the steps of the current segment of a durable
    /// function.
    pub steps: Vec<StepView>,
    /// Whether ended segments of the run have older steps, which `steps` does
    /// not hold.
    pub steps_truncated: bool,
    pub graph: Option<Vec<GraphNodeView>>,
    pub open_waits: Vec<OpenWaitView>,
    /// The newest signals, in the order of their arrival.
    pub signals: Vec<SignalView>,
    /// Whether the run received older signals than `signals` holds.
    pub signals_truncated: bool,
    pub published_values: Vec<PublishedValueView>,
    pub end_hooks: Vec<EndHookView>,
    /// The newest wake-up turns, in the order of their time.
    pub wake_ups: Vec<WakeUpTurnView>,
    /// Whether the run had older turns than `wake_ups` holds.
    pub wake_ups_truncated: bool,
}

// ---- quarantines ----

#[derive(Debug, Serialize)]
pub(crate) struct QuarantineEntryView {
    #[serde(serialize_with = "workflow_run")]
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub workflow_name: String,
    pub version: i16,
    pub state: WorkflowRunState,
    pub reason: QuarantineReason,
    /// The id that an unblock names.
    pub quarantine_id: i64,
    #[serde(serialize_with = "utc")]
    pub since: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub started_at: DateTime<Utc>,
    pub detail: String,
}

impl From<&QuarantinedRun> for QuarantineEntryView {
    fn from(run: &QuarantinedRun) -> Self {
        Self {
            workflow_run_id: run.run.workflow_run_id,
            retention_class_id: run.run.retention_class_id,
            workflow_name: run.workflow_name.clone(),
            version: run.version,
            state: run.state.run_state(),
            reason: run.quarantine.detail.reason(),
            quarantine_id: run.quarantine.id.event_seq(),
            since: run.quarantine.since,
            started_at: run.started_at,
            detail: render_quarantine_detail(&run.quarantine.detail),
        }
    }
}

pub(crate) fn quarantine_page(
    page: &QuarantinedRunPage,
    cursor: Option<String>,
) -> PageView<QuarantineEntryView> {
    PageView {
        has_more: page.next.is_some(),
        entries: page.runs.iter().map(QuarantineEntryView::from).collect(),
        next_cursor: cursor,
    }
}

// ---- run limits ----

/// The time for which a place of a limit stays closed, and where it starts.
#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct PlaceReuseView {
    pub seconds: f64,
    /// `TAKE`: from one take of the place to the next. `HOLDER_END`: from the end
    /// of a holder to the next take.
    pub counts_from: &'static str,
}

impl From<PlaceReuse> for PlaceReuseView {
    fn from(reuse: PlaceReuse) -> Self {
        Self {
            seconds: reuse.delay.as_secs_f64(),
            counts_from: match reuse.counts_from {
                PlaceReuseStart::Take => "TAKE",
                PlaceReuseStart::HolderEnd => "HOLDER_END",
            },
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct RunLimitView {
    pub name: String,
    pub max_open: i32,
    pub when_full: &'static str,
    /// `None`: a place is free again at its holder's end.
    pub place_reuse: Option<PlaceReuseView>,
    /// The input field that keys the limit. `None`: no field keys it.
    pub key_field: Option<String>,
    /// The keys that hold, cool or wait.
    pub keys_in_use: i64,
    /// The keys whose places are all held or cooling.
    pub full_keys: i64,
    /// The places whose holder may run.
    pub held: i64,
    /// The places that no run may use yet.
    pub cooling: i64,
    pub waiting: i64,
    /// Whether the counts stopped before the last key in use.
    pub capped: bool,
}

impl From<&ListedLimit> for RunLimitView {
    fn from(limit: &ListedLimit) -> Self {
        Self {
            name: limit.name.clone(),
            max_open: limit.max_open,
            when_full: when_full_text(limit.when_full),
            place_reuse: limit.place_reuse.map(PlaceReuseView::from),
            key_field: limit.key_field.clone(),
            keys_in_use: limit.keys_in_use,
            full_keys: limit.full_keys,
            held: limit.held,
            cooling: limit.cooling,
            waiting: limit.waiting,
            capped: limit.capped(),
        }
    }
}

// ---- data schedules ----

#[derive(Debug, Serialize)]
pub(crate) struct ScheduleView {
    pub name: String,
    pub owner: &'static str,
    pub firing_state: &'static str,
    pub pattern: String,
    pub timezone: String,
    pub catch_up: i32,
    pub retention_class_id: i16,
    #[serde(serialize_with = "utc")]
    pub next_fire_at: DateTime<Utc>,
    /// The coming fire times, as many as the request asked for; none for a
    /// paused schedule.
    #[serde(serialize_with = "utc_list")]
    pub next_fires: Vec<DateTime<Utc>>,
    #[serde(serialize_with = "optional_utc")]
    pub last_fire_at: Option<DateTime<Utc>>,
    /// The run that the last fire started.
    pub last_fire_subject_id: Option<RunIdView>,
    #[serde(serialize_with = "optional_utc")]
    pub paused_at: Option<DateTime<Utc>>,
    pub fire_count: i32,
    pub skipped_since_fire: i32,
}

impl ScheduleView {
    /// The view of `record` with its first `next_fires` coming fire times.
    ///
    /// Errors: `STORED_ROW_REFUSED` for a stored time zone that is not known.
    pub(crate) fn of(record: &ScheduleRecord, next_fires: usize) -> Result<Self, ApiError> {
        Ok(Self {
            name: record.name.clone(),
            owner: owner_text(record.owner),
            firing_state: firing_text(record.firing_state),
            pattern: record.pattern_text.clone(),
            timezone: record.timezone.clone(),
            catch_up: record.catch_up,
            retention_class_id: record.retention_class_id,
            next_fire_at: record.next_fire_at,
            next_fires: coming_fires(record, next_fires)?,
            last_fire_at: record.last_fire_at,
            last_fire_subject_id: record.last_fire_subject_id.map(match record.target {
                ScheduleTarget::Task { .. } => RunIdView::Task,
                ScheduleTarget::Workflow { .. } => RunIdView::Workflow,
            }),
            paused_at: record.paused_at,
            fire_count: record.fire_count,
            skipped_since_fire: record.skipped_since_fire,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_variant_name_becomes_screaming_snake_text() {
        assert_eq!(step_kind_text(WorkflowStepKind::QueuedTask), "QUEUED_TASK");
        assert_eq!(step_state_text(WorkflowStepState::Pending), "PENDING");
    }

    /// A node with no wait tree has no edge; a node with a tree lists each
    /// distinct edge with its failure rule.
    #[test]
    fn a_node_without_a_wait_tree_has_no_edge_and_a_node_with_one_lists_its_edges() {
        use perennial_core_store::workflow_engine::graph_runtime::GraphEdge;
        assert!(edges_of(None).is_empty());
        let tree = GraphJoinTree::all_of(vec![GraphEdge::succeeded(1), GraphEdge::ended(2)]);
        let edges = edges_of(Some(&tree));
        let listed: Vec<(i32, bool)> = edges
            .iter()
            .map(|edge| (edge.from_step_seq, edge.allow_failure))
            .collect();
        assert_eq!(listed, vec![(1, false), (2, true)]);
    }

    #[test]
    fn an_erased_value_has_no_size_and_a_stored_value_has_no_bytes() {
        let stored = serde_json::to_string(&ValueView::Stored { bytes: 3 }).expect("json");
        assert_eq!(stored, r#"{"kind":"stored","bytes":3}"#);
        let erased = serde_json::to_string(&ValueView::Erased).expect("json");
        assert_eq!(erased, r#"{"kind":"erased"}"#);
    }
}
