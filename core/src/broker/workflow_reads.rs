//! 0.9.0 leaf-named workflow reads, monotonic retention-loss absence
//! classification, `ValueCodec` decoding with `ValueErased`, keyed workflow run
//! lookups, event history reads, and keyset-paginated workflow run listings.
//!
//! Critical query-plan invariants:
//! - Every by-id query against a partitioned workflow fact leaf table
//!   (`perennial_workflow_runs_<leaf>`, `perennial_workflow_run_events_<leaf>`)
//!   names BOTH primary-key columns (`(id, retention_class_id)` or
//!   `(workflow_run_id, retention_class_id)`) so
//!   `SET plan_cache_mode = force_generic_plan` always picks an Index Scan on
//!   an unanalyzed empty leaf and never falls back to a sequential scan.
//! - Multi-table by-id reads run inside a single `REPEATABLE READ` snapshot
//!   with savepoint-guarded leaf probes so missing leaves (`42P01`) never abort
//!   the outer snapshot.
//! - On miss, `perennial_partition_ranges` is queried in a fresh post-probe
//!   snapshot so any concurrent purge (`purged_at IS NOT NULL`) or drop
//!   (`state IN (3, 4, 5)` / `42P01`) monotonically produces
//!   [`WorkflowAbsenceReason::RunDroppedByRetention`].

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_classes_in, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, one_row, query_in, query_unnamed_in, read_on,
    required_column, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::range_absence::{
    absence_after_the_look, absence_in, range_absence_columns, RangeSeen,
};
use crate::broker::run_counters::counters_now_join;
use crate::broker::schedules::ScheduleFiredBy;
use crate::feed::event::DeclaredErrorCode;
use crate::history::identity::keys::workflow_key_digest;
use crate::history::identity::uuid7::{is_client_uuid7, is_engine_uuid8, uuid_time_birth_at};
use crate::history::partitions::range_of_id::range_of_id;
use crate::history::reads::{
    validate_page_size, DecodedValue, PageRequestError, RunKeyText, TaskAbsenceReason,
};
use crate::workflow_engine::args_merge::{
    decode_step_error_envelope, is_step_error_envelope, EndJoinNotMetDetail,
};
use crate::workflow_engine::graph_runtime::{
    load_graph_shape_in, DecodedGraphShape, GraphNodeKind, ShapeNodeMeta,
};
use crate::workflow_engine::hooks::end_cause::{
    read_run_ending_event_in, read_run_ending_events_in, run_end_cause, task_run_end_cause,
    ResolvedEndCause, ResolvedStepEndCause, RunEndingEvent,
};
use crate::workflow_engine::hooks::input_text::EndHookInputTextError;
use crate::workflow_engine::hooks::model::HookRun;
use crate::workflow_engine::hooks::resolve::{resolve_end_hook_input_text_in, StoredHookInput};
use crate::workflow_engine::quarantine::list::ListedQuarantine;
use crate::workflow_engine::quarantine::QuarantineDetail;
use crate::workflow_engine::signals::{
    end_request_dedup_digest, workflow_run_leaves_in, WorkflowRunLeaves,
};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Row, SqlScript, Transaction,
    TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, DeadlineCause, EndingTaskPolicy, GraphBuildStage,
    LimitPlace, PauseReason, QuarantineReason, RunEndKind, WakeUpQueueState, WorkflowCommand,
    WorkflowEventKind, WorkflowFailureCause, WorkflowOrigin, WorkflowRunState,
    WorkflowRunStateCode, WorkflowStateChangeCause,
};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, KEY_TEXT_PLAIN_MAXIMUM, PAGE_MAXIMUM,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::id_texts::{
    BinaryReader, PageCursorText, TextFormError, TextFormKind,
};
use perennial_core_model::core::task::error::ErrorCodeText;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
    ValueErased,
};

const WORKFLOW_LIST_CURSOR_VERSION: u8 = 1;
const WORKFLOW_LIST_CURSOR_LIST_TAG: u8 = 4;

static WORKFLOW_READS_CHECKOUT_TAG: TypedStatement =
    TypedStatement::new("workflow_reads_checkout", "SELECT 1", &[]);

static BATCH_TASK_RUN_END_CAUSES: TypedStatement = TypedStatement::new(
    "workflow_reads_cancelled_task_end_causes",
    "SELECT e.task_run_id, e.outcome, e.ended_by, ec.code AS error_code \
     FROM perennial.perennial_task_run_ends e \
     LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
     WHERE e.task_run_id = ANY($1::uuid[]) AND e.retention_class_id = $2",
    &[ParameterType::UuidArray, ParameterType::Int2],
);

static PROBE_WAKE_UP_QUEUE_BY_ID: TypedStatement = TypedStatement::new(
    "workflow_reads_probe_wake_up_queue",
    "SELECT \
         workflow_run_id, retention_class_id, state, due_at, arrives_at, \
         claimed_at, parked_at, claim_generation, limit_wait_seq, deadline, \
         route_id, worker_id, run_limit_id, priority \
     FROM perennial.perennial_wake_up_queue \
     WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static LOAD_WORKFLOW_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "workflow_reads_load_classes",
    "SELECT retention_class_id, kind, leaf_days \
     FROM perennial.perennial_retention_classes \
     WHERE family = 2 \
       AND ($1::smallint IS NULL OR retention_class_id = $1) \
     ORDER BY retention_class_id ASC",
    &[ParameterType::Int2],
);

static PROBE_WORKFLOW_COVERING_RANGES: TypedStatement = TypedStatement::new(
    "workflow_reads_probe_covering_ranges",
    concat!(
        "SELECT ",
        range_absence_columns!(),
        " \
     FROM perennial.perennial_retention_classes rc JOIN ",
        range_of_id!("rc.retention_class_id", "$2"),
        " \
     WHERE rc.family = 2 \
       AND rc.kind = 1 \
       AND ($1::smallint IS NULL OR rc.retention_class_id = $1) \
     ORDER BY p.retention_class_id ASC"
    ),
    &[ParameterType::Int2, ParameterType::Uuid],
);

static PROBE_WORKFLOW_KEY_ROW: TypedStatement = TypedStatement::new(
    "workflow_reads_probe_key_row",
    "SELECT \
         subject_id, \
         subject_kind, \
         state, \
         end_kind, \
         CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) \
              THEN expires_at \
              ELSE NULL \
         END AS kept_until, \
         (keep IS NULL) AS is_forever, \
         (state = 1 OR (state = 2 AND expires_at IS NOT NULL AND perennial.perennial_clock_timestamp() < expires_at)) AS still_active \
     FROM perennial.perennial_idempotency_keys \
     WHERE key_digest = $1",
    &[ParameterType::Uuid],
);

static LIST_WORKFLOW_RUNS: TypedStatement = TypedStatement::new(
    "workflow_reads_list_runs",
    "SELECT \
         w.id, \
         w.retention_class_id, \
         w.workflow_version_id, \
         wf.name AS workflow_name, \
         wv.version, \
         w.form, \
         w.origin, \
         w.depth, \
         w.state, \
         w.build_stage, \
         w.started_at, \
         w.due_at, \
         w.deadline, \
         w.ended_at, \
         w.run_limit_id, \
         q.state AS wake_up_queue_state \
     FROM perennial.perennial_workflow_runs w \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
     LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = w.id \
     WHERE ($1::text IS NULL OR wf.name = $1) \
       AND ($2::smallint IS NULL OR wv.version = $2) \
       AND ($3::smallint IS NULL OR w.form = $3) \
       AND ($4::smallint IS NULL OR w.state = $4) \
       AND ($5::smallint IS NULL OR w.retention_class_id = $5) \
       AND ($6::smallint IS NULL OR w.origin = $6) \
       AND (NOT $7::boolean OR w.ended_at IS NULL) \
       AND ($8::uuid IS NULL OR (w.id, w.retention_class_id) < ($8, $9)) \
     ORDER BY w.id DESC, w.retention_class_id DESC \
     LIMIT $10",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bool,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

static SAVEPOINT_WF_LEAF_PROBE: SqlScript = SqlScript::new(
    "workflow_reads_savepoint_leaf",
    "SAVEPOINT perennial_wf_leaf_probe",
);
static RELEASE_SAVEPOINT_WF_LEAF_PROBE: SqlScript = SqlScript::new(
    "workflow_reads_release_savepoint_leaf",
    "RELEASE SAVEPOINT perennial_wf_leaf_probe",
);
static ROLLBACK_SAVEPOINT_WF_LEAF_PROBE: SqlScript = SqlScript::new(
    "workflow_reads_rollback_savepoint_leaf",
    "ROLLBACK TO SAVEPOINT perennial_wf_leaf_probe",
);

// ---------------------------------------------------------------------------
// Public read domain types
// ---------------------------------------------------------------------------

/// Monotonic absence classification for a workflow run lookup by ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum WorkflowAbsenceReason {
    /// No workflow run with this ID exists and its covering partition range is
    /// neither open nor retention-dropped.
    RunNotFound,
    /// The workflow run's covering partition leaf was detached, dropped, or
    /// purged by retention (monotonic once entered).
    RunDroppedByRetention,
    /// The partition of the workflow run was dropped by something other than
    /// retention (monotonic once entered).
    RunDroppedOutsideRetention,
    /// No workflow run row was found yet, but an open partition range covers
    /// the ID so a concurrent start may still commit.
    RunNotFoundMayStillCommit,
}

impl From<TaskAbsenceReason> for WorkflowAbsenceReason {
    fn from(reason: TaskAbsenceReason) -> Self {
        match reason {
            TaskAbsenceReason::RunNotFound => Self::RunNotFound,
            TaskAbsenceReason::RunDroppedByRetention => Self::RunDroppedByRetention,
            TaskAbsenceReason::RunDroppedOutsideRetention => Self::RunDroppedOutsideRetention,
            TaskAbsenceReason::RunNotFoundMayStillCommit => Self::RunNotFoundMayStillCommit,
        }
    }
}

/// Outcome of any by-id workflow read operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowReadOutcome<T> {
    Found(T),
    Absent(WorkflowAbsenceReason),
}

/// Live wake-up queue facts from `perennial_wake_up_queue`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveWakeUpFacts {
    pub state: WakeUpQueueState,
    pub due_at: DateTime<Utc>,
    pub arrives_at: Option<DateTime<Utc>>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub parked_at: Option<DateTime<Utc>>,
    pub claim_generation: Option<i64>,
    pub limit_wait_seq: Option<i64>,
    pub deadline: Option<DateTime<Utc>>,
    pub route_id: i32,
    pub worker_id: Option<i32>,
    pub run_limit_id: Option<i32>,
    pub priority: i16,
}

/// Stored workflow run record decoded from `perennial_workflow_runs_<leaf>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunRecord {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub parent_workflow_run_id: Option<Uuid>,
    pub parent_step_seq: Option<i32>,
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
    pub retention_class_id: i16,
    pub origin: WorkflowOrigin,
    pub depth: i16,
    pub state: WorkflowRunState,
    pub state_code: WorkflowRunStateCode,
    pub allowed_commands: &'static [WorkflowCommand],
    pub end_kind: Option<RunEndKind>,
    pub limit_place: LimitPlace,
    pub build_stage: Option<GraphBuildStage>,
    pub shape_id: Option<i32>,
    pub segment: Option<i32>,
    pub segment_first_seq: Option<i32>,
    pub open_steps: i32,
    pub failed_steps: i32,
    pub next_ended_rank: i32,
    pub pause_reason: Option<PauseReason>,
    pub pause_event_seq: Option<i64>,
    pub quarantine_reason: Option<QuarantineReason>,
    pub quarantine_event_seq: Option<i64>,
    /// States 3, 5 and 6: the time that the transaction of the current
    /// quarantine read under the run's lock.
    pub quarantined_at: Option<DateTime<Utc>>,
    pub intended_end: Option<WorkflowRunState>,
    pub ending_task_policy: Option<EndingTaskPolicy>,
    /// The state change cause that entered the ending of the run, or the cause
    /// of its end for a run that ended with no ending. `None`: the run has
    /// neither entered ending nor ended.
    pub ending_cause: Option<WorkflowStateChangeCause>,
    pub pending_version_id: Option<i32>,
    /// The version number of the registered version that `move_to_version`
    /// named (`pending_version_id`).
    pub pending_version: Option<i16>,
    pub run_limit_id: Option<i32>,
    pub limit_key_digest: Option<Uuid>,
    pub request_digest: Uuid,
    pub key_digest: Option<Uuid>,
    /// The idempotency key text, present exactly with `key_digest`.
    pub idempotency_key: Option<RunKeyText>,
    /// The current quarantine: its id (the seq of its event), its detail and
    /// its time; present exactly with `quarantine_reason`.
    pub quarantine: Option<ListedQuarantine>,
    /// Origin schedule fire: the schedule's name, the fire time (the time part
    /// of the fixed fire id), who fired it, and the fire times skipped before.
    pub schedule_name: Option<String>,
    pub fire_time: Option<DateTime<Utc>>,
    pub fired_by: Option<ScheduleFiredBy>,
    pub skipped_before: Option<i32>,
    /// Origin rerun: the source run.
    pub rerun_of_workflow_run_id: Option<Uuid>,
    /// Origin durable start: the run that started it and its step.
    pub started_by_workflow_run_id: Option<Uuid>,
    pub started_by_step_seq: Option<i32>,
    /// Origin end hook: the subject run, and its step for a step end hook.
    pub hook_of_workflow_run_id: Option<Uuid>,
    pub hook_of_step_seq: Option<i32>,
    /// When the end request of a durable function run was recorded; none
    /// before a request.
    pub end_requested_at: Option<DateTime<Utc>>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub started_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub ended_xact_id: Option<i64>,
    pub ending_started_at: Option<DateTime<Utc>>,
    pub deadline: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub wake_up_state: i16,
    pub wake_up_generation: Option<i64>,
    pub wake_up_began_at: Option<DateTime<Utc>>,
    pub wake_up_worker_id: Option<i32>,
    pub wake_up_crash_count: i16,
    pub wake_up_suspect_count: i16,
    pub wake_up_placement: i16,
}

/// Why a workflow run failed, from the code of its stored error envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowRunFailureCause {
    /// The run's code failed it with a code that it declared.
    Declared(DeclaredErrorCode),
    /// The run failed with a code that Perennial wrote.
    BuiltIn(BuiltInCode),
    /// An operator failed the run.
    FailedByOperator,
    /// A run failed the run.
    FailedByRun,
    /// A graph run ended because its `completes_when` end join was not met.
    EndJoinNotMet {
        /// The node ids that the join needed and that did not complete, in
        /// end order, at most `END_JOIN_NOT_MET_CAP`.
        not_completed: Vec<String>,
        /// How many nodes did not complete, past the cap too.
        total: u32,
    },
    /// A graph run ended with an unmet end join whose stored detail was erased.
    EndJoinNotMetErased(ValueErased),
}

/// Decoded structured failure details from a failed workflow run's stored error envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunFailureRead {
    pub code: String,
    pub cause: WorkflowRunFailureCause,
    pub message: Option<String>,
    pub data: Option<DecodedValue>,
}

/// Complete detail read for a single workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunDetail {
    pub run: WorkflowRunRecord,
    /// The state changes of the run up to this read, from the row that gave
    /// the state of `run`: the version of that state.
    pub state_change_seq: i32,
    pub live_wake_up: Option<LiveWakeUpFacts>,
    /// Decoded output payload for completed runs (or raw codec-framed error
    /// payload when no structured error envelope is stored). Always `None` on
    /// failed runs carrying a structured error envelope.
    pub result_or_error: Option<DecodedValue>,
    /// Decoded structured error envelope when the run failed with one.
    pub failure: Option<WorkflowRunFailureRead>,
    /// Why an ended run ended as it did, from its ending event. `None`: the
    /// run has not ended.
    pub end_cause: Option<ResolvedEndCause>,
}

/// Selector for reading a single step of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StepSelector {
    /// Zero-based step index (`perennial_workflow_run_steps.step_seq`).
    BySeq(i32),
    /// Graph node identifier resolved via the run's persisted canonical shape.
    ByNodeId(String),
}

/// Stored lifecycle state of one workflow step (`perennial_workflow_run_steps.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum WorkflowStepState {
    Pending = 1,
    Ready = 2,
    Started = 3,
    Succeeded = 4,
    Failed = 5,
    Skipped = 6,
    Cancelled = 7,
    KeptRunning = 8,
}

impl WorkflowStepState {
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Pending),
            2 => Some(Self::Ready),
            3 => Some(Self::Started),
            4 => Some(Self::Succeeded),
            5 => Some(Self::Failed),
            6 => Some(Self::Skipped),
            7 => Some(Self::Cancelled),
            8 => Some(Self::KeptRunning),
            _ => None,
        }
    }

    pub const fn is_terminal(self) -> bool {
        match self {
            Self::Succeeded
            | Self::Failed
            | Self::Skipped
            | Self::Cancelled
            | Self::KeptRunning => true,
            Self::Pending | Self::Ready | Self::Started => false,
        }
    }
}

/// Stored step kind (`perennial_workflow_run_steps.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum WorkflowStepKind {
    QueuedTask = 1,
    InlineTask = 2,
    DatabaseTask = 3,
    ChildWorkflow = 4,
    Sleep = 5,
    SignalWait = 6,
    RecordedCommand = 7,
    PublishedValue = 8,
    RecordedValue = 9,
    SignalReply = 10,
    RecordedRead = 11,
    SignalOrStart = 12,
    WaitForFirst = 13,
    WaitForAll = 14,
    StopSteps = 15,
    Signal = 16,
    Join = 17,
    Send = 18,
    Start = 19,
}

impl WorkflowStepKind {
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::QueuedTask),
            2 => Some(Self::InlineTask),
            3 => Some(Self::DatabaseTask),
            4 => Some(Self::ChildWorkflow),
            5 => Some(Self::Sleep),
            6 => Some(Self::SignalWait),
            7 => Some(Self::RecordedCommand),
            8 => Some(Self::PublishedValue),
            9 => Some(Self::RecordedValue),
            10 => Some(Self::SignalReply),
            11 => Some(Self::RecordedRead),
            12 => Some(Self::SignalOrStart),
            13 => Some(Self::WaitForFirst),
            14 => Some(Self::WaitForAll),
            15 => Some(Self::StopSteps),
            16 => Some(Self::Signal),
            17 => Some(Self::Join),
            18 => Some(Self::Send),
            19 => Some(Self::Start),
            _ => None,
        }
    }

    /// What the envelope of the outcome row of a succeeded step of this kind
    /// holds, with the codec role under which the writer of this kind encodes
    /// a stored value.
    pub const fn succeeded_envelope(self) -> SucceededEnvelope {
        match self {
            Self::QueuedTask
            | Self::InlineTask
            | Self::DatabaseTask
            | Self::ChildWorkflow
            | Self::Sleep
            | Self::StopSteps
            | Self::Join => SucceededEnvelope::StoredValue(CodecRole::Output),
            Self::SignalWait => SucceededEnvelope::StoredValue(CodecRole::SignalPayload),
            Self::PublishedValue => SucceededEnvelope::StoredValue(CodecRole::PublishedValue),
            Self::RecordedValue => SucceededEnvelope::StoredValue(CodecRole::RecordedValue),
            Self::SignalReply => SucceededEnvelope::StoredValue(CodecRole::Reply),
            Self::RecordedCommand
            | Self::RecordedRead
            | Self::SignalOrStart
            | Self::WaitForFirst
            | Self::WaitForAll
            | Self::Signal
            | Self::Send
            | Self::Start => SucceededEnvelope::RecordedAnswer,
        }
    }
}

/// The form of the envelope in the outcome row of a succeeded step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SucceededEnvelope {
    /// A stored value: a codec header byte, then the value. The step reads it
    /// through the value codec under this role.
    StoredValue(CodecRole),
    /// The answer of a recorded call or a recorded wait: a form that the
    /// journal of the run defines (a JSON record, an `HJR1` or an `HWA3`
    /// frame). It carries no codec header, so the step read does not decode it
    /// as a value; the step reads as ended with no value.
    RecordedAnswer,
}

/// How a step ended, typed from its state, its recorded outcome and, for work
/// that was cancelled, the end of its work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowStepOutcomeRead {
    /// Step succeeded with a stored output value.
    Succeeded { value: DecodedValue },
    /// Step failed with a declared error code and optional message/data.
    Failed {
        code: String,
        message: Option<String>,
        data: Option<DecodedValue>,
        error_code_id: i32,
    },
    /// Signal-wait step resolved by a stored signal row.
    SignalConsumed {
        signal_seq: i64,
        payload: Option<DecodedValue>,
    },
    /// Step failed with a code that Perennial wrote (a built-in code, or a
    /// workflow failure cause other than an unmet end join).
    SystemFailure {
        code: StepFailureCode,
        message: Option<String>,
    },
    /// The step's work ended cancelled.
    Cancelled { cause: CancelCause },
    /// The step's work ended at its deadline.
    DeadlinePassed { cause: DeadlineCause },
    /// A child workflow step whose child run ended with an unmet end join.
    EndJoinNotMet {
        not_completed: Vec<String>,
        total: u32,
    },
    /// A child workflow step whose child run ended with an unmet end join whose
    /// stored detail was erased.
    EndJoinNotMetErased(ValueErased),
    /// A graph node that never ran: its `waits_for` join can no longer hold.
    NodeSkipped { node: String },
    /// The parent run ended and left this child step's run running.
    ChildStepKeptRunning {
        child: Uuid,
        parent_ended_at: DateTime<Utc>,
    },
}

/// The code of a step that Perennial failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepFailureCode {
    BuiltIn(BuiltInCode),
    Workflow(WorkflowFailureCause),
}

/// The definition of a step, as the stored facts of its run name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepDefinitionRead {
    /// A graph node that runs this task.
    TaskNode { task: String },
    /// A graph node that runs this workflow as a child.
    WorkflowNode { workflow: String },
    /// A graph node that waits for this signal.
    SignalNode { signal: String },
    /// A step of a durable function that runs a task: its task run names the
    /// task.
    TaskStep,
    /// A step of a durable function that runs a child workflow: its child run
    /// names the workflow.
    WorkflowStep,
    /// A step that runs no task and no workflow: a sleep, a join, a wait, a
    /// recorded value, or a recorded call.
    NoDefinition,
}

impl StepDefinitionRead {
    /// The definition of a step of the kind `kind`. `node` is its node in the
    /// shape of its graph; `None` for a step of a durable function. Pure.
    fn of(kind: WorkflowStepKind, node: Option<&ShapeNodeMeta>) -> Self {
        if let Some(node) = node {
            return match &node.kind {
                GraphNodeKind::Task(spec) => Self::TaskNode {
                    task: spec.task_name.clone(),
                },
                GraphNodeKind::ChildWorkflow(spec) => Self::WorkflowNode {
                    workflow: spec.workflow_name.clone(),
                },
                GraphNodeKind::SignalWait(spec) => Self::SignalNode {
                    signal: spec.signal_name.clone(),
                },
                GraphNodeKind::Sleep(_) | GraphNodeKind::Join => Self::NoDefinition,
            };
        }
        match kind {
            WorkflowStepKind::QueuedTask
            | WorkflowStepKind::InlineTask
            | WorkflowStepKind::DatabaseTask => Self::TaskStep,
            WorkflowStepKind::ChildWorkflow => Self::WorkflowStep,
            WorkflowStepKind::Sleep
            | WorkflowStepKind::SignalWait
            | WorkflowStepKind::RecordedCommand
            | WorkflowStepKind::PublishedValue
            | WorkflowStepKind::RecordedValue
            | WorkflowStepKind::SignalReply
            | WorkflowStepKind::RecordedRead
            | WorkflowStepKind::SignalOrStart
            | WorkflowStepKind::WaitForFirst
            | WorkflowStepKind::WaitForAll
            | WorkflowStepKind::StopSteps
            | WorkflowStepKind::Signal
            | WorkflowStepKind::Join
            | WorkflowStepKind::Send
            | WorkflowStepKind::Start => Self::NoDefinition,
        }
    }
}

/// Complete step record read from `perennial_workflow_run_steps_<leaf>` and its
/// optional outcome row in `perennial_workflow_run_step_outcomes_<leaf>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowStepRecord {
    pub workflow_run_id: Uuid,
    pub step_seq: i32,
    pub node_id: Option<String>,
    pub kind: WorkflowStepKind,
    pub definition: StepDefinitionRead,
    pub state: WorkflowStepState,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
    /// The run that a start, signal or signal-or-start step made or signalled.
    pub target_workflow_run_id: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    /// When the step row was first written.
    pub recorded_at: DateTime<Utc>,
    pub ended_rank: Option<i32>,
    pub remaining_dependencies: Option<i16>,
    pub succeeded_dependencies: Option<i16>,
    pub failed_dependencies: Option<i16>,
    /// How the step ended, as a typed outcome. `None`: the step has not ended.
    pub outcome: Option<WorkflowStepOutcomeRead>,
    /// The run end kind of the step's work: how its task run or child run
    /// ended. `None`: not ended, no work, or a child left running.
    pub end: Option<RunEndKind>,
}

/// Outcome of reading a single step of a workflow run.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowStepReadOutcome {
    /// Step found and decoded.
    Found(WorkflowStepRecord),
    /// Durable workflow run exists, but the requested step sequence has not been
    /// recorded yet.
    StepNotRecordedYet,
    /// Graph run has been built, but no node matches the requested selector.
    StepNotInGraph,
    /// `ByNodeId` was requested against a durable function run, which has no
    /// node ids.
    NodeIdOnDurableFunctionRun,
    /// Graph run is still in `build_stage = 2` (awaiting its first wake-up build).
    GraphNotBuiltYet,
    /// Workflow run itself is absent or dropped by retention.
    Absent(WorkflowAbsenceReason),
}

/// Outcome of reading all steps of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowStepsReadOutcome {
    /// All stored step rows in ascending `step_seq` order.
    Found(Vec<WorkflowStepRecord>),
    /// Graph run is still in `build_stage = 2` (awaiting its first wake-up build).
    GraphNotBuiltYet,
    /// Workflow run itself is absent or dropped by retention.
    Absent(WorkflowAbsenceReason),
}

/// Outcome of reading a graph workflow run's canonical persisted shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphShapeReadOutcome {
    /// Persisted canonical shape found and decoded.
    Found(DecodedGraphShape),
    /// Graph run is still in `build_stage = 2` (awaiting its first wake-up build).
    GraphNotBuiltYet,
    /// Run exists, but is a durable function workflow rather than a graph.
    NotAGraphWorkflow,
    /// Workflow run itself is absent or dropped by retention.
    Absent(WorkflowAbsenceReason),
}

/// Decoded input payload for a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunInputRead {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub input: DecodedValue,
}

/// One event row read from `perennial_workflow_run_events_<leaf>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunEventRecord {
    pub workflow_run_id: Uuid,
    pub seq: i64,
    pub at: DateTime<Utc>,
    pub step_seq: Option<i32>,
    pub kind: WorkflowEventKind,
    pub code: Option<i16>,
    pub retention_class_id: i16,
    pub data: Option<Vec<u8>>,
    pub operator_reason: Option<String>,
}

/// Outcome of looking up a workflow run by its idempotency key in
/// `perennial_idempotency_keys` (`subject_kind = 2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyedWorkflowRunRead {
    /// Active key row exists (open, within finite keep window, or `Once.forever`).
    /// Answers directly from the key row even after the run's fact partition drops.
    Found {
        workflow_run_id: Uuid,
        /// The version of the workflow that the run is on. `None`: retention
        /// dropped the run, and only its key row is left.
        version: Option<i16>,
        end_kind: Option<RunEndKind>,
        kept_until: Option<DateTime<Utc>>,
        is_forever: bool,
    },
    /// No active key row exists for `(workflow_name, key)`.
    NoKeyRow,
}

/// Keyset pagination cursor for workflow run listings, encoded as `pc_...` via
/// [`PageCursorText`] with distinct list tag `4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkflowListCursor {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
}

impl WorkflowListCursor {
    /// Encodes this cursor into its canonical `pc_...` opaque text form.
    pub fn to_text(self) -> Result<String, TextFormError> {
        let mut payload = Vec::with_capacity(20);
        payload.push(WORKFLOW_LIST_CURSOR_VERSION);
        payload.push(WORKFLOW_LIST_CURSOR_LIST_TAG);
        payload.extend_from_slice(self.workflow_run_id.as_bytes());
        payload.extend_from_slice(&self.retention_class_id.to_be_bytes());
        PageCursorText(payload).to_text()
    }

    /// Parses a `pc_...` opaque text form back into a [`WorkflowListCursor`].
    pub fn parse(text: &str) -> Result<Self, PageRequestError> {
        let wrapped = PageCursorText::parse(text)?;
        let mut reader = BinaryReader::new(&wrapped.0, TextFormKind::PageCursor);
        let version = reader.read_u8()?;
        if version == 0 {
            return Err(TextFormError::Malformed {
                expected: TextFormKind::PageCursor,
                reason: "workflow list cursor version must be >= 1",
            }
            .into());
        }
        if version > WORKFLOW_LIST_CURSOR_VERSION {
            return Err(TextFormError::NewerFormat {
                expected: TextFormKind::PageCursor,
                version,
            }
            .into());
        }
        let list_tag = reader.read_u8()?;
        if list_tag != WORKFLOW_LIST_CURSOR_LIST_TAG {
            return Err(PageRequestError::CursorOfAnotherList);
        }
        let workflow_run_id = reader.read_uuid()?;
        let retention_class_id = reader.read_i16()?;
        reader.finish()?;
        Ok(Self {
            workflow_run_id,
            retention_class_id,
        })
    }
}

/// Request for one page of workflow runs (`size` in `1..=PAGE_MAXIMUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowListPageRequest {
    pub size: usize,
    pub after: Option<WorkflowListCursor>,
    pub workflow_name: Option<String>,
    pub version: Option<i16>,
    pub form: Option<WorkflowForm>,
    pub state: Option<WorkflowRunState>,
    pub retention_class_id: Option<i16>,
    pub origin: Option<WorkflowOrigin>,
    pub open_only: bool,
}

impl WorkflowListPageRequest {
    pub fn first(size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: None,
            workflow_name: None,
            version: None,
            form: None,
            state: None,
            retention_class_id: None,
            origin: None,
            open_only: false,
        })
    }

    pub fn after(cursor: WorkflowListCursor, size: usize) -> Result<Self, PageRequestError> {
        validate_page_size(size)?;
        Ok(Self {
            size,
            after: Some(cursor),
            workflow_name: None,
            version: None,
            form: None,
            state: None,
            retention_class_id: None,
            origin: None,
            open_only: false,
        })
    }

    pub fn validate(&self) -> Result<(), PageRequestError> {
        validate_page_size(self.size)
    }

    pub fn with_workflow_name(mut self, name: impl Into<String>) -> Self {
        self.workflow_name = Some(name.into());
        self
    }

    pub fn with_version(mut self, version: i16) -> Self {
        self.version = Some(version);
        self
    }

    pub fn with_form(mut self, form: WorkflowForm) -> Self {
        self.form = Some(form);
        self
    }

    pub fn with_state(mut self, state: WorkflowRunState) -> Self {
        self.state = Some(state);
        self
    }

    pub fn with_origin(mut self, origin: WorkflowOrigin) -> Self {
        self.origin = Some(origin);
        self
    }

    pub fn with_open_only(mut self, open_only: bool) -> Self {
        self.open_only = open_only;
        self
    }
}

/// Compact summary row returned by paginated workflow run listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowListEntry {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
    pub origin: WorkflowOrigin,
    pub depth: i16,
    pub state: WorkflowRunState,
    pub state_code: WorkflowRunStateCode,
    pub end_kind: Option<RunEndKind>,
    pub limit_place: LimitPlace,
    pub build_stage: Option<GraphBuildStage>,
    pub started_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
}

/// One page of workflow run summary entries with optional keyset cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowListPage {
    pub entries: Vec<WorkflowListEntry>,
    pub next_cursor: Option<WorkflowListCursor>,
    pub has_more: bool,
}

/// Errors returned by 0.9.0 workflow read operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowReadError {
    #[error(transparent)]
    Page(#[from] PageRequestError),
    #[error(
        "invalid workflow name length: {actual_bytes} bytes (expected 1..={DEFINITION_NAME_MAX_BYTES})"
    )]
    InvalidWorkflowName { actual_bytes: usize },
    #[error(
        "invalid idempotency key length: {actual_bytes} bytes (expected 1..={KEY_TEXT_PLAIN_MAXIMUM})"
    )]
    InvalidKey { actual_bytes: usize },
    #[error("value codec error: {0}")]
    Codec(#[from] ValueCodecError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<ContractBreach> for WorkflowReadError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(breach.into())
    }
}

impl WorkflowReadError {
    /// The error as a failure of the database layer, for a caller whose reads
    /// have no other cause: the other variants are the errors of reads that
    /// take a name, a key, a page or a codec, so a read of a location never
    /// makes them.
    pub(crate) fn into_broker(self) -> BrokerError {
        match self {
            Self::Broker(error) => error,
            other @ (Self::Page(_)
            | Self::InvalidWorkflowName { .. }
            | Self::InvalidKey { .. }
            | Self::Codec(_)) => BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "workflow_reads_locate_in",
                reason: other.to_string(),
            }),
        }
    }
}

// ---------------------------------------------------------------------------
// Leaf-named SQL builders (ALWAYS predicate on BOTH primary-key columns)
// ---------------------------------------------------------------------------

/// Builds the leaf-named by-id query on `perennial_workflow_runs_<leaf>`.
/// Names both PK columns `(id, retention_class_id)` for generic-plan safety.
///
/// The counts of its steps are those of now ([`crate::broker::run_counters`]), from the row and
/// from the last two steps in `steps_leaf`, the leaf of the same range.
pub(crate) fn build_workflow_run_by_id_sql(leaf_name: &str, steps_leaf: &str) -> String {
    let counters_now = counters_now_join("w", steps_leaf);
    format!(
        "SELECT \
             w.id, w.root_workflow_run_id, w.parent_workflow_run_id, w.parent_step_seq, \
             w.workflow_version_id, wf.name AS workflow_name, wv.version, w.form, \
             w.retention_class_id, w.origin, w.depth, w.state, \
             w.build_stage, w.shape_id, w.segment, w.segment_first_seq, \
             counters_now.open_steps, w.failed_steps, counters_now.next_ended_rank, \
             w.pause_reason, w.pause_event_seq, \
             w.quarantine_reason, w.quarantine_event_seq, w.quarantined_at, \
             w.intended_end, w.ending_task_policy, w.ending_cause, w.pending_version_id, \
             pv.version AS pending_version, \
             w.run_limit_id, w.limit_key_digest, w.request_digest, w.key_digest, \
             w.key_text, w.quarantine_detail, sn.name AS schedule_name, \
             w.fired_by, w.skipped_before, w.rerun_of_workflow_run_id, \
             w.started_by_workflow_run_id, w.started_by_step_seq, \
             w.hook_of_workflow_run_id, w.hook_of_step_seq, \
             w.trace_id, w.trace_carrier, \
             w.started_at, w.due_at, w.ended_at, w.ended_xact_id, \
             w.ending_started_at, w.deadline, w.end_window_ends_at, \
             w.wake_up_state, w.wake_up_generation, w.wake_up_began_at, \
             w.wake_up_worker_id, w.wake_up_crash_count, w.wake_up_suspect_count, \
             w.wake_up_placement, w.result_or_error, w.state_change_seq \
         FROM perennial.{leaf_name} w \
         {counters_now} \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         LEFT JOIN perennial.perennial_workflow_versions pv \
           ON pv.workflow_version_id = w.pending_version_id \
         LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = w.schedule_name_id \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    )
}

/// Builds the leaf-named query of the definition name of a workflow run on
/// `perennial_workflow_runs_<leaf>`. It names both PK columns and selects no
/// value.
pub(crate) fn build_workflow_run_definition_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT wf.name AS workflow_name, wv.version, w.form \
         FROM perennial.{leaf_name} w \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    )
}

/// Builds the leaf-named input read query on `perennial_workflow_runs_<leaf>`.
/// Names both PK columns `(id, retention_class_id)` for generic-plan safety.
pub(crate) fn build_workflow_run_input_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT w.id, w.root_workflow_run_id, w.retention_class_id, w.input, w.origin, \
                w.segment, sn.name AS schedule_name \
         FROM perennial.{leaf_name} w \
         LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = w.schedule_name_id \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    )
}

/// Builds the leaf-named existence probe on `perennial_workflow_runs_<leaf>`.
/// Names both PK columns `(id, retention_class_id)` for generic-plan safety.
pub(crate) fn build_workflow_run_exists_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT w.id \
         FROM perennial.{leaf_name} w \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    )
}

/// Builds the leaf-named events query on `perennial_workflow_run_events_<leaf>`.
/// Names both PK columns `(workflow_run_id, retention_class_id)` for generic-plan safety.
pub(crate) fn build_workflow_run_events_by_id_sql(leaf_name: &str) -> String {
    format!(
        "SELECT \
             e.workflow_run_id, e.seq, e.at, e.step_seq, e.kind, e.code, \
             e.retention_class_id, e.data, e.operator_reason \
         FROM perennial.{leaf_name} e \
         WHERE e.workflow_run_id = $1 AND e.retention_class_id = $2 \
         ORDER BY e.seq ASC"
    )
}

/// Builds the leaf-named metadata probe on `perennial_workflow_runs_<leaf>` used
/// by step and shape reads. Names both PK columns `(id, retention_class_id)`.
pub(crate) fn build_workflow_run_step_header_sql(leaf_name: &str) -> String {
    format!(
        "SELECT \
             w.id, w.root_workflow_run_id, w.retention_class_id, \
             w.form, w.build_stage, w.shape_id \
         FROM perennial.{leaf_name} w \
         WHERE w.id = $1 AND w.retention_class_id = $2"
    )
}

/// Builds the leaf-named single-step query on `perennial_workflow_run_steps_<leaf>`
/// joined with `perennial_workflow_run_step_outcomes_<leaf>`. Names every PK column
/// `(workflow_run_id, step_seq, retention_class_id)` on both leaves.
pub(crate) fn build_workflow_step_by_seq_sql(steps_leaf: &str, outcomes_leaf: &str) -> String {
    format!(
        "SELECT \
             s.workflow_run_id, s.step_seq, s.kind, s.state, \
             s.task_run_id, s.child_workflow_run_id, s.target_workflow_run_id, \
             s.due_at, s.started_at, s.ended_at, s.recorded_at, s.ended_rank, \
             s.remaining_dependencies, s.succeeded_dependencies, s.failed_dependencies, \
             o.outcome_kind, o.error_code_id, o.signal_seq, o.envelope, \
             ec.code AS error_code \
         FROM perennial.{steps_leaf} s \
         LEFT JOIN perennial.{outcomes_leaf} o \
           ON o.workflow_run_id = s.workflow_run_id \
          AND o.step_seq = s.step_seq \
          AND o.retention_class_id = s.retention_class_id \
         LEFT JOIN perennial.perennial_error_codes ec \
           ON ec.error_code_id = o.error_code_id \
         WHERE s.workflow_run_id = $1 \
           AND s.step_seq = $2 \
           AND s.retention_class_id = $3"
    )
}

/// Builds the leaf-named query of the steps of a run in `perennial_workflow_run_steps_<leaf>`,
/// each with its outcome in `perennial_workflow_run_step_outcomes_<leaf>`: the steps after
/// the step `$3`, in their order, at most `$4` (`NULL`: all). It reads the rows of that
/// part only. The outcome of each step is a probe of its whole primary key (a `LATERAL`
/// subquery with `OFFSET 0`): as a plain join, a plan of a leaf with no statistics can
/// read every outcome of the run for each step.
pub(crate) fn build_workflow_steps_by_run_sql(steps_leaf: &str, outcomes_leaf: &str) -> String {
    format!(
        "SELECT \
             s.workflow_run_id, s.step_seq, s.kind, s.state, \
             s.task_run_id, s.child_workflow_run_id, s.target_workflow_run_id, \
             s.due_at, s.started_at, s.ended_at, s.recorded_at, s.ended_rank, \
             s.remaining_dependencies, s.succeeded_dependencies, s.failed_dependencies, \
             o.outcome_kind, o.error_code_id, o.signal_seq, o.envelope, \
             ec.code AS error_code \
         FROM ( \
             SELECT * FROM perennial.{steps_leaf} \
             WHERE workflow_run_id = $1 \
               AND retention_class_id = $2 \
               AND step_seq > $3 \
             ORDER BY step_seq ASC \
             LIMIT $4 \
         ) s \
         LEFT JOIN LATERAL ( \
             SELECT r.outcome_kind, r.error_code_id, r.signal_seq, r.envelope \
             FROM perennial.{outcomes_leaf} r \
             WHERE r.workflow_run_id = s.workflow_run_id \
               AND r.step_seq = s.step_seq \
               AND r.retention_class_id = s.retention_class_id \
             OFFSET 0 \
         ) o ON true \
         LEFT JOIN perennial.perennial_error_codes ec \
           ON ec.error_code_id = o.error_code_id \
         ORDER BY s.step_seq ASC"
    )
}

/// Builds the leaf-named signal payload query on `perennial_workflow_run_signals_<leaf>`.
/// Names all three PK columns `(workflow_run_id, signal_seq, retention_class_id)`.
pub(crate) fn build_workflow_signal_payload_sql(signals_leaf: &str) -> String {
    format!(
        "SELECT payload \
         FROM perennial.{signals_leaf} \
         WHERE workflow_run_id = $1 \
           AND signal_seq = $2 \
           AND retention_class_id = $3"
    )
}

/// Builds the batched leaf-named signal payload query on `perennial_workflow_run_signals_<leaf>`.
fn build_workflow_signal_payloads_batch_sql(signals_leaf: &str) -> String {
    format!(
        "SELECT signal_seq, payload \
         FROM perennial.{signals_leaf} \
         WHERE workflow_run_id = $1 \
           AND signal_seq = ANY($2::int8[]) \
           AND retention_class_id = $3"
    )
}

// ---------------------------------------------------------------------------
// Public read entry points
// ---------------------------------------------------------------------------

/// A run as one transaction read it, with its stored outcome not decoded yet.
pub(crate) struct RunInSnapshot {
    run: WorkflowRunRecord,
    /// The state changes of the run up to this read, from the row of `run`.
    state_change_seq: i32,
    location: WorkflowRunLocation,
    live_wake_up: Option<LiveWakeUpFacts>,
    raw_outcome: Option<Vec<u8>>,
    end_cause: Option<ResolvedEndCause>,
}

/// A run that no leaf held in the transaction of a lookup.
pub(crate) struct RunNotInLeaves {
    workflow_run_id: Uuid,
    class_hint: Option<i16>,
    missing_leaf_classes: HashSet<i16>,
}

/// What [`look_up_run_in`] found.
pub(crate) enum RunLookup {
    Found(Box<RunInSnapshot>),
    NotInLeaves(RunNotInLeaves),
}

impl RunNotInLeaves {
    /// Why the run is absent. Reads on `conn`, after the transaction of the lookup.
    pub(crate) async fn reason(
        &self,
        conn: &mut PooledConnection,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<WorkflowAbsenceReason, WorkflowReadError> {
        classify_workflow_absence(
            conn,
            log,
            self.workflow_run_id,
            self.class_hint,
            &self.missing_leaf_classes,
            deadline,
        )
        .await
    }
}

/// Reads a run in the snapshot of `tx`. Reads only.
///
/// Errors: [`WorkflowReadError`] for a failed statement, a row outside its
/// check, or a key text that `codec` cannot decode.
pub(crate) async fn look_up_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<RunLookup, WorkflowReadError> {
    let live_row = probe_wake_up_queue_in(tx, log, workflow_run_id, deadline).await?;
    let class_hint = live_row
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(retention_class_hint);
    let classes = load_workflow_classes_in(tx, log, class_hint, deadline).await?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut matched: Option<(Row, i16)> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let steps_leaf = retention_leaf_name(
            "perennial_workflow_run_steps",
            workflow_run_id,
            *class_id,
            *meta,
        )?;
        let sql = build_workflow_run_by_id_sql(&leaf_name, &steps_leaf);
        match query_leaf_with_savepoint(
            tx,
            log,
            "workflow_reads_by_id",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?
        {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(mut rows) => {
                if let Some(row) = rows.pop() {
                    matched = Some((row, *class_id));
                    break;
                }
            }
        }
    }

    let Some((run_row, matched_class)) = matched else {
        return Ok(RunLookup::NotInLeaves(RunNotInLeaves {
            workflow_run_id,
            class_hint,
            missing_leaf_classes,
        }));
    };

    let live_wake_up = live_row.map(|(_, facts)| facts);
    let (mut run, raw_outcome, state_change_seq) =
        decode_workflow_run_row(&run_row, live_wake_up.as_ref(), codec)?;
    let location = WorkflowRunLocation {
        workflow_run_id,
        retention_class_id: matched_class,
    };
    let extras = read_run_extras_in(tx, log, &run, location, deadline).await?;
    run.end_requested_at = extras.end_requested_at;
    Ok(RunLookup::Found(Box::new(RunInSnapshot {
        run,
        state_change_seq,
        location,
        live_wake_up,
        raw_outcome,
        end_cause: extras.end_cause,
    })))
}

impl RunInSnapshot {
    /// Where the rows of the run are.
    pub(crate) fn location(&self) -> WorkflowRunLocation {
        self.location
    }

    /// The detail of the run, with its stored outcome decoded by `codec`. Reads nothing.
    ///
    /// Errors: [`WorkflowReadError`] for an outcome that is malformed or that
    /// `codec` cannot decode.
    pub(crate) fn into_detail(
        self,
        codec: Option<&dyn ValueCodec>,
    ) -> Result<WorkflowRunDetail, WorkflowReadError> {
        let run = self.run;
        let (result_or_error, failure) = match self.raw_outcome {
            None => (None, None),
            Some(bytes) if is_step_error_envelope(&bytes) => {
                let env = decode_step_error_envelope(&bytes).map_err(|err| {
                    BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: "workflow_reads_by_id",
                        reason: format!("malformed workflow error envelope: {err}"),
                    })
                })?;
                let decoded_data = match env.data_stored {
                    None => None,
                    Some(raw_data) => {
                        let ctx = CodecContext::new(
                            CodecRole::ErrorData,
                            CodecRoot::workflow_run(run.root_workflow_run_id),
                        );
                        Some(decode_value_with_erasure(codec, &raw_data, &ctx)?)
                    }
                };
                let cause = failure_cause_of(&env.code, decoded_data.as_ref())?;
                (
                    None,
                    Some(WorkflowRunFailureRead {
                        code: env.code,
                        cause,
                        message: env.message,
                        data: decoded_data,
                    }),
                )
            }
            Some(bytes) => {
                let ends_failed = run.intended_end == Some(WorkflowRunState::Failed);
                let role = match run.state {
                    WorkflowRunState::Failed => CodecRole::ErrorData,
                    WorkflowRunState::Ending | WorkflowRunState::QuarantinedWhileEnding => {
                        match ends_failed {
                            true => CodecRole::ErrorData,
                            false => CodecRole::Output,
                        }
                    }
                    WorkflowRunState::Active
                    | WorkflowRunState::Paused
                    | WorkflowRunState::Quarantined
                    | WorkflowRunState::QuarantinedWhilePaused
                    | WorkflowRunState::Completed
                    | WorkflowRunState::Cancelled
                    | WorkflowRunState::Expired => CodecRole::Output,
                };
                let ctx =
                    CodecContext::new(role, CodecRoot::workflow_run(run.root_workflow_run_id));
                (Some(decode_value_with_erasure(codec, &bytes, &ctx)?), None)
            }
        };
        Ok(WorkflowRunDetail {
            run,
            state_change_seq: self.state_change_seq,
            live_wake_up: self.live_wake_up,
            result_or_error,
            failure,
            end_cause: self.end_cause,
        })
    }
}

/// Reads a single workflow run's facts, live wake-up queue state, and decoded
/// result/error inside one `REPEATABLE READ` snapshot using leaf-named queries.
pub async fn read_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowReadOutcome<WorkflowRunDetail>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let found = look_up_run_in(
        &mut tx,
        log,
        workflow_run_id,
        retention_class_hint,
        codec,
        deadline,
    )
    .await?;
    roll_back(tx, deadline).await?;
    match found {
        RunLookup::Found(run) => Ok(WorkflowReadOutcome::Found(run.into_detail(codec)?)),
        RunLookup::NotInLeaves(missing) => Ok(WorkflowReadOutcome::Absent(
            missing.reason(&mut conn, log, deadline).await?,
        )),
    }
}

/// Reads the full public state of a workflow run in codec-free stored form
/// inside an already-open transaction (`leaves` already located; the caller
/// holds `S(target)`). Returns `Ok(None)` if the run row does not exist.
pub(crate) async fn read_stored_workflow_run_state_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<
    Option<(
        crate::workflow_engine::stored_run::StoredWorkflowRunState,
        i32,
    )>,
    BrokerError,
> {
    let sql = build_workflow_run_by_id_sql(&leaves.run, &leaves.steps);
    let rows = query_unnamed_in(
        tx,
        log,
        "workflow_reads_by_id",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    let Some(run_row) = first_row(rows) else {
        return Ok(None);
    };
    let live_wake_up = probe_wake_up_queue_in(tx, log, location.workflow_run_id, deadline)
        .await
        .map_err(WorkflowReadError::into_broker)?
        .map(|(_, facts)| facts);
    let (mut run, stored_key_text, raw_outcome, state_change_seq) =
        decode_workflow_run_row_raw(&run_row, live_wake_up.as_ref())
            .map_err(WorkflowReadError::into_broker)?;
    let extras = read_run_extras_in(tx, log, &run, location, deadline)
        .await
        .map_err(WorkflowReadError::into_broker)?;
    run.end_requested_at = extras.end_requested_at;
    let public_run =
        crate::broker::public_state::PublicWorkflowRunFacts::try_from(&run).map_err(|reason| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "workflow_reads_by_id",
                reason: reason.to_owned(),
            })
        })?;
    let (end, stored_end_value) =
        stored_workflow_end_of(&run, raw_outcome, extras.end_cause.as_ref())?;
    let stored = crate::workflow_engine::stored_run::StoredWorkflowRunState {
        run: public_run,
        live_wake_up: live_wake_up
            .as_ref()
            .map(crate::broker::public_state::PublicLiveWakeUp::from),
        end,
        stored_key_text,
        stored_end_value,
    };
    Ok(Some((stored, state_change_seq)))
}

fn stored_workflow_end_of(
    run: &WorkflowRunRecord,
    raw_outcome: Option<Vec<u8>>,
    end_cause: Option<&ResolvedEndCause>,
) -> Result<
    (
        Option<crate::workflow_engine::stored_run::StoredWorkflowRunEnd>,
        Option<Vec<u8>>,
    ),
    BrokerError,
> {
    use crate::workflow_engine::stored_run::StoredWorkflowRunEnd;
    let Some(end_kind) = run.end_kind else {
        return Ok((None, None));
    };
    let shape = |reason: String| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: "workflow_reads_by_id",
            reason,
        })
    };
    let Some(ended_at) = run.ended_at else {
        return Err(shape("an ended workflow run has no ended_at".to_owned()));
    };
    match end_kind {
        RunEndKind::Completed => Ok((
            Some(StoredWorkflowRunEnd::Completed { ended_at }),
            raw_outcome,
        )),
        RunEndKind::Failed => stored_failed_end_of(raw_outcome, end_cause, ended_at),
        RunEndKind::Cancelled => match end_cause {
            Some(ResolvedEndCause::Cancel(cause)) => Ok((
                Some(StoredWorkflowRunEnd::Cancelled {
                    cause: *cause,
                    ended_at,
                }),
                None,
            )),
            Some(
                ResolvedEndCause::NoCause
                | ResolvedEndCause::StoredError
                | ResolvedEndCause::FailedByCommand { .. }
                | ResolvedEndCause::Deadline(_),
            )
            | None => Err(shape(
                "a cancelled workflow run has no cancel cause".to_owned(),
            )),
        },
        RunEndKind::DeadlinePassed => match end_cause {
            Some(ResolvedEndCause::Deadline(cause)) => Ok((
                Some(StoredWorkflowRunEnd::DeadlinePassed {
                    cause: *cause,
                    ended_at,
                }),
                None,
            )),
            Some(
                ResolvedEndCause::NoCause
                | ResolvedEndCause::StoredError
                | ResolvedEndCause::FailedByCommand { .. }
                | ResolvedEndCause::Cancel(_),
            )
            | None => Err(shape(
                "an expired workflow run has no deadline cause".to_owned(),
            )),
        },
    }
}

fn stored_failed_end_of(
    raw_outcome: Option<Vec<u8>>,
    end_cause: Option<&ResolvedEndCause>,
    ended_at: DateTime<Utc>,
) -> Result<
    (
        Option<crate::workflow_engine::stored_run::StoredWorkflowRunEnd>,
        Option<Vec<u8>>,
    ),
    BrokerError,
> {
    use crate::workflow_engine::stored_run::StoredWorkflowRunEnd;
    let shape = |reason: String| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: "workflow_reads_by_id",
            reason,
        })
    };
    if let Some(bytes) = raw_outcome {
        if is_step_error_envelope(&bytes) {
            let env = decode_step_error_envelope(&bytes)
                .map_err(|err| shape(format!("malformed workflow error envelope: {err}")))?;
            if let Some(built_in) = BuiltInCode::from_str_code(&env.code) {
                return Ok((
                    Some(StoredWorkflowRunEnd::SystemFailure {
                        code: StepFailureCode::BuiltIn(built_in),
                        message: env.message,
                        ended_at,
                    }),
                    None,
                ));
            }
            return match WorkflowFailureCause::from_str_code(&env.code) {
                Some(WorkflowFailureCause::FailedByOperator) => Ok((
                    Some(StoredWorkflowRunEnd::SystemFailure {
                        code: StepFailureCode::Workflow(WorkflowFailureCause::FailedByOperator),
                        message: env.message,
                        ended_at,
                    }),
                    None,
                )),
                Some(WorkflowFailureCause::FailedByRun) => Ok((
                    Some(StoredWorkflowRunEnd::SystemFailure {
                        code: StepFailureCode::Workflow(WorkflowFailureCause::FailedByRun),
                        message: env.message,
                        ended_at,
                    }),
                    None,
                )),
                Some(WorkflowFailureCause::EndJoinNotMet) => Ok((
                    Some(StoredWorkflowRunEnd::EndJoinNotMet { ended_at }),
                    env.data_stored,
                )),
                None => {
                    let _ = ErrorCodeText::parse(&env.code).map_err(|refusal| {
                        shape(format!("the failure code is refused: {refusal}"))
                    })?;
                    Ok((
                        Some(StoredWorkflowRunEnd::Failed {
                            code: env.code,
                            message: env.message,
                            ended_at,
                        }),
                        env.data_stored,
                    ))
                }
            };
        }
    }
    if let Some(ResolvedEndCause::FailedByCommand { issuer, reason }) = end_cause {
        return Ok((
            Some(StoredWorkflowRunEnd::SystemFailure {
                code: StepFailureCode::Workflow(issuer.failure_cause()),
                message: Some(reason.clone()),
                ended_at,
            }),
            None,
        ));
    }
    Err(shape(
        "a failed workflow run stores no failure envelope and no fail command cause".to_owned(),
    ))
}

/// A workflow run found by its id: the id and the retention class that names its leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct WorkflowRunLocation {
    pub workflow_run_id: Uuid,
    pub retention_class_id: i16,
}

/// The result of probing the retention classes for one workflow run.
struct ClassProbe {
    found_class: Option<i16>,
    class_hint: Option<i16>,
    missing_leaf_classes: HashSet<i16>,
}

/// Probes the leaf of each workflow retention class for the run.
async fn probe_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<ClassProbe, WorkflowReadError> {
    let live_row = probe_wake_up_queue_in(tx, log, workflow_run_id, deadline).await?;
    let class_hint = live_row.as_ref().map(|(class_id, _)| *class_id);
    let classes = load_workflow_classes_in(tx, log, class_hint, deadline).await?;
    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut found_class: Option<i16> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_exists_by_id_sql(&leaf_name);
        let probe = query_leaf_with_savepoint(
            tx,
            log,
            "workflow_reads_locate_by_id",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?;
        match probe {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(rows) if rows.is_empty() => {}
            LeafProbe::Rows(_) => {
                found_class = Some(*class_id);
                break;
            }
        }
    }
    Ok(ClassProbe {
        found_class,
        class_hint,
        missing_leaf_classes,
    })
}

/// Finds the retention class of a workflow run by its id.
///
/// The class of a run never changes, so a write path may locate the run here
/// and then re-read its row under its own locks. Reads only; writes nothing.
/// Absence keeps the monotonic classification of [`read_workflow_run`].
pub async fn locate_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
) -> Result<WorkflowReadOutcome<WorkflowRunLocation>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let probe = probe_classes_in(&mut tx, log, workflow_run_id, deadline).await?;
    roll_back(tx, deadline).await?;
    match probe.found_class {
        Some(retention_class_id) => Ok(WorkflowReadOutcome::Found(WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        })),
        None => {
            let reason = classify_workflow_absence(
                &mut conn,
                log,
                workflow_run_id,
                probe.class_hint,
                &probe.missing_leaf_classes,
                deadline,
            )
            .await?;
            Ok(WorkflowReadOutcome::Absent(reason))
        }
    }
}

/// Finds the retention class of a workflow run by its id inside the open
/// transaction `tx`: what [`locate_workflow_run`] does on a pool, for a
/// caller that already holds a transaction (the relay at the apply of a
/// held call). Reads only; writes nothing and does not end `tx`.
///
/// Errors: the failure of a read. Absence is the answer
/// [`WorkflowReadOutcome::Absent`].
pub(crate) async fn locate_workflow_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<WorkflowReadOutcome<WorkflowRunLocation>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }
    let probe = probe_classes_in(tx, log, workflow_run_id, deadline).await?;
    if let Some(retention_class_id) = probe.found_class {
        return Ok(WorkflowReadOutcome::Found(WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        }));
    }
    let reason = classify_workflow_absence_in(
        tx,
        log,
        workflow_run_id,
        probe.class_hint,
        &probe.missing_leaf_classes,
        deadline,
    )
    .await?;
    Ok(WorkflowReadOutcome::Absent(reason))
}

/// Reads and `ValueCodec`-decodes the stored input payload of a workflow run.
pub async fn read_workflow_run_input(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowReadOutcome<WorkflowRunInputRead>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let live_row = probe_wake_up_queue_in(&mut tx, log, workflow_run_id, deadline).await?;
    let effective_hint = live_row
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(retention_class_hint);
    let classes = load_workflow_classes_in(&mut tx, log, effective_hint, deadline).await?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut matched: Option<Row> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_input_by_id_sql(&leaf_name);
        match query_leaf_with_savepoint(
            &mut tx,
            log,
            "workflow_reads_input_by_id",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?
        {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(mut rows) => {
                if let Some(row) = rows.pop() {
                    matched = Some(row);
                    break;
                }
            }
        }
    }

    let Some(row) = matched else {
        roll_back(tx, deadline).await?;
        let reason = classify_workflow_absence(
            &mut conn,
            log,
            workflow_run_id,
            effective_hint,
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(WorkflowReadOutcome::Absent(reason));
    };

    let root_workflow_run_id: Uuid =
        row_col(&row, "workflow_reads_input_by_id", "root_workflow_run_id")?;
    let retention_class_id: i16 =
        row_col(&row, "workflow_reads_input_by_id", "retention_class_id")?;
    let input = run_input_in(&mut tx, log, &row, codec, deadline).await?;
    roll_back(tx, deadline).await?;

    Ok(WorkflowReadOutcome::Found(WorkflowRunInputRead {
        workflow_run_id,
        root_workflow_run_id,
        retention_class_id,
        input,
    }))
}

/// The input of the run of `row` (`build_workflow_run_input_by_id_sql`): its
/// stored value decoded under its context (a scheduled run's first segment:
/// its schedule's synthetic root), or for a hook run the end hook input text
/// that its reference resolves to in the read's snapshot. A destroyed key is
/// `Erased`.
async fn run_input_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    row: &Row,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<DecodedValue, WorkflowReadError> {
    const STATEMENT: &str = "workflow_reads_input_by_id";
    let workflow_run_id: Uuid = row_col(row, STATEMENT, "id")?;
    let origin_code: i16 = row_col(row, STATEMENT, "origin")?;
    let Some(origin) = WorkflowOrigin::from_db_code(origin_code) else {
        let run = format!("workflow run {workflow_run_id}");
        return Err(ContractBreach::outside_its_set(run, "origin", origin_code).into());
    };
    let schedule_name: Option<String> = row_col(row, STATEMENT, "schedule_name")?;
    let owner = StoredInputOwner {
        workflow_run_id,
        root_workflow_run_id: row_col(row, STATEMENT, "root_workflow_run_id")?,
        origin,
        segment: row_col(row, STATEMENT, "segment")?,
        schedule_name: schedule_name.as_deref(),
    };
    let stored: &[u8] = row_col(row, STATEMENT, "input")?;
    match owner.input_form().map_err(BrokerError::from)? {
        StoredInputForm::Value(context) => decode_value_with_erasure(codec, stored, &context),
        StoredInputForm::HookSubject => {
            let input = StoredHookInput {
                hook_run: HookRun::Workflow(workflow_run_id),
                stored,
            };
            match resolve_end_hook_input_text_in(tx, log, input, codec, deadline).await? {
                Ok(text) => Ok(DecodedValue::Decoded(text)),
                Err(EndHookInputTextError::ValueErased { erased, .. }) => {
                    Ok(DecodedValue::Erased(erased))
                }
                Err(EndHookInputTextError::ValueNotDecoded { cause, .. }) => {
                    Err(WorkflowReadError::Codec(cause))
                }
            }
        }
    }
}

/// Reads all stored events of a workflow run in ascending `seq` order using
/// leaf-named primary-key queries inside one `REPEATABLE READ` snapshot.
pub async fn read_workflow_run_events(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
) -> Result<WorkflowReadOutcome<Vec<WorkflowRunEventRecord>>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let live_row = probe_wake_up_queue_in(&mut tx, log, workflow_run_id, deadline).await?;
    let effective_hint = live_row
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(retention_class_hint);
    let classes = load_workflow_classes_in(&mut tx, log, effective_hint, deadline).await?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut matched_meta: Option<(i16, RetentionClassMeta)> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_exists_by_id_sql(&leaf_name);
        match query_leaf_with_savepoint(
            &mut tx,
            log,
            "workflow_reads_exists_by_id",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?
        {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(rows) if !rows.is_empty() => {
                matched_meta = Some((*class_id, *meta));
                break;
            }
            LeafProbe::Rows(_) => {}
        }
    }

    let Some((matched_class_id, meta)) = matched_meta else {
        roll_back(tx, deadline).await?;
        let reason = classify_workflow_absence(
            &mut conn,
            log,
            workflow_run_id,
            effective_hint,
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(WorkflowReadOutcome::Absent(reason));
    };

    let mut events = Vec::new();
    let event_leaf = retention_leaf_name(
        "perennial_workflow_run_events",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let sql = build_workflow_run_events_by_id_sql(&event_leaf);
    match query_leaf_with_savepoint(
        &mut tx,
        log,
        "workflow_reads_events_by_id",
        &sql,
        workflow_run_id,
        matched_class_id,
        deadline,
    )
    .await?
    {
        LeafProbe::MissingTable => {}
        LeafProbe::Rows(rows) => {
            for row in &rows {
                events.push(decode_workflow_event_row(row)?);
            }
        }
    }

    roll_back(tx, deadline).await?;
    Ok(WorkflowReadOutcome::Found(events))
}

/// Reads a single step (and its optional outcome) of a workflow run by either
/// zero-based `step_seq` or graph `node_id` inside one `REPEATABLE READ`
/// snapshot using leaf-named queries.
pub async fn read_workflow_step(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    selector: &StepSelector,
    retention_class_hint: Option<i16>,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowStepReadOutcome, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowStepReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let live_row = probe_wake_up_queue_in(&mut tx, log, workflow_run_id, deadline).await?;
    let effective_hint = live_row
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(retention_class_hint);
    let classes = load_workflow_classes_in(&mut tx, log, effective_hint, deadline).await?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut header_match: Option<(Row, i16, RetentionClassMeta)> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_step_header_sql(&leaf_name);
        match query_leaf_with_savepoint(
            &mut tx,
            log,
            "workflow_reads_step_header",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?
        {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(mut rows) => {
                if let Some(row) = rows.pop() {
                    header_match = Some((row, *class_id, *meta));
                    break;
                }
            }
        }
    }

    let Some((header_row, matched_class_id, meta)) = header_match else {
        roll_back(tx, deadline).await?;
        let reason = classify_workflow_absence(
            &mut conn,
            log,
            workflow_run_id,
            effective_hint,
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(WorkflowStepReadOutcome::Absent(reason));
    };

    let root_workflow_run_id: Uuid = row_col(
        &header_row,
        "workflow_reads_step_header",
        "root_workflow_run_id",
    )?;
    let form_code: i16 = row_col(&header_row, "workflow_reads_step_header", "form")?;
    let build_stage_raw: Option<i16> =
        row_col(&header_row, "workflow_reads_step_header", "build_stage")?;
    let shape_id: Option<i32> = row_col(&header_row, "workflow_reads_step_header", "shape_id")?;

    let (target_seq, resolved_node): (i32, Option<ShapeNodeMeta>) = if form_code == 1 {
        if build_stage_raw == Some(2) {
            roll_back(tx, deadline).await?;
            return Ok(WorkflowStepReadOutcome::GraphNotBuiltYet);
        }
        let Some(sid) = shape_id else {
            roll_back(tx, deadline).await?;
            return Ok(WorkflowStepReadOutcome::GraphNotBuiltYet);
        };
        let Some(shape) = load_graph_shape_in(&mut tx, log, sid, deadline).await? else {
            roll_back(tx, deadline).await?;
            return Ok(WorkflowStepReadOutcome::GraphNotBuiltYet);
        };
        match selector {
            StepSelector::ByNodeId(node_id) => {
                let Some(meta_node) = shape.node_by_id(node_id) else {
                    roll_back(tx, deadline).await?;
                    return Ok(WorkflowStepReadOutcome::StepNotInGraph);
                };
                (meta_node.step_seq, Some(meta_node.clone()))
            }
            StepSelector::BySeq(seq) => {
                let Some(meta_node) = shape.node(*seq) else {
                    roll_back(tx, deadline).await?;
                    return Ok(WorkflowStepReadOutcome::StepNotInGraph);
                };
                (*seq, Some(meta_node.clone()))
            }
        }
    } else {
        match selector {
            StepSelector::ByNodeId(_) => {
                roll_back(tx, deadline).await?;
                return Ok(WorkflowStepReadOutcome::NodeIdOnDurableFunctionRun);
            }
            StepSelector::BySeq(seq) => {
                if *seq < 1 {
                    roll_back(tx, deadline).await?;
                    return Ok(WorkflowStepReadOutcome::StepNotRecordedYet);
                }
                (*seq, None)
            }
        }
    };

    let steps_leaf = retention_leaf_name(
        "perennial_workflow_run_steps",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let outcomes_leaf = retention_leaf_name(
        "perennial_workflow_run_step_outcomes",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let signals_leaf = retention_leaf_name(
        "perennial_workflow_run_signals",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let step_sql = build_workflow_step_by_seq_sql(&steps_leaf, &outcomes_leaf);

    let step_row = match query_step_leaf_with_savepoint(
        &mut tx,
        log,
        "workflow_reads_step_by_seq",
        &step_sql,
        workflow_run_id,
        target_seq,
        matched_class_id,
        deadline,
    )
    .await?
    {
        LeafProbe::MissingTable => None,
        LeafProbe::Rows(mut rows) => rows.pop(),
    };

    let Some(row) = step_row else {
        roll_back(tx, deadline).await?;
        return Ok(if form_code == 1 {
            WorkflowStepReadOutcome::StepNotInGraph
        } else {
            WorkflowStepReadOutcome::StepNotRecordedYet
        });
    };

    let signal_seq_opt: Option<i64> = row_col(&row, "workflow_reads_step_by_seq", "signal_seq")?;
    let signal_payload_raw = match signal_seq_opt {
        Some(sseq) => {
            load_signal_payload_in_snapshot(
                &mut tx,
                log,
                &signals_leaf,
                workflow_run_id,
                sseq,
                matched_class_id,
                deadline,
            )
            .await?
        }
        None => None,
    };

    let location = WorkflowRunLocation {
        workflow_run_id,
        retention_class_id: matched_class_id,
    };
    let work_ends = resolve_cancelled_steps_in(
        &mut tx,
        log,
        location,
        "workflow_reads_step_by_seq",
        std::slice::from_ref(&row),
        deadline,
    )
    .await?;
    roll_back(tx, deadline).await?;

    let record = decode_workflow_step_row(
        &row,
        "workflow_reads_step_by_seq",
        resolved_node.as_ref(),
        root_workflow_run_id,
        signal_payload_raw.as_deref(),
        work_ends.first().and_then(Option::as_ref),
        codec,
    )?;
    Ok(WorkflowStepReadOutcome::Found(record))
}

/// The part of the steps of a run that a read gives, in step order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepRange {
    /// Every step.
    All,
    /// The first `at_most` steps after the step `after` (0: from the first step).
    After { after: i64, at_most: usize },
}

impl StepRange {
    /// The step after which the read starts, and its row limit. Pure.
    fn bounds(self) -> (i64, Option<i64>) {
        match self {
            Self::All => (0, None),
            Self::After { after, at_most } => {
                (after, Some(i64::try_from(at_most).unwrap_or(i64::MAX)))
            }
        }
    }
}

/// Reads all stored steps of a workflow run ([`read_workflow_steps_in_range`]).
pub async fn read_workflow_steps(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowStepsReadOutcome, WorkflowReadError> {
    let (run, class, range) = (workflow_run_id, retention_class_hint, StepRange::All);
    read_workflow_steps_in_range(pool, log, run, class, range, codec).await
}

/// Reads the stored steps of a workflow run that `range` names (and their optional
/// outcomes) in ascending `step_seq` order inside one `REPEATABLE READ` snapshot
/// using leaf-named queries. It reads no row of a step outside the range.
pub async fn read_workflow_steps_in_range(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
    range: StepRange,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowStepsReadOutcome, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowStepsReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let live_row = probe_wake_up_queue_in(&mut tx, log, workflow_run_id, deadline).await?;
    let effective_hint = live_row
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(retention_class_hint);
    let classes = load_workflow_classes_in(&mut tx, log, effective_hint, deadline).await?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut header_match: Option<(Row, i16, RetentionClassMeta)> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_step_header_sql(&leaf_name);
        match query_leaf_with_savepoint(
            &mut tx,
            log,
            "workflow_reads_steps_header",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?
        {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(mut rows) => {
                if let Some(row) = rows.pop() {
                    header_match = Some((row, *class_id, *meta));
                    break;
                }
            }
        }
    }

    let Some((header_row, matched_class_id, meta)) = header_match else {
        roll_back(tx, deadline).await?;
        let reason = classify_workflow_absence(
            &mut conn,
            log,
            workflow_run_id,
            effective_hint,
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(WorkflowStepsReadOutcome::Absent(reason));
    };

    let root_workflow_run_id: Uuid = row_col(
        &header_row,
        "workflow_reads_steps_header",
        "root_workflow_run_id",
    )?;
    let form_code: i16 = row_col(&header_row, "workflow_reads_steps_header", "form")?;
    let build_stage_raw: Option<i16> =
        row_col(&header_row, "workflow_reads_steps_header", "build_stage")?;
    let shape_id: Option<i32> = row_col(&header_row, "workflow_reads_steps_header", "shape_id")?;

    let shape: Option<DecodedGraphShape> = if form_code == 1 {
        if build_stage_raw == Some(2) {
            roll_back(tx, deadline).await?;
            return Ok(WorkflowStepsReadOutcome::GraphNotBuiltYet);
        }
        let Some(sid) = shape_id else {
            roll_back(tx, deadline).await?;
            return Ok(WorkflowStepsReadOutcome::GraphNotBuiltYet);
        };
        let Some(loaded) = load_graph_shape_in(&mut tx, log, sid, deadline).await? else {
            roll_back(tx, deadline).await?;
            return Ok(WorkflowStepsReadOutcome::GraphNotBuiltYet);
        };
        Some(loaded)
    } else {
        None
    };

    let steps_leaf = retention_leaf_name(
        "perennial_workflow_run_steps",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let outcomes_leaf = retention_leaf_name(
        "perennial_workflow_run_step_outcomes",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let signals_leaf = retention_leaf_name(
        "perennial_workflow_run_signals",
        workflow_run_id,
        matched_class_id,
        meta,
    )?;
    let steps_sql = build_workflow_steps_by_run_sql(&steps_leaf, &outcomes_leaf);
    let (after, at_most) = range.bounds();
    let probe = LeafQuery {
        label: "workflow_reads_steps_by_run",
        sql: &steps_sql,
        types: &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int8,
            ParameterType::Int8,
        ],
        values: &[&workflow_run_id, &matched_class_id, &after, &at_most],
    };
    let step_rows = match query_leaf_probe(&mut tx, log, probe, deadline).await? {
        LeafProbe::MissingTable => Vec::new(),
        LeafProbe::Rows(rows) => rows,
    };

    let mut signal_seqs: Vec<i64> = Vec::new();
    let mut row_signal_seqs: Vec<Option<i64>> = Vec::with_capacity(step_rows.len());
    for row in &step_rows {
        let sseq_opt: Option<i64> = row_col(row, "workflow_reads_steps_by_run", "signal_seq")?;
        if let Some(sseq) = sseq_opt {
            signal_seqs.push(sseq);
        }
        row_signal_seqs.push(sseq_opt);
    }
    let signal_payloads = load_signal_payloads_in_snapshot(
        &mut tx,
        log,
        &signals_leaf,
        workflow_run_id,
        &signal_seqs,
        matched_class_id,
        deadline,
    )
    .await?;

    let location = WorkflowRunLocation {
        workflow_run_id,
        retention_class_id: matched_class_id,
    };
    let work_ends = resolve_cancelled_steps_in(
        &mut tx,
        log,
        location,
        "workflow_reads_steps_by_run",
        &step_rows,
        deadline,
    )
    .await?;
    roll_back(tx, deadline).await?;

    let mut out = Vec::with_capacity(step_rows.len());
    for ((row, sseq_opt), work_end) in step_rows.iter().zip(row_signal_seqs.iter()).zip(&work_ends)
    {
        let seq: i32 = row_col(row, "workflow_reads_steps_by_run", "step_seq")?;
        let sig_raw = sseq_opt.and_then(|sseq| signal_payloads.get(&sseq).map(Vec::as_slice));
        out.push(decode_workflow_step_row(
            row,
            "workflow_reads_steps_by_run",
            shape.as_ref().and_then(|s| s.node(seq)),
            root_workflow_run_id,
            sig_raw,
            work_end.as_ref(),
            codec,
        )?);
    }

    Ok(WorkflowStepsReadOutcome::Found(out))
}

/// Reads the persisted canonical [`DecodedGraphShape`] for a graph workflow run.
pub async fn read_graph_shape(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_hint: Option<i16>,
) -> Result<GraphShapeReadOutcome, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(GraphShapeReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;

    let live_row = probe_wake_up_queue_in(&mut tx, log, workflow_run_id, deadline).await?;
    let effective_hint = live_row
        .as_ref()
        .map(|(cid, _)| *cid)
        .or(retention_class_hint);
    let classes = load_workflow_classes_in(&mut tx, log, effective_hint, deadline).await?;

    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    let mut header_match: Option<Row> = None;
    for (class_id, meta) in &classes {
        let leaf_name =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_step_header_sql(&leaf_name);
        match query_leaf_with_savepoint(
            &mut tx,
            log,
            "workflow_reads_shape_header",
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?
        {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(mut rows) => {
                if let Some(row) = rows.pop() {
                    header_match = Some(row);
                    break;
                }
            }
        }
    }

    let Some(header_row) = header_match else {
        roll_back(tx, deadline).await?;
        let reason = classify_workflow_absence(
            &mut conn,
            log,
            workflow_run_id,
            effective_hint,
            &missing_leaf_classes,
            deadline,
        )
        .await?;
        return Ok(GraphShapeReadOutcome::Absent(reason));
    };

    let form_code: i16 = row_col(&header_row, "workflow_reads_shape_header", "form")?;
    if form_code != 1 {
        roll_back(tx, deadline).await?;
        return Ok(GraphShapeReadOutcome::NotAGraphWorkflow);
    }
    let build_stage_raw: Option<i16> =
        row_col(&header_row, "workflow_reads_shape_header", "build_stage")?;
    let shape_id: Option<i32> = row_col(&header_row, "workflow_reads_shape_header", "shape_id")?;
    if build_stage_raw == Some(2) {
        roll_back(tx, deadline).await?;
        return Ok(GraphShapeReadOutcome::GraphNotBuiltYet);
    }
    let Some(sid) = shape_id else {
        roll_back(tx, deadline).await?;
        return Ok(GraphShapeReadOutcome::GraphNotBuiltYet);
    };

    let Some(shape) = load_graph_shape_in(&mut tx, log, sid, deadline).await? else {
        roll_back(tx, deadline).await?;
        return Ok(GraphShapeReadOutcome::GraphNotBuiltYet);
    };
    roll_back(tx, deadline).await?;
    Ok(GraphShapeReadOutcome::Found(shape))
}

/// Looks up a workflow run by its `(workflow_name, key)` idempotency key in
/// `perennial_idempotency_keys` (`subject_kind = 2`).
///
/// Answers directly from `perennial_idempotency_keys` even after the run's fact
/// partition has been dropped by retention; the version of the run comes from
/// its row, so such an answer has none.
pub async fn read_workflow_run_for_key(
    pool: &CorePool,
    log: StatementLog,
    workflow_name: &str,
    key: &str,
) -> Result<KeyedWorkflowRunRead, WorkflowReadError> {
    if workflow_name.is_empty() || workflow_name.len() > DEFINITION_NAME_MAX_BYTES {
        return Err(WorkflowReadError::InvalidWorkflowName {
            actual_bytes: workflow_name.len(),
        });
    }
    if key.is_empty() || key.len() > KEY_TEXT_PLAIN_MAXIMUM {
        return Err(WorkflowReadError::InvalidKey {
            actual_bytes: key.len(),
        });
    }

    let digest = workflow_key_digest(workflow_name, key);
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PROBE_WORKFLOW_KEY_ROW, deadline).await?;
    let rows = read_on(
        &mut conn,
        log,
        &PROBE_WORKFLOW_KEY_ROW.bind().value(&digest).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let Some(row) = first_row(rows) else {
        return Ok(KeyedWorkflowRunRead::NoKeyRow);
    };

    let subject_kind: i16 =
        column(&row, &PROBE_WORKFLOW_KEY_ROW, "subject_kind").map_err(BrokerError::from)?;
    if subject_kind != 2 {
        return Ok(KeyedWorkflowRunRead::NoKeyRow);
    }

    let still_active: bool =
        column(&row, &PROBE_WORKFLOW_KEY_ROW, "still_active").map_err(BrokerError::from)?;
    if !still_active {
        return Ok(KeyedWorkflowRunRead::NoKeyRow);
    }

    let workflow_run_id: Uuid =
        column(&row, &PROBE_WORKFLOW_KEY_ROW, "subject_id").map_err(BrokerError::from)?;
    let state: i16 = column(&row, &PROBE_WORKFLOW_KEY_ROW, "state").map_err(BrokerError::from)?;
    let end_kind_raw: Option<i16> =
        column(&row, &PROBE_WORKFLOW_KEY_ROW, "end_kind").map_err(BrokerError::from)?;
    let kept_until: Option<DateTime<Utc>> =
        column(&row, &PROBE_WORKFLOW_KEY_ROW, "kept_until").map_err(BrokerError::from)?;
    let is_forever: bool =
        column(&row, &PROBE_WORKFLOW_KEY_ROW, "is_forever").map_err(BrokerError::from)?;

    let end_kind = if state == 2 {
        match end_kind_raw {
            Some(code) => Some(RunEndKind::from_db_code(code).ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: PROBE_WORKFLOW_KEY_ROW.name(),
                    reason: format!("unknown idempotency end_kind {code}"),
                })
            })?),
            None => None,
        }
    } else {
        None
    };

    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let look = look_for_definition_in(&mut tx, log, workflow_run_id, None, deadline).await?;
    roll_back(tx, deadline).await?;
    let version = match look {
        DefinitionLook::Found(definition) => Some(definition.version),
        DefinitionLook::NotFound { .. } => None,
    };

    Ok(KeyedWorkflowRunRead::Found {
        workflow_run_id,
        version,
        end_kind,
        kept_until: if state == 2 { kept_until } else { None },
        is_forever,
    })
}

/// Lists workflow runs in descending `(id DESC, retention_class_id DESC)`
/// keyset order with a hard ceiling of [`PAGE_MAXIMUM`] (`1,000`) entries.
pub async fn list_workflow_runs(
    pool: &CorePool,
    log: StatementLog,
    request: &WorkflowListPageRequest,
) -> Result<WorkflowListPage, WorkflowReadError> {
    request.validate()?;
    let page_limit = i64::try_from(request.size.min(PAGE_MAXIMUM) + 1).unwrap_or(1001);

    let form_code = request.form.map(WorkflowForm::as_i16);
    let state_code = request.state.map(WorkflowRunState::to_db_code);
    let origin_code = request.origin.map(WorkflowOrigin::to_db_code);
    let after_id = request.after.map(|c| c.workflow_run_id);
    let after_class = request.after.map(|c| c.retention_class_id);

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_WORKFLOW_RUNS, deadline).await?;
    let rows = read_on(
        &mut conn,
        log,
        &LIST_WORKFLOW_RUNS
            .bind()
            .value(&request.workflow_name)
            .value(&request.version)
            .value(&form_code)
            .value(&state_code)
            .value(&request.retention_class_id)
            .value(&origin_code)
            .value(&request.open_only)
            .value(&after_id)
            .value(&after_class)
            .value(&page_limit)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let has_more = rows.len() > request.size;
    let mut entries = Vec::with_capacity(rows.len().min(request.size));
    for row in rows.iter().take(request.size) {
        entries.push(decode_workflow_list_entry(row)?);
    }

    let next_cursor = if has_more {
        entries.last().map(|last| WorkflowListCursor {
            workflow_run_id: last.workflow_run_id,
            retention_class_id: last.retention_class_id,
        })
    } else {
        None
    };

    Ok(WorkflowListPage {
        entries,
        next_cursor,
        has_more,
    })
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Whether `id` has the form of a workflow run id: no other id is in a table.
pub(crate) fn is_valid_workflow_uuid(id: Uuid) -> bool {
    is_client_uuid7(id) || is_engine_uuid8(id)
}

/// The definition that a workflow run is a run of: the name and the form of
/// its workflow, and its current version; and the retention class of the run,
/// which never changes, so the next read or write of the run need not look for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunDefinition {
    pub workflow_name: String,
    pub version: i16,
    pub form: WorkflowForm,
    pub retention_class_id: i16,
}

/// The statement label of [`read_workflow_run_definition`].
const DEFINITION_READ: &str = "workflow_reads_definition_by_id";

fn decode_workflow_run_definition(
    row: &Row,
    retention_class_id: i16,
) -> Result<WorkflowRunDefinition, WorkflowReadError> {
    let form_code: i16 = row_col(row, DEFINITION_READ, "form")?;
    let form = WorkflowForm::from_i16(form_code).map_err(|_| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: DEFINITION_READ,
            reason: format!("unknown workflow form code {form_code}"),
        })
    })?;
    Ok(WorkflowRunDefinition {
        workflow_name: row_col(row, DEFINITION_READ, "workflow_name")?,
        version: row_col(row, DEFINITION_READ, "version")?,
        form,
        retention_class_id,
    })
}

/// What a look for the definition of a workflow run in the leaves of its
/// candidate classes found.
enum DefinitionLook {
    Found(WorkflowRunDefinition),
    /// No candidate class holds the run.
    NotFound {
        /// The class that the caller or the live wake-up of the run names.
        class_hint: Option<i16>,
        /// The classes whose leaf does not exist.
        missing_leaf_classes: HashSet<i16>,
    },
}

/// Looks for the definition of a workflow run in `tx`: in the class
/// `known_retention_class_id`, or, when the caller does not know the class, in
/// the class of its live wake-up or in each workflow class.
async fn look_for_definition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    deadline: WorkDeadline,
) -> Result<DefinitionLook, WorkflowReadError> {
    let class_hint = match known_retention_class_id {
        Some(class_id) => Some(class_id),
        None => probe_wake_up_queue_in(tx, log, workflow_run_id, deadline)
            .await?
            .map(|(class_id, _live)| class_id),
    };
    let classes = load_workflow_classes_in(tx, log, class_hint, deadline).await?;
    let mut missing_leaf_classes: HashSet<i16> = HashSet::new();
    for (class_id, meta) in &classes {
        let leaf =
            retention_leaf_name("perennial_workflow_runs", workflow_run_id, *class_id, *meta)?;
        let sql = build_workflow_run_definition_by_id_sql(&leaf);
        let probe = query_leaf_with_savepoint(
            tx,
            log,
            DEFINITION_READ,
            &sql,
            workflow_run_id,
            *class_id,
            deadline,
        )
        .await?;
        match probe {
            LeafProbe::MissingTable => {
                missing_leaf_classes.insert(*class_id);
            }
            LeafProbe::Rows(rows) => {
                if let Some(row) = rows.first() {
                    return decode_workflow_run_definition(row, *class_id)
                        .map(DefinitionLook::Found);
                }
            }
        }
    }
    Ok(DefinitionLook::NotFound {
        class_hint,
        missing_leaf_classes,
    })
}

/// Reads the definition that a workflow run is a run of, and nothing else: no
/// value of the run is read or decoded, so a stored value that no codec reads
/// does not fail the read. `known_retention_class_id` is the class of the run
/// when the caller knows it. The run is absent for the reasons that
/// [`read_workflow_run`] gives.
///
/// Errors: the failure of the read. The read writes nothing.
pub async fn read_workflow_run_definition(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    known_retention_class_id: Option<i16>,
) -> Result<WorkflowReadOutcome<WorkflowRunDefinition>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &WORKFLOW_READS_CHECKOUT_TAG, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let known = known_retention_class_id;
    let found = look_for_definition_in(&mut tx, log, workflow_run_id, known, deadline).await?;
    roll_back(tx, deadline).await?;
    match found {
        DefinitionLook::Found(definition) => Ok(WorkflowReadOutcome::Found(definition)),
        DefinitionLook::NotFound {
            class_hint,
            missing_leaf_classes,
        } => {
            let reason = classify_workflow_absence(
                &mut conn,
                log,
                workflow_run_id,
                class_hint,
                &missing_leaf_classes,
                deadline,
            )
            .await?;
            Ok(WorkflowReadOutcome::Absent(reason))
        }
    }
}

/// [`read_workflow_run_definition`] in the open transaction `tx`, for a caller
/// that holds a connection of its pool (a database step). Reads only, and does
/// not end `tx`.
///
/// Errors: the failure of the read. After a failed statement `tx` is aborted.
pub(crate) async fn read_workflow_run_definition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    deadline: WorkDeadline,
) -> Result<WorkflowReadOutcome<WorkflowRunDefinition>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }
    let known = known_retention_class_id;
    match look_for_definition_in(tx, log, workflow_run_id, known, deadline).await? {
        DefinitionLook::Found(definition) => Ok(WorkflowReadOutcome::Found(definition)),
        DefinitionLook::NotFound {
            class_hint,
            missing_leaf_classes,
        } => {
            let reason = classify_workflow_absence_in(
                tx,
                log,
                workflow_run_id,
                class_hint,
                &missing_leaf_classes,
                deadline,
            )
            .await?;
            Ok(WorkflowReadOutcome::Absent(reason))
        }
    }
}

enum LeafProbe {
    MissingTable,
    Rows(Vec<Row>),
}

/// One statement on a leaf that may not exist, with its parameters.
struct LeafQuery<'a> {
    label: &'static str,
    sql: &'a str,
    types: &'a [ParameterType],
    values: &'a [&'a dyn perennial_core_db::db::SizedValue],
}

/// The rows of a run in one class: [`query_leaf_probe`] with the run and the class
/// as its parameters.
async fn query_leaf_with_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    label: &'static str,
    sql: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<LeafProbe, WorkflowReadError> {
    let query = LeafQuery {
        label,
        sql,
        types: &[ParameterType::Uuid, ParameterType::Int2],
        values: &[&workflow_run_id, &retention_class_id],
    };
    query_leaf_probe(tx, log, query, deadline).await
}

/// Runs `query` inside a savepoint: a leaf that does not exist is an answer, and the
/// transaction goes on.
///
/// Errors: any other failure of a statement.
async fn query_leaf_probe(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    query: LeafQuery<'_>,
    deadline: WorkDeadline,
) -> Result<LeafProbe, WorkflowReadError> {
    let LeafQuery {
        label,
        sql,
        types,
        values,
    } = query;
    log.log_script(&SAVEPOINT_WF_LEAF_PROBE);
    tx.run_script(&SAVEPOINT_WF_LEAF_PROBE, deadline)
        .await
        .map_err(BrokerError::from)?;
    match query_unnamed_in(tx, log, label, sql, types, values, deadline).await {
        Ok(rows) => {
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            Ok(LeafProbe::Rows(rows))
        }
        Err(failure) if is_undefined_table(&failure) => {
            log.log_script(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE);
            tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            Ok(LeafProbe::MissingTable)
        }
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn query_step_leaf_with_savepoint(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    label: &'static str,
    sql: &str,
    workflow_run_id: Uuid,
    step_seq: i32,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<LeafProbe, WorkflowReadError> {
    log.log_script(&SAVEPOINT_WF_LEAF_PROBE);
    tx.run_script(&SAVEPOINT_WF_LEAF_PROBE, deadline)
        .await
        .map_err(BrokerError::from)?;
    match query_unnamed_in(
        tx,
        log,
        label,
        sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&workflow_run_id, &step_seq, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => {
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            Ok(LeafProbe::Rows(rows))
        }
        Err(failure) if is_undefined_table(&failure) => {
            log.log_script(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE);
            tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            Ok(LeafProbe::MissingTable)
        }
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

async fn load_signal_payload_in_snapshot(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    workflow_run_id: Uuid,
    signal_seq: i64,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<Option<Vec<u8>>, WorkflowReadError> {
    let sql = build_workflow_signal_payload_sql(signals_leaf);
    log.log_script(&SAVEPOINT_WF_LEAF_PROBE);
    tx.run_script(&SAVEPOINT_WF_LEAF_PROBE, deadline)
        .await
        .map_err(BrokerError::from)?;
    match query_unnamed_in(
        tx,
        log,
        "workflow_reads_signal_payload",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Int2,
        ],
        &[&workflow_run_id, &signal_seq, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(mut rows) => {
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            let Some(row) = rows.pop() else {
                return Ok(None);
            };
            let payload: Vec<u8> = row_col(&row, "workflow_reads_signal_payload", "payload")?;
            Ok(Some(payload))
        }
        Err(failure) if is_undefined_table(&failure) => {
            log.log_script(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE);
            tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            Ok(None)
        }
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

/// Loads raw stored payloads for all `signal_seqs` of one workflow run in a
/// single savepoint-guarded leaf query (`0` statements when `signal_seqs` is empty).
async fn load_signal_payloads_in_snapshot(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    workflow_run_id: Uuid,
    signal_seqs: &[i64],
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<HashMap<i64, Vec<u8>>, WorkflowReadError> {
    if signal_seqs.is_empty() {
        return Ok(HashMap::new());
    }
    const STMT: &str = "workflow_reads_signal_payloads_batch";
    let sql = build_workflow_signal_payloads_batch_sql(signals_leaf);
    log.log_script(&SAVEPOINT_WF_LEAF_PROBE);
    tx.run_script(&SAVEPOINT_WF_LEAF_PROBE, deadline)
        .await
        .map_err(BrokerError::from)?;
    match query_unnamed_in(
        tx,
        log,
        STMT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8Array,
            ParameterType::Int2,
        ],
        &[&workflow_run_id, &signal_seqs, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => {
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            let mut map = HashMap::with_capacity(rows.len());
            for row in rows {
                let sseq: i64 = row_col(&row, STMT, "signal_seq")?;
                let payload: Vec<u8> = row_col(&row, STMT, "payload")?;
                let _ = map.insert(sseq, payload);
            }
            Ok(map)
        }
        Err(failure) if is_undefined_table(&failure) => {
            log.log_script(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE);
            tx.rollback_to_savepoint(&ROLLBACK_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            log.log_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE);
            tx.run_script(&RELEASE_SAVEPOINT_WF_LEAF_PROBE, deadline)
                .await
                .map_err(BrokerError::from)?;
            Ok(HashMap::new())
        }
        Err(failure) => Err(BrokerError::from(failure).into()),
    }
}

/// The facts of a run that its own row does not hold.
struct RunExtras {
    /// When the end request was recorded; none before a request.
    end_requested_at: Option<DateTime<Utc>>,
    /// Why an ended run ended as it did; none while it has not ended.
    end_cause: Option<ResolvedEndCause>,
}

/// Reads the end request time and the end cause of `run` in the snapshot of
/// the read. A run whose leaves are gone has neither.
async fn read_run_extras_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &WorkflowRunRecord,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<RunExtras, WorkflowReadError> {
    if run.end_window_ends_at.is_none() && run.end_kind.is_none() {
        return Ok(RunExtras {
            end_requested_at: None,
            end_cause: None,
        });
    }
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return Ok(RunExtras {
            end_requested_at: None,
            end_cause: None,
        });
    };
    let end_requested_at = match run.end_window_ends_at {
        None => None,
        Some(_) => read_end_requested_at_in(tx, log, &leaves, location, deadline).await?,
    };
    let end_cause = match run.end_kind {
        None => None,
        Some(end) => {
            let event =
                read_run_ending_event_in(tx, log, &leaves.events, location, deadline).await?;
            let cause = run_end_cause(location.workflow_run_id, end, event);
            Some(cause.map_err(BrokerError::from)?)
        }
    };
    Ok(RunExtras {
        end_requested_at,
        end_cause,
    })
}

/// The time that the end request of a run was recorded: the arrival time of
/// its end request signal. `None`: the run holds no such signal.
async fn read_end_requested_at_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<DateTime<Utc>>, WorkflowReadError> {
    const STMT: &str = "workflow_reads_end_request";
    let sql = format!(
        "SELECT arrived_at FROM perennial.{} \
         WHERE workflow_run_id = $1 AND dedup_digest = $2 AND retention_class_id = $3",
        leaves.signals
    );
    let digest = end_request_dedup_digest(location.workflow_run_id);
    let rows = query_unnamed_in(
        tx,
        log,
        STMT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Uuid,
            ParameterType::Int2,
        ],
        &[
            &location.workflow_run_id,
            &digest,
            &location.retention_class_id,
        ],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    first_row(rows)
        .map(|row| row_col(&row, STMT, "arrived_at"))
        .transpose()
}

/// The typed cause of a failed run from the code of its stored envelope and
/// its decoded data.
fn failure_cause_of(
    code: &str,
    data: Option<&DecodedValue>,
) -> Result<WorkflowRunFailureCause, WorkflowReadError> {
    const STMT: &str = "workflow_reads_by_id";
    let shape = |reason: String| -> WorkflowReadError {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason,
        })
        .into()
    };
    if let Some(built_in) = BuiltInCode::from_str_code(code) {
        return Ok(WorkflowRunFailureCause::BuiltIn(built_in));
    }
    match WorkflowFailureCause::from_str_code(code) {
        Some(WorkflowFailureCause::FailedByOperator) => {
            Ok(WorkflowRunFailureCause::FailedByOperator)
        }
        Some(WorkflowFailureCause::FailedByRun) => Ok(WorkflowRunFailureCause::FailedByRun),
        Some(WorkflowFailureCause::EndJoinNotMet) => match data {
            Some(DecodedValue::Decoded(json)) => {
                let detail =
                    serde_json::from_slice::<EndJoinNotMetDetail>(json).map_err(|cause| {
                        shape(format!("the end join detail does not read: {cause}"))
                    })?;
                let total = u32::try_from(detail.total_not_completed)
                    .map_err(|_| shape("the end join total is over u32".to_owned()))?;
                Ok(WorkflowRunFailureCause::EndJoinNotMet {
                    not_completed: detail.not_completed_node_ids,
                    total,
                })
            }
            Some(DecodedValue::Erased(erased)) => {
                Ok(WorkflowRunFailureCause::EndJoinNotMetErased(*erased))
            }
            None => Err(shape(
                "an unmet end join stores no readable detail".to_owned(),
            )),
        },
        None => ErrorCodeText::parse(code)
            .map(|text| WorkflowRunFailureCause::Declared(DeclaredErrorCode { code: text }))
            .map_err(|refusal| shape(format!("the failure code is refused: {refusal}"))),
    }
}

/// Maps a stored workflow run state code to its terminal [`RunEndKind`], or
/// `None` if the run has not ended.
fn terminal_run_end_kind(run_id: Uuid, stored: i16) -> Result<Option<RunEndKind>, BrokerError> {
    let state = WorkflowRunState::from_db_code(stored).ok_or_else(|| {
        ContractBreach::outside_its_set(format!("workflow run {run_id}"), "state", stored)
    })?;
    Ok(match state {
        WorkflowRunState::Completed => Some(RunEndKind::Completed),
        WorkflowRunState::Failed => Some(RunEndKind::Failed),
        WorkflowRunState::Cancelled => Some(RunEndKind::Cancelled),
        WorkflowRunState::Expired => Some(RunEndKind::DeadlinePassed),
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => None,
    })
}

/// Resolves end causes for all cancelled task steps in one batched query on
/// `perennial_task_run_ends` (without reading task inputs or holding run leaves).
async fn resolve_cancelled_task_causes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    retention_class_id: i16,
    task_ids: &[Uuid],
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, ResolvedEndCause>, BrokerError> {
    if task_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = query_in(
        tx,
        log,
        &BATCH_TASK_RUN_END_CAUSES
            .bind()
            .value(&task_ids)
            .value(&retention_class_id)
            .finish(),
        deadline,
    )
    .await?;
    let mut causes = HashMap::with_capacity(rows.len());
    for row in &rows {
        let task_run_id: Uuid = column(row, &BATCH_TASK_RUN_END_CAUSES, "task_run_id")?;
        let outcome_raw: i16 = column(row, &BATCH_TASK_RUN_END_CAUSES, "outcome")?;
        let ended_by_raw: i16 = column(row, &BATCH_TASK_RUN_END_CAUSES, "ended_by")?;
        let error_code: Option<&str> = column(row, &BATCH_TASK_RUN_END_CAUSES, "error_code")?;
        let subject = || format!("the end of task run {task_run_id}");
        let outcome = RunEndKind::from_db_code(outcome_raw)
            .ok_or_else(|| ContractBreach::outside_its_set(subject(), "outcome", outcome_raw))?;
        let ended_by = AttemptEndedBy::from_db_code(ended_by_raw)
            .ok_or_else(|| ContractBreach::outside_its_set(subject(), "ender", ended_by_raw))?;
        let cause = task_run_end_cause(task_run_id, outcome, ended_by, error_code)?;
        let _ = causes.insert(task_run_id, cause);
    }
    Ok(causes)
}

/// Resolves end causes for all cancelled child workflow steps in one leaf hold,
/// one batched child-state query, and one batched ending-events query.
async fn resolve_cancelled_child_causes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    child_ids: &[Uuid],
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, ResolvedEndCause>, WorkflowReadError> {
    if child_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return Ok(HashMap::new());
    };
    const STMT: &str = "workflow_reads_cancelled_child_states";
    let sql = format!(
        "SELECT id, state FROM perennial.{} \
         WHERE id = ANY($1::uuid[]) AND retention_class_id = $2",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        STMT,
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&child_ids, &location.retention_class_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut ended_children: Vec<(Uuid, RunEndKind)> = Vec::with_capacity(rows.len());
    for row in &rows {
        let child_id: Uuid = row_col(row, STMT, "id")?;
        let state: i16 = row_col(row, STMT, "state")?;
        if let Some(end_kind) = terminal_run_end_kind(child_id, state)? {
            ended_children.push((child_id, end_kind));
        }
    }
    if ended_children.is_empty() {
        return Ok(HashMap::new());
    }
    let ended_ids: Vec<Uuid> = ended_children.iter().map(|(id, _)| *id).collect();
    let mut events = read_run_ending_events_in(
        tx,
        log,
        &leaves.events,
        location.retention_class_id,
        &ended_ids,
        deadline,
    )
    .await?;
    let mut causes = HashMap::with_capacity(ended_children.len());
    for (child_id, end_kind) in ended_children {
        let event = events
            .remove(&child_id)
            .unwrap_or(RunEndingEvent::DirectEnd);
        let cause = run_end_cause(child_id, end_kind, event).map_err(BrokerError::from)?;
        let _ = causes.insert(child_id, cause);
    }
    Ok(causes)
}

/// How the work of each cancelled step of `rows` ended, in the order of
/// `rows`; `None` for every other step. Batches all cancelled task steps and
/// all cancelled child steps instead of issuing per-step hook resolution queries.
async fn resolve_cancelled_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    stmt: &'static str,
    rows: &[Row],
    deadline: WorkDeadline,
) -> Result<Vec<Option<ResolvedStepEndCause>>, WorkflowReadError> {
    let mut resolved = vec![None; rows.len()];
    let mut task_steps: Vec<(usize, Uuid)> = Vec::new();
    let mut child_steps: Vec<(usize, Uuid)> = Vec::new();
    for (idx, row) in rows.iter().enumerate() {
        let state: i16 = row_col(row, stmt, "state")?;
        if WorkflowStepState::from_db_code(state) != Some(WorkflowStepState::Cancelled) {
            continue;
        }
        let kind: i16 = row_col(row, stmt, "kind")?;
        if !matches!(kind, 1..=4) {
            continue;
        }
        let task_run_id: Option<Uuid> = row_col(row, stmt, "task_run_id")?;
        let child_run_id: Option<Uuid> = row_col(row, stmt, "child_workflow_run_id")?;
        match (task_run_id, child_run_id) {
            (Some(task_id), None) => task_steps.push((idx, task_id)),
            (None, Some(child_id)) => child_steps.push((idx, child_id)),
            (None, None) | (Some(_), Some(_)) => {}
        }
    }
    if !task_steps.is_empty() {
        let task_ids: Vec<Uuid> = task_steps.iter().map(|(_, id)| *id).collect();
        let causes = resolve_cancelled_task_causes_in(
            tx,
            log,
            location.retention_class_id,
            &task_ids,
            deadline,
        )
        .await?;
        for (idx, task_id) in task_steps {
            resolved[idx] = causes
                .get(&task_id)
                .cloned()
                .map(ResolvedStepEndCause::WorkEnded);
        }
    }
    if !child_steps.is_empty() {
        let child_ids: Vec<Uuid> = child_steps.iter().map(|(_, id)| *id).collect();
        let causes =
            resolve_cancelled_child_causes_in(tx, log, location, &child_ids, deadline).await?;
        for (idx, child_id) in child_steps {
            resolved[idx] = causes
                .get(&child_id)
                .cloned()
                .map(ResolvedStepEndCause::WorkEnded);
        }
    }
    Ok(resolved)
}

fn decode_workflow_step_row(
    row: &Row,
    stmt: &'static str,
    node: Option<&ShapeNodeMeta>,
    root_workflow_run_id: Uuid,
    signal_payload_raw: Option<&[u8]>,
    work_end: Option<&ResolvedStepEndCause>,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowStepRecord, WorkflowReadError> {
    let kind_raw: i16 = row_col(row, stmt, "kind")?;
    let kind = WorkflowStepKind::from_db_code(kind_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt,
            reason: format!("unknown workflow step kind {kind_raw}"),
        })
    })?;
    let state_raw: i16 = row_col(row, stmt, "state")?;
    let state = WorkflowStepState::from_db_code(state_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: stmt,
            reason: format!("unknown workflow step state {state_raw}"),
        })
    })?;

    let outcome_kind: Option<i16> = row_col(row, stmt, "outcome_kind")?;
    let error_code_id: Option<i32> = row_col(row, stmt, "error_code_id")?;
    let signal_seq: Option<i64> = row_col(row, stmt, "signal_seq")?;
    let envelope: Option<&[u8]> = row_col(row, stmt, "envelope")?;
    let error_code_col: Option<String> = row_col(row, stmt, "error_code")?;

    let outcome = match outcome_kind {
        None => None,
        Some(1) => {
            if let Some(sseq) = signal_seq {
                let decoded_payload = match signal_payload_raw {
                    Some(raw) => {
                        let ctx = CodecContext::new(
                            CodecRole::SignalPayload,
                            CodecRoot::workflow_run(root_workflow_run_id),
                        );
                        Some(decode_value_with_erasure(codec, raw, &ctx)?)
                    }
                    None => None,
                };
                Some(WorkflowStepOutcomeRead::SignalConsumed {
                    signal_seq: sseq,
                    payload: decoded_payload,
                })
            } else {
                let raw = envelope.ok_or_else(|| {
                    BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: stmt,
                        reason: "succeeded step outcome missing both envelope and signal_seq"
                            .to_owned(),
                    })
                })?;
                match kind.succeeded_envelope() {
                    SucceededEnvelope::StoredValue(role) => {
                        let ctx =
                            CodecContext::new(role, CodecRoot::workflow_run(root_workflow_run_id));
                        let value = decode_value_with_erasure(codec, raw, &ctx)?;
                        Some(WorkflowStepOutcomeRead::Succeeded { value })
                    }
                    SucceededEnvelope::RecordedAnswer => None,
                }
            }
        }
        Some(2) => {
            let err_id = error_code_id.ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: stmt,
                    reason: "failed step outcome missing error_code_id".to_owned(),
                })
            })?;
            let raw = envelope.ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: stmt,
                    reason: "failed step outcome missing envelope".to_owned(),
                })
            })?;
            if is_step_error_envelope(raw) {
                let env = decode_step_error_envelope(raw).map_err(|err| {
                    BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: stmt,
                        reason: format!("malformed step error envelope: {err}"),
                    })
                })?;
                let data = match env.data_stored {
                    None => None,
                    Some(data_bytes) => {
                        let ctx = CodecContext::new(
                            CodecRole::ErrorData,
                            CodecRoot::workflow_run(root_workflow_run_id),
                        );
                        Some(decode_value_with_erasure(codec, &data_bytes, &ctx)?)
                    }
                };
                Some(WorkflowStepOutcomeRead::Failed {
                    code: env.code,
                    message: env.message,
                    data,
                    error_code_id: err_id,
                })
            } else {
                let ctx = CodecContext::new(
                    CodecRole::ErrorData,
                    CodecRoot::workflow_run(root_workflow_run_id),
                );
                let data = Some(decode_value_with_erasure(codec, raw, &ctx)?);
                let code = required_column(stmt, "error_code", error_code_col)
                    .map_err(BrokerError::RowDecode)?;
                Some(WorkflowStepOutcomeRead::Failed {
                    code,
                    message: None,
                    data,
                    error_code_id: err_id,
                })
            }
        }
        Some(other) => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: stmt,
                reason: format!("unknown step outcome_kind {other}"),
            })
            .into());
        }
    };

    let child_workflow_run_id: Option<Uuid> = row_col(row, stmt, "child_workflow_run_id")?;
    let ended_at: Option<DateTime<Utc>> = row_col(row, stmt, "ended_at")?;
    let ended = StepEndInputs {
        stmt,
        state,
        node_id: node.map(|node| node.node_id.as_str()),
        child: child_workflow_run_id,
        ended_at,
        work_end,
    };
    let outcome = typed_step_outcome(&ended, outcome)?;
    let end = step_end_kind(state, outcome.as_ref());
    Ok(WorkflowStepRecord {
        workflow_run_id: row_col(row, stmt, "workflow_run_id")?,
        step_seq: row_col(row, stmt, "step_seq")?,
        node_id: node.map(|node| node.node_id.clone()),
        kind,
        definition: StepDefinitionRead::of(kind, node),
        state,
        task_run_id: row_col(row, stmt, "task_run_id")?,
        child_workflow_run_id,
        target_workflow_run_id: row_col(row, stmt, "target_workflow_run_id")?,
        due_at: row_col(row, stmt, "due_at")?,
        started_at: row_col(row, stmt, "started_at")?,
        ended_at,
        recorded_at: row_col(row, stmt, "recorded_at")?,
        ended_rank: row_col(row, stmt, "ended_rank")?,
        remaining_dependencies: row_col(row, stmt, "remaining_dependencies")?,
        succeeded_dependencies: row_col(row, stmt, "succeeded_dependencies")?,
        failed_dependencies: row_col(row, stmt, "failed_dependencies")?,
        outcome,
        end,
    })
}

/// What the typed outcome of a step needs besides its stored outcome.
struct StepEndInputs<'a> {
    stmt: &'static str,
    state: WorkflowStepState,
    node_id: Option<&'a str>,
    child: Option<Uuid>,
    ended_at: Option<DateTime<Utc>>,
    /// How the step's work ended, for a step whose work was cancelled.
    work_end: Option<&'a ResolvedStepEndCause>,
}

/// The typed outcome of a step from its state and its stored outcome.
///
/// - A succeeded step keeps its value; a failed step is classified by the
///   code of its stored error: a code that Perennial wrote, a cancel or
///   deadline cause of its work, an unmet end join, or a declared error.
/// - A skipped step is a skipped node; a kept step is a kept child.
/// - A cancelled step takes the cause of its work's end; a step with no
///   resolvable work (a wait that the run's ending cancelled) was cancelled
///   by the run's ending.
fn typed_step_outcome(
    ended: &StepEndInputs<'_>,
    stored: Option<WorkflowStepOutcomeRead>,
) -> Result<Option<WorkflowStepOutcomeRead>, WorkflowReadError> {
    let shape = |reason: String| -> WorkflowReadError {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: ended.stmt,
            reason,
        })
        .into()
    };
    match (ended.state, stored) {
        (WorkflowStepState::Pending | WorkflowStepState::Ready | WorkflowStepState::Started, _) => {
            Ok(None)
        }
        (
            WorkflowStepState::Succeeded,
            Some(
                outcome @ (WorkflowStepOutcomeRead::Succeeded { .. }
                | WorkflowStepOutcomeRead::SignalConsumed { .. }),
            ),
        ) => Ok(Some(outcome)),
        // A join node succeeds with no outcome row: it has no value.
        (WorkflowStepState::Succeeded, None) => Ok(None),
        (WorkflowStepState::Succeeded, other) => Err(shape(format!(
            "a succeeded step holds the outcome {other:?}"
        ))),
        (
            WorkflowStepState::Failed,
            Some(WorkflowStepOutcomeRead::Failed {
                code,
                message,
                data,
                error_code_id,
            }),
        ) => classify_failed_step(&shape, code, message, data, error_code_id).map(Some),
        (WorkflowStepState::Failed, other) => {
            Err(shape(format!("a failed step holds the outcome {other:?}")))
        }
        (WorkflowStepState::Skipped, _) => ended
            .node_id
            .map(|node| {
                Some(WorkflowStepOutcomeRead::NodeSkipped {
                    node: node.to_owned(),
                })
            })
            .ok_or_else(|| shape("a skipped step has no node id".to_owned())),
        (WorkflowStepState::Cancelled, _) => Ok(Some(cancelled_outcome(ended.work_end, &shape)?)),
        (WorkflowStepState::KeptRunning, _) => {
            let (Some(child), Some(parent_ended_at)) = (ended.child, ended.ended_at) else {
                return Err(shape("a kept step names no child or no end".to_owned()));
            };
            Ok(Some(WorkflowStepOutcomeRead::ChildStepKeptRunning {
                child,
                parent_ended_at,
            }))
        }
    }
}

/// The outcome of a cancelled step from the end of its work.
fn cancelled_outcome(
    work_end: Option<&ResolvedStepEndCause>,
    shape: &dyn Fn(String) -> WorkflowReadError,
) -> Result<WorkflowStepOutcomeRead, WorkflowReadError> {
    match work_end {
        None => Ok(WorkflowStepOutcomeRead::Cancelled {
            cause: CancelCause::CancelledByWorkflowEnding,
        }),
        Some(ResolvedStepEndCause::WorkEnded(ResolvedEndCause::Cancel(cause))) => {
            Ok(WorkflowStepOutcomeRead::Cancelled { cause: *cause })
        }
        Some(ResolvedStepEndCause::WorkEnded(ResolvedEndCause::Deadline(cause))) => {
            Ok(WorkflowStepOutcomeRead::DeadlinePassed { cause: *cause })
        }
        Some(other) => Err(shape(format!(
            "a cancelled step's work ended with {other:?}"
        ))),
    }
}

/// A failed step by the code of its stored error.
fn classify_failed_step(
    shape: &dyn Fn(String) -> WorkflowReadError,
    code: String,
    message: Option<String>,
    data: Option<DecodedValue>,
    error_code_id: i32,
) -> Result<WorkflowStepOutcomeRead, WorkflowReadError> {
    if code == BuiltInCode::FailedOutcomeReturned.as_str() {
        return Ok(WorkflowStepOutcomeRead::Failed {
            code,
            message,
            data,
            error_code_id,
        });
    }
    // No text is a member of two of these lists (a test of the catalog pins
    // it), so the order of the lists does not decide the cause.
    if let Some(cause) = CancelCause::from_str_code(&code) {
        return Ok(WorkflowStepOutcomeRead::Cancelled { cause });
    }
    if let Some(cause) = DeadlineCause::from_str_code(&code) {
        return Ok(WorkflowStepOutcomeRead::DeadlinePassed { cause });
    }
    if let Some(built_in) = BuiltInCode::from_str_code(&code) {
        return Ok(WorkflowStepOutcomeRead::SystemFailure {
            code: StepFailureCode::BuiltIn(built_in),
            message,
        });
    }
    match WorkflowFailureCause::from_str_code(&code) {
        Some(WorkflowFailureCause::EndJoinNotMet) => match data {
            Some(DecodedValue::Decoded(json)) => {
                let detail =
                    serde_json::from_slice::<EndJoinNotMetDetail>(&json).map_err(|cause| {
                        shape(format!("the end join detail does not read: {cause}"))
                    })?;
                let total = u32::try_from(detail.total_not_completed)
                    .map_err(|_| shape("the end join total is over u32".to_owned()))?;
                Ok(WorkflowStepOutcomeRead::EndJoinNotMet {
                    not_completed: detail.not_completed_node_ids,
                    total,
                })
            }
            Some(DecodedValue::Erased(erased)) => {
                Ok(WorkflowStepOutcomeRead::EndJoinNotMetErased(erased))
            }
            None => Err(shape(
                "an unmet end join stores no readable detail".to_owned(),
            )),
        },
        Some(
            cause @ (WorkflowFailureCause::FailedByOperator | WorkflowFailureCause::FailedByRun),
        ) => Ok(WorkflowStepOutcomeRead::SystemFailure {
            code: StepFailureCode::Workflow(cause),
            message,
        }),
        None => Ok(WorkflowStepOutcomeRead::Failed {
            code,
            message,
            data,
            error_code_id,
        }),
    }
}

/// The run end kind of the work of a step, from its typed outcome. A step
/// that has not ended, one that ran no work (a skipped node) and a child
/// that kept running have none.
fn step_end_kind(
    state: WorkflowStepState,
    outcome: Option<&WorkflowStepOutcomeRead>,
) -> Option<RunEndKind> {
    match (state, outcome) {
        (WorkflowStepState::Succeeded, _) => Some(RunEndKind::Completed),
        (WorkflowStepState::Failed, Some(WorkflowStepOutcomeRead::Cancelled { .. })) => {
            Some(RunEndKind::Cancelled)
        }
        (WorkflowStepState::Failed, Some(WorkflowStepOutcomeRead::DeadlinePassed { .. })) => {
            Some(RunEndKind::DeadlinePassed)
        }
        (WorkflowStepState::Failed, Some(_) | None) => Some(RunEndKind::Failed),
        (WorkflowStepState::Cancelled, Some(WorkflowStepOutcomeRead::DeadlinePassed { .. })) => {
            Some(RunEndKind::DeadlinePassed)
        }
        (WorkflowStepState::Cancelled, _) => Some(RunEndKind::Cancelled),
        (
            WorkflowStepState::Pending
            | WorkflowStepState::Ready
            | WorkflowStepState::Started
            | WorkflowStepState::Skipped
            | WorkflowStepState::KeptRunning,
            _,
        ) => None,
    }
}

async fn probe_wake_up_queue_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<(i16, LiveWakeUpFacts)>, WorkflowReadError> {
    let rows = query_in(
        tx,
        log,
        &PROBE_WAKE_UP_QUEUE_BY_ID
            .bind()
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let retention_class_id: i16 = column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "retention_class_id")
        .map_err(BrokerError::from)?;
    let state_raw: i16 =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "state").map_err(BrokerError::from)?;
    let state = WakeUpQueueState::from_db_code(state_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: PROBE_WAKE_UP_QUEUE_BY_ID.name(),
            reason: format!("unknown wake_up_queue state {state_raw}"),
        })
    })?;
    let due_at: DateTime<Utc> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "due_at").map_err(BrokerError::from)?;
    let arrives_at: Option<DateTime<Utc>> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "arrives_at").map_err(BrokerError::from)?;
    let claimed_at: Option<DateTime<Utc>> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "claimed_at").map_err(BrokerError::from)?;
    let parked_at: Option<DateTime<Utc>> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "parked_at").map_err(BrokerError::from)?;
    let claim_generation: Option<i64> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "claim_generation").map_err(BrokerError::from)?;
    let limit_wait_seq: Option<i64> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "limit_wait_seq").map_err(BrokerError::from)?;
    let entry_deadline: Option<DateTime<Utc>> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "deadline").map_err(BrokerError::from)?;
    let route_id: i32 =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "route_id").map_err(BrokerError::from)?;
    let worker_id: Option<i32> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "worker_id").map_err(BrokerError::from)?;
    let run_limit_id: Option<i32> =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "run_limit_id").map_err(BrokerError::from)?;
    let priority: i16 =
        column(&row, &PROBE_WAKE_UP_QUEUE_BY_ID, "priority").map_err(BrokerError::from)?;

    Ok(Some((
        retention_class_id,
        LiveWakeUpFacts {
            state,
            due_at,
            arrives_at,
            claimed_at,
            parked_at,
            claim_generation,
            limit_wait_seq,
            deadline: entry_deadline,
            route_id,
            worker_id,
            run_limit_id,
            priority,
        },
    )))
}

async fn load_workflow_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    class_hint: Option<i16>,
    deadline: WorkDeadline,
) -> Result<Vec<(i16, RetentionClassMeta)>, WorkflowReadError> {
    if let Some(class_id) = class_hint {
        let found = load_classes_in(tx, log, &[class_id], deadline).await?;
        return Ok(found
            .get(&class_id)
            .filter(|class| class.family == RetentionFamily::Workflow)
            .map(|class| (class_id, class.meta))
            .into_iter()
            .collect());
    }
    let rows = query_in(
        tx,
        log,
        &LOAD_WORKFLOW_RETENTION_CLASSES
            .bind()
            .value(&class_hint)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let retention_class_id: i16 =
            column(row, &LOAD_WORKFLOW_RETENTION_CLASSES, "retention_class_id")
                .map_err(BrokerError::from)?;
        let kind: i16 =
            column(row, &LOAD_WORKFLOW_RETENTION_CLASSES, "kind").map_err(BrokerError::from)?;
        let leaf_days: Option<i16> = column(row, &LOAD_WORKFLOW_RETENTION_CLASSES, "leaf_days")
            .map_err(BrokerError::from)?;
        let meta = match (kind, leaf_days) {
            (1, Some(ld)) if ld >= 1 => RetentionClassMeta::Period {
                leaf_days: u16::try_from(ld).unwrap_or(1),
            },
            (2, None) => RetentionClassMeta::Forever,
            _ => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: LOAD_WORKFLOW_RETENTION_CLASSES.name(),
                    reason: format!(
                        "workflow retention class {retention_class_id} has invalid kind={kind} leaf_days={leaf_days:?}"
                    ),
                })
                .into());
            }
        };
        out.push((retention_class_id, meta));
    }
    Ok(out)
}

static PROBE_RANGES_OF_CLASS: TypedStatement = TypedStatement::new(
    "workflow_reads_probe_ranges_of_class",
    concat!(
        "SELECT ",
        range_absence_columns!(),
        " FROM perennial.perennial_partition_ranges p \
     WHERE p.retention_class_id = $1 AND p.lower_id <= $2 AND p.upper_id > $2"
    ),
    &[ParameterType::Int2, ParameterType::Uuid],
);

static HOLD_LEAF: TypedStatement = TypedStatement::new(
    "workflow_reads_hold_leaf",
    "SELECT perennial.perennial_hold_leaf($1) AS held",
    &[ParameterType::Text],
);

/// Whether the leaf of a run's id exists in its class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeafPresence {
    Present,
    /// The leaf table of the id's range is gone (or was never made).
    Missing,
}

/// Holds the run leaf `leaf` of an id range (a leaf of `perennial_task_runs` or
/// of `perennial_workflow_runs`) until `tx` ends, when it exists. The drop of
/// the range waits for `tx`, so no later statement of `tx` finds a leaf of the
/// range gone. Waits for a drop that is open: the answer is then
/// [`LeafPresence::Missing`], and `tx` goes on.
///
/// Errors: the statement failed.
pub(crate) async fn hold_leaf_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaf: &str,
    deadline: WorkDeadline,
) -> Result<LeafPresence, BrokerError> {
    let rows = query_in(tx, log, &HOLD_LEAF.bind().value(&leaf).finish(), deadline).await?;
    let held: bool = column(&one_row(rows, &HOLD_LEAF)?, &HOLD_LEAF, "held")?;
    Ok(match held {
        true => LeafPresence::Present,
        false => LeafPresence::Missing,
    })
}

/// Classifies a run (task or workflow) that has no row in its class, by the
/// state of the id range that covers its id, in `tx`'s snapshot: an open range
/// answers [`WorkflowAbsenceReason::RunNotFoundMayStillCommit`]; a closed range,
/// or no range, [`WorkflowAbsenceReason::RunNotFound`]; a dropped range or a
/// missing leaf, [`WorkflowAbsenceReason::RunDroppedByRetention`]. Reads only.
pub(crate) async fn classify_absent_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    (run_id, retention_class_id): (Uuid, i16),
    leaf: LeafPresence,
    deadline: WorkDeadline,
) -> Result<WorkflowAbsenceReason, BrokerError> {
    let bound = PROBE_RANGES_OF_CLASS
        .bind()
        .value(&retention_class_id)
        .value(&run_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    let mut ranges = Vec::with_capacity(rows.len());
    for row in &rows {
        ranges.push(RangeSeen::of_row(
            row,
            &PROBE_RANGES_OF_CLASS,
            run_id,
            |_class_id| leaf == LeafPresence::Missing,
        )?);
    }
    Ok(absence_in(tx, log, &ranges, deadline).await?.into())
}

/// Why the run (task or workflow) `run_id` of a class is absent, whose leaf a read did
/// not find: reads the id range that covers the run in a statement of its own, after that
/// read.
///
/// Errors: a failed checkout or statement.
pub(crate) async fn absence_without_leaf(
    pool: &CorePool,
    log: StatementLog,
    run: (Uuid, i16),
) -> Result<TaskAbsenceReason, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PROBE_RANGES_OF_CLASS, deadline).await?;
    absence_without_leaf_on(&mut conn, log, run, deadline).await
}

/// [`absence_without_leaf`] on `conn`, which has no open transaction.
pub(crate) async fn absence_without_leaf_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    (run_id, retention_class_id): (Uuid, i16),
    deadline: WorkDeadline,
) -> Result<TaskAbsenceReason, BrokerError> {
    let statement = &PROBE_RANGES_OF_CLASS;
    let bound = statement
        .bind()
        .value(&retention_class_id)
        .value(&run_id)
        .finish();
    let ranges = read_on(conn, log, &bound, deadline)
        .await?
        .iter()
        .map(|row| RangeSeen::of_row(row, statement, run_id, |_class_id| true))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(absence_after_the_look(&ranges))
}

async fn classify_workflow_absence(
    conn: &mut PooledConnection,
    log: StatementLog,
    workflow_run_id: Uuid,
    class_hint: Option<i16>,
    missing_leaf_classes: &HashSet<i16>,
    deadline: WorkDeadline,
) -> Result<WorkflowAbsenceReason, WorkflowReadError> {
    let rows = read_on(
        conn,
        log,
        &PROBE_WORKFLOW_COVERING_RANGES
            .bind()
            .value(&class_hint)
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let ranges = workflow_ranges_seen(&rows, workflow_run_id, missing_leaf_classes)?;
    Ok(absence_after_the_look(&ranges).into())
}

/// [`classify_workflow_absence`] in the open transaction `tx`, in a statement
/// after the looks at the leaves.
async fn classify_workflow_absence_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    class_hint: Option<i16>,
    missing_leaf_classes: &HashSet<i16>,
    deadline: WorkDeadline,
) -> Result<WorkflowAbsenceReason, WorkflowReadError> {
    let bound = PROBE_WORKFLOW_COVERING_RANGES
        .bind()
        .value(&class_hint)
        .value(&workflow_run_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let ranges = workflow_ranges_seen(&rows, workflow_run_id, missing_leaf_classes)?;
    Ok(absence_in(tx, log, &ranges, deadline).await?.into())
}

/// The ranges of the rows of [`PROBE_WORKFLOW_COVERING_RANGES`] for `workflow_run_id`,
/// with the classes whose leaf does not exist.
fn workflow_ranges_seen(
    rows: &[Row],
    workflow_run_id: Uuid,
    missing_leaf_classes: &HashSet<i16>,
) -> Result<Vec<RangeSeen>, BrokerError> {
    let statement = &PROBE_WORKFLOW_COVERING_RANGES;
    rows.iter()
        .map(|row| {
            RangeSeen::of_row(row, statement, workflow_run_id, |class_id| {
                missing_leaf_classes.contains(&class_id)
            })
        })
        .collect()
}

fn decode_value_with_erasure(
    codec: Option<&dyn ValueCodec>,
    stored: &[u8],
    ctx: &CodecContext,
) -> Result<DecodedValue, WorkflowReadError> {
    match decode_stored_bytes(codec, stored, ctx) {
        Ok(plain) => Ok(DecodedValue::Decoded(plain)),
        Err(ValueCodecError::Erased(erased)) => Ok(DecodedValue::Erased(erased)),
        Err(other) => Err(WorkflowReadError::Codec(other)),
    }
}

fn compute_limit_place(
    run_limit_id: Option<i32>,
    run_state: WorkflowRunState,
    wake_up_state: Option<WakeUpQueueState>,
) -> LimitPlace {
    if run_limit_id.is_none() {
        return LimitPlace::NoRunLimit;
    }
    match wake_up_state {
        Some(WakeUpQueueState::WaitsForLimitPlace) => LimitPlace::WaitsForPlace,
        Some(WakeUpQueueState::ArrivesWhenDue) => LimitPlace::ArrivesWhenDue,
        Some(WakeUpQueueState::Waiting | WakeUpQueueState::Claimed) => LimitPlace::HoldsPlace,
        None => {
            if run_state.is_terminal() {
                LimitPlace::PlaceReleased
            } else {
                // Suspended live limited run still holds its limit place.
                LimitPlace::HoldsPlace
            }
        }
    }
}

fn row_col<'a, T>(
    row: &'a Row,
    statement: &'static str,
    col_name: &'static str,
) -> Result<T, WorkflowReadError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col_name).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: col_name,
            cause,
        })
        .into()
    })
}

/// The current quarantine of a workflow run row. `None`: no quarantine. The
/// reason, the event seq, the time and the detail are stored together.
fn decode_quarantine(row: &Row) -> Result<Option<ListedQuarantine>, WorkflowReadError> {
    const STMT: &str = "workflow_reads_by_id";
    let reason: Option<i16> = row_col(row, STMT, "quarantine_reason")?;
    let event_seq: Option<i64> = row_col(row, STMT, "quarantine_event_seq")?;
    let since: Option<DateTime<Utc>> = row_col(row, STMT, "quarantined_at")?;
    let stored: Option<&[u8]> = row_col(row, STMT, "quarantine_detail")?;
    let shape = |reason: String| -> WorkflowReadError {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason,
        })
        .into()
    };
    match (reason, event_seq, since, stored) {
        (None, None, None, None) => Ok(None),
        (Some(_), Some(event_seq), Some(since), Some(bytes)) => {
            let detail = QuarantineDetail::decode(bytes)
                .map_err(|cause| shape(format!("the quarantine detail does not decode: {cause}")))?;
            Ok(Some(ListedQuarantine {
                id: QuarantineId::from_event_seq(event_seq),
                detail,
                since,
            }))
        }
        (reason, event_seq, since, stored) => Err(shape(format!(
            "a quarantine is stored in parts: reason {reason:?}, event {event_seq:?}, time {since:?}, \
             detail {} bytes",
            stored.map_or(0, |bytes| bytes.len())
        ))),
    }
}

/// The typed ending cause of the nullable column `ending_cause`.
fn decode_ending_cause(row: &Row) -> Result<Option<WorkflowStateChangeCause>, WorkflowReadError> {
    const STMT: &str = "workflow_reads_by_id";
    let raw: Option<i16> = row_col(row, STMT, "ending_cause")?;
    raw.map(|code| {
        WorkflowStateChangeCause::from_db_code(code).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown ending_cause {code}"),
            })
            .into()
        })
    })
    .transpose()
}

/// The fire source of the nullable column `fired_by`.
fn decode_fired_by(row: &Row) -> Result<Option<ScheduleFiredBy>, WorkflowReadError> {
    const STMT: &str = "workflow_reads_by_id";
    let raw: Option<i16> = row_col(row, STMT, "fired_by")?;
    raw.map(|code| {
        ScheduleFiredBy::from_db_code(code).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown fired_by {code}"),
            })
            .into()
        })
    })
    .transpose()
}

/// The record of a run row with its key text decoded, its stored outcome and
/// its `state_change_seq`.
fn decode_workflow_run_row(
    row: &Row,
    live_wake_up: Option<&LiveWakeUpFacts>,
    codec: Option<&dyn ValueCodec>,
) -> Result<(WorkflowRunRecord, Option<Vec<u8>>, i32), WorkflowReadError> {
    let (mut record, raw_key, raw_outcome, state_change_seq) =
        decode_workflow_run_row_raw(row, live_wake_up)?;
    record.idempotency_key = match raw_key {
        Some(bytes) => Some(decode_workflow_key_bytes(
            &bytes,
            record.workflow_run_id,
            codec,
        )?),
        None => None,
    };
    Ok((record, raw_outcome, state_change_seq))
}

fn decode_workflow_key_bytes(
    bytes: &[u8],
    run_id: Uuid,
    codec: Option<&dyn ValueCodec>,
) -> Result<RunKeyText, WorkflowReadError> {
    const STMT: &str = "workflow_reads_by_id";
    let ctx = CodecContext::new(CodecRole::KeyText, CodecRoot::workflow_run(run_id));
    match decode_value_with_erasure(codec, bytes, &ctx)? {
        DecodedValue::Decoded(plain) => {
            String::from_utf8(plain)
                .map(RunKeyText::Decoded)
                .map_err(|_| {
                    BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: STMT,
                        reason: "the idempotency key text is not UTF-8".to_owned(),
                    })
                    .into()
                })
        }
        DecodedValue::Erased(erased) => Ok(RunKeyText::Erased(erased)),
    }
}

type RawWorkflowRunRow = (WorkflowRunRecord, Option<Vec<u8>>, Option<Vec<u8>>, i32);

fn decode_workflow_run_row_raw(
    row: &Row,
    live_wake_up: Option<&LiveWakeUpFacts>,
) -> Result<RawWorkflowRunRow, WorkflowReadError> {
    const STMT: &str = "workflow_reads_by_id";

    let form_code: i16 = row_col(row, STMT, "form")?;
    let form = match form_code {
        1 => WorkflowForm::Graph,
        2 => WorkflowForm::DurableFunction,
        other => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown workflow form code {other}"),
            })
            .into());
        }
    };

    let origin_code: i16 = row_col(row, STMT, "origin")?;
    let origin = WorkflowOrigin::from_db_code(origin_code).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown workflow origin code {origin_code}"),
        })
    })?;

    let state_raw: i16 = row_col(row, STMT, "state")?;
    let state = WorkflowRunState::from_db_code(state_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown workflow state code {state_raw}"),
        })
    })?;

    let build_stage_raw: Option<i16> = row_col(row, STMT, "build_stage")?;
    let build_stage = match build_stage_raw {
        None => None,
        Some(c) => Some(GraphBuildStage::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown build_stage code {c}"),
            })
        })?),
    };

    let pause_reason_raw: Option<i16> = row_col(row, STMT, "pause_reason")?;
    let pause_reason = match pause_reason_raw {
        None => None,
        Some(c) => Some(PauseReason::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown pause_reason code {c}"),
            })
        })?),
    };

    let quarantine_reason_raw: Option<i16> = row_col(row, STMT, "quarantine_reason")?;
    let quarantine_reason = match quarantine_reason_raw {
        None => None,
        Some(c) => Some(QuarantineReason::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown quarantine_reason code {c}"),
            })
        })?),
    };

    let intended_end_raw: Option<i16> = row_col(row, STMT, "intended_end")?;
    let intended_end = match intended_end_raw {
        None => None,
        Some(c) => Some(WorkflowRunState::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown intended_end code {c}"),
            })
        })?),
    };

    let ending_task_policy_raw: Option<i16> = row_col(row, STMT, "ending_task_policy")?;
    let ending_task_policy = match ending_task_policy_raw {
        None => None,
        Some(c) => Some(EndingTaskPolicy::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: STMT,
                reason: format!("unknown ending_task_policy code {c}"),
            })
        })?),
    };

    let run_limit_id: Option<i32> = row_col(row, STMT, "run_limit_id")?;
    let state_code = state.state_code();
    let allowed_commands = state_code.allowed_commands(form == WorkflowForm::DurableFunction);
    let end_kind = state.end_kind();
    let limit_place = compute_limit_place(run_limit_id, state, live_wake_up.map(|w| w.state));
    let raw_outcome: Option<Vec<u8>> = row_col(row, STMT, "result_or_error")?;

    let workflow_run_id: Uuid = row_col(row, STMT, "id")?;
    let fire_time = match origin {
        WorkflowOrigin::ScheduleFire => {
            Some(uuid_time_birth_at(workflow_run_id).ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: STMT,
                    reason: "a schedule fire run id holds no fire time".to_owned(),
                })
            })?)
        }
        WorkflowOrigin::CallerStart
        | WorkflowOrigin::ChildStart
        | WorkflowOrigin::Rerun
        | WorkflowOrigin::DurableStart
        | WorkflowOrigin::EndHook
        | WorkflowOrigin::StartedByTaskRun => None,
    };
    let record = WorkflowRunRecord {
        workflow_run_id,
        root_workflow_run_id: row_col(row, STMT, "root_workflow_run_id")?,
        parent_workflow_run_id: row_col(row, STMT, "parent_workflow_run_id")?,
        parent_step_seq: row_col(row, STMT, "parent_step_seq")?,
        workflow_version_id: row_col(row, STMT, "workflow_version_id")?,
        workflow_name: row_col(row, STMT, "workflow_name")?,
        version: row_col(row, STMT, "version")?,
        form,
        retention_class_id: row_col(row, STMT, "retention_class_id")?,
        origin,
        depth: row_col(row, STMT, "depth")?,
        state,
        state_code,
        allowed_commands,
        end_kind,
        limit_place,
        build_stage,
        shape_id: row_col(row, STMT, "shape_id")?,
        segment: row_col(row, STMT, "segment")?,
        segment_first_seq: row_col(row, STMT, "segment_first_seq")?,
        open_steps: row_col(row, STMT, "open_steps")?,
        failed_steps: row_col(row, STMT, "failed_steps")?,
        next_ended_rank: row_col(row, STMT, "next_ended_rank")?,
        pause_reason,
        pause_event_seq: row_col(row, STMT, "pause_event_seq")?,
        quarantine_reason,
        quarantine_event_seq: row_col(row, STMT, "quarantine_event_seq")?,
        quarantined_at: row_col(row, STMT, "quarantined_at")?,
        intended_end,
        ending_task_policy,
        ending_cause: decode_ending_cause(row)?,
        pending_version_id: row_col(row, STMT, "pending_version_id")?,
        pending_version: row_col(row, STMT, "pending_version")?,
        run_limit_id,
        limit_key_digest: row_col(row, STMT, "limit_key_digest")?,
        request_digest: row_col(row, STMT, "request_digest")?,
        key_digest: row_col(row, STMT, "key_digest")?,
        idempotency_key: None,
        quarantine: decode_quarantine(row)?,
        schedule_name: row_col(row, STMT, "schedule_name")?,
        fire_time,
        fired_by: decode_fired_by(row)?,
        skipped_before: row_col(row, STMT, "skipped_before")?,
        rerun_of_workflow_run_id: row_col(row, STMT, "rerun_of_workflow_run_id")?,
        started_by_workflow_run_id: row_col(row, STMT, "started_by_workflow_run_id")?,
        started_by_step_seq: row_col(row, STMT, "started_by_step_seq")?,
        hook_of_workflow_run_id: row_col(row, STMT, "hook_of_workflow_run_id")?,
        hook_of_step_seq: row_col(row, STMT, "hook_of_step_seq")?,
        end_requested_at: None,
        trace_id: row_col(row, STMT, "trace_id")?,
        trace_carrier: row_col(row, STMT, "trace_carrier")?,
        started_at: row_col(row, STMT, "started_at")?,
        due_at: row_col(row, STMT, "due_at")?,
        ended_at: row_col(row, STMT, "ended_at")?,
        ended_xact_id: row_col(row, STMT, "ended_xact_id")?,
        ending_started_at: row_col(row, STMT, "ending_started_at")?,
        deadline: row_col(row, STMT, "deadline")?,
        end_window_ends_at: row_col(row, STMT, "end_window_ends_at")?,
        wake_up_state: row_col(row, STMT, "wake_up_state")?,
        wake_up_generation: row_col(row, STMT, "wake_up_generation")?,
        wake_up_began_at: row_col(row, STMT, "wake_up_began_at")?,
        wake_up_worker_id: row_col(row, STMT, "wake_up_worker_id")?,
        wake_up_crash_count: row_col(row, STMT, "wake_up_crash_count")?,
        wake_up_suspect_count: row_col(row, STMT, "wake_up_suspect_count")?,
        wake_up_placement: row_col(row, STMT, "wake_up_placement")?,
    };
    let raw_key: Option<Vec<u8>> = row_col(row, STMT, "key_text")?;
    let state_change_seq: i32 = row_col(row, STMT, "state_change_seq")?;

    Ok((record, raw_key, raw_outcome, state_change_seq))
}

fn decode_workflow_event_row(row: &Row) -> Result<WorkflowRunEventRecord, WorkflowReadError> {
    const STMT: &str = "workflow_reads_events_by_id";
    let kind_raw: i16 = row_col(row, STMT, "kind")?;
    let kind = WorkflowEventKind::from_db_code(kind_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: STMT,
            reason: format!("unknown workflow event kind {kind_raw}"),
        })
    })?;
    Ok(WorkflowRunEventRecord {
        workflow_run_id: row_col(row, STMT, "workflow_run_id")?,
        seq: row_col(row, STMT, "seq")?,
        at: row_col(row, STMT, "at")?,
        step_seq: row_col(row, STMT, "step_seq")?,
        kind,
        code: row_col(row, STMT, "code")?,
        retention_class_id: row_col(row, STMT, "retention_class_id")?,
        data: row_col(row, STMT, "data")?,
        operator_reason: row_col(row, STMT, "operator_reason")?,
    })
}

fn decode_workflow_list_entry(row: &Row) -> Result<WorkflowListEntry, WorkflowReadError> {
    let form_code: i16 = column(row, &LIST_WORKFLOW_RUNS, "form").map_err(BrokerError::from)?;
    let form = match form_code {
        1 => WorkflowForm::Graph,
        2 => WorkflowForm::DurableFunction,
        other => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: LIST_WORKFLOW_RUNS.name(),
                reason: format!("unknown workflow form code {other}"),
            })
            .into());
        }
    };
    let origin_code: i16 = column(row, &LIST_WORKFLOW_RUNS, "origin").map_err(BrokerError::from)?;
    let origin = WorkflowOrigin::from_db_code(origin_code).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: LIST_WORKFLOW_RUNS.name(),
            reason: format!("unknown workflow origin code {origin_code}"),
        })
    })?;
    let state_raw: i16 = column(row, &LIST_WORKFLOW_RUNS, "state").map_err(BrokerError::from)?;
    let state = WorkflowRunState::from_db_code(state_raw).ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: LIST_WORKFLOW_RUNS.name(),
            reason: format!("unknown workflow state code {state_raw}"),
        })
    })?;
    let build_stage_raw: Option<i16> =
        column(row, &LIST_WORKFLOW_RUNS, "build_stage").map_err(BrokerError::from)?;
    let build_stage = match build_stage_raw {
        None => None,
        Some(c) => Some(GraphBuildStage::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: LIST_WORKFLOW_RUNS.name(),
                reason: format!("unknown build_stage code {c}"),
            })
        })?),
    };
    let run_limit_id: Option<i32> =
        column(row, &LIST_WORKFLOW_RUNS, "run_limit_id").map_err(BrokerError::from)?;
    let wake_up_raw: Option<i16> =
        column(row, &LIST_WORKFLOW_RUNS, "wake_up_queue_state").map_err(BrokerError::from)?;
    let wake_up_state = match wake_up_raw {
        None => None,
        Some(c) => Some(WakeUpQueueState::from_db_code(c).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: LIST_WORKFLOW_RUNS.name(),
                reason: format!("unknown wake_up_queue state {c}"),
            })
        })?),
    };
    let limit_place = compute_limit_place(run_limit_id, state, wake_up_state);

    Ok(WorkflowListEntry {
        workflow_run_id: column(row, &LIST_WORKFLOW_RUNS, "id").map_err(BrokerError::from)?,
        retention_class_id: column(row, &LIST_WORKFLOW_RUNS, "retention_class_id")
            .map_err(BrokerError::from)?,
        workflow_version_id: column(row, &LIST_WORKFLOW_RUNS, "workflow_version_id")
            .map_err(BrokerError::from)?,
        workflow_name: column(row, &LIST_WORKFLOW_RUNS, "workflow_name")
            .map_err(BrokerError::from)?,
        version: column(row, &LIST_WORKFLOW_RUNS, "version").map_err(BrokerError::from)?,
        form,
        origin,
        depth: column(row, &LIST_WORKFLOW_RUNS, "depth").map_err(BrokerError::from)?,
        state,
        state_code: state.state_code(),
        end_kind: state.end_kind(),
        limit_place,
        build_stage,
        started_at: column(row, &LIST_WORKFLOW_RUNS, "started_at").map_err(BrokerError::from)?,
        due_at: column(row, &LIST_WORKFLOW_RUNS, "due_at").map_err(BrokerError::from)?,
        deadline: column(row, &LIST_WORKFLOW_RUNS, "deadline").map_err(BrokerError::from)?,
        ended_at: column(row, &LIST_WORKFLOW_RUNS, "ended_at").map_err(BrokerError::from)?,
    })
}

#[cfg(test)]
mod classify_tests {
    use super::*;

    fn classified(code: &str) -> WorkflowStepOutcomeRead {
        let shape = |cause: String| -> WorkflowReadError {
            panic!("a failed step with the code {code} is a row shape error: {cause}")
        };
        classify_failed_step(&shape, code.to_owned(), None, None, 0)
            .unwrap_or_else(|_| panic!("the code {code} classifies"))
    }

    /// A deadline code is a `DeadlineCause` (no other list holds it): the
    /// step reads `DeadlinePassed` and its end is `DEADLINE_PASSED`, never a
    /// system failure.
    #[test]
    fn every_deadline_cause_classifies_as_a_passed_deadline_and_not_as_a_system_failure() {
        for cause in DeadlineCause::ALL {
            let outcome = classified(cause.as_str());
            assert_eq!(
                outcome,
                WorkflowStepOutcomeRead::DeadlinePassed { cause },
                "{cause:?}"
            );
            assert_eq!(
                step_end_kind(WorkflowStepState::Failed, Some(&outcome)),
                Some(RunEndKind::DeadlinePassed)
            );
        }
    }

    #[test]
    fn every_cancel_cause_classifies_as_a_cancel() {
        for cause in CancelCause::ALL {
            assert_eq!(
                classified(cause.as_str()),
                WorkflowStepOutcomeRead::Cancelled { cause },
                "{cause:?}"
            );
        }
    }

    #[test]
    fn a_built_in_code_of_no_other_list_classifies_as_a_system_failure() {
        assert_eq!(
            classified("TASK_TIMEOUT"),
            WorkflowStepOutcomeRead::SystemFailure {
                code: StepFailureCode::BuiltIn(BuiltInCode::TaskTimeout),
                message: None,
            }
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use chrono::{DateTime, Utc};
    use serde_json::Value;
    use uuid::Uuid;

    use super::*;
    use crate::broker::core_rows::StatementLog;
    use crate::broker::enqueue_task::NoticeDrain;
    use crate::broker::partition_maintenance::ensure_partition_coverage;
    use crate::broker::pools::core_pool_for_test_url;
    use crate::broker::registries::{
        register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
        TEST_SETTLE_SPAN,
    };
    use crate::history::commands::CoverageOptions;
    use crate::history::ddl::runtime_names::period_leaf_name;
    use crate::history::identity::uuid7::MonotonicUuid7Generator;
    use crate::history::periods::aligned_range_for_date;
    use crate::history::reads::TaskListCursor;
    use crate::test_support::partitions::covered_workflow_range;
    use crate::test_support::TestDatabase;
    use crate::workflow_engine::start::{
        prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
    };
    use crate::workflow_engine::start_statement::{
        start_workflow, StartMode, StartWorkflowItemOutcome,
    };
    use perennial_core_model::catalog::{
        GraphBuildStage, LimitPlace, RunEndKind, WakeUpQueueState, WorkflowCommand,
        WorkflowEventKind, WorkflowRunState, WorkflowRunStateCode,
    };
    use perennial_core_model::core::declarations::{
        ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
        RetentionKind, SignalDeclaration, WorkflowDeclaration, WorkflowForm, WorkflowVersionBody,
        WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_STEPS,
    };
    use perennial_core_model::core::task::execution::ExecutionMode;
    use perennial_core_model::core::task::SendOnce;
    use perennial_core_model::core::value_codec::{
        encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    };

    struct ToggleEraseCodec {
        key: u8,
        erased: AtomicBool,
    }

    impl ToggleEraseCodec {
        fn new(key: u8) -> Self {
            Self {
                key,
                erased: AtomicBool::new(false),
            }
        }

        fn erase(&self) {
            self.erased.store(true, Ordering::SeqCst);
        }
    }

    impl ValueCodec for ToggleEraseCodec {
        fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.key).collect()
        }

        fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
            if self.erased.load(Ordering::SeqCst) {
                None
            } else {
                Some(data.iter().map(|b| b ^ self.key).collect())
            }
        }
    }

    struct ReadsFixture {
        db: TestDatabase,
        pool: Arc<perennial_core_db::db::CorePool>,
        period_class_id: i16,
        forever_class_id: i16,
    }

    async fn setup_reads_fixture() -> ReadsFixture {
        let db = crate::test_support::installed_database().await;
        let mut reg_client = crate::test_support::connect(db.url()).await;

        let period_rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        };
        let forever_rc = RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Forever,
        };

        let req = RegistrationRequest {
            worker: WorkerIdentity {
                pid: 6262,
                hostname: "wf-reads-host".to_owned(),
                process_name: "wf-reads-worker".to_owned(),
                capabilities: vec![1],
                death_span: TEST_DEATH_SPAN,
                settle_span: TEST_SETTLE_SPAN,
                claim_lease: TEST_CLAIM_LEASE,
                configuration: crate::broker::registries::StartedConfiguration::NoProfile,
            },
            prefetch_buffer: 0,
            retention_classes: vec![period_rc, forever_rc],
            error_codes: vec![],
            queues: vec![QueueDeclaration {
                name: "default".to_owned(),
                priority: 50,
                permit_limit: None,
                stripe_count: None,
            }],
            run_limits: vec![],
            tasks: vec![],
            workflows: vec![
                WorkflowDeclaration {
                    name: "reads.graph".to_owned(),
                    form: WorkflowForm::Graph,
                    signals: vec![],
                    published_value_names: vec![],
                },
                WorkflowDeclaration {
                    name: "reads.durable".to_owned(),
                    form: WorkflowForm::DurableFunction,
                    signals: vec![SignalDeclaration {
                        name: "done".to_owned(),
                        buffer_limit: 8,
                        match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    }],
                    published_value_names: vec!["progress".to_owned()],
                },
            ],
            workflow_versions: vec![
                WorkflowVersionDeclaration {
                    workflow_name: "reads.graph".to_owned(),
                    body: WorkflowVersionBody::Graph,
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                WorkflowVersionDeclaration {
                    workflow_name: "reads.durable".to_owned(),
                    body: WorkflowVersionBody::DurableFunction {
                        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                        observed_definitions: vec![],
                        sent_definitions: vec![],
                    },
                    version: 1,
                    wake_up_queue: "default".to_owned(),
                    wake_up_priority: 50,
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit: None,
                    run_deadline:
                        perennial_core_model::core::declarations::WorkflowRunDeadline::NoDeadline,
                    run_hooks: vec![],
                    step_definitions: vec![],
                    signals: vec![],
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
            ],
            code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 8_388_608,
                cluster_cap: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 1,
                batches_at_once: 4,
                lock_entries_for_other_apps:
                    perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            },
        };

        let ids = register_worker(&mut reg_client, &req)
            .await
            .expect("register workflow reads fixture");
        let period_class_id = *ids.retention_classes.get(&period_rc).unwrap();
        let forever_class_id = *ids.retention_classes.get(&forever_rc).unwrap();

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("provision workflow partition coverage");

        ReadsFixture {
            db,
            pool,
            period_class_id,
            forever_class_id,
        }
    }

    fn collect_plan_scans_for_relation(node: &Value, relation: &str, out: &mut Vec<String>) {
        if let Some(rel) = node.get("Relation Name").and_then(Value::as_str) {
            if rel == relation {
                if let Some(node_type) = node.get("Node Type").and_then(Value::as_str) {
                    out.push(node_type.to_owned());
                }
            }
        }
        if let Some(plans) = node.get("Plans").and_then(Value::as_array) {
            for child in plans {
                collect_plan_scans_for_relation(child, relation, out);
            }
        }
    }

    #[test]
    fn workflow_list_cursor_round_trips_and_rejects_task_list_cursor() {
        let cursor = WorkflowListCursor {
            workflow_run_id: Uuid::from_u128(0x0195_0000_0000_7000_8000_0000_0000_0001),
            retention_class_id: 2,
        };
        let encoded = cursor.to_text().unwrap();
        assert!(encoded.starts_with("pc_"));
        assert_eq!(WorkflowListCursor::parse(&encoded).unwrap(), cursor);

        let task_cursor = TaskListCursor {
            task_run_id: cursor.workflow_run_id,
            retention_class_id: 1,
        };
        let task_encoded = task_cursor.to_text().unwrap();
        assert_eq!(
            WorkflowListCursor::parse(&task_encoded),
            Err(PageRequestError::CursorOfAnotherList)
        );
    }

    #[tokio::test]
    async fn read_workflow_run_and_events_for_open_and_ended_graph_and_durable_runs() {
        let fx = setup_reads_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        // Start open graph run & open durable run.
        let g_prep = prepare_workflow_start(
            &WorkflowStartItem::new(
                "reads.graph",
                Some(1),
                fx.period_class_id,
                b"{\"g\":1}".to_vec(),
            ),
            &cfg,
        )
        .unwrap();
        let g_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &g_prep,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };

        let d_prep = prepare_workflow_start(
            &WorkflowStartItem::new(
                "reads.durable",
                Some(1),
                fx.period_class_id,
                b"{\"d\":1}".to_vec(),
            ),
            &cfg,
        )
        .unwrap();
        let d_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &d_prep,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };

        // Read open graph run (with no retention_class_hint to exercise multi-class discovery).
        match read_workflow_run(&fx.pool, StatementLog::Off, g_id, None, None)
            .await
            .unwrap()
        {
            WorkflowReadOutcome::Found(detail) => {
                assert_eq!(detail.run.workflow_name, "reads.graph");
                assert_eq!(detail.run.form, WorkflowForm::Graph);
                assert_eq!(detail.run.state, WorkflowRunState::Active);
                assert_eq!(detail.run.state_code, WorkflowRunStateCode::Active);
                assert_eq!(detail.run.build_stage, Some(GraphBuildStage::AwaitingBuild));
                assert_eq!(detail.run.limit_place, LimitPlace::NoRunLimit);
                assert!(!detail
                    .run
                    .allowed_commands
                    .contains(&WorkflowCommand::RequestEnd));
                let live = detail.live_wake_up.expect("open run has wake_up_queue row");
                assert_eq!(live.state, WakeUpQueueState::Waiting);
                assert!(detail.result_or_error.is_none());
            }
            other => panic!("expected Found graph detail, got {other:?}"),
        }

        // End durable run with a plain-framed output payload via perennial_end_workflow_run.
        let out_ctx = CodecContext::new(CodecRole::Output, CodecRoot::workflow_run(d_id));
        let stored_out = encode_stored_bytes(None, br#"{"ok":true}"#, &out_ctx, None).unwrap();
        let end_status: String = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint, NULL, NULL, 0, $3)",
                &[&d_id, &fx.period_class_id, &stored_out],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(end_status, "ENDED");

        match read_workflow_run(
            &fx.pool,
            StatementLog::Off,
            d_id,
            Some(fx.period_class_id),
            None,
        )
        .await
        .unwrap()
        {
            WorkflowReadOutcome::Found(detail) => {
                assert_eq!(detail.run.workflow_name, "reads.durable");
                assert_eq!(detail.run.form, WorkflowForm::DurableFunction);
                assert_eq!(detail.run.state, WorkflowRunState::Completed);
                assert_eq!(detail.run.state_code, WorkflowRunStateCode::Ended);
                assert_eq!(detail.run.end_kind, Some(RunEndKind::Completed));
                assert!(detail.run.allowed_commands.is_empty());
                assert!(detail.live_wake_up.is_none());
                assert_eq!(
                    detail.result_or_error,
                    Some(DecodedValue::Decoded(br#"{"ok":true}"#.to_vec()))
                );
            }
            other => panic!("expected Found completed durable detail, got {other:?}"),
        }

        // Verify leaf-named events read returns event kind 1 code 18 in seq ASC order.
        match read_workflow_run_events(&fx.pool, StatementLog::Off, d_id, Some(fx.period_class_id))
            .await
            .unwrap()
        {
            WorkflowReadOutcome::Found(events) => {
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].kind, WorkflowEventKind::StateChange);
                assert_eq!(events[0].code, Some(18));
            }
            other => panic!("expected Found events, got {other:?}"),
        }

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn force_generic_plan_uses_index_scan_and_zero_seq_scans_on_unanalyzed_empty_workflow_leaves(
    ) {
        let fx = setup_reads_fixture().await;

        // Provision a fresh future empty unanalyzed leaf range (0 rows, never ANALYZEd).
        let future_day = Utc::now() + chrono::TimeDelta::days(10);
        let covered = covered_workflow_range(&fx.pool, fx.period_class_id, future_day).await;
        let (lower_date, _) = aligned_range_for_date(future_day.date_naive(), covered.leaf_days);
        let runs_leaf = period_leaf_name("perennial_workflow_runs", fx.period_class_id, lower_date)
            .unwrap()
            .as_str()
            .to_owned();
        let events_leaf = period_leaf_name(
            "perennial_workflow_run_events",
            fx.period_class_id,
            lower_date,
        )
        .unwrap()
        .as_str()
        .to_owned();

        let steps_leaf = period_leaf_name(
            "perennial_workflow_run_steps",
            fx.period_class_id,
            lower_date,
        )
        .unwrap()
        .as_str()
        .to_owned();

        let mut gen = MonotonicUuid7Generator::new(move || future_day.timestamp_millis(), || 7);
        let sample_id = gen.mint().unwrap();

        let client = crate::test_support::connect(fx.db.url()).await;
        client
            .batch_execute("SET plan_cache_mode = force_generic_plan;")
            .await
            .unwrap();

        let cases = [
            (
                "p_wf_run",
                runs_leaf.as_str(),
                build_workflow_run_by_id_sql(&runs_leaf, &steps_leaf),
            ),
            (
                "p_wf_run_last_steps",
                steps_leaf.as_str(),
                build_workflow_run_by_id_sql(&runs_leaf, &steps_leaf),
            ),
            (
                "p_wf_input",
                runs_leaf.as_str(),
                build_workflow_run_input_by_id_sql(&runs_leaf),
            ),
            (
                "p_wf_events",
                events_leaf.as_str(),
                build_workflow_run_events_by_id_sql(&events_leaf),
            ),
        ];

        for (prep_name, leaf_rel, sql_text) in cases {
            client
                .batch_execute(&format!(
                    "PREPARE {prep_name} (uuid, smallint) AS {sql_text};"
                ))
                .await
                .unwrap();
            let explain_row = client
                .query_one(
                    &format!(
                        "EXPLAIN (FORMAT JSON) EXECUTE {prep_name} ('{}'::uuid, {}::smallint)",
                        sample_id, fx.period_class_id
                    ),
                    &[],
                )
                .await
                .unwrap();
            let explain_json: Value = explain_row.get(0);
            let plan = &explain_json[0]["Plan"];
            let mut scans = Vec::new();
            collect_plan_scans_for_relation(plan, leaf_rel, &mut scans);
            assert!(
                !scans.is_empty(),
                "{prep_name} plan must scan target leaf {leaf_rel}; plan={plan}"
            );
            assert!(
                scans.iter().any(|s| s.contains("Index")),
                "{prep_name} must use Index Scan under force_generic_plan on unanalyzed leaf {leaf_rel}; got {scans:?}\nplan={plan}"
            );
            assert!(
                !scans.iter().any(|s| s == "Seq Scan"),
                "{prep_name} must NEVER Seq Scan unanalyzed leaf {leaf_rel}; got {scans:?}\nplan={plan}"
            );
        }

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn monotonic_absence_classification_for_open_closed_purged_and_dropped_42p01_leaves() {
        let fx = setup_reads_fixture().await;

        let target_day = Utc::now() - chrono::TimeDelta::days(60);
        let covered = covered_workflow_range(&fx.pool, fx.period_class_id, target_day).await;
        let mut gen = MonotonicUuid7Generator::new(move || target_day.timestamp_millis(), || 99);
        let missing_id = gen.mint().unwrap();

        // 1. Open range (state = 1) -> RunNotFoundMayStillCommit.
        assert_eq!(
            read_workflow_run(
                &fx.pool,
                StatementLog::Off,
                missing_id,
                Some(fx.period_class_id),
                None
            )
            .await
            .unwrap(),
            WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunNotFoundMayStillCommit)
        );

        // 2. Closed unpurged range (state = 2, purged_at IS NULL) -> RunNotFound.
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = perennial.perennial_now() WHERE range_id = $1",
                &[&covered.range_id],
            )
            .await
            .unwrap();
        assert_eq!(
            read_workflow_run(
                &fx.pool,
                StatementLog::Off,
                missing_id,
                Some(fx.period_class_id),
                None
            )
            .await
            .unwrap(),
            WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunNotFound)
        );

        // 3. Closed purged range (purged_at IS NOT NULL) -> RunDroppedByRetention.
        fx.db
            .client()
            .execute(
                "UPDATE perennial.perennial_partition_ranges SET purged_at = perennial.perennial_now() WHERE range_id = $1",
                &[&covered.range_id],
            )
            .await
            .unwrap();
        assert_eq!(
            read_workflow_run(
                &fx.pool,
                StatementLog::Off,
                missing_id,
                Some(fx.period_class_id),
                None
            )
            .await
            .unwrap(),
            WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedByRetention)
        );

        // 4. Physically drop the leaf table (SQLSTATE 42P01 inside savepoint!) -> RunDroppedByRetention cleanly.
        let (lower_date, _) = aligned_range_for_date(target_day.date_naive(), covered.leaf_days);
        let runs_leaf = period_leaf_name("perennial_workflow_runs", fx.period_class_id, lower_date)
            .unwrap()
            .as_str()
            .to_owned();
        fx.db
            .client()
            .batch_execute(&format!("DROP TABLE perennial.{runs_leaf};"))
            .await
            .unwrap();

        // Also test multi-class discovery (retention_class_hint = None) so savepoint recovery works across classes!
        assert_eq!(
            read_workflow_run(&fx.pool, StatementLog::Off, missing_id, None, None)
                .await
                .unwrap(),
            WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedByRetention)
        );
        assert_eq!(
            read_workflow_run_input(&fx.pool, StatementLog::Off, missing_id, None, None)
                .await
                .unwrap(),
            WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedByRetention)
        );
        assert_eq!(
            read_workflow_run_events(&fx.pool, StatementLog::Off, missing_id, None)
                .await
                .unwrap(),
            WorkflowReadOutcome::Absent(WorkflowAbsenceReason::RunDroppedByRetention)
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn value_codec_decode_and_value_erased_on_input_and_output() {
        let fx = setup_reads_fixture().await;
        let codec = ToggleEraseCodec::new(0x7f);
        let cfg = PrepareWorkflowStartConfig::default().with_codec(&codec);

        let item = WorkflowStartItem::new(
            "reads.durable",
            Some(1),
            fx.period_class_id,
            br#"{"secret":"abc"}"#.to_vec(),
        );
        let prep = prepare_workflow_start(&item, &cfg).unwrap();
        let wf_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };

        let out_ctx = CodecContext::new(CodecRole::Output, CodecRoot::workflow_run(wf_id));
        let stored_out =
            encode_stored_bytes(Some(&codec), br#"{"result":42}"#, &out_ctx, None).unwrap();
        let _ = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint, NULL, NULL, 0, $3)",
                &[&wf_id, &fx.period_class_id, &stored_out],
            )
            .await
            .unwrap();

        // Active key -> Decoded on both input and output.
        match read_workflow_run_input(
            &fx.pool,
            StatementLog::Off,
            wf_id,
            Some(fx.period_class_id),
            Some(&codec),
        )
        .await
        .unwrap()
        {
            WorkflowReadOutcome::Found(read) => {
                assert_eq!(
                    read.input,
                    DecodedValue::Decoded(br#"{"secret":"abc"}"#.to_vec())
                );
            }
            other => panic!("expected Found decoded input, got {other:?}"),
        }
        match read_workflow_run(
            &fx.pool,
            StatementLog::Off,
            wf_id,
            Some(fx.period_class_id),
            Some(&codec),
        )
        .await
        .unwrap()
        {
            WorkflowReadOutcome::Found(detail) => {
                assert_eq!(
                    detail.result_or_error,
                    Some(DecodedValue::Decoded(br#"{"result":42}"#.to_vec()))
                );
            }
            other => panic!("expected Found decoded output, got {other:?}"),
        }

        // Erase key -> Erased(ValueErased) on both input and output!
        codec.erase();
        match read_workflow_run_input(
            &fx.pool,
            StatementLog::Off,
            wf_id,
            Some(fx.period_class_id),
            Some(&codec),
        )
        .await
        .unwrap()
        {
            WorkflowReadOutcome::Found(read) => {
                assert!(matches!(read.input, DecodedValue::Erased(_)));
            }
            other => panic!("expected Found erased input, got {other:?}"),
        }
        match read_workflow_run(
            &fx.pool,
            StatementLog::Off,
            wf_id,
            Some(fx.period_class_id),
            Some(&codec),
        )
        .await
        .unwrap()
        {
            WorkflowReadOutcome::Found(detail) => {
                assert!(matches!(
                    detail.result_or_error,
                    Some(DecodedValue::Erased(_))
                ));
            }
            other => panic!("expected Found erased output, got {other:?}"),
        }

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn read_workflow_run_for_key_answers_open_kept_forever_and_after_leaf_drop() {
        let fx = setup_reads_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        assert_eq!(
            read_workflow_run_for_key(&fx.pool, StatementLog::Off, "reads.graph", "missing")
                .await
                .unwrap(),
            KeyedWorkflowRunRead::NoKeyRow
        );

        // Start a Once.forever run on a dedicated past leaf so we can physically drop its leaf!
        let old_day = Utc::now() - chrono::TimeDelta::days(90);
        let covered = covered_workflow_range(&fx.pool, fx.period_class_id, old_day).await;
        let mut gen = MonotonicUuid7Generator::new(move || old_day.timestamp_millis(), || 13);
        let mut item = WorkflowStartItem::new(
            "reads.graph",
            Some(1),
            fx.period_class_id,
            b"{\"forever\":true}".to_vec(),
        );
        item.workflow_run_id = Some(gen.mint().unwrap());
        item.once = Some(SendOnce::forever("survives-drop").unwrap());
        let prep = prepare_workflow_start(&item, &cfg).unwrap();
        let wf_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep,
            StartMode::Repeat,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started, got {other:?}"),
        };

        // Open key read.
        assert_eq!(
            read_workflow_run_for_key(&fx.pool, StatementLog::Off, "reads.graph", "survives-drop")
                .await
                .unwrap(),
            KeyedWorkflowRunRead::Found {
                workflow_run_id: wf_id,
                version: Some(1),
                end_kind: None,
                kept_until: None,
                is_forever: true,
            }
        );

        // End run and physically drop its fact partition leaf.
        let _ = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&wf_id, &fx.period_class_id],
            )
            .await
            .unwrap();
        let (lower_date, _) = aligned_range_for_date(old_day.date_naive(), covered.leaf_days);
        let runs_leaf = period_leaf_name("perennial_workflow_runs", fx.period_class_id, lower_date)
            .unwrap()
            .as_str()
            .to_owned();
        fx.db
            .client()
            .batch_execute(&format!("DROP TABLE perennial.{runs_leaf};"))
            .await
            .unwrap();

        // Key read still answers directly from perennial_idempotency_keys even after leaf drop!
        assert_eq!(
            read_workflow_run_for_key(&fx.pool, StatementLog::Off, "reads.graph", "survives-drop")
                .await
                .unwrap(),
            KeyedWorkflowRunRead::Found {
                workflow_run_id: wf_id,
                version: None,
                end_kind: Some(RunEndKind::Completed),
                kept_until: None,
                is_forever: true,
            }
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn list_workflow_runs_keyset_pagination_filters_and_size_bounds() {
        let fx = setup_reads_fixture().await;
        let cfg = PrepareWorkflowStartConfig::default();

        assert!(matches!(
            WorkflowListPageRequest::first(0),
            Err(PageRequestError::SizeOutOfRange { size: 0 })
        ));
        assert!(matches!(
            WorkflowListPageRequest::first(1001),
            Err(PageRequestError::SizeOutOfRange { size: 1001 })
        ));

        let mut all_ids = Vec::new();
        for i in 0..5 {
            let (wf_name, class_id) = if i % 2 == 0 {
                ("reads.graph", fx.period_class_id)
            } else {
                ("reads.durable", fx.forever_class_id)
            };
            let prep = prepare_workflow_start(
                &WorkflowStartItem::new(
                    wf_name,
                    Some(1),
                    class_id,
                    format!(r#"{{"i":{i}}}"#).into_bytes(),
                ),
                &cfg,
            )
            .unwrap();
            let id = match start_workflow(
                &fx.pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep,
                StartMode::Fresh,
            )
            .await
            .unwrap()
            .item
            {
                StartWorkflowItemOutcome::Started {
                    workflow_run_id, ..
                } => workflow_run_id,
                other => panic!("expected Started, got {other:?}"),
            };
            all_ids.push(id);
        }

        // End the first run so we can verify open_only and state filters too.
        let _ = fx
            .db
            .client()
            .query_one(
                "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
                &[&all_ids[0], &fx.period_class_id],
            )
            .await
            .unwrap();

        // Paginate 2 at a time and collect all 5 in descending UUIDv7 order.
        let mut collected = Vec::new();
        let mut cursor_text: Option<String> = None;
        loop {
            let req = match &cursor_text {
                None => WorkflowListPageRequest::first(2).unwrap(),
                Some(text) => {
                    let parsed = WorkflowListCursor::parse(text).unwrap();
                    WorkflowListPageRequest::after(parsed, 2).unwrap()
                }
            };
            let page = list_workflow_runs(&fx.pool, StatementLog::Off, &req)
                .await
                .unwrap();
            for e in &page.entries {
                collected.push(e.workflow_run_id);
            }
            if !page.has_more {
                assert!(page.next_cursor.is_none());
                break;
            }
            let next = page.next_cursor.expect("has_more implies next_cursor");
            cursor_text = Some(next.to_text().unwrap());
        }
        assert_eq!(collected.len(), 5);
        for pair in collected.windows(2) {
            assert!(pair[0] > pair[1], "list must be strictly descending by id");
        }

        // Filter by form = DurableFunction -> 2 entries.
        let dur_req = WorkflowListPageRequest::first(10)
            .unwrap()
            .with_form(WorkflowForm::DurableFunction);
        let dur_page = list_workflow_runs(&fx.pool, StatementLog::Off, &dur_req)
            .await
            .unwrap();
        assert_eq!(dur_page.entries.len(), 2);
        assert!(dur_page
            .entries
            .iter()
            .all(|e| e.form == WorkflowForm::DurableFunction));

        // Filter open_only -> 4 entries.
        let open_req = WorkflowListPageRequest::first(10)
            .unwrap()
            .with_open_only(true);
        let open_page = list_workflow_runs(&fx.pool, StatementLog::Off, &open_req)
            .await
            .unwrap();
        assert_eq!(open_page.entries.len(), 4);

        // Filter state = Completed -> 1 entry (all_ids[0]).
        let comp_req = WorkflowListPageRequest::first(10)
            .unwrap()
            .with_state(WorkflowRunState::Completed);
        let comp_page = list_workflow_runs(&fx.pool, StatementLog::Off, &comp_req)
            .await
            .unwrap();
        assert_eq!(comp_page.entries.len(), 1);
        assert_eq!(comp_page.entries[0].workflow_run_id, all_ids[0]);

        fx.pool.close();
        fx.db.drop().await;
    }

    #[tokio::test]
    async fn read_workflow_step_and_shape_handle_unbuilt_missing_durable_and_built_runs() {
        let fx = setup_reads_fixture().await;
        let mut gen = MonotonicUuid7Generator::new(|| Utc::now().timestamp_millis(), || 42);
        let missing_id = gen.mint().unwrap();

        let graph_item = WorkflowStartItem::new(
            "reads.graph",
            Some(1),
            fx.period_class_id,
            br#"{}"#.to_vec(),
        );
        let dur_item = WorkflowStartItem::new(
            "reads.durable",
            Some(1),
            fx.period_class_id,
            br#"{}"#.to_vec(),
        );

        let cfg = PrepareWorkflowStartConfig::default();
        let pg = prepare_workflow_start(&graph_item, &cfg).unwrap();
        let pd = prepare_workflow_start(&dur_item, &cfg).unwrap();
        let graph_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &pg,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started graph run, got {other:?}"),
        };
        let dur_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &pd,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started durable run, got {other:?}"),
        };

        // Missing run -> Absent(RunNotFoundMayStillCommit or RunNotFound)
        assert!(matches!(
            read_workflow_step(
                &fx.pool,
                StatementLog::Off,
                missing_id,
                &StepSelector::BySeq(1),
                Some(fx.period_class_id),
                None,
            )
            .await
            .unwrap(),
            WorkflowStepReadOutcome::Absent(_)
        ));
        assert!(matches!(
            read_workflow_steps(
                &fx.pool,
                StatementLog::Off,
                missing_id,
                Some(fx.period_class_id),
                None,
            )
            .await
            .unwrap(),
            WorkflowStepsReadOutcome::Absent(_)
        ));
        assert!(matches!(
            read_graph_shape(
                &fx.pool,
                StatementLog::Off,
                missing_id,
                Some(fx.period_class_id)
            )
            .await
            .unwrap(),
            GraphShapeReadOutcome::Absent(_)
        ));

        // Unbuilt graph (build_stage = 2) -> GraphNotBuiltYet for step, steps, and shape!
        assert_eq!(
            read_workflow_step(
                &fx.pool,
                StatementLog::Off,
                graph_id,
                &StepSelector::ByNodeId("a".to_owned()),
                Some(fx.period_class_id),
                None,
            )
            .await
            .unwrap(),
            WorkflowStepReadOutcome::GraphNotBuiltYet
        );
        assert_eq!(
            read_workflow_steps(
                &fx.pool,
                StatementLog::Off,
                graph_id,
                Some(fx.period_class_id),
                None,
            )
            .await
            .unwrap(),
            WorkflowStepsReadOutcome::GraphNotBuiltYet
        );
        assert_eq!(
            read_graph_shape(
                &fx.pool,
                StatementLog::Off,
                graph_id,
                Some(fx.period_class_id)
            )
            .await
            .unwrap(),
            GraphShapeReadOutcome::GraphNotBuiltYet
        );

        // Durable function run: unrecorded seq -> StepNotRecordedYet; ByNodeId -> NodeIdOnDurableFunctionRun; shape -> NotAGraphWorkflow!
        assert_eq!(
            read_workflow_step(
                &fx.pool,
                StatementLog::Off,
                dur_id,
                &StepSelector::BySeq(1),
                Some(fx.period_class_id),
                None,
            )
            .await
            .unwrap(),
            WorkflowStepReadOutcome::StepNotRecordedYet
        );
        assert_eq!(
            read_workflow_step(
                &fx.pool,
                StatementLog::Off,
                dur_id,
                &StepSelector::ByNodeId("a".to_owned()),
                Some(fx.period_class_id),
                None,
            )
            .await
            .unwrap(),
            WorkflowStepReadOutcome::NodeIdOnDurableFunctionRun
        );
        assert_eq!(
            read_graph_shape(
                &fx.pool,
                StatementLog::Off,
                dur_id,
                Some(fx.period_class_id)
            )
            .await
            .unwrap(),
            GraphShapeReadOutcome::NotAGraphWorkflow
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    #[test]
    fn an_ended_limited_workflow_run_has_released_its_place_and_an_unlimited_one_never_had_one() {
        use perennial_core_model::catalog::WorkflowRunState as S;
        assert_eq!(
            compute_limit_place(Some(2), S::Completed, None),
            LimitPlace::PlaceReleased
        );
        assert_eq!(
            compute_limit_place(None, S::Completed, None),
            LimitPlace::NoRunLimit
        );
        assert_eq!(
            compute_limit_place(Some(2), S::Active, None),
            LimitPlace::HoldsPlace
        );
    }

    /// Reading an open workflow run with no end request and no end kind skips
    /// `workflow_reads_hold_leaf` (0 hold-leaf statements instead of 1).
    #[tokio::test]
    async fn read_open_workflow_run_skips_hold_leaf_statement() {
        let fx = setup_reads_fixture().await;
        let dur_item = WorkflowStartItem::new(
            "reads.durable",
            Some(1),
            fx.period_class_id,
            br#"{}"#.to_vec(),
        );
        let cfg = PrepareWorkflowStartConfig::default();
        let pd = prepare_workflow_start(&dur_item, &cfg).unwrap();
        let dur_id = match start_workflow(
            &fx.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &pd,
            StartMode::Fresh,
        )
        .await
        .unwrap()
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started durable run, got {other:?}"),
        };

        let capture = crate::test_support::LogCapture::new();
        let _installed = capture.set_default();
        let outcome = read_workflow_run(
            &fx.pool,
            StatementLog::Info,
            dur_id,
            Some(fx.period_class_id),
            None,
        )
        .await
        .expect("read open workflow run");
        assert!(matches!(outcome, WorkflowReadOutcome::Found(_)));

        let hold_leaf_statements = capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter(|event| event.field("statement") == Some("workflow_reads_hold_leaf"))
            .count();
        assert_eq!(
            hold_leaf_statements, 0,
            "open workflow run with no end request must not call workflow_reads_hold_leaf"
        );

        fx.pool.close();
        fx.db.drop().await;
    }

    /// `read_workflow_steps` batches all signal payload reads into 1 query and
    /// all cancelled task work-end resolutions into 1 query (was 3*N and 2*N+).
    #[tokio::test]
    async fn read_workflow_steps_batches_signal_payloads_and_cancelled_task_causes() {
        use std::time::Duration;

        use crate::history::identity::uuid7::mint_workflow_id;
        use crate::workflow_engine::expected_run::ExpectedWorkflowRun;
        use crate::workflow_engine::graph_runtime::{
            GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
            GraphTaskNodeSpec, GraphTimerTarget,
        };
        use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
        use crate::workflow_engine::port_tests::support::{
            GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
        };
        use crate::workflow_engine::signals::{
            prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest,
            SignalSender, WaitMatchKey,
        };
        use perennial_core_model::core::keys::MatchKeyRule;

        const WF: &str = "wf.steps_batch_reads";
        const SIG: &str = "sig.item";
        let cfg = HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph(WF).with_signal(SIG, 16));
        let mut h = GraphTestHarness::new(cfg).await;
        h.register_builder(WF, 1, |_| {
            let mut nodes = Vec::new();
            let mut end = Vec::new();
            for i in 1..=5 {
                let wait = GraphSignalWaitNodeSpec {
                    signal_name: SIG.to_owned(),
                    match_key_rule: MatchKeyRule::NotTaken,
                    match_key: WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
                    publish_as: None,
                };
                nodes.push(GraphNodeSpec::signal_wait(
                    i,
                    format!("sig{i}"),
                    wait,
                    vec![],
                ));
                end.push(GraphEdge::ended(i));
            }
            for i in 6..=10 {
                nodes.push(GraphNodeSpec::task(
                    i,
                    format!("task{i}"),
                    GraphTaskNodeSpec::new("t.a"),
                    vec![],
                ));
                end.push(GraphEdge::ended(i));
            }
            Ok(GraphBlueprint {
                nodes,
                end: GraphEndRule::all_of(None, end),
            })
        });

        async fn run_wake_up(h: &GraphTestHarness, wf: &str) {
            let begun = h.begin_next_wake_up_of(wf).await;
            let _ = crate::durable::graph_steps::execute_graph_wake_up(
                &h.pool,
                StatementLog::Off,
                None,
                &begun,
                &h.builders,
                h.wake_up_options.clone(),
                None,
            )
            .await
            .expect("graph wake-up");
        }

        let run = h.start_graph(WF, 1, b"{}").await;
        run_wake_up(&h, WF).await;
        for i in 1..=5 {
            let req = SignalSendRequest {
                target: WorkflowRunLocation {
                    workflow_run_id: run,
                    retention_class_id: h.workflow_class_id,
                },
                expected: ExpectedWorkflowRun::named(WF.to_owned()),
                signal_name: SIG.to_owned(),
                payload: format!("{{\"n\":{i}}}").into_bytes(),
                match_key: SignalMatchKey::NoKey,
                dedup: SignalDedup::ByRequestId,
                request_id: mint_workflow_id().expect("request id"),
            };
            let prepared = prepare_signal(req, SignalSender::Caller).expect("prepare signal");
            let _ = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
                .await
                .expect("send signal");
        }
        run_wake_up(&h, WF).await;
        h.command_applies(
            run,
            WorkflowRunCommandAction::Cancel {
                running_steps: EndingTaskPolicy::IncludeRunning,
            },
        )
        .await;
        run_wake_up(&h, WF).await;

        let capture = crate::test_support::LogCapture::new();
        let outcome = {
            let _installed = capture.set_default();
            read_workflow_steps(
                &h.pool,
                StatementLog::Info,
                run,
                Some(h.workflow_class_id),
                None,
            )
            .await
            .expect("read_workflow_steps succeeds")
        };
        let WorkflowStepsReadOutcome::Found(steps) = outcome else {
            panic!("expected Found steps, got {outcome:?}");
        };
        assert_eq!(steps.len(), 10);
        for (idx, step) in steps.iter().enumerate() {
            if idx < 5 {
                let expected = format!("{{\"n\":{}}}", idx + 1).into_bytes();
                assert_eq!(step.state, WorkflowStepState::Succeeded);
                assert!(
                    matches!(
                        &step.outcome,
                        Some(WorkflowStepOutcomeRead::SignalConsumed {
                            payload: Some(DecodedValue::Decoded(bytes)),
                            ..
                        }) if bytes == &expected
                    ),
                    "expected SignalConsumed payload {expected:?}, got {:?}",
                    step.outcome
                );
            } else {
                assert_eq!(step.state, WorkflowStepState::Cancelled);
                assert_eq!(
                    step.outcome,
                    Some(WorkflowStepOutcomeRead::Cancelled {
                        cause: CancelCause::CancelledByWorkflowEnding,
                    })
                );
            }
        }
        let count_stmt = |name: &str| {
            capture
                .events()
                .iter()
                .filter(|event| event.target == "perennial.sql")
                .filter(|event| event.field("statement") == Some(name))
                .count()
        };
        assert_eq!(
            count_stmt("workflow_reads_signal_payloads_batch"),
            1,
            "all 5 signal payloads must be loaded in 1 batched query (was 5)"
        );
        assert_eq!(count_stmt("workflow_reads_signal_payload"), 0);
        assert_eq!(
            count_stmt("workflow_reads_cancelled_task_end_causes"),
            1,
            "all 5 cancelled task causes must be resolved in 1 batched query (was 5+)"
        );
        assert_eq!(count_stmt("end_hooks_read_step_end"), 0);
        assert_eq!(count_stmt("workflow_reads_hold_leaf"), 0);

        h.teardown().await;
    }
}
