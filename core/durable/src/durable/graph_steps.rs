//! 0.9.0 graph wake-up execution engine, first-wake-up build (`build_stage 2 -> 1`),
//! join evaluation, skip propagation, task/sleep/signal-wait/child dispatch,
//! ending drain, graph operator commands, and due-timer wake-up pass.
//!
//! Transaction and lock-order invariants:
//! - Every slice transaction acquires locks strictly in global order:
//!   1. `perennial_workflow_runs_<leaf>` row `FOR UPDATE` (predicate names BOTH
//!      `id` and `retention_class_id`).
//!   2. Workflow run advisory lock `X(R)` (`1213354823`).
//!   3. Shape lock `S(shape_id)` (`1213354824`, stage-2 build only).
//!   4. Run-limit key advisory locks `1213354828` in ascending second-key order
//!      for all task/child dispatches and task cancellations in this slice.
//!   5. In-flight table rows (`perennial_workflow_run_inbox`, `perennial_attempt_queue`,
//!      `perennial_wake_up_queue`, `perennial_workflow_run_open_waits`,
//!      `perennial_workflow_run_ready_steps`).
//! - Terminal workflow ending delegates exclusively to `perennial_end_workflow_run`
//!   in its own fenced commit after `open_steps == 0`.
//! - Cancelling waiting/claimed/parked/limit-waiting step tasks delegates
//!   exclusively to `perennial_end_task_run_batch` (`ended_by = 4`).
//! - Every `INSERT INTO perennial_task_runs`, `perennial_workflow_runs`, and
//!   `perennial_workflow_run_events` writes its matching `perennial_feed_pending`
//!   group atomically in the same SQL statement.
//! - A slice decides the commands to its child runs and holds no lock of a
//!   child. They are delivered after its commit
//!   (`crate::durable::child_cascade`).
//! - The work of a slice has a bound, and a slice that leaves work yields. The
//!   phases of a slice and what each leaves are in the module `slice`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable::child_cascade::{
    deliver_child_cascades, is_pause_of_the_parent, write_change_by_parent_in, ChangeByParent,
    ParentRun,
};
use crate::durable::resolved_signal_event_at;
use crate::durable::step_hooks::hook_detail_target;
use crate::durable::wake_up::{
    rearm_wake_up, suspend_wake_up, yield_wake_up, CleanReleaseOutcome, RearmWakeUpRequest,
    SuspendWakeUpRequest, YieldWakeUpRequest,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Transaction, TypedStatement,
    WorkDeadline,
};
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, DeployCode, EndingTaskPolicy, InvalidCallCode, QuarantineReason,
    WorkflowEventKind, WorkflowOrigin, WorkflowRunState,
};
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_model::core::declarations::{WorkflowForm, WorkflowRunDeadline};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRoot, ValueCodec, ValueCodecError, CODEC_HEADER_PLAIN,
};
use perennial_core_store::broker::claims::{
    is_undefined_table, load_retention_classes_on, retention_leaf_name,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, first_row, one_row, query_in,
    query_unnamed_in, read_on, read_unnamed_on, roll_back, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::owed_notices::NoticePump;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::step_value_home::{
    step_value_joins, HeldStepError, HeldStepValue, StepValueRead, STEP_VALUE_COLUMNS,
};
use perennial_core_store::broker::workflow_reads::{WorkflowRunLocation, WorkflowStepState};
use perennial_core_store::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_plain_null_bytes, encode_step_error_envelope,
    plain_null_stored, NodeInputBinding, StepInputEncoding, UpstreamOutcomeRef,
};
use perennial_core_store::workflow_engine::engine_clock::{
    read_clock_and_stored_value_limit_in, read_engine_time,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    encode_graph_shape, encode_static_inputs, validate_graph_blueprint, ChildAtParentEnd,
    DecodedGraphShape, GraphBlueprint, GraphBuildContext, GraphBuildFailure, GraphBuilderRegistry,
    GraphNodeKind, GraphTaskNodeSpec, GraphValidationProblem, ShapeNodeMeta, DEFAULT_SHAPE_TRIES,
};
use perennial_core_store::workflow_engine::graph_step_definitions::nodes_outside_step_definitions_on;
use perennial_core_store::workflow_engine::hooks::input_text::EndHookInputTextError;
use perennial_core_store::workflow_engine::hooks::model::{DeclaredEndHooks, EndHookList, HookRun};
use perennial_core_store::workflow_engine::hooks::read::shape_node_hooks;
use perennial_core_store::workflow_engine::hooks::resolve::{
    resolve_end_hook_input_text_in, StoredHookInput,
};
use perennial_core_store::workflow_engine::hooks::run_end::{
    end_workflow_run_in, EndLimitLocks, EndingWakeUp, WorkflowRunEnd, WorkflowRunEndWrite,
};
use perennial_core_store::workflow_engine::hooks::target_ids::{
    resolve_end_hook_targets_on, EndHookDeclarationRefusal, HookTargetCache, ResolveEndHooksError,
};
use perennial_core_store::workflow_engine::join_tree::{
    collect_unsatisfied_leaf_steps, evaluate_join_tree, JoinEval,
};
use perennial_core_store::workflow_engine::leaf_answer::{
    end_of_failed_unit, FailedUnit, LeafAnswer,
};
use perennial_core_store::workflow_engine::limit_keying::{RegisteredLimitColumns, TargetRunLimit};
use perennial_core_store::workflow_engine::quarantine;
use perennial_core_store::workflow_engine::quarantine::{
    commit_quarantine, CodePlace, CurrentQuarantine, DetailProblem, LastWriteQuarantine,
    QuarantineDetail, QuarantineWrite, StepCallKind, UnreadableRecord,
};
use perennial_core_store::workflow_engine::run_ending::{
    ending_command_policy, lock_run_state_in, EndingFacts, LockedRunState,
};
use perennial_core_store::workflow_engine::run_events::{
    insert_durable_workflow_event_in, lookup_error_code_id_in, stored_error_code_of,
    DurableWorkflowEvent,
};
use perennial_core_store::workflow_engine::signals::{workflow_run_leaves_in, WaitMatchKey};
use perennial_core_store::workflow_engine::start_statement::broken_run_deadline;
use perennial_core_store::workflow_engine::started_entries::owe_start_notices_on_routes_in;
use perennial_core_store::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    BegunWakeUp, OwedWork, StepsRecorded, WakeUpReleaseOutcome,
};
use perennial_core_store::workflow_engine::value_refusal::ValueRefusal;
use root_dispatch::{upstream_value_role, RootStartContext};

use slice::{build_in, execute_slice_in, BuiltGraph, GraphRunLeaves, SliceAnswer, SliceInput};
use step_outcomes::StepOutcomes;

/// Default maximum new steps started in a single graph wake-up slice (`WAKE_UP_STARTS`).
pub const DEFAULT_WAKE_UP_STARTS: usize = 64;

// ---------------------------------------------------------------------------
// Prepared SQL Statements
// ---------------------------------------------------------------------------

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "graph_steps_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOAD_WORKFLOW_VERSION_META: TypedStatement = TypedStatement::new(
    "graph_steps_load_workflow_version_meta",
    "SELECT \
         wv.workflow_version_id, \
         wf.workflow_id, \
         wf.name AS workflow_name, \
         wv.version, \
         wf.form, \
         wv.wake_up_queue_id, \
         wv.wake_up_priority, \
         wv.execution_mode \
     FROM perennial.perennial_workflow_versions wv \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
     WHERE wv.workflow_version_id = $1",
    &[ParameterType::Int4],
);

static LOAD_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "graph_steps_load_inbox",
    "SELECT seq, kind, step_seq, outcome_kind, signal_seq, command, ending_task_policy, other_run_id, fact_kind \
     FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
     ORDER BY seq ASC",
    &[ParameterType::Uuid],
);

static DELETE_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_inbox",
    "DELETE FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[])",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static DELETE_INBOX_BY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_inbox_by_steps",
    "DELETE FROM perennial.perennial_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND kind = 1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "graph_steps_load_open_waits",
    "SELECT step_seq, kind, due_at \
     FROM perennial.perennial_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

// No row of the key can exist: only the start of a sleep or signal wait step
// writes its open wait, and a step starts once, from ready, under the run row
// lock and the workflow run lock.
static INSERT_OPEN_WAIT: TypedStatement = TypedStatement::new(
    "graph_steps_insert_open_wait",
    "INSERT INTO perennial.perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind) \
     VALUES ($1, $2, $3, $4)",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
    ],
);

static DELETE_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_open_waits",
    "DELETE FROM perennial.perennial_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_load_ready_steps",
    "SELECT step_seq \
     FROM perennial.perennial_workflow_run_ready_steps \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

// The build's ready step rows: no row of the run can exist, as the build is
// the run's first wake-up and only a wake-up of the run writes them.
static INSERT_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_insert_ready_steps",
    "INSERT INTO perennial.perennial_workflow_run_ready_steps (workflow_run_id, step_seq) \
     SELECT $1, u.seq \
     FROM unnest($2::int4[]) AS u(seq) \
     ORDER BY u.seq",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

// A slice's ready step rows: the steps that earlier slices left ready keep
// their rows, so a row of the key can exist.
static UPSERT_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_upsert_ready_steps",
    "INSERT INTO perennial.perennial_workflow_run_ready_steps (workflow_run_id, step_seq) \
     SELECT $1, u.seq \
     FROM unnest($2::int4[]) AS u(seq) \
     ORDER BY u.seq \
     ON CONFLICT (workflow_run_id, step_seq) DO NOTHING",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static DELETE_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_ready_steps",
    "DELETE FROM perennial.perennial_workflow_run_ready_steps \
     WHERE workflow_run_id = $1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_TASK_DISPATCH_META: TypedStatement = TypedStatement::new(
    "graph_steps_load_task_meta",
    "SELECT \
         tn.name, \
         tn.task_name_id, \
         tn.kind, \
         tn.queue_id, \
         tn.execution_mode, \
         tn.options_id, \
         o.options AS task_options, \
         tn.run_limit_id, \
         tn.run_limit_scope, \
         rl.name AS run_limit_name, \
         rl.key_field AS run_limit_key_field, \
         q.priority AS queue_priority \
     FROM perennial.perennial_task_names tn \
     JOIN perennial.perennial_task_options o ON o.options_id = tn.options_id \
     LEFT JOIN perennial.perennial_run_limits rl ON rl.run_limit_id = tn.run_limit_id \
     LEFT JOIN perennial.perennial_queues q ON q.queue_id = tn.queue_id \
     WHERE tn.name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static LOAD_QUEUES_BY_NAME: TypedStatement = TypedStatement::new(
    "graph_steps_load_queues_by_name",
    "SELECT name, queue_id, priority FROM perennial.perennial_queues WHERE name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static LOAD_ATTEMPT_ROUTES: TypedStatement = TypedStatement::new(
    "graph_steps_load_attempt_routes",
    "SELECT queue_id, execution_mode, route_id \
     FROM perennial.perennial_claim_routes \
     WHERE kind = 1 \
       AND (queue_id, execution_mode) IN ( \
           SELECT q, m FROM unnest($1::int2[], $2::int2[]) AS p(q, m) \
       )",
    &[ParameterType::Int2Array, ParameterType::Int2Array],
);

static LOAD_CHILD_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "graph_steps_load_child_workflow_versions",
    "SELECT \
         wf.name AS workflow_name, \
         wv.workflow_version_id, \
         wv.version, \
         wf.form, \
         wv.wake_up_queue_id, \
         wv.wake_up_priority, \
         wv.execution_mode, \
         wv.run_limit_id, \
         wv.run_limit_scope, \
         rl.name AS run_limit_name, \
         rl.key_field AS run_limit_key_field, \
         r.route_id, \
         wv.run_deadline_kind, \
         (EXTRACT(EPOCH FROM wv.run_deadline_length) * 1000000)::int8 AS run_deadline_micros \
     FROM perennial.perennial_workflows wf \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_id = wf.workflow_id \
     JOIN perennial.perennial_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.queue_id = wv.wake_up_queue_id \
      AND r.execution_mode = wv.execution_mode \
     LEFT JOIN perennial.perennial_run_limits rl ON rl.run_limit_id = wv.run_limit_id \
     WHERE wf.name = ANY($1::text[]) \
     ORDER BY wf.name, wv.version DESC",
    &[ParameterType::TextArray],
);

static LOAD_NEWEST_CHILD_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "graph_steps_load_newest_child_workflow_versions",
    "SELECT wf.name AS workflow_name, max(wv.version) AS version \
     FROM perennial.perennial_workflows wf \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_id = wf.workflow_id \
     JOIN perennial.perennial_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.queue_id = wv.wake_up_queue_id \
      AND r.execution_mode = wv.execution_mode \
     WHERE wf.name = ANY($1::text[]) \
     GROUP BY wf.name",
    &[ParameterType::TextArray],
);

static LOAD_SIGNAL_NAMES_FOR_WORKFLOW: TypedStatement = TypedStatement::new(
    "graph_steps_load_signal_names",
    "SELECT signal_name_id, name \
     FROM perennial.perennial_signal_names \
     WHERE workflow_id = $1",
    &[ParameterType::Int4],
);

static LOAD_PUBLISHED_VALUE_NAMES_FOR_WORKFLOW: TypedStatement = TypedStatement::new(
    "graph_steps_load_published_value_names",
    "SELECT value_name_id, name \
     FROM perennial.perennial_value_names \
     WHERE owner_kind = 2 AND workflow_id = $1",
    &[ParameterType::Int4],
);

static LOAD_ERROR_CODES_BY_NAME: TypedStatement = TypedStatement::new(
    "graph_steps_load_error_codes",
    "SELECT code, error_code_id FROM perennial.perennial_error_codes WHERE code = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static OWE_RUN_CHANGE: TypedStatement = TypedStatement::new(
    "graph_steps_owe_run_change",
    "SELECT perennial.perennial_owe_run_change($1)",
    &[ParameterType::Uuid],
);

static PEEK_OPEN_TASK_ATTEMPTS: TypedStatement = TypedStatement::new(
    "graph_steps_peek_open_task_attempts",
    "SELECT task_run_id, state, run_limit_id, limit_key_digest \
     FROM perennial.perennial_attempt_queue \
     WHERE task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

static PARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "graph_steps_park_waiting_step_tasks",
    "UPDATE perennial.perennial_attempt_queue \
     SET state = 4::smallint, \
         parked_at = $2 \
     WHERE workflow_run_id = $1 \
       AND origin = 4 \
       AND state = 1",
    &[ParameterType::Uuid, ParameterType::Timestamptz],
);

static UNPARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "graph_steps_unpark_waiting_step_tasks",
    "UPDATE perennial.perennial_attempt_queue \
     SET state = 1::smallint, \
         parked_at = NULL \
     WHERE workflow_run_id = $1 \
       AND origin = 4 \
       AND state = 4 \
     RETURNING task_run_id, route_id",
    &[ParameterType::Uuid],
);

static EMIT_PUBLISH_CHANGE_NOTICES: TypedStatement = TypedStatement::new(
    "graph_steps_emit_publish_change_notices",
    "INSERT INTO perennial.perennial_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $2, w.value_name_id, 2::smallint, 3::smallint \
     FROM perennial.perennial_run_change_waiters w \
     WHERE w.target_id = $1 \
       AND w.target_kind = 2 \
       AND w.fact_kind = 3 \
       AND w.value_name_id = ANY($3::int4[]) \
     ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4Array,
    ],
);

static CALL_ENTER_WORKFLOW_ENDING: TypedStatement = TypedStatement::new(
    "graph_steps_call_enter_workflow_ending",
    "SELECT perennial.perennial_enter_workflow_ending($1, $2, $3, $4, $5, $6, $7, $8, $9) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Timestamptz,
    ],
);

static CALL_END_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "graph_steps_call_end_workflow_run",
    "SELECT write_status, ended_at \
     FROM perennial.perennial_end_workflow_run($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Bytea,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Bytea,
        ParameterType::Bool,
    ],
);

// ---------------------------------------------------------------------------
// Public Options, Outcomes & Command Types
// ---------------------------------------------------------------------------

/// Configuration for one graph wake-up execution turn.
#[derive(Debug, Clone)]
pub struct GraphWakeUpOptions {
    /// Maximum steps started per wake-up slice (`WAKE_UP_STARTS`, default 64).
    pub max_starts_per_slice: usize,
    /// Maximum retries for `perennial_graph_shapes` lookup + shared lock races.
    pub shape_tries: usize,
    /// The worker's hook target ids for this database, shared by its wake-ups.
    pub hook_targets: Arc<HookTargetCache>,
}

impl Default for GraphWakeUpOptions {
    fn default() -> Self {
        Self {
            max_starts_per_slice: DEFAULT_WAKE_UP_STARTS,
            shape_tries: DEFAULT_SHAPE_TRIES,
            hook_targets: Arc::new(HookTargetCache::new()),
        }
    }
}

/// Disposition returned by [`execute_graph_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphWakeUpOutcome {
    Completed {
        ended_at: DateTime<Utc>,
    },
    Failed {
        ended_at: DateTime<Utc>,
    },
    Cancelled {
        ended_at: DateTime<Utc>,
    },
    Expired {
        ended_at: DateTime<Utc>,
    },
    Suspended,
    ReArmed {
        next_due_at: DateTime<Utc>,
    },
    Yielded,
    Quarantined {
        reason: QuarantineReason,
        quarantine_event_seq: i64,
        quarantined_at: DateTime<Utc>,
    },
    AlreadyEnded {
        state: WorkflowRunState,
    },
    LostClaim,
    /// The release of the wake-up found its entry gone.
    WakeUpAbsent,
    /// The release of the wake-up found the run ended: it deleted the
    /// claimed entry and returned its permits; the end state is not read.
    RunEndedAtRelease,
    RunAbsent,
}

/// What a graph wake-up did: its outcome, and the steps that it recorded, the
/// count that it wrote into its wake-up record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphWakeUpReport {
    pub outcome: GraphWakeUpOutcome,
    pub steps_recorded: i32,
}

impl GraphWakeUpReport {
    /// The report of a wake-up that recorded no step. Pure.
    const fn with_no_step(outcome: GraphWakeUpOutcome) -> Self {
        Self {
            outcome,
            steps_recorded: 0,
        }
    }
}

// ---------------------------------------------------------------------------
// Internal State Snapshots
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WorkflowRunLeafRow {
    id: Uuid,
    root_workflow_run_id: Uuid,
    parent_workflow_run_id: Option<Uuid>,
    workflow_version_id: i32,
    shape_id: Option<i32>,
    open_steps: i32,
    failed_steps: i32,
    next_ended_rank: i32,
    state: i16,
    pause_reason: Option<i16>,
    depth: i16,
    build_stage: Option<i16>,
    origin: i16,
    wake_up_state: i16,
    wake_up_generation: Option<i64>,
    wake_up_worker_id: Option<i32>,
    intended_end: Option<i16>,
    ending_task_policy: Option<i16>,
    /// The cause code of the ending that the run is in.
    ending_cause: Option<i16>,
    result_or_error: Option<Vec<u8>>,
    /// The trace of the run's start; every step of the run copies it.
    trace_id: Option<Uuid>,
    trace_carrier: Option<String>,
}

/// Scalar control columns read before deciding Stage 2 build vs Stage 1 slice.
#[derive(Debug, Clone, Copy)]
struct RunStageProbe {
    state: i16,
    wake_up_state: i16,
    wake_up_generation: Option<i64>,
    wake_up_worker_id: Option<i32>,
    workflow_version_id: i32,
    build_stage: Option<i16>,
    intended_end: Option<i16>,
    ending_task_policy: Option<i16>,
}

impl RunStageProbe {
    fn ending_facts(&self, run_id: Uuid) -> Result<EndingFacts, BrokerError> {
        EndingFacts::of_run(
            PROBE_RUN_STAGE,
            run_id,
            self.state,
            self.intended_end,
            self.ending_task_policy,
        )
        .map_err(BrokerError::from)
    }
}

/// Build-only columns read once on Stage 2 before running the `GraphBuilder`.
#[derive(Debug)]
struct Stage2BuildRow {
    id: Uuid,
    root_workflow_run_id: Uuid,
    parent_workflow_run_id: Option<Uuid>,
    depth: i16,
    origin: i16,
    input: Vec<u8>,
    schedule_name: Option<String>,
    lineage: perennial_core_store::workflow_engine::run_origin::RunLineage,
}

/// Minimal columns read from an ended child run when recording its parent step outcome.
#[derive(Debug)]
struct EndedChildRow {
    id: Uuid,
    state: i16,
    result_or_error: Option<Vec<u8>>,
}

/// The statement that probes control columns before Stage 2 vs Stage 1.
const PROBE_RUN_STAGE: &str = "graph_steps_probe_run_stage_on";
/// The statement that loads Stage 2 build columns (input, origin lineage, schedule name).
const LOAD_STAGE2_BUILD_ROW: &str = "graph_steps_load_build_run_on";
/// The statement that reads a [`WorkflowRunLeafRow`].
const LOAD_RUN_LEAF: &str = "graph_steps_load_run_leaf";
/// The statement that reads state and stored output/error of an ended child run.
const LOAD_ENDED_CHILD_ROW: &str = "graph_steps_load_ended_child_in";
/// The statement that reads every step row of a graph run.
const LOAD_ALL_STEPS: &str = "graph_steps_load_all_steps";

impl WorkflowRunLeafRow {
    /// The end and the task policy of this run in ending (state 4 or 5), as
    /// read or as the slice changed them with the state. Pure.
    ///
    /// Errors: [`BrokerError::RowDecode`] naming the run when the state is no
    /// ending state or a fact is missing (see [`EndingFacts::of_run`]).
    fn ending_facts(&self) -> Result<EndingFacts, BrokerError> {
        EndingFacts::of_run(
            LOAD_RUN_LEAF,
            self.id,
            self.state,
            self.intended_end,
            self.ending_task_policy,
        )
        .map_err(BrokerError::from)
    }
}

#[derive(Debug, Clone)]
pub struct WorkflowVersionMeta {
    workflow_id: i32,
    workflow_name: String,
    version: i16,
    wake_up_priority: i16,
}

#[derive(Debug, Clone)]
struct InboxRow {
    seq: i64,
    kind: i16,
    step_seq: Option<i32>,
    outcome_kind: Option<i16>,
    signal_seq: Option<i64>,
    command: Option<i16>,
    ending_task_policy: Option<i16>,
}

#[derive(Debug, Clone)]
pub struct StepRow {
    step_seq: i32,
    kind: i16,
    state: i16,
    /// The state that the step row has in the leaf; the flush writes the event
    /// of a step change when `state` differs from it, and then sets it to
    /// `state`.
    state_in_leaf: i16,
    task_run_id: Option<Uuid>,
    child_workflow_run_id: Option<Uuid>,
    due_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    ended_at: Option<DateTime<Utc>>,
    ended_rank: Option<i32>,
    input_rank_bound: Option<i32>,
    remaining_dependencies: i16,
    succeeded_dependencies: i16,
    failed_dependencies: i16,
    static_input: StaticInput,
    /// The key of the step's run under a run limit keyed by an input field,
    /// made at the build from the key value that the graph gives for the
    /// node; `None` for a step whose target names another limit or none.
    /// The build writes it with the row; no slice changes it.
    limit_key_digest: Option<Uuid>,
    signal_wait: Option<StepSignalWait>,
    dirty: bool,
}

/// The static input of a node: what the graph gives it beside its bindings. It
/// can hold as many bytes as one stored value may have, so a slice reads it only
/// for the nodes that it starts.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StaticInput {
    /// The slice has not read the column.
    NotRead,
    /// The column; `None` for a node with no static input.
    Held(Option<Vec<u8>>),
}

impl StaticInput {
    /// The static input of step `step_seq`; `None` for a node with none.
    ///
    /// Panics: the column was not read. An input that is not known is never one
    /// that the node does not have.
    fn held(&self, step_seq: i32) -> Option<&[u8]> {
        match self {
            Self::Held(input) => input.as_deref(),
            Self::NotRead => {
                panic!("graph engine: the static input of step {step_seq} is used and was not read")
            }
        }
    }
}

#[derive(Debug, Clone)]
struct TaskDispatchMeta {
    task_name_id: i32,
    kind: i16,
    default_queue: Option<DefaultQueue>,
    execution_mode: Option<i16>,
    options_id: i32,
    /// The total attempts of the registered task, read from its stored
    /// options (the same options that a send reads).
    max_attempts: i16,
    run_limit_id: Option<i32>,
    run_limit_scope: Option<i16>,
    run_limit_name: Option<String>,
    run_limit_key_field: Option<String>,
}

impl TaskDispatchMeta {
    /// The run limit that the task names, read once from its registry
    /// columns. Pure.
    ///
    /// Errors: as [`TargetRunLimit::of_columns`].
    fn run_limit(&self, task_name: &str) -> Result<Option<TargetRunLimit<'_>>, ContractBreach> {
        TargetRunLimit::of_columns(
            &format!("task {task_name:?}"),
            RegisteredLimitColumns {
                run_limit_id: self.run_limit_id,
                scope: self.run_limit_scope,
                name: self.run_limit_name.as_deref(),
                key_field: self.run_limit_key_field.as_deref(),
            },
        )
    }
}

/// The queue that a task is registered on, with the priority of that queue.
#[derive(Debug, Clone, Copy)]
struct DefaultQueue {
    queue_id: i16,
    priority: i16,
}

/// The default queue of a task from its two joined columns. A task with no
/// queue has neither. Pure.
///
/// Errors: one of the two without the other: a queue id with no priority breaks
/// the foreign key.
fn default_queue_of(
    task_name: &str,
    queue_id: Option<i16>,
    priority: Option<i16>,
) -> Result<Option<DefaultQueue>, ContractBreach> {
    match (queue_id, priority) {
        (Some(queue_id), Some(priority)) => Ok(Some(DefaultQueue { queue_id, priority })),
        (None, None) => Ok(None),
        (queue_id, priority) => Err(ContractBreach::impossible(
            format!("task {task_name:?}"),
            format!(
                "it has the queue id {queue_id:?} and the queue priority {priority:?}, which come \
                 together"
            ),
        )),
    }
}

#[derive(Debug, Clone)]
struct ChildVersionDispatchMeta {
    workflow_version_id: i32,
    version: i16,
    form: i16,
    wake_up_priority: i16,
    run_limit_id: Option<i32>,
    run_limit_scope: Option<i16>,
    run_limit_name: Option<String>,
    run_limit_key_field: Option<String>,
    route_id: i32,
    run_deadline: WorkflowRunDeadline,
}

impl ChildVersionDispatchMeta {
    /// The run limit that the version names, read once from its registry
    /// columns. Pure.
    ///
    /// Errors: as [`TargetRunLimit::of_columns`].
    fn run_limit(&self, workflow_name: &str) -> Result<Option<TargetRunLimit<'_>>, ContractBreach> {
        TargetRunLimit::of_columns(
            &format!("version {} of workflow {workflow_name:?}", self.version),
            RegisteredLimitColumns {
                run_limit_id: self.run_limit_id,
                scope: self.run_limit_scope,
                name: self.run_limit_name.as_deref(),
                key_field: self.run_limit_key_field.as_deref(),
            },
        )
    }
}

#[derive(Debug, Default)]
struct RegistryLookup {
    tasks: HashMap<String, TaskDispatchMeta>,
    queues_by_name: HashMap<String, (i16, i16)>,
    attempt_routes: HashMap<(i16, i16), i32>,
    /// Keyed by workflow_name -> versions sorted DESC (index 0 is newest).
    child_versions: HashMap<String, Vec<ChildVersionDispatchMeta>>,
    signal_ids_by_name: HashMap<String, i32>,
    published_ids_by_name: HashMap<String, i32>,
    error_code_ids: HashMap<String, i32>,
}

impl RegistryLookup {
    /// The value name id of `name`, which step `step_seq` of graph run `run`
    /// publishes its output as. Pure.
    ///
    /// Errors: the run's workflow does not declare `name`. The build refuses a
    /// shape with such a node (`PUBLISHED_VALUE_NOT_DECLARED`), and no path
    /// deletes a value name.
    fn declared_value_name_id(
        &self,
        run: Uuid,
        step_seq: i32,
        name: &str,
    ) -> Result<i32, ContractBreach> {
        self.published_ids_by_name
            .get(name)
            .copied()
            .ok_or_else(|| {
                let value = format!(
                    "the published value {name:?} of step {step_seq} of workflow run {run}"
                );
                ContractBreach::row_missing(value, "perennial_value_names")
            })
    }

    fn resolve_child_version(
        &self,
        workflow_name: &str,
        explicit_version: Option<i16>,
    ) -> Option<&ChildVersionDispatchMeta> {
        let versions = self.child_versions.get(workflow_name)?;
        match explicit_version {
            Some(v) => versions.iter().find(|meta| meta.version == v),
            None => versions.first(),
        }
    }

    /// The route and the priority of the task run of the task node `spec`, with the
    /// registry row of its task. Pure.
    ///
    /// Errors: the deployment cause that keeps the step from its start.
    fn resolve_task_route(
        &self,
        spec: &GraphTaskNodeSpec,
    ) -> Result<(i32, i16, &TaskDispatchMeta), DeployCode> {
        let meta = self
            .tasks
            .get(&spec.task_name)
            .ok_or(DeployCode::TaskNotRegistered)?;
        // A database step task has no queue and no mode.
        let (1, Some(queue), Some(mode)) = (meta.kind, meta.default_queue, meta.execution_mode)
        else {
            return Err(DeployCode::TaskNotQueued);
        };
        let (queue_id, queue_priority) = match spec.queue_override.as_deref() {
            Some(name) => *self
                .queues_by_name
                .get(name)
                .ok_or(DeployCode::QueueNotRegistered)?,
            None => (queue.queue_id, queue.priority),
        };
        let route_id = *self
            .attempt_routes
            .get(&(queue_id, mode))
            .ok_or(DeployCode::QueueNotServedForTaskMode)?;
        let priority = spec.priority_override.unwrap_or(queue_priority);
        Ok((route_id, priority, meta))
    }
}

/// One end of a graph run that the engine decided. Its transaction comes after
/// the commit of the slice that decided it.
#[derive(Debug, Clone)]
struct GraphRunEnd {
    end_state: i16,
    result_or_error: Option<Vec<u8>>,
    ending_task_policy: Option<i16>,
    ending_cause: i16,
    steps_recorded: i32,
    decided_for: EndDecidedFor,
}

/// The run that an end was decided for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndDecidedFor {
    /// A run that was active, or not built: its steps or its parent's cancel
    /// decided the end. A command that moves the run to its ending before the
    /// end is written has decided another end, and that one stands.
    OpenRun,
    /// A run in its ending: the end is the one that the ending stored.
    EndingRun,
}

#[derive(Debug, Clone)]
enum PostSliceAction {
    EndRun(GraphRunEnd),
    Yield {
        steps_recorded: i32,
    },
    ReArm {
        next_due_at: DateTime<Utc>,
        owed_work: OwedWork,
        steps_recorded: i32,
    },
    Suspend {
        steps_recorded: i32,
    },
    /// The slice quarantined the run in its own transaction.
    Quarantined {
        reason: QuarantineReason,
        current: CurrentQuarantine,
        steps_recorded: i32,
    },
    AlreadyEnded(WorkflowRunState),
    LostClaim,
    RunAbsent,
}

// ---------------------------------------------------------------------------
// Public Entry Points: `run_graph_wake_up`, `execute_graph_wake_up`
// ---------------------------------------------------------------------------

/// [`run_graph_wake_up`] for a caller that needs the outcome alone.
pub async fn execute_graph_wake_up(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    begun: &BegunWakeUp,
    builders: &GraphBuilderRegistry,
    options: GraphWakeUpOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    // Boxed: the future of a wake-up is large, and a debug build keeps a stack
    // slot for it in this frame.
    let report = Box::pin(run_graph_wake_up(
        pool,
        log,
        codec,
        begun,
        builders,
        options,
        notice_pump,
    ))
    .await?;
    Ok(report.outcome)
}

/// Executes one graph workflow wake-up turn for an already-begun wake-up
/// (`BegunWakeUp` from `begin_wake_up`).
///
/// - If `build_stage == 2`, runs the registered [`GraphBuilder`], validates
///   the blueprint, persists/locks `perennial_graph_shapes`, writes initial
///   steps, dispatches root steps, and freezes `build_stage = 1`.
/// - If `build_stage == 1`, consumes pending inbox items and due open waits,
///   evaluates joins and skip propagation, dispatches ready task/sleep/signal/child
///   steps, drains `ENDING` state, and calls `perennial_end_workflow_run` once
///   `open_steps == 0`.
///
/// A run whose leaf is gone answers [`GraphWakeUpOutcome::RunAbsent`], whichever
/// statement met the missing leaf: after a failure, one read looks for the leaves of the
/// run ([`end_of_failed_unit`]). The connection of the failed statement is back in the pool
/// or closed then.
///
/// Errors: the first failure, when every leaf of the run is there or the read failed.
pub async fn run_graph_wake_up(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    begun: &BegunWakeUp,
    builders: &GraphBuilderRegistry,
    options: GraphWakeUpOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    // Boxed: the future of a wake-up is large, and a debug build keeps a stack
    // slot for it in this frame.
    let ended = Box::pin(build_or_run_slice(
        pool,
        log,
        codec,
        begun,
        builders,
        options,
        notice_pump,
    ))
    .await;
    let error = match ended {
        Ok(report) => return Ok(report),
        Err(error) => error,
    };
    // Boxed: this read runs only after a failure, so its state is no part of the future
    // of each wake-up.
    match Box::pin(end_of_failed_unit(pool, log, error, begun)).await {
        FailedUnit::RunAbsent => Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::RunAbsent,
        )),
        FailedUnit::Failed(error) => Err(error),
    }
}

/// The work of [`run_graph_wake_up`]: the build of the graph with its first slice, or one
/// slice of a built graph, and the release of the wake-up after it.
///
/// Errors: a statement failed, or a stored fact of the run broke its contract. The
/// transaction of the failure is rolled back, or its connection is closed.
async fn build_or_run_slice(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    begun: &BegunWakeUp,
    builders: &GraphBuilderRegistry,
    options: GraphWakeUpOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    if begun.form != WorkflowForm::Graph {
        return Err(BrokerError::ClaimContract(ContractBreach::impossible(
            format!(
                "the graph wake-up of workflow run {}",
                begun.workflow_run_id
            ),
            format!("the run has the form {:?}", begun.form),
        )));
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_WORKFLOW_VERSION_META, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[begun.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&begun.retention_class_id) else {
        return Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::RunAbsent,
        ));
    };

    let run_leaf = retention_leaf_name(
        "perennial_workflow_runs",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let steps_leaf = retention_leaf_name(
        "perennial_workflow_run_steps",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let task_ends_leaf = retention_leaf_name(
        "perennial_task_run_ends",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let outcomes_leaf = retention_leaf_name(
        "perennial_workflow_run_step_outcomes",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let signals_leaf = retention_leaf_name(
        "perennial_workflow_run_signals",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let pub_leaf = retention_leaf_name(
        "perennial_workflow_run_published_values",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;

    // Quick unlocked probe of scalar control columns to decide Stage 2 vs Stage 1
    // without fetching `input`, `result_or_error`, lineage, or schedule name.
    let Some(probe) = load_run_stage_probe_on(
        &mut conn,
        log,
        &run_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        deadline,
    )
    .await?
    else {
        return Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::RunAbsent,
        ));
    };

    if let Some(st) = WorkflowRunState::from_db_code(probe.state) {
        if st.is_terminal() {
            return Ok(GraphWakeUpReport::with_no_step(
                GraphWakeUpOutcome::AlreadyEnded { state: st },
            ));
        }
    }
    if probe.wake_up_state != 2
        || probe.wake_up_generation != Some(begun.claim_generation)
        || probe.wake_up_worker_id != Some(begun.worker_id)
    {
        return Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::LostClaim,
        ));
    }

    let version_meta =
        load_workflow_version_meta_on(&mut conn, log, probe.workflow_version_id, deadline).await?;

    // Determine whether we must build the graph (stage 2 -> 1) first.
    if probe.build_stage == Some(2) {
        // A run that is ending (a cancel or a fail moved it there) or that a parent's
        // cascade cancels is never built: it ends at once.
        let pre_inbox = load_inbox_on(&mut conn, log, begun.workflow_run_id, deadline).await?;
        let cascade_cancel_policy =
            widest_cascade_cancel_policy(begun.workflow_run_id, &pre_inbox)?;
        let unbuilt_end = match (probe.state, cascade_cancel_policy) {
            // The ending event was written when the run entered ending: the run
            // ends with its stored end and policy.
            (4, _) => {
                let ending = probe.ending_facts(begun.workflow_run_id)?;
                Some(GraphRunEnd {
                    end_state: ending.intended_end().to_db_code(),
                    result_or_error: None,
                    ending_task_policy: Some(ending.task_policy().to_db_code()),
                    ending_cause: 18,
                    steps_recorded: 0,
                    decided_for: EndDecidedFor::EndingRun,
                })
            }
            // A parent's cascade cancel ends the unbuilt child cancelled, with the
            // policy that the parent's cancel gave.
            (_, Some(policy)) => Some(GraphRunEnd {
                end_state: WorkflowRunState::Cancelled.to_db_code(),
                result_or_error: None,
                ending_task_policy: Some(policy.to_db_code()),
                ending_cause: 11,
                steps_recorded: 0,
                decided_for: EndDecidedFor::OpenRun,
            }),
            (_, None) => None,
        };
        if let Some(end) = unbuilt_end {
            drop(conn);
            return Box::pin(finish_end_workflow_run(
                pool,
                log,
                begun,
                &run_leaf,
                end,
                notice_pump,
            ))
            .await;
        }

        // Commands before the build: the follow-ups of commands are consumed (nothing
        // was built, so nothing is parked or restored), and a parent's pause or resume
        // is applied. A run that is paused afterwards is not built yet; its inbox is
        // consumed whole, so that no item makes its wake-up entry due again.
        let pre_has_commands = pre_inbox.iter().any(|item| item.kind == 4);
        let paused_with_items = probe.state == 2 && !pre_inbox.is_empty();
        let pre_outcome = if pre_has_commands || paused_with_items {
            let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
            let applied = Box::pin(apply_stage2_commands_in(
                &mut tx, log, &run_leaf, begun, deadline,
            ))
            .await?;
            match applied {
                LeafAnswer::Answered(outcome) => {
                    tx.commit(deadline).await?;
                    outcome
                }
                LeafAnswer::LeafGone => {
                    let _rolled_back: Result<(), BrokerError> = roll_back(tx, deadline).await;
                    return Ok(GraphWakeUpReport::with_no_step(
                        GraphWakeUpOutcome::RunAbsent,
                    ));
                }
            }
        } else if probe.state == 2 {
            Stage2PreOutcome::Paused
        } else {
            Stage2PreOutcome::Continue
        };
        if pre_outcome == Stage2PreOutcome::Paused {
            // The begin of the wake-up already ended a paused run whose deadline or end
            // window was due; a run that is still paused here only suspends.
            drop(conn);
            return Box::pin(finalize_release_action(
                pool,
                log,
                begun,
                &run_leaf,
                PostSliceAction::Suspend { steps_recorded: 0 },
                notice_pump,
            ))
            .await;
        }

        // Run the registered GraphBuilder OUTSIDE any database transaction!
        let Some(builder) = builders.get(&version_meta.workflow_name, version_meta.version) else {
            panic!(
                "the graph engine has no builder for graph '{}' version {}, which the worker \
                 registered: the app gives the worker definitions and the child builders that \
                 differ",
                version_meta.workflow_name, version_meta.version
            );
        };

        let Some(build_row) = load_stage2_build_row_on(
            &mut conn,
            log,
            &run_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            deadline,
        )
        .await?
        else {
            return Ok(GraphWakeUpReport::with_no_step(
                GraphWakeUpOutcome::RunAbsent,
            ));
        };

        let plain_input = match build_input_on(&mut conn, log, codec, &build_row, deadline).await? {
            Ok(plain) => plain,
            Err(refusal) => {
                drop(conn);
                let stopped = stop_build(pool, log, begun, &run_leaf, refusal, notice_pump);
                return Box::pin(stopped).await;
            }
        };

        let Some(origin_code) = WorkflowOrigin::from_db_code(build_row.origin) else {
            return Err(RowDecodeError::Shape {
                statement: LOAD_STAGE2_BUILD_ROW,
                reason: format!(
                    "workflow run {} has origin {}, outside its CHECK (1 to 7)",
                    build_row.id, build_row.origin
                ),
            }
            .into());
        };
        let origin = perennial_core_store::workflow_engine::run_origin::OriginFacts {
            run: build_row.id,
            origin: origin_code,
            schedule_name: build_row.schedule_name.as_deref(),
            parent_workflow_run_id: build_row.parent_workflow_run_id,
            lineage: build_row.lineage,
        }
        .origin()?;
        let root_workflow_run_id = build_row.root_workflow_run_id;
        let root_origin = if root_workflow_run_id == build_row.id {
            origin.clone()
        } else {
            perennial_core_store::workflow_engine::run_origin::load_root_origin_on(
                &mut conn,
                log,
                &run_leaf,
                (root_workflow_run_id, begun.retention_class_id),
                deadline,
            )
            .await?
        };

        let build_ctx = GraphBuildContext {
            workflow_run_id: build_row.id,
            root_workflow_run_id,
            parent_workflow_run_id: build_row.parent_workflow_run_id,
            workflow_name: version_meta.workflow_name.clone(),
            version: version_meta.version,
            origin,
            root_origin,
            depth: build_row.depth,
            plain_input: Some(plain_input),
            stored_input: build_row.input,
        };

        let build_result =
            perennial_core_model::caught_future::caught(builder.build(&build_ctx)).await;
        // The builder is code of the app: it can run up to the time limit of the
        // wake-up. The database work after it is a unit of its own.
        let deadline = pool.worker_parent_work_deadline();
        let blueprint = match build_result {
            Ok(Ok(bp)) => bp,
            Ok(Err(GraphBuildFailure::Raised(user_err))) => {
                drop(conn);
                let detail = QuarantineDetail::code_raised(
                    CodePlace::GraphBuilder,
                    &format!("graph builder failed: {user_err}"),
                );
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
            Ok(Err(GraphBuildFailure::DataRefused(refused))) => {
                drop(conn);
                tracing::error!(
                    workflow_run_id = %begun.workflow_run_id,
                    wake_up_generation = begun.claim_generation,
                    workflow = %version_meta.workflow_name,
                    version = version_meta.version,
                    field_path = refused.field_path(),
                    "the graph builder of a client answered data that the core refuses: {refused}; \
                     the build of the client has a defect, and a deploy fixes it"
                );
                let detail = graph_blueprint_data_refused_detail(&refused);
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
            Ok(Err(GraphBuildFailure::InputUnreadable(unreadable))) => {
                drop(conn);
                let detail = QuarantineDetail::record_unreadable(
                    UnreadableRecord::RunInput,
                    &format!("run {}: {unreadable}", begun.workflow_run_id),
                );
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
            Err(_) => {
                drop(conn);
                let detail = QuarantineDetail::code_raised(
                    CodePlace::GraphBuilder,
                    "graph builder panicked during first-wake-up build",
                );
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
        };

        if let Err(problems) = validate_graph_blueprint(&blueprint) {
            drop(conn);
            let detail = graph_build_refused_detail(&problems);
            return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
        }
        let not_listed = nodes_outside_step_definitions_on(
            &mut conn,
            log,
            probe.workflow_version_id,
            &blueprint,
            deadline,
        )
        .await?;
        if !not_listed.is_empty() {
            drop(conn);
            let detail = graph_build_refused_detail(&not_listed);
            return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
        }

        let pinned_blueprint =
            match pin_child_workflow_versions_on(&mut conn, log, &blueprint, deadline).await? {
                ChildVersionPins::Pinned(pinned) => pinned,
                ChildVersionPins::NotRegistered { step_seq } => {
                    drop(conn);
                    let detail = QuarantineDetail::StepStartDeploymentProblem {
                        step_seq,
                        call: StepCallKind::GraphNode,
                        deploy_code: DeployCode::WorkflowVersionNotRegistered,
                    };
                    return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump))
                        .await;
                }
            };
        let node_hooks = match resolve_graph_node_hooks_on(
            &mut conn,
            &options.hook_targets,
            log,
            &pinned_blueprint,
            deadline,
        )
        .await?
        {
            NodeHooks::Resolved(node_hooks) => node_hooks,
            NodeHooks::Refused { step_seq, refusal } => {
                drop(conn);
                let detail = node_hook_refusal_detail(step_seq, &refusal);
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
            NodeHooks::MaximumReached { step_seq } => {
                drop(conn);
                let detail = QuarantineDetail::StepStartDeploymentProblem {
                    step_seq,
                    call: StepCallKind::GraphNode,
                    deploy_code: DeployCode::EndHookTargetMaximumReached,
                };
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
        };
        let tree_root = CodecRoot::workflow_run(root_workflow_run_id);
        let encoding = StepInputEncoding { codec, tree_root };
        let pinned_blueprint = match encode_static_inputs(pinned_blueprint, encoding) {
            Ok(encoded) => encoded,
            Err(not_encoded) => {
                drop(conn);
                let refusal = not_encoded.refusal();
                let stopped = stop_build(pool, log, begun, &run_leaf, refusal, notice_pump);
                return Box::pin(stopped).await;
            }
        };
        let encoded_shape = encode_graph_shape(&pinned_blueprint, &node_hooks)?;
        let signal_items: Vec<i64> = pre_inbox
            .iter()
            .filter(|item| item.kind == 2)
            .map(|item| item.seq)
            .collect();

        // Commit Stage 2 -> 1 build + root dispatch in one fenced transaction.
        let (post_action, child_cascades, emitted_notices) = {
            let mut tx = conn
                .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
                .await?;
            tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
            // Boxed: the future of the build is large, and a debug build keeps a
            // stack slot for it in this frame.
            match Box::pin(commit_stage2_build_and_dispatch_in(
                &mut tx,
                log,
                &run_leaf,
                &steps_leaf,
                &task_ends_leaf,
                &outcomes_leaf,
                &signals_leaf,
                &pub_leaf,
                begun,
                &version_meta,
                &pinned_blueprint,
                &encoded_shape,
                &signal_items,
                options,
                codec,
                deadline,
            ))
            .await
            {
                Ok(LeafAnswer::Answered(res)) => {
                    tx.commit(deadline).await?;
                    crash_site(CrashPoint::AfterFrontierCommit);
                    res
                }
                // The build found a leaf of the run gone: nothing of it is written.
                Ok(LeafAnswer::LeafGone) => {
                    let _rolled_back: Result<(), BrokerError> = roll_back(tx, deadline).await;
                    return Ok(GraphWakeUpReport::with_no_step(
                        GraphWakeUpOutcome::RunAbsent,
                    ));
                }
                Err(err) => {
                    let _ = roll_back(tx, deadline).await;
                    return Err(err);
                }
            }
        };

        if !child_cascades.is_empty() {
            Box::pin(deliver_child_cascades(
                pool,
                &mut conn,
                log,
                parent_run_of(begun, &run_leaf),
                &child_cascades,
            ))
            .await?;
        }
        drop(conn);

        if emitted_notices {
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
        }

        return Box::pin(finalize_release_action(
            pool,
            log,
            begun,
            &run_leaf,
            post_action,
            notice_pump,
        ))
        .await;
    }

    // Stage 1: graph is already built & immutable. Execute one wake-up slice transaction.
    let (post_action, child_cascades, emitted_notices) = {
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
        // Boxed: the future of the slice is large, and a debug build keeps a
        // stack slot for it in this frame.
        match Box::pin(execute_stage1_slice_in(
            &mut tx,
            log,
            &run_leaf,
            &steps_leaf,
            &task_ends_leaf,
            &outcomes_leaf,
            &signals_leaf,
            &pub_leaf,
            begun,
            &version_meta,
            options,
            codec,
            deadline,
        ))
        .await
        {
            Ok(LeafAnswer::Answered(res)) => {
                tx.commit(deadline).await?;
                crash_site(CrashPoint::AfterFrontierCommit);
                res
            }
            // The slice found a leaf of the run gone: nothing of it is written.
            Ok(LeafAnswer::LeafGone) => {
                let _rolled_back: Result<(), BrokerError> = roll_back(tx, deadline).await;
                return Ok(GraphWakeUpReport::with_no_step(
                    GraphWakeUpOutcome::RunAbsent,
                ));
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(err);
            }
        }
    };

    if !child_cascades.is_empty() {
        Box::pin(deliver_child_cascades(
            pool,
            &mut conn,
            log,
            parent_run_of(begun, &run_leaf),
            &child_cascades,
        ))
        .await?;
    }
    drop(conn);

    if emitted_notices {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    Box::pin(finalize_release_action(
        pool,
        log,
        begun,
        &run_leaf,
        post_action,
        notice_pump,
    ))
    .await
}

/// The run of the wake-up `begun` as the parent of its child runs. Pure.
const fn parent_run_of<'a>(begun: &BegunWakeUp, run_leaf: &'a str) -> ParentRun<'a> {
    ParentRun {
        run: WorkflowRunLocation {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        },
        run_leaf,
    }
}

// ---------------------------------------------------------------------------
// Stage 2 Build & Stage 1 Slice Transactions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage2PreOutcome {
    Paused,
    Continue,
}

/// Applies the commands in the inbox of a run whose graph is not built, in `tx`: it
/// deletes their items and writes a pause or a resume of the parent. It does not
/// commit. [`LeafAnswer::LeafGone`]: the leaf of the run is gone, and nothing is
/// written.
///
/// Errors: a statement failed, or a row does not decode.
async fn apply_stage2_commands_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    begun: &BegunWakeUp,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Stage2PreOutcome>, BrokerError> {
    let run = match load_run_row_in(
        tx,
        log,
        run_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        true,
        deadline,
    )
    .await?
    {
        LeafAnswer::Answered(RunRowProbe::Found(r)) => r,
        LeafAnswer::Answered(RunRowProbe::Absent) => {
            return Ok(LeafAnswer::Answered(Stage2PreOutcome::Continue))
        }
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let _ = query_in(
        tx,
        log,
        &LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&begun.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;

    if run.wake_up_state != 2 || run.wake_up_generation != Some(begun.claim_generation) {
        return Ok(LeafAnswer::Answered(Stage2PreOutcome::Continue));
    }
    let inbox = load_inbox_in(tx, log, begun.workflow_run_id, deadline).await?;
    // Commands 1, 2 and 4 are follow-ups of a state that a command already set;
    // commands 8 and 7 are a parent's pause and resume, applied here.
    let mut state = run.state;
    let mut paused_by_the_parent = is_pause_of_the_parent(run.pause_reason);
    let mut consumed = Vec::new();
    for item in &inbox {
        if item.kind != 4 {
            continue;
        }
        match item.command {
            Some(1) | Some(2) | Some(4) => consumed.push(item.seq),
            Some(8) => {
                consumed.push(item.seq);
                if state == 1 {
                    state = 2;
                    paused_by_the_parent = true;
                }
            }
            Some(7) => {
                consumed.push(item.seq);
                if state == 2 && paused_by_the_parent {
                    state = 1;
                }
            }
            _ => {}
        }
    }
    if state == 2 {
        // The item of a signal (kind 2) only wakes the run. The signal itself is in the
        // buffer of the run, where the build finds it.
        consumed.extend(
            inbox
                .iter()
                .filter(|item| item.kind == 2)
                .map(|item| item.seq),
        );
    }
    if !consumed.is_empty() {
        let _deleted_rows = execute_in(
            tx,
            log,
            &DELETE_INBOX_ITEMS
                .bind()
                .value(&begun.workflow_run_id)
                .value(&consumed)
                .finish(),
            deadline,
        )
        .await?;
    }
    if state != run.state {
        let (db_now, _) = read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
        let change = if state == 2 {
            ChangeByParent::Pause
        } else {
            ChangeByParent::Resume
        };
        let run = parent_run_of(begun, run_leaf).run;
        Box::pin(write_change_by_parent_in(
            tx,
            log,
            (run_leaf, run),
            change,
            db_now,
            deadline,
        ))
        .await?;
    }
    Ok(LeafAnswer::Answered(if state == 2 {
        Stage2PreOutcome::Paused
    } else {
        Stage2PreOutcome::Continue
    }))
}

/// The build of a graph run in `tx`: see [`slice::build_in`].
#[allow(clippy::too_many_arguments)]
async fn commit_stage2_build_and_dispatch_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    task_ends_leaf: &str,
    outcomes_leaf: &str,
    signals_leaf: &str,
    pub_leaf: &str,
    begun: &BegunWakeUp,
    version_meta: &WorkflowVersionMeta,
    blueprint: &GraphBlueprint,
    encoded_shape: &perennial_core_store::workflow_engine::graph_runtime::EncodedGraphShape,
    signal_items: &[i64],
    options: GraphWakeUpOptions,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<SliceAnswer>, BrokerError> {
    let input = SliceInput {
        log,
        deadline,
        codec,
        begun,
        leaves: GraphRunLeaves {
            task_ends: task_ends_leaf,
            runs: run_leaf,
            steps: steps_leaf,
            outcomes: outcomes_leaf,
            signals: signals_leaf,
            published_values: pub_leaf,
        },
        version: version_meta,
        options: &options,
    };
    let graph = BuiltGraph {
        blueprint,
        shape: encoded_shape,
        signal_items,
    };
    Box::pin(build_in(tx, &input, graph)).await
}

/// One slice of a built graph run in `tx`: see [`slice::execute_slice_in`].
#[allow(clippy::too_many_arguments)]
async fn execute_stage1_slice_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    task_ends_leaf: &str,
    outcomes_leaf: &str,
    signals_leaf: &str,
    pub_leaf: &str,
    begun: &BegunWakeUp,
    version_meta: &WorkflowVersionMeta,
    options: GraphWakeUpOptions,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<SliceAnswer>, BrokerError> {
    let input = SliceInput {
        log,
        deadline,
        codec,
        begun,
        leaves: GraphRunLeaves {
            task_ends: task_ends_leaf,
            runs: run_leaf,
            steps: steps_leaf,
            outcomes: outcomes_leaf,
            signals: signals_leaf,
            published_values: pub_leaf,
        },
        version: version_meta,
        options: &options,
    };
    Box::pin(execute_slice_in(tx, &input)).await
}

/// Unparks the parked step tasks of `workflow_run_id` (`state 4 -> 1`) and
/// owes one notice on each distinct route of the unparked entries. Gives
/// whether any entry was unparked. Writes in `tx`; it does not commit.
async fn unpark_step_tasks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let unparked = query_in(
        tx,
        log,
        &UNPARK_WAITING_STEP_TASKS
            .bind()
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let mut routes: Vec<i32> = Vec::with_capacity(unparked.len());
    for urow in &unparked {
        routes.push(column(urow, &UNPARK_WAITING_STEP_TASKS, "route_id")?);
    }
    owe_start_notices_on_routes_in(tx, log, &routes, deadline).await?;
    Ok(!routes.is_empty())
}

/// The steps whose end starts their end hooks: the task steps and the child
/// steps that have not ended.
fn steps_that_can_end(steps: &BTreeMap<i32, StepRow>) -> BTreeSet<i32> {
    steps
        .values()
        .filter(|step| matches!(step.kind, 1 | 4) && step.state < 4)
        .map(|step| step.step_seq)
        .collect()
}

/// The steps of `not_ended` that ended and whose end hooks start: a failed step
/// (5), also when its start was refused (a full run limit, a passed deadline, a
/// refused input) and it has no run; and a step that succeeded (4), was cancelled
/// (7) or was released (8) with a task run or a child run. A step that was
/// skipped, or that the end of its run cancelled before its start, had no start
/// to refuse.
fn steps_ended_since(not_ended: &BTreeSet<i32>, steps: &BTreeMap<i32, StepRow>) -> Vec<i32> {
    not_ended
        .iter()
        .copied()
        .filter(|seq| {
            steps.get(seq).is_some_and(|step| {
                let has_a_run = step.task_run_id.is_some() || step.child_workflow_run_id.is_some();
                step.state == 5 || (matches!(step.state, 4 | 7 | 8) && has_a_run)
            })
        })
        .collect()
}

/// The blueprint with the newest registered version written into every child
/// node that named none.
enum ChildVersionPins {
    Pinned(GraphBlueprint),
    /// A child workflow that names no version has no registered version: the
    /// node that quarantines the build.
    NotRegistered {
        step_seq: i32,
    },
}

/// The blueprint with the newest registered version pinned into every child
/// node that names none, read in one statement on the build's connection so
/// that the shape, its keys and its dispatch all use the same version.
async fn pin_child_workflow_versions_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    blueprint: &GraphBlueprint,
    deadline: WorkDeadline,
) -> Result<ChildVersionPins, BrokerError> {
    let names: BTreeSet<String> = blueprint
        .nodes
        .iter()
        .filter_map(|node| match &node.kind {
            GraphNodeKind::ChildWorkflow(spec) if spec.version.is_none() => {
                Some(spec.workflow_name.clone())
            }
            GraphNodeKind::Task(_)
            | GraphNodeKind::ChildWorkflow(_)
            | GraphNodeKind::Sleep(_)
            | GraphNodeKind::SignalWait(_)
            | GraphNodeKind::Join => None,
        })
        .collect();
    let mut pinned = blueprint.clone();
    if names.is_empty() {
        return Ok(ChildVersionPins::Pinned(pinned));
    }
    let name_list: Vec<String> = names.into_iter().collect();
    let rows = read_on(
        conn,
        log,
        &LOAD_NEWEST_CHILD_WORKFLOW_VERSIONS
            .bind()
            .value(&name_list)
            .finish(),
        deadline,
    )
    .await?;
    let mut newest: HashMap<String, i16> = HashMap::with_capacity(rows.len());
    for row in &rows {
        let name: String = column(row, &LOAD_NEWEST_CHILD_WORKFLOW_VERSIONS, "workflow_name")?;
        let version: i16 = column(row, &LOAD_NEWEST_CHILD_WORKFLOW_VERSIONS, "version")?;
        let _ = newest.insert(name, version);
    }
    for node in &mut pinned.nodes {
        if let GraphNodeKind::ChildWorkflow(spec) = &mut node.kind {
            if spec.version.is_some() {
                continue;
            }
            let Some(&version) = newest.get(&spec.workflow_name) else {
                return Ok(ChildVersionPins::NotRegistered {
                    step_seq: node.step_seq,
                });
            };
            spec.version = Some(version);
        }
    }
    Ok(ChildVersionPins::Pinned(pinned))
}

/// The registered hook lists of the nodes of a built graph, or the first
/// node whose hooks cannot be written.
enum NodeHooks {
    Resolved(BTreeMap<i32, DeclaredEndHooks>),
    Refused {
        step_seq: i32,
        refusal: EndHookDeclarationRefusal,
    },
    /// The node's new targets would pass the maximum of target rows.
    MaximumReached {
        step_seq: i32,
    },
}

/// The registered ids of the end hooks of each node of `blueprint`, written
/// as target rows on first use, on `conn` (in no transaction), before the
/// transaction that builds the graph.
async fn resolve_graph_node_hooks_on(
    conn: &mut PooledConnection,
    cache: &HookTargetCache,
    log: StatementLog,
    blueprint: &GraphBlueprint,
    deadline: WorkDeadline,
) -> Result<NodeHooks, BrokerError> {
    let mut resolved = BTreeMap::new();
    for node in &blueprint.nodes {
        let declared = node.kind.end_hooks();
        if declared.is_empty() {
            continue;
        }
        match resolve_end_hook_targets_on(conn, cache, log, declared, deadline).await {
            Ok(hooks) => {
                let _replaced = resolved.insert(node.step_seq, hooks);
            }
            Err(ResolveEndHooksError::Refused(refusal)) => {
                return Ok(NodeHooks::Refused {
                    step_seq: node.step_seq,
                    refusal,
                });
            }
            Err(ResolveEndHooksError::MaximumReached(_)) => {
                return Ok(NodeHooks::MaximumReached {
                    step_seq: node.step_seq,
                });
            }
            Err(ResolveEndHooksError::Database(cause)) => return Err(cause),
        }
    }
    Ok(NodeHooks::Resolved(resolved))
}

/// The quarantine detail of a node whose hooks cannot be written: a target
/// that is not registered, or a graph whose hook declaration is invalid. Pure.
fn node_hook_refusal_detail(
    step_seq: i32,
    refusal: &EndHookDeclarationRefusal,
) -> QuarantineDetail {
    match refusal {
        EndHookDeclarationRefusal::TargetNotRegistered { target, .. } => {
            QuarantineDetail::EndHookTargetNotInDefinitions {
                step_seq,
                target: hook_detail_target(target),
            }
        }
        EndHookDeclarationRefusal::TooManyHooks { .. }
        | EndHookDeclarationRefusal::InvalidDeadline { .. }
        | EndHookDeclarationRefusal::TaskTargetNotQueued { .. }
        | EndHookDeclarationRefusal::TargetRunLimitKeyedByInputField { .. } => {
            graph_build_refused_detail(&[GraphValidationProblem::InvalidEndHooks {
                step_seq,
                refusal: refusal.clone(),
            }])
        }
    }
}

/// The detail of a graph build whose answered data the parse refused: one
/// problem, with the field path in its text. Pure.
fn graph_blueprint_data_refused_detail(
    refused: &perennial_core_store::workflow_engine::graph_blueprint_data::GraphBlueprintDataRefused,
) -> QuarantineDetail {
    QuarantineDetail::graph_build_refused(std::iter::once(DetailProblem::new(
        GRAPH_BLUEPRINT_DATA_REFUSED_CODE,
        &refused.to_string(),
    )))
}

/// The problem code of graph blueprint data that the parse refused.
const GRAPH_BLUEPRINT_DATA_REFUSED_CODE: &str = "GRAPH_BLUEPRINT_DATA_REFUSED";

/// The detail of a refused graph build: each problem with its code and its
/// text. Pure.
fn graph_build_refused_detail(problems: &[GraphValidationProblem]) -> QuarantineDetail {
    QuarantineDetail::graph_build_refused(
        problems
            .iter()
            .map(|problem| DetailProblem::new(problem.code(), &problem.to_string())),
    )
}

/// The run deadline of a child version row of `LOAD_CHILD_WORKFLOW_VERSIONS`.
/// Pure.
///
/// Errors: a column that does not decode; a kind and a length that do not fit
/// ([`BrokerError::ReadContract`]).
fn child_run_deadline(
    row: &perennial_core_db::db::Row,
) -> Result<WorkflowRunDeadline, BrokerError> {
    let version_id: i32 = column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "workflow_version_id")?;
    let kind: i16 = column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_deadline_kind")?;
    let micros: Option<i64> = column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_deadline_micros")?;
    let deadline = WorkflowRunDeadline::from_stored(kind, micros)
        .map_err(|cause| broken_run_deadline(version_id, cause))?;
    Ok(deadline)
}

/// The deadline of a new child's first wake-up entry: the resolved run deadline
/// in state 6 (it waits for a limit place), none in state 1.
pub(crate) fn child_entry_deadline(
    entry_state: i16,
    run_deadline: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match entry_state {
        6 => run_deadline,
        _ => None,
    }
}

/// The hook lists of `open` from the shape's nodes (steps with no hook are
/// left out). Pure.
///
/// Errors: a stored step that the shape does not have, or a stored list that is
/// no hook list.
fn graph_step_hook_lists(
    shape: &DecodedGraphShape,
    open: &BTreeSet<i32>,
) -> Result<BTreeMap<i32, EndHookList>, ContractBreach> {
    let mut lists = BTreeMap::new();
    for seq in open {
        let node = shape.node(*seq).ok_or_else(|| {
            let step = format!("graph step {seq}");
            ContractBreach::fact_missing(step, "node in the shape that wrote it")
        })?;
        match shape_node_hooks(*seq, &node.hook_target_ids)? {
            DeclaredEndHooks::NoHooks => {}
            DeclaredEndHooks::Listed(list) => {
                let _replaced = lists.insert(*seq, list);
            }
        }
    }
    Ok(lists)
}

// ---------------------------------------------------------------------------
// Task Step & Child Workflow Step Dispatch
// ---------------------------------------------------------------------------

enum DispatchStepResult {
    Started,
    /// A limited root is validated and queued for the pass's batched run-limit
    /// arrival statement.
    PendingArrival,
    FailedImmediately,
    /// The step stays ready: its start learned a limit key that this slice did
    /// not lock. The next slice locks the key first and starts the step.
    StaysReady,
    /// The step stays ready: a value of its start is refused.
    Refused(ValueRefusal),
    /// A leaf of the run that the start needs is gone, and the transaction is aborted:
    /// nothing of the slice is written.
    LeafGone,
}

impl DispatchStepResult {
    /// The answer of a start that [`record_immediate_step_failure_in`] failed, or found
    /// with no leaf of the outcomes. Pure.
    fn of_immediate_failure(failed: LeafAnswer<()>) -> Self {
        match failed {
            LeafAnswer::Answered(()) => Self::FailedImmediately,
            LeafAnswer::LeafGone => Self::LeafGone,
        }
    }

    /// The start of a step that quarantines its run with `detail`. Pure.
    const fn quarantine(detail: QuarantineDetail) -> Self {
        Self::Refused(ValueRefusal::Quarantine(detail))
    }
}

// ---------------------------------------------------------------------------
// End-Join Evaluation & Failure Envelope Construction
// ---------------------------------------------------------------------------

fn evaluate_end_join(shape: &DecodedGraphShape, steps: &BTreeMap<i32, StepRow>) -> JoinEval {
    evaluate_join_tree(&shape.policy.completes_when, &|seq| {
        steps.get(&seq).map(|s| s.state)
    })
}

/// The end join leaf members inside unsatisfied branches that did not hold, as
/// node ids: the members that ended without counting for the join in the order
/// of their ends, then the members that had not ended, in node order. Pure.
fn end_join_not_completed(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
) -> Vec<String> {
    let mut unsatisfied = BTreeSet::new();
    collect_unsatisfied_leaf_steps(
        &shape.policy.completes_when,
        &|seq| steps.get(&seq).map(|s| s.state),
        &mut unsatisfied,
    );
    let mut ended: Vec<(i32, i32, &str)> = Vec::new();
    let mut open: Vec<(i32, &str)> = Vec::new();
    for step_seq in unsatisfied {
        let Some(node) = shape.node(step_seq) else {
            continue;
        };
        let Some(step) = steps.get(&step_seq) else {
            open.push((step_seq, node.node_id.as_str()));
            continue;
        };
        match step.ended_rank {
            Some(rank) if step.state >= 4 => {
                ended.push((rank, step_seq, node.node_id.as_str()));
            }
            Some(_) | None => open.push((step_seq, node.node_id.as_str())),
        }
    }
    ended.sort_unstable();
    open.sort_unstable();
    ended
        .into_iter()
        .map(|(_, _, node_id)| node_id.to_owned())
        .chain(open.into_iter().map(|(_, node_id)| node_id.to_owned()))
        .collect()
}

/// The outcomes of the steps that `bindings` name, for the input of one node,
/// borrowing stored bytes and node ids directly without cloning.
/// `outcomes` holds the stored outcome of each of them that has ended.
fn build_upstream_outcome_map<'a>(
    shape: &'a DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &'a StepOutcomes,
    signal_payloads: &'a HashMap<i32, Vec<u8>>,
    cancelled_causes: &HashMap<i32, CancelCause>,
    rank_bound: i32,
    bindings: &[NodeInputBinding],
) -> Result<HashMap<i32, UpstreamOutcomeRef<'a>>, QuarantineDetail> {
    let bound: BTreeSet<i32> = bindings
        .iter()
        .flat_map(NodeInputBinding::source_step_seqs)
        .collect();
    let mut map = HashMap::with_capacity(bound.len());
    for node in bound.iter().filter_map(|step_seq| shape.node(*step_seq)) {
        let Some(step) = steps.get(&node.step_seq) else {
            continue;
        };
        let visible_ended = step.state >= 4 && step.ended_rank.is_some_and(|r| r < rank_bound);
        let val = if !visible_ended {
            UpstreamOutcomeRef::NotEnded {
                node_id: node.node_id.as_str(),
                step_seq: node.step_seq,
            }
        } else {
            match step.state {
                4 => {
                    let stored: Option<&'a [u8]> = match outcomes.of_step(node.step_seq) {
                        Some(HeldStepValue::Succeeded(result)) => Some(result.as_slice()),
                        Some(HeldStepValue::TookSignal { .. }) => {
                            signal_payloads.get(&node.step_seq).map(Vec::as_slice)
                        }
                        Some(HeldStepValue::Failed(_)) | None => None,
                    };
                    UpstreamOutcomeRef::Succeeded {
                        stored_value: succeeded_node_value(node, stored)?,
                        role: upstream_value_role(shape, node.step_seq),
                    }
                }
                5 => {
                    // Every writer of a failed step stores its error.
                    let Some(HeldStepValue::Failed(error)) = outcomes.of_step(node.step_seq) else {
                        return Err(QuarantineDetail::record_unreadable(
                            UnreadableRecord::StepOutcome,
                            &format!(
                                "failed step {} ({}) has no stored error",
                                node.step_seq, node.node_id
                            ),
                        ));
                    };
                    UpstreamOutcomeRef::Failed {
                        error,
                        ended_at: step.ended_at,
                        cancel_cause: CancelCause::from_str_code(&error.code),
                        deadline_cause: perennial_core_model::catalog::DeadlineCause::from_str_code(
                            &error.code,
                        ),
                    }
                }
                6 => UpstreamOutcomeRef::Skipped {
                    node_id: node.node_id.as_str(),
                    step_seq: node.step_seq,
                },
                7 => UpstreamOutcomeRef::Cancelled {
                    node_id: node.node_id.as_str(),
                    step_seq: node.step_seq,
                    ended_at: step.ended_at,
                    cancel_cause: cancelled_causes.get(&node.step_seq).copied(),
                    deadline_cause: None,
                },
                8 => {
                    let (Some(child_run), Some(parent_ended_at)) =
                        (step.child_workflow_run_id, step.ended_at)
                    else {
                        return Err(QuarantineDetail::record_unreadable(
                            UnreadableRecord::StepOutcome,
                            &format!(
                                "kept step {} names no child run or no end time of its parent",
                                node.step_seq
                            ),
                        ));
                    };
                    UpstreamOutcomeRef::KeptRunning {
                        node_id: node.node_id.as_str(),
                        step_seq: node.step_seq,
                        child_run,
                        parent_ended_at,
                    }
                }
                // `visible_ended` holds a state of at least 4; the CHECK
                // perennial_workflow_run_steps_state_known holds 1 to 8.
                other => {
                    return Err(QuarantineDetail::record_unreadable(
                        UnreadableRecord::StepOutcome,
                        &format!(
                            "step {} ({}) has the state {other}, outside 1 to 8",
                            node.step_seq, node.node_id
                        ),
                    ))
                }
            }
        };
        map.insert(node.step_seq, val);
    }
    Ok(map)
}

/// The stored value of the succeeded step of `node`: `stored`, or the stored `null` of a
/// node whose work gives no value. Pure.
///
/// Errors: a task, a child run or a signal wait succeeded and has no value. The value is
/// lost, and no `null` takes its place.
fn succeeded_node_value<'a>(
    node: &ShapeNodeMeta,
    stored: Option<&'a [u8]>,
) -> Result<&'a [u8], QuarantineDetail> {
    match (stored, &node.kind) {
        (Some(stored), _) => Ok(stored),
        (None, GraphNodeKind::Sleep(_) | GraphNodeKind::Join) => Ok(plain_null_stored()),
        (
            None,
            GraphNodeKind::Task(_) | GraphNodeKind::ChildWorkflow(_) | GraphNodeKind::SignalWait(_),
        ) => Err(QuarantineDetail::record_unreadable(
            UnreadableRecord::StepOutcome,
            &format!(
                "succeeded step {} ({}) has no stored value",
                node.step_seq, node.node_id
            ),
        )),
    }
}

/// What the end of run `workflow_run_id` does to the child of its child step
/// `step_seq`: the `when_parent_ends` of the step's node in `shape`. Pure.
///
/// Errors: the shape holds no child workflow node at the step: the build writes
/// a child step only for such a node, so the step row and the shape disagree.
fn child_at_parent_end_of(
    shape: &DecodedGraphShape,
    workflow_run_id: Uuid,
    step_seq: i32,
) -> Result<ChildAtParentEnd, ContractBreach> {
    match shape.node(step_seq).map(|node| &node.kind) {
        Some(GraphNodeKind::ChildWorkflow(spec)) => Ok(spec.when_parent_ends),
        Some(
            GraphNodeKind::Task(_)
            | GraphNodeKind::Sleep(_)
            | GraphNodeKind::SignalWait(_)
            | GraphNodeKind::Join,
        )
        | None => Err(ContractBreach::fact_missing(
            format!("child step {step_seq} of workflow run {workflow_run_id}"),
            "child workflow node in the graph shape of its run",
        )),
    }
}

fn skip_all_unstarted_steps(
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    ready_set: &mut BTreeSet<i32>,
    db_now: DateTime<Utc>,
    steps_recorded: &mut i32,
) {
    ready_set.clear();
    for step in steps.values_mut() {
        if matches!(step.state, 1 | 2) {
            step.state = 6;
            step.ended_at = Some(db_now);
            step.ended_rank = Some(run.next_ended_rank);
            step.dirty = true;
            run.next_ended_rank += 1;
            *steps_recorded += 1;
        }
    }
}

// ---------------------------------------------------------------------------
// Post-Commit Finalization, Quarantine, End & Child Cascade Helpers
// ---------------------------------------------------------------------------

/// Ends the wake-up `begun`, whose graph build met the refused value `refusal`
/// before it wrote anything: the quarantine of the run, or a run that is due again
/// after a failure of the codec.
///
/// Errors: a statement failed.
async fn stop_build(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    run_leaf: &str,
    refusal: ValueRefusal,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    match refusal {
        ValueRefusal::Quarantine(detail) => {
            Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await
        }
        ValueRefusal::CodecFailed(failure) => {
            let now = read_engine_time(pool, log).await?;
            let again = PostSliceAction::ReArm {
                next_due_at: failure.due_again(begun, now),
                owed_work: OwedWork::WaitsForTheDueTime,
                steps_recorded: 0,
            };
            let released = finalize_release_action(pool, log, begun, run_leaf, again, notice_pump);
            Box::pin(released).await
        }
    }
}

async fn finalize_release_action(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    run_leaf: &str,
    action: PostSliceAction,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    match action {
        PostSliceAction::EndRun(end) => {
            Box::pin(finish_end_workflow_run(
                pool,
                log,
                begun,
                run_leaf,
                end,
                notice_pump,
            ))
            .await
        }
        PostSliceAction::Yield { steps_recorded } => {
            yield_graph_wake_up(pool, log, begun, steps_recorded, notice_pump).await
        }
        PostSliceAction::ReArm {
            next_due_at,
            owed_work,
            steps_recorded,
        } => {
            let rel = rearm_wake_up(
                pool,
                log,
                &RearmWakeUpRequest {
                    workflow_run_id: begun.workflow_run_id,
                    retention_class_id: begun.retention_class_id,
                    worker_id: begun.worker_id,
                    claim_generation: begun.claim_generation,
                    steps_recorded,
                    next_due_at,
                    owed_work,
                    next_route_id: None,
                },
            )
            .await?;
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            let armed = GraphWakeUpOutcome::ReArmed { next_due_at };
            Ok(GraphWakeUpReport {
                outcome: outcome_of_release(begun, rel, armed)?,
                steps_recorded,
            })
        }
        PostSliceAction::Suspend { steps_recorded } => {
            let rel = suspend_wake_up(
                pool,
                log,
                &SuspendWakeUpRequest {
                    workflow_run_id: begun.workflow_run_id,
                    retention_class_id: begun.retention_class_id,
                    worker_id: begun.worker_id,
                    claim_generation: begun.claim_generation,
                    steps_recorded,
                    next_due_at: None,
                    next_route_id: None,
                },
            )
            .await?;
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            Ok(GraphWakeUpReport {
                outcome: outcome_of_release(begun, rel, GraphWakeUpOutcome::Suspended)?,
                steps_recorded,
            })
        }
        PostSliceAction::Quarantined {
            reason,
            current,
            steps_recorded,
        } => {
            crash_site(CrashPoint::AfterQuarantineCommit);
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            Ok(GraphWakeUpReport {
                outcome: GraphWakeUpOutcome::Quarantined {
                    reason,
                    quarantine_event_seq: current.quarantine.event_seq(),
                    quarantined_at: current.quarantined_at,
                },
                steps_recorded,
            })
        }
        PostSliceAction::AlreadyEnded(state) => Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::AlreadyEnded { state },
        )),
        PostSliceAction::LostClaim => Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::LostClaim,
        )),
        PostSliceAction::RunAbsent => Ok(GraphWakeUpReport::with_no_step(
            GraphWakeUpOutcome::RunAbsent,
        )),
    }
}

/// Ends the wake-up `begun` as a yield: the next wake-up of the run is due at
/// once.
async fn yield_graph_wake_up(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    let rel = yield_wake_up(
        pool,
        log,
        &YieldWakeUpRequest {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
            steps_recorded,
            next_route_id: None,
        },
    )
    .await?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(GraphWakeUpReport {
        outcome: outcome_of_release(begun, rel, GraphWakeUpOutcome::Yielded)?,
        steps_recorded,
    })
}

/// The outcome of the wake-up `begun` after its clean release answered
/// `released`: `applied` when the release applied its end. Pure.
///
/// Errors: [`BrokerError::ClaimContract`] for an answer that a clean release
/// of a held claim never gives (see [`CleanReleaseOutcome::of_release`]).
fn outcome_of_release(
    begun: &BegunWakeUp,
    released: WakeUpReleaseOutcome,
    applied: GraphWakeUpOutcome,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    let release =
        CleanReleaseOutcome::of_release(begun.workflow_run_id, begun.claim_generation, released)?;
    Ok(match release {
        CleanReleaseOutcome::Applied => applied,
        CleanReleaseOutcome::LostClaim => GraphWakeUpOutcome::LostClaim,
        CleanReleaseOutcome::WakeUpAbsent => GraphWakeUpOutcome::WakeUpAbsent,
        CleanReleaseOutcome::RunAbsent => GraphWakeUpOutcome::RunAbsent,
        CleanReleaseOutcome::RunEnded => GraphWakeUpOutcome::RunEndedAtRelease,
    })
}

/// Writes the end `decided` of the run of `begun` in one transaction and pokes
/// the notice pump.
///
/// The slice that decided the end has committed, so a command can come between
/// the two. An end that was decided for an open run, and that finds the run in
/// its ending, writes nothing: the wake-up yields, and the next one ends the run
/// with the end that the ending stored.
async fn finish_end_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    run_leaf: &str,
    decided: GraphRunEnd,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    let GraphRunEnd {
        end_state,
        result_or_error,
        ending_task_policy,
        ending_cause,
        steps_recorded,
        decided_for,
    } = decided;
    let Some(state) = WorkflowRunState::from_db_code(end_state) else {
        panic!(
            "graph run {}: the engine ends it with state code {end_state}, which is no state",
            begun.workflow_run_id
        );
    };
    let end = WorkflowRunEnd {
        run: WorkflowRunLocation {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        },
        end_state: state,
        wake_up: EndingWakeUp::Claimed {
            worker_id: begun.worker_id,
            generation: begun.claim_generation,
        },
        steps_recorded,
        result_or_error,
        ending_task_policy,
        ending_cause,
        operator_reason: None,
        event_data: None,
        limit_locks: EndLimitLocks::TakenByTheEnd,
    };
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_END_WORKFLOW_RUN, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let superseded = match decided_for {
        EndDecidedFor::EndingRun => false,
        EndDecidedFor::OpenRun => {
            lock_run_state_in(&mut tx, log, run_leaf, end.run, deadline).await?
                == LockedRunState::InState(WorkflowRunState::Ending)
        }
    };
    if superseded {
        roll_back(tx, deadline).await?;
        drop(conn);
        return yield_graph_wake_up(pool, log, begun, steps_recorded, notice_pump).await;
    }
    let written = match end_workflow_run_in(&mut tx, log, &end, deadline).await {
        Ok(written) => written,
        // The statement failed: the transaction is aborted and is dropped, not rolled back.
        Err(err @ BrokerError::EndingCauseMissing { .. }) => return Err(err),
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    };
    tx.commit(deadline).await?;
    crash_site(CrashPoint::AfterRunEndBeforeNotice);

    let outcome = match written {
        WorkflowRunEndWrite::Ended { ended_at, .. } => {
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            match state {
                WorkflowRunState::Completed => GraphWakeUpOutcome::Completed { ended_at },
                WorkflowRunState::Failed => GraphWakeUpOutcome::Failed { ended_at },
                WorkflowRunState::Cancelled => GraphWakeUpOutcome::Cancelled { ended_at },
                WorkflowRunState::Expired
                | WorkflowRunState::Active
                | WorkflowRunState::Paused
                | WorkflowRunState::Quarantined
                | WorkflowRunState::Ending
                | WorkflowRunState::QuarantinedWhileEnding
                | WorkflowRunState::QuarantinedWhilePaused => {
                    GraphWakeUpOutcome::Expired { ended_at }
                }
            }
        }
        WorkflowRunEndWrite::AlreadyEnded { .. } => GraphWakeUpOutcome::AlreadyEnded { state },
        WorkflowRunEndWrite::LostClaim => GraphWakeUpOutcome::LostClaim,
        WorkflowRunEndWrite::RunAbsent => GraphWakeUpOutcome::RunAbsent,
    };
    Ok(GraphWakeUpReport {
        outcome,
        steps_recorded,
    })
}

/// Quarantines the run of `begun`, whose build met `detail`, in one transaction
/// and pokes the notice pump.
///
/// The wake-up read the run active and holds no lock since then. A command that
/// paused the run, or moved it to its ending, comes first: the wake-up yields, and
/// the next one goes on with that state. The build of a paused run meets its cause
/// again after the resume, and a run in its ending is not built.
async fn quarantine_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    detail: &QuarantineDetail,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpReport, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, quarantine::first_statement(), deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;
    let run = WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    };
    if a_command_came_first_in(&mut tx, log, run, deadline).await? {
        roll_back(tx, deadline).await?;
        drop(conn);
        return yield_graph_wake_up(pool, log, begun, steps_recorded, notice_pump).await;
    }
    let quarantine = LastWriteQuarantine {
        begun,
        detail,
        steps_recorded: StepsRecorded::Known(steps_recorded),
        notice_pump,
    };
    let outcome = match commit_quarantine(tx, log, &quarantine, deadline).await? {
        QuarantineWrite::Quarantined(current) | QuarantineWrite::AlreadyQuarantined(current) => {
            GraphWakeUpOutcome::Quarantined {
                reason: detail.reason(),
                quarantine_event_seq: current.quarantine.event_seq(),
                quarantined_at: current.quarantined_at,
            }
        }
        QuarantineWrite::AlreadyEnded(state) => GraphWakeUpOutcome::AlreadyEnded { state },
        QuarantineWrite::StateKept(_state) => {
            // An active-run reason met a paused or ending run: nothing was
            // quarantined. Release the wake-up; the run's policy goes on
            // (a paused run suspends its next wake-up, an ending run drains).
            return yield_graph_wake_up(pool, log, begun, steps_recorded, notice_pump).await;
        }
        QuarantineWrite::LostClaim => GraphWakeUpOutcome::LostClaim,
        QuarantineWrite::RunAbsent => GraphWakeUpOutcome::RunAbsent,
    };
    Ok(GraphWakeUpReport {
        outcome,
        steps_recorded,
    })
}

/// Locks the row of `run`, and answers whether a command paused the run or moved
/// it to its ending. A run with no row has no such state.
///
/// Errors: a statement failed, or the state is outside its CHECK.
async fn a_command_came_first_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, run, deadline).await? else {
        return Ok(false);
    };
    let locked = lock_run_state_in(tx, log, &leaves.run, run, deadline).await?;
    Ok(matches!(
        locked,
        LockedRunState::InState(WorkflowRunState::Paused | WorkflowRunState::Ending)
    ))
}

// ---------------------------------------------------------------------------
// Low-Level Leaf Queries & Helpers
// ---------------------------------------------------------------------------

enum RunRowProbe {
    Found(Box<WorkflowRunLeafRow>),
    Absent,
}

fn decode_run_row(row: &perennial_core_db::db::Row) -> Result<WorkflowRunLeafRow, BrokerError> {
    let col = |name: &'static str| {
        move |cause: tokio_postgres::Error| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: LOAD_RUN_LEAF,
                column: name,
                cause,
            })
        }
    };
    Ok(WorkflowRunLeafRow {
        id: row.try_get("id").map_err(col("id"))?,
        root_workflow_run_id: row
            .try_get("root_workflow_run_id")
            .map_err(col("root_workflow_run_id"))?,
        parent_workflow_run_id: row
            .try_get("parent_workflow_run_id")
            .map_err(col("parent_workflow_run_id"))?,
        workflow_version_id: row
            .try_get("workflow_version_id")
            .map_err(col("workflow_version_id"))?,
        shape_id: row.try_get("shape_id").map_err(col("shape_id"))?,
        open_steps: row.try_get("open_steps").map_err(col("open_steps"))?,
        failed_steps: row.try_get("failed_steps").map_err(col("failed_steps"))?,
        next_ended_rank: row
            .try_get("next_ended_rank")
            .map_err(col("next_ended_rank"))?,
        state: row.try_get("state").map_err(col("state"))?,
        pause_reason: row.try_get("pause_reason").map_err(col("pause_reason"))?,
        depth: row.try_get("depth").map_err(col("depth"))?,
        build_stage: row.try_get("build_stage").map_err(col("build_stage"))?,
        origin: row.try_get("origin").map_err(col("origin"))?,
        wake_up_state: row.try_get("wake_up_state").map_err(col("wake_up_state"))?,
        wake_up_generation: row
            .try_get("wake_up_generation")
            .map_err(col("wake_up_generation"))?,
        wake_up_worker_id: row
            .try_get("wake_up_worker_id")
            .map_err(col("wake_up_worker_id"))?,
        intended_end: row.try_get("intended_end").map_err(col("intended_end"))?,
        ending_task_policy: row
            .try_get("ending_task_policy")
            .map_err(col("ending_task_policy"))?,
        ending_cause: row.try_get("ending_cause").map_err(col("ending_cause"))?,
        result_or_error: row
            .try_get("result_or_error")
            .map_err(col("result_or_error"))?,
        trace_id: row.try_get("trace_id").map_err(col("trace_id"))?,
        trace_carrier: row.try_get("trace_carrier").map_err(col("trace_carrier"))?,
    })
}

fn build_run_stage_probe_sql(leaf: &str) -> String {
    format!(
        "SELECT state, wake_up_state, wake_up_generation, wake_up_worker_id, \
                workflow_version_id, build_stage, intended_end, ending_task_policy \
         FROM perennial.{leaf} \
         WHERE id = $1 AND retention_class_id = $2"
    )
}

async fn load_run_stage_probe_on(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<Option<RunStageProbe>, BrokerError> {
    let sql = build_run_stage_probe_sql(leaf);
    let rows = match read_unnamed_on(
        conn,
        log,
        PROBE_RUN_STAGE,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(r) => r,
        Err(err) if is_undefined_table(&err) => return Ok(None),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let col = |name: &'static str| {
        move |cause| RowDecodeError::Column {
            statement: PROBE_RUN_STAGE,
            column: name,
            cause,
        }
    };
    Ok(Some(RunStageProbe {
        state: row.try_get("state").map_err(col("state"))?,
        wake_up_state: row.try_get("wake_up_state").map_err(col("wake_up_state"))?,
        wake_up_generation: row
            .try_get("wake_up_generation")
            .map_err(col("wake_up_generation"))?,
        wake_up_worker_id: row
            .try_get("wake_up_worker_id")
            .map_err(col("wake_up_worker_id"))?,
        workflow_version_id: row
            .try_get("workflow_version_id")
            .map_err(col("workflow_version_id"))?,
        build_stage: row.try_get("build_stage").map_err(col("build_stage"))?,
        intended_end: row.try_get("intended_end").map_err(col("intended_end"))?,
        ending_task_policy: row
            .try_get("ending_task_policy")
            .map_err(col("ending_task_policy"))?,
    }))
}

fn build_stage2_build_row_sql(leaf: &str) -> String {
    let lineage = perennial_core_store::workflow_engine::run_origin::LINEAGE_COLUMNS;
    format!(
        "SELECT \
             r.id, r.root_workflow_run_id, r.parent_workflow_run_id, r.depth, r.origin, \
             r.input, {lineage}, \
             (SELECT sn.name FROM perennial.perennial_schedule_names sn \
              WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM perennial.{leaf} r \
         WHERE r.id = $1 AND r.retention_class_id = $2"
    )
}

async fn load_stage2_build_row_on(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<Option<Stage2BuildRow>, BrokerError> {
    let sql = build_stage2_build_row_sql(leaf);
    let rows = match read_unnamed_on(
        conn,
        log,
        LOAD_STAGE2_BUILD_ROW,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(r) => r,
        Err(err) if is_undefined_table(&err) => return Ok(None),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let col = |name: &'static str| {
        move |cause| RowDecodeError::Column {
            statement: LOAD_STAGE2_BUILD_ROW,
            column: name,
            cause,
        }
    };
    Ok(Some(Stage2BuildRow {
        id: row.try_get("id").map_err(col("id"))?,
        root_workflow_run_id: row
            .try_get("root_workflow_run_id")
            .map_err(col("root_workflow_run_id"))?,
        parent_workflow_run_id: row
            .try_get("parent_workflow_run_id")
            .map_err(col("parent_workflow_run_id"))?,
        depth: row.try_get("depth").map_err(col("depth"))?,
        origin: row.try_get("origin").map_err(col("origin"))?,
        input: row.try_get("input").map_err(col("input"))?,
        schedule_name: row.try_get("schedule_name").map_err(col("schedule_name"))?,
        lineage: perennial_core_store::workflow_engine::run_origin::RunLineage::of_row(
            &row,
            LOAD_STAGE2_BUILD_ROW,
        )?,
    }))
}

fn build_run_select_sql(leaf: &str, for_update: bool) -> String {
    let lock_suffix = if for_update { " FOR UPDATE" } else { "" };
    format!(
        "SELECT \
             r.id, r.root_workflow_run_id, r.parent_workflow_run_id, r.workflow_version_id, \
             r.shape_id, r.open_steps, r.failed_steps, r.next_ended_rank, \
             r.state, r.pause_reason, r.form, r.depth, r.build_stage, r.origin, r.wake_up_state, \
             r.wake_up_generation, r.wake_up_worker_id, r.intended_end, \
             r.ending_task_policy, r.ending_cause, \
             r.result_or_error, r.trace_id, r.trace_carrier \
         FROM perennial.{leaf} r \
         WHERE r.id = $1 AND r.retention_class_id = $2{lock_suffix}"
    )
}

fn build_ended_child_sql(leaf: &str) -> String {
    format!(
        "SELECT state, result_or_error \
         FROM perennial.{leaf} \
         WHERE id = $1 AND retention_class_id = $2"
    )
}

/// Reads only the terminal `state` and `result_or_error` of an ended child run.
async fn load_ended_child_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaf: &str,
    child_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<EndedChildRow>>, BrokerError> {
    let sql = build_ended_child_sql(leaf);
    let rows = match query_unnamed_in(
        tx,
        log,
        LOAD_ENDED_CHILD_ROW,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&child_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(r) => r,
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(LeafAnswer::Answered(None));
    };
    let col = |name: &'static str| {
        move |cause| RowDecodeError::Column {
            statement: LOAD_ENDED_CHILD_ROW,
            column: name,
            cause,
        }
    };
    Ok(LeafAnswer::Answered(Some(EndedChildRow {
        id: child_id,
        state: row.try_get("state").map_err(col("state"))?,
        result_or_error: row
            .try_get("result_or_error")
            .map_err(col("result_or_error"))?,
    })))
}

/// Reads the graph run `workflow_run_id` from `leaf` in `tx`; with `for_update` it
/// locks the row. A leaf that is gone is [`LeafAnswer::LeafGone`], never a run with no
/// row.
///
/// Errors: the statement failed, or the row does not decode.
async fn load_run_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    for_update: bool,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<RunRowProbe>, BrokerError> {
    let sql = build_run_select_sql(leaf, for_update);
    let rows = match query_unnamed_in(
        tx,
        log,
        "graph_steps_load_run_leaf_in",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(r) => r,
        // The leaf of the run is gone.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    Ok(LeafAnswer::Answered(match first_row(rows) {
        Some(row) => RunRowProbe::Found(Box::new(decode_run_row(&row)?)),
        None => RunRowProbe::Absent,
    }))
}

async fn load_workflow_version_meta_on(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    workflow_version_id: i32,
    deadline: WorkDeadline,
) -> Result<WorkflowVersionMeta, BrokerError> {
    let rows = read_on(
        conn,
        log,
        &LOAD_WORKFLOW_VERSION_META
            .bind()
            .value(&workflow_version_id)
            .finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, &LOAD_WORKFLOW_VERSION_META)?;
    Ok(WorkflowVersionMeta {
        workflow_id: column(&row, &LOAD_WORKFLOW_VERSION_META, "workflow_id")?,
        workflow_name: column(&row, &LOAD_WORKFLOW_VERSION_META, "workflow_name")?,
        version: column(&row, &LOAD_WORKFLOW_VERSION_META, "version")?,
        wake_up_priority: column(&row, &LOAD_WORKFLOW_VERSION_META, "wake_up_priority")?,
    })
}

/// The input that the graph build gives the builder: the stored input decoded
/// with `codec`; for a hook workflow run (origin 6), the end hook input text
/// that its stored reference resolves to, read in a snapshot on `conn` (in no
/// transaction). Errors: a failed statement (outer); a value that cannot be
/// used (inner).
async fn build_input_on(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    run: &Stage2BuildRow,
    deadline: WorkDeadline,
) -> Result<Result<Vec<u8>, ValueRefusal>, BrokerError> {
    let Some(origin) = WorkflowOrigin::from_db_code(run.origin) else {
        let subject = format!("workflow run {}", run.id);
        return Err(ContractBreach::outside_its_set(subject, "origin", run.origin).into());
    };
    let owner = StoredInputOwner {
        workflow_run_id: run.id,
        root_workflow_run_id: run.root_workflow_run_id,
        origin,
        segment: None,
        schedule_name: run.schedule_name.as_deref(),
    };
    match owner.input_form()? {
        StoredInputForm::HookSubject => {
            let stored = StoredHookInput {
                hook_run: HookRun::Workflow(run.id),
                stored: &run.input,
            };
            let mut tx = conn.begin(IsolationLevel::RepeatableRead, deadline).await?;
            let text = resolve_end_hook_input_text_in(&mut tx, log, stored, codec, deadline).await;
            roll_back(tx, deadline).await?;
            Ok(text?.map_err(|refused| hook_input_refusal(run.id, refused)))
        }
        StoredInputForm::Value(context) => Ok(decode_build_input(codec, &run.input, &context)
            .map_err(|refused| build_input_refusal(run.id, refused))),
    }
}

/// Why the stored input of a run gives the builder no text.
enum BuildInputRefused {
    /// The row holds no byte.
    Empty,
    NotDecoded(ValueCodecError),
}

/// The plain text of the stored input `input`. Pure but for the codec.
fn decode_build_input(
    codec: Option<&dyn ValueCodec>,
    input: &[u8],
    context: &CodecContext,
) -> Result<Vec<u8>, BuildInputRefused> {
    match input.split_first() {
        None => Err(BuildInputRefused::Empty),
        Some((&CODEC_HEADER_PLAIN, plain)) => Ok(plain.to_vec()),
        Some(_) => {
            decode_stored_bytes(codec, input, context).map_err(BuildInputRefused::NotDecoded)
        }
    }
}

/// The refusal of the build of the run `run` for its own stored input. Pure.
fn build_input_refusal(run: Uuid, refused: BuildInputRefused) -> ValueRefusal {
    let unreadable =
        |cause: &str| QuarantineDetail::record_unreadable(UnreadableRecord::RunInput, cause);
    match refused {
        BuildInputRefused::Empty => {
            ValueRefusal::Quarantine(unreadable("stored workflow input is empty"))
        }
        BuildInputRefused::NotDecoded(cause) => {
            ValueRefusal::of_codec(cause, format!("the input of run {run}"), |cause| {
                unreadable(&format!("failed to decode workflow input: {cause}"))
            })
        }
    }
}

/// The refusal of the build of the hook run `run`, whose subject has the value
/// that `refused` names. Pure.
fn hook_input_refusal(run: Uuid, refused: EndHookInputTextError) -> ValueRefusal {
    let detail =
        QuarantineDetail::record_unreadable(UnreadableRecord::RunInput, &refused.to_string());
    match refused {
        EndHookInputTextError::ValueNotDecoded { value, cause } => {
            let what = format!("the {value:?} value in the end hook input of run {run}");
            ValueRefusal::of_codec(cause, what, |_| detail)
        }
        EndHookInputTextError::ValueErased { .. } => ValueRefusal::Quarantine(detail),
    }
}

async fn load_inbox_on(
    conn: &mut perennial_core_db::db::PooledConnection,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Vec<InboxRow>, BrokerError> {
    let rows = read_on(
        conn,
        log,
        &LOAD_INBOX_ITEMS.bind().value(&workflow_run_id).finish(),
        deadline,
    )
    .await?;
    decode_inbox_rows(&rows)
}

async fn load_inbox_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Vec<InboxRow>, BrokerError> {
    let rows = query_in(
        tx,
        log,
        &LOAD_INBOX_ITEMS.bind().value(&workflow_run_id).finish(),
        deadline,
    )
    .await?;
    decode_inbox_rows(&rows)
}

fn decode_inbox_rows(rows: &[perennial_core_db::db::Row]) -> Result<Vec<InboxRow>, BrokerError> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(InboxRow {
            seq: column(row, &LOAD_INBOX_ITEMS, "seq")?,
            kind: column(row, &LOAD_INBOX_ITEMS, "kind")?,
            step_seq: column(row, &LOAD_INBOX_ITEMS, "step_seq")?,
            outcome_kind: column(row, &LOAD_INBOX_ITEMS, "outcome_kind")?,
            signal_seq: column(row, &LOAD_INBOX_ITEMS, "signal_seq")?,
            command: column(row, &LOAD_INBOX_ITEMS, "command")?,
            ending_task_policy: column(row, &LOAD_INBOX_ITEMS, "ending_task_policy")?,
        });
    }
    Ok(out)
}

/// The defect of the inbox item `item` of run `workflow_run_id` that breaks
/// the CHECK `perennial_workflow_run_inbox_shape_by_kind`: `what` says how. Pure.
fn inbox_shape_defect(workflow_run_id: Uuid, item: &InboxRow, what: &str) -> BrokerError {
    RowDecodeError::Shape {
        statement: LOAD_INBOX_ITEMS.name(),
        reason: format!(
            "inbox item {} (kind {}) of workflow run {workflow_run_id} {what} (CHECK \
             perennial_workflow_run_inbox_shape_by_kind)",
            item.seq, item.kind
        ),
    }
    .into()
}

/// The defect of an inbox item that names a step of the graph run with no
/// step row. A step row is written at build and never removed while the run
/// lives, so its absence breaks the history contract. Pure.
fn inbox_step_missing(workflow_run_id: Uuid, item: &InboxRow, step_seq: i32) -> ContractBreach {
    let step = format!(
        "step {step_seq} of graph run {workflow_run_id}, which inbox item {} (kind {}) names,",
        item.seq, item.kind
    );
    ContractBreach::row_missing(step, "the steps of the run")
}

/// The child runs of the started child steps of graph run `workflow_run_id`,
/// in step order. Pure.
///
/// Errors: [`BrokerError::RowDecode`] for a started child step that names no
/// child run (see [`started_child_step_without_child`]).
fn started_children_of(
    workflow_run_id: Uuid,
    steps: &BTreeMap<i32, StepRow>,
) -> Result<Vec<Uuid>, BrokerError> {
    steps
        .values()
        .filter(|step| step.kind == 4 && step.state == 3)
        .map(|step| {
            step.child_workflow_run_id
                .ok_or_else(|| started_child_step_without_child(workflow_run_id, step.step_seq))
        })
        .collect()
}

/// The defect of the child step `step_seq` of graph run `workflow_run_id`,
/// started and naming no child run: the start of a child step
/// (`prepare_child_root_in`) writes the child run's id in the statement that
/// writes its state 3, and no writer clears it. Pure.
fn started_child_step_without_child(workflow_run_id: Uuid, step_seq: i32) -> BrokerError {
    RowDecodeError::Shape {
        statement: LOAD_ALL_STEPS,
        reason: format!(
            "child step {step_seq} of graph run {workflow_run_id} is started and names no child \
             run: the start of a child step writes its child run with its state"
        ),
    }
    .into()
}

/// The widest task policy of the cascade cancels (kind 4, command 3) among
/// the inbox `items` of run `workflow_run_id`: `IncludeRunning` when one
/// cancel includes running steps, as the slice widens an ending; `None`
/// when no item is a cascade cancel. Pure.
///
/// Errors: [`BrokerError::RowDecode`] when a cascade cancel holds no policy
/// (see [`ending_command_policy`]).
fn widest_cascade_cancel_policy(
    workflow_run_id: Uuid,
    items: &[InboxRow],
) -> Result<Option<EndingTaskPolicy>, BrokerError> {
    let mut widest: Option<EndingTaskPolicy> = None;
    for item in items
        .iter()
        .filter(|item| item.kind == 4 && item.command == Some(3))
    {
        let policy = ending_command_policy(
            LOAD_INBOX_ITEMS.name(),
            workflow_run_id,
            item.seq,
            item.ending_task_policy,
        )?;
        widest = Some(match (widest, policy) {
            (Some(EndingTaskPolicy::IncludeRunning), _) | (_, EndingTaskPolicy::IncludeRunning) => {
                EndingTaskPolicy::IncludeRunning
            }
            (
                None | Some(EndingTaskPolicy::WaitingOrClaimedOnly),
                EndingTaskPolicy::WaitingOrClaimedOnly,
            ) => EndingTaskPolicy::WaitingOrClaimedOnly,
        });
    }
    Ok(widest)
}

async fn load_open_waits_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<BTreeMap<i32, (i16, Option<DateTime<Utc>>)>, BrokerError> {
    let rows = query_in(
        tx,
        log,
        &LOAD_OPEN_WAITS.bind().value(&workflow_run_id).finish(),
        deadline,
    )
    .await?;
    let mut map = BTreeMap::new();
    for row in &rows {
        let seq: i32 = column(row, &LOAD_OPEN_WAITS, "step_seq")?;
        let kind: i16 = column(row, &LOAD_OPEN_WAITS, "kind")?;
        let due_at: Option<DateTime<Utc>> = column(row, &LOAD_OPEN_WAITS, "due_at")?;
        map.insert(seq, (kind, due_at));
    }
    Ok(map)
}

async fn load_ready_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Vec<i32>, BrokerError> {
    let rows = query_in(
        tx,
        log,
        &LOAD_READY_STEPS.bind().value(&workflow_run_id).finish(),
        deadline,
    )
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(column(row, &LOAD_READY_STEPS, "step_seq")?);
    }
    Ok(out)
}

/// Loads every step row of the run from `steps_leaf`, by its number. A leaf that is
/// gone is [`LeafAnswer::LeafGone`], never a run with no steps. Reads only.
///
/// Errors: the statement failed, or a row does not decode.
async fn load_all_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<BTreeMap<i32, StepRow>>, BrokerError> {
    let sql = format!(
        "SELECT \
             step_seq, kind, state, task_run_id, child_workflow_run_id, due_at, \
             started_at, ended_at, ended_rank, input_rank_bound, \
             remaining_dependencies, succeeded_dependencies, failed_dependencies, \
             limit_key_digest, signal_name_ids, signal_match_key_digests \
         FROM perennial.{steps_leaf} \
         WHERE workflow_run_id = $1 AND retention_class_id = $2 \
         ORDER BY step_seq ASC"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        LOAD_ALL_STEPS,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        // The leaf of the steps is gone.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };

    let mut map = BTreeMap::new();
    for row in &rows {
        let col = |name: &'static str| {
            move |cause: tokio_postgres::Error| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: LOAD_ALL_STEPS,
                    column: name,
                    cause,
                })
            }
        };
        let step_seq: i32 = row.try_get("step_seq").map_err(col("step_seq"))?;
        let state_in_leaf: i16 = row.try_get("state").map_err(col("state"))?;
        let rem: Option<i16> = row
            .try_get("remaining_dependencies")
            .map_err(col("remaining_dependencies"))?;
        let succ: Option<i16> = row
            .try_get("succeeded_dependencies")
            .map_err(col("succeeded_dependencies"))?;
        let fail: Option<i16> = row
            .try_get("failed_dependencies")
            .map_err(col("failed_dependencies"))?;
        let signal_name_ids: Option<Vec<i32>> = row
            .try_get("signal_name_ids")
            .map_err(col("signal_name_ids"))?;
        let match_key_digests: Option<Vec<Option<Uuid>>> = row
            .try_get("signal_match_key_digests")
            .map_err(col("signal_match_key_digests"))?;
        // The step flush writes the three counters of every graph step.
        let (Some(remaining_dependencies), Some(succeeded_dependencies), Some(failed_dependencies)) =
            (rem, succ, fail)
        else {
            return Err(RowDecodeError::Shape {
                statement: LOAD_ALL_STEPS,
                reason: format!(
                    "graph step {step_seq} of workflow run {workflow_run_id} has the dependency \
                     counters {rem:?}, {succ:?}, {fail:?}: the step flush writes all three"
                ),
            }
            .into());
        };
        map.insert(
            step_seq,
            StepRow {
                step_seq,
                kind: row.try_get("kind").map_err(col("kind"))?,
                state: state_in_leaf,
                state_in_leaf,
                task_run_id: row.try_get("task_run_id").map_err(col("task_run_id"))?,
                child_workflow_run_id: row
                    .try_get("child_workflow_run_id")
                    .map_err(col("child_workflow_run_id"))?,
                due_at: row.try_get("due_at").map_err(col("due_at"))?,
                started_at: row.try_get("started_at").map_err(col("started_at"))?,
                ended_at: row.try_get("ended_at").map_err(col("ended_at"))?,
                ended_rank: row.try_get("ended_rank").map_err(col("ended_rank"))?,
                input_rank_bound: row
                    .try_get("input_rank_bound")
                    .map_err(col("input_rank_bound"))?,
                remaining_dependencies,
                succeeded_dependencies,
                failed_dependencies,
                static_input: StaticInput::NotRead,
                limit_key_digest: row
                    .try_get("limit_key_digest")
                    .map_err(col("limit_key_digest"))?,
                signal_wait: StepSignalWait::from_columns(
                    step_seq,
                    signal_name_ids.as_deref(),
                    match_key_digests.as_deref(),
                )?,
                dirty: false,
            },
        );
    }
    Ok(LeafAnswer::Answered(map))
}

/// The statement that reads the values of some steps of a graph run.
const LOAD_STEP_VALUES: &str = "graph_steps_load_step_values";

/// The stored values of the steps `step_seqs`. A step with no value is not in the
/// answer. A leaf that is gone is [`LeafAnswer::LeafGone`], never steps with no value.
/// Reads only.
///
/// Errors: the statement failed, or a row holds what the engine never writes.
async fn load_step_values_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    step_seqs: &[i32],
) -> Result<LeafAnswer<HashMap<i32, HeldStepValue>>, BrokerError> {
    let sql = format!(
        "SELECT s.step_seq, {STEP_VALUE_COLUMNS} \
         FROM perennial.{steps_leaf} s \
         {step_value} \
         WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 \
           AND s.step_seq = ANY($3::int4[])",
        steps_leaf = ctx.steps_leaf,
        step_value = step_value_joins(ctx.task_ends_leaf),
    );
    let read = query_unnamed_in(
        tx,
        ctx.log,
        LOAD_STEP_VALUES,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4Array,
        ],
        &[
            &ctx.begun.workflow_run_id,
            &ctx.begun.retention_class_id,
            &step_seqs,
        ],
        ctx.deadline,
    )
    .await;
    let rows = match read {
        Ok(rows) => rows,
        // The leaf of the steps or of the ends of their task runs is gone.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let mut values = HashMap::with_capacity(rows.len());
    for row in &rows {
        let step_seq: i32 = row.try_get("step_seq").map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: LOAD_STEP_VALUES,
                column: "step_seq",
                cause,
            })
        })?;
        match StepValueRead::of_row(row, LOAD_STEP_VALUES)? {
            StepValueRead::Stored(value) => {
                let _one_row_each = values.insert(step_seq, value.into_held());
            }
            // The user of the value says whether the step must have one.
            StepValueRead::NoneStored | StepValueRead::EndRowMissing { .. } => {}
        }
    }
    Ok(LeafAnswer::Answered(values))
}

/// The signal that a graph signal wait step waits for: its name and its
/// match key. The step row stores each as an array of one element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StepSignalWait {
    signal_name_id: i32,
    match_key_digest: Option<Uuid>,
}

impl StepSignalWait {
    /// The signal wait of the step `step_seq` from the two signal columns of
    /// its row. Pure.
    ///
    /// Errors: columns that hold no single signal wait: a name list of
    /// another length than one, or a key list with no name or of another
    /// length than one.
    fn from_columns(
        step_seq: i32,
        signal_name_ids: Option<&[i32]>,
        match_key_digests: Option<&[Option<Uuid>]>,
    ) -> Result<Option<Self>, ContractBreach> {
        match (signal_name_ids, match_key_digests) {
            (None, None) => Ok(None),
            (Some(&[signal_name_id]), None) => Ok(Some(Self {
                signal_name_id,
                match_key_digest: None,
            })),
            (Some(&[signal_name_id]), Some(&[match_key_digest])) => Ok(Some(Self {
                signal_name_id,
                match_key_digest,
            })),
            (None, Some(_)) | (Some(_), None | Some(_)) => Err(ContractBreach::impossible(
                format!("the signal wait of graph step {step_seq}"),
                format!(
                    "signal_name_ids {signal_name_ids:?} and signal_match_key_digests \
                         {match_key_digests:?} hold no single signal"
                ),
            )),
        }
    }
}

/// The dependency count of graph node `step_seq` as the stored smallint. Pure.
///
/// Errors: a count above `i16::MAX`; it is never clamped.
fn dependency_count_i16(step_seq: i32, dep_count: usize) -> Result<i16, ContractBreach> {
    i16::try_from(dep_count).map_err(|_| {
        ContractBreach::does_not_encode(
            format!("the dependency count of graph node {step_seq}"),
            format!("{dep_count} distinct dependencies do not fit a smallint"),
        )
    })
}

/// The digest of the match key of the signal wait `step_seq`, or `None` for a
/// wait that gives no key. Pure.
///
/// Errors: a key whose size no send can have (the validation of the graph
/// refuses it first).
fn waited_key_digest(
    step_seq: i32,
    match_key: WaitMatchKey,
) -> Result<Option<Uuid>, ContractBreach> {
    match match_key {
        WaitMatchKey::NotGiven => Ok(None),
        WaitMatchKey::Given { digest } => Ok(Some(digest)),
        WaitMatchKey::SizeOutOfRange { bytes } => Err(ContractBreach::does_not_encode(
            format!("the match key of graph node {step_seq}"),
            format!(
                "{bytes} bytes are no size of a match key, and the graph passed its validation"
            ),
        )),
    }
}

/// The steps of every node of `shape` as the build begins them, in memory:
/// pending, with the node's kind, its dependency count, its static input, its
/// run limit key from `input_field_keys` and the signal it waits for. The
/// flush of the build writes their rows. Pure.
///
/// Errors: a signal wait node whose signal `reg` does not hold (the registry
/// check of the build refuses such a graph first).
fn initial_steps(
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    static_inputs_by_seq: &HashMap<i32, Vec<u8>>,
    input_field_keys: &HashMap<i32, Uuid>,
) -> Result<BTreeMap<i32, StepRow>, BrokerError> {
    shape
        .nodes
        .iter()
        .map(|node| {
            let signal_wait = match &node.kind {
                GraphNodeKind::SignalWait(spec) => Some(StepSignalWait {
                    signal_name_id: *reg.signal_ids_by_name.get(&spec.signal_name).ok_or_else(
                        || {
                            ContractBreach::fact_missing(
                                format!("the signal {:?}", spec.signal_name),
                                "registered name, and the registry check of its graph passed",
                            )
                        },
                    )?,
                    match_key_digest: waited_key_digest(node.step_seq, spec.match_key)?,
                }),
                GraphNodeKind::Task(_)
                | GraphNodeKind::ChildWorkflow(_)
                | GraphNodeKind::Sleep(_)
                | GraphNodeKind::Join => None,
            };
            let dep_count = node
                .waits_for
                .as_ref()
                .map_or(0, |tree| tree.distinct_edges().len());
            let remaining_dependencies = dependency_count_i16(node.step_seq, dep_count)?;
            let step = StepRow {
                step_seq: node.step_seq,
                kind: node.kind.step_kind_code(),
                state: WorkflowStepState::Pending as i16,
                state_in_leaf: WorkflowStepState::Pending as i16,
                task_run_id: None,
                child_workflow_run_id: None,
                due_at: None,
                started_at: None,
                ended_at: None,
                ended_rank: None,
                input_rank_bound: None,
                remaining_dependencies,
                succeeded_dependencies: 0,
                failed_dependencies: 0,
                static_input: StaticInput::Held(static_inputs_by_seq.get(&node.step_seq).cloned()),
                limit_key_digest: input_field_keys.get(&node.step_seq).copied(),
                signal_wait,
                dirty: false,
            };
            Ok((node.step_seq, step))
        })
        .collect()
}

/// Inserts the outcome of the step `step_seq`, which ends. Writes in `tx`; it does not
/// commit. [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone.
///
/// Errors: the statement failed.
#[allow(clippy::too_many_arguments)]
async fn insert_step_outcome_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    outcomes_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    step_seq: i32,
    recorded_at: DateTime<Utc>,
    outcome_kind: i16,
    error_code_id: Option<i32>,
    signal_seq: Option<i64>,
    envelope: Option<&[u8]>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    // No outcome of the step can exist: a step's outcome is written once, by
    // the transaction that ends the step (the end of its task run for a step
    // that has one, this function for any other), and every caller ends a
    // step that has not ended, under the run row lock and the workflow run
    // lock.
    let sql = format!(
        "INSERT INTO perennial.{outcomes_leaf} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
    );
    let inserted = execute_unnamed_in(
        tx,
        log,
        "graph_steps_insert_step_outcome",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int8,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &workflow_run_id,
            &recorded_at,
            &signal_seq,
            &step_seq,
            &error_code_id,
            &outcome_kind,
            &retention_class_id,
            &envelope,
        ],
        deadline,
    )
    .await;
    match inserted {
        Ok(()) => Ok(LeafAnswer::Answered(())),
        // The leaf of the outcomes is gone: the end of the step is not written.
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::Statement(err)),
    }
}

/// Owes the notice `run_change` of a run whose published value this wake-up wrote. A function of its
/// own and boxed at its calls: the wake-up futures of this file are large.
async fn owe_run_change_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let owe = OWE_RUN_CHANGE.bind().value(&workflow_run_id).finish();
    let _owed = query_in(tx, log, &owe, deadline).await?;
    Ok(())
}

/// Publishes the output of the step `step_seq` under the name `value_name_id`. Writes
/// in `tx`; it does not commit. [`LeafAnswer::LeafGone`]: the leaf of the published
/// values is gone.
///
/// Errors: the statement failed.
#[allow(clippy::too_many_arguments)]
async fn upsert_published_value_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    pub_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    value_name_id: i32,
    step_seq: i32,
    set_at: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let sql = format!(
        "INSERT INTO perennial.{pub_leaf} AS pv ( \
             workflow_run_id, set_at, value_name_id, step_seq, publish_count, retention_class_id \
         ) VALUES ($1, $2, $3, $4, 1, $5) \
         ON CONFLICT (workflow_run_id, value_name_id, retention_class_id) \
         DO UPDATE SET set_at = EXCLUDED.set_at, step_seq = EXCLUDED.step_seq, \
                       publish_count = pv.publish_count + 1"
    );
    let published = execute_unnamed_in(
        tx,
        log,
        "graph_steps_upsert_published_value",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[
            &workflow_run_id,
            &set_at,
            &value_name_id,
            &step_seq,
            &retention_class_id,
        ],
        deadline,
    )
    .await;
    match published {
        Ok(()) => Ok(LeafAnswer::Answered(())),
        // The leaf of the published values is gone: the value is not published.
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::Statement(err)),
    }
}

/// Fails the step `step_seq` before any work of it exists: its outcome with
/// `error_code` and `message`, and its end in `steps`, `outcomes` and the counters of
/// `run`. Writes in `tx`; it does not commit. [`LeafAnswer::LeafGone`]: the leaf of the
/// outcomes is gone, and nothing changed in memory.
///
/// Errors: a statement failed, or `error_code` is no error code text.
#[allow(clippy::too_many_arguments)]
async fn record_immediate_step_failure_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    outcomes_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    run: &mut WorkflowRunLeafRow,
    reg: &RegistryLookup,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    step_seq: i32,
    error_code: &str,
    message: &str,
    db_now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let err_id = error_code_id_in(tx, log, reg, error_code, deadline).await?;
    let env = encode_step_error_envelope(error_code, Some(message), None);
    let inserted = insert_step_outcome_in(
        tx,
        log,
        outcomes_leaf,
        workflow_run_id,
        retention_class_id,
        step_seq,
        db_now,
        2,
        Some(err_id),
        None,
        Some(&env),
        deadline,
    );
    let LeafAnswer::Answered(()) = inserted.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let error = HeldStepError::as_stored(error_code, Some(message), None);
    outcomes.insert_refusal(step_seq, error, env);
    if let Some(step) = steps.get_mut(&step_seq) {
        step.state = 5;
        step.started_at = None;
        step.input_rank_bound = None;
        step.ended_at = Some(db_now);
        step.ended_rank = Some(run.next_ended_rank);
        step.dirty = true;
    }
    run.next_ended_rank += 1;
    run.failed_steps += 1;
    Ok(LeafAnswer::Answered(()))
}

async fn load_registry_lookup_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_id: i32,
    shape: &DecodedGraphShape,
    deadline: WorkDeadline,
) -> Result<RegistryLookup, BrokerError> {
    let mut reg = RegistryLookup::default();

    let mut task_names: BTreeSet<String> = BTreeSet::new();
    let mut override_queues: BTreeSet<String> = BTreeSet::new();
    let mut child_wf_names: BTreeSet<String> = BTreeSet::new();

    for node in &shape.nodes {
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                task_names.insert(spec.task_name.clone());
                if let Some(q) = &spec.queue_override {
                    override_queues.insert(q.clone());
                }
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                child_wf_names.insert(spec.workflow_name.clone());
            }
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {}
        }
    }

    if !task_names.is_empty() {
        let tn_vec: Vec<String> = task_names.into_iter().collect();
        let rows = query_in(
            tx,
            log,
            &LOAD_TASK_DISPATCH_META.bind().value(&tn_vec).finish(),
            deadline,
        )
        .await?;
        for row in &rows {
            let name: String = column(row, &LOAD_TASK_DISPATCH_META, "name")?;
            let q_prio: Option<i16> = column(row, &LOAD_TASK_DISPATCH_META, "queue_priority")?;
            let default_queue = default_queue_of(
                &name,
                column(row, &LOAD_TASK_DISPATCH_META, "queue_id")?,
                q_prio,
            )?;
            let task_options: Vec<u8> = column(row, &LOAD_TASK_DISPATCH_META, "task_options")?;
            let max_attempts =
                perennial_core_operations::operations::wire::families::sends::resolve::max_attempts_of_options(
                    &task_options,
                )
                .map_err(|failure| {
                    ContractBreach::does_not_decode(
                        format!("the options row of task {name:?}"),
                        format_args!("it does not give the attempts of the task: {failure:?}"),
                    )
                })?;
            reg.tasks.insert(
                name,
                TaskDispatchMeta {
                    task_name_id: column(row, &LOAD_TASK_DISPATCH_META, "task_name_id")?,
                    kind: column(row, &LOAD_TASK_DISPATCH_META, "kind")?,
                    default_queue,
                    execution_mode: column(row, &LOAD_TASK_DISPATCH_META, "execution_mode")?,
                    options_id: column(row, &LOAD_TASK_DISPATCH_META, "options_id")?,
                    max_attempts,
                    run_limit_id: column(row, &LOAD_TASK_DISPATCH_META, "run_limit_id")?,
                    run_limit_scope: column(row, &LOAD_TASK_DISPATCH_META, "run_limit_scope")?,
                    run_limit_name: column(row, &LOAD_TASK_DISPATCH_META, "run_limit_name")?,
                    run_limit_key_field: column(
                        row,
                        &LOAD_TASK_DISPATCH_META,
                        "run_limit_key_field",
                    )?,
                },
            );
        }
    }

    if !override_queues.is_empty() {
        let q_vec: Vec<String> = override_queues.into_iter().collect();
        let rows = query_in(
            tx,
            log,
            &LOAD_QUEUES_BY_NAME.bind().value(&q_vec).finish(),
            deadline,
        )
        .await?;
        for row in &rows {
            let name: String = column(row, &LOAD_QUEUES_BY_NAME, "name")?;
            let qid: i16 = column(row, &LOAD_QUEUES_BY_NAME, "queue_id")?;
            let prio: i16 = column(row, &LOAD_QUEUES_BY_NAME, "priority")?;
            reg.queues_by_name.insert(name, (qid, prio));
        }
    }

    let mut needed_routes: BTreeSet<(i16, i16)> = BTreeSet::new();
    for node in &shape.nodes {
        if let GraphNodeKind::Task(spec) = &node.kind {
            if let Some(meta) = reg.tasks.get(&spec.task_name) {
                if let Some(mode) = meta.execution_mode {
                    let qid = match spec.queue_override.as_deref() {
                        Some(qname) => reg.queues_by_name.get(qname).map(|(q, _)| *q),
                        None => meta.default_queue.map(|queue| queue.queue_id),
                    };
                    if let Some(q) = qid {
                        needed_routes.insert((q, mode));
                    }
                }
            }
        }
    }
    if !needed_routes.is_empty() {
        let qs: Vec<i16> = needed_routes.iter().map(|(q, _)| *q).collect();
        let ms: Vec<i16> = needed_routes.iter().map(|(_, m)| *m).collect();
        let rows = query_in(
            tx,
            log,
            &LOAD_ATTEMPT_ROUTES.bind().value(&qs).value(&ms).finish(),
            deadline,
        )
        .await?;
        for row in &rows {
            let qid: i16 = column(row, &LOAD_ATTEMPT_ROUTES, "queue_id")?;
            let mode: i16 = column(row, &LOAD_ATTEMPT_ROUTES, "execution_mode")?;
            let rid: i32 = column(row, &LOAD_ATTEMPT_ROUTES, "route_id")?;
            reg.attempt_routes.insert((qid, mode), rid);
        }
    }

    if !child_wf_names.is_empty() {
        let cw_vec: Vec<String> = child_wf_names.into_iter().collect();
        let rows = query_in(
            tx,
            log,
            &LOAD_CHILD_WORKFLOW_VERSIONS.bind().value(&cw_vec).finish(),
            deadline,
        )
        .await?;
        for row in &rows {
            let wf_name: String = column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "workflow_name")?;
            reg.child_versions
                .entry(wf_name)
                .or_default()
                .push(ChildVersionDispatchMeta {
                    workflow_version_id: column(
                        row,
                        &LOAD_CHILD_WORKFLOW_VERSIONS,
                        "workflow_version_id",
                    )?,
                    version: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "version")?,
                    form: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "form")?,
                    wake_up_priority: column(
                        row,
                        &LOAD_CHILD_WORKFLOW_VERSIONS,
                        "wake_up_priority",
                    )?,
                    run_limit_id: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_limit_id")?,
                    run_limit_scope: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_limit_scope")?,
                    run_limit_name: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_limit_name")?,
                    run_limit_key_field: column(
                        row,
                        &LOAD_CHILD_WORKFLOW_VERSIONS,
                        "run_limit_key_field",
                    )?,
                    route_id: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "route_id")?,
                    run_deadline: child_run_deadline(row)?,
                });
        }
    }

    let sig_rows = query_in(
        tx,
        log,
        &LOAD_SIGNAL_NAMES_FOR_WORKFLOW
            .bind()
            .value(&workflow_id)
            .finish(),
        deadline,
    )
    .await?;
    for row in &sig_rows {
        let id: i32 = column(row, &LOAD_SIGNAL_NAMES_FOR_WORKFLOW, "signal_name_id")?;
        let name: String = column(row, &LOAD_SIGNAL_NAMES_FOR_WORKFLOW, "name")?;
        reg.signal_ids_by_name.insert(name, id);
    }

    let pub_rows = query_in(
        tx,
        log,
        &LOAD_PUBLISHED_VALUE_NAMES_FOR_WORKFLOW
            .bind()
            .value(&workflow_id)
            .finish(),
        deadline,
    )
    .await?;
    for row in &pub_rows {
        let id: i32 = column(
            row,
            &LOAD_PUBLISHED_VALUE_NAMES_FOR_WORKFLOW,
            "value_name_id",
        )?;
        let name: String = column(row, &LOAD_PUBLISHED_VALUE_NAMES_FOR_WORKFLOW, "name")?;
        reg.published_ids_by_name.insert(name, id);
    }

    let wanted_codes: Vec<String> = vec![
        BuiltInCode::RunLimitFull.as_str().to_owned(),
        BuiltInCode::ChildDepthLimitReached.as_str().to_owned(),
        BuiltInCode::SignalWaitTimedOut.as_str().to_owned(),
        CancelCause::CancelledByWorkflowEnding.as_str().to_owned(),
        CancelCause::CancelledByOperator.as_str().to_owned(),
        perennial_core_model::catalog::DeadlineCause::DeadlinePassedBeforeAttempt
            .as_str()
            .to_owned(),
        "END_JOIN_NOT_MET".to_owned(),
    ];
    let code_rows = query_in(
        tx,
        log,
        &LOAD_ERROR_CODES_BY_NAME
            .bind()
            .value(&wanted_codes)
            .finish(),
        deadline,
    )
    .await?;
    for row in &code_rows {
        let code: String = column(row, &LOAD_ERROR_CODES_BY_NAME, "code")?;
        let id: i32 = column(row, &LOAD_ERROR_CODES_BY_NAME, "error_code_id")?;
        reg.error_code_ids.insert(code, id);
    }

    Ok(reg)
}

/// The quarantine of the first node whose target the registry does not hold:
/// a task, its queue or its claim route, a child workflow version (a deployment
/// cause of the node's start), or a signal name that the workflow does not declare
/// (a build problem). Pure.
fn validate_registry_targets(
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
) -> Option<QuarantineDetail> {
    let deployment = |step_seq: i32, deploy_code: DeployCode| {
        Some(QuarantineDetail::StepStartDeploymentProblem {
            step_seq,
            call: StepCallKind::GraphNode,
            deploy_code,
        })
    };
    for node in &shape.nodes {
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                if let Err(deploy_code) = reg.resolve_task_route(spec) {
                    return deployment(node.step_seq, deploy_code);
                }
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                if reg
                    .resolve_child_version(&spec.workflow_name, spec.version)
                    .is_none()
                {
                    return deployment(node.step_seq, DeployCode::WorkflowVersionNotRegistered);
                }
            }
            GraphNodeKind::SignalWait(spec) => {
                if !reg.signal_ids_by_name.contains_key(&spec.signal_name) {
                    return Some(QuarantineDetail::graph_build_refused(std::iter::once(
                        DetailProblem::new(
                            "SIGNAL_NOT_DECLARED",
                            &format!(
                                "step {} ({}) waits for the signal {:?}, which the workflow does not declare",
                                node.step_seq, node.node_id, spec.signal_name
                            ),
                        ),
                    )));
                }
            }
            GraphNodeKind::Sleep(_) | GraphNodeKind::Join => {}
        }
        if let Some(name) = node.kind.publish_as() {
            if !reg.published_ids_by_name.contains_key(name) {
                return Some(QuarantineDetail::graph_build_refused(std::iter::once(
                    DetailProblem::new(
                        InvalidCallCode::PublishedValueNotDeclared.as_str(),
                        &format!(
                            "step {} ({}) publishes its output as {name:?}, which the workflow \
                             does not declare",
                            node.step_seq, node.node_id
                        ),
                    ),
                )));
            }
        }
    }
    None
}

/// The registry id of the error code `code`: from the codes that the slice read
/// with the registry, else from [`lookup_error_code_id_in`], which registers a new
/// one.
///
/// Errors: `code` is no error code text, or a statement failed.
async fn error_code_id_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    reg: &RegistryLookup,
    code: &str,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    match reg.error_code_ids.get(code) {
        Some(id) => Ok(*id),
        None => {
            let code = stored_error_code_of(code, "a failed step of a graph run")?;
            lookup_error_code_id_in(tx, log, &code, deadline).await
        }
    }
}

// ---------------------------------------------------------------------------
// Graph Signal-Wait Matching Helpers (`kind = 6`)
// ---------------------------------------------------------------------------

/// Gives the signal `signal_seq` to the first open signal wait that takes it, and
/// gives that step; `None` when no open wait takes the signal. Writes in `tx`; it does
/// not commit. A leaf of the signals, of the outcomes or of the published values that is
/// gone is [`LeafAnswer::LeafGone`].
///
/// Errors: a statement failed, or a row does not decode.
#[allow(clippy::too_many_arguments)]
async fn try_match_graph_signal_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    outcomes_leaf: &str,
    pub_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    signal_seq: i64,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    open_waits: &mut BTreeMap<i32, (i16, Option<DateTime<Utc>>)>,
    published_value_ids: &mut Vec<i32>,
    db_now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<i32>>, BrokerError> {
    let sql = format!(
        "SELECT signal_name_id, match_key_digest, arrived_at, consumed_by_step_seq \
         FROM perennial.{signals_leaf} \
         WHERE workflow_run_id = $1 AND signal_seq = $2 AND retention_class_id = $3"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "graph_steps_read_signal_row",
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
        Ok(r) => r,
        // The leaf of the signals is gone: no wait gets this signal.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(LeafAnswer::Answered(None));
    };
    let consumed: Option<i32> =
        row.try_get("consumed_by_step_seq")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_steps_read_signal_row",
                column: "consumed_by_step_seq",
                cause,
            })?;
    if consumed.is_some() {
        return Ok(LeafAnswer::Answered(None));
    }
    let sig_name_id: i32 =
        row.try_get("signal_name_id")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_steps_read_signal_row",
                column: "signal_name_id",
                cause,
            })?;
    let match_key: Option<Uuid> =
        row.try_get("match_key_digest")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_steps_read_signal_row",
                column: "match_key_digest",
                cause,
            })?;
    let arrived_at: DateTime<Utc> =
        row.try_get("arrived_at")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_steps_read_signal_row",
                column: "arrived_at",
                cause,
            })?;

    // Find first open graph signal wait in ascending `step_seq` order matching name, key, and due_at > arrived_at.
    let matched_step = steps
        .values()
        .find(|s| {
            s.kind == 6
                && s.state == 3
                && s.signal_wait.is_some_and(|wait| {
                    wait.signal_name_id == sig_name_id && wait.match_key_digest == match_key
                })
                && s.due_at.is_none_or(|d| arrived_at < d)
        })
        .map(|s| s.step_seq);

    let Some(step_seq) = matched_step else {
        return Ok(LeafAnswer::Answered(None));
    };

    let consume_sql = format!(
        "UPDATE perennial.{signals_leaf} \
         SET consumed_by_step_seq = $4 \
         WHERE workflow_run_id = $1 \
           AND signal_seq = $2 \
           AND retention_class_id = $3 \
           AND consumed_by_step_seq IS NULL \
         RETURNING signal_seq, signal_name_id, dedup_digest, arrived_at"
    );
    let updated_rows = query_unnamed_in(
        tx,
        log,
        "graph_steps_consume_signal",
        &consume_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &workflow_run_id,
            &signal_seq,
            &retention_class_id,
            &step_seq,
        ],
        deadline,
    )
    .await?;
    let Some(consumed_row) = first_row(updated_rows) else {
        return Ok(LeafAnswer::Answered(None));
    };
    record_signal_consumed_event_in(
        tx,
        log,
        signals_leaf,
        &ConsumedGraphSignal {
            workflow_run_id,
            retention_class_id,
            step_seq,
            at: db_now,
        },
        &consumed_row,
        deadline,
    )
    .await?;

    let _ = execute_in(
        tx,
        log,
        &DELETE_OPEN_WAITS
            .bind()
            .value(&workflow_run_id)
            .value(&vec![step_seq])
            .finish(),
        deadline,
    )
    .await?;
    open_waits.remove(&step_seq);

    let inserted = insert_step_outcome_in(
        tx,
        log,
        outcomes_leaf,
        workflow_run_id,
        retention_class_id,
        step_seq,
        db_now,
        1,
        None,
        Some(signal_seq),
        None,
        deadline,
    );
    let LeafAnswer::Answered(()) = inserted.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    outcomes.insert(step_seq, HeldStepValue::TookSignal { signal_seq });

    if let Some(node) = shape.node(step_seq) {
        if let Some(pub_name) = node.kind.publish_as() {
            let val_id = reg.declared_value_name_id(workflow_run_id, step_seq, pub_name)?;
            let published = upsert_published_value_in(
                tx,
                log,
                pub_leaf,
                workflow_run_id,
                retention_class_id,
                val_id,
                step_seq,
                db_now,
                deadline,
            );
            let LeafAnswer::Answered(()) = published.await? else {
                return Ok(LeafAnswer::LeafGone);
            };
            published_value_ids.push(val_id);
        }
    }

    Ok(LeafAnswer::Answered(Some(step_seq)))
}

/// The facts of the step that consumes a buffered signal of a graph run.
struct ConsumedGraphSignal {
    workflow_run_id: Uuid,
    retention_class_id: i16,
    step_seq: i32,
    at: DateTime<Utc>,
}

/// Writes the workflow run event of a consumed signal (event kind 11) and its
/// feed event, as the durable path does: the data holds the signal name id,
/// the dedup digest and the signal seq. `consumed_row` is the row that the
/// consuming update returned.
async fn record_signal_consumed_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    consumed: &ConsumedGraphSignal,
    consumed_row: &tokio_postgres::Row,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let name_id: i32 = consumed_row
        .try_get("signal_name_id")
        .map_err(|cause| signal_row_column_error("signal_name_id", cause))?;
    let dedup: Uuid = consumed_row
        .try_get("dedup_digest")
        .map_err(|cause| signal_row_column_error("dedup_digest", cause))?;
    let arrived_at: DateTime<Utc> = consumed_row
        .try_get("arrived_at")
        .map_err(|cause| signal_row_column_error("arrived_at", cause))?;
    let signal_seq: i64 = consumed_row
        .try_get("signal_seq")
        .map_err(|cause| signal_row_column_error("signal_seq", cause))?;
    let mut data = Vec::with_capacity(28);
    data.extend_from_slice(&name_id.to_be_bytes());
    data.extend_from_slice(dedup.as_bytes());
    data.extend_from_slice(&signal_seq.to_be_bytes());
    let event_leaf = signals_leaf.replacen(
        "perennial_workflow_run_signals",
        "perennial_workflow_run_events",
        1,
    );
    let _event_seq = insert_durable_workflow_event_in(
        tx,
        log,
        &event_leaf,
        (consumed.workflow_run_id, consumed.retention_class_id),
        &DurableWorkflowEvent {
            at: resolved_signal_event_at(consumed.at, arrived_at),
            kind: WorkflowEventKind::SignalConsumed,
            code: None,
            step_seq: Some(consumed.step_seq),
            data: Some(&data),
            state_after: None,
        },
        deadline,
    )
    .await?;
    Ok(())
}

fn signal_row_column_error(column: &'static str, cause: tokio_postgres::Error) -> RowDecodeError {
    RowDecodeError::Column {
        statement: "graph_steps_consume_signal",
        column,
        cause,
    }
}

/// Gives the oldest buffered signal of the name and key of `sig_spec` to the starting
/// step `step_seq`, and says whether there was one. Writes in `tx`; it does not commit.
/// A leaf of the signals, of the outcomes or of the published values that is gone is
/// [`LeafAnswer::LeafGone`], never "no signal".
///
/// Errors: a statement failed, or a row does not decode.
#[allow(clippy::too_many_arguments)]
async fn try_consume_buffered_signal_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    outcomes_leaf: &str,
    pub_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    step_seq: i32,
    sig_spec: &perennial_core_store::workflow_engine::graph_runtime::GraphSignalWaitNodeSpec,
    reg: &RegistryLookup,
    due_at: DateTime<Utc>,
    db_now: DateTime<Utc>,
    outcomes: &mut StepOutcomes,
    published_value_ids: &mut Vec<i32>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<bool>, BrokerError> {
    let Some(&sig_name_id) = reg.signal_ids_by_name.get(&sig_spec.signal_name) else {
        return Ok(LeafAnswer::Answered(false));
    };

    let match_key_digest = waited_key_digest(step_seq, sig_spec.match_key)?;
    let (sql, params): (String, Vec<ParameterType>) = match match_key_digest {
        Some(_) => (
            format!(
                "SELECT signal_seq \
                 FROM perennial.{signals_leaf} \
                 WHERE workflow_run_id = $1 \
                   AND retention_class_id = $2 \
                   AND signal_name_id = $3 \
                   AND match_key_digest = $4 \
                   AND consumed_by_step_seq IS NULL \
                   AND arrived_at < $5 \
                 ORDER BY match_key_digest, signal_seq \
                 LIMIT 1"
            ),
            vec![
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Uuid,
                ParameterType::Timestamptz,
            ],
        ),
        None => (
            format!(
                "SELECT signal_seq \
                 FROM perennial.{signals_leaf} \
                 WHERE workflow_run_id = $1 \
                   AND retention_class_id = $2 \
                   AND signal_name_id = $3 \
                   AND match_key_digest IS NULL \
                   AND consumed_by_step_seq IS NULL \
                   AND arrived_at < $4 \
                 ORDER BY match_key_digest, signal_seq \
                 LIMIT 1"
            ),
            vec![
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Timestamptz,
            ],
        ),
    };

    let rows = match match_key_digest {
        Some(mk) => {
            query_unnamed_in(
                tx,
                log,
                "graph_steps_find_buffered_signal_keyed",
                &sql,
                &params,
                &[
                    &workflow_run_id,
                    &retention_class_id,
                    &sig_name_id,
                    &mk,
                    &due_at,
                ],
                deadline,
            )
            .await
        }
        None => {
            query_unnamed_in(
                tx,
                log,
                "graph_steps_find_buffered_signal",
                &sql,
                &params,
                &[&workflow_run_id, &retention_class_id, &sig_name_id, &due_at],
                deadline,
            )
            .await
        }
    };
    let rows = match rows {
        Ok(r) => r,
        // The leaf of the signals is gone: the step cannot start.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(LeafAnswer::Answered(false));
    };
    let signal_seq: i64 = row
        .try_get("signal_seq")
        .map_err(|cause| RowDecodeError::Column {
            statement: "graph_steps_find_buffered_signal",
            column: "signal_seq",
            cause,
        })?;

    let consume_sql = format!(
        "UPDATE perennial.{signals_leaf} \
         SET consumed_by_step_seq = $4 \
         WHERE workflow_run_id = $1 \
           AND signal_seq = $2 \
           AND retention_class_id = $3 \
           AND consumed_by_step_seq IS NULL \
         RETURNING signal_seq, signal_name_id, dedup_digest, arrived_at"
    );
    let updated_rows = query_unnamed_in(
        tx,
        log,
        "graph_steps_consume_buffered_signal",
        &consume_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &workflow_run_id,
            &signal_seq,
            &retention_class_id,
            &step_seq,
        ],
        deadline,
    )
    .await?;
    let Some(consumed_row) = first_row(updated_rows) else {
        return Ok(LeafAnswer::Answered(false));
    };
    record_signal_consumed_event_in(
        tx,
        log,
        signals_leaf,
        &ConsumedGraphSignal {
            workflow_run_id,
            retention_class_id,
            step_seq,
            at: db_now,
        },
        &consumed_row,
        deadline,
    )
    .await?;

    let inserted = insert_step_outcome_in(
        tx,
        log,
        outcomes_leaf,
        workflow_run_id,
        retention_class_id,
        step_seq,
        db_now,
        1,
        None,
        Some(signal_seq),
        None,
        deadline,
    );
    let LeafAnswer::Answered(()) = inserted.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    outcomes.insert(step_seq, HeldStepValue::TookSignal { signal_seq });

    if let Some(pub_name) = sig_spec.publish_as.as_deref() {
        let val_id = reg.declared_value_name_id(workflow_run_id, step_seq, pub_name)?;
        let published = upsert_published_value_in(
            tx,
            log,
            pub_leaf,
            workflow_run_id,
            retention_class_id,
            val_id,
            step_seq,
            db_now,
            deadline,
        );
        let LeafAnswer::Answered(()) = published.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        published_value_ids.push(val_id);
    }

    Ok(LeafAnswer::Answered(true))
}

/// Loads the stored payloads of the signals `signal_seqs` of `run`, by their seqs,
/// in one statement. A signal with no row is not in the answer. A leaf of the signals
/// that is gone is [`LeafAnswer::LeafGone`], never an empty map. Reads only.
///
/// Errors: the statement failed, or a row does not decode.
async fn load_signal_payloads_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    run: WorkflowRunLocation,
    signal_seqs: &[i64],
    deadline: WorkDeadline,
) -> Result<LeafAnswer<BTreeMap<i64, Vec<u8>>>, BrokerError> {
    const STATEMENT: &str = "graph_steps_load_signal_payloads";
    if signal_seqs.is_empty() {
        return Ok(LeafAnswer::Answered(BTreeMap::new()));
    }
    let sql = format!(
        "SELECT signal_seq, payload FROM perennial.{signals_leaf} \
         WHERE workflow_run_id = $1 AND signal_seq = ANY($2) AND retention_class_id = $3"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        STATEMENT,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8Array,
            ParameterType::Int2,
        ],
        &[&run.workflow_run_id, &signal_seqs, &run.retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        // The leaf of the signals is gone: the input has no payload to take.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let not_read = |column: &'static str, cause| RowDecodeError::Column {
        statement: STATEMENT,
        column,
        cause,
    };
    let mut payloads = BTreeMap::new();
    for row in &rows {
        let signal_seq: i64 = row
            .try_get("signal_seq")
            .map_err(|cause| not_read("signal_seq", cause))?;
        let payload: Vec<u8> = row
            .try_get("payload")
            .map_err(|cause| not_read("payload", cause))?;
        let _one_row_each = payloads.insert(signal_seq, payload);
    }
    Ok(LeafAnswer::Answered(payloads))
}

/// Loads the stored payload of the signal `signal_seq` of the run; `None` when the leaf
/// has no row of it. A leaf of the signals that is gone is [`LeafAnswer::LeafGone`].
/// Reads only.
///
/// Errors: the statement failed, or the row does not decode.
async fn load_signal_payload_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    signal_seq: i64,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<Vec<u8>>>, BrokerError> {
    let sql = format!(
        "SELECT payload FROM perennial.{signals_leaf} \
         WHERE workflow_run_id = $1 AND signal_seq = $2 AND retention_class_id = $3"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "graph_steps_load_signal_payload",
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
        Ok(r) => r,
        // The leaf of the signals is gone: the value of this signal is gone with it.
        Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(LeafAnswer::Answered(None));
    };
    let payload: Vec<u8> = row
        .try_get("payload")
        .map_err(|cause| RowDecodeError::Column {
            statement: "graph_steps_load_signal_payload",
            column: "payload",
            cause,
        })?;
    Ok(LeafAnswer::Answered(Some(payload)))
}

mod commands;
mod drain;
mod due_waits;
mod inbox;
mod limit_keys;
mod limit_prelock;
mod root_dispatch;
pub mod run_steps;
mod slice;
mod slice_end;
mod starts;
mod step_flush;
mod step_outcomes;

#[cfg(test)]
mod missing_facts_tests;

#[cfg(test)]
mod root_dispatch_tests;

#[cfg(test)]
mod set_writes_tests;

#[cfg(test)]
mod signal_wait_tests;

#[cfg(any(test, feature = "test-support"))]
pub mod test_graphs;

#[cfg(test)]
mod upstream_outcome_tests {
    use super::*;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphEndRule, GraphNodeKind, ShapeNodeMeta,
    };

    const RELEASED: i16 = 8;

    fn shape() -> DecodedGraphShape {
        DecodedGraphShape {
            shape_id: 1,
            shape_digest: Uuid::nil(),
            created_at: DateTime::from_timestamp_micros(0).expect("time"),
            nodes: vec![ShapeNodeMeta {
                step_seq: 1,
                node_id: "child".to_owned(),
                kind: GraphNodeKind::Join,
                waits_for: None,
                hook_target_ids: Vec::new(),
            }],
            outgoing_edges: BTreeMap::new(),
            policy: GraphEndRule::all_of(None, Vec::new()),
        }
    }

    fn released_step(
        child_workflow_run_id: Option<Uuid>,
        ended_at: Option<DateTime<Utc>>,
    ) -> BTreeMap<i32, StepRow> {
        let step = StepRow {
            step_seq: 1,
            kind: 4,
            state: RELEASED,
            state_in_leaf: RELEASED,
            task_run_id: None,
            child_workflow_run_id,
            due_at: None,
            started_at: None,
            ended_at,
            ended_rank: Some(0),
            input_rank_bound: None,
            remaining_dependencies: 0,
            succeeded_dependencies: 0,
            failed_dependencies: 0,
            static_input: StaticInput::Held(None),
            limit_key_digest: None,
            signal_wait: None,
            dirty: false,
        };
        BTreeMap::from([(1, step)])
    }

    fn outcomes_of<'a>(
        shape: &'a DecodedGraphShape,
        steps: &BTreeMap<i32, StepRow>,
        outcomes: &'a StepOutcomes,
        signal_payloads: &'a HashMap<i32, Vec<u8>>,
        cancelled: &HashMap<i32, CancelCause>,
    ) -> Result<HashMap<i32, UpstreamOutcomeRef<'a>>, QuarantineDetail> {
        let binding = NodeInputBinding::NodeOutcome {
            field: "child".to_owned(),
            source_step_seq: 1,
        };
        build_upstream_outcome_map(
            shape,
            steps,
            outcomes,
            signal_payloads,
            cancelled,
            1,
            &[binding],
        )
    }

    #[test]
    fn a_released_step_is_an_upstream_outcome_with_its_child_run_and_release_time() {
        let child_run = Uuid::from_u128(9);
        let parent_ended_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let shape = shape();
        let steps = released_step(Some(child_run), Some(parent_ended_at));
        let empty_outcomes = StepOutcomes::that_found_no_value_of(1);
        let empty_signals = HashMap::new();
        let empty_cancelled = HashMap::new();
        let map = outcomes_of(
            &shape,
            &steps,
            &empty_outcomes,
            &empty_signals,
            &empty_cancelled,
        )
        .expect("readable");
        assert_eq!(
            map[&1],
            UpstreamOutcomeRef::KeptRunning {
                node_id: "child",
                step_seq: 1,
                child_run,
                parent_ended_at,
            }
        );
    }

    /// The engine once gave a downstream step the made-up code `STEP_FAILED`.
    #[test]
    fn a_failed_step_without_its_error_envelope_is_an_unreadable_record_not_step_failed() {
        let ended_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let shape = shape();
        let mut steps = released_step(None, Some(ended_at));
        let step = steps.get_mut(&1).expect("the step");
        step.kind = 1;
        step.state = 5;
        step.state_in_leaf = 5;
        let empty_outcomes = StepOutcomes::that_found_no_value_of(1);
        let empty_signals = HashMap::new();
        let empty_cancelled = HashMap::new();
        let refused = outcomes_of(
            &shape,
            &steps,
            &empty_outcomes,
            &empty_signals,
            &empty_cancelled,
        )
        .expect_err("a refusal");
        match refused {
            QuarantineDetail::RecordUnreadable {
                record: UnreadableRecord::StepOutcome,
                cause,
            } => assert!(
                cause.as_str().contains("failed step 1"),
                "{}",
                cause.as_str()
            ),
            other => panic!("expected an unreadable step outcome, got {other:?}"),
        }
    }

    /// A lost value is never given to the next step as `null`.
    #[test]
    fn a_succeeded_task_step_without_its_value_is_an_unreadable_record_and_not_null() {
        let ended_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let shape = shape();
        let mut steps = released_step(None, Some(ended_at));
        let step = steps.get_mut(&1).expect("the step");
        step.kind = 1;
        step.state = 4;
        step.state_in_leaf = 4;
        let empty_outcomes = StepOutcomes::that_found_no_value_of(1);
        let refused = outcomes_of(
            &shape,
            &steps,
            &empty_outcomes,
            &HashMap::new(),
            &HashMap::new(),
        )
        .expect_err("a refusal");
        assert!(
            matches!(
                &refused,
                QuarantineDetail::RecordUnreadable {
                    record: UnreadableRecord::StepOutcome,
                    cause,
                } if cause.as_str().contains("succeeded step 1")
            ),
            "{refused:?}"
        );
    }

    /// `build_upstream_outcome_map` borrows stored envelopes, signal payloads,
    /// and node ids directly (0 bytes copied, 0 `String` clones).
    #[test]
    fn build_upstream_outcome_map_borrows_envelopes_and_node_ids_without_copying() {
        let shape = shape();
        let ended_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let mut steps = released_step(None, Some(ended_at));
        let step = steps.get_mut(&1).expect("step 1");
        step.kind = 1;
        step.state = 4;
        step.state_in_leaf = 4;

        let mut payload = vec![0x00, b'"'];
        payload.extend(std::iter::repeat_n(b'a', 64 * 1024));
        payload.push(b'"');
        let expected_ptr = payload.as_ptr();
        let mut outcomes = StepOutcomes::default();
        outcomes.insert(1, HeldStepValue::Succeeded(payload.into()));
        let signals = HashMap::new();
        let cancelled = HashMap::new();
        let map = outcomes_of(&shape, &steps, &outcomes, &signals, &cancelled).expect("ok");
        match map[&1] {
            UpstreamOutcomeRef::Succeeded { stored_value, .. } => {
                assert_eq!(
                    stored_value.as_ptr(),
                    expected_ptr,
                    "succeeded outcome bytes must be borrowed without copying"
                );
            }
            other => panic!("expected Succeeded, got {other:?}"),
        }

        // Skipped step borrows node_id directly from shape without cloning String.
        steps.get_mut(&1).expect("step 1").state = 6;
        let expected_node_id_ptr = shape.node(1).expect("node 1").node_id.as_ptr();
        let skipped = outcomes_of(&shape, &steps, &outcomes, &signals, &cancelled).expect("ok");
        match skipped[&1] {
            UpstreamOutcomeRef::Skipped { node_id, .. } => {
                assert_eq!(
                    node_id.as_ptr(),
                    expected_node_id_ptr,
                    "node_id must be borrowed directly from shape"
                );
            }
            other => panic!("expected Skipped, got {other:?}"),
        }
    }

    /// Stage 1 run reads and ended-child reads omit `input`, origin lineage,
    /// and the correlated `perennial_schedule_names` subquery.
    #[test]
    fn stage1_and_ended_child_queries_omit_input_lineage_and_schedule_subquery() {
        let probe_sql = build_run_stage_probe_sql("perennial_workflow_runs_p0");
        let slice_sql = build_run_select_sql("perennial_workflow_runs_p0", true);
        let child_sql = build_ended_child_sql("perennial_workflow_runs_p0");
        for (name, sql) in [
            ("probe", probe_sql.as_str()),
            ("slice", slice_sql.as_str()),
            ("ended_child", child_sql.as_str()),
        ] {
            assert!(
                !sql.contains("input"),
                "{name} must not select input: {sql}"
            );
            assert!(
                !sql.contains("perennial_schedule_names"),
                "{name} must not run schedule_name subquery: {sql}"
            );
            assert!(
                !sql.contains("hook_of_workflow_run_id"),
                "{name} must not select Stage 2 lineage columns: {sql}"
            );
        }
        assert!(
            !probe_sql.contains("result_or_error"),
            "probe must not select result_or_error"
        );
    }

    #[test]
    fn a_released_step_without_its_child_run_or_release_time_is_an_unreadable_record() {
        let parent_ended_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let shape = shape();
        let empty_outcomes = StepOutcomes::that_found_no_value_of(1);
        let empty_signals = HashMap::new();
        let empty_cancelled = HashMap::new();
        for steps in [
            released_step(None, Some(parent_ended_at)),
            released_step(Some(Uuid::from_u128(9)), None),
        ] {
            let refused = outcomes_of(
                &shape,
                &steps,
                &empty_outcomes,
                &empty_signals,
                &empty_cancelled,
            )
            .expect_err("a refusal");
            assert!(
                matches!(
                    refused,
                    QuarantineDetail::RecordUnreadable {
                        record: UnreadableRecord::StepOutcome,
                        ..
                    }
                ),
                "{refused:?}"
            );
        }
    }
}

/// The test installs a span sink, which is one for the whole process, so it runs in its own.
#[cfg(test)]
mod trace_end_tests {
    use super::*;
    use perennial_core_db::db_test_support::own_process::OwnProcess;

    const OWN_PROCESS: OwnProcess =
        OwnProcess::of_module("durable::graph_steps::trace_end_tests", "te_");

    #[test]
    fn the_test_with_a_span_sink_runs_in_a_process_of_its_own() {
        OWN_PROCESS.run_module();
    }

    #[tokio::test]
    async fn an_already_ended_run_end_emits_no_second_run_span() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let captured = perennial_core_telemetry::telemetry::hierarchy::capture_into();
        let harness =
            crate::durable_test_support::graph_harness::GraphTestHarness::default_harness().await;
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let run_row = harness
            .db
            .client()
            .query_one(
                "SELECT run_trace_id, run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
                &[&run],
            )
            .await
            .expect("run row");
        let run_trace_id: Uuid = run_row.get(0);
        let run_span_id: i64 = run_row.get(1);
        let spans_of_run = || {
            captured
                .lock()
                .expect("capture")
                .iter()
                .filter(|span| span.trace_id == run_trace_id)
                .cloned()
                .collect::<Vec<_>>()
        };
        let begun = harness.begin_next_wake_up_of("wf.main").await;
        let end = GraphRunEnd {
            end_state: 7,
            result_or_error: None,
            ending_task_policy: None,
            ending_cause: 8,
            steps_recorded: 0,
            decided_for: EndDecidedFor::OpenRun,
        };
        let first = finish_end_workflow_run(
            &harness.pool,
            StatementLog::Off,
            &begun,
            "perennial_workflow_runs",
            end.clone(),
            None,
        )
        .await
        .expect("the first end");
        assert!(matches!(
            first.outcome,
            GraphWakeUpOutcome::Completed { .. }
        ));
        let after_first = spans_of_run();
        let second = finish_end_workflow_run(
            &harness.pool,
            StatementLog::Off,
            &begun,
            "perennial_workflow_runs",
            end,
            None,
        )
        .await
        .expect("the second end");
        assert!(matches!(
            second.outcome,
            GraphWakeUpOutcome::AlreadyEnded { .. }
        ));
        let after_second = spans_of_run();
        assert_eq!(
            after_second.len(),
            after_first.len(),
            "an already ended run emits no second span"
        );
        assert_eq!(
            after_second
                .iter()
                .filter(|span| span.span_id == run_span_id)
                .count(),
            1,
            "one run span"
        );
        harness.teardown().await;
    }
}
