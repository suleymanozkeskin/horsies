//! 0.9.0 graph wake-up execution engine, first-wake-up build (`build_stage 2 -> 1`),
//! join evaluation, skip propagation, task/sleep/signal-wait/child dispatch,
//! ending drain, graph operator commands, and due-timer wake-up pass.
//!
//! Transaction and lock-order invariants:
//! - Every slice transaction acquires locks strictly in global order:
//!   1. `horsies_workflow_runs_<leaf>` row `FOR UPDATE` (predicate names BOTH
//!      `id` and `retention_class_id`).
//!   2. Workflow run advisory lock `X(R)` (`1213354823`).
//!   3. Shape lock `S(shape_id)` (`1213354824`, stage-2 build only).
//!   4. Run-limit key advisory locks `1213354828` in ascending second-key order
//!      for all task/child dispatches and task cancellations in this slice.
//!   5. In-flight table rows (`horsies_workflow_run_inbox`, `horsies_attempt_queue`,
//!      `horsies_wake_up_queue`, `horsies_workflow_run_open_waits`,
//!      `horsies_workflow_run_ready_steps`).
//! - Terminal workflow ending delegates exclusively to `horsies_end_workflow_run`
//!   in its own fenced commit after `open_steps == 0`.
//! - Cancelling waiting/claimed/parked/limit-waiting step tasks delegates
//!   exclusively to `horsies_end_task_run_batch` (`ended_by = 4`).
//! - Every `INSERT INTO horsies_task_runs`, `horsies_workflow_runs`, and
//!   `horsies_workflow_run_events` writes its matching `horsies_feed_pending`
//!   group atomically in the same SQL statement.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, first_row, one_row, query_in, query_on,
    query_unnamed_in, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::registries::{RunLimitScope, WorkflowForm, WorkflowRunDeadline};
use crate::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use crate::broker::workflow_reads::{WorkflowRunLocation, WorkflowStepState};
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, DeployCode, EndingTaskPolicy, InvalidCallCode,
    QuarantineReason, WorkflowEventKind, WorkflowOrigin, WorkflowRunState,
};
use crate::core::defaults::{
    DEFAULT_STORED_VALUE_LIMIT_BYTES, LOCK_NS_LIMIT_KEY, LOCK_NS_WORKFLOW_RUN,
};
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRoot, ValueCodec, CODEC_HEADER_PLAIN,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, Transaction, TypedStatement,
    WorkDeadline,
};
use crate::test_runtime::{crash_site, CrashPoint};
use crate::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_end_join_not_met_envelope, encode_plain_null_bytes,
    encode_step_error_envelope, is_step_error_envelope, EndJoinNotMetDetail, UpstreamStepOutcome,
};
use crate::workflow_engine::child_failure::{child_run_failure_in, ChildRunFailure, EndedChild};
use crate::workflow_engine::durable::step_hooks::hook_detail_target;
use crate::workflow_engine::durable::{
    insert_durable_workflow_event_in, resolved_signal_event_at, DurableWorkflowEvent,
};
use crate::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use crate::workflow_engine::graph_runtime::{
    encode_graph_shape, load_graph_shape_in, persist_and_lock_graph_shape_in,
    validate_graph_blueprint, ChildAtParentEnd, DecodedGraphShape, GraphBlueprint,
    GraphBuildContext, GraphBuildFailure, GraphBuilderRegistry, GraphNodeKind, GraphTaskNodeSpec,
    GraphValidationProblem, ShapePersistOutcome, DEFAULT_SHAPE_TRIES,
};
use crate::workflow_engine::graph_step_definitions::nodes_outside_step_definitions_on;
use crate::workflow_engine::hooks::model::{DeclaredEndHooks, EndHookList, HookOwnerRun};
use crate::workflow_engine::hooks::read::shape_node_hooks;
use crate::workflow_engine::hooks::resolve::resolve_end_hook_input_text_in;
use crate::workflow_engine::hooks::run_end::{
    end_workflow_run_in, EndLimitLocks, EndingWakeUp, WorkflowRunEnd, WorkflowRunEndWrite,
};
use crate::workflow_engine::hooks::steps::StepHookPlan;
use crate::workflow_engine::hooks::target_ids::{
    resolve_end_hook_targets_on, EndHookDeclarationRefusal, HookTargetCache, ResolveEndHooksError,
};
use crate::workflow_engine::join_tree::{
    collect_unsatisfied_leaf_steps, evaluate_join_tree, JoinEval,
};
use crate::workflow_engine::limit_keying::{RegisteredLimitColumns, TargetRunLimit};
use crate::workflow_engine::quarantine::{
    self, quarantine_run_in, CodePlace, DetailProblem, DetailText, QuarantineDetail,
    QuarantineRequest, QuarantineWrite, StepCallKind, UnreadableRecord, WakeUpFence,
};
use crate::workflow_engine::run_ending::{ending_command_policy, EndingFacts, EnterEndingAnswer};
use crate::workflow_engine::step_events::{
    events_leaf_of, record_duplicate_inbox_item_in, DroppedInboxKind, StepEventScope,
};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use crate::workflow_engine::wake_up::{
    rearm_wake_up, suspend_wake_up, yield_wake_up, BegunWakeUp, CleanReleaseOutcome,
    RearmWakeUpRequest, SuspendWakeUpRequest, WakeUpReleaseOutcome, YieldWakeUpRequest,
};
pub(crate) use root_dispatch::owe_start_notices_on_routes_in;
#[cfg(test)]
pub(crate) use root_dispatch::ROOT_ROUTE_NOTICES_OWE;
use root_dispatch::{
    prepare_child_root_in, prepare_task_root_in, write_root_starts_in, PendingRootStarts,
    RootStartContext,
};
use step_flush::{flush_dirty_steps_and_run_in, FlushedRun, StepRowsInLeaf};

/// Default maximum new steps started in a single graph wake-up slice (`WAKE_UP_STARTS`).
pub const DEFAULT_WAKE_UP_STARTS: usize = 64;

// ---------------------------------------------------------------------------
// Prepared SQL Statements
// ---------------------------------------------------------------------------

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "graph_steps_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_WORKFLOW_RUNS_SHARED_ASC: TypedStatement = TypedStatement::new(
    "graph_steps_lock_workflow_runs_shared_asc",
    "SELECT pg_advisory_xact_lock_shared($1, k) \
     FROM ( \
         SELECT DISTINCT horsies.horsies_workflow_run_lock_key(id) AS k \
         FROM unnest($2::uuid[]) AS u(id) \
         ORDER BY 1 \
     ) s",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static LOCK_LIMIT_KEYS_EXCL_ASC: TypedStatement = TypedStatement::new(
    "graph_steps_lock_limit_keys_excl_asc",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT horsies.horsies_run_limit_lock_key(lim_id, key_digest) AS k \
         FROM unnest($2::int4[], $3::uuid[]) AS u(lim_id, key_digest) \
         ORDER BY 1 \
     ) s",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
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
     FROM horsies.horsies_workflow_versions wv \
     JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     WHERE wv.workflow_version_id = $1",
    &[ParameterType::Int4],
);

static LOAD_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "graph_steps_load_inbox",
    "SELECT seq, kind, step_seq, outcome_kind, signal_seq, command, ending_task_policy, other_run_id, fact_kind \
     FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
     ORDER BY seq ASC",
    &[ParameterType::Uuid],
);

static DELETE_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_inbox",
    "DELETE FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[])",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static DELETE_INBOX_BY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_inbox_by_steps",
    "DELETE FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND kind = 1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "graph_steps_load_open_waits",
    "SELECT step_seq, kind, due_at \
     FROM horsies.horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

// No row of the key can exist: only the start of a sleep or signal wait step
// writes its open wait, and a step starts once, from ready, under the run row
// lock and the workflow run lock.
static INSERT_OPEN_WAIT: TypedStatement = TypedStatement::new(
    "graph_steps_insert_open_wait",
    "INSERT INTO horsies.horsies_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind) \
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
    "DELETE FROM horsies.horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_load_ready_steps",
    "SELECT step_seq \
     FROM horsies.horsies_workflow_run_ready_steps \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

// The build's ready step rows: no row of the run can exist, as the build is
// the run's first wake-up and only a wake-up of the run writes them.
static INSERT_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_insert_ready_steps",
    "INSERT INTO horsies.horsies_workflow_run_ready_steps (workflow_run_id, step_seq) \
     SELECT $1, u.seq \
     FROM unnest($2::int4[]) AS u(seq) \
     ORDER BY u.seq",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

// A slice's ready step rows: the steps that earlier slices left ready keep
// their rows, so a row of the key can exist.
static UPSERT_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_upsert_ready_steps",
    "INSERT INTO horsies.horsies_workflow_run_ready_steps (workflow_run_id, step_seq) \
     SELECT $1, u.seq \
     FROM unnest($2::int4[]) AS u(seq) \
     ORDER BY u.seq \
     ON CONFLICT (workflow_run_id, step_seq) DO NOTHING",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static DELETE_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_ready_steps",
    "DELETE FROM horsies.horsies_workflow_run_ready_steps \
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
     FROM horsies.horsies_task_names tn \
     JOIN horsies.horsies_task_options o ON o.options_id = tn.options_id \
     LEFT JOIN horsies.horsies_run_limits rl ON rl.run_limit_id = tn.run_limit_id \
     LEFT JOIN horsies.horsies_queues q ON q.queue_id = tn.queue_id \
     WHERE tn.name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static LOAD_QUEUES_BY_NAME: TypedStatement = TypedStatement::new(
    "graph_steps_load_queues_by_name",
    "SELECT name, queue_id, priority FROM horsies.horsies_queues WHERE name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static LOAD_ATTEMPT_ROUTES: TypedStatement = TypedStatement::new(
    "graph_steps_load_attempt_routes",
    "SELECT queue_id, execution_mode, route_id \
     FROM horsies.horsies_claim_routes \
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
     FROM horsies.horsies_workflows wf \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = wf.workflow_id \
     JOIN horsies.horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.queue_id = wv.wake_up_queue_id \
      AND r.execution_mode = wv.execution_mode \
     LEFT JOIN horsies.horsies_run_limits rl ON rl.run_limit_id = wv.run_limit_id \
     WHERE wf.name = ANY($1::text[]) \
     ORDER BY wf.name, wv.version DESC",
    &[ParameterType::TextArray],
);

static LOAD_NEWEST_CHILD_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "graph_steps_load_newest_child_workflow_versions",
    "SELECT wf.name AS workflow_name, max(wv.version) AS version \
     FROM horsies.horsies_workflows wf \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = wf.workflow_id \
     JOIN horsies.horsies_claim_routes r \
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
     FROM horsies.horsies_signal_names \
     WHERE workflow_id = $1",
    &[ParameterType::Int4],
);

static LOAD_PUBLISHED_VALUE_NAMES_FOR_WORKFLOW: TypedStatement = TypedStatement::new(
    "graph_steps_load_published_value_names",
    "SELECT value_name_id, name \
     FROM horsies.horsies_value_names \
     WHERE owner_kind = 2 AND workflow_id = $1",
    &[ParameterType::Int4],
);

static LOAD_ERROR_CODES_BY_NAME: TypedStatement = TypedStatement::new(
    "graph_steps_load_error_codes",
    "SELECT code, error_code_id FROM horsies.horsies_error_codes WHERE code = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static CALL_RUN_LIMIT_ARRIVE_LOCKED: TypedStatement = TypedStatement::new(
    "graph_steps_call_run_limit_arrive_locked",
    "SELECT status, due_at, wait_seq \
     FROM horsies.horsies_run_limit_arrive_locked($1, $2, $3, $4, $5)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

static OWE_RUN_CHANGE: TypedStatement = TypedStatement::new(
    "graph_steps_owe_run_change",
    "SELECT horsies.horsies_owe_run_change($1)",
    &[ParameterType::Uuid],
);

static PEEK_OPEN_TASK_ATTEMPTS: TypedStatement = TypedStatement::new(
    "graph_steps_peek_open_task_attempts",
    "SELECT task_run_id, state, run_limit_id, limit_key_digest \
     FROM horsies.horsies_attempt_queue \
     WHERE task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

static MARK_RUNNING_TASKS_STOP_REQUESTED: TypedStatement = TypedStatement::new(
    "graph_steps_mark_running_tasks_stop_requested",
    "UPDATE horsies.horsies_attempt_queue \
     SET state = 5::smallint, \
         stop_cause = 4::smallint, \
         stop_requested_at = greatest($2, begun_at) \
     WHERE task_run_id = ANY($1::uuid[]) \
       AND state = 3",
    &[ParameterType::UuidArray, ParameterType::Timestamptz],
);

static PARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "graph_steps_park_waiting_step_tasks",
    "UPDATE horsies.horsies_attempt_queue \
     SET state = 4::smallint, \
         parked_at = $2 \
     WHERE workflow_run_id = $1 \
       AND origin = 4 \
       AND state = 1",
    &[ParameterType::Uuid, ParameterType::Timestamptz],
);

static UNPARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "graph_steps_unpark_waiting_step_tasks",
    "UPDATE horsies.horsies_attempt_queue \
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
    "INSERT INTO horsies.horsies_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $2, w.value_name_id, 2::smallint, 3::smallint \
     FROM horsies.horsies_run_change_waiters w \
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
    "SELECT horsies.horsies_enter_workflow_ending($1, $2, $3, $4, $5, $6, $7, $8, $9) AS status",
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
     FROM horsies.horsies_end_workflow_run($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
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

static CALL_ARM_WAKE_UP: TypedStatement = TypedStatement::new(
    "graph_steps_call_arm_wake_up",
    "SELECT horsies.horsies_arm_wake_up($1, $2, $3, $4, $5, $6, $7) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Uuid,
    ],
);

static INSERT_INBOX_COMMAND: TypedStatement = TypedStatement::new(
    "graph_steps_insert_inbox_command",
    "INSERT INTO horsies.horsies_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) VALUES ( \
         $1, nextval('horsies.horsies_workflow_run_inbox_seq'), NULL, NULL, NULL, \
         4::smallint, NULL, $2, NULL, $3 \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

static RESOLVE_WORKFLOW_WAKE_UP_ROUTE: TypedStatement = TypedStatement::new(
    "graph_steps_resolve_wake_up_route",
    "SELECT r.route_id, v.wake_up_priority \
     FROM horsies.horsies_workflow_versions v \
     JOIN horsies.horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = v.workflow_version_id \
      AND r.queue_id = v.wake_up_queue_id \
      AND r.execution_mode = CASE WHEN $2::smallint = 2 THEN 1::smallint ELSE v.execution_mode END \
     WHERE v.workflow_version_id = $1",
    &[ParameterType::Int4, ParameterType::Int2],
);

// ---------------------------------------------------------------------------
// Public Options, Outcomes & Command Types
// ---------------------------------------------------------------------------

/// Configuration for one graph wake-up execution turn.
#[derive(Debug, Clone)]
pub struct GraphWakeUpOptions {
    /// Maximum steps started per wake-up slice (`WAKE_UP_STARTS`, default 64).
    pub max_starts_per_slice: usize,
    /// Maximum retries for `horsies_graph_shapes` lookup + shared lock races.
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

// ---------------------------------------------------------------------------
// Internal State Snapshots
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct WorkflowRunLeafRow {
    id: Uuid,
    root_workflow_run_id: Uuid,
    parent_workflow_run_id: Option<Uuid>,
    workflow_version_id: i32,
    pending_version_id: Option<i32>,
    shape_id: Option<i32>,
    open_steps: i32,
    failed_steps: i32,
    next_ended_rank: i32,
    state: i16,
    depth: i16,
    build_stage: Option<i16>,
    origin: i16,
    wake_up_state: i16,
    wake_up_generation: Option<i64>,
    wake_up_worker_id: Option<i32>,
    wake_up_placement: i16,
    intended_end: Option<i16>,
    ending_task_policy: Option<i16>,
    run_limit_id: Option<i32>,
    limit_key_digest: Option<Uuid>,
    input: Vec<u8>,
    result_or_error: Option<Vec<u8>>,
    /// The trace of the run's start; every step of the run copies it.
    trace_id: Option<Uuid>,
    trace_carrier: Option<String>,
    /// The name of the schedule that fired the run (origin 2).
    schedule_name: Option<String>,
    lineage: crate::workflow_engine::durable::origin::RunLineage,
}

/// The statement that reads a [`WorkflowRunLeafRow`].
const LOAD_RUN_LEAF: &str = "graph_steps_load_run_leaf";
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
struct WorkflowVersionMeta {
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
struct StepRow {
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
    static_input: Option<Vec<u8>>,
    /// The key of the step's run under a run limit keyed by an input field,
    /// made at the build from the key value that the graph gives for the
    /// node; `None` for a step whose target names another limit or none.
    /// The build writes it with the row; no slice changes it.
    limit_key_digest: Option<Uuid>,
    signal_wait: Option<StepSignalWait>,
    dirty: bool,
}

#[derive(Debug, Clone)]
struct StepOutcomeRow {
    signal_seq: Option<i64>,
    envelope: Option<Vec<u8>>,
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
    /// Errors: the [`TargetRunLimit::of_columns`] contract errors.
    fn run_limit(&self, task_name: &str) -> Result<Option<TargetRunLimit<'_>>, BrokerError> {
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
/// queue has neither; a queue id without a priority breaks the foreign key.
fn default_queue_of(
    task_name: &str,
    queue_id: Option<i16>,
    priority: Option<i16>,
) -> Result<Option<DefaultQueue>, BrokerError> {
    match (queue_id, priority) {
        (Some(queue_id), Some(priority)) => Ok(Some(DefaultQueue { queue_id, priority })),
        (None, None) => Ok(None),
        (queue_id, priority) => Err(BrokerError::HistoryReadContract(format!(
            "task {task_name:?} has queue id {queue_id:?} and queue priority {priority:?}: a task row and its queue row come together"
        ))),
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
    /// Errors: the [`TargetRunLimit::of_columns`] contract errors.
    fn run_limit(&self, workflow_name: &str) -> Result<Option<TargetRunLimit<'_>>, BrokerError> {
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
    /// publishes its output as.
    ///
    /// # Panics
    ///
    /// When the run's workflow does not declare `name`: the build refuses a
    /// shape with such a node (`PUBLISHED_VALUE_NOT_DECLARED`), and no path
    /// deletes a value name, so a built run never names one.
    fn declared_value_name_id(&self, run: Uuid, step_seq: i32, name: &str) -> i32 {
        match self.published_ids_by_name.get(name) {
            Some(&value_name_id) => value_name_id,
            None => panic!(
                "graph run {run}: step {step_seq} publishes its output as {name:?}, which the \
                 workflow does not declare; the build refuses such a shape and no path deletes \
                 a value name"
            ),
        }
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

    fn resolve_task_route(
        &self,
        spec: &GraphTaskNodeSpec,
    ) -> Option<(i32, i16, &TaskDispatchMeta)> {
        let meta = self.tasks.get(&spec.task_name)?;
        if meta.kind != 1 {
            return None;
        }
        let mode = meta.execution_mode?;
        let (queue_id, default_prio) = match spec.queue_override.as_deref() {
            Some(qname) => *self.queues_by_name.get(qname)?,
            None => {
                let queue = meta.default_queue?;
                (queue.queue_id, queue.priority)
            }
        };
        let route_id = *self.attempt_routes.get(&(queue_id, mode))?;
        let prio = spec.priority_override.unwrap_or(default_prio);
        Some((route_id, prio, meta))
    }

    fn error_code_id(&self, code: &str) -> Result<i32, BrokerError> {
        self.error_code_ids.get(code).copied().ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "required error code {code:?} is not registered in horsies_error_codes"
            ))
        })
    }
}

#[derive(Debug, Clone)]
enum ChildCascadeAction {
    Cancel {
        child_run_id: Uuid,
        ending_task_policy: i16,
    },
    Pause {
        child_run_id: Uuid,
    },
    Resume {
        child_run_id: Uuid,
    },
}

#[derive(Debug, Clone)]
enum PostSliceAction {
    EndRun {
        end_state: i16,
        result_or_error: Option<Vec<u8>>,
        ending_task_policy: Option<i16>,
        ending_cause: i16,
        steps_recorded: i32,
    },
    Yield {
        steps_recorded: i32,
    },
    ReArm {
        next_due_at: DateTime<Utc>,
        steps_recorded: i32,
    },
    Suspend {
        steps_recorded: i32,
    },
    Quarantine {
        detail: QuarantineDetail,
        steps_recorded: i32,
    },
    AlreadyEnded(WorkflowRunState),
    LostClaim,
    RunAbsent,
}

// ---------------------------------------------------------------------------
// Public Entry Point: `execute_graph_wake_up`
// ---------------------------------------------------------------------------

/// Executes one graph workflow wake-up turn for an already-begun wake-up
/// (`BegunWakeUp` from `begin_wake_up`).
///
/// - If `build_stage == 2`, runs the registered [`GraphBuilder`], validates
///   the blueprint, persists/locks `horsies_graph_shapes`, writes initial
///   steps, dispatches root steps, and freezes `build_stage = 1`.
/// - If `build_stage == 1`, consumes pending inbox items and due open waits,
///   evaluates joins and skip propagation, dispatches ready task/sleep/signal/child
///   steps, drains `ENDING` state, and calls `horsies_end_workflow_run` once
///   `open_steps == 0`.
pub async fn execute_graph_wake_up(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    begun: &BegunWakeUp,
    builders: &GraphBuilderRegistry,
    options: GraphWakeUpOptions,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    if begun.form != WorkflowForm::Graph {
        return Err(BrokerError::ClaimContract(format!(
            "execute_graph_wake_up requires WorkflowForm::Graph, got {:?}",
            begun.form
        )));
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_WORKFLOW_VERSION_META, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[begun.retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&begun.retention_class_id) else {
        return Ok(GraphWakeUpOutcome::RunAbsent);
    };

    let run_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let steps_leaf = retention_leaf_name(
        "horsies_workflow_run_steps",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let outcomes_leaf = retention_leaf_name(
        "horsies_workflow_run_step_outcomes",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let signals_leaf = retention_leaf_name(
        "horsies_workflow_run_signals",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;
    let pub_leaf = retention_leaf_name(
        "horsies_workflow_run_published_values",
        begun.workflow_run_id,
        begun.retention_class_id,
        meta,
    )?;

    // Quick unlocked read of the run row + version metadata to decide Stage 2 vs Stage 1.
    let initial_run = match load_run_row_on(
        &mut conn,
        log,
        &run_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        deadline,
    )
    .await?
    {
        RunRowProbe::Found(r) => r,
        RunRowProbe::Absent => return Ok(GraphWakeUpOutcome::RunAbsent),
    };

    if let Some(st) = WorkflowRunState::from_db_code(initial_run.state) {
        if st.is_terminal() {
            return Ok(GraphWakeUpOutcome::AlreadyEnded { state: st });
        }
    }
    if initial_run.wake_up_state != 2
        || initial_run.wake_up_generation != Some(begun.claim_generation)
        || initial_run.wake_up_worker_id != Some(begun.worker_id)
    {
        return Ok(GraphWakeUpOutcome::LostClaim);
    }

    let version_meta =
        load_workflow_version_meta_on(&mut conn, log, initial_run.workflow_version_id, deadline)
            .await?;

    // Determine whether we must build the graph (stage 2 -> 1) first.
    if initial_run.build_stage == Some(2) {
        // A run that is ending (a cancel or a fail moved it there) or that a parent's
        // cascade cancels is never built: it ends at once.
        let pre_inbox = load_inbox_on(&mut conn, log, begun.workflow_run_id, deadline).await?;
        let cascade_cancel_policy =
            widest_cascade_cancel_policy(begun.workflow_run_id, &pre_inbox)?;
        let unbuilt_end = match (initial_run.state, cascade_cancel_policy) {
            // The ending event was written when the run entered ending: the run
            // ends with its stored end and policy.
            (4, _) => {
                let ending = initial_run.ending_facts()?;
                Some((ending.intended_end().to_db_code(), ending.task_policy(), 18))
            }
            // A parent's cascade cancel ends the unbuilt child cancelled, with the
            // policy that the parent's cancel gave.
            (_, Some(policy)) => Some((WorkflowRunState::Cancelled.to_db_code(), policy, 11)),
            (_, None) => None,
        };
        if let Some((end_state, ending_policy, cause)) = unbuilt_end {
            drop(conn);
            return Box::pin(finish_end_workflow_run(
                pool,
                log,
                begun,
                end_state,
                None,
                Some(ending_policy.to_db_code()),
                cause,
                0,
                notice_pump,
            ))
            .await;
        }

        // Commands before the build: the follow-ups of commands are consumed (nothing
        // was built, so nothing is parked or restored), and a parent's pause or resume
        // is applied. A run that is paused afterwards is not built yet; its inbox is
        // consumed whole, so that no item makes its wake-up entry due again.
        let pre_has_commands = pre_inbox.iter().any(|item| item.kind == 4);
        let paused_with_items = initial_run.state == 2 && !pre_inbox.is_empty();
        let pre_outcome = if pre_has_commands || paused_with_items {
            let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
            let outcome = Box::pin(apply_stage2_commands_in(
                &mut tx, log, &run_leaf, begun, deadline,
            ))
            .await?;
            tx.commit(deadline).await?;
            outcome
        } else if initial_run.state == 2 {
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

        let plain_input = match build_input_on(&mut conn, log, codec, &initial_run, deadline)
            .await?
        {
            Ok(plain) => plain,
            Err(reason_text) => {
                drop(conn);
                let detail =
                    QuarantineDetail::record_unreadable(UnreadableRecord::RunInput, &reason_text);
                return Box::pin(quarantine_run(pool, log, begun, &detail, 0, notice_pump)).await;
            }
        };

        let Some(origin_code) = WorkflowOrigin::from_db_code(initial_run.origin) else {
            return Err(RowDecodeError::Shape {
                statement: LOAD_RUN_LEAF,
                reason: format!(
                    "workflow run {} has origin {}, outside its CHECK (1 to 7)",
                    initial_run.id, initial_run.origin
                ),
            }
            .into());
        };
        let origin = crate::workflow_engine::durable::origin::OriginFacts {
            run: initial_run.id,
            origin: origin_code,
            schedule_name: initial_run.schedule_name.as_deref(),
            parent_workflow_run_id: initial_run.parent_workflow_run_id,
            lineage: initial_run.lineage,
        }
        .origin();
        let root_origin = if initial_run.root_workflow_run_id == initial_run.id {
            origin.clone()
        } else {
            crate::workflow_engine::durable::origin::load_root_origin_on(
                &mut conn,
                log,
                &run_leaf,
                (initial_run.root_workflow_run_id, begun.retention_class_id),
                deadline,
            )
            .await?
        };

        let build_ctx = GraphBuildContext {
            workflow_run_id: initial_run.id,
            root_workflow_run_id: initial_run.root_workflow_run_id,
            parent_workflow_run_id: initial_run.parent_workflow_run_id,
            workflow_name: version_meta.workflow_name.clone(),
            version: version_meta.version,
            origin,
            root_origin,
            depth: initial_run.depth,
            plain_input: Some(plain_input),
            stored_input: initial_run.input.clone(),
        };

        let build_result = crate::caught_future::caught(builder.build(&build_ctx)).await;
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
            initial_run.workflow_version_id,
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
        let encoded_shape = encode_graph_shape(&pinned_blueprint, &node_hooks)?;

        // Commit Stage 2 -> 1 build + root dispatch in one fenced transaction.
        let (post_action, child_cascades, emitted_notices) = {
            let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
            tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
            // Boxed: the future of the build is large, and a debug build keeps a
            // stack slot for it in this frame.
            match Box::pin(commit_stage2_build_and_dispatch_in(
                &mut tx,
                log,
                &run_leaf,
                &steps_leaf,
                &outcomes_leaf,
                &signals_leaf,
                &pub_leaf,
                begun,
                &version_meta,
                &pinned_blueprint,
                &encoded_shape,
                options,
                codec,
                deadline,
            ))
            .await
            {
                Ok(res) => {
                    tx.commit(deadline).await?;
                    crash_site(CrashPoint::AfterFrontierCommit);
                    res
                }
                Err(err) => {
                    let _ = roll_back(tx, deadline).await;
                    return Err(err);
                }
            }
        };

        if !child_cascades.is_empty() {
            deliver_child_cascades(
                &mut conn,
                log,
                &run_leaf,
                begun.retention_class_id,
                &child_cascades,
                deadline,
            )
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
            post_action,
            notice_pump,
        ))
        .await;
    }

    // Stage 1: graph is already built & immutable. Execute one wake-up slice transaction.
    let (post_action, child_cascades, emitted_notices) = {
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
        // Boxed: the future of the slice is large, and a debug build keeps a
        // stack slot for it in this frame.
        match Box::pin(execute_stage1_slice_in(
            &mut tx,
            log,
            &run_leaf,
            &steps_leaf,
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
            Ok(res) => {
                tx.commit(deadline).await?;
                crash_site(CrashPoint::AfterFrontierCommit);
                res
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(err);
            }
        }
    };

    if !child_cascades.is_empty() {
        deliver_child_cascades(
            &mut conn,
            log,
            &run_leaf,
            begun.retention_class_id,
            &child_cascades,
            deadline,
        )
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
        post_action,
        notice_pump,
    ))
    .await
}

// ---------------------------------------------------------------------------
// Stage 2 Build & Stage 1 Slice Transactions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage2PreOutcome {
    Paused,
    Continue,
}

async fn apply_stage2_commands_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    begun: &BegunWakeUp,
    deadline: WorkDeadline,
) -> Result<Stage2PreOutcome, BrokerError> {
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
        RunRowProbe::Found(r) => r,
        RunRowProbe::Absent => return Ok(Stage2PreOutcome::Continue),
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
        return Ok(Stage2PreOutcome::Continue);
    }
    let inbox = load_inbox_in(tx, log, begun.workflow_run_id, deadline).await?;
    // Commands 1, 2 and 4 are follow-ups of a state that a command already set;
    // commands 8 and 7 are a parent's pause and resume, applied here.
    let mut state = run.state;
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
                }
            }
            Some(7) => {
                consumed.push(item.seq);
                if state == 2 {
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
        let event_leaf =
            run_leaf.replacen("horsies_workflow_runs", "horsies_workflow_run_events", 1);
        // Cause 3: paused by the parent; cause 5: resumed by the parent.
        let cause: i16 = if state == 2 { 3 } else { 5 };
        let state_after = if state == 2 {
            WorkflowRunState::Paused
        } else {
            WorkflowRunState::Active
        };
        let ev_seq = insert_durable_workflow_event_in(
            tx,
            log,
            &event_leaf,
            (begun.workflow_run_id, begun.retention_class_id),
            &DurableWorkflowEvent {
                at: db_now,
                kind: WorkflowEventKind::StateChange,
                code: Some(cause),
                step_seq: None,
                data: None,
                state_after: Some(state_after),
            },
            deadline,
        )
        .await?;
        let (pause_reason, pause_seq): (Option<i16>, Option<i64>) = if state == 2 {
            (Some(3), Some(ev_seq))
        } else {
            (None, None)
        };
        let upd_sql = format!(
            "UPDATE horsies.{run_leaf} \
             SET state = $3, state_change_seq = state_change_seq + 1, \
                 pause_reason = $4, pause_event_seq = $5 \
             WHERE id = $1 AND retention_class_id = $2"
        );
        execute_unnamed_in(
            tx,
            log,
            "graph_stage2_set_pause_state",
            &upd_sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Int8,
            ],
            &[
                &begun.workflow_run_id,
                &begun.retention_class_id,
                &state,
                &pause_reason,
                &pause_seq,
            ],
            deadline,
        )
        .await?;
        Box::pin(owe_run_change_in(tx, log, begun.workflow_run_id, deadline)).await?;
    }
    if state == 2 {
        Ok(Stage2PreOutcome::Paused)
    } else {
        Ok(Stage2PreOutcome::Continue)
    }
}

#[allow(clippy::too_many_arguments)]
async fn commit_stage2_build_and_dispatch_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    outcomes_leaf: &str,
    signals_leaf: &str,
    pub_leaf: &str,
    begun: &BegunWakeUp,
    version_meta: &WorkflowVersionMeta,
    blueprint: &GraphBlueprint,
    encoded_shape: &crate::workflow_engine::graph_runtime::EncodedGraphShape,
    options: GraphWakeUpOptions,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<(PostSliceAction, Vec<ChildCascadeAction>, bool), BrokerError> {
    // 1. Lock workflow run leaf row FOR UPDATE + X(R).
    let mut run = match load_run_row_in(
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
        RunRowProbe::Found(r) => r,
        RunRowProbe::Absent => return Ok((PostSliceAction::RunAbsent, Vec::new(), false)),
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

    if let Some(st) = WorkflowRunState::from_db_code(run.state) {
        if st.is_terminal() {
            return Ok((PostSliceAction::AlreadyEnded(st), Vec::new(), false));
        }
    }
    if run.wake_up_state != 2
        || run.wake_up_generation != Some(begun.claim_generation)
        || run.wake_up_worker_id != Some(begun.worker_id)
    {
        return Ok((PostSliceAction::LostClaim, Vec::new(), false));
    }
    if run.build_stage != Some(2) || run.state != 1 {
        // Concurrent transition already built or moved run out of Active: yield to re-enter Stage 1.
        return Ok((
            PostSliceAction::Yield { steps_recorded: 0 },
            Vec::new(),
            false,
        ));
    }

    // 2. Persist & lock canonical shape under LOCK_NS_SHAPE (1213354824) BEFORE any 1213354828
    //    or in-flight row lock.
    let shape_id = match persist_and_lock_graph_shape_in(
        tx,
        log,
        encoded_shape,
        options.shape_tries,
        deadline,
    )
    .await?
    {
        ShapePersistOutcome::Locked { shape_id } => shape_id,
        ShapePersistOutcome::ShapeRaceRepeated => {
            return Ok((
                PostSliceAction::Yield { steps_recorded: 0 },
                Vec::new(),
                false,
            ));
        }
    };

    let shape = load_graph_shape_in(tx, log, shape_id, deadline)
        .await?
        .ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "locked horsies_graph_shapes({shape_id}) disappeared"
            ))
        })?;

    // 3. Resolve registry metadata for all nodes in the shape (read-only).
    let (db_now, stored_value_limit) =
        read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let reg = load_registry_lookup_in(tx, log, version_meta.workflow_id, &shape, deadline).await?;

    // Validate all referenced tasks, child workflows, and signals exist in registry!
    if let Some(detail) = validate_registry_targets(&shape, &reg) {
        return Ok((
            PostSliceAction::Quarantine {
                detail,
                steps_recorded: 0,
            },
            Vec::new(),
            false,
        ));
    }

    // 4. The key of every node under a run limit keyed by an input field, from the key value
    //    that the graph gives: the step rows store it for every slice that starts the step.
    let input_field_keys = match limit_keys::input_field_keys_of(blueprint, &reg)? {
        Ok(keys) => keys,
        Err(detail) => {
            return Ok((
                PostSliceAction::Quarantine {
                    detail,
                    steps_recorded: 0,
                },
                Vec::new(),
                false,
            ));
        }
    };
    let static_inputs_by_seq: HashMap<i32, Vec<u8>> = blueprint
        .nodes
        .iter()
        .filter_map(|node| {
            node.kind
                .static_input()
                .map(|input| (node.step_seq, input.to_vec()))
        })
        .collect();

    // 5. The step of every node, pending, in memory (state = 1, remaining_dependencies =
    //    deps.len()). The flush at the end of the build inserts every row in one statement, in
    //    its state at that point, so no step row is written twice.
    let mut steps = initial_steps(&shape, &reg, &static_inputs_by_seq, &input_field_keys)?;
    let mut initial_ready: BTreeSet<i32> = steps
        .values()
        .filter(|step| step.remaining_dependencies == 0)
        .map(|step| step.step_seq)
        .collect();

    // 6. Pre-acquire limit key locks (1213354828) in ascending order for any limited root steps
    //    BEFORE touching any in-flight row!
    prelock_dispatch_limit_keys_in(
        tx,
        log,
        begun.workflow_run_id,
        &shape,
        &reg,
        &steps,
        &[],
        deadline,
    )
    .await?;

    // Freeze `build_stage = 1, shape_id = $shape_id`: in memory now; the flush at the end of
    // the build writes it with the step counters, in the build's one run row update.
    run.build_stage = Some(1);
    run.shape_id = Some(shape_id);

    // 7. Run root dispatch + propagation + end evaluation inside the build transaction!
    let mut outcomes: HashMap<i32, StepOutcomeRow> = HashMap::new();
    let mut open_waits: BTreeMap<i32, (i16, Option<DateTime<Utc>>)> = BTreeMap::new();
    let mut emitted_notices = false;
    let mut child_cascades = Vec::new();
    let mut newly_ended_steps: VecDeque<i32> = VecDeque::new();
    let mut steps_recorded: i32 = 0;

    // Mark root steps READY (state 2).
    for &seq in &initial_ready {
        if let Some(step) = steps.get_mut(&seq) {
            if step.state == 1 {
                step.state = 2;
                step.dirty = true;
            }
        }
    }

    // Boxed: the advance's future is large, and a debug build keeps a stack
    // slot for it in every caller's frame.
    let post_action = Box::pin(advance_graph_state_in(
        tx,
        log,
        FlushedRun::of(
            run_leaf,
            steps_leaf,
            begun,
            StepRowsInLeaf::NoneYet { shape_id },
            db_now,
        ),
        outcomes_leaf,
        signals_leaf,
        pub_leaf,
        begun,
        &mut run,
        &shape,
        &reg,
        &mut steps,
        &mut outcomes,
        &mut open_waits,
        &mut initial_ready,
        &mut newly_ended_steps,
        &mut child_cascades,
        &mut emitted_notices,
        &mut steps_recorded,
        db_now,
        stored_value_limit,
        options,
        codec,
        deadline,
    ))
    .await?;

    Ok((post_action, child_cascades, emitted_notices))
}

#[allow(clippy::too_many_arguments)]
async fn execute_stage1_slice_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    outcomes_leaf: &str,
    signals_leaf: &str,
    pub_leaf: &str,
    begun: &BegunWakeUp,
    version_meta: &WorkflowVersionMeta,
    options: GraphWakeUpOptions,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<(PostSliceAction, Vec<ChildCascadeAction>, bool), BrokerError> {
    // 1. Lock workflow run leaf row FOR UPDATE + X(R).
    let mut run = match load_run_row_in(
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
        RunRowProbe::Found(r) => r,
        RunRowProbe::Absent => return Ok((PostSliceAction::RunAbsent, Vec::new(), false)),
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

    if let Some(st) = WorkflowRunState::from_db_code(run.state) {
        if st.is_terminal() {
            return Ok((PostSliceAction::AlreadyEnded(st), Vec::new(), false));
        }
    }
    if run.wake_up_state != 2
        || run.wake_up_generation != Some(begun.claim_generation)
        || run.wake_up_worker_id != Some(begun.worker_id)
    {
        return Ok((PostSliceAction::LostClaim, Vec::new(), false));
    }

    let Some(shape_id) = run.shape_id else {
        return Err(BrokerError::HistoryReadContract(format!(
            "graph workflow run {} in build_stage=1 missing shape_id",
            run.id
        )));
    };
    let shape = load_graph_shape_in(tx, log, shape_id, deadline)
        .await?
        .ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "graph shape {shape_id} missing for workflow run {}",
                run.id
            ))
        })?;

    // 2. Read-only snapshot BEFORE any in-flight row lock or write.
    let (db_now, stored_value_limit) =
        read_clock_and_stored_value_limit_in(tx, log, deadline).await?;
    let inbox = load_inbox_in(tx, log, begun.workflow_run_id, deadline).await?;
    let mut open_waits = load_open_waits_in(tx, log, begun.workflow_run_id, deadline).await?;
    let persisted_ready = load_ready_steps_in(tx, log, begun.workflow_run_id, deadline).await?;
    let mut steps = load_all_steps_in(
        tx,
        log,
        steps_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        deadline,
    )
    .await?;
    let mut outcomes = load_all_outcomes_in(
        tx,
        log,
        outcomes_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        deadline,
    )
    .await?;
    let reg = load_registry_lookup_in(tx, log, version_meta.workflow_id, &shape, deadline).await?;

    // Collect currently open task run IDs to peek any run limits before locking 1213354828.
    let open_task_ids: Vec<Uuid> = steps
        .values()
        .filter(|s| s.kind == 1 && s.state == 3)
        .filter_map(|s| s.task_run_id)
        .collect();
    let peeked_open_tasks = if open_task_ids.is_empty() {
        Vec::new()
    } else {
        query_in(
            tx,
            log,
            &PEEK_OPEN_TASK_ATTEMPTS
                .bind()
                .value(&open_task_ids)
                .finish(),
            deadline,
        )
        .await?
    };
    let mut extra_limit_keys: Vec<(i32, Uuid)> = Vec::new();
    for row in &peeked_open_tasks {
        let rl: Option<i32> = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "run_limit_id")?;
        let kd: Option<Uuid> = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "limit_key_digest")?;
        if let (Some(lim), Some(key)) = (rl, kd) {
            extra_limit_keys.push((lim, key));
        }
    }

    // The step hooks of the steps that this slice may end: their limit keys join the prelock.
    let open_with_work = open_steps_with_work(&steps);
    let hook_owner = HookOwnerRun {
        run: WorkflowRunLocation {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        },
        root_workflow_run_id: run.root_workflow_run_id,
        depth: run.depth,
        wake_up_priority: version_meta.wake_up_priority,
    };
    let hook_lists = graph_step_hook_lists(&shape, &open_with_work);
    let step_hooks = StepHookPlan::read_in(tx, log, hook_owner, hook_lists, deadline).await?;
    extra_limit_keys.extend(step_hooks.limit_keys());

    // The real key of every whole-value node whose upstream value is ready is
    // stored before the prelock so its lock joins the ascending order.
    {
        let key_context = RootStartContext {
            log,
            outcomes_leaf,
            signals_leaf,
            begun,
            shape: &shape,
            reg: &reg,
            db_now,
            stored_value_limit,
            deadline,
            codec,
            root_workflow_run_id: run.root_workflow_run_id,
            trace_id: run.trace_id,
            trace_carrier: run.trace_carrier.clone(),
        };
        root_dispatch::derive_whole_value_limit_keys_in(
            tx,
            &key_context,
            &shape,
            &reg,
            &mut steps,
            &outcomes,
            &inbox,
            deadline,
        )
        .await?;
    }

    // 3. Acquire ALL 1213354828 limit key locks in ascending order BEFORE writing any in-flight row.
    prelock_dispatch_limit_keys_in(
        tx,
        log,
        begun.workflow_run_id,
        &shape,
        &reg,
        &steps,
        &extra_limit_keys,
        deadline,
    )
    .await?;

    let mut ready_set: BTreeSet<i32> = persisted_ready.iter().copied().collect();
    let mut newly_ended_steps: VecDeque<i32> = VecDeque::new();
    let mut child_cascades: Vec<ChildCascadeAction> = Vec::new();
    let mut emitted_notices = false;
    let mut steps_recorded: i32 = 0;
    let mut consumed_inbox_seqs: Vec<i64> = Vec::with_capacity(inbox.len());
    let mut published_value_ids: Vec<i32> = Vec::new();

    // 4. Phase 1a: Consume inbox items in strict `seq` order!
    let events_leaf = events_leaf_of(run_leaf);
    let inbox_events = StepEventScope {
        events_leaf: &events_leaf,
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        wake_up_generation: begun.claim_generation,
    };
    for item in &inbox {
        consumed_inbox_seqs.push(item.seq);
        match item.kind {
            // Kind 1: Task step ended.
            1 => {
                let Some(seq) = item.step_seq else {
                    return Err(inbox_shape_defect(
                        begun.workflow_run_id,
                        item,
                        "has no step",
                    ));
                };
                let Some(step) = steps.get_mut(&seq) else {
                    return Err(inbox_step_missing(begun.workflow_run_id, item, seq));
                };
                if step.state >= 4 {
                    record_duplicate_inbox_item_in(
                        tx,
                        log,
                        inbox_events,
                        seq,
                        DroppedInboxKind::StepEnded,
                        db_now,
                        deadline,
                    )
                    .await?;
                    continue;
                }
                let new_state = match item.outcome_kind {
                    Some(1) => 4_i16,
                    Some(2) => 5_i16,
                    Some(3) => 7_i16,
                    Some(_) | None => {
                        return Err(inbox_shape_defect(
                            begun.workflow_run_id,
                            item,
                            "has no step outcome kind 1, 2 or 3",
                        ))
                    }
                };
                step.state = new_state;
                step.ended_at = Some(db_now);
                step.ended_rank = Some(run.next_ended_rank);
                step.dirty = true;
                run.next_ended_rank += 1;
                run.open_steps = (run.open_steps - 1).max(0);
                if new_state == 5 {
                    run.failed_steps += 1;
                }
                steps_recorded += 1;
                newly_ended_steps.push_back(seq);

                // Publish named value atomically on step success.
                if new_state == 4 {
                    if let Some(node) = shape.node(seq) {
                        if let Some(pub_name) = node.kind.publish_as() {
                            let val_id =
                                reg.declared_value_name_id(begun.workflow_run_id, seq, pub_name);
                            upsert_published_value_in(
                                tx,
                                log,
                                pub_leaf,
                                begun.workflow_run_id,
                                begun.retention_class_id,
                                val_id,
                                seq,
                                db_now,
                                deadline,
                            )
                            .await?;
                            published_value_ids.push(val_id);
                        }
                    }
                }
            }
            // Kind 3: Child workflow ended.
            3 => {
                let Some(seq) = item.step_seq else {
                    return Err(inbox_shape_defect(
                        begun.workflow_run_id,
                        item,
                        "has no step",
                    ));
                };
                let Some(step) = steps.get_mut(&seq) else {
                    return Err(inbox_step_missing(begun.workflow_run_id, item, seq));
                };
                if step.state >= 4 {
                    record_duplicate_inbox_item_in(
                        tx,
                        log,
                        inbox_events,
                        seq,
                        DroppedInboxKind::ChildEnded,
                        db_now,
                        deadline,
                    )
                    .await?;
                    continue;
                }
                // The end of a child writes this item in the transaction that
                // ends the child: the step names its child, and the child's row
                // is in the tree's range, which cannot close while the parent
                // runs. A missing child is a defect, never an end made up from
                // the item's outcome kind.
                let Some(cid) = step.child_workflow_run_id else {
                    return Err(started_child_step_without_child(begun.workflow_run_id, seq));
                };
                let (child_state, child_payload) = match load_run_row_in(
                    tx,
                    log,
                    run_leaf,
                    cid,
                    begun.retention_class_id,
                    false,
                    deadline,
                )
                .await?
                {
                    RunRowProbe::Found(cr) => (cr.state, cr.result_or_error),
                    RunRowProbe::Absent => {
                        return Err(BrokerError::HistoryReadContract(format!(
                            "the child run {cid} of step {seq} of graph run {} has ended and has \
                             no row",
                            begun.workflow_run_id
                        )))
                    }
                };

                if child_state == 7 {
                    // Child completed: copy output bytes opaquely without decoding.
                    let envelope = child_payload.unwrap_or_else(encode_plain_null_bytes);
                    insert_step_outcome_in(
                        tx,
                        log,
                        outcomes_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        seq,
                        db_now,
                        1,
                        None,
                        None,
                        Some(&envelope),
                        deadline,
                    )
                    .await?;
                    outcomes.insert(
                        seq,
                        StepOutcomeRow {
                            signal_seq: None,
                            envelope: Some(envelope),
                        },
                    );
                    step.state = 4;
                } else {
                    // Child failed/cancelled/expired: preserve child's direct error or
                    // EndJoinNotMet directly with no wrapper error code.
                    let ChildRunFailure {
                        code: err_code_str,
                        envelope,
                    } = child_run_failure_in(
                        tx,
                        log,
                        EndedChild {
                            run: WorkflowRunLocation {
                                workflow_run_id: cid,
                                retention_class_id: begun.retention_class_id,
                            },
                            state: child_state,
                            stored: child_payload.as_deref(),
                        },
                        deadline,
                    )
                    .await?;
                    let err_code_id =
                        resolve_or_fallback_error_code_id(tx, log, &reg, &err_code_str, deadline)
                            .await?;
                    insert_step_outcome_in(
                        tx,
                        log,
                        outcomes_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        seq,
                        db_now,
                        2,
                        Some(err_code_id),
                        None,
                        Some(&envelope),
                        deadline,
                    )
                    .await?;
                    outcomes.insert(
                        seq,
                        StepOutcomeRow {
                            signal_seq: None,
                            envelope: Some(envelope),
                        },
                    );
                    step.state = if child_state == 9 && run.state == 4 {
                        7
                    } else {
                        5
                    };
                    if step.state == 5 {
                        run.failed_steps += 1;
                    }
                }

                step.ended_at = Some(db_now);
                step.ended_rank = Some(run.next_ended_rank);
                step.dirty = true;
                run.next_ended_rank += 1;
                run.open_steps = (run.open_steps - 1).max(0);
                steps_recorded += 1;
                newly_ended_steps.push_back(seq);

                if step.state == 4 {
                    if let Some(node) = shape.node(seq) {
                        if let Some(pub_name) = node.kind.publish_as() {
                            let val_id =
                                reg.declared_value_name_id(begun.workflow_run_id, seq, pub_name);
                            upsert_published_value_in(
                                tx,
                                log,
                                pub_leaf,
                                begun.workflow_run_id,
                                begun.retention_class_id,
                                val_id,
                                seq,
                                db_now,
                                deadline,
                            )
                            .await?;
                            published_value_ids.push(val_id);
                        }
                    }
                }
            }
            // Kind 2: Signal arrived (matches open graph signal-wait nodes `kind = 6`).
            2 => {
                if let Some(sig_seq) = item.signal_seq {
                    if let Some(matched_seq) = try_match_graph_signal_in(
                        tx,
                        log,
                        signals_leaf,
                        outcomes_leaf,
                        pub_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        sig_seq,
                        &shape,
                        &reg,
                        &mut steps,
                        &mut outcomes,
                        &mut open_waits,
                        &mut published_value_ids,
                        db_now,
                        deadline,
                    )
                    .await?
                    {
                        if let Some(step) = steps.get_mut(&matched_seq) {
                            step.state = 4;
                            step.ended_at = Some(db_now);
                            step.ended_rank = Some(run.next_ended_rank);
                            step.dirty = true;
                        }
                        run.next_ended_rank += 1;
                        run.open_steps = (run.open_steps - 1).max(0);
                        steps_recorded += 1;
                        newly_ended_steps.push_back(matched_seq);
                    }
                }
            }
            // Kind 4: Command. Commands 1 to 5 are the follow-up of a command whose
            // compare-and-swap already changed the state (`workflow_engine::lifecycle`);
            // commands 7 and 8 are a parent's cascade, which this wake-up applies.
            4 => match item.command {
                Some(1) if run.state == 2 => {
                    // The pause follow-up: park the waiting step tasks, pause the children.
                    let _parked_rows = execute_in(
                        tx,
                        log,
                        &PARK_WAITING_STEP_TASKS
                            .bind()
                            .value(&begun.workflow_run_id)
                            .value(&db_now)
                            .finish(),
                        deadline,
                    )
                    .await?;
                    for cid in started_children_of(begun.workflow_run_id, &steps)? {
                        child_cascades.push(ChildCascadeAction::Pause { child_run_id: cid });
                    }
                }
                Some(2) | Some(4) if run.state == 1 => {
                    // The resume and unblock follow-up (the restore): unpark the step
                    // tasks; a resume also resumes the children.
                    if unpark_step_tasks_in(tx, log, begun.workflow_run_id, deadline).await? {
                        emitted_notices = true;
                    }
                    if item.command == Some(2) {
                        for cid in started_children_of(begun.workflow_run_id, &steps)? {
                            child_cascades.push(ChildCascadeAction::Resume { child_run_id: cid });
                        }
                    }
                }
                Some(8) if run.state == 1 => {
                    let pause_reason: i16 = 3;
                    let pause_code: i16 = 3;
                    let event_leaf = run_leaf.replacen(
                        "horsies_workflow_runs",
                        "horsies_workflow_run_events",
                        1,
                    );
                    let ev_seq = insert_durable_workflow_event_in(
                        tx,
                        log,
                        &event_leaf,
                        (begun.workflow_run_id, begun.retention_class_id),
                        &DurableWorkflowEvent {
                            at: db_now,
                            kind: WorkflowEventKind::StateChange,
                            code: Some(pause_code),
                            step_seq: None,
                            data: None,
                            state_after: Some(WorkflowRunState::Paused),
                        },
                        deadline,
                    )
                    .await?;
                    let upd_sql = format!(
                        "UPDATE horsies.{run_leaf} \
                         SET state = 2::smallint, state_change_seq = state_change_seq + 1, \
                             pause_reason = $3, pause_event_seq = $4 \
                         WHERE id = $1 AND retention_class_id = $2"
                    );
                    execute_unnamed_in(
                        tx,
                        log,
                        "graph_slice_set_paused",
                        &upd_sql,
                        &[
                            ParameterType::Uuid,
                            ParameterType::Int2,
                            ParameterType::Int2,
                            ParameterType::Int8,
                        ],
                        &[
                            &begun.workflow_run_id,
                            &begun.retention_class_id,
                            &pause_reason,
                            &ev_seq,
                        ],
                        deadline,
                    )
                    .await?;
                    Box::pin(owe_run_change_in(tx, log, begun.workflow_run_id, deadline)).await?;
                    emitted_notices = true;
                    run.state = 2;

                    // Park any waiting step tasks (`state 1 -> 4`) so paused workflow tasks do not claim.
                    let _ = execute_in(
                        tx,
                        log,
                        &PARK_WAITING_STEP_TASKS
                            .bind()
                            .value(&begun.workflow_run_id)
                            .value(&db_now)
                            .finish(),
                        deadline,
                    )
                    .await?;

                    // Cascade pause to open child workflows.
                    for cid in started_children_of(begun.workflow_run_id, &steps)? {
                        child_cascades.push(ChildCascadeAction::Pause { child_run_id: cid });
                    }
                }
                Some(7) if run.state == 2 => {
                    let resume_code: i16 = 5;
                    let event_leaf = run_leaf.replacen(
                        "horsies_workflow_runs",
                        "horsies_workflow_run_events",
                        1,
                    );
                    let _ = insert_durable_workflow_event_in(
                        tx,
                        log,
                        &event_leaf,
                        (begun.workflow_run_id, begun.retention_class_id),
                        &DurableWorkflowEvent {
                            at: db_now,
                            kind: WorkflowEventKind::StateChange,
                            code: Some(resume_code),
                            step_seq: None,
                            data: None,
                            state_after: Some(WorkflowRunState::Active),
                        },
                        deadline,
                    )
                    .await?;
                    let upd_sql = format!(
                        "UPDATE horsies.{run_leaf} \
                         SET state = 1::smallint, state_change_seq = state_change_seq + 1, \
                             pause_reason = NULL, pause_event_seq = NULL \
                         WHERE id = $1 AND retention_class_id = $2"
                    );
                    execute_unnamed_in(
                        tx,
                        log,
                        "graph_slice_set_resumed",
                        &upd_sql,
                        &[ParameterType::Uuid, ParameterType::Int2],
                        &[&begun.workflow_run_id, &begun.retention_class_id],
                        deadline,
                    )
                    .await?;
                    Box::pin(owe_run_change_in(tx, log, begun.workflow_run_id, deadline)).await?;
                    emitted_notices = true;
                    run.state = 1;

                    // Unpark parked step tasks (`state 4 -> 1`) and emit route notices.
                    if unpark_step_tasks_in(tx, log, begun.workflow_run_id, deadline).await? {
                        emitted_notices = true;
                    }

                    // Cascade resume to open child workflows.
                    for cid in started_children_of(begun.workflow_run_id, &steps)? {
                        child_cascades.push(ChildCascadeAction::Resume { child_run_id: cid });
                    }
                }
                Some(3) | Some(5) => {
                    let intended = if item.command == Some(3) {
                        9_i16
                    } else {
                        8_i16
                    };
                    let pol = ending_command_policy(
                        LOAD_INBOX_ITEMS.name(),
                        begun.workflow_run_id,
                        item.seq,
                        item.ending_task_policy,
                    )?
                    .to_db_code();
                    let cause = if item.command == Some(3) {
                        if run.parent_workflow_run_id.is_some() {
                            11_i16
                        } else {
                            10_i16
                        }
                    } else {
                        9_i16
                    };
                    if matches!(run.state, 1 | 2)
                        || (run.state == 4 && pol == 2 && run.ending_task_policy == Some(1))
                    {
                        // The slice holds the run row locked: its state decides the answer.
                        let expected = match run.state == 4 {
                            true => EnterEndingAnswer::PolicyWidened,
                            false => EnterEndingAnswer::Entered,
                        };
                        let rows = query_in(
                            tx,
                            log,
                            &CALL_ENTER_WORKFLOW_ENDING
                                .bind()
                                .value(&begun.workflow_run_id)
                                .value(&begun.retention_class_id)
                                .value(&intended)
                                .value(&pol)
                                .value(&cause)
                                .value(&Option::<Vec<u8>>::None)
                                .value(&Option::<String>::None)
                                .value(&Option::<Vec<u8>>::None)
                                .value(&db_now)
                                .finish(),
                            deadline,
                        )
                        .await?;
                        EnterEndingAnswer::of_rows(
                            rows,
                            &CALL_ENTER_WORKFLOW_ENDING,
                            begun.workflow_run_id,
                        )?
                        .require(
                            expected,
                            CALL_ENTER_WORKFLOW_ENDING.name(),
                            begun.workflow_run_id,
                        )?;
                        run.state = 4;
                        // `horsies_enter_workflow_ending` keeps the end of a run that is
                        // already ending and only widens its policy.
                        if run.intended_end.is_none() {
                            run.intended_end = Some(intended);
                        }
                        run.ending_task_policy = Some(match run.ending_task_policy {
                            Some(current) => pol.max(current),
                            None => pol,
                        });
                    }
                }
                // A pause, a resume, an unblock or a parent's cascade that the
                // run's state does not take, and a pending version move (6),
                // change nothing here.
                Some(1 | 2 | 4 | 6 | 7 | 8) => {}
                Some(_) | None => {
                    return Err(inbox_shape_defect(
                        begun.workflow_run_id,
                        item,
                        "has no command 1 to 8",
                    ))
                }
            },
            // A change (5) or a reply (6) answers a durable function's wait; the
            // graph consumes it.
            5 | 6 => {}
            _ => {
                return Err(inbox_shape_defect(
                    begun.workflow_run_id,
                    item,
                    "has no kind 1 to 6",
                ))
            }
        }
    }

    if !consumed_inbox_seqs.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &DELETE_INBOX_ITEMS
                .bind()
                .value(&begun.workflow_run_id)
                .value(&consumed_inbox_seqs)
                .finish(),
            deadline,
        )
        .await?;
    }

    if !published_value_ids.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &EMIT_PUBLISH_CHANGE_NOTICES
                .bind()
                .value(&begun.workflow_run_id)
                .value(&db_now)
                .value(&published_value_ids)
                .finish(),
            deadline,
        )
        .await?;
        Box::pin(owe_run_change_in(tx, log, begun.workflow_run_id, deadline)).await?;
        emitted_notices = true;
    }

    // 5. Phase 1b: Fire due open waits (sleeps & timed signal waits) AFTER matching signals.
    let expired_waits: Vec<(i32, i16)> = open_waits
        .iter()
        .filter_map(|(&seq, &(kind, due_at))| due_at.filter(|&d| d <= db_now).map(|_| (seq, kind)))
        .collect();

    if !expired_waits.is_empty() {
        let expired_seqs: Vec<i32> = expired_waits.iter().map(|(seq, _)| *seq).collect();
        let _ = execute_in(
            tx,
            log,
            &DELETE_OPEN_WAITS
                .bind()
                .value(&begun.workflow_run_id)
                .value(&expired_seqs)
                .finish(),
            deadline,
        )
        .await?;

        for (seq, kind) in expired_waits {
            open_waits.remove(&seq);
            let Some(step) = steps.get_mut(&seq) else {
                return Err(BrokerError::HistoryReadContract(format!(
                    "graph workflow run {}: open wait kind {kind} names step {seq}, which has no \
                     step row",
                    begun.workflow_run_id
                )));
            };
            if step.state != 3 {
                continue;
            }
            if kind == 5 {
                // Sleep completed!
                let null_env = encode_plain_null_bytes();
                insert_step_outcome_in(
                    tx,
                    log,
                    outcomes_leaf,
                    begun.workflow_run_id,
                    begun.retention_class_id,
                    seq,
                    db_now,
                    1,
                    None,
                    None,
                    Some(&null_env),
                    deadline,
                )
                .await?;
                outcomes.insert(
                    seq,
                    StepOutcomeRow {
                        signal_seq: None,
                        envelope: Some(null_env),
                    },
                );
                step.state = 4;
            } else if kind == 6 {
                // SignalWait timed out (`SIGNAL_WAIT_TIMED_OUT`).
                let code = BuiltInCode::SignalWaitTimedOut.as_str();
                let err_id =
                    resolve_or_fallback_error_code_id(tx, log, &reg, code, deadline).await?;
                let env =
                    encode_step_error_envelope(code, Some("graph signal wait timed out"), None);
                insert_step_outcome_in(
                    tx,
                    log,
                    outcomes_leaf,
                    begun.workflow_run_id,
                    begun.retention_class_id,
                    seq,
                    db_now,
                    2,
                    Some(err_id),
                    None,
                    Some(&env),
                    deadline,
                )
                .await?;
                outcomes.insert(
                    seq,
                    StepOutcomeRow {
                        signal_seq: None,
                        envelope: Some(env),
                    },
                );
                step.state = 5;
                run.failed_steps += 1;
            }
            step.ended_at = Some(db_now);
            step.ended_rank = Some(run.next_ended_rank);
            step.dirty = true;
            run.next_ended_rank += 1;
            run.open_steps = (run.open_steps - 1).max(0);
            steps_recorded += 1;
            newly_ended_steps.push_back(seq);
        }
    }

    // 6. Run fixpoint join propagation, skip cascade, dispatch, ending drain, and end check.
    // Boxed: the advance's future is large, and a debug build keeps a stack
    // slot for it in every caller's frame.
    let post_action = Box::pin(advance_graph_state_in(
        tx,
        log,
        FlushedRun::of(
            run_leaf,
            steps_leaf,
            begun,
            StepRowsInLeaf::EveryStep,
            db_now,
        ),
        outcomes_leaf,
        signals_leaf,
        pub_leaf,
        begun,
        &mut run,
        &shape,
        &reg,
        &mut steps,
        &mut outcomes,
        &mut open_waits,
        &mut ready_set,
        &mut newly_ended_steps,
        &mut child_cascades,
        &mut emitted_notices,
        &mut steps_recorded,
        db_now,
        stored_value_limit,
        options,
        codec,
        deadline,
    ))
    .await?;

    // The hooks of each step with work that this slice ended start in this transaction.
    let ended = steps_ended_since(&open_with_work, &steps);
    let _hook_reports = step_hooks
        .start_for_ended_in(tx, log, &ended, db_now, deadline)
        .await?;

    Ok((post_action, child_cascades, emitted_notices))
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

/// The steps that are open with work: a task step or a child step in state 3
/// (started).
fn open_steps_with_work(steps: &BTreeMap<i32, StepRow>) -> BTreeSet<i32> {
    steps
        .values()
        .filter(|step| matches!(step.kind, 1 | 4) && step.state == 3)
        .map(|step| step.step_seq)
        .collect()
}

/// The steps of `open` whose state is now an end with work: succeeded (4),
/// failed (5), cancelled (7) or released (8).
fn steps_ended_since(open: &BTreeSet<i32>, steps: &BTreeMap<i32, StepRow>) -> Vec<i32> {
    open.iter()
        .copied()
        .filter(|seq| {
            steps
                .get(seq)
                .is_some_and(|step| matches!(step.state, 4 | 5 | 7 | 8))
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
    let rows = query_on(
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
    refused: &crate::workflow_engine::graph_blueprint_data::GraphBlueprintDataRefused,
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
            .map(|problem| DetailProblem::new(problem.code(), &format!("{problem:?}"))),
    )
}

/// The run deadline of a child version row of `LOAD_CHILD_WORKFLOW_VERSIONS`.
fn child_run_deadline(row: &crate::db::Row) -> Result<WorkflowRunDeadline, BrokerError> {
    let kind: i16 = column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_deadline_kind")?;
    let micros: Option<i64> = column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "run_deadline_micros")?;
    Ok(WorkflowRunDeadline::from_stored(kind, micros)
        .unwrap_or_else(|cause| panic!("child workflow version row: {cause}, outside its CHECK")))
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
/// left out).
fn graph_step_hook_lists(
    shape: &DecodedGraphShape,
    open: &BTreeSet<i32>,
) -> BTreeMap<i32, EndHookList> {
    let mut lists = BTreeMap::new();
    for seq in open {
        let Some(node) = shape.node(*seq) else {
            panic!("graph step {seq} has no node in the shape that wrote it");
        };
        match shape_node_hooks(*seq, &node.hook_target_ids) {
            DeclaredEndHooks::NoHooks => {}
            DeclaredEndHooks::Listed(list) => {
                let _replaced = lists.insert(*seq, list);
            }
        }
    }
    lists
}

// ---------------------------------------------------------------------------
// Shared Graph State-Machine Fixpoint (Propagation + Dispatch + Ending Drain)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn advance_graph_state_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    flushed: FlushedRun<'_>,
    outcomes_leaf: &str,
    signals_leaf: &str,
    pub_leaf: &str,
    begun: &BegunWakeUp,
    run: &mut WorkflowRunLeafRow,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut HashMap<i32, StepOutcomeRow>,
    open_waits: &mut BTreeMap<i32, (i16, Option<DateTime<Utc>>)>,
    ready_set: &mut BTreeSet<i32>,
    newly_ended_steps: &mut VecDeque<i32>,
    child_cascades: &mut Vec<ChildCascadeAction>,
    emitted_notices: &mut bool,
    steps_recorded: &mut i32,
    db_now: DateTime<Utc>,
    stored_value_limit: usize,
    options: GraphWakeUpOptions,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<PostSliceAction, BrokerError> {
    let mut started_this_slice: usize = 0;
    let mut published_value_ids: Vec<i32> = Vec::new();
    let start_context = RootStartContext {
        log,
        outcomes_leaf,
        signals_leaf,
        begun,
        shape,
        reg,
        db_now,
        stored_value_limit,
        deadline,
        codec,
        root_workflow_run_id: run.root_workflow_run_id,
        trace_id: run.trace_id,
        trace_carrier: run.trace_carrier.clone(),
    };
    let mut pending_starts = PendingRootStarts::default();

    loop {
        // A. Propagate all newly ended steps through outgoing edges, evaluating joins & skips.
        while let Some(ended_seq) = newly_ended_steps.pop_front() {
            let ended_state = match steps.get(&ended_seq) {
                Some(s) => s.state,
                None => continue,
            };
            let Some(outs) = shape.outgoing_edges.get(&ended_seq) else {
                continue;
            };
            for &(to_seq, allow_failure) in outs {
                let was_pending = {
                    let Some(target) = steps.get_mut(&to_seq) else {
                        continue;
                    };
                    target.remaining_dependencies = (target.remaining_dependencies - 1).max(0);
                    let edge_ok = allow_failure || ended_state == 4;
                    if edge_ok {
                        target.succeeded_dependencies += 1;
                    } else {
                        target.failed_dependencies += 1;
                    }
                    target.dirty = true;
                    target.state == 1
                };
                if !was_pending {
                    continue;
                }
                let Some(waits_for) = shape.node(to_seq).and_then(|meta| meta.waits_for.as_ref())
                else {
                    continue;
                };
                let eval = evaluate_join_tree(waits_for, &|seq| steps.get(&seq).map(|s| s.state));
                match eval {
                    JoinEval::Met => {
                        if let Some(target) = steps.get_mut(&to_seq) {
                            if target.kind == 17 {
                                // Task-free join node succeeds immediately and propagates in this slice!
                                target.state = 4;
                                target.ended_at = Some(db_now);
                                target.ended_rank = Some(run.next_ended_rank);
                                run.next_ended_rank += 1;
                                *steps_recorded += 1;
                                newly_ended_steps.push_back(to_seq);
                            } else {
                                target.state = 2;
                                ready_set.insert(to_seq);
                            }
                        }
                    }
                    JoinEval::Impossible => {
                        if let Some(target) = steps.get_mut(&to_seq) {
                            // Join rule can no longer be satisfied: SKIP this node and cascade!
                            target.state = 6;
                            target.ended_at = Some(db_now);
                            target.ended_rank = Some(run.next_ended_rank);
                            run.next_ended_rank += 1;
                            *steps_recorded += 1;
                            newly_ended_steps.push_back(to_seq);
                        }
                    }
                    JoinEval::Pending => {}
                }
            }
        }

        // B. Early failure check in Active state: if `completes_when` is already impossible,
        //    transition to ENDING (`state = 4`, `intended_end = 8 [Failed]`,
        //    `ending_task_policy = 2 [IncludeRunning]`) so open work drains cleanly.
        if run.state == 1 {
            let end_eval = evaluate_end_join(shape, steps);
            if end_eval == JoinEval::Impossible {
                let fail_env = build_graph_failure_envelope(shape, steps, outcomes);
                if run.open_steps > 0 {
                    // The slice holds the run row locked, active: the run enters its ending.
                    let rows = query_in(
                        tx,
                        log,
                        &CALL_ENTER_WORKFLOW_ENDING
                            .bind()
                            .value(&begun.workflow_run_id)
                            .value(&begun.retention_class_id)
                            .value(&8_i16)
                            .value(&2_i16)
                            .value(&8_i16)
                            .value(&Some(fail_env.clone()))
                            .value(&Option::<String>::None)
                            .value(&Option::<Vec<u8>>::None)
                            .value(&db_now)
                            .finish(),
                        deadline,
                    )
                    .await?;
                    EnterEndingAnswer::of_rows(
                        rows,
                        &CALL_ENTER_WORKFLOW_ENDING,
                        begun.workflow_run_id,
                    )?
                    .require(
                        EnterEndingAnswer::Entered,
                        CALL_ENTER_WORKFLOW_ENDING.name(),
                        begun.workflow_run_id,
                    )?;
                    run.state = 4;
                    run.intended_end = Some(8);
                    run.ending_task_policy = Some(2);
                    run.result_or_error = Some(fail_env);
                } else {
                    // Skip any remaining pending/ready steps before ending FAILED!
                    skip_all_unstarted_steps(run, steps, ready_set, db_now, steps_recorded);
                    flush_dirty_steps_and_run_in(tx, log, flushed, run, steps, ready_set, deadline)
                        .await?;
                    return Ok(PostSliceAction::EndRun {
                        end_state: 8,
                        result_or_error: Some(fail_env),
                        ending_task_policy: None,
                        ending_cause: 8,
                        steps_recorded: *steps_recorded,
                    });
                }
            }
        }

        // C. Phase 2: Dispatch READY steps when `state == 1` (Active).
        let mut dispatched_any_immediate_end = false;
        if run.state == 1
            && !ready_set.is_empty()
            && started_this_slice < options.max_starts_per_slice
        {
            let to_dispatch: Vec<i32> = ready_set
                .iter()
                .copied()
                .take(options.max_starts_per_slice - started_this_slice)
                .collect();

            for seq in to_dispatch {
                ready_set.remove(&seq);
                let Some(node_meta) = shape.node(seq) else {
                    continue;
                };
                if steps.get(&seq).is_none_or(|s| s.state != 2) {
                    continue;
                }

                match &node_meta.kind {
                    GraphNodeKind::Task(task_spec) => {
                        let outcome = prepare_task_root_in(
                            tx,
                            &start_context,
                            run,
                            steps,
                            outcomes,
                            &mut pending_starts,
                            seq,
                            task_spec,
                        )
                        .await?;
                        match outcome {
                            DispatchStepResult::Started => {
                                started_this_slice += 1;
                                *emitted_notices = true;
                                *steps_recorded += 1;
                            }
                            DispatchStepResult::FailedImmediately => {
                                *steps_recorded += 1;
                                newly_ended_steps.push_back(seq);
                                dispatched_any_immediate_end = true;
                            }
                            DispatchStepResult::Quarantine(detail) => {
                                write_root_starts_in(
                                    tx,
                                    &start_context,
                                    run.root_workflow_run_id,
                                    run.depth.saturating_add(1),
                                    &mut pending_starts,
                                )
                                .await?;
                                flush_dirty_steps_and_run_in(
                                    tx, log, flushed, run, steps, ready_set, deadline,
                                )
                                .await?;
                                return Ok(PostSliceAction::Quarantine {
                                    detail,
                                    steps_recorded: *steps_recorded,
                                });
                            }
                        }
                    }
                    GraphNodeKind::Sleep(sleep_spec) => {
                        let due_at = sleep_spec.target.resolve_due_at(db_now);
                        if due_at <= db_now {
                            // Past-instant sleep completes immediately.
                            let null_env = encode_plain_null_bytes();
                            insert_step_outcome_in(
                                tx,
                                log,
                                outcomes_leaf,
                                begun.workflow_run_id,
                                begun.retention_class_id,
                                seq,
                                db_now,
                                1,
                                None,
                                None,
                                Some(&null_env),
                                deadline,
                            )
                            .await?;
                            outcomes.insert(
                                seq,
                                StepOutcomeRow {
                                    signal_seq: None,
                                    envelope: Some(null_env),
                                },
                            );
                            if let Some(step) = steps.get_mut(&seq) {
                                step.state = 4;
                                step.started_at = Some(db_now);
                                step.due_at = Some(due_at);
                                step.ended_at = Some(db_now);
                                step.ended_rank = Some(run.next_ended_rank);
                                step.dirty = true;
                            }
                            run.next_ended_rank += 1;
                            *steps_recorded += 1;
                            newly_ended_steps.push_back(seq);
                            dispatched_any_immediate_end = true;
                        } else {
                            let _ = execute_in(
                                tx,
                                log,
                                &INSERT_OPEN_WAIT
                                    .bind()
                                    .value(&begun.workflow_run_id)
                                    .value(&due_at)
                                    .value(&seq)
                                    .value(&5_i16)
                                    .finish(),
                                deadline,
                            )
                            .await?;
                            open_waits.insert(seq, (5, Some(due_at)));
                            if let Some(step) = steps.get_mut(&seq) {
                                step.state = 3;
                                step.started_at = Some(db_now);
                                step.due_at = Some(due_at);
                                step.dirty = true;
                            }
                            run.open_steps += 1;
                            started_this_slice += 1;
                            *steps_recorded += 1;
                        }
                    }
                    GraphNodeKind::SignalWait(sig_spec) => {
                        let due_at = sig_spec.until.resolve_due_at(db_now);
                        // Check buffered signals first (oldest-first per signal name & match key).
                        let matched_buffered = try_consume_buffered_signal_in(
                            tx,
                            log,
                            signals_leaf,
                            outcomes_leaf,
                            pub_leaf,
                            begun.workflow_run_id,
                            begun.retention_class_id,
                            seq,
                            sig_spec,
                            reg,
                            due_at,
                            db_now,
                            outcomes,
                            &mut published_value_ids,
                            deadline,
                        )
                        .await?;
                        if matched_buffered {
                            if let Some(step) = steps.get_mut(&seq) {
                                step.state = 4;
                                step.started_at = Some(db_now);
                                step.due_at = Some(due_at);
                                step.ended_at = Some(db_now);
                                step.ended_rank = Some(run.next_ended_rank);
                                step.dirty = true;
                            }
                            run.next_ended_rank += 1;
                            *steps_recorded += 1;
                            newly_ended_steps.push_back(seq);
                            dispatched_any_immediate_end = true;
                        } else if due_at <= db_now {
                            // Past `until` with no buffered signal -> immediate timeout!
                            let code = BuiltInCode::SignalWaitTimedOut.as_str();
                            let err_id =
                                resolve_or_fallback_error_code_id(tx, log, reg, code, deadline)
                                    .await?;
                            let env = encode_step_error_envelope(
                                code,
                                Some("graph signal wait timed out"),
                                None,
                            );
                            insert_step_outcome_in(
                                tx,
                                log,
                                outcomes_leaf,
                                begun.workflow_run_id,
                                begun.retention_class_id,
                                seq,
                                db_now,
                                2,
                                Some(err_id),
                                None,
                                Some(&env),
                                deadline,
                            )
                            .await?;
                            outcomes.insert(
                                seq,
                                StepOutcomeRow {
                                    signal_seq: None,
                                    envelope: Some(env),
                                },
                            );
                            if let Some(step) = steps.get_mut(&seq) {
                                step.state = 5;
                                step.started_at = Some(db_now);
                                step.due_at = Some(due_at);
                                step.ended_at = Some(db_now);
                                step.ended_rank = Some(run.next_ended_rank);
                                step.dirty = true;
                            }
                            run.next_ended_rank += 1;
                            run.failed_steps += 1;
                            *steps_recorded += 1;
                            newly_ended_steps.push_back(seq);
                            dispatched_any_immediate_end = true;
                        } else {
                            let _ = execute_in(
                                tx,
                                log,
                                &INSERT_OPEN_WAIT
                                    .bind()
                                    .value(&begun.workflow_run_id)
                                    .value(&due_at)
                                    .value(&seq)
                                    .value(&6_i16)
                                    .finish(),
                                deadline,
                            )
                            .await?;
                            open_waits.insert(seq, (6, Some(due_at)));
                            if let Some(step) = steps.get_mut(&seq) {
                                step.state = 3;
                                step.started_at = Some(db_now);
                                step.due_at = Some(due_at);
                                step.dirty = true;
                            }
                            run.open_steps += 1;
                            started_this_slice += 1;
                            *steps_recorded += 1;
                        }
                    }
                    GraphNodeKind::ChildWorkflow(child_spec) => {
                        let outcome = prepare_child_root_in(
                            tx,
                            &start_context,
                            run,
                            steps,
                            outcomes,
                            &mut pending_starts,
                            seq,
                            child_spec,
                        )
                        .await?;
                        match outcome {
                            DispatchStepResult::Started => {
                                started_this_slice += 1;
                                *emitted_notices = true;
                                *steps_recorded += 1;
                            }
                            DispatchStepResult::FailedImmediately => {
                                *steps_recorded += 1;
                                newly_ended_steps.push_back(seq);
                                dispatched_any_immediate_end = true;
                            }
                            DispatchStepResult::Quarantine(detail) => {
                                write_root_starts_in(
                                    tx,
                                    &start_context,
                                    run.root_workflow_run_id,
                                    run.depth.saturating_add(1),
                                    &mut pending_starts,
                                )
                                .await?;
                                flush_dirty_steps_and_run_in(
                                    tx, log, flushed, run, steps, ready_set, deadline,
                                )
                                .await?;
                                return Ok(PostSliceAction::Quarantine {
                                    detail,
                                    steps_recorded: *steps_recorded,
                                });
                            }
                        }
                    }
                    GraphNodeKind::Join => {}
                }
            }
            write_root_starts_in(
                tx,
                &start_context,
                run.root_workflow_run_id,
                run.depth.saturating_add(1),
                &mut pending_starts,
            )
            .await?;
        }

        if dispatched_any_immediate_end || !newly_ended_steps.is_empty() {
            continue;
        }
        break;
    }

    if !published_value_ids.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &EMIT_PUBLISH_CHANGE_NOTICES
                .bind()
                .value(&begun.workflow_run_id)
                .value(&db_now)
                .value(&published_value_ids)
                .finish(),
            deadline,
        )
        .await?;
        Box::pin(owe_run_change_in(tx, log, begun.workflow_run_id, deadline)).await?;
        *emitted_notices = true;
    }

    // D. Phase 3: ENDING drain (`state == 4`).
    if run.state == 4 {
        let ending = run.ending_facts()?;
        let policy = ending.task_policy().to_db_code();
        skip_all_unstarted_steps(run, steps, ready_set, db_now, steps_recorded);

        // Cancel open sleeps & signal waits immediately.
        let open_wait_seqs: Vec<i32> = steps
            .values()
            .filter(|s| s.state == 3 && matches!(s.kind, 5 | 6))
            .map(|s| s.step_seq)
            .collect();
        if !open_wait_seqs.is_empty() {
            let _ = execute_in(
                tx,
                log,
                &DELETE_OPEN_WAITS
                    .bind()
                    .value(&begun.workflow_run_id)
                    .value(&open_wait_seqs)
                    .finish(),
                deadline,
            )
            .await?;
            for seq in open_wait_seqs {
                open_waits.remove(&seq);
                if let Some(step) = steps.get_mut(&seq) {
                    step.state = 7;
                    step.ended_at = Some(db_now);
                    step.ended_rank = Some(run.next_ended_rank);
                    step.dirty = true;
                }
                run.next_ended_rank += 1;
                run.open_steps = (run.open_steps - 1).max(0);
                *steps_recorded += 1;
            }
        }

        // Cancel waiting/claimed/parked/limit-waiting task steps via `horsies_end_task_run_batch`
        // and request stop (`state = 5, stop_cause = 4`) on begun tasks when policy == IncludeRunning (2).
        let open_task_steps: Vec<(i32, Uuid)> = steps
            .values()
            .filter(|s| s.kind == 1 && s.state == 3)
            .filter_map(|s| s.task_run_id.map(|tid| (s.step_seq, tid)))
            .collect();
        if !open_task_steps.is_empty() {
            let task_ids: Vec<Uuid> = open_task_steps.iter().map(|(_, tid)| *tid).collect();
            let q_rows = query_in(
                tx,
                log,
                &PEEK_OPEN_TASK_ATTEMPTS.bind().value(&task_ids).finish(),
                deadline,
            )
            .await?;
            let mut state_by_tid: HashMap<Uuid, i16> = HashMap::with_capacity(q_rows.len());
            for row in &q_rows {
                let tid: Uuid = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "task_run_id")?;
                let st: i16 = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "state")?;
                state_by_tid.insert(tid, st);
            }

            let mut cancel_items: Vec<EndTaskRunItem> = Vec::new();
            let mut cancel_seq_by_tid: HashMap<Uuid, i32> = HashMap::new();
            let mut running_tids_to_stop: Vec<Uuid> = Vec::new();

            for (seq, tid) in open_task_steps {
                match state_by_tid.get(&tid).copied() {
                    Some(1 | 2 | 4 | 6 | 7) => {
                        cancel_seq_by_tid.insert(tid, seq);
                        cancel_items.push(EndTaskRunItem {
                            task_run_id: tid,
                            retention_class_id: begun.retention_class_id,
                            codec_root: Some(CodecRoot::workflow_run(run.root_workflow_run_id)),
                            ended_by: AttemptEndedBy::WorkflowRunEnding,
                            fence: None,
                            seat_end: None,
                            exit_facts: None,
                            kind: EndTaskRunKind::Cancelled {
                                error_code: CancelCause::CancelledByWorkflowEnding
                                    .as_str()
                                    .to_owned(),
                                error_message: Some("workflow run ending".to_owned()),
                                error_data: None,
                            },
                            key_digest: None,
                            key_digest_known: true,
                        });
                    }
                    Some(3) if policy == 2 => {
                        running_tids_to_stop.push(tid);
                    }
                    _ => {}
                }
            }

            if !cancel_items.is_empty() {
                let mut cancelled_step_seqs = Vec::new();
                for chunk in cancel_items.chunks(64) {
                    let batch_res = end_task_run_batch_in_tx(
                        tx,
                        log,
                        None,
                        chunk,
                        EndBatchOptions::of_run_locked_at(db_now),
                        deadline,
                    )
                    .await
                    .map_err(|err| {
                        BrokerError::HistoryReadContract(format!(
                            "failed to cancel open step tasks in ending drain: {err}"
                        ))
                    })?;
                    if batch_res.emitted_notices {
                        *emitted_notices = true;
                    }
                    for (tid, outcome) in batch_res.results {
                        if matches!(
                            outcome,
                            crate::broker::terminalization::EndTaskRunItemOutcome::Applied { .. }
                        ) {
                            if let Some(&seq) = cancel_seq_by_tid.get(&tid) {
                                cancelled_step_seqs.push(seq);
                                if let Some(step) = steps.get_mut(&seq) {
                                    if step.state == 3 {
                                        step.state = 7;
                                        step.ended_at = Some(db_now);
                                        step.ended_rank = Some(run.next_ended_rank);
                                        step.dirty = true;
                                        run.next_ended_rank += 1;
                                        run.open_steps = (run.open_steps - 1).max(0);
                                        *steps_recorded += 1;
                                    }
                                }
                            }
                        }
                    }
                }
                // Remove redundant kind=1 inbox items inserted by our own synchronous cancellations.
                if !cancelled_step_seqs.is_empty() {
                    let _ = execute_in(
                        tx,
                        log,
                        &DELETE_INBOX_BY_STEPS
                            .bind()
                            .value(&begun.workflow_run_id)
                            .value(&cancelled_step_seqs)
                            .finish(),
                        deadline,
                    )
                    .await?;
                }
            }

            if !running_tids_to_stop.is_empty() {
                let _ = execute_in(
                    tx,
                    log,
                    &MARK_RUNNING_TASKS_STOP_REQUESTED
                        .bind()
                        .value(&running_tids_to_stop)
                        .value(&db_now)
                        .finish(),
                    deadline,
                )
                .await?;
            }
        }

        // Handle open child workflow steps during ENDING drain.
        let mut open_child_steps: Vec<(i32, Uuid, ChildAtParentEnd)> = Vec::new();
        for s in steps.values().filter(|s| s.kind == 4 && s.state == 3) {
            let Some(cid) = s.child_workflow_run_id else {
                return Err(started_child_step_without_child(run.id, s.step_seq));
            };
            open_child_steps.push((
                s.step_seq,
                cid,
                child_at_parent_end_of(shape, run.id, s.step_seq)?,
            ));
        }

        for (seq, cid, child_policy) in open_child_steps {
            match child_policy {
                ChildAtParentEnd::Cancel => {
                    child_cascades.push(ChildCascadeAction::Cancel {
                        child_run_id: cid,
                        ending_task_policy: policy,
                    });
                }
                ChildAtParentEnd::KeepRunning => {
                    // Release child step (`state = 8`) so parent does not wait for it.
                    if let Some(step) = steps.get_mut(&seq) {
                        step.state = 8;
                        step.ended_at = Some(db_now);
                        step.ended_rank = Some(run.next_ended_rank);
                        step.dirty = true;
                        run.next_ended_rank += 1;
                        run.open_steps = (run.open_steps - 1).max(0);
                        *steps_recorded += 1;
                    }
                }
            }
        }

        // Flush step & run updates.
        flush_dirty_steps_and_run_in(tx, log, flushed, run, steps, ready_set, deadline).await?;

        // Only transition to terminal state once every open step/child is terminal.
        if run.open_steps == 0 {
            let end_state = ending.intended_end().to_db_code();
            let final_payload = if end_state == 8 {
                Some(
                    run.result_or_error
                        .clone()
                        .unwrap_or_else(|| build_graph_failure_envelope(shape, steps, outcomes)),
                )
            } else {
                None
            };
            return Ok(PostSliceAction::EndRun {
                end_state,
                result_or_error: final_payload,
                ending_task_policy: Some(policy),
                ending_cause: 18,
                steps_recorded: *steps_recorded,
            });
        }

        return Ok(PostSliceAction::Suspend {
            steps_recorded: *steps_recorded,
        });
    }

    // E. Active state completion / failure evaluation once no open steps or ready steps remain!
    let has_any_non_terminal = steps.values().any(|s| s.state < 4);
    if run.state == 1 && run.open_steps == 0 && ready_set.is_empty() && !has_any_non_terminal {
        flush_dirty_steps_and_run_in(tx, log, flushed, run, steps, ready_set, deadline).await?;

        match evaluate_end_join(shape, steps) {
            JoinEval::Met => {
                // Copy output step's exact opaque stored bytes without decoding.
                let output_bytes = match shape.policy.output_step_seq {
                    Some(out_seq) => {
                        let out_row = outcomes.get(&out_seq);
                        match out_row {
                            Some(o) if o.signal_seq.is_some() => {
                                // Output came from a signal wait node: read raw signal payload bytes.
                                if let Some(sseq) = o.signal_seq {
                                    load_signal_payload_in(
                                        tx,
                                        log,
                                        signals_leaf,
                                        begun.workflow_run_id,
                                        begun.retention_class_id,
                                        sseq,
                                        deadline,
                                    )
                                    .await?
                                } else {
                                    None
                                }
                            }
                            Some(o) => o.envelope.clone(),
                            None => None,
                        }
                    }
                    None => None,
                };
                return Ok(PostSliceAction::EndRun {
                    end_state: 7,
                    result_or_error: output_bytes,
                    ending_task_policy: None,
                    ending_cause: 18,
                    steps_recorded: *steps_recorded,
                });
            }
            JoinEval::Impossible | JoinEval::Pending => {
                // Unmet end join -> terminal FAILED with no output stored.
                let fail_env = build_graph_failure_envelope(shape, steps, outcomes);
                return Ok(PostSliceAction::EndRun {
                    end_state: 8,
                    result_or_error: Some(fail_env),
                    ending_task_policy: None,
                    ending_cause: 18,
                    steps_recorded: *steps_recorded,
                });
            }
        }
    }

    // F. Flush dirty steps & ready-steps table and decide Suspend / ReArm / Yield.
    flush_dirty_steps_and_run_in(tx, log, flushed, run, steps, ready_set, deadline).await?;

    if run.state == 1 && !ready_set.is_empty() {
        return Ok(PostSliceAction::Yield {
            steps_recorded: *steps_recorded,
        });
    }

    // The open sleeps and signal waits of a paused run (2) resolve at their time too: its wake-up entry
    // stays, due at the earliest of them. Without a due time the release would delete the entry.
    if matches!(run.state, 1 | 2) {
        if let Some(min_due) = open_waits.values().filter_map(|(_, due)| *due).min() {
            return Ok(PostSliceAction::ReArm {
                next_due_at: min_due,
                steps_recorded: *steps_recorded,
            });
        }
    }

    Ok(PostSliceAction::Suspend {
        steps_recorded: *steps_recorded,
    })
}

// ---------------------------------------------------------------------------
// Task Step & Child Workflow Step Dispatch
// ---------------------------------------------------------------------------

enum DispatchStepResult {
    Started,
    FailedImmediately,
    Quarantine(QuarantineDetail),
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

/// Builds the workflow error envelope when `completes_when` cannot be met:
/// - Never includes any workflow output value.
/// - Lists the end join members that did not complete
///   (`EndJoinNotMetDetail`, capped at `END_JOIN_NOT_MET_CAP = 100`, with their
///   total) and surfaces the first failed step's error code/message directly
///   without any `SUB_WORKFLOW_FAILED` wrapper.
fn build_graph_failure_envelope(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &HashMap<i32, StepOutcomeRow>,
) -> Vec<u8> {
    let mut primary_code: Option<String> = None;
    let mut primary_message: Option<String> = None;

    for node in &shape.nodes {
        let Some(step) = steps.get(&node.step_seq) else {
            continue;
        };
        if step.state == 5 && primary_code.is_none() {
            if let Some(out) = outcomes.get(&node.step_seq) {
                if let Some(env_bytes) = out.envelope.as_deref() {
                    if let Ok(env) = decode_step_error_envelope(env_bytes) {
                        primary_code = Some(env.code);
                        primary_message = env.message;
                    }
                }
            }
        }
    }

    let detail = EndJoinNotMetDetail::bounded(
        end_join_not_completed(shape, steps),
        primary_code,
        primary_message,
    );
    encode_end_join_not_met_envelope(&detail)
}

fn build_upstream_outcome_map(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &HashMap<i32, StepOutcomeRow>,
    signal_payloads: &HashMap<i32, Vec<u8>>,
    cancelled_causes: &HashMap<i32, CancelCause>,
    rank_bound: i32,
) -> Result<HashMap<i32, UpstreamStepOutcome>, QuarantineDetail> {
    let mut map = HashMap::with_capacity(steps.len());
    for node in &shape.nodes {
        let Some(step) = steps.get(&node.step_seq) else {
            continue;
        };
        let visible_ended = step.state >= 4 && step.ended_rank.is_some_and(|r| r < rank_bound);
        let val = if !visible_ended {
            UpstreamStepOutcome::NotEnded {
                node_id: node.node_id.clone(),
                step_seq: node.step_seq,
            }
        } else {
            match step.state {
                4 => {
                    let stored = outcomes
                        .get(&node.step_seq)
                        .and_then(|o| {
                            if o.signal_seq.is_some() {
                                signal_payloads.get(&node.step_seq).cloned()
                            } else {
                                o.envelope.clone()
                            }
                        })
                        .unwrap_or_else(encode_plain_null_bytes);
                    UpstreamStepOutcome::Succeeded {
                        stored_value: stored,
                    }
                }
                5 => {
                    // Every writer of a failed step writes its outcome row with its
                    // error envelope (CHECK horsies_workflow_run_step_outcomes_code_by_kind).
                    let Some(env) = outcomes
                        .get(&node.step_seq)
                        .and_then(|o| o.envelope.clone())
                    else {
                        return Err(QuarantineDetail::record_unreadable(
                            UnreadableRecord::StepOutcome,
                            &format!(
                                "failed step {} ({}) has no stored error envelope",
                                node.step_seq, node.node_id
                            ),
                        ));
                    };
                    let decoded = decode_step_error_envelope(&env).ok();
                    let cancel_cause = decoded
                        .as_ref()
                        .and_then(|e| CancelCause::from_str_code(&e.code));
                    let deadline_cause = decoded
                        .as_ref()
                        .and_then(|e| crate::catalog::DeadlineCause::from_str_code(&e.code));
                    UpstreamStepOutcome::Failed {
                        error_envelope: env,
                        ended_at: step.ended_at,
                        cancel_cause,
                        deadline_cause,
                    }
                }
                6 => UpstreamStepOutcome::Skipped {
                    node_id: node.node_id.clone(),
                    step_seq: node.step_seq,
                },
                7 => UpstreamStepOutcome::Cancelled {
                    node_id: node.node_id.clone(),
                    step_seq: node.step_seq,
                    ended_at: step.ended_at,
                    cancel_cause: cancelled_causes.get(&node.step_seq).copied(),
                    deadline_cause: None,
                },
                8 => {
                    let (Some(child_run), Some(released_at)) =
                        (step.child_workflow_run_id, step.ended_at)
                    else {
                        return Err(QuarantineDetail::record_unreadable(
                            UnreadableRecord::StepOutcome,
                            &format!(
                                "released step {} names no child run or no release time",
                                node.step_seq
                            ),
                        ));
                    };
                    UpstreamStepOutcome::Released {
                        node_id: node.node_id.clone(),
                        step_seq: node.step_seq,
                        child_run,
                        released_at,
                    }
                }
                // `visible_ended` holds a state of at least 4; the CHECK
                // horsies_workflow_run_steps_state_known holds 1 to 8.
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

/// What the end of run `workflow_run_id` does to the child of its child step
/// `step_seq`: the `when_parent_ends` of the step's node in `shape`. Pure.
///
/// Errors: [`BrokerError::HistoryReadContract`] naming the run and the step
/// when the shape holds no child workflow node at the step: the build writes
/// a child step only for such a node, so the step row and the shape disagree.
fn child_at_parent_end_of(
    shape: &DecodedGraphShape,
    workflow_run_id: Uuid,
    step_seq: i32,
) -> Result<ChildAtParentEnd, BrokerError> {
    match shape.node(step_seq).map(|node| &node.kind) {
        Some(GraphNodeKind::ChildWorkflow(spec)) => Ok(spec.when_parent_ends),
        Some(
            GraphNodeKind::Task(_)
            | GraphNodeKind::Sleep(_)
            | GraphNodeKind::SignalWait(_)
            | GraphNodeKind::Join,
        )
        | None => Err(BrokerError::HistoryReadContract(format!(
            "child step {step_seq} of workflow run {workflow_run_id} has no child workflow node \
             in the run's graph shape"
        ))),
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

async fn finalize_release_action(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    action: PostSliceAction,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    match action {
        PostSliceAction::EndRun {
            end_state,
            result_or_error,
            ending_task_policy,
            ending_cause,
            steps_recorded,
        } => {
            Box::pin(finish_end_workflow_run(
                pool,
                log,
                begun,
                end_state,
                result_or_error,
                ending_task_policy,
                ending_cause,
                steps_recorded,
                notice_pump,
            ))
            .await
        }
        PostSliceAction::Yield { steps_recorded } => {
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
            outcome_of_release(begun, rel, GraphWakeUpOutcome::Yielded)
        }
        PostSliceAction::ReArm {
            next_due_at,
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
                    next_route_id: None,
                },
            )
            .await?;
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            outcome_of_release(begun, rel, GraphWakeUpOutcome::ReArmed { next_due_at })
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
            outcome_of_release(begun, rel, GraphWakeUpOutcome::Suspended)
        }
        PostSliceAction::Quarantine {
            detail,
            steps_recorded,
        } => {
            Box::pin(quarantine_run(
                pool,
                log,
                begun,
                &detail,
                steps_recorded,
                notice_pump,
            ))
            .await
        }
        PostSliceAction::AlreadyEnded(state) => Ok(GraphWakeUpOutcome::AlreadyEnded { state }),
        PostSliceAction::LostClaim => Ok(GraphWakeUpOutcome::LostClaim),
        PostSliceAction::RunAbsent => Ok(GraphWakeUpOutcome::RunAbsent),
    }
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

#[allow(clippy::too_many_arguments)]
async fn finish_end_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    end_state: i16,
    result_or_error: Option<Vec<u8>>,
    ending_task_policy: Option<i16>,
    ending_cause: i16,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpOutcome, BrokerError> {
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
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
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

    match written {
        WorkflowRunEndWrite::Ended { ended_at, .. } => {
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            Ok(match state {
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
            })
        }
        WorkflowRunEndWrite::AlreadyEnded { .. } => Ok(GraphWakeUpOutcome::AlreadyEnded { state }),
        WorkflowRunEndWrite::LostClaim => Ok(GraphWakeUpOutcome::LostClaim),
        WorkflowRunEndWrite::RunAbsent => Ok(GraphWakeUpOutcome::RunAbsent),
    }
}

async fn quarantine_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    detail: &QuarantineDetail,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, quarantine::first_statement(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        },
        detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded,
    };
    let written = quarantine_run_in(&mut tx, log, &request, deadline).await?;
    tx.commit(deadline).await?;
    crash_site(CrashPoint::AfterQuarantineCommit);
    match written {
        QuarantineWrite::Quarantined(current) | QuarantineWrite::AlreadyQuarantined(current) => {
            if let Some(open_pools) = notice_pump {
                NoticePump::poke(open_pools);
            }
            Ok(GraphWakeUpOutcome::Quarantined {
                reason: detail.reason(),
                quarantine_event_seq: current.quarantine.event_seq(),
                quarantined_at: current.quarantined_at,
            })
        }
        QuarantineWrite::AlreadyEnded(state) => Ok(GraphWakeUpOutcome::AlreadyEnded { state }),
        QuarantineWrite::StateKept(_state) => {
            // An active-run reason met a paused or ending run: nothing was
            // quarantined. Release the wake-up; the run's policy goes on
            // (a paused run suspends its next wake-up, an ending run drains).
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
            outcome_of_release(begun, rel, GraphWakeUpOutcome::Yielded)
        }
        QuarantineWrite::LostClaim => Ok(GraphWakeUpOutcome::LostClaim),
        QuarantineWrite::RunAbsent => Ok(GraphWakeUpOutcome::RunAbsent),
    }
}

async fn deliver_child_cascades(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    run_leaf: &str,
    retention_class_id: i16,
    cascades: &[ChildCascadeAction],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if cascades.is_empty() {
        return Ok(());
    }
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let child_ids: Vec<Uuid> = cascades
        .iter()
        .map(|a| match a {
            ChildCascadeAction::Cancel { child_run_id, .. }
            | ChildCascadeAction::Pause { child_run_id }
            | ChildCascadeAction::Resume { child_run_id } => *child_run_id,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let _ = query_in(
        &mut tx,
        log,
        &LOCK_WORKFLOW_RUNS_SHARED_ASC
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&child_ids)
            .finish(),
        deadline,
    )
    .await?;

    let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, log, deadline).await?;

    let mut ordered: Vec<&ChildCascadeAction> = cascades.iter().collect();
    ordered.sort_by_key(|a| match a {
        ChildCascadeAction::Cancel { child_run_id, .. }
        | ChildCascadeAction::Pause { child_run_id }
        | ChildCascadeAction::Resume { child_run_id } => *child_run_id,
    });

    for action in ordered {
        let (child_id, cmd, policy) = match *action {
            ChildCascadeAction::Cancel {
                child_run_id,
                ending_task_policy,
            } => (child_run_id, 3_i16, Some(ending_task_policy)),
            ChildCascadeAction::Pause { child_run_id } => (child_run_id, 8_i16, None),
            ChildCascadeAction::Resume { child_run_id } => (child_run_id, 7_i16, None),
        };
        let RunRowProbe::Found(child) = load_run_row_in(
            &mut tx,
            log,
            run_leaf,
            child_id,
            retention_class_id,
            false,
            deadline,
        )
        .await?
        else {
            continue;
        };
        if child.state >= 7 {
            continue;
        }
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_INBOX_COMMAND
                .bind()
                .value(&child_id)
                .value(&cmd)
                .value(&policy)
                .finish(),
            deadline,
        )
        .await?;

        if matches!(child.state, 1 | 2 | 4) {
            let eff_ver = child
                .pending_version_id
                .unwrap_or(child.workflow_version_id);
            if let Some((route_id, priority)) =
                resolve_wake_up_route_in(&mut tx, log, eff_ver, child.wake_up_placement, deadline)
                    .await?
            {
                let _ = query_in(
                    &mut tx,
                    log,
                    &CALL_ARM_WAKE_UP
                        .bind()
                        .value(&child_id)
                        .value(&retention_class_id)
                        .value(&route_id)
                        .value(&priority)
                        .value(&db_now)
                        .value(&child.run_limit_id)
                        .value(&child.limit_key_digest)
                        .finish(),
                    deadline,
                )
                .await?;
            }
        }
    }

    tx.commit(deadline).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Low-Level Leaf Queries & Helpers
// ---------------------------------------------------------------------------

enum RunRowProbe {
    Found(Box<WorkflowRunLeafRow>),
    Absent,
}

fn decode_run_row(row: &crate::db::Row) -> Result<WorkflowRunLeafRow, BrokerError> {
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
        pending_version_id: row
            .try_get("pending_version_id")
            .map_err(col("pending_version_id"))?,
        shape_id: row.try_get("shape_id").map_err(col("shape_id"))?,
        open_steps: row.try_get("open_steps").map_err(col("open_steps"))?,
        failed_steps: row.try_get("failed_steps").map_err(col("failed_steps"))?,
        next_ended_rank: row
            .try_get("next_ended_rank")
            .map_err(col("next_ended_rank"))?,
        state: row.try_get("state").map_err(col("state"))?,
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
        wake_up_placement: row
            .try_get("wake_up_placement")
            .map_err(col("wake_up_placement"))?,
        intended_end: row.try_get("intended_end").map_err(col("intended_end"))?,
        ending_task_policy: row
            .try_get("ending_task_policy")
            .map_err(col("ending_task_policy"))?,
        run_limit_id: row.try_get("run_limit_id").map_err(col("run_limit_id"))?,
        limit_key_digest: row
            .try_get("limit_key_digest")
            .map_err(col("limit_key_digest"))?,
        input: row.try_get("input").map_err(col("input"))?,
        result_or_error: row
            .try_get("result_or_error")
            .map_err(col("result_or_error"))?,
        trace_id: row.try_get("trace_id").map_err(col("trace_id"))?,
        trace_carrier: row.try_get("trace_carrier").map_err(col("trace_carrier"))?,
        schedule_name: row.try_get("schedule_name").map_err(col("schedule_name"))?,
        lineage: crate::workflow_engine::durable::origin::RunLineage::of_row(row, LOAD_RUN_LEAF)?,
    })
}

fn build_run_select_sql(leaf: &str, for_update: bool) -> String {
    let lock_suffix = if for_update { " FOR UPDATE" } else { "" };
    let lineage = crate::workflow_engine::durable::origin::LINEAGE_COLUMNS;
    format!(
        "SELECT \
             r.id, r.root_workflow_run_id, r.parent_workflow_run_id, r.workflow_version_id, \
             r.pending_version_id, r.shape_id, r.open_steps, r.failed_steps, r.next_ended_rank, \
             r.state, r.form, r.depth, r.build_stage, r.origin, r.wake_up_state, \
             r.wake_up_generation, r.wake_up_worker_id, r.wake_up_placement, r.intended_end, \
             r.ending_task_policy, r.run_limit_id, r.limit_key_digest, r.input, \
             r.result_or_error, r.trace_id, r.trace_carrier, {lineage}, \
             (SELECT sn.name FROM horsies.horsies_schedule_names sn \
              WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM horsies.{leaf} r \
         WHERE r.id = $1 AND r.retention_class_id = $2{lock_suffix}"
    )
}

async fn load_run_row_on(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<RunRowProbe, BrokerError> {
    let sql = build_run_select_sql(leaf, false);
    let rows = match crate::broker::core_rows::query_unnamed_on(
        conn,
        log,
        "graph_steps_load_run_leaf_on",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(r) => r,
        Err(err) if is_undefined_table(&err) => return Ok(RunRowProbe::Absent),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    match first_row(rows) {
        Some(row) => Ok(RunRowProbe::Found(Box::new(decode_run_row(&row)?))),
        None => Ok(RunRowProbe::Absent),
    }
}

async fn load_run_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    for_update: bool,
    deadline: WorkDeadline,
) -> Result<RunRowProbe, BrokerError> {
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
        Err(err) if is_undefined_table(&err) => return Ok(RunRowProbe::Absent),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    match first_row(rows) {
        Some(row) => Ok(RunRowProbe::Found(Box::new(decode_run_row(&row)?))),
        None => Ok(RunRowProbe::Absent),
    }
}

async fn load_workflow_version_meta_on(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    workflow_version_id: i32,
    deadline: WorkDeadline,
) -> Result<WorkflowVersionMeta, BrokerError> {
    let rows = query_on(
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
/// read, with its cause (inner).
async fn build_input_on(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    run: &WorkflowRunLeafRow,
    deadline: WorkDeadline,
) -> Result<Result<Vec<u8>, String>, BrokerError> {
    let Some(origin) = WorkflowOrigin::from_db_code(run.origin) else {
        panic!(
            "graph run {} has origin {}, outside its CHECK",
            run.id, run.origin
        );
    };
    let owner = StoredInputOwner {
        workflow_run_id: run.id,
        root_workflow_run_id: run.root_workflow_run_id,
        origin,
        segment: None,
        schedule_name: run.schedule_name.as_deref(),
    };
    match owner.input_form() {
        StoredInputForm::SubjectReference => {
            let mut tx = conn.begin(IsolationLevel::RepeatableRead, deadline).await?;
            let text =
                resolve_end_hook_input_text_in(&mut tx, log, &run.input, codec, deadline).await;
            roll_back(tx, deadline).await?;
            Ok(text?.map_err(|cause| cause.to_string()))
        }
        StoredInputForm::Value(context) => Ok(decode_build_input(codec, &run.input, &context)),
    }
}

fn decode_build_input(
    codec: Option<&dyn ValueCodec>,
    input: &[u8],
    context: &CodecContext,
) -> Result<Vec<u8>, String> {
    if input.is_empty() {
        return Err("stored workflow input is empty".to_owned());
    }
    if input[0] == CODEC_HEADER_PLAIN {
        return Ok(input[1..].to_vec());
    }
    decode_stored_bytes(codec, input, context)
        .map_err(|err| format!("failed to decode workflow input: {err}"))
}

async fn load_inbox_on(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Vec<InboxRow>, BrokerError> {
    let rows = query_on(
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

fn decode_inbox_rows(rows: &[crate::db::Row]) -> Result<Vec<InboxRow>, BrokerError> {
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
/// the CHECK `horsies_workflow_run_inbox_shape_by_kind`: `what` says how. Pure.
fn inbox_shape_defect(workflow_run_id: Uuid, item: &InboxRow, what: &str) -> BrokerError {
    RowDecodeError::Shape {
        statement: LOAD_INBOX_ITEMS.name(),
        reason: format!(
            "inbox item {} (kind {}) of workflow run {workflow_run_id} {what} (CHECK \
             horsies_workflow_run_inbox_shape_by_kind)",
            item.seq, item.kind
        ),
    }
    .into()
}

/// The defect of an inbox item that names a step of the graph run with no
/// step row. A step row is written at build and never removed while the run
/// lives, so its absence breaks the history contract. Pure.
fn inbox_step_missing(workflow_run_id: Uuid, item: &InboxRow, step_seq: i32) -> BrokerError {
    BrokerError::HistoryReadContract(format!(
        "inbox item {} (kind {}) of graph workflow run {workflow_run_id} names step {step_seq}, \
         which has no step row",
        item.seq, item.kind
    ))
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

async fn load_all_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<BTreeMap<i32, StepRow>, BrokerError> {
    let sql = format!(
        "SELECT \
             step_seq, kind, state, task_run_id, child_workflow_run_id, due_at, \
             started_at, ended_at, ended_rank, input_rank_bound, \
             remaining_dependencies, succeeded_dependencies, failed_dependencies, \
             static_input, limit_key_digest, signal_name_ids, signal_match_key_digests \
         FROM horsies.{steps_leaf} \
         WHERE workflow_run_id = $1 AND retention_class_id = $2 \
         ORDER BY step_seq ASC"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        LOAD_ALL_STEPS,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await?;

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
                static_input: row.try_get("static_input").map_err(col("static_input"))?,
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
    Ok(map)
}

async fn load_all_outcomes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    outcomes_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<HashMap<i32, StepOutcomeRow>, BrokerError> {
    let sql = format!(
        "SELECT step_seq, signal_seq, envelope \
         FROM horsies.{outcomes_leaf} \
         WHERE workflow_run_id = $1 AND retention_class_id = $2"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "graph_steps_load_all_outcomes",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await?;

    let mut map = HashMap::with_capacity(rows.len());
    for row in &rows {
        let col = |name: &'static str| {
            move |cause: tokio_postgres::Error| {
                BrokerError::RowDecode(RowDecodeError::Column {
                    statement: "graph_steps_load_all_outcomes",
                    column: name,
                    cause,
                })
            }
        };
        let step_seq: i32 = row.try_get("step_seq").map_err(col("step_seq"))?;
        map.insert(
            step_seq,
            StepOutcomeRow {
                signal_seq: row.try_get("signal_seq").map_err(col("signal_seq"))?,
                envelope: row.try_get("envelope").map_err(col("envelope"))?,
            },
        );
    }
    Ok(map)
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
    ) -> Result<Option<Self>, BrokerError> {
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
            (None, Some(_)) | (Some(_), None | Some(_)) => {
                Err(BrokerError::HistoryReadContract(format!(
                    "graph step {step_seq}: signal_name_ids {signal_name_ids:?} and \
                     signal_match_key_digests {match_key_digests:?} hold no single signal wait"
                )))
            }
        }
    }
}

/// The dependency count of graph node `step_seq` as the stored smallint.
/// Counts above `i16::MAX` are a history contract error, never clamped.
fn dependency_count_i16(step_seq: i32, dep_count: usize) -> Result<i16, BrokerError> {
    i16::try_from(dep_count).map_err(|_| {
        BrokerError::HistoryReadContract(format!(
            "graph node {step_seq} has {dep_count} distinct dependencies, above the smallint \
             range"
        ))
    })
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
                            BrokerError::HistoryReadContract(format!(
                                "signal {:?} missing after registry check",
                                spec.signal_name
                            ))
                        },
                    )?,
                    match_key_digest: spec.match_key_digest,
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
                static_input: static_inputs_by_seq.get(&node.step_seq).cloned(),
                limit_key_digest: input_field_keys.get(&node.step_seq).copied(),
                signal_wait,
                dirty: false,
            };
            Ok((node.step_seq, step))
        })
        .collect()
}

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
) -> Result<(), BrokerError> {
    // No outcome of the step can exist: a step's outcome is written once, by
    // the transaction that ends the step (the end of its task run for a step
    // that has one, this function for any other), and every caller ends a
    // step that has not ended, under the run row lock and the workflow run
    // lock.
    let sql = format!(
        "INSERT INTO horsies.{outcomes_leaf} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
    );
    execute_unnamed_in(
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
    .await?;
    Ok(())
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
) -> Result<(), BrokerError> {
    let sql = format!(
        "INSERT INTO horsies.{pub_leaf} AS pv ( \
             workflow_run_id, set_at, value_name_id, step_seq, publish_count, retention_class_id \
         ) VALUES ($1, $2, $3, $4, 1, $5) \
         ON CONFLICT (workflow_run_id, value_name_id, retention_class_id) \
         DO UPDATE SET set_at = EXCLUDED.set_at, step_seq = EXCLUDED.step_seq, \
                       publish_count = pv.publish_count + 1"
    );
    execute_unnamed_in(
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
    .await?;
    Ok(())
}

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
    outcomes: &mut HashMap<i32, StepOutcomeRow>,
    step_seq: i32,
    error_code: &str,
    message: &str,
    db_now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let err_id = resolve_or_fallback_error_code_id(tx, log, reg, error_code, deadline).await?;
    let env = encode_step_error_envelope(error_code, Some(message), None);
    insert_step_outcome_in(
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
    )
    .await?;
    outcomes.insert(
        step_seq,
        StepOutcomeRow {
            signal_seq: None,
            envelope: Some(env),
        },
    );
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
    Ok(())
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
                crate::operations::wire::families::sends::resolve::max_attempts_of_options(
                    &task_options,
                )
                .map_err(|failure| {
                    BrokerError::HistoryReadContract(format!(
                        "task {name:?} stored options do not give its attempts: {failure:?}"
                    ))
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
        crate::catalog::DeadlineCause::DeadlinePassedBeforeAttempt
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
/// a task or its claim route, a child workflow version (a deployment cause of
/// the node's start), or a signal name that the workflow does not declare (a
/// build problem). Pure.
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
                if reg.resolve_task_route(spec).is_none() {
                    return deployment(node.step_seq, DeployCode::TaskNotRegistered);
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

/// Takes the limit key lock of every limited node of `shape` that this slice
/// may start, and of `extra_limit_keys`, in ascending order, before the slice
/// writes any in-flight row. The key of a node is the one that its start
/// takes ([`limit_keys::step_limit_key`]): from the limit, the run, or the key
/// that the build stored on its step row in `steps`. A node with no key takes
/// no lock: its start refuses before it arrives.
///
/// Errors: the registry contract errors of a target's limit; the lock
/// statement failed.
#[allow(clippy::too_many_arguments)]
async fn prelock_dispatch_limit_keys_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    owner_workflow_run_id: Uuid,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    steps: &BTreeMap<i32, StepRow>,
    extra_limit_keys: &[(i32, Uuid)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut keys: BTreeSet<(i32, Uuid)> = extra_limit_keys.iter().copied().collect();

    for node in &shape.nodes {
        let limit = match &node.kind {
            GraphNodeKind::Task(spec) => match reg.tasks.get(&spec.task_name) {
                Some(meta) => meta.run_limit(&spec.task_name)?,
                None => None,
            },
            GraphNodeKind::ChildWorkflow(spec) => {
                match reg.resolve_child_version(&spec.workflow_name, spec.version) {
                    Some(meta) => meta.run_limit(&spec.workflow_name)?,
                    None => None,
                }
            }
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => None,
        };
        let Some(limit) = limit else {
            continue;
        };
        let stored_key = steps
            .get(&node.step_seq)
            .and_then(|step| step.limit_key_digest);
        match limit_keys::step_limit_key(limit, stored_key, owner_workflow_run_id) {
            limit_keys::StepLimitKey::Known(digest) => {
                let _ = keys.insert((limit.run_limit_id, digest));
            }
            limit_keys::StepLimitKey::InputFieldKeyNotStored { .. } => {}
        }
    }

    if !keys.is_empty() {
        let lim_ids: Vec<i32> = keys.iter().map(|(l, _)| *l).collect();
        let lim_digests: Vec<Uuid> = keys.iter().map(|(_, d)| *d).collect();
        let _ = query_in(
            tx,
            log,
            &LOCK_LIMIT_KEYS_EXCL_ASC
                .bind()
                .value(&LOCK_NS_LIMIT_KEY)
                .value(&lim_ids)
                .value(&lim_digests)
                .finish(),
            deadline,
        )
        .await?;
    }
    Ok(())
}

async fn resolve_wake_up_route_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_version_id: i32,
    wake_up_placement: i16,
    deadline: WorkDeadline,
) -> Result<Option<(i32, i16)>, BrokerError> {
    let rows = query_in(
        tx,
        log,
        &RESOLVE_WORKFLOW_WAKE_UP_ROUTE
            .bind()
            .value(&workflow_version_id)
            .value(&wake_up_placement)
            .finish(),
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    Ok(Some((
        column(&row, &RESOLVE_WORKFLOW_WAKE_UP_ROUTE, "route_id")?,
        column(&row, &RESOLVE_WORKFLOW_WAKE_UP_ROUTE, "wake_up_priority")?,
    )))
}

async fn resolve_or_fallback_error_code_id(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    reg: &RegistryLookup,
    code: &str,
    deadline: WorkDeadline,
) -> Result<i32, BrokerError> {
    if let Ok(id) = reg.error_code_id(code) {
        return Ok(id);
    }
    let rows = query_in(
        tx,
        log,
        &LOAD_ERROR_CODES_BY_NAME
            .bind()
            .value(&vec![code.to_owned()])
            .finish(),
        deadline,
    )
    .await?;
    if let Some(row) = first_row(rows) {
        return Ok(column(&row, &LOAD_ERROR_CODES_BY_NAME, "error_code_id")?);
    }
    static ENSURE_ENGINE_ERROR_CODE: TypedStatement = TypedStatement::new(
        "graph_steps_ensure_engine_error_code",
        "INSERT INTO horsies.horsies_error_codes (error_code_id, code) \
         SELECT (coalesce(max(error_code_id), 0) + 1)::integer, $1 \
         FROM horsies.horsies_error_codes \
         ON CONFLICT (code) DO NOTHING \
         RETURNING error_code_id",
        &[ParameterType::Text],
    );
    let ins_rows = query_in(
        tx,
        log,
        &ENSURE_ENGINE_ERROR_CODE.bind().value(&code).finish(),
        deadline,
    )
    .await?;
    if let Some(row) = first_row(ins_rows) {
        return Ok(column(&row, &ENSURE_ENGINE_ERROR_CODE, "error_code_id")?);
    }
    let rows2 = query_in(
        tx,
        log,
        &LOAD_ERROR_CODES_BY_NAME
            .bind()
            .value(&vec![code.to_owned()])
            .finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows2, &LOAD_ERROR_CODES_BY_NAME)?;
    Ok(column(&row, &LOAD_ERROR_CODES_BY_NAME, "error_code_id")?)
}

// ---------------------------------------------------------------------------
// Graph Signal-Wait Matching Helpers (`kind = 6`)
// ---------------------------------------------------------------------------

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
    outcomes: &mut HashMap<i32, StepOutcomeRow>,
    open_waits: &mut BTreeMap<i32, (i16, Option<DateTime<Utc>>)>,
    published_value_ids: &mut Vec<i32>,
    db_now: DateTime<Utc>,
    deadline: WorkDeadline,
) -> Result<Option<i32>, BrokerError> {
    let sql = format!(
        "SELECT signal_name_id, match_key_digest, arrived_at, consumed_by_step_seq \
         FROM horsies.{signals_leaf} \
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
        Err(err) if is_undefined_table(&err) => return Ok(None),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let consumed: Option<i32> =
        row.try_get("consumed_by_step_seq")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_steps_read_signal_row",
                column: "consumed_by_step_seq",
                cause,
            })?;
    if consumed.is_some() {
        return Ok(None);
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
        return Ok(None);
    };

    let consume_sql = format!(
        "UPDATE horsies.{signals_leaf} \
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
        return Ok(None);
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

    insert_step_outcome_in(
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
    )
    .await?;
    outcomes.insert(
        step_seq,
        StepOutcomeRow {
            signal_seq: Some(signal_seq),
            envelope: None,
        },
    );

    if let Some(node) = shape.node(step_seq) {
        if let Some(pub_name) = node.kind.publish_as() {
            let val_id = reg.declared_value_name_id(workflow_run_id, step_seq, pub_name);
            upsert_published_value_in(
                tx,
                log,
                pub_leaf,
                workflow_run_id,
                retention_class_id,
                val_id,
                step_seq,
                db_now,
                deadline,
            )
            .await?;
            published_value_ids.push(val_id);
        }
    }

    Ok(Some(step_seq))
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
        "horsies_workflow_run_signals",
        "horsies_workflow_run_events",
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
    sig_spec: &crate::workflow_engine::graph_runtime::GraphSignalWaitNodeSpec,
    reg: &RegistryLookup,
    due_at: DateTime<Utc>,
    db_now: DateTime<Utc>,
    outcomes: &mut HashMap<i32, StepOutcomeRow>,
    published_value_ids: &mut Vec<i32>,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let Some(&sig_name_id) = reg.signal_ids_by_name.get(&sig_spec.signal_name) else {
        return Ok(false);
    };

    let (sql, params): (String, Vec<ParameterType>) = match sig_spec.match_key_digest {
        Some(_) => (
            format!(
                "SELECT signal_seq \
                 FROM horsies.{signals_leaf} \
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
                 FROM horsies.{signals_leaf} \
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

    let rows = match sig_spec.match_key_digest {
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
        Err(err) if is_undefined_table(&err) => return Ok(false),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(false);
    };
    let signal_seq: i64 = row
        .try_get("signal_seq")
        .map_err(|cause| RowDecodeError::Column {
            statement: "graph_steps_find_buffered_signal",
            column: "signal_seq",
            cause,
        })?;

    let consume_sql = format!(
        "UPDATE horsies.{signals_leaf} \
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
        return Ok(false);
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

    insert_step_outcome_in(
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
    )
    .await?;
    outcomes.insert(
        step_seq,
        StepOutcomeRow {
            signal_seq: Some(signal_seq),
            envelope: None,
        },
    );

    if let Some(pub_name) = sig_spec.publish_as.as_deref() {
        let val_id = reg.declared_value_name_id(workflow_run_id, step_seq, pub_name);
        upsert_published_value_in(
            tx,
            log,
            pub_leaf,
            workflow_run_id,
            retention_class_id,
            val_id,
            step_seq,
            db_now,
            deadline,
        )
        .await?;
        published_value_ids.push(val_id);
    }

    Ok(true)
}

async fn load_signal_payload_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    signals_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    signal_seq: i64,
    deadline: WorkDeadline,
) -> Result<Option<Vec<u8>>, BrokerError> {
    let sql = format!(
        "SELECT payload FROM horsies.{signals_leaf} \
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
        Err(err) if is_undefined_table(&err) => return Ok(None),
        Err(err) => return Err(BrokerError::Statement(err)),
    };
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let payload: Vec<u8> = row
        .try_get("payload")
        .map_err(|cause| RowDecodeError::Column {
            statement: "graph_steps_load_signal_payload",
            column: "payload",
            cause,
        })?;
    Ok(Some(payload))
}

mod limit_keys;
mod root_dispatch;
mod step_flush;

#[cfg(test)]
mod missing_facts_tests;

#[cfg(test)]
mod root_dispatch_tests;

#[cfg(test)]
mod set_writes_tests;

#[cfg(test)]
mod signal_wait_tests;

#[cfg(test)]
mod upstream_outcome_tests {
    use super::*;
    use crate::workflow_engine::graph_runtime::{GraphEndRule, GraphNodeKind, ShapeNodeMeta};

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
            static_input: None,
            limit_key_digest: None,
            signal_wait: None,
            dirty: false,
        };
        BTreeMap::from([(1, step)])
    }

    fn outcomes_of(
        steps: &BTreeMap<i32, StepRow>,
    ) -> Result<HashMap<i32, UpstreamStepOutcome>, QuarantineDetail> {
        build_upstream_outcome_map(
            &shape(),
            steps,
            &HashMap::new(),
            &HashMap::new(),
            &HashMap::new(),
            1,
        )
    }

    #[test]
    fn a_released_step_is_an_upstream_outcome_with_its_child_run_and_release_time() {
        let child_run = Uuid::from_u128(9);
        let released_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let steps = released_step(Some(child_run), Some(released_at));
        let map = outcomes_of(&steps).expect("readable");
        assert_eq!(
            map[&1],
            UpstreamStepOutcome::Released {
                node_id: "child".to_owned(),
                step_seq: 1,
                child_run,
                released_at,
            }
        );
    }

    /// The engine once gave a downstream step the made-up code `STEP_FAILED`.
    #[test]
    fn a_failed_step_without_its_error_envelope_is_an_unreadable_record_not_step_failed() {
        let ended_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        let mut steps = released_step(None, Some(ended_at));
        let step = steps.get_mut(&1).expect("the step");
        step.kind = 1;
        step.state = 5;
        step.state_in_leaf = 5;
        let refused = outcomes_of(&steps).expect_err("a refusal");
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

    #[test]
    fn a_released_step_without_its_child_run_or_release_time_is_an_unreadable_record() {
        let released_at = DateTime::from_timestamp_micros(1_700_000_000_000_001).expect("time");
        for steps in [
            released_step(None, Some(released_at)),
            released_step(Some(Uuid::from_u128(9)), None),
        ] {
            let refused = outcomes_of(&steps).expect_err("a refusal");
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

#[cfg(test)]
mod trace_end_tests {
    use super::*;
    use serial_test::serial;

    #[tokio::test]
    #[serial]
    async fn an_already_ended_run_end_emits_no_second_run_span() {
        let captured = crate::telemetry::hierarchy::capture_into();
        let harness =
            crate::workflow_engine::port_tests::support::GraphTestHarness::default_harness().await;
        let run = harness.start_graph("wf.main", 1, b"{}").await;
        let run_row = harness
            .db
            .client()
            .query_one(
                "SELECT run_trace_id, run_span_id FROM horsies.horsies_workflow_runs WHERE id = $1",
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
        let first = finish_end_workflow_run(
            &harness.pool,
            StatementLog::Off,
            &begun,
            7,
            None,
            None,
            8,
            0,
            None,
        )
        .await
        .expect("the first end");
        assert!(matches!(first, GraphWakeUpOutcome::Completed { .. }));
        let after_first = spans_of_run();
        let second = finish_end_workflow_run(
            &harness.pool,
            StatementLog::Off,
            &begun,
            7,
            None,
            None,
            8,
            0,
            None,
        )
        .await
        .expect("the second end");
        assert!(matches!(second, GraphWakeUpOutcome::AlreadyEnded { .. }));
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
