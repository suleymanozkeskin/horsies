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

use crate::broker::claims::{
    is_undefined_table, load_retention_classes_on, retention_leaf_name, RetentionClassMeta,
};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, first_row, one_row, query_in, query_on,
    query_unnamed_in, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::registries::{RunLimitScope, WorkflowForm};
use crate::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, CancelCause, EndingTaskPolicy, QuarantineReason, WorkflowOrigin,
    WorkflowRunState,
};
use crate::core::defaults::{
    DEFAULT_STORED_VALUE_LIMIT_BYTES, LOCK_NS_LIMIT_KEY, LOCK_NS_WORKFLOW_RUN,
    WORKFLOW_TREE_DEPTH_MAXIMUM,
};
use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::core::history::identity::keys::{
    creating_run_limit_key_digest, input_field_limit_key_digest, whole_limit_key_digest,
};
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, ValueCodec, CODEC_HEADER_PLAIN,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::args_merge::{
    assemble_step_input, decode_step_error_envelope, encode_end_join_not_met_envelope,
    encode_plain_null_bytes, encode_step_error_envelope, is_step_error_envelope,
    EndJoinNotMetDetail, UpstreamStepOutcome,
};
use crate::workflow_engine::graph_runtime::{
    encode_graph_shape, encode_quarantine_detail, load_graph_shape_in, mint_child_workflow_run_id,
    mint_step_task_run_id, persist_and_lock_graph_shape_in, validate_graph_blueprint,
    ChildAtParentEnd, DecodedGraphShape, GraphBlueprint, GraphBuildContext, GraphBuilderRegistry,
    GraphChildNodeSpec, GraphEdge, GraphJoinRule, GraphNodeKind, GraphTaskNodeSpec,
    ShapePersistOutcome, DEFAULT_SHAPE_TRIES,
};
use crate::workflow_engine::hooks::model::{
    DeclaredEndHooks, EndHookList, EndHookListError, HookOwnerRun, HookTargetId,
};
use crate::workflow_engine::hooks::run_end::{
    end_workflow_run_in, EndLimitLocks, EndingWakeUp, WorkflowRunEnd, WorkflowRunEndWrite,
};
use crate::workflow_engine::hooks::steps::StepHookPlan;
use crate::workflow_engine::wake_up::{
    rearm_wake_up, suspend_wake_up, yield_wake_up, BegunWakeUp, RearmWakeUpRequest,
    SuspendWakeUpRequest, WakeUpReleaseOutcome, YieldWakeUpRequest,
};

/// Default maximum new steps started in a single graph wake-up slice (`WAKE_UP_STARTS`).
pub const DEFAULT_WAKE_UP_STARTS: usize = 64;

/// Maximum due open waits scanned per due-timer wake-up pass.
pub const DEFAULT_TIMER_PASS_BATCH: usize = 256;

// ---------------------------------------------------------------------------
// Prepared SQL Statements
// ---------------------------------------------------------------------------

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "graph_steps_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_WORKFLOW_RUNS_SHARED_ASC: TypedStatement = TypedStatement::new(
    "graph_steps_lock_workflow_runs_shared_asc",
    "SELECT pg_advisory_xact_lock_shared($1, k) \
     FROM ( \
         SELECT DISTINCT horsies_workflow_run_lock_key(id) AS k \
         FROM unnest($2::uuid[]) AS u(id) \
         ORDER BY 1 \
     ) s",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static LOCK_LIMIT_KEYS_EXCL_ASC: TypedStatement = TypedStatement::new(
    "graph_steps_lock_limit_keys_excl_asc",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT horsies_run_limit_lock_key(lim_id, key_digest) AS k \
         FROM unnest($2::int4[], $3::uuid[]) AS u(lim_id, key_digest) \
         ORDER BY 1 \
     ) s",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

static READ_CLOCK_AND_STORED_LIMIT: TypedStatement = TypedStatement::new(
    "graph_steps_read_clock_and_limit",
    "SELECT \
         horsies_now() AS db_now, \
         coalesce((SELECT stored_value_limit FROM horsies_cluster_settings LIMIT 1), $1::bigint) AS stored_value_limit",
    &[ParameterType::Int8],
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
     FROM horsies_workflow_versions wv \
     JOIN horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     WHERE wv.workflow_version_id = $1",
    &[ParameterType::Int4],
);

static LOAD_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "graph_steps_load_inbox",
    "SELECT seq, kind, step_seq, outcome_kind, signal_seq, command, ending_task_policy, other_run_id, fact_kind \
     FROM horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
     ORDER BY seq ASC",
    &[ParameterType::Uuid],
);

static DELETE_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_inbox",
    "DELETE FROM horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[])",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static DELETE_INBOX_BY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_inbox_by_steps",
    "DELETE FROM horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND kind = 1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "graph_steps_load_open_waits",
    "SELECT step_seq, kind, due_at \
     FROM horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

static INSERT_OPEN_WAIT: TypedStatement = TypedStatement::new(
    "graph_steps_insert_open_wait",
    "INSERT INTO horsies_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind) \
     VALUES ($1, $2, $3, $4) \
     ON CONFLICT (workflow_run_id, step_seq) DO NOTHING",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
    ],
);

static DELETE_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_open_waits",
    "DELETE FROM horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOAD_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_load_ready_steps",
    "SELECT step_seq \
     FROM horsies_workflow_run_ready_steps \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

static UPSERT_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_upsert_ready_steps",
    "INSERT INTO horsies_workflow_run_ready_steps (workflow_run_id, step_seq) \
     SELECT $1, u.seq \
     FROM unnest($2::int4[]) AS u(seq) \
     ORDER BY u.seq \
     ON CONFLICT (workflow_run_id, step_seq) DO NOTHING",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static DELETE_READY_STEPS: TypedStatement = TypedStatement::new(
    "graph_steps_delete_ready_steps",
    "DELETE FROM horsies_workflow_run_ready_steps \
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
         tn.run_limit_id, \
         tn.run_limit_scope, \
         rl.name AS run_limit_name, \
         q.priority AS queue_priority \
     FROM horsies_task_names tn \
     LEFT JOIN horsies_run_limits rl ON rl.run_limit_id = tn.run_limit_id \
     LEFT JOIN horsies_queues q ON q.queue_id = tn.queue_id \
     WHERE tn.name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static LOAD_QUEUES_BY_NAME: TypedStatement = TypedStatement::new(
    "graph_steps_load_queues_by_name",
    "SELECT name, queue_id, priority FROM horsies_queues WHERE name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static LOAD_ATTEMPT_ROUTES: TypedStatement = TypedStatement::new(
    "graph_steps_load_attempt_routes",
    "SELECT queue_id, execution_mode, route_id \
     FROM horsies_claim_routes \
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
         r.route_id \
     FROM horsies_workflows wf \
     JOIN horsies_workflow_versions wv ON wv.workflow_id = wf.workflow_id \
     JOIN horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.queue_id = wv.wake_up_queue_id \
      AND r.execution_mode = wv.execution_mode \
     LEFT JOIN horsies_run_limits rl ON rl.run_limit_id = wv.run_limit_id \
     WHERE wf.name = ANY($1::text[]) \
     ORDER BY wf.name, wv.version DESC",
    &[ParameterType::TextArray],
);

static LOAD_SIGNAL_NAMES_FOR_WORKFLOW: TypedStatement = TypedStatement::new(
    "graph_steps_load_signal_names",
    "SELECT signal_name_id, name \
     FROM horsies_signal_names \
     WHERE workflow_id = $1",
    &[ParameterType::Int4],
);

static LOAD_PUBLISHED_VALUE_NAMES_FOR_WORKFLOW: TypedStatement = TypedStatement::new(
    "graph_steps_load_published_value_names",
    "SELECT value_name_id, name \
     FROM horsies_value_names \
     WHERE owner_kind = 2 AND workflow_id = $1",
    &[ParameterType::Int4],
);

static LOAD_ERROR_CODES_BY_NAME: TypedStatement = TypedStatement::new(
    "graph_steps_load_error_codes",
    "SELECT code, error_code_id FROM horsies_error_codes WHERE code = ANY($1::text[])",
    &[ParameterType::TextArray],
);

static UPSERT_ROUTE_PRIORITIES: TypedStatement = TypedStatement::new(
    "graph_steps_upsert_route_priorities",
    "INSERT INTO horsies_route_priorities (route_id, priority) \
     SELECT DISTINCT r, p \
     FROM unnest($1::int4[], $2::int2[]) AS u(r, p) \
     ORDER BY 1, 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

static CALL_RUN_LIMIT_ARRIVE_LOCKED: TypedStatement = TypedStatement::new(
    "graph_steps_call_run_limit_arrive_locked",
    "SELECT status, due_at, wait_seq \
     FROM horsies_run_limit_arrive_locked($1, $2, $3, $4, $5)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

static INSERT_STEP_TASK_RUN_WITH_FEED: TypedStatement = TypedStatement::new(
    "graph_steps_insert_step_task_run_with_feed",
    "WITH ins AS ( \
         INSERT INTO horsies_task_runs ( \
             id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
             key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
             skipped_before, priority, max_attempts, retention_class_id, origin, \
             hook_index, fired_by, deadline_scope, invocation, input, \
             trace_carrier, key_text \
         ) VALUES ( \
             $1, $2, NULL, $3, NULL, \
             NULL, NULL, NULL, NULL, NULL, \
             $4, $5, NULL, $6, $7, \
             $8, $9, NULL, $10, NULL, \
             NULL, $11, $12, $13, 4::smallint, \
             NULL, NULL, NULL, 1::smallint, $14, \
             NULL, NULL \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at \
     ) \
     INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies_feed_pending_seq'), \
         1::smallint, \
         horsies_feed_event( \
             1::smallint, \
             ins.id, \
             ins.workflow_run_id, \
             ins.origin, \
             ins.invocation, \
             ins.task_name_id::bigint, \
             ins.sent_at, \
             NULL::bytea, \
             NULL::text \
         ) \
     FROM ins",
    &[
        ParameterType::Uuid,        // $1 id
        ParameterType::Uuid,        // $2 workflow_run_id
        ParameterType::Uuid,        // $3 limit_key_digest
        ParameterType::Timestamptz, // $4 sent_at
        ParameterType::Timestamptz, // $5 due_at
        ParameterType::Int4,        // $6 task_name_id
        ParameterType::Int4,        // $7 route_id
        ParameterType::Int4,        // $8 options_id
        ParameterType::Int4,        // $9 step_seq
        ParameterType::Int4,        // $10 run_limit_id
        ParameterType::Int2,        // $11 priority
        ParameterType::Int2,        // $12 max_attempts
        ParameterType::Int2,        // $13 retention_class_id
        ParameterType::Bytea,       // $14 input
    ],
);

static INSERT_STEP_ATTEMPT_QUEUE: TypedStatement = TypedStatement::new(
    "graph_steps_insert_step_attempt_queue",
    "INSERT INTO horsies_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
         lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
         begun_at, stop_requested_at, deadline, route_id, worker_id, \
         task_name_id, run_limit_id, priority, state, attempt, claims, \
         origin, suspect_count, stop_cause, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) VALUES ( \
         $1, $2, $3, $4, NULL, \
         NULL, NULL, $5, NULL, $6, \
         NULL, NULL, NULL, $7, NULL, \
         $8, $9, $10, $11, 1::smallint, 0::smallint, \
         4::smallint, 0::smallint, NULL, $12, \
         NULL, NULL \
     ) \
     ON CONFLICT (task_run_id) DO NOTHING",
    &[
        ParameterType::Uuid,        // $1 task_run_id
        ParameterType::Uuid,        // $2 workflow_run_id
        ParameterType::Uuid,        // $3 limit_key_digest
        ParameterType::Timestamptz, // $4 due_at
        ParameterType::Timestamptz, // $5 parked_at
        ParameterType::Int8,        // $6 limit_wait_seq
        ParameterType::Int4,        // $7 route_id
        ParameterType::Int4,        // $8 task_name_id
        ParameterType::Int4,        // $9 run_limit_id
        ParameterType::Int2,        // $10 priority
        ParameterType::Int2,        // $11 state (1 or 6)
        ParameterType::Int2,        // $12 retention_class_id
    ],
);

static INSERT_CHILD_WORKFLOW_RUN_WITH_FEED: TypedStatement = TypedStatement::new(
    "graph_steps_insert_child_workflow_run_with_feed",
    "WITH ins AS ( \
         INSERT INTO horsies_workflow_runs ( \
             id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, \
             limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
             started_by_workflow_run_id, fire_command_id, hook_of_workflow_run_id, trace_id, \
             started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
             pause_event_seq, quarantine_event_seq, quarantine_xact_id, ended_xact_id, \
             wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, \
             parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, \
             segment_first_seq, wake_up_worker_id, pending_version_id, run_limit_id, \
             started_by_step_seq, hook_of_step_seq, schedule_name_id, skipped_before, \
             state, pause_reason, quarantine_reason, intended_end, form, depth, \
             wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, \
             build_stage, origin, hook_index, fired_by, ending_task_policy, \
             retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier \
         ) VALUES ( \
             $1, $2, $3, $4, NULL, \
             $5, NULL, NULL, \
             NULL, NULL, NULL, NULL, \
             $6, $7, NULL, NULL, NULL, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, $8, NULL, \
             $9, 0, 0, 1, $10, \
             $11, NULL, NULL, $12, \
             NULL, NULL, NULL, NULL, \
             1::smallint, NULL, NULL, NULL, $13, $14, \
             1::smallint, 0::smallint, 0::smallint, 1::smallint, \
             $15, 3::smallint, NULL, NULL, NULL, \
             $16, $17, NULL, NULL, NULL, NULL \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, parent_workflow_run_id, origin, form, workflow_version_id, started_at \
     ) \
     INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies_feed_pending_seq'), \
         1::smallint, \
         horsies_feed_event( \
             4::smallint, \
             ins.id, \
             ins.parent_workflow_run_id, \
             ins.origin, \
             ins.form, \
             ins.workflow_version_id::bigint, \
             ins.started_at, \
             NULL::bytea, \
             NULL::text \
         ) \
     FROM ins",
    &[
        ParameterType::Uuid,        // $1 id
        ParameterType::Uuid,        // $2 root_workflow_run_id
        ParameterType::Uuid,        // $3 parent_workflow_run_id
        ParameterType::Uuid,        // $4 request_digest
        ParameterType::Uuid,        // $5 limit_key_digest
        ParameterType::Timestamptz, // $6 started_at
        ParameterType::Timestamptz, // $7 due_at
        ParameterType::Int4,        // $8 workflow_version_id
        ParameterType::Int4,        // $9 parent_step_seq
        ParameterType::Int4,        // $10 segment (NULL for graph, 1 for durable)
        ParameterType::Int4,        // $11 segment_first_seq (NULL for graph, 0 for durable)
        ParameterType::Int4,        // $12 run_limit_id
        ParameterType::Int2,        // $13 form (1 graph, 2 durable)
        ParameterType::Int2,        // $14 depth
        ParameterType::Int2,        // $15 build_stage (2 for graph, NULL for durable)
        ParameterType::Int2,        // $16 retention_class_id
        ParameterType::Bytea,       // $17 input
    ],
);

static INSERT_CHILD_WAKE_UP_QUEUE: TypedStatement = TypedStatement::new(
    "graph_steps_insert_child_wake_up_queue",
    "INSERT INTO horsies_wake_up_queue ( \
         workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
         parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
         worker_id, run_limit_id, priority, state, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) VALUES ( \
         $1, $2, $3, NULL, NULL, \
         $4, NULL, $5, NULL, $6, \
         NULL, $7, $8, $9, $10, \
         NULL, NULL \
     ) \
     ON CONFLICT (workflow_run_id) DO NOTHING",
    &[
        ParameterType::Uuid,        // $1 workflow_run_id
        ParameterType::Uuid,        // $2 limit_key_digest
        ParameterType::Timestamptz, // $3 due_at
        ParameterType::Timestamptz, // $4 parked_at
        ParameterType::Int8,        // $5 limit_wait_seq
        ParameterType::Int4,        // $6 route_id
        ParameterType::Int4,        // $7 run_limit_id
        ParameterType::Int2,        // $8 priority
        ParameterType::Int2,        // $9 state (1 or 6)
        ParameterType::Int2,        // $10 retention_class_id
    ],
);

static OWE_NOTICE: TypedStatement = TypedStatement::new(
    "graph_steps_owe_notice",
    "SELECT horsies_owe_notice($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

static PEEK_OPEN_TASK_ATTEMPTS: TypedStatement = TypedStatement::new(
    "graph_steps_peek_open_task_attempts",
    "SELECT task_run_id, state, run_limit_id, limit_key_digest \
     FROM horsies_attempt_queue \
     WHERE task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

static MARK_RUNNING_TASKS_STOP_REQUESTED: TypedStatement = TypedStatement::new(
    "graph_steps_mark_running_tasks_stop_requested",
    "UPDATE horsies_attempt_queue \
     SET state = 5::smallint, \
         stop_cause = 4::smallint, \
         stop_requested_at = $2 \
     WHERE task_run_id = ANY($1::uuid[]) \
       AND state = 3",
    &[ParameterType::UuidArray, ParameterType::Timestamptz],
);

static PARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "graph_steps_park_waiting_step_tasks",
    "UPDATE horsies_attempt_queue \
     SET state = 4::smallint, \
         parked_at = $2 \
     WHERE workflow_run_id = $1 \
       AND origin = 4 \
       AND state = 1",
    &[ParameterType::Uuid, ParameterType::Timestamptz],
);

static UNPARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "graph_steps_unpark_waiting_step_tasks",
    "UPDATE horsies_attempt_queue \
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
    "INSERT INTO horsies_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $2, w.value_name_id, 2::smallint, 3::smallint \
     FROM horsies_run_change_waiters w \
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

static CALL_QUARANTINE_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "graph_steps_call_quarantine_workflow_run",
    "SELECT write_status, quarantine_event_seq, quarantine_xact_id \
     FROM horsies_quarantine_workflow_run($1, $2, $3, $4, $5, $6, $7, $8)",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int4,
        ParameterType::Bytea,
    ],
);

static CALL_ENTER_WORKFLOW_ENDING: TypedStatement = TypedStatement::new(
    "graph_steps_call_enter_workflow_ending",
    "SELECT horsies_enter_workflow_ending($1, $2, $3, $4, $5, $6, $7, $8) AS status",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Text,
        ParameterType::Bytea,
    ],
);

static CALL_END_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "graph_steps_call_end_workflow_run",
    "SELECT write_status, ended_at \
     FROM horsies_end_workflow_run($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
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
    "SELECT horsies_arm_wake_up($1, $2, $3, $4, $5, $6, $7) AS status",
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
    "INSERT INTO horsies_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) VALUES ( \
         $1, nextval('horsies_workflow_run_inbox_seq'), NULL, NULL, NULL, \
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
     FROM horsies_workflow_versions v \
     JOIN horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = v.workflow_version_id \
      AND r.queue_id = v.wake_up_queue_id \
      AND r.execution_mode = CASE WHEN $2::smallint = 2 THEN 1::smallint ELSE v.execution_mode END \
     WHERE v.workflow_version_id = $1",
    &[ParameterType::Int4, ParameterType::Int2],
);

static FIND_DUE_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "graph_steps_find_due_open_waits",
    "SELECT DISTINCT ON (w.workflow_run_id) \
         w.workflow_run_id, \
         w.due_at \
     FROM horsies_workflow_run_open_waits w \
     WHERE w.due_at IS NOT NULL \
       AND w.due_at <= horsies_now() \
     ORDER BY w.workflow_run_id, w.due_at ASC \
     LIMIT $1",
    &[ParameterType::Int4],
);

static DELETE_QUARANTINE_ENTRY: TypedStatement = TypedStatement::new(
    "graph_steps_delete_quarantine_entry",
    "DELETE FROM horsies_workflow_run_quarantines \
     WHERE quarantine_reason = $1 \
       AND workflow_version_id = $2 \
       AND quarantine_xact_id = $3 \
       AND workflow_run_id = $4",
    &[
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Uuid,
    ],
);

// ---------------------------------------------------------------------------
// Public Options, Outcomes & Command Types
// ---------------------------------------------------------------------------

/// Configuration for one graph wake-up execution turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphWakeUpOptions {
    /// Maximum steps started per wake-up slice (`WAKE_UP_STARTS`, default 64).
    pub max_starts_per_slice: usize,
    /// Maximum retries for `horsies_graph_shapes` lookup + shared lock races.
    pub shape_tries: usize,
}

impl Default for GraphWakeUpOptions {
    fn default() -> Self {
        Self {
            max_starts_per_slice: DEFAULT_WAKE_UP_STARTS,
            shape_tries: DEFAULT_SHAPE_TRIES,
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
        quarantine_xact_id: i64,
    },
    AlreadyEnded {
        state: WorkflowRunState,
    },
    LostClaim,
    RunAbsent,
}

/// Summary returned by [`run_workflow_open_wait_timer_pass`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenWaitTimerPassReport {
    pub due_runs_found: usize,
    pub armed_or_updated: usize,
}

/// Outcome of a graph operator command helper (`pause`, `resume`, `cancel`, `fail`, `unblock`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphCommandOutcome {
    Applied,
    AlreadyInState,
    AlreadyEnded(WorkflowRunState),
    NotAllowedInState(WorkflowRunState),
    QuarantineNotCurrent,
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
    form: i16,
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
    signal_name_ids: Option<Vec<i32>>,
    signal_match_key_digests: Option<Vec<Option<Uuid>>>,
    dirty: bool,
}

#[derive(Debug, Clone)]
struct StepOutcomeRow {
    outcome_kind: i16,
    error_code_id: Option<i32>,
    signal_seq: Option<i64>,
    envelope: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
struct TaskDispatchMeta {
    task_name_id: i32,
    kind: i16,
    default_queue_id: Option<i16>,
    execution_mode: Option<i16>,
    options_id: i32,
    run_limit_id: Option<i32>,
    run_limit_scope: Option<i16>,
    run_limit_name: Option<String>,
    default_priority: i16,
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
    route_id: i32,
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
            None => (meta.default_queue_id?, meta.default_priority),
        };
        let route_id = *self.attempt_routes.get(&(queue_id, mode))?;
        let prio = spec.priority_override.unwrap_or(default_prio).clamp(1, 100);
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
        reason: QuarantineReason,
        detail: Vec<u8>,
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
        // Check if inbox already contains cancel/fail/pause before running user builder code!
        let pre_inbox = load_inbox_on(&mut conn, log, begun.workflow_run_id, deadline).await?;
        let pre_has_cancel_or_fail = pre_inbox
            .iter()
            .any(|item| item.kind == 4 && matches!(item.command, Some(3) | Some(5)));
        let pre_has_pause = pre_inbox
            .iter()
            .any(|item| item.kind == 4 && matches!(item.command, Some(1) | Some(8)));

        if initial_run.state == 4 || pre_has_cancel_or_fail {
            // Run is ending before being built: never run builder; drain directly to end.
            let end_state = if initial_run.state == 4 {
                initial_run.intended_end.unwrap_or(9)
            } else if pre_inbox
                .iter()
                .any(|item| item.kind == 4 && item.command == Some(5))
            {
                8
            } else {
                9
            };
            let ending_policy = initial_run.ending_task_policy.unwrap_or(2);
            let cause = if end_state == 8 { 9 } else { 10 };
            drop(conn);
            return finish_end_workflow_run(
                pool,
                log,
                begun,
                end_state,
                None,
                Some(ending_policy),
                cause,
                0,
                notice_pump,
            )
            .await;
        }

        if initial_run.state == 2
            && !pre_inbox
                .iter()
                .any(|i| i.kind == 4 && matches!(i.command, Some(2) | Some(7)))
        {
            // Still paused in stage 2: do not build; suspend cleanly.
            drop(conn);
            return finalize_release_action(
                pool,
                log,
                begun,
                PostSliceAction::Suspend { steps_recorded: 0 },
                notice_pump,
            )
            .await;
        }

        if pre_has_pause && initial_run.state == 1 {
            // Apply pause command in stage 2 without building.
            let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
            let applied_pause =
                apply_stage2_commands_in(&mut tx, log, &run_leaf, begun, deadline).await?;
            tx.commit(deadline).await?;
            if applied_pause == Stage2PreOutcome::Paused {
                drop(conn);
                return finalize_release_action(
                    pool,
                    log,
                    begun,
                    PostSliceAction::Suspend { steps_recorded: 0 },
                    notice_pump,
                )
                .await;
            }
        }

        // Run the registered GraphBuilder OUTSIDE any database transaction!
        let Some(builder) = builders.get(&version_meta.workflow_name, version_meta.version) else {
            drop(conn);
            let detail = encode_quarantine_detail(
                QuarantineReason::GraphBuilderNotOnWorker,
                &format!(
                    "graph builder ({}, v{}) is not registered on worker {}",
                    version_meta.workflow_name, version_meta.version, begun.worker_id
                ),
                &[],
            );
            return quarantine_run(
                pool,
                log,
                begun,
                QuarantineReason::GraphBuilderNotOnWorker,
                &detail,
                0,
                notice_pump,
            )
            .await;
        };

        let plain_input = match decode_build_input(codec, &initial_run) {
            Ok(plain) => plain,
            Err(reason_text) => {
                drop(conn);
                let detail =
                    encode_quarantine_detail(QuarantineReason::RecordUnreadable, &reason_text, &[]);
                return quarantine_run(
                    pool,
                    log,
                    begun,
                    QuarantineReason::RecordUnreadable,
                    &detail,
                    0,
                    notice_pump,
                )
                .await;
            }
        };

        let root_origin = if initial_run.root_workflow_run_id == initial_run.id {
            WorkflowOrigin::from_db_code(initial_run.origin).unwrap_or(WorkflowOrigin::CallerStart)
        } else {
            load_root_origin_on(
                &mut conn,
                log,
                &run_leaf,
                initial_run.root_workflow_run_id,
                begun.retention_class_id,
                deadline,
            )
            .await?
            .unwrap_or(WorkflowOrigin::CallerStart)
        };

        let build_ctx = GraphBuildContext {
            workflow_run_id: initial_run.id,
            root_workflow_run_id: initial_run.root_workflow_run_id,
            parent_workflow_run_id: initial_run.parent_workflow_run_id,
            workflow_name: version_meta.workflow_name.clone(),
            version: version_meta.version,
            origin: WorkflowOrigin::from_db_code(initial_run.origin)
                .unwrap_or(WorkflowOrigin::CallerStart),
            root_origin,
            depth: initial_run.depth,
            plain_input: Some(plain_input),
            stored_input: initial_run.input.clone(),
        };

        let build_result = catch_unwind(AssertUnwindSafe(|| builder.build(&build_ctx)));
        let blueprint = match build_result {
            Ok(Ok(bp)) => bp,
            Ok(Err(user_err)) => {
                drop(conn);
                let detail = encode_quarantine_detail(
                    QuarantineReason::WorkflowCodeRaised,
                    &format!("graph builder failed: {user_err}"),
                    &[],
                );
                return quarantine_run(
                    pool,
                    log,
                    begun,
                    QuarantineReason::WorkflowCodeRaised,
                    &detail,
                    0,
                    notice_pump,
                )
                .await;
            }
            Err(_) => {
                drop(conn);
                let detail = encode_quarantine_detail(
                    QuarantineReason::WorkflowCodeRaised,
                    "graph builder panicked during first-wake-up build",
                    &[],
                );
                return quarantine_run(
                    pool,
                    log,
                    begun,
                    QuarantineReason::WorkflowCodeRaised,
                    &detail,
                    0,
                    notice_pump,
                )
                .await;
            }
        };

        if let Err(problems) = validate_graph_blueprint(&blueprint) {
            drop(conn);
            let summary = format!(
                "graph build refused with {} validation problem(s): first={}",
                problems.len(),
                problems.first().map_or("UNKNOWN", |p| p.code())
            );
            let detail =
                encode_quarantine_detail(QuarantineReason::GraphBuildRefused, &summary, &problems);
            return quarantine_run(
                pool,
                log,
                begun,
                QuarantineReason::GraphBuildRefused,
                &detail,
                0,
                notice_pump,
            )
            .await;
        }

        let encoded_shape = encode_graph_shape(&blueprint)?;

        // Commit Stage 2 -> 1 build + root dispatch in one fenced transaction.
        let (post_action, child_cascades, emitted_notices) = {
            let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
            match commit_stage2_build_and_dispatch_in(
                &mut tx,
                log,
                &run_leaf,
                &steps_leaf,
                &outcomes_leaf,
                &signals_leaf,
                &pub_leaf,
                begun,
                &version_meta,
                &blueprint,
                &encoded_shape,
                options,
                deadline,
            )
            .await
            {
                Ok(res) => {
                    tx.commit(deadline).await?;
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

        return finalize_release_action(pool, log, begun, post_action, notice_pump).await;
    }

    // Stage 1: graph is already built & immutable. Execute one wake-up slice transaction.
    let (post_action, child_cascades, emitted_notices) = {
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        match execute_stage1_slice_in(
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
            deadline,
        )
        .await
        {
            Ok(res) => {
                tx.commit(deadline).await?;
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

    finalize_release_action(pool, log, begun, post_action, notice_pump).await
}

// ---------------------------------------------------------------------------
// Due-Timer Wake-Up Pass (`horsies_workflow_run_open_waits`)
// ---------------------------------------------------------------------------

/// Scans expired open waits (`horsies_workflow_run_open_waits` with
/// `due_at <= horsies_now()`) and arms/pulls-forward the owning workflow runs
/// in `horsies_wake_up_queue` so due sleeps and timed signal waits run promptly.
pub async fn run_workflow_open_wait_timer_pass(
    pool: &CorePool,
    log: StatementLog,
    max_batch: usize,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<OpenWaitTimerPassReport, BrokerError> {
    let limit = i32::try_from(max_batch.clamp(1, 10_000)).unwrap_or(256);
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &FIND_DUE_OPEN_WAITS, deadline).await?;

    let rows = query_on(
        &mut conn,
        log,
        &FIND_DUE_OPEN_WAITS.bind().value(&limit).finish(),
        deadline,
    )
    .await?;

    if rows.is_empty() {
        return Ok(OpenWaitTimerPassReport::default());
    }

    let mut due_runs: Vec<(Uuid, DateTime<Utc>)> = Vec::with_capacity(rows.len());
    for row in &rows {
        due_runs.push((
            column(row, &FIND_DUE_OPEN_WAITS, "workflow_run_id")?,
            column(row, &FIND_DUE_OPEN_WAITS, "due_at")?,
        ));
    }

    // Load all workflow retention classes to probe each run's leaf.
    let class_rows = query_on(
        &mut conn,
        log,
        &TypedStatement::new(
            "graph_timer_pass_load_wf_classes",
            "SELECT retention_class_id, kind, leaf_days \
             FROM horsies_retention_classes WHERE family = 2 ORDER BY retention_class_id",
            &[],
        )
        .bind()
        .finish(),
        deadline,
    )
    .await?;

    let mut wf_classes: Vec<(i16, RetentionClassMeta)> = Vec::with_capacity(class_rows.len());
    for row in &class_rows {
        let cid: i16 = row.try_get("retention_class_id").map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: "graph_timer_pass_load_wf_classes",
                column: "retention_class_id",
                cause,
            })
        })?;
        let kind: i16 = row.try_get("kind").map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: "graph_timer_pass_load_wf_classes",
                column: "kind",
                cause,
            })
        })?;
        let leaf_days: Option<i16> = row.try_get("leaf_days").map_err(|cause| {
            BrokerError::RowDecode(RowDecodeError::Column {
                statement: "graph_timer_pass_load_wf_classes",
                column: "leaf_days",
                cause,
            })
        })?;
        let meta = match (kind, leaf_days) {
            (1, Some(ld)) if ld >= 1 => RetentionClassMeta::Period {
                leaf_days: u16::try_from(ld).unwrap_or(1),
            },
            (2, None) => RetentionClassMeta::Forever,
            _ => continue,
        };
        wf_classes.push((cid, meta));
    }

    let mut report = OpenWaitTimerPassReport {
        due_runs_found: due_runs.len(),
        armed_or_updated: 0,
    };

    for (wf_id, _due_at) in due_runs {
        let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
        let _ = query_in(
            &mut tx,
            log,
            &LOCK_WORKFLOW_RUNS_SHARED_ASC
                .bind()
                .value(&LOCK_NS_WORKFLOW_RUN)
                .value(&vec![wf_id])
                .finish(),
            deadline,
        )
        .await?;

        let (db_now, _) = read_clock_and_limit_in(&mut tx, log, deadline).await?;

        let mut matched: Option<(i16, WorkflowRunLeafRow)> = None;
        for &(cid, meta) in &wf_classes {
            let leaf = retention_leaf_name("horsies_workflow_runs", wf_id, cid, meta)?;
            match load_run_row_in(&mut tx, log, &leaf, wf_id, cid, false, deadline).await? {
                RunRowProbe::Found(r) => {
                    matched = Some((cid, *r));
                    break;
                }
                RunRowProbe::Absent => {}
            }
        }

        let Some((cid, run)) = matched else {
            roll_back(tx, deadline).await?;
            continue;
        };

        if matches!(run.state, 1 | 2 | 4) {
            let eff_ver = run.pending_version_id.unwrap_or(run.workflow_version_id);
            if let Some((route_id, priority)) =
                resolve_wake_up_route_in(&mut tx, log, eff_ver, run.wake_up_placement, deadline)
                    .await?
            {
                let status_rows = query_in(
                    &mut tx,
                    log,
                    &CALL_ARM_WAKE_UP
                        .bind()
                        .value(&wf_id)
                        .value(&cid)
                        .value(&route_id)
                        .value(&priority)
                        .value(&db_now)
                        .value(&run.run_limit_id)
                        .value(&run.limit_key_digest)
                        .finish(),
                    deadline,
                )
                .await?;
                if let Some(row) = first_row(status_rows) {
                    let st: String = column(&row, &CALL_ARM_WAKE_UP, "status")?;
                    if st == "ARMED" || st == "UPDATED" {
                        report.armed_or_updated += 1;
                    }
                }
            }
        }

        tx.commit(deadline).await?;
    }

    if report.armed_or_updated > 0 {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    Ok(report)
}

// ---------------------------------------------------------------------------
// Graph Operator Command Helpers (Pause / Resume / Cancel / Fail / Unblock)
// ---------------------------------------------------------------------------

/// Enqueues a pause command (`command = 1`) for an active workflow run and
/// arms its wake-up so open children are paused and waiting step tasks are parked.
pub async fn pause_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphCommandOutcome, BrokerError> {
    enqueue_simple_command(
        pool,
        log,
        workflow_run_id,
        retention_class_id,
        1,
        None,
        notice_pump,
    )
    .await
}

/// Enqueues a resume command (`command = 2`) for a paused workflow run and
/// arms its wake-up so parked tasks unpark and paused children resume.
pub async fn resume_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphCommandOutcome, BrokerError> {
    enqueue_simple_command(
        pool,
        log,
        workflow_run_id,
        retention_class_id,
        2,
        None,
        notice_pump,
    )
    .await
}

/// Enqueues a cancel command (`command = 3`) with explicit [`EndingTaskPolicy`]
/// and arms the workflow run's wake-up to enter `ENDING` and drain open work.
pub async fn cancel_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    policy: EndingTaskPolicy,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphCommandOutcome, BrokerError> {
    enqueue_simple_command(
        pool,
        log,
        workflow_run_id,
        retention_class_id,
        3,
        Some(policy.to_db_code()),
        notice_pump,
    )
    .await
}

/// Enqueues an operator fail command (`command = 5`) with explicit
/// [`EndingTaskPolicy`] and arms the workflow run's wake-up.
pub async fn fail_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    policy: EndingTaskPolicy,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphCommandOutcome, BrokerError> {
    enqueue_simple_command(
        pool,
        log,
        workflow_run_id,
        retention_class_id,
        5,
        Some(policy.to_db_code()),
        notice_pump,
    )
    .await
}

/// Unblocks a quarantined workflow run (`state 3 -> 1`, `6 -> 2`, `5 -> 4`),
/// verifying optional `expected_quarantine_event_seq`, deleting its
/// `horsies_workflow_run_quarantines` row, recording event `kind = 1, code = 7`
/// paired with `horsies_feed_pending`, and re-arming its wake-up so a stage-2
/// graph retries building cleanly.
pub async fn unblock_workflow_run(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    expected_quarantine_event_seq: Option<i64>,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphCommandOutcome, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&retention_class_id) else {
        return Ok(GraphCommandOutcome::RunAbsent);
    };
    let run_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;
    let event_leaf = retention_leaf_name(
        "horsies_workflow_run_events",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;

    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let run_sql = format!(
        "SELECT state, workflow_version_id, pending_version_id, wake_up_placement, \
                run_limit_id, limit_key_digest, quarantine_reason, quarantine_event_seq, \
                quarantine_xact_id \
         FROM {run_leaf} \
         WHERE id = $1 AND retention_class_id = $2 \
         FOR UPDATE"
    );
    let rows = match query_unnamed_in(
        &mut tx,
        log,
        "graph_unblock_lock_run",
        &run_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(r) => r,
        Err(err) if is_undefined_table(&err) => {
            roll_back(tx, deadline).await?;
            return Ok(GraphCommandOutcome::RunAbsent);
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            return Err(BrokerError::Statement(err));
        }
    };
    let Some(row) = first_row(rows) else {
        roll_back(tx, deadline).await?;
        return Ok(GraphCommandOutcome::RunAbsent);
    };

    let _ = query_in(
        &mut tx,
        log,
        &LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;

    let state_code: i16 = row
        .try_get("state")
        .map_err(|cause| RowDecodeError::Column {
            statement: "graph_unblock_lock_run",
            column: "state",
            cause,
        })?;
    let run_state =
        WorkflowRunState::from_db_code(state_code).ok_or_else(|| RowDecodeError::Shape {
            statement: "graph_unblock_lock_run",
            reason: format!("unknown state {state_code}"),
        })?;
    if run_state.is_terminal() {
        roll_back(tx, deadline).await?;
        return Ok(GraphCommandOutcome::AlreadyEnded(run_state));
    }
    let next_state: i16 = match state_code {
        3 => 1,
        6 => 2,
        5 => 4,
        _ => {
            roll_back(tx, deadline).await?;
            return Ok(GraphCommandOutcome::NotAllowedInState(run_state));
        }
    };

    let q_reason: Option<i16> =
        row.try_get("quarantine_reason")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "quarantine_reason",
                cause,
            })?;
    let q_seq: Option<i64> =
        row.try_get("quarantine_event_seq")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "quarantine_event_seq",
                cause,
            })?;
    let q_xact: Option<i64> =
        row.try_get("quarantine_xact_id")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "quarantine_xact_id",
                cause,
            })?;
    if let Some(expected) = expected_quarantine_event_seq {
        if q_seq != Some(expected) {
            roll_back(tx, deadline).await?;
            return Ok(GraphCommandOutcome::QuarantineNotCurrent);
        }
    }

    let wf_ver: i32 =
        row.try_get("workflow_version_id")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "workflow_version_id",
                cause,
            })?;
    let pending_ver: Option<i32> =
        row.try_get("pending_version_id")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "pending_version_id",
                cause,
            })?;
    let placement: i16 =
        row.try_get("wake_up_placement")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "wake_up_placement",
                cause,
            })?;
    let limit_id: Option<i32> =
        row.try_get("run_limit_id")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "run_limit_id",
                cause,
            })?;
    let limit_key: Option<Uuid> =
        row.try_get("limit_key_digest")
            .map_err(|cause| RowDecodeError::Column {
                statement: "graph_unblock_lock_run",
                column: "limit_key_digest",
                cause,
            })?;

    if let (Some(qr), Some(qx)) = (q_reason, q_xact) {
        let _ = execute_in(
            &mut tx,
            log,
            &DELETE_QUARANTINE_ENTRY
                .bind()
                .value(&qr)
                .value(&wf_ver)
                .value(&qx)
                .value(&workflow_run_id)
                .finish(),
            deadline,
        )
        .await?;
    }

    let (db_now, _) = read_clock_and_limit_in(&mut tx, log, deadline).await?;

    let update_sql = format!(
        "UPDATE {run_leaf} \
         SET state = $3, \
             quarantine_reason = NULL, \
             quarantine_detail = NULL, \
             quarantine_event_seq = NULL, \
             quarantine_xact_id = NULL, \
             wake_up_crash_count = 0::smallint \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        &mut tx,
        log,
        "graph_unblock_update_run",
        &update_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[&workflow_run_id, &retention_class_id, &next_state],
        deadline,
    )
    .await?;

    let ev_sql = format!(
        "WITH ev AS ( \
             INSERT INTO {event_leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, \
                 retention_class_id, data, operator_reason \
             ) VALUES ( \
                 $1, nextval('horsies_workflow_run_event_seq'), $2, NULL, 1::smallint, 7::smallint, \
                 $3, NULL, NULL \
             ) \
             RETURNING workflow_run_id, seq, at, kind, code, data, operator_reason \
         ) \
         INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
         SELECT \
             pg_current_xact_id()::text::bigint, \
             nextval('horsies_feed_pending_seq'), \
             1::smallint, \
             horsies_feed_event( \
                 8::smallint, ev.workflow_run_id, NULL::uuid, ev.kind, ev.code, \
                 ev.seq, ev.at, ev.data, ev.operator_reason \
             ) \
         FROM ev"
    );
    execute_unnamed_in(
        &mut tx,
        log,
        "graph_unblock_insert_event",
        &ev_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int2,
        ],
        &[&workflow_run_id, &db_now, &retention_class_id],
        deadline,
    )
    .await?;

    if matches!(next_state, 1 | 4) {
        let eff_ver = pending_ver.unwrap_or(wf_ver);
        if let Some((route_id, priority)) =
            resolve_wake_up_route_in(&mut tx, log, eff_ver, placement, deadline).await?
        {
            let _ = query_in(
                &mut tx,
                log,
                &CALL_ARM_WAKE_UP
                    .bind()
                    .value(&workflow_run_id)
                    .value(&retention_class_id)
                    .value(&route_id)
                    .value(&priority)
                    .value(&db_now)
                    .value(&limit_id)
                    .value(&limit_key)
                    .finish(),
                deadline,
            )
            .await?;
        }
    }

    tx.commit(deadline).await?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(GraphCommandOutcome::Applied)
}

async fn enqueue_simple_command(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    command: i16,
    ending_task_policy: Option<i16>,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphCommandOutcome, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[retention_class_id], deadline).await?;
    let Some(&meta) = classes.get(&retention_class_id) else {
        return Ok(GraphCommandOutcome::RunAbsent);
    };
    let run_leaf = retention_leaf_name(
        "horsies_workflow_runs",
        workflow_run_id,
        retention_class_id,
        meta,
    )?;

    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let run = match load_run_row_in(
        &mut tx,
        log,
        &run_leaf,
        workflow_run_id,
        retention_class_id,
        true,
        deadline,
    )
    .await?
    {
        RunRowProbe::Found(r) => r,
        RunRowProbe::Absent => {
            roll_back(tx, deadline).await?;
            return Ok(GraphCommandOutcome::RunAbsent);
        }
    };

    let _ = query_in(
        &mut tx,
        log,
        &LOCK_WORKFLOW_RUN_EXCL
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;

    let state = WorkflowRunState::from_db_code(run.state).ok_or_else(|| RowDecodeError::Shape {
        statement: "graph_cmd_lock_run",
        reason: format!("unknown state {}", run.state),
    })?;
    if state.is_terminal() {
        roll_back(tx, deadline).await?;
        return Ok(GraphCommandOutcome::AlreadyEnded(state));
    }

    match command {
        1 => {
            // Pause
            if run.state == 2 {
                roll_back(tx, deadline).await?;
                return Ok(GraphCommandOutcome::AlreadyInState);
            }
            if run.state != 1 {
                roll_back(tx, deadline).await?;
                return Ok(GraphCommandOutcome::NotAllowedInState(state));
            }
        }
        2 => {
            // Resume
            if run.state == 1 {
                roll_back(tx, deadline).await?;
                return Ok(GraphCommandOutcome::AlreadyInState);
            }
            if run.state != 2 {
                roll_back(tx, deadline).await?;
                return Ok(GraphCommandOutcome::NotAllowedInState(state));
            }
        }
        // Cancel (allowed in Active, Paused, Quarantined, Ending, QuarantinedWhile*)
        3 if run.state == 4
            && run.intended_end == Some(9)
            && run.ending_task_policy == ending_task_policy =>
        {
            roll_back(tx, deadline).await?;
            return Ok(GraphCommandOutcome::AlreadyInState);
        }
        // Operator fail is not allowed while paused.
        5 if run.state == 2 || run.state == 6 => {
            roll_back(tx, deadline).await?;
            return Ok(GraphCommandOutcome::NotAllowedInState(state));
        }
        _ => {}
    }

    let (db_now, _) = read_clock_and_limit_in(&mut tx, log, deadline).await?;

    // If run is quarantined and command is cancel/fail, lift quarantine straight into ENDING.
    if matches!(command, 3 | 5) && matches!(run.state, 3 | 5 | 6) {
        let intended = if command == 3 { 9_i16 } else { 8_i16 };
        let cause = if command == 3 { 10_i16 } else { 9_i16 };
        let pol = ending_task_policy.unwrap_or(2);
        let _ = query_in(
            &mut tx,
            log,
            &CALL_ENTER_WORKFLOW_ENDING
                .bind()
                .value(&workflow_run_id)
                .value(&retention_class_id)
                .value(&intended)
                .value(&pol)
                .value(&cause)
                .value(&Option::<Vec<u8>>::None)
                .value(&Option::<String>::None)
                .value(&Option::<Vec<u8>>::None)
                .finish(),
            deadline,
        )
        .await?;
    } else {
        let _ = execute_in(
            &mut tx,
            log,
            &INSERT_INBOX_COMMAND
                .bind()
                .value(&workflow_run_id)
                .value(&command)
                .value(&ending_task_policy)
                .finish(),
            deadline,
        )
        .await?;
    }

    let eff_ver = run.pending_version_id.unwrap_or(run.workflow_version_id);
    if let Some((route_id, priority)) =
        resolve_wake_up_route_in(&mut tx, log, eff_ver, run.wake_up_placement, deadline).await?
    {
        let _ = query_in(
            &mut tx,
            log,
            &CALL_ARM_WAKE_UP
                .bind()
                .value(&workflow_run_id)
                .value(&retention_class_id)
                .value(&route_id)
                .value(&priority)
                .value(&db_now)
                .value(&run.run_limit_id)
                .value(&run.limit_key_digest)
                .finish(),
            deadline,
        )
        .await?;
    }

    tx.commit(deadline).await?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(GraphCommandOutcome::Applied)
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
    let mut paused = run.state == 2;
    let mut pause_reason: i16 = 1;
    let mut consumed = Vec::new();
    for item in &inbox {
        if item.kind == 4 {
            match item.command {
                Some(1) => {
                    paused = true;
                    pause_reason = 1;
                    consumed.push(item.seq);
                }
                Some(8) => {
                    paused = true;
                    pause_reason = 3;
                    consumed.push(item.seq);
                }
                Some(2) | Some(7) => {
                    paused = false;
                    consumed.push(item.seq);
                }
                _ => {}
            }
        }
    }
    if !consumed.is_empty() {
        let _ = execute_in(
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
    if paused && run.state == 1 {
        let (db_now, _) = read_clock_and_limit_in(tx, log, deadline).await?;
        let event_leaf =
            run_leaf.replacen("horsies_workflow_runs", "horsies_workflow_run_events", 1);
        let pause_code: i16 = if pause_reason == 3 { 3 } else { 1 };
        let ev_seq = insert_workflow_event_in(
            tx,
            log,
            &event_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            db_now,
            1,
            Some(pause_code),
            None,
            deadline,
        )
        .await?;
        let upd_sql = format!(
            "UPDATE {run_leaf} \
             SET state = 2::smallint, pause_reason = $3, pause_event_seq = $4 \
             WHERE id = $1 AND retention_class_id = $2"
        );
        execute_unnamed_in(
            tx,
            log,
            "graph_stage2_set_paused",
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
        return Ok(Stage2PreOutcome::Paused);
    }
    Ok(Stage2PreOutcome::Continue)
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
    let (db_now, stored_value_limit) = read_clock_and_limit_in(tx, log, deadline).await?;
    let reg = load_registry_lookup_in(tx, log, version_meta.workflow_id, &shape, deadline).await?;

    // Validate all referenced tasks, child workflows, and signals exist in registry!
    if let Some(missing_msg) = validate_registry_targets(&shape, &reg) {
        let detail = encode_quarantine_detail(
            QuarantineReason::StepStartDeploymentProblem,
            &missing_msg,
            &[],
        );
        return Ok((
            PostSliceAction::Quarantine {
                reason: QuarantineReason::StepStartDeploymentProblem,
                detail,
                steps_recorded: 0,
            },
            Vec::new(),
            false,
        ));
    }

    // 4. Pre-acquire limit key locks (1213354828) in ascending order for any limited root steps
    //    BEFORE touching any in-flight row!
    let mut static_inputs_by_seq: HashMap<i32, Vec<u8>> = HashMap::new();
    let mut static_limit_keys_by_seq: HashMap<i32, String> = HashMap::new();
    for node in &blueprint.nodes {
        if let Some(s) = node.kind.static_input() {
            static_inputs_by_seq.insert(node.step_seq, s.to_vec());
        }
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                if let Some(k) = &spec.static_limit_key_text {
                    static_limit_keys_by_seq.insert(node.step_seq, k.clone());
                }
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                if let Some(k) = &spec.static_limit_key_text {
                    static_limit_keys_by_seq.insert(node.step_seq, k.clone());
                }
            }
            _ => {}
        }
    }

    prelock_dispatch_limit_keys_in(
        tx,
        log,
        begun.workflow_run_id,
        &shape,
        &reg,
        &static_limit_keys_by_seq,
        &[],
        deadline,
    )
    .await?;

    // 5. Freeze `build_stage = 1, shape_id = $shape_id`.
    let set_built_sql = format!(
        "UPDATE {run_leaf} \
         SET build_stage = 1::smallint, shape_id = $3 \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        tx,
        log,
        "graph_build_set_stage1",
        &set_built_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[&begun.workflow_run_id, &begun.retention_class_id, &shape_id],
        deadline,
    )
    .await?;
    run.build_stage = Some(1);
    run.shape_id = Some(shape_id);

    // 6. Insert ALL initial step rows (state = 1 pending, remaining_dependencies = deps.len()).
    let mut steps: BTreeMap<i32, StepRow> = BTreeMap::new();
    let mut initial_ready: BTreeSet<i32> = BTreeSet::new();

    for node in &shape.nodes {
        let rem = i16::try_from(node.dependencies.len()).unwrap_or(i16::MAX);
        let static_in = static_inputs_by_seq.get(&node.step_seq).cloned();
        let (sig_ids, sig_match_keys) = match &node.kind {
            GraphNodeKind::SignalWait(spec) => {
                let sig_id = *reg
                    .signal_ids_by_name
                    .get(&spec.signal_name)
                    .ok_or_else(|| {
                        BrokerError::HistoryReadContract(format!(
                            "signal {:?} missing after registry check",
                            spec.signal_name
                        ))
                    })?;
                let match_keys = spec.match_key_digest.map(|d| vec![Some(d)]);
                (Some(vec![sig_id]), match_keys)
            }
            _ => (None, None),
        };

        insert_initial_step_row_in(
            tx,
            log,
            steps_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            node.step_seq,
            node.kind.step_kind_code(),
            rem,
            static_in.as_deref(),
            sig_ids.as_deref(),
            sig_match_keys.as_deref(),
            deadline,
        )
        .await?;

        if rem == 0 {
            initial_ready.insert(node.step_seq);
        }

        steps.insert(
            node.step_seq,
            StepRow {
                step_seq: node.step_seq,
                kind: node.kind.step_kind_code(),
                state: 1,
                task_run_id: None,
                child_workflow_run_id: None,
                due_at: None,
                started_at: None,
                ended_at: None,
                ended_rank: None,
                input_rank_bound: None,
                remaining_dependencies: rem,
                succeeded_dependencies: 0,
                failed_dependencies: 0,
                static_input: static_in,
                signal_name_ids: sig_ids,
                signal_match_key_digests: sig_match_keys,
                dirty: false,
            },
        );
    }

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

    let post_action = advance_graph_state_in(
        tx,
        log,
        run_leaf,
        steps_leaf,
        outcomes_leaf,
        signals_leaf,
        pub_leaf,
        begun,
        &mut run,
        &shape,
        &reg,
        &static_limit_keys_by_seq,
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
        deadline,
    )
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
    let (db_now, stored_value_limit) = read_clock_and_limit_in(tx, log, deadline).await?;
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
    let hook_lists = graph_step_hook_lists(&shape, &open_with_work)?;
    let step_hooks = StepHookPlan::read_in(tx, log, hook_owner, hook_lists, deadline).await?;
    extra_limit_keys.extend(step_hooks.limit_keys());

    // 3. Acquire ALL 1213354828 limit key locks in ascending order BEFORE writing any in-flight row.
    let empty_static_limit_keys: HashMap<i32, String> = HashMap::new();
    prelock_dispatch_limit_keys_in(
        tx,
        log,
        begun.workflow_run_id,
        &shape,
        &reg,
        &empty_static_limit_keys,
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
    for item in &inbox {
        consumed_inbox_seqs.push(item.seq);
        match item.kind {
            // Kind 1: Task step ended.
            1 => {
                let Some(seq) = item.step_seq else {
                    continue;
                };
                let Some(step) = steps.get_mut(&seq) else {
                    continue;
                };
                if step.state >= 4 {
                    continue;
                }
                let new_state = match item.outcome_kind {
                    Some(1) => 4_i16,
                    Some(3) => 7_i16,
                    _ => 5_i16,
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
                            if let Some(&val_id) = reg.published_ids_by_name.get(pub_name) {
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
            }
            // Kind 3: Child workflow ended.
            3 => {
                let Some(seq) = item.step_seq else {
                    continue;
                };
                let Some(step) = steps.get_mut(&seq) else {
                    continue;
                };
                if step.state >= 4 {
                    continue;
                }
                let child_id = step.child_workflow_run_id;
                let (child_state, child_payload) = match child_id {
                    Some(cid) => {
                        match load_run_row_in(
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
                                (if item.outcome_kind == Some(1) { 7 } else { 8 }, None)
                            }
                        }
                    }
                    None => (if item.outcome_kind == Some(1) { 7 } else { 8 }, None),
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
                            outcome_kind: 1,
                            error_code_id: None,
                            signal_seq: None,
                            envelope: Some(envelope),
                        },
                    );
                    step.state = 4;
                } else {
                    // Child failed/cancelled/expired: preserve child's direct error or
                    // EndJoinNotMet directly with no wrapper error code.
                    let (err_code_str, envelope) = match child_payload {
                        Some(raw) if is_step_error_envelope(&raw) => {
                            let code = decode_step_error_envelope(&raw)
                                .map(|e| e.code)
                                .unwrap_or_else(|_| "END_JOIN_NOT_MET".to_owned());
                            (code, raw)
                        }
                        _ => {
                            let fallback_code = match child_state {
                                9 => CancelCause::CancelledByOperator.as_str(),
                                10 => BuiltInCode::DeadlinePassedBeforeAttempt.as_str(),
                                _ => "END_JOIN_NOT_MET",
                            };
                            let env = encode_step_error_envelope(
                                fallback_code,
                                Some("child workflow did not complete"),
                                None,
                            );
                            (fallback_code.to_owned(), env)
                        }
                    };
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
                            outcome_kind: 2,
                            error_code_id: Some(err_code_id),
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
                            if let Some(&val_id) = reg.published_ids_by_name.get(pub_name) {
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
            // Kind 4: Command (pause / resume / cancel / fail / parent pause / parent resume).
            4 => match item.command {
                Some(1) | Some(8) if run.state == 1 => {
                    let pause_reason: i16 = if item.command == Some(8) { 3 } else { 1 };
                    let pause_code: i16 = if item.command == Some(8) { 3 } else { 1 };
                    let event_leaf = run_leaf.replacen(
                        "horsies_workflow_runs",
                        "horsies_workflow_run_events",
                        1,
                    );
                    let ev_seq = insert_workflow_event_in(
                        tx,
                        log,
                        &event_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        db_now,
                        1,
                        Some(pause_code),
                        None,
                        deadline,
                    )
                    .await?;
                    let upd_sql = format!(
                        "UPDATE {run_leaf} \
                         SET state = 2::smallint, pause_reason = $3, pause_event_seq = $4 \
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
                    for step in steps.values() {
                        if step.kind == 4 && step.state == 3 {
                            if let Some(cid) = step.child_workflow_run_id {
                                child_cascades
                                    .push(ChildCascadeAction::Pause { child_run_id: cid });
                            }
                        }
                    }
                }
                Some(2) | Some(7) if run.state == 2 => {
                    let resume_code: i16 = if item.command == Some(7) { 5 } else { 4 };
                    let event_leaf = run_leaf.replacen(
                        "horsies_workflow_runs",
                        "horsies_workflow_run_events",
                        1,
                    );
                    let _ = insert_workflow_event_in(
                        tx,
                        log,
                        &event_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        db_now,
                        1,
                        Some(resume_code),
                        None,
                        deadline,
                    )
                    .await?;
                    let upd_sql = format!(
                        "UPDATE {run_leaf} \
                         SET state = 1::smallint, pause_reason = NULL, pause_event_seq = NULL \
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
                    run.state = 1;

                    // Unpark parked step tasks (`state 4 -> 1`) and emit route notices.
                    let unparked = query_in(
                        tx,
                        log,
                        &UNPARK_WAITING_STEP_TASKS
                            .bind()
                            .value(&begun.workflow_run_id)
                            .finish(),
                        deadline,
                    )
                    .await?;
                    for urow in &unparked {
                        let tid: Uuid = column(urow, &UNPARK_WAITING_STEP_TASKS, "task_run_id")?;
                        let rid: i32 = column(urow, &UNPARK_WAITING_STEP_TASKS, "route_id")?;
                        let ch = format!("horsies_route_{rid}");
                        let _ = query_in(
                            tx,
                            log,
                            &OWE_NOTICE
                                .bind()
                                .value(&ch)
                                .value(&tid.to_string())
                                .finish(),
                            deadline,
                        )
                        .await?;
                        emitted_notices = true;
                    }

                    // Cascade resume to open child workflows.
                    for step in steps.values() {
                        if step.kind == 4 && step.state == 3 {
                            if let Some(cid) = step.child_workflow_run_id {
                                child_cascades
                                    .push(ChildCascadeAction::Resume { child_run_id: cid });
                            }
                        }
                    }
                }
                Some(3) | Some(5) => {
                    let intended = if item.command == Some(3) {
                        9_i16
                    } else {
                        8_i16
                    };
                    let pol = item.ending_task_policy.unwrap_or(2);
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
                        let _ = query_in(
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
                                .finish(),
                            deadline,
                        )
                        .await?;
                        run.state = 4;
                        if run.intended_end.is_none() {
                            run.intended_end = Some(intended);
                        }
                        run.ending_task_policy = Some(pol.max(run.ending_task_policy.unwrap_or(1)));
                    }
                }
                _ => {}
            },
            _ => {}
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
                continue;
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
                        outcome_kind: 1,
                        error_code_id: None,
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
                        outcome_kind: 2,
                        error_code_id: Some(err_id),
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
    let post_action = advance_graph_state_in(
        tx,
        log,
        run_leaf,
        steps_leaf,
        outcomes_leaf,
        signals_leaf,
        pub_leaf,
        begun,
        &mut run,
        &shape,
        &reg,
        &empty_static_limit_keys,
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
        deadline,
    )
    .await?;

    // The hooks of each step with work that this slice ended start in this transaction.
    let ended = steps_ended_since(&open_with_work, &steps);
    let _hook_reports = step_hooks
        .start_for_ended_in(tx, log, &ended, db_now, deadline)
        .await?;

    Ok((post_action, child_cascades, emitted_notices))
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

/// The hook lists of `open` from the shape's nodes (steps with no hook are
/// left out).
fn graph_step_hook_lists(
    shape: &DecodedGraphShape,
    open: &BTreeSet<i32>,
) -> Result<BTreeMap<i32, EndHookList>, BrokerError> {
    let mut lists = BTreeMap::new();
    for seq in open {
        let Some(node) = shape.node(*seq) else {
            return Err(BrokerError::HistoryReadContract(format!(
                "graph step {seq} has no node in its shape"
            )));
        };
        let targets = node
            .kind
            .end_hooks()
            .iter()
            .map(|id| HookTargetId::new(*id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|cause| hook_list_defect(*seq, &cause))?;
        let declared = DeclaredEndHooks::from_targets(targets)
            .map_err(|cause| hook_list_defect(*seq, &cause))?;
        match declared {
            DeclaredEndHooks::NoHooks => {}
            DeclaredEndHooks::Listed(list) => {
                let _replaced = lists.insert(*seq, list);
            }
        }
    }
    Ok(lists)
}

fn hook_list_defect(seq: i32, cause: &EndHookListError) -> BrokerError {
    BrokerError::HistoryReadContract(format!("graph step {seq}: node hook list: {cause}"))
}

// ---------------------------------------------------------------------------
// Shared Graph State-Machine Fixpoint (Propagation + Dispatch + Ending Drain)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn advance_graph_state_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    outcomes_leaf: &str,
    signals_leaf: &str,
    pub_leaf: &str,
    begun: &BegunWakeUp,
    run: &mut WorkflowRunLeafRow,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    static_limit_keys_by_seq: &HashMap<i32, String>,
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
    deadline: WorkDeadline,
) -> Result<PostSliceAction, BrokerError> {
    let mut started_this_slice: usize = 0;
    let mut published_value_ids: Vec<i32> = Vec::new();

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
                let Some(target) = steps.get_mut(&to_seq) else {
                    continue;
                };
                if target.state != 1 {
                    // Already ready/started/terminal (e.g. AnyOf/QuorumOf already fired).
                    target.remaining_dependencies = (target.remaining_dependencies - 1).max(0);
                    let edge_ok = allow_failure || ended_state == 4;
                    if edge_ok {
                        target.succeeded_dependencies += 1;
                    } else {
                        target.failed_dependencies += 1;
                    }
                    target.dirty = true;
                    continue;
                }

                target.remaining_dependencies = (target.remaining_dependencies - 1).max(0);
                let edge_ok = allow_failure || ended_state == 4;
                if edge_ok {
                    target.succeeded_dependencies += 1;
                } else {
                    target.failed_dependencies += 1;
                }
                target.dirty = true;

                let Some(target_meta) = shape.node(to_seq) else {
                    continue;
                };
                let needed = target_meta.join_rule.needed(target_meta.dependencies.len());
                let succ = usize::try_from(target.succeeded_dependencies.max(0)).unwrap_or(0);
                let rem = usize::try_from(target.remaining_dependencies.max(0)).unwrap_or(0);

                if succ >= needed {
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
                } else if succ + rem < needed {
                    // Join rule can no longer be satisfied: SKIP this node and cascade!
                    target.state = 6;
                    target.ended_at = Some(db_now);
                    target.ended_rank = Some(run.next_ended_rank);
                    run.next_ended_rank += 1;
                    *steps_recorded += 1;
                    newly_ended_steps.push_back(to_seq);
                }
            }
        }

        // B. Early failure check in Active state: if `completes_when` is already impossible,
        //    transition to ENDING (`state = 4`, `intended_end = 8 [Failed]`,
        //    `ending_task_policy = 2 [IncludeRunning]`) so open work drains cleanly.
        if run.state == 1 {
            let end_eval = evaluate_end_join(shape, steps);
            if end_eval == EndJoinEval::Impossible {
                let fail_env = build_graph_failure_envelope(shape, steps, outcomes);
                if run.open_steps > 0 {
                    let _ = query_in(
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
                            .finish(),
                        deadline,
                    )
                    .await?;
                    run.state = 4;
                    run.intended_end = Some(8);
                    run.ending_task_policy = Some(2);
                    run.result_or_error = Some(fail_env);
                } else {
                    // Skip any remaining pending/ready steps before ending FAILED!
                    skip_all_unstarted_steps(run, steps, ready_set, db_now, steps_recorded);
                    flush_dirty_steps_and_run_in(
                        tx,
                        log,
                        run_leaf,
                        steps_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        run,
                        steps,
                        ready_set,
                        deadline,
                    )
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
                        let outcome = dispatch_task_step_in(
                            tx,
                            log,
                            outcomes_leaf,
                            begun,
                            run,
                            shape,
                            reg,
                            static_limit_keys_by_seq,
                            seq,
                            task_spec,
                            steps,
                            outcomes,
                            db_now,
                            stored_value_limit,
                            deadline,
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
                            DispatchStepResult::SucceededImmediately => {
                                *steps_recorded += 1;
                                newly_ended_steps.push_back(seq);
                                dispatched_any_immediate_end = true;
                            }
                            DispatchStepResult::Quarantine(reason, msg) => {
                                flush_dirty_steps_and_run_in(
                                    tx,
                                    log,
                                    run_leaf,
                                    steps_leaf,
                                    begun.workflow_run_id,
                                    begun.retention_class_id,
                                    run,
                                    steps,
                                    ready_set,
                                    deadline,
                                )
                                .await?;
                                let detail = encode_quarantine_detail(reason, &msg, &[]);
                                return Ok(PostSliceAction::Quarantine {
                                    reason,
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
                                    outcome_kind: 1,
                                    error_code_id: None,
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
                                    outcome_kind: 2,
                                    error_code_id: Some(err_id),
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
                        let outcome = dispatch_child_step_in(
                            tx,
                            log,
                            outcomes_leaf,
                            begun,
                            run,
                            shape,
                            reg,
                            static_limit_keys_by_seq,
                            seq,
                            child_spec,
                            steps,
                            outcomes,
                            db_now,
                            stored_value_limit,
                            deadline,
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
                            DispatchStepResult::SucceededImmediately => {
                                *steps_recorded += 1;
                                newly_ended_steps.push_back(seq);
                                dispatched_any_immediate_end = true;
                            }
                            DispatchStepResult::Quarantine(reason, msg) => {
                                flush_dirty_steps_and_run_in(
                                    tx,
                                    log,
                                    run_leaf,
                                    steps_leaf,
                                    begun.workflow_run_id,
                                    begun.retention_class_id,
                                    run,
                                    steps,
                                    ready_set,
                                    deadline,
                                )
                                .await?;
                                let detail = encode_quarantine_detail(reason, &msg, &[]);
                                return Ok(PostSliceAction::Quarantine {
                                    reason,
                                    detail,
                                    steps_recorded: *steps_recorded,
                                });
                            }
                        }
                    }
                    GraphNodeKind::Join => {}
                }
            }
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
    }

    // D. Phase 3: ENDING drain (`state == 4`).
    if run.state == 4 {
        let policy = run.ending_task_policy.unwrap_or(2);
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
                            codec_root: Some(run.root_workflow_run_id),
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
                        EndBatchOptions::default(),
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
        let open_child_steps: Vec<(i32, Uuid, ChildAtParentEnd)> = steps
            .values()
            .filter(|s| s.kind == 4 && s.state == 3)
            .filter_map(|s| {
                let cid = s.child_workflow_run_id?;
                let child_policy = match shape.node(s.step_seq).map(|n| &n.kind) {
                    Some(GraphNodeKind::ChildWorkflow(cs)) => cs.when_parent_ends,
                    _ => ChildAtParentEnd::Cancel,
                };
                Some((s.step_seq, cid, child_policy))
            })
            .collect();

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
        flush_dirty_steps_and_run_in(
            tx,
            log,
            run_leaf,
            steps_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            run,
            steps,
            ready_set,
            deadline,
        )
        .await?;

        // Only transition to terminal state once every open step/child is terminal.
        if run.open_steps == 0 {
            let end_state = run.intended_end.unwrap_or(9);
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
                ending_task_policy: run.ending_task_policy,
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
        flush_dirty_steps_and_run_in(
            tx,
            log,
            run_leaf,
            steps_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            run,
            steps,
            ready_set,
            deadline,
        )
        .await?;

        match evaluate_end_join(shape, steps) {
            EndJoinEval::Met => {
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
            EndJoinEval::Impossible | EndJoinEval::Pending => {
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
    flush_dirty_steps_and_run_in(
        tx,
        log,
        run_leaf,
        steps_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        run,
        steps,
        ready_set,
        deadline,
    )
    .await?;

    if run.state == 1 && !ready_set.is_empty() {
        return Ok(PostSliceAction::Yield {
            steps_recorded: *steps_recorded,
        });
    }

    if run.state == 1 {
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
    #[allow(dead_code)]
    SucceededImmediately,
    Quarantine(QuarantineReason, String),
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_task_step_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    outcomes_leaf: &str,
    begun: &BegunWakeUp,
    run: &mut WorkflowRunLeafRow,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    static_limit_keys_by_seq: &HashMap<i32, String>,
    step_seq: i32,
    spec: &GraphTaskNodeSpec,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut HashMap<i32, StepOutcomeRow>,
    db_now: DateTime<Utc>,
    stored_value_limit: usize,
    deadline: WorkDeadline,
) -> Result<DispatchStepResult, BrokerError> {
    let Some((route_id, priority, meta)) = reg.resolve_task_route(spec) else {
        return Ok(DispatchStepResult::Quarantine(
            QuarantineReason::StepStartDeploymentProblem,
            format!("task {:?} or its route is not registered", spec.task_name),
        ));
    };

    let task_run_id = mint_step_task_run_id(run.root_workflow_run_id, run.id, step_seq)?;
    let rank_bound = run.next_ended_rank;

    // Build opaque step input from static_input + upstream outcomes (ended_rank < rank_bound).
    let upstream_map = build_upstream_outcome_map(shape, steps, outcomes, rank_bound);
    let static_in = steps.get(&step_seq).and_then(|s| s.static_input.as_deref());
    let assembled_input = match assemble_step_input(
        static_in,
        &spec.input_bindings,
        &upstream_map,
        stored_value_limit,
    ) {
        Ok(bytes) => bytes,
        Err(err) => {
            return Ok(DispatchStepResult::Quarantine(
                QuarantineReason::RecordUnreadable,
                format!("failed to assemble input for step {step_seq}: {err}"),
            ));
        }
    };

    // Check run limit if declared on this task (`WAIT` vs `REFUSE`).
    let (limit_key_digest, queue_state, parked_at, limit_wait_seq, due_at) =
        if let Some(lim_id) = meta.run_limit_id {
            let lim_name = meta.run_limit_name.as_deref().unwrap_or("");
            let key_digest = compute_step_limit_key_digest(
                meta.run_limit_scope,
                lim_name,
                spec.run_limit_key_field.as_deref(),
                static_limit_keys_by_seq.get(&step_seq).map(String::as_str),
                run.id,
            );
            let arr_rows = query_in(
                tx,
                log,
                &CALL_RUN_LIMIT_ARRIVE_LOCKED
                    .bind()
                    .value(&lim_id)
                    .value(&key_digest)
                    .value(&task_run_id)
                    .value(&1_i16)
                    .value(&begun.retention_class_id)
                    .finish(),
                deadline,
            )
            .await?;
            let arr_row = one_row(arr_rows, &CALL_RUN_LIMIT_ARRIVE_LOCKED)?;
            let arr_status: String = column(&arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "status")?;
            let arr_due: Option<DateTime<Utc>> =
                column(&arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "due_at")?;
            let arr_wait_seq: Option<i64> =
                column(&arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "wait_seq")?;

            match arr_status.as_str() {
                "REFUSED" => {
                    // `WhenFull::Refuse` full: NO task run created; step fails `RUN_LIMIT_FULL`!
                    record_immediate_step_failure_in(
                        tx,
                        log,
                        outcomes_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        run,
                        reg,
                        steps,
                        outcomes,
                        step_seq,
                        BuiltInCode::RunLimitFull.as_str(),
                        "run limit is full (REFUSE)",
                        db_now,
                        deadline,
                    )
                    .await?;
                    return Ok(DispatchStepResult::FailedImmediately);
                }
                "WAITING" => (Some(key_digest), 6_i16, Some(db_now), arr_wait_seq, db_now),
                _ => (
                    Some(key_digest),
                    1_i16,
                    None,
                    None,
                    arr_due.map_or(db_now, |d| d.max(db_now)),
                ),
            }
        } else {
            (None, 1_i16, None, None, db_now)
        };

    let _ = execute_in(
        tx,
        log,
        &UPSERT_ROUTE_PRIORITIES
            .bind()
            .value(&vec![route_id])
            .value(&vec![priority])
            .finish(),
        deadline,
    )
    .await?;

    let _ = execute_in(
        tx,
        log,
        &INSERT_STEP_TASK_RUN_WITH_FEED
            .bind()
            .value(&task_run_id)
            .value(&begun.workflow_run_id)
            .value(&limit_key_digest)
            .value(&db_now)
            .value(&due_at)
            .value(&meta.task_name_id)
            .value(&route_id)
            .value(&meta.options_id)
            .value(&step_seq)
            .value(&meta.run_limit_id)
            .value(&priority)
            .value(&spec.max_attempts)
            .value(&begun.retention_class_id)
            .value(&assembled_input)
            .finish(),
        deadline,
    )
    .await?;

    let _ = execute_in(
        tx,
        log,
        &INSERT_STEP_ATTEMPT_QUEUE
            .bind()
            .value(&task_run_id)
            .value(&begun.workflow_run_id)
            .value(&limit_key_digest)
            .value(&due_at)
            .value(&parked_at)
            .value(&limit_wait_seq)
            .value(&route_id)
            .value(&meta.task_name_id)
            .value(&meta.run_limit_id)
            .value(&priority)
            .value(&queue_state)
            .value(&begun.retention_class_id)
            .finish(),
        deadline,
    )
    .await?;

    if queue_state == 1 {
        let ch = format!("horsies_route_{route_id}");
        let _ = query_in(
            tx,
            log,
            &OWE_NOTICE
                .bind()
                .value(&ch)
                .value(&task_run_id.to_string())
                .finish(),
            deadline,
        )
        .await?;
    }

    if let Some(step) = steps.get_mut(&step_seq) {
        step.state = 3;
        step.task_run_id = Some(task_run_id);
        step.started_at = Some(db_now);
        step.input_rank_bound = Some(rank_bound);
        step.dirty = true;
    }
    run.open_steps += 1;

    Ok(DispatchStepResult::Started)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_child_step_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    outcomes_leaf: &str,
    begun: &BegunWakeUp,
    run: &mut WorkflowRunLeafRow,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    static_limit_keys_by_seq: &HashMap<i32, String>,
    step_seq: i32,
    spec: &GraphChildNodeSpec,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut HashMap<i32, StepOutcomeRow>,
    db_now: DateTime<Utc>,
    stored_value_limit: usize,
    deadline: WorkDeadline,
) -> Result<DispatchStepResult, BrokerError> {
    // Enforce max nesting depth 32 (`CHILD_DEPTH_LIMIT_REACHED`).
    let child_depth = run.depth.saturating_add(1);
    if u16::try_from(child_depth).unwrap_or(u16::MAX) > WORKFLOW_TREE_DEPTH_MAXIMUM {
        record_immediate_step_failure_in(
            tx,
            log,
            outcomes_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            run,
            reg,
            steps,
            outcomes,
            step_seq,
            BuiltInCode::ChildDepthLimitReached.as_str(),
            &format!(
                "child workflow depth {child_depth} exceeds maximum {WORKFLOW_TREE_DEPTH_MAXIMUM}"
            ),
            db_now,
            deadline,
        )
        .await?;
        return Ok(DispatchStepResult::FailedImmediately);
    }

    let Some(child_meta) = reg.resolve_child_version(&spec.workflow_name, spec.version) else {
        return Ok(DispatchStepResult::Quarantine(
            QuarantineReason::StepStartDeploymentProblem,
            format!(
                "child workflow {:?} (version {:?}) is not registered",
                spec.workflow_name, spec.version
            ),
        ));
    };

    let child_run_id = mint_child_workflow_run_id(run.root_workflow_run_id, run.id, step_seq)?;
    let rank_bound = run.next_ended_rank;
    let upstream_map = build_upstream_outcome_map(shape, steps, outcomes, rank_bound);
    let static_in = steps.get(&step_seq).and_then(|s| s.static_input.as_deref());
    let assembled_input = match assemble_step_input(
        static_in,
        &spec.input_bindings,
        &upstream_map,
        stored_value_limit,
    ) {
        Ok(bytes) => bytes,
        Err(err) => {
            return Ok(DispatchStepResult::Quarantine(
                QuarantineReason::RecordUnreadable,
                format!("failed to assemble input for child step {step_seq}: {err}"),
            ));
        }
    };

    // Check child workflow run limit (`WAIT` vs `REFUSE`).
    let (limit_key_digest, queue_state, parked_at, limit_wait_seq, due_at) =
        if let Some(lim_id) = child_meta.run_limit_id {
            let lim_name = child_meta.run_limit_name.as_deref().unwrap_or("");
            let key_digest = compute_step_limit_key_digest(
                child_meta.run_limit_scope,
                lim_name,
                spec.run_limit_key_field.as_deref(),
                static_limit_keys_by_seq.get(&step_seq).map(String::as_str),
                run.id,
            );
            let arr_rows = query_in(
                tx,
                log,
                &CALL_RUN_LIMIT_ARRIVE_LOCKED
                    .bind()
                    .value(&lim_id)
                    .value(&key_digest)
                    .value(&child_run_id)
                    .value(&2_i16)
                    .value(&begun.retention_class_id)
                    .finish(),
                deadline,
            )
            .await?;
            let arr_row = one_row(arr_rows, &CALL_RUN_LIMIT_ARRIVE_LOCKED)?;
            let arr_status: String = column(&arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "status")?;
            let arr_due: Option<DateTime<Utc>> =
                column(&arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "due_at")?;
            let arr_wait_seq: Option<i64> =
                column(&arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "wait_seq")?;

            match arr_status.as_str() {
                "REFUSED" => {
                    record_immediate_step_failure_in(
                        tx,
                        log,
                        outcomes_leaf,
                        begun.workflow_run_id,
                        begun.retention_class_id,
                        run,
                        reg,
                        steps,
                        outcomes,
                        step_seq,
                        BuiltInCode::RunLimitFull.as_str(),
                        "child workflow run limit is full (REFUSE)",
                        db_now,
                        deadline,
                    )
                    .await?;
                    return Ok(DispatchStepResult::FailedImmediately);
                }
                "WAITING" => (Some(key_digest), 6_i16, Some(db_now), arr_wait_seq, db_now),
                _ => (
                    Some(key_digest),
                    1_i16,
                    None,
                    None,
                    arr_due.map_or(db_now, |d| d.max(db_now)),
                ),
            }
        } else {
            (None, 1_i16, None, None, db_now)
        };

    let priority = spec
        .priority_override
        .unwrap_or(child_meta.wake_up_priority)
        .clamp(1, 100);
    let request_digest = workflow_request_digest(
        &spec.workflow_name,
        child_meta.version,
        &assembled_input,
        &[],
    );
    let (build_stage, segment, segment_first_seq): (Option<i16>, Option<i32>, Option<i32>) =
        if child_meta.form == 1 {
            (Some(2), None, None)
        } else {
            (None, Some(1), Some(0))
        };

    let _ = execute_in(
        tx,
        log,
        &UPSERT_ROUTE_PRIORITIES
            .bind()
            .value(&vec![child_meta.route_id])
            .value(&vec![priority])
            .finish(),
        deadline,
    )
    .await?;

    let _ = execute_in(
        tx,
        log,
        &INSERT_CHILD_WORKFLOW_RUN_WITH_FEED
            .bind()
            .value(&child_run_id)
            .value(&run.root_workflow_run_id)
            .value(&begun.workflow_run_id)
            .value(&request_digest)
            .value(&limit_key_digest)
            .value(&db_now)
            .value(&due_at)
            .value(&child_meta.workflow_version_id)
            .value(&step_seq)
            .value(&segment)
            .value(&segment_first_seq)
            .value(&child_meta.run_limit_id)
            .value(&child_meta.form)
            .value(&child_depth)
            .value(&build_stage)
            .value(&begun.retention_class_id)
            .value(&assembled_input)
            .finish(),
        deadline,
    )
    .await?;

    let _ = execute_in(
        tx,
        log,
        &INSERT_CHILD_WAKE_UP_QUEUE
            .bind()
            .value(&child_run_id)
            .value(&limit_key_digest)
            .value(&due_at)
            .value(&parked_at)
            .value(&limit_wait_seq)
            .value(&child_meta.route_id)
            .value(&child_meta.run_limit_id)
            .value(&priority)
            .value(&queue_state)
            .value(&begun.retention_class_id)
            .finish(),
        deadline,
    )
    .await?;

    if queue_state == 1 {
        let ch = format!("horsies_route_{}", child_meta.route_id);
        let _ = query_in(
            tx,
            log,
            &OWE_NOTICE
                .bind()
                .value(&ch)
                .value(&child_run_id.to_string())
                .finish(),
            deadline,
        )
        .await?;
    }

    if let Some(step) = steps.get_mut(&step_seq) {
        step.state = 3;
        step.child_workflow_run_id = Some(child_run_id);
        step.started_at = Some(db_now);
        step.dirty = true;
    }
    run.open_steps += 1;

    Ok(DispatchStepResult::Started)
}

// ---------------------------------------------------------------------------
// End-Join Evaluation & Failure Envelope Construction
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndJoinEval {
    Met,
    Impossible,
    Pending,
}

fn evaluate_end_join(shape: &DecodedGraphShape, steps: &BTreeMap<i32, StepRow>) -> EndJoinEval {
    let members = &shape.policy.completes_when_members;
    let needed = shape.policy.completes_when_rule.needed(members.len());
    let mut met = 0usize;
    let mut non_terminal = 0usize;

    for edge in members {
        match steps.get(&edge.from_step_seq).map(|s| s.state) {
            Some(state) if state >= 4 => {
                if edge.allow_failure || state == 4 {
                    met += 1;
                }
            }
            _ => {
                non_terminal += 1;
            }
        }
    }

    if met >= needed {
        EndJoinEval::Met
    } else if met + non_terminal < needed {
        EndJoinEval::Impossible
    } else {
        EndJoinEval::Pending
    }
}

/// Builds the workflow error envelope when `completes_when` cannot be met:
/// - Never includes any workflow output value.
/// - Preserves direct failed/skipped member diagnostics (`EndJoinNotMetDetail`
///   capped at `END_JOIN_NOT_MET_CAP = 100`) and surfaces the first failed
///   step's error code/message directly without any `SUB_WORKFLOW_FAILED` wrapper.
fn build_graph_failure_envelope(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &HashMap<i32, StepOutcomeRow>,
) -> Vec<u8> {
    let mut failed_ids = Vec::new();
    let mut skipped_ids = Vec::new();
    let mut primary_code: Option<String> = None;
    let mut primary_message: Option<String> = None;

    for node in &shape.nodes {
        let Some(step) = steps.get(&node.step_seq) else {
            continue;
        };
        if step.state == 5 {
            failed_ids.push(node.node_id.clone());
            if primary_code.is_none() {
                if let Some(out) = outcomes.get(&node.step_seq) {
                    if let Some(env_bytes) = out.envelope.as_deref() {
                        if let Ok(env) = decode_step_error_envelope(env_bytes) {
                            primary_code = Some(env.code);
                            primary_message = env.message;
                        }
                    }
                }
            }
        } else if step.state == 6 {
            skipped_ids.push(node.node_id.clone());
        }
    }

    // If a single required end-join member failed and carries a direct error
    // envelope (e.g. a child workflow or single task failure), preserve it cleanly
    // inside `EndJoinNotMetDetail` so both `EndJoinNotMet` and the underlying
    // error code/message are preserved without `SUB_WORKFLOW_FAILED` wrapping.
    let detail =
        EndJoinNotMetDetail::bounded(failed_ids, skipped_ids, primary_code, primary_message);
    encode_end_join_not_met_envelope(&detail)
}

fn build_upstream_outcome_map(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &HashMap<i32, StepOutcomeRow>,
    rank_bound: i32,
) -> HashMap<i32, UpstreamStepOutcome> {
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
                        .and_then(|o| o.envelope.clone())
                        .unwrap_or_else(encode_plain_null_bytes);
                    UpstreamStepOutcome::Succeeded {
                        stored_value: stored,
                    }
                }
                5 => {
                    let env = outcomes
                        .get(&node.step_seq)
                        .and_then(|o| o.envelope.clone())
                        .unwrap_or_else(|| encode_step_error_envelope("STEP_FAILED", None, None));
                    UpstreamStepOutcome::Failed {
                        error_envelope: env,
                    }
                }
                6 => UpstreamStepOutcome::Skipped {
                    node_id: node.node_id.clone(),
                    step_seq: node.step_seq,
                },
                7 => UpstreamStepOutcome::Cancelled {
                    node_id: node.node_id.clone(),
                    step_seq: node.step_seq,
                },
                8 => UpstreamStepOutcome::Released {
                    node_id: node.node_id.clone(),
                    step_seq: node.step_seq,
                },
                _ => UpstreamStepOutcome::NotEnded {
                    node_id: node.node_id.clone(),
                    step_seq: node.step_seq,
                },
            }
        };
        map.insert(node.step_seq, val);
    }
    map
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
            finish_end_workflow_run(
                pool,
                log,
                begun,
                end_state,
                result_or_error,
                ending_task_policy,
                ending_cause,
                steps_recorded,
                notice_pump,
            )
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
            Ok(map_release_outcome(rel, GraphWakeUpOutcome::Yielded))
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
            Ok(map_release_outcome(
                rel,
                GraphWakeUpOutcome::ReArmed { next_due_at },
            ))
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
            Ok(map_release_outcome(rel, GraphWakeUpOutcome::Suspended))
        }
        PostSliceAction::Quarantine {
            reason,
            detail,
            steps_recorded,
        } => {
            quarantine_run(
                pool,
                log,
                begun,
                reason,
                &detail,
                steps_recorded,
                notice_pump,
            )
            .await
        }
        PostSliceAction::AlreadyEnded(state) => Ok(GraphWakeUpOutcome::AlreadyEnded { state }),
        PostSliceAction::LostClaim => Ok(GraphWakeUpOutcome::LostClaim),
        PostSliceAction::RunAbsent => Ok(GraphWakeUpOutcome::RunAbsent),
    }
}

fn map_release_outcome(
    rel: WakeUpReleaseOutcome,
    normal: GraphWakeUpOutcome,
) -> GraphWakeUpOutcome {
    match rel {
        WakeUpReleaseOutcome::LostClaim => GraphWakeUpOutcome::LostClaim,
        WakeUpReleaseOutcome::RunAbsent => GraphWakeUpOutcome::RunAbsent,
        _ => normal,
    }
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
        return Err(BrokerError::HistoryReadContract(format!(
            "graph run end with state code {end_state}"
        )));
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
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    };
    tx.commit(deadline).await?;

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
    reason: QuarantineReason,
    detail: &[u8],
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<GraphWakeUpOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_QUARANTINE_WORKFLOW_RUN, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let reason_code = reason.to_db_code();

    let rows = query_in(
        &mut tx,
        log,
        &CALL_QUARANTINE_WORKFLOW_RUN
            .bind()
            .value(&begun.workflow_run_id)
            .value(&begun.retention_class_id)
            .value(&reason_code)
            .value(&detail)
            .value(&Some(begun.worker_id))
            .value(&Some(begun.claim_generation))
            .value(&steps_recorded)
            .value(&Option::<Vec<u8>>::None)
            .finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, &CALL_QUARANTINE_WORKFLOW_RUN)?;
    let status: String = column(&row, &CALL_QUARANTINE_WORKFLOW_RUN, "write_status")?;
    let q_seq: Option<i64> = column(&row, &CALL_QUARANTINE_WORKFLOW_RUN, "quarantine_event_seq")?;
    let q_xact: Option<i64> = column(&row, &CALL_QUARANTINE_WORKFLOW_RUN, "quarantine_xact_id")?;
    tx.commit(deadline).await?;

    if status == "QUARANTINED" || status == "ALREADY_QUARANTINED" {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
        return Ok(GraphWakeUpOutcome::Quarantined {
            reason,
            quarantine_event_seq: q_seq.unwrap_or(0),
            quarantine_xact_id: q_xact.unwrap_or(0),
        });
    }
    match status.as_str() {
        "LOST_CLAIM" => Ok(GraphWakeUpOutcome::LostClaim),
        "RUN_ABSENT" => Ok(GraphWakeUpOutcome::RunAbsent),
        "ALREADY_ENDED" => Ok(GraphWakeUpOutcome::AlreadyEnded {
            state: WorkflowRunState::Cancelled,
        }),
        other => Err(BrokerError::HistoryReadContract(format!(
            "unexpected horsies_quarantine_workflow_run status {other:?}"
        ))),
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

    let (db_now, _) = read_clock_and_limit_in(&mut tx, log, deadline).await?;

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
                statement: "graph_steps_load_run_leaf",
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
        form: row.try_get("form").map_err(col("form"))?,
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
    })
}

fn build_run_select_sql(leaf: &str, for_update: bool) -> String {
    let lock_suffix = if for_update { " FOR UPDATE" } else { "" };
    format!(
        "SELECT \
             id, root_workflow_run_id, parent_workflow_run_id, workflow_version_id, \
             pending_version_id, shape_id, open_steps, failed_steps, next_ended_rank, \
             state, form, depth, build_stage, origin, wake_up_state, wake_up_generation, \
             wake_up_worker_id, wake_up_placement, intended_end, ending_task_policy, \
             run_limit_id, limit_key_digest, input, result_or_error \
         FROM {leaf} \
         WHERE id = $1 AND retention_class_id = $2{lock_suffix}"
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

async fn load_root_origin_on(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    leaf: &str,
    root_workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<Option<WorkflowOrigin>, BrokerError> {
    let sql = format!("SELECT origin FROM {leaf} WHERE id = $1 AND retention_class_id = $2");
    let rows = match crate::broker::core_rows::query_unnamed_on(
        conn,
        log,
        "graph_steps_load_root_origin",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&root_workflow_run_id, &retention_class_id],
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
    let code: i16 = row
        .try_get("origin")
        .map_err(|cause| RowDecodeError::Column {
            statement: "graph_steps_load_root_origin",
            column: "origin",
            cause,
        })?;
    Ok(WorkflowOrigin::from_db_code(code))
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

fn decode_build_input(
    codec: Option<&dyn ValueCodec>,
    run: &WorkflowRunLeafRow,
) -> Result<Vec<u8>, String> {
    if run.input.is_empty() {
        return Err("stored workflow input is empty".to_owned());
    }
    if run.input[0] == CODEC_HEADER_PLAIN {
        return Ok(run.input[1..].to_vec());
    }
    let ctx = CodecContext::new(CodecRole::Input, run.root_workflow_run_id);
    decode_stored_bytes(codec, &run.input, &ctx)
        .map_err(|err| format!("failed to decode workflow input: {err}"))
}

async fn read_clock_and_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, usize), BrokerError> {
    let default_lim = i64::try_from(DEFAULT_STORED_VALUE_LIMIT_BYTES).unwrap_or(8_388_608);
    let rows = query_in(
        tx,
        log,
        &READ_CLOCK_AND_STORED_LIMIT
            .bind()
            .value(&default_lim)
            .finish(),
        deadline,
    )
    .await?;
    let row = one_row(rows, &READ_CLOCK_AND_STORED_LIMIT)?;
    let db_now: DateTime<Utc> = column(&row, &READ_CLOCK_AND_STORED_LIMIT, "db_now")?;
    let lim: i64 = column(&row, &READ_CLOCK_AND_STORED_LIMIT, "stored_value_limit")?;
    Ok((db_now, usize::try_from(lim.max(1_024)).unwrap_or(8_388_608)))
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
             static_input, signal_name_ids, signal_match_key_digests \
         FROM {steps_leaf} \
         WHERE workflow_run_id = $1 AND retention_class_id = $2 \
         ORDER BY step_seq ASC"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "graph_steps_load_all_steps",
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
                    statement: "graph_steps_load_all_steps",
                    column: name,
                    cause,
                })
            }
        };
        let step_seq: i32 = row.try_get("step_seq").map_err(col("step_seq"))?;
        let rem: Option<i16> = row
            .try_get("remaining_dependencies")
            .map_err(col("remaining_dependencies"))?;
        let succ: Option<i16> = row
            .try_get("succeeded_dependencies")
            .map_err(col("succeeded_dependencies"))?;
        let fail: Option<i16> = row
            .try_get("failed_dependencies")
            .map_err(col("failed_dependencies"))?;
        map.insert(
            step_seq,
            StepRow {
                step_seq,
                kind: row.try_get("kind").map_err(col("kind"))?,
                state: row.try_get("state").map_err(col("state"))?,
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
                remaining_dependencies: rem.unwrap_or(0),
                succeeded_dependencies: succ.unwrap_or(0),
                failed_dependencies: fail.unwrap_or(0),
                static_input: row.try_get("static_input").map_err(col("static_input"))?,
                signal_name_ids: row
                    .try_get("signal_name_ids")
                    .map_err(col("signal_name_ids"))?,
                signal_match_key_digests: row
                    .try_get("signal_match_key_digests")
                    .map_err(col("signal_match_key_digests"))?,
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
        "SELECT step_seq, outcome_kind, error_code_id, signal_seq, envelope \
         FROM {outcomes_leaf} \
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
                outcome_kind: row.try_get("outcome_kind").map_err(col("outcome_kind"))?,
                error_code_id: row.try_get("error_code_id").map_err(col("error_code_id"))?,
                signal_seq: row.try_get("signal_seq").map_err(col("signal_seq"))?,
                envelope: row.try_get("envelope").map_err(col("envelope"))?,
            },
        );
    }
    Ok(map)
}

#[allow(clippy::too_many_arguments)]
async fn insert_initial_step_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    step_seq: i32,
    kind: i16,
    remaining_dependencies: i16,
    static_input: Option<&[u8]>,
    signal_name_ids: Option<&[i32]>,
    signal_match_key_digests: Option<&[Option<Uuid>]>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let sql = format!(
        "INSERT INTO {steps_leaf} ( \
             workflow_run_id, task_run_id, child_workflow_run_id, input_digest, \
             target_workflow_run_id, due_at, started_at, ended_at, \
             inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, \
             step_seq, ended_rank, input_rank_bound, segment, remaining_members, \
             remaining_dependencies, succeeded_dependencies, failed_dependencies, \
             kind, state, retention_class_id, static_input, signal_name_ids, \
             wait_member_step_seqs, hook_target_ids, change_target_ids, change_fact_kinds, \
             change_value_name_ids, signal_match_key_digests \
         ) VALUES ( \
             $1, NULL, NULL, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, NULL, \
             $2, NULL, NULL, NULL, NULL, \
             $3, 0::smallint, 0::smallint, \
             $4, 1::smallint, $5, $6, $7, \
             NULL, NULL, NULL, NULL, \
             NULL, $8 \
         ) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING"
    );
    execute_unnamed_in(
        tx,
        log,
        "graph_steps_insert_initial_step",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Bytea,
            ParameterType::Int4Array,
            ParameterType::UuidArray,
        ],
        &[
            &workflow_run_id,
            &step_seq,
            &remaining_dependencies,
            &kind,
            &retention_class_id,
            &static_input,
            &signal_name_ids,
            &signal_match_key_digests,
        ],
        deadline,
    )
    .await?;
    Ok(())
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
    let sql = format!(
        "INSERT INTO {outcomes_leaf} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, \
             error_code_id, outcome_kind, retention_class_id, envelope \
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING"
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
        "INSERT INTO {pub_leaf} ( \
             workflow_run_id, set_at, value_name_id, step_seq, retention_class_id \
         ) VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (workflow_run_id, value_name_id, retention_class_id) \
         DO UPDATE SET set_at = EXCLUDED.set_at, step_seq = EXCLUDED.step_seq"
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
async fn insert_workflow_event_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    event_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    at: DateTime<Utc>,
    kind: i16,
    code: Option<i16>,
    step_seq: Option<i32>,
    deadline: WorkDeadline,
) -> Result<i64, BrokerError> {
    let sql = format!(
        "WITH ev AS ( \
             INSERT INTO {event_leaf} ( \
                 workflow_run_id, seq, at, step_seq, kind, code, \
                 retention_class_id, data, operator_reason \
             ) VALUES ( \
                 $1, nextval('horsies_workflow_run_event_seq'), $2, $3, $4, $5, \
                 $6, NULL, NULL \
             ) \
             RETURNING workflow_run_id, seq, at, kind, code, data, operator_reason \
         ), \
         feed AS ( \
             INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events) \
             SELECT \
                 pg_current_xact_id()::text::bigint, \
                 nextval('horsies_feed_pending_seq'), \
                 1::smallint, \
                 horsies_feed_event( \
                     8::smallint, ev.workflow_run_id, NULL::uuid, ev.kind, ev.code, \
                     ev.seq, ev.at, ev.data, ev.operator_reason \
                 ) \
             FROM ev \
         ) \
         SELECT seq FROM ev"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "graph_steps_insert_event_with_feed",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Int2,
            ParameterType::Int2,
        ],
        &[
            &workflow_run_id,
            &at,
            &step_seq,
            &kind,
            &code,
            &retention_class_id,
        ],
        deadline,
    )
    .await?;
    let row = first_row(rows).ok_or_else(|| {
        BrokerError::HistoryReadContract("event insert returned no row".to_owned())
    })?;
    let seq: i64 = row.try_get("seq").map_err(|cause| RowDecodeError::Column {
        statement: "graph_steps_insert_event_with_feed",
        column: "seq",
        cause,
    })?;
    Ok(seq)
}

#[allow(clippy::too_many_arguments)]
async fn flush_dirty_steps_and_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    steps_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    run: &WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    ready_set: &BTreeSet<i32>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let update_step_sql = format!(
        "UPDATE {steps_leaf} \
         SET state = $4, \
             task_run_id = $5, \
             child_workflow_run_id = $6, \
             due_at = $7, \
             started_at = $8, \
             ended_at = $9, \
             ended_rank = $10, \
             input_rank_bound = $11, \
             remaining_dependencies = $12, \
             succeeded_dependencies = $13, \
             failed_dependencies = $14 \
         WHERE workflow_run_id = $1 \
           AND step_seq = $2 \
           AND retention_class_id = $3"
    );

    let mut non_ready_seqs: Vec<i32> = Vec::new();
    for step in steps.values_mut() {
        if step.dirty {
            execute_unnamed_in(
                tx,
                log,
                "graph_steps_flush_step_row",
                &update_step_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Int2,
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Timestamptz,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Int2,
                    ParameterType::Int2,
                ],
                &[
                    &workflow_run_id,
                    &step.step_seq,
                    &retention_class_id,
                    &step.state,
                    &step.task_run_id,
                    &step.child_workflow_run_id,
                    &step.due_at,
                    &step.started_at,
                    &step.ended_at,
                    &step.ended_rank,
                    &step.input_rank_bound,
                    &step.remaining_dependencies,
                    &step.succeeded_dependencies,
                    &step.failed_dependencies,
                ],
                deadline,
            )
            .await?;
            if step.state != 2 {
                non_ready_seqs.push(step.step_seq);
            }
            step.dirty = false;
        }
    }

    if !non_ready_seqs.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &DELETE_READY_STEPS
                .bind()
                .value(&workflow_run_id)
                .value(&non_ready_seqs)
                .finish(),
            deadline,
        )
        .await?;
    }
    if !ready_set.is_empty() {
        let ready_vec: Vec<i32> = ready_set.iter().copied().collect();
        let _ = execute_in(
            tx,
            log,
            &UPSERT_READY_STEPS
                .bind()
                .value(&workflow_run_id)
                .value(&ready_vec)
                .finish(),
            deadline,
        )
        .await?;
    }

    let update_run_sql = format!(
        "UPDATE {run_leaf} \
         SET open_steps = $3, \
             failed_steps = $4, \
             next_ended_rank = $5 \
         WHERE id = $1 AND retention_class_id = $2"
    );
    execute_unnamed_in(
        tx,
        log,
        "graph_steps_flush_run_counters",
        &update_run_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int4,
            ParameterType::Int4,
        ],
        &[
            &workflow_run_id,
            &retention_class_id,
            &run.open_steps,
            &run.failed_steps,
            &run.next_ended_rank,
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
            outcome_kind: 2,
            error_code_id: Some(err_id),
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
            _ => {}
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
            reg.tasks.insert(
                name,
                TaskDispatchMeta {
                    task_name_id: column(row, &LOAD_TASK_DISPATCH_META, "task_name_id")?,
                    kind: column(row, &LOAD_TASK_DISPATCH_META, "kind")?,
                    default_queue_id: column(row, &LOAD_TASK_DISPATCH_META, "queue_id")?,
                    execution_mode: column(row, &LOAD_TASK_DISPATCH_META, "execution_mode")?,
                    options_id: column(row, &LOAD_TASK_DISPATCH_META, "options_id")?,
                    run_limit_id: column(row, &LOAD_TASK_DISPATCH_META, "run_limit_id")?,
                    run_limit_scope: column(row, &LOAD_TASK_DISPATCH_META, "run_limit_scope")?,
                    run_limit_name: column(row, &LOAD_TASK_DISPATCH_META, "run_limit_name")?,
                    default_priority: q_prio.unwrap_or(50),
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
                        None => meta.default_queue_id,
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
                    route_id: column(row, &LOAD_CHILD_WORKFLOW_VERSIONS, "route_id")?,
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
        BuiltInCode::DeadlinePassedBeforeAttempt.as_str().to_owned(),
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

fn validate_registry_targets(shape: &DecodedGraphShape, reg: &RegistryLookup) -> Option<String> {
    for node in &shape.nodes {
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                if reg.resolve_task_route(spec).is_none() {
                    return Some(format!(
                        "step {} ({}) task {:?} or its claim route is not registered",
                        node.step_seq, node.node_id, spec.task_name
                    ));
                }
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                if reg
                    .resolve_child_version(&spec.workflow_name, spec.version)
                    .is_none()
                {
                    return Some(format!(
                        "step {} ({}) child workflow {:?} (version {:?}) is not registered",
                        node.step_seq, node.node_id, spec.workflow_name, spec.version
                    ));
                }
            }
            GraphNodeKind::SignalWait(spec) => {
                if !reg.signal_ids_by_name.contains_key(&spec.signal_name) {
                    return Some(format!(
                        "step {} ({}) signal {:?} is not declared on workflow",
                        node.step_seq, node.node_id, spec.signal_name
                    ));
                }
            }
            GraphNodeKind::Sleep(_) | GraphNodeKind::Join => {}
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn prelock_dispatch_limit_keys_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    owner_workflow_run_id: Uuid,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
    static_limit_keys_by_seq: &HashMap<i32, String>,
    extra_limit_keys: &[(i32, Uuid)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut keys: BTreeSet<(i32, Uuid)> = extra_limit_keys.iter().copied().collect();

    for node in &shape.nodes {
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                if let Some(meta) = reg.tasks.get(&spec.task_name) {
                    if let Some(lim_id) = meta.run_limit_id {
                        let lim_name = meta.run_limit_name.as_deref().unwrap_or("");
                        let kd = compute_step_limit_key_digest(
                            meta.run_limit_scope,
                            lim_name,
                            spec.run_limit_key_field.as_deref(),
                            static_limit_keys_by_seq
                                .get(&node.step_seq)
                                .map(String::as_str),
                            owner_workflow_run_id,
                        );
                        keys.insert((lim_id, kd));
                    }
                }
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                if let Some(cmeta) = reg.resolve_child_version(&spec.workflow_name, spec.version) {
                    if let Some(lim_id) = cmeta.run_limit_id {
                        let lim_name = cmeta.run_limit_name.as_deref().unwrap_or("");
                        let kd = compute_step_limit_key_digest(
                            cmeta.run_limit_scope,
                            lim_name,
                            spec.run_limit_key_field.as_deref(),
                            static_limit_keys_by_seq
                                .get(&node.step_seq)
                                .map(String::as_str),
                            owner_workflow_run_id,
                        );
                        keys.insert((lim_id, kd));
                    }
                }
            }
            _ => {}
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

fn compute_step_limit_key_digest(
    scope: Option<i16>,
    limit_name: &str,
    field_name: Option<&str>,
    static_key_text: Option<&str>,
    owner_workflow_run_id: Uuid,
) -> Uuid {
    match scope.and_then(|c| RunLimitScope::from_i16(c).ok()) {
        Some(RunLimitScope::CreatingRun) => creating_run_limit_key_digest(owner_workflow_run_id),
        Some(RunLimitScope::InputField) => {
            let field = field_name.unwrap_or("");
            let key_val = static_key_text.unwrap_or("");
            input_field_limit_key_digest(limit_name, field, key_val.as_bytes())
        }
        _ => whole_limit_key_digest(limit_name),
    }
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
        "INSERT INTO horsies_error_codes (error_code_id, code) \
         SELECT (coalesce(max(error_code_id), 0) + 1)::integer, $1 \
         FROM horsies_error_codes \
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
         FROM {signals_leaf} \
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
                && s.signal_name_ids
                    .as_deref()
                    .is_some_and(|ids| ids.first() == Some(&sig_name_id))
                && s.signal_match_key_digests
                    .as_deref()
                    .and_then(|keys| keys.first().copied().flatten())
                    == match_key
                && s.due_at.is_none_or(|d| arrived_at < d)
        })
        .map(|s| s.step_seq);

    let Some(step_seq) = matched_step else {
        return Ok(None);
    };

    let consume_sql = format!(
        "UPDATE {signals_leaf} \
         SET consumed_by_step_seq = $4 \
         WHERE workflow_run_id = $1 \
           AND signal_seq = $2 \
           AND retention_class_id = $3 \
           AND consumed_by_step_seq IS NULL \
         RETURNING signal_seq"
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
    if updated_rows.is_empty() {
        return Ok(None);
    }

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
            outcome_kind: 1,
            error_code_id: None,
            signal_seq: Some(signal_seq),
            envelope: None,
        },
    );

    if let Some(node) = shape.node(step_seq) {
        if let Some(pub_name) = node.kind.publish_as() {
            if let Some(&val_id) = reg.published_ids_by_name.get(pub_name) {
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
    }

    Ok(Some(step_seq))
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
                 FROM {signals_leaf} \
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
                 FROM {signals_leaf} \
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
        "UPDATE {signals_leaf} \
         SET consumed_by_step_seq = $4 \
         WHERE workflow_run_id = $1 \
           AND signal_seq = $2 \
           AND retention_class_id = $3 \
           AND consumed_by_step_seq IS NULL \
         RETURNING signal_seq"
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
    if updated_rows.is_empty() {
        return Ok(false);
    }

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
            outcome_kind: 1,
            error_code_id: None,
            signal_seq: Some(signal_seq),
            envelope: None,
        },
    );

    if let Some(pub_name) = sig_spec.publish_as.as_deref() {
        if let Some(&val_id) = reg.published_ids_by_name.get(pub_name) {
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
        "SELECT payload FROM {signals_leaf} \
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

/// Evaluates whether a join over `edges` with `rule` is met, impossible, or pending.
#[allow(dead_code)]
pub(crate) fn evaluate_join_counters(
    rule: GraphJoinRule,
    edges: &[GraphEdge],
    succeeded_deps: usize,
    remaining_deps: usize,
) -> bool {
    succeeded_deps >= rule.needed(edges.len()) && remaining_deps <= edges.len()
}
