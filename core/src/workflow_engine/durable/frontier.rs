//! Durable function frontier loader, inbox & timer reconciler, step/child/sleep/
//! `stop_steps`/`record`/`patch`/`publish`/inline/database context, `ENDING`
//! drain, and wake-up driver (`run_durable_wake_up`).
//!
//! Locking & transaction invariants:
//! - Every frontier mutation acquires locks in strict global order:
//!   1. `horsies_workflow_runs_<leaf>` row `FOR UPDATE` (naming both PK columns
//!      `(id, retention_class_id)`).
//!   2. Workflow run advisory lock `X(R)` (`LOCK_NS_WORKFLOW_RUN = 1213354823`).
//!   3. Run-limit key advisory locks (`LOCK_NS_LIMIT_KEY = 1213354828`) in
//!      ascending key order.
//!   4. In-flight queue / open-wait / inbox rows.
//! - Child workflow cascades (`Pause`, `Resume`, `Cancel`) run in ascending
//!   `horsies_workflow_run_lock_key(child_id)` order under `S(child)` in a
//!   separate follow-up transaction so parent `X(parent)` never nests another
//!   workflow run lock out of order.
//! - Active-segment step loading queries `WHERE step_seq > $segment_first_seq`
//!   so replay cost is strictly `O(segment)`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, first_row, query_in, query_on,
    query_unnamed_in, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::registries::HookTargetSpec;
use crate::broker::registries::{RunLimitScope, WorkflowRunDeadline};
use crate::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem, EndTaskRunKind,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, EndingTaskPolicy, QuarantineReason, WorkflowEventKind,
};
use crate::catalog::{WorkflowOrigin, WorkflowRunState, WorkflowStateChangeCause};
use crate::core::defaults::{
    DEFAULT_MAX_STEPS_PER_SEGMENT, DEFAULT_STORED_VALUE_LIMIT_BYTES, LOCK_NS_LIMIT_KEY,
    LOCK_NS_WORKFLOW_RUN, MAX_STEPS_PER_SEGMENT_MAXIMUM, STOP_STEPS_MAXIMUM,
    WORKFLOW_TREE_DEPTH_MAXIMUM,
};
use crate::core::history::enqueue::TaskSendDeadline;
use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::core::history::identity::keys::{
    creating_run_limit_key_digest, input_field_limit_key_digest, whole_limit_key_digest,
};
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, NoValueCodec, ValueCodec,
    ValueCodecError, RECORDED_VALUE_MAXIMUM,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use crate::worker::executor::protocol::WakeUpPhase;
use crate::worker::executor::wake_up_host::{
    SuspendLinger, WakeUpBodyDecision, WakeUpPhaseTracker,
};
use crate::workflow_engine::args_merge::encode_step_error_envelope;
use crate::workflow_engine::durable::body_panic::CaughtBody;
use crate::workflow_engine::durable::database_step::{
    execute_database_step, DatabaseStepBodyError, DatabaseStepCall, DatabaseStepConfig,
    DatabaseStepOutcome, DatabaseStepRequest, DatabaseStepTarget, DatabaseStepTx,
};
use crate::workflow_engine::durable::inline_step::{
    execute_inline_step, reconcile_lost_inline_steps_in_tx, InlineStepBodyError, InlineStepConfig,
    InlineStepOutcome, InlineStepRequest, LostInlineLeaves, LostInlineRun, RunStepCounters,
};
use crate::workflow_engine::durable::linger::{read_linger, LingerReading, LingerWindow};
use crate::workflow_engine::durable::origin::{
    load_root_origin_on, OriginFacts, RunLineage, WorkflowRunOrigin, LINEAGE_COLUMNS,
};
use crate::workflow_engine::durable::replay::{
    compute_durable_input_digest, compute_sleep_input_digest, decode_patch_decision,
    decode_recorded_id, decode_recorded_now, encode_patch_decision, encode_recorded_id,
    encode_recorded_now, DurableReplayOp, RecordedStepOutcomeRow, RecordedStepRow, ReplayCursor,
    ReplayDecision, ReplayMismatch,
};
use crate::workflow_engine::durable::segments::{
    commit_new_segment, NewSegmentError, NewSegmentRequest, SegmentTransitionOutcome,
};
use crate::workflow_engine::durable::step_deadline::resolve_step_deadline;
use crate::workflow_engine::durable::step_definitions::{require_step_listed_in, StepDefinition};
use crate::workflow_engine::durable::step_hooks::{
    open_steps_with_work, read_step_hook_plan_in, steps_ended_since,
};
use crate::workflow_engine::durable::step_hooks::{resolve_step_end_hooks, StepCall};
use crate::workflow_engine::durable::version_move::{
    end_wake_up_of_unsettled_move, settle_move_replay, MoveReplay, UnsettledMove,
};
use crate::workflow_engine::durable::waits::{
    delete_member_answers_in_tx, lock_open_wait_targets_in_phase1, settle_open_wait_in_phase1,
    Phase1Counters, Phase1Wait, WaitInboxItem,
};
use crate::workflow_engine::durable::{
    insert_durable_workflow_event_in, lookup_error_code_id_in, persist_durable_publish_in_tx,
    DurableBodyError, DurableBodyResult, DurableHandle, DurablePublishOutcome, DurablePublishWrite,
    DurableRecordSubtype, DurableStepKind, DurableStepMetadata, DurableStepOutcome,
    DurableStepState, DurableSuspendReason, DurableSuspendSignal, DurableTurnOutcome,
    ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING, ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
    ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH, ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
};
use crate::workflow_engine::graph_runtime::{
    mint_child_workflow_run_id, mint_step_task_run_id, ChildAtParentEnd, GraphTimerTarget,
};
use crate::workflow_engine::hooks::model::DeclaredEndHooks;
use crate::workflow_engine::hooks::resolve::resolve_end_hook_input_text;
use crate::workflow_engine::hooks::run_end::{
    end_workflow_run_in, EndLimitLocks, EndingWakeUp, WorkflowRunEnd, WorkflowRunEndWrite,
};
use crate::workflow_engine::hooks::steps::{lock_limit_key_pairs_in, StepHookPlan};
use crate::workflow_engine::hooks::target_ids::HookTargetCache;
use crate::workflow_engine::quarantine::{
    self, quarantine_run_in, CodePlace, DetailTarget, QuarantineDetail, QuarantineRequest,
    QuarantineWrite, StepCallKind, StepDefinitionMiss, UnreadableRecord, WakeUpFence,
};
use crate::workflow_engine::steps::child_entry_deadline;
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use crate::workflow_engine::wake_up::{
    suspend_wake_up, yield_wake_up, BegunWakeUp, SuspendWakeUpRequest, WakeUpReleaseOutcome,
    YieldWakeUpRequest,
};

// ---------------------------------------------------------------------------
// Prepared SQL Statements
// ---------------------------------------------------------------------------

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "durable_frontier_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_WORKFLOW_RUNS_SHARED_ASC: TypedStatement = TypedStatement::new(
    "durable_frontier_lock_workflow_runs_shared_asc",
    "SELECT pg_advisory_xact_lock_shared($1, k) \
     FROM ( \
         SELECT DISTINCT horsies.horsies_workflow_run_lock_key(id) AS k \
         FROM unnest($2::uuid[]) AS u(id) \
         ORDER BY 1 \
     ) s",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static LOCK_LIMIT_KEYS_EXCL_ASC: TypedStatement = TypedStatement::new(
    "durable_frontier_lock_limit_keys_excl_asc",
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

static READ_CLOCK_AND_STORED_LIMIT: TypedStatement = TypedStatement::new(
    "durable_frontier_read_clock_and_limit",
    "SELECT \
         horsies.horsies_now() AS db_now, \
         coalesce((SELECT stored_value_limit FROM horsies.horsies_cluster_settings LIMIT 1), $1::bigint) AS stored_value_limit",
    &[ParameterType::Int8],
);

static LOAD_VERSION_META: TypedStatement = TypedStatement::new(
    "durable_frontier_load_version_meta",
    "SELECT \
         wv.workflow_version_id, \
         wf.workflow_id, \
         wf.name AS workflow_name, \
         wv.version, \
         wf.form \
     FROM horsies.horsies_workflow_versions wv \
     JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     WHERE wv.workflow_version_id = $1",
    &[ParameterType::Int4],
);

static READ_WAKE_UP_CLAIMED_AT: TypedStatement = TypedStatement::new(
    "durable_frontier_read_wake_up_claimed_at",
    "SELECT claimed_at FROM horsies.horsies_wake_up_queue WHERE workflow_run_id = $1",
    &[ParameterType::Uuid],
);

static LOAD_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "durable_frontier_load_inbox",
    "SELECT seq, kind, step_seq, outcome_kind, signal_seq, command, ending_task_policy, other_run_id, fact_kind \
     FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
     ORDER BY seq ASC",
    &[ParameterType::Uuid],
);

static DELETE_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "durable_frontier_delete_inbox",
    "DELETE FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND seq = ANY($2::int8[])",
    &[ParameterType::Uuid, ParameterType::Int8Array],
);

static DELETE_INBOX_BY_STEPS: TypedStatement = TypedStatement::new(
    "durable_frontier_delete_inbox_by_steps",
    "DELETE FROM horsies.horsies_workflow_run_inbox \
     WHERE workflow_run_id = $1 \
       AND kind = 1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static DELETE_OWN_CHANGE_WAITERS: TypedStatement = TypedStatement::new(
    "durable_frontier_delete_own_change_waiters",
    "DELETE FROM horsies.horsies_run_change_waiters WHERE waiter_run_id = $1",
    &[ParameterType::Uuid],
);

static LOAD_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "durable_frontier_load_open_waits",
    "SELECT step_seq, kind, due_at \
     FROM horsies.horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
     ORDER BY step_seq ASC",
    &[ParameterType::Uuid],
);

static INSERT_OPEN_WAIT: TypedStatement = TypedStatement::new(
    "durable_frontier_insert_open_wait",
    "INSERT INTO horsies.horsies_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind) \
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
    "durable_frontier_delete_open_waits",
    "DELETE FROM horsies.horsies_workflow_run_open_waits \
     WHERE workflow_run_id = $1 \
       AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

static LOOKUP_TASK_DISPATCH_META: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_task_meta",
    "SELECT \
         tn.task_name_id, \
         tn.kind, \
         tn.queue_id, \
         tn.execution_mode, \
         tn.options_id, \
         tn.run_limit_id, \
         tn.run_limit_scope, \
         rl.name AS run_limit_name, \
         q.priority AS queue_priority \
     FROM horsies.horsies_task_names tn \
     LEFT JOIN horsies.horsies_run_limits rl ON rl.run_limit_id = tn.run_limit_id \
     LEFT JOIN horsies.horsies_queues q ON q.queue_id = tn.queue_id \
     WHERE tn.name = $1",
    &[ParameterType::Text],
);

static LOOKUP_QUEUE_BY_NAME: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_queue_by_name",
    "SELECT queue_id, priority FROM horsies.horsies_queues WHERE name = $1",
    &[ParameterType::Text],
);

static LOOKUP_ATTEMPT_ROUTE: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_attempt_route",
    "SELECT route_id \
     FROM horsies.horsies_claim_routes \
     WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
    &[ParameterType::Int2, ParameterType::Int2],
);

static LOOKUP_CHILD_WORKFLOW_VERSION: TypedStatement = TypedStatement::new(
    "durable_frontier_lookup_child_workflow",
    "SELECT \
         wf.workflow_id, \
         wv.workflow_version_id, \
         wv.version, \
         wf.form, \
         wv.wake_up_queue_id, \
         wv.wake_up_priority, \
         wv.execution_mode, \
         wv.run_limit_id, \
         wv.run_limit_scope, \
         rl.name AS run_limit_name, \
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
     WHERE wf.name = $1 \
       AND ($2::smallint IS NULL OR wv.version = $2::smallint) \
     ORDER BY wv.version DESC \
     LIMIT 1",
    &[ParameterType::Text, ParameterType::Int2],
);

static UPSERT_ROUTE_PRIORITY: TypedStatement = TypedStatement::new(
    "durable_frontier_upsert_route_priority",
    "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     VALUES ($1, $2) \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4, ParameterType::Int2],
);

static CALL_RUN_LIMIT_ARRIVE_LOCKED: TypedStatement = TypedStatement::new(
    "durable_frontier_call_run_limit_arrive",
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

static INSERT_STEP_TASK_RUN_WITH_FEED: TypedStatement = TypedStatement::new(
    "durable_frontier_insert_step_task_run_with_feed",
    "WITH ins AS ( \
         INSERT INTO horsies.horsies_task_runs ( \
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
             $4, $5, $15, $6, $7, \
             $8, $9, NULL, $10, NULL, \
             NULL, $11, $12, $13, 4::smallint, \
             NULL, NULL, $16, 1::smallint, $14, \
             NULL, NULL \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at \
     ) \
     INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies.horsies_feed_pending_seq'), \
         1::smallint, \
         horsies.horsies_feed_event( \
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
        ParameterType::Timestamptz, // $15 deadline
        ParameterType::Int2,        // $16 deadline_scope
    ],
);

static INSERT_STEP_ATTEMPT_QUEUE: TypedStatement = TypedStatement::new(
    "durable_frontier_insert_step_attempt_queue",
    "INSERT INTO horsies.horsies_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
         lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
         begun_at, stop_requested_at, deadline, route_id, worker_id, \
         task_name_id, run_limit_id, priority, state, attempt, claims, \
         origin, suspect_count, stop_cause, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) VALUES ( \
         $1, $2, $3, $4, NULL, \
         NULL, NULL, $5, NULL, $6, \
         NULL, NULL, $13, $7, NULL, \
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
        ParameterType::Timestamptz, // $13 deadline
    ],
);

static INSERT_CHILD_WORKFLOW_RUN_WITH_FEED: TypedStatement = TypedStatement::new(
    "durable_frontier_insert_child_workflow_run_with_feed",
    "WITH ins AS ( \
         INSERT INTO horsies.horsies_workflow_runs ( \
             id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, \
             limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
             started_by_workflow_run_id, fire_command_id, hook_of_workflow_run_id, trace_id, \
             started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
             pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, \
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
             $6, $7, NULL, NULL, $18, NULL, \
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
     INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies.horsies_feed_pending_seq'), \
         1::smallint, \
         horsies.horsies_feed_event( \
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
        ParameterType::Int4,        // $10 segment
        ParameterType::Int4,        // $11 segment_first_seq
        ParameterType::Int4,        // $12 run_limit_id
        ParameterType::Int2,        // $13 form
        ParameterType::Int2,        // $14 depth
        ParameterType::Int2,        // $15 build_stage
        ParameterType::Int2,        // $16 retention_class_id
        ParameterType::Bytea,       // $17 input
        ParameterType::Timestamptz, // $18 deadline (the version's run deadline)
    ],
);

static INSERT_CHILD_WAKE_UP_QUEUE: TypedStatement = TypedStatement::new(
    "durable_frontier_insert_child_wake_up_queue",
    "INSERT INTO horsies.horsies_wake_up_queue ( \
         workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
         parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
         worker_id, run_limit_id, priority, state, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) VALUES ( \
         $1, $2, $3, NULL, NULL, \
         $4, NULL, $5, $11, $6, \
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
        ParameterType::Timestamptz, // $11 deadline (state 6: the run deadline)
    ],
);

static OWE_NOTICE: TypedStatement = TypedStatement::new(
    "durable_frontier_owe_notice",
    "SELECT horsies.horsies_owe_notice($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

static PEEK_OPEN_TASK_ATTEMPTS: TypedStatement = TypedStatement::new(
    "durable_frontier_peek_open_task_attempts",
    "SELECT task_run_id, state, run_limit_id, limit_key_digest \
     FROM horsies.horsies_attempt_queue \
     WHERE task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

static MARK_RUNNING_TASKS_STOP_REQUESTED: TypedStatement = TypedStatement::new(
    "durable_frontier_mark_running_tasks_stop_requested",
    "UPDATE horsies.horsies_attempt_queue \
     SET state = 5::smallint, \
         stop_cause = $3, \
         stop_requested_at = $2 \
     WHERE task_run_id = ANY($1::uuid[]) \
       AND state = 3",
    &[
        ParameterType::UuidArray,
        ParameterType::Timestamptz,
        ParameterType::Int2,
    ],
);

static PARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "durable_frontier_park_waiting_step_tasks",
    "UPDATE horsies.horsies_attempt_queue \
     SET state = 4::smallint, \
         parked_at = $2 \
     WHERE workflow_run_id = $1 \
       AND origin = 4 \
       AND state = 1",
    &[ParameterType::Uuid, ParameterType::Timestamptz],
);

static UNPARK_WAITING_STEP_TASKS: TypedStatement = TypedStatement::new(
    "durable_frontier_unpark_waiting_step_tasks",
    "UPDATE horsies.horsies_attempt_queue \
     SET state = 1::smallint, \
         parked_at = NULL \
     WHERE workflow_run_id = $1 \
       AND origin = 4 \
       AND state = 4 \
     RETURNING task_run_id, route_id",
    &[ParameterType::Uuid],
);

static CALL_ENTER_WORKFLOW_ENDING: TypedStatement = TypedStatement::new(
    "durable_frontier_call_enter_workflow_ending",
    "SELECT horsies.horsies_enter_workflow_ending($1, $2, $3, $4, $5, $6, $7, $8) AS status",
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
    "durable_frontier_call_end_workflow_run",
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
    "durable_frontier_call_arm_wake_up",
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
    "durable_frontier_insert_inbox_command",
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
    "durable_frontier_resolve_wake_up_route",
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
// Public request & option types
// ---------------------------------------------------------------------------

/// Execution options for [`run_durable_wake_up`].
#[derive(Clone)]
pub struct DurableRunOptions {
    /// Segment step ceiling (`1..=10,000`, default `1,000`).
    pub max_steps_per_segment: i32,
    /// Value codec for inputs, outputs, recorded values, published values, and error data.
    pub codec: Arc<dyn ValueCodec>,
    /// Remaining wake-up wall-clock budget for inline and database steps.
    pub wake_up_time_limit: Duration,
    /// Shared phase tracker for `WakeUpHost` attribution.
    pub(crate) phase: WakeUpPhaseTracker,
    /// Cancellation token fired on wake-up time limit or parent cancel.
    pub cancel: CancellationToken,
    /// Optional notice pump poked after committing notices.
    pub(crate) notice_pump: Option<Arc<OpenPools>>,
    /// The worker's hook target ids for this database, shared by its wake-ups.
    pub hook_targets: Arc<HookTargetCache>,
    /// Whether a suspend at awaited steps in flight keeps the claim
    /// ([`LingerWindow::Open`]) or commits ([`LingerWindow::Closed`]).
    pub linger: LingerWindow,
    /// The steps that the earlier turns of this wake-up recorded: a wake-up
    /// that lingered runs the engine again, and every count that this turn
    /// reports and writes is the count of the whole wake-up.
    pub steps_recorded_before: i32,
}

impl Default for DurableRunOptions {
    fn default() -> Self {
        Self {
            max_steps_per_segment: DEFAULT_MAX_STEPS_PER_SEGMENT as i32,
            codec: Arc::new(NoValueCodec),
            wake_up_time_limit: Duration::from_secs(30),
            phase: WakeUpPhaseTracker::default(),
            cancel: CancellationToken::new(),
            notice_pump: None,
            hook_targets: Arc::new(HookTargetCache::new()),
            linger: LingerWindow::Closed,
            steps_recorded_before: 0,
        }
    }
}

/// Request to start a queued durable task step (`kind = 1`, `origin = 4`, `invocation = 1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableTaskRequest {
    pub task_name: String,
    pub plain_input: Vec<u8>,
    pub queue_override: Option<String>,
    pub priority_override: Option<i16>,
    pub max_attempts: i16,
    /// Optional resolved run-limit key text for `InputField`-scoped limits.
    pub limit_key_text: Option<String>,
    /// The step's end hooks (0 to `HOOKS_PER_SUBJECT_MAXIMUM` targets), written
    /// as target ids with the step row; not part of the call's identity (a
    /// changed list is no journal mismatch).
    pub end_hooks: Vec<HookTargetSpec>,
    /// The latest time at which an attempt of the step may begin (the
    /// call's `deadline`), resolved at the step's due time; `None`: no
    /// deadline. Not part of the call's identity.
    pub deadline: Option<TaskSendDeadline>,
}

impl DurableTaskRequest {
    pub fn new(task_name: impl Into<String>, plain_input: Vec<u8>) -> Self {
        Self {
            task_name: task_name.into(),
            plain_input,
            queue_override: None,
            priority_override: None,
            max_attempts: 1,
            limit_key_text: None,
            end_hooks: Vec::new(),
            deadline: None,
        }
    }
}

/// Request to start a durable child workflow run (`kind = 4`, `origin = 3`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableChildRequest {
    pub workflow_name: String,
    pub version: Option<i16>,
    pub plain_input: Vec<u8>,
    pub priority_override: Option<i16>,
    pub when_parent_ends: ChildAtParentEnd,
    /// Optional resolved run-limit key text for `InputField`-scoped limits.
    pub limit_key_text: Option<String>,
    /// The step's end hooks (0 to `HOOKS_PER_SUBJECT_MAXIMUM` targets), written
    /// as target ids with the step row.
    pub end_hooks: Vec<HookTargetSpec>,
}

impl DurableChildRequest {
    pub fn new(workflow_name: impl Into<String>, plain_input: Vec<u8>) -> Self {
        Self {
            workflow_name: workflow_name.into(),
            version: None,
            plain_input,
            priority_override: None,
            when_parent_ends: ChildAtParentEnd::Cancel,
            limit_key_text: None,
            end_hooks: Vec::new(),
        }
    }
}

/// Request for a durable sleep (`kind = 5`, duration `> 0` with no 365-day cap).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableSleepRequest {
    pub target: GraphTimerTarget,
}

impl DurableSleepRequest {
    pub fn after(duration: Duration) -> Self {
        Self {
            target: GraphTimerTarget::after_duration(duration),
        }
    }

    pub const fn until(instant: DateTime<Utc>) -> Self {
        Self {
            target: GraphTimerTarget::until(instant),
        }
    }
}

/// Report returned by [`run_durable_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableWakeUpReport {
    pub outcome: DurableTurnOutcome,
    /// Number of active-segment steps loaded from PostgreSQL at the start of
    /// this wake-up (`step_seq > segment_first_seq`).
    pub loaded_segment_steps: usize,
    pub segment: i32,
    pub segment_first_seq: i32,
}

/// Who owes the last transaction of a durable turn, with the host's
/// decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DurableTurnEnd {
    /// [`run_durable_wake_up`] committed the wake-up's last transaction (the
    /// suspend, the yield, the end, the quarantine, the new segment): the
    /// host commits none of it again.
    CommittedByEngine(WakeUpBodyDecision),
    /// The engine kept the claim at a suspend: the host lingers, and
    /// commits the suspend itself unless it runs the engine again.
    Lingering(WakeUpBodyDecision),
    /// The engine committed no end: the wake-up's time limit stopped it, or
    /// its claim or its run was gone.
    NotReached,
}

impl DurableTurnOutcome {
    /// Who owes the last transaction of this outcome, and the host's
    /// decision for [`crate::worker::executor::wake_up_host::WakeUpHost`].
    /// A committed suspend left the claim, so the host never lingers after
    /// it. Pure.
    pub(crate) fn to_turn_end(&self) -> DurableTurnEnd {
        let committed = |decision| DurableTurnEnd::CommittedByEngine(decision);
        match self {
            Self::Suspend {
                steps_recorded,
                next_due_at,
            } => committed(WakeUpBodyDecision::Suspend {
                steps_recorded: *steps_recorded,
                next_due_at: *next_due_at,
                linger: SuspendLinger::CommitNow,
            }),
            Self::Lingering {
                steps_recorded,
                next_due_at,
                wait,
            } => DurableTurnEnd::Lingering(WakeUpBodyDecision::Suspend {
                steps_recorded: *steps_recorded,
                next_due_at: *next_due_at,
                linger: SuspendLinger::Linger(*wait),
            }),
            Self::Yield { steps_recorded }
            | Self::VersionMoveRefused { steps_recorded, .. }
            | Self::VersionMoveSuperseded { steps_recorded } => {
                committed(WakeUpBodyDecision::Yield {
                    steps_recorded: *steps_recorded,
                })
            }
            Self::Completed { steps_recorded }
            | Self::Failed { steps_recorded }
            | Self::Cancelled { steps_recorded } => {
                committed(WakeUpBodyDecision::WorkflowRunEnded {
                    steps_recorded: *steps_recorded,
                })
            }
            Self::Ending { steps_recorded, .. } => committed(WakeUpBodyDecision::Suspend {
                steps_recorded: *steps_recorded,
                next_due_at: None,
                linger: SuspendLinger::CommitNow,
            }),
            Self::Quarantined { steps_recorded, .. } => {
                committed(WakeUpBodyDecision::QuarantinedWorkflowRun {
                    steps_recorded: *steps_recorded,
                })
            }
            Self::NewSegment { steps_recorded, .. } => committed(WakeUpBodyDecision::NewSegment {
                steps_recorded: *steps_recorded,
            }),
            Self::WakeUpTimeLimit { .. } | Self::LostClaim | Self::RunAbsent => {
                DurableTurnEnd::NotReached
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Internal loaded row representations
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(super) struct DurableRunRow {
    pub(super) id: Uuid,
    pub(super) root_workflow_run_id: Uuid,
    pub(super) parent_workflow_run_id: Option<Uuid>,
    pub(super) workflow_version_id: i32,
    pub(super) pending_version_id: Option<i32>,
    pub(super) state: i16,
    pub(super) intended_end: Option<i16>,
    pub(super) ending_task_policy: Option<i16>,
    pub(super) depth: i16,
    /// How the run started: a hook workflow run stores a reference to its
    /// subject as its input.
    pub(super) origin: WorkflowOrigin,
    pub(super) open_steps: i32,
    pub(super) failed_steps: i32,
    pub(super) next_ended_rank: i32,
    pub(super) segment: i32,
    pub(super) segment_first_seq: i32,
    pub(super) wake_up_state: i16,
    pub(super) wake_up_worker_id: Option<i32>,
    pub(super) wake_up_generation: Option<i64>,
    pub(super) wake_up_placement: i16,
    pub(super) run_limit_id: Option<i32>,
    pub(super) limit_key_digest: Option<Uuid>,
    pub(super) input: Vec<u8>,
    pub(super) result_or_error: Option<Vec<u8>>,
    pub(super) end_window_ends_at: Option<DateTime<Utc>>,
    /// The name of the schedule that fired the run (origin 2).
    pub(super) schedule_name: Option<String>,
    /// The lineage columns that the run's origin reads.
    pub(super) lineage: RunLineage,
}

impl DurableRunRow {
    /// The origin of the run, from its row. Pure.
    fn run_origin(&self) -> WorkflowRunOrigin {
        OriginFacts {
            run: self.id,
            origin: self.origin,
            schedule_name: self.schedule_name.as_deref(),
            parent_workflow_run_id: self.parent_workflow_run_id,
            lineage: self.lineage,
        }
        .origin()
    }
}

#[derive(Debug, Clone)]
pub(super) struct VersionMeta {
    pub(super) workflow_id: i32,
    pub(super) workflow_version_id: i32,
    pub(super) workflow_name: String,
    pub(super) version: i16,
}

#[derive(Debug, Clone)]
struct InboxItemRow {
    seq: i64,
    kind: i16,
    step_seq: Option<i32>,
    outcome_kind: Option<i16>,
    command: Option<i16>,
    ending_task_policy: Option<i16>,
    signal_seq: Option<i64>,
    other_run_id: Option<Uuid>,
    fact_kind: Option<i16>,
}

#[derive(Debug, Clone, Copy)]
enum ChildCascadeAction {
    Pause { child_run_id: Uuid },
    Resume { child_run_id: Uuid },
    Cancel { child_run_id: Uuid, policy: i16 },
}

#[derive(Debug, Clone)]
pub(super) struct LeafNames {
    pub(super) run_leaf: String,
    pub(super) steps_leaf: String,
    pub(super) outcomes_leaf: String,
    pub(super) published_leaf: String,
    pub(super) events_leaf: String,
    pub(super) wake_ups_leaf: String,
    pub(super) signals_leaf: String,
    pub(super) replies_leaf: String,
}

// ---------------------------------------------------------------------------
// DurableContext passed into durable function bodies
// ---------------------------------------------------------------------------

/// Live deterministic execution context passed to a durable function body
/// during one begun wake-up turn.
pub struct DurableContext {
    pub(super) pool: Arc<CorePool>,
    pub(super) log: StatementLog,
    pub(super) codec: Arc<dyn ValueCodec>,
    pub(super) leaves: LeafNames,
    pub(super) begun: BegunWakeUp,
    pub(super) wake_up_claimed_at: DateTime<Utc>,
    pub(super) version_meta: VersionMeta,
    pub(super) root_workflow_run_id: Uuid,
    pub(super) depth: i16,
    pub(super) stored_value_limit: usize,
    pub(super) decoded_input: Vec<u8>,
    pub(super) cursor: ReplayCursor,
    pub(super) open_steps: i32,
    pub(super) failed_steps: i32,
    pub(super) next_ended_rank: i32,
    pub(super) phase: WakeUpPhaseTracker,
    pub(super) wake_up_deadline: Instant,
    pub(super) cancel: CancellationToken,
    pub(super) notice_pump: Option<Arc<OpenPools>>,
    pub(super) emitted_notices: bool,
    pending_child_cascades: Vec<ChildCascadeAction>,
    pub(super) hook_targets: Arc<HookTargetCache>,
    /// The version move that this wake-up replays, if any.
    pub(super) version_move: MoveReplay,
    /// Who made the run.
    origin: WorkflowRunOrigin,
    /// Who made the root run of the run's tree (the run's own origin for a
    /// root run).
    root_origin: WorkflowRunOrigin,
}

/// Where the step of an inline or database step call was when the call
/// came.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepAtCall {
    /// The step was started in an earlier wake-up and has a retry (or a
    /// recovered attempt) to run: the run row counts it open.
    OpenBefore,
    /// The call makes the step.
    New,
}

impl DurableContext {
    /// Decoded plain input bytes for the active segment (initial run input for
    /// segment 1, or carried state passed to `new_segment` for segment `>= 2`).
    pub fn input(&self) -> &[u8] {
        &self.decoded_input
    }

    pub const fn workflow_run_id(&self) -> Uuid {
        self.begun.workflow_run_id
    }

    pub const fn root_workflow_run_id(&self) -> Uuid {
        self.root_workflow_run_id
    }

    /// Who made this run: a caller, a schedule's fire, another run (a child
    /// step or a recorded start), a rerun, or an end hook. Records nothing:
    /// the run row's origin facts never change.
    pub const fn origin(&self) -> &WorkflowRunOrigin {
        &self.origin
    }

    /// Who made the root run of this run's tree; for a root run, its own
    /// origin. Records nothing.
    pub const fn root_origin(&self) -> &WorkflowRunOrigin {
        &self.root_origin
    }

    pub const fn segment(&self) -> i32 {
        self.cursor.segment()
    }

    pub const fn segment_first_seq(&self) -> i32 {
        self.cursor.segment_first_seq()
    }

    pub fn loaded_step_count(&self) -> usize {
        self.cursor.loaded_step_count()
    }

    pub fn segment_steps_left(&self) -> i32 {
        self.cursor.segment_steps_left()
    }

    pub const fn open_steps(&self) -> i32 {
        self.open_steps
    }

    pub fn cursor(&self) -> &ReplayCursor {
        &self.cursor
    }

    /// Notes that a committed frontier owes notices, and starts the notice
    /// pump at once: the doorbell of the new work rings while the body runs
    /// on, so a step can be claimed and begun when the body waits for it
    /// (the linger of the wake-up keeps the claim only for awaited steps in
    /// flight). The end of the body pokes the pump again.
    pub(super) fn note_owed_notices(&mut self) {
        self.emitted_notices = true;
        if let Some(open_pools) = &self.notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    /// Starts a durable queued task step (`kind = 1`, `origin = 4`, `invocation = 1`)
    /// without waiting for it to finish, returning its [`DurableHandle`].
    pub async fn start_task(
        &mut self,
        req: DurableTaskRequest,
    ) -> Result<DurableHandle, DurableBodyError> {
        let input_digest = compute_durable_input_digest(
            DurableStepKind::QueuedTask,
            &req.task_name,
            &req.plain_input,
        );
        let op = DurableReplayOp::TaskStep {
            task_name: req.task_name.clone(),
            input_digest,
        };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                return Ok(DurableHandle {
                    step_seq: row.step_seq,
                    kind: DurableStepKind::QueuedTask,
                    task_run_id: row.task_run_id,
                    child_workflow_run_id: None,
                });
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let encoded_input = encode_stored_bytes(
            Some(self.codec.as_ref()),
            &req.plain_input,
            &CodecContext {
                root: self.root_workflow_run_id,
                role: CodecRole::Input,
            },
            Some(self.stored_value_limit),
        )
        .map_err(|err| DurableBodyError::InvalidCall(format!("task step input invalid: {err}")))?;

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunStep, &req.end_hooks)
            .await?;
        let max_attempts = req.max_attempts.clamp(1, 32_767);
        let task_run_id = mint_step_task_run_id(
            self.root_workflow_run_id,
            self.begun.workflow_run_id,
            step_seq,
        )?;
        let meta = DurableStepMetadata::for_target(&req.task_name);
        let meta_bytes = meta.encode();

        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;

            // Resolve task metadata.
            let tn_rows = query_in(
                &mut tx,
                self.log,
                &LOOKUP_TASK_DISPATCH_META
                    .bind()
                    .value(&req.task_name)
                    .finish(),
                deadline,
            )
            .await?;
            let Some(tn_row) = tn_rows.first() else {
                return Err(DurableBodyError::Quarantine(
                    QuarantineDetail::StepNotInDefinitions {
                        step_seq,
                        target: DetailTarget::task(&req.task_name),
                        miss: StepDefinitionMiss::NotRegistered,
                    },
                ));
            };
            let task_name_id: i32 = column(tn_row, &LOOKUP_TASK_DISPATCH_META, "task_name_id")?;
            require_step_listed_in(
                &mut tx,
                self.log,
                self.version_meta.workflow_version_id,
                step_seq,
                StepDefinition::Task {
                    task_name_id,
                    name: &req.task_name,
                },
                deadline,
            )
            .await?;
            let default_queue_id: Option<i16> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "queue_id")?;
            let execution_mode: i16 = column(tn_row, &LOOKUP_TASK_DISPATCH_META, "execution_mode")?;
            let options_id: i32 = column(tn_row, &LOOKUP_TASK_DISPATCH_META, "options_id")?;
            let run_limit_id: Option<i32> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "run_limit_id")?;
            let run_limit_scope: Option<i16> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "run_limit_scope")?;
            let run_limit_name: Option<String> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "run_limit_name")?;
            let queue_priority: Option<i16> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "queue_priority")?;

            let (queue_id, base_prio) = if let Some(qname) = &req.queue_override {
                let qrows = query_in(
                    &mut tx,
                    self.log,
                    &LOOKUP_QUEUE_BY_NAME.bind().value(qname).finish(),
                    deadline,
                )
                .await?;
                let Some(qrow) = qrows.first() else {
                    return Err(DurableBodyError::InvalidCall(format!(
                        "queue override {qname:?} is not registered"
                    )));
                };
                (
                    column(qrow, &LOOKUP_QUEUE_BY_NAME, "queue_id")?,
                    column(qrow, &LOOKUP_QUEUE_BY_NAME, "priority")?,
                )
            } else {
                let Some(qid) = default_queue_id else {
                    return Err(DurableBodyError::InvalidCall(format!(
                        "task {:?} has no default queue",
                        req.task_name
                    )));
                };
                (qid, queue_priority.unwrap_or(50))
            };
            let priority = req.priority_override.unwrap_or(base_prio).clamp(1, 100);

            let route_rows = query_in(
                &mut tx,
                self.log,
                &LOOKUP_ATTEMPT_ROUTE
                    .bind()
                    .value(&queue_id)
                    .value(&execution_mode)
                    .finish(),
                deadline,
            )
            .await?;
            let Some(rrow) = route_rows.first() else {
                return Err(DurableBodyError::InvalidCall(format!(
                    "no claim route for queue {queue_id} mode {execution_mode}"
                )));
            };
            let route_id: i32 = column(rrow, &LOOKUP_ATTEMPT_ROUTE, "route_id")?;

            // Run-limit arrival if the task carries a run limit.
            let mut limit_key_digest: Option<Uuid> = None;
            let mut limit_wait_seq: Option<i64> = None;
            let mut queue_state: i16 = 1;
            let mut due_at = db_now;
            let mut parked_at: Option<DateTime<Utc>> = None;

            if let (Some(lim_id), Some(scope_code), Some(lim_name)) =
                (run_limit_id, run_limit_scope, run_limit_name.as_deref())
            {
                let digest = compute_limit_key_digest(
                    scope_code,
                    lim_name,
                    self.begun.workflow_run_id,
                    req.limit_key_text.as_deref(),
                )?;
                limit_key_digest = Some(digest);
                let _ = query_in(
                    &mut tx,
                    self.log,
                    &LOCK_LIMIT_KEYS_EXCL_ASC
                        .bind()
                        .value(&LOCK_NS_LIMIT_KEY)
                        .value(&vec![lim_id])
                        .value(&vec![digest])
                        .finish(),
                    deadline,
                )
                .await?;
                let arr_rows = query_in(
                    &mut tx,
                    self.log,
                    &CALL_RUN_LIMIT_ARRIVE_LOCKED
                        .bind()
                        .value(&lim_id)
                        .value(&digest)
                        .value(&task_run_id)
                        .value(&1_i16)
                        .value(&self.begun.retention_class_id)
                        .finish(),
                    deadline,
                )
                .await?;
                let arr_row = arr_rows.first().ok_or_else(|| {
                    BrokerError::HistoryReadContract("run limit arrive returned no row".to_owned())
                })?;
                let status: String = column(arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "status")?;
                match status.as_str() {
                    "HELD" => {
                        let place_due: Option<DateTime<Utc>> =
                            column(arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "due_at")?;
                        if let Some(d) = place_due {
                            due_at = d.max(db_now);
                        }
                    }
                    "WAITING" => {
                        limit_wait_seq =
                            column(arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "wait_seq")?;
                        queue_state = 6;
                        parked_at = Some(db_now);
                    }
                    "REFUSED" => {
                        // Record failed step with RUN_LIMIT_FULL!
                        let code = BuiltInCode::RunLimitFull.as_str();
                        let err_id =
                            lookup_error_code_id_in(&mut tx, self.log, code, deadline).await?;
                        let msg = format!(
                            "task step {:?} refused because run limit {:?} is full",
                            req.task_name, lim_name
                        );
                        let env = encode_step_error_envelope(code, Some(&msg), None);
                        let rank = run.next_ended_rank;
                        self.insert_failed_step_in_tx(
                            &mut tx,
                            step_seq,
                            DurableStepKind::QueuedTask,
                            None,
                            None,
                            Some(input_digest),
                            db_now,
                            rank,
                            &meta_bytes,
                            err_id,
                            &env,
                            deadline,
                        )
                        .await?;
                        return Ok((
                            RecordedStepRow {
                                step_seq,
                                kind: DurableStepKind::QueuedTask,
                                state: DurableStepState::Failed,
                                segment: self.cursor.segment(),
                                task_run_id: None,
                                child_workflow_run_id: None,
                                input_digest: Some(input_digest),
                                due_at: None,
                                started_at: Some(db_now),
                                ended_at: Some(db_now),
                                ended_rank: Some(rank),
                                wait_member_step_seqs: None,
                                remaining_members: None,
                                inline_attempt_claimed_at: None,
                                inline_attempt_began_at: None,
                                inline_attempt_claim_generation: None,
                                metadata: Some(meta),
                            },
                            Some(RecordedStepOutcomeRow {
                                step_seq,
                                outcome_kind: 2,
                                error_code_id: Some(err_id),
                                error_code: Some(code.to_owned()),
                                envelope: Some(env),
                                signal_seq: None,
                            }),
                            false,
                        ));
                    }
                    other => {
                        return Err(DurableBodyError::Broker(BrokerError::HistoryReadContract(
                            format!("unexpected run limit status {other:?}"),
                        )));
                    }
                }
            }

            let (step_deadline, deadline_scope) = resolve_step_deadline(req.deadline, due_at)
                .map_err(DurableBodyError::InvalidCall)?
                .columns();

            let _ = execute_in(
                &mut tx,
                self.log,
                &UPSERT_ROUTE_PRIORITY
                    .bind()
                    .value(&route_id)
                    .value(&priority)
                    .finish(),
                deadline,
            )
            .await?;

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_STEP_TASK_RUN_WITH_FEED
                    .bind()
                    .value(&task_run_id)
                    .value(&self.begun.workflow_run_id)
                    .value(&limit_key_digest)
                    .value(&db_now)
                    .value(&due_at)
                    .value(&task_name_id)
                    .value(&route_id)
                    .value(&options_id)
                    .value(&step_seq)
                    .value(&run_limit_id)
                    .value(&priority)
                    .value(&max_attempts)
                    .value(&self.begun.retention_class_id)
                    .value(&encoded_input)
                    .value(&step_deadline)
                    .value(&deadline_scope)
                    .finish(),
                deadline,
            )
            .await?;

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_STEP_ATTEMPT_QUEUE
                    .bind()
                    .value(&task_run_id)
                    .value(&self.begun.workflow_run_id)
                    .value(&limit_key_digest)
                    .value(&due_at)
                    .value(&parked_at)
                    .value(&limit_wait_seq)
                    .value(&route_id)
                    .value(&task_name_id)
                    .value(&run_limit_id)
                    .value(&priority)
                    .value(&queue_state)
                    .value(&self.begun.retention_class_id)
                    .value(&step_deadline)
                    .finish(),
                deadline,
            )
            .await?;

            let hook_target_ids = end_hooks.stored_ids();
            let ins_step_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, task_run_id, input_digest, \
                     started_at, step_seq, segment, \
                     kind, state, retention_class_id, static_input, hook_target_ids \
                 ) VALUES ( \
                     $1, $2, $3, \
                     $4, $5, $6, \
                     1::smallint, 3::smallint, $7, $8, $9 \
                 )",
                self.leaves.steps_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_insert_queued_task_step",
                &ins_step_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Bytea,
                    ParameterType::Int4Array,
                ],
                &[
                    &self.begun.workflow_run_id,
                    &task_run_id,
                    &input_digest,
                    &db_now,
                    &step_seq,
                    &self.cursor.segment(),
                    &self.begun.retention_class_id,
                    &meta_bytes,
                    &hook_target_ids,
                ],
                deadline,
            )
            .await?;

            let bump_sql = format!(
                "UPDATE horsies.{} SET open_steps = open_steps + 1 \
                 WHERE id = $1 AND retention_class_id = $2",
                self.leaves.run_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_task_bump_open_steps",
                &bump_sql,
                &[ParameterType::Uuid, ParameterType::Int2],
                &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
                deadline,
            )
            .await?;

            let mut notice = false;
            if queue_state == 1 {
                let ch = format!("horsies_route_{route_id}");
                let _ = query_in(
                    &mut tx,
                    self.log,
                    &OWE_NOTICE
                        .bind()
                        .value(&ch)
                        .value(&task_run_id.to_string())
                        .finish(),
                    deadline,
                )
                .await?;
                notice = true;
            }

            Ok((
                RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::QueuedTask,
                    state: DurableStepState::Started,
                    segment: self.cursor.segment(),
                    task_run_id: Some(task_run_id),
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(db_now),
                    ended_at: None,
                    ended_rank: None,
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(meta),
                },
                None,
                notice,
            ))
        }
        .await;

        match result {
            Ok((step_row, outcome_row, notice)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                if notice {
                    self.note_owed_notices();
                }
                if step_row.state == DurableStepState::Started {
                    self.open_steps += 1;
                } else {
                    self.failed_steps += 1;
                    self.next_ended_rank += 1;
                }
                let handle = DurableHandle {
                    step_seq: step_row.step_seq,
                    kind: DurableStepKind::QueuedTask,
                    task_run_id: step_row.task_run_id,
                    child_workflow_run_id: None,
                };
                self.cursor.register_persisted_step(step_row, outcome_row);
                Ok(handle)
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                Err(err)
            }
        }
    }

    /// Closes, in the run's count of open steps, the step of a call that
    /// ended it: a step that was open before the call (a retry of an
    /// earlier wake-up) was counted in the run row that the wake-up read; a
    /// step that the call made and ended was never counted.
    fn close_open_step(&mut self, step: StepAtCall) {
        match step {
            StepAtCall::OpenBefore => self.open_steps -= 1,
            StepAtCall::New => {}
        }
    }

    /// The ids of the end hooks that the call of step `step_seq` declares;
    /// writes the rows of new targets first, outside the step's transaction.
    /// A target that is not registered, and new targets that would pass the
    /// maximum of target rows, quarantine the run (no step is written); a
    /// declaration that cannot be stored is an invalid call.
    async fn step_end_hooks(
        &self,
        step_seq: i32,
        call: StepCallKind,
        declared: &[HookTargetSpec],
    ) -> Result<DeclaredEndHooks, DurableBodyError> {
        if declared.is_empty() {
            return Ok(DeclaredEndHooks::NoHooks);
        }
        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        resolve_step_end_hooks(
            &self.pool,
            &self.hook_targets,
            self.log,
            StepCall { step_seq, call },
            declared,
            deadline,
        )
        .await
    }

    /// Starts a queued task step and awaits its completion, suspending cleanly
    /// if the step has not finished yet.
    pub async fn run_task(
        &mut self,
        req: DurableTaskRequest,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let handle = self.start_task(req).await?;
        self.await_step(handle)
    }

    /// Awaits a previously started task step, child workflow, sleep, or
    /// `stop_steps` handle.
    ///
    /// If the step is already ended, returns its decoded [`DurableStepOutcome`];
    /// otherwise arms a [`DurableSuspendSignal`] and returns
    /// `Err(DurableBodyError::Suspend(signal))`.
    pub fn await_step(
        &mut self,
        handle: DurableHandle,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        if let Err(mismatch) = self.cursor.guard_not_suspended() {
            return Err(DurableBodyError::Quarantine(mismatch.detail));
        }

        let Some(step) = self.cursor.step(handle.step_seq) else {
            return Err(DurableBodyError::InvalidCall(format!(
                "step handle {} does not exist in active segment",
                handle.step_seq
            )));
        };

        if step.state.is_ended() {
            let role = match step.kind {
                DurableStepKind::RecordedValue => CodecRole::RecordedValue,
                DurableStepKind::PublishedValue => CodecRole::PublishedValue,
                _ => CodecRole::Output,
            };
            let decoded = self
                .cursor
                .decode_outcome(
                    handle.step_seq,
                    self.codec.as_ref(),
                    self.root_workflow_run_id,
                    role,
                )
                .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
            return Ok(decoded.unwrap_or(DurableStepOutcome::Cancelled));
        }

        let reason = match step.kind {
            DurableStepKind::ChildWorkflow => DurableSuspendReason::WaitingOnChild,
            DurableStepKind::Sleep => DurableSuspendReason::WaitingOnSleep,
            DurableStepKind::StopSteps => DurableSuspendReason::WaitingOnStopSteps,
            DurableStepKind::InlineTask => DurableSuspendReason::WaitingOnInlineRetry,
            _ => DurableSuspendReason::WaitingOnStep,
        };
        let signal = DurableSuspendSignal {
            step_seq: handle.step_seq,
            wake_up_generation: self.begun.claim_generation,
            reason,
            next_due_at: step.due_at,
        };
        self.cursor.arm_suspend(signal.clone());
        Err(DurableBodyError::Suspend(signal))
    }

    /// Starts a durable child workflow run (`kind = 4`, `origin = 3`) with
    /// explicit [`ChildAtParentEnd`] policy, depth bound (`<= 32`), and
    /// run-limit handling (`WAIT` / `REFUSE` -> `RUN_LIMIT_FULL`).
    pub async fn start_child(
        &mut self,
        req: DurableChildRequest,
    ) -> Result<DurableHandle, DurableBodyError> {
        let input_digest = compute_durable_input_digest(
            DurableStepKind::ChildWorkflow,
            &req.workflow_name,
            &req.plain_input,
        );
        let op = DurableReplayOp::ChildWorkflow {
            workflow_name: req.workflow_name.clone(),
            version: req.version,
            input_digest,
        };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                return Ok(DurableHandle {
                    step_seq: row.step_seq,
                    kind: DurableStepKind::ChildWorkflow,
                    task_run_id: None,
                    child_workflow_run_id: row.child_workflow_run_id,
                });
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let encoded_input = encode_stored_bytes(
            Some(self.codec.as_ref()),
            &req.plain_input,
            &CodecContext {
                root: self.root_workflow_run_id,
                role: CodecRole::Input,
            },
            Some(self.stored_value_limit),
        )
        .map_err(|err| DurableBodyError::InvalidCall(format!("child input invalid: {err}")))?;

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunChild, &req.end_hooks)
            .await?;
        let meta =
            DurableStepMetadata::for_child(&req.workflow_name, req.version, req.when_parent_ends);
        let meta_bytes = meta.encode();
        let child_depth = self.depth.saturating_add(1);

        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;

            // Enforce max child depth <= WORKFLOW_TREE_DEPTH_MAXIMUM (32).
            if child_depth > WORKFLOW_TREE_DEPTH_MAXIMUM as i16 {
                let code = BuiltInCode::ChildDepthLimitReached.as_str();
                let err_id = lookup_error_code_id_in(&mut tx, self.log, code, deadline).await?;
                let msg = format!(
                    "child workflow {:?} depth {} exceeds maximum {}",
                    req.workflow_name, child_depth, WORKFLOW_TREE_DEPTH_MAXIMUM
                );
                let env = encode_step_error_envelope(code, Some(&msg), None);
                let rank = run.next_ended_rank;
                self.insert_failed_step_in_tx(
                    &mut tx,
                    step_seq,
                    DurableStepKind::ChildWorkflow,
                    None,
                    None,
                    Some(input_digest),
                    db_now,
                    rank,
                    &meta_bytes,
                    err_id,
                    &env,
                    deadline,
                )
                .await?;
                return Ok((
                    RecordedStepRow {
                        step_seq,
                        kind: DurableStepKind::ChildWorkflow,
                        state: DurableStepState::Failed,
                        segment: self.cursor.segment(),
                        task_run_id: None,
                        child_workflow_run_id: None,
                        input_digest: Some(input_digest),
                        due_at: None,
                        started_at: Some(db_now),
                        ended_at: Some(db_now),
                        ended_rank: Some(rank),
                        wait_member_step_seqs: None,
                        remaining_members: None,
                        inline_attempt_claimed_at: None,
                        inline_attempt_began_at: None,
                        inline_attempt_claim_generation: None,
                        metadata: Some(meta),
                    },
                    Some(RecordedStepOutcomeRow {
                        step_seq,
                        outcome_kind: 2,
                        error_code_id: Some(err_id),
                        error_code: Some(code.to_owned()),
                        envelope: Some(env),
                        signal_seq: None,
                    }),
                    false,
                ));
            }

            let child_rows = query_in(
                &mut tx,
                self.log,
                &LOOKUP_CHILD_WORKFLOW_VERSION
                    .bind()
                    .value(&req.workflow_name)
                    .value(&req.version)
                    .finish(),
                deadline,
            )
            .await?;
            let Some(crow) = child_rows.first() else {
                return Err(DurableBodyError::Quarantine(
                    QuarantineDetail::StepNotInDefinitions {
                        step_seq,
                        target: match req.version {
                            Some(version) => {
                                DetailTarget::workflow_version(&req.workflow_name, version)
                            }
                            None => DetailTarget::workflow(&req.workflow_name),
                        },
                        miss: StepDefinitionMiss::NotRegistered,
                    },
                ));
            };
            let child_workflow_id: i32 =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "workflow_id")?;
            require_step_listed_in(
                &mut tx,
                self.log,
                self.version_meta.workflow_version_id,
                step_seq,
                StepDefinition::Workflow {
                    workflow_id: child_workflow_id,
                    name: &req.workflow_name,
                },
                deadline,
            )
            .await?;
            let child_version_id: i32 =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "workflow_version_id")?;
            let child_version_num: i16 = column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "version")?;
            let child_form: i16 = column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "form")?;
            let wake_up_priority: i16 =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "wake_up_priority")?;
            let run_limit_id: Option<i32> =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_limit_id")?;
            let run_limit_scope: Option<i16> =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_limit_scope")?;
            let run_limit_name: Option<String> =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_limit_name")?;
            let route_id: i32 = column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "route_id")?;
            let run_deadline = WorkflowRunDeadline::from_stored(
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_deadline_kind")?,
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_deadline_micros")?,
            )
            .unwrap_or_else(|cause| panic!("child version {child_version_id}: {cause}"));
            let priority = req
                .priority_override
                .unwrap_or(wake_up_priority)
                .clamp(1, 100);

            let child_run_id = mint_child_workflow_run_id(
                self.root_workflow_run_id,
                self.begun.workflow_run_id,
                step_seq,
            )?;

            // Run-limit arrival if the child workflow carries a run limit.
            let mut limit_key_digest: Option<Uuid> = None;
            let mut limit_wait_seq: Option<i64> = None;
            let mut queue_state: i16 = 1;
            let mut due_at = db_now;
            let mut parked_at: Option<DateTime<Utc>> = None;

            if let (Some(lim_id), Some(scope_code), Some(lim_name)) =
                (run_limit_id, run_limit_scope, run_limit_name.as_deref())
            {
                let digest = compute_limit_key_digest(
                    scope_code,
                    lim_name,
                    self.begun.workflow_run_id,
                    req.limit_key_text.as_deref(),
                )?;
                limit_key_digest = Some(digest);
                let _ = query_in(
                    &mut tx,
                    self.log,
                    &LOCK_LIMIT_KEYS_EXCL_ASC
                        .bind()
                        .value(&LOCK_NS_LIMIT_KEY)
                        .value(&vec![lim_id])
                        .value(&vec![digest])
                        .finish(),
                    deadline,
                )
                .await?;
                let arr_rows = query_in(
                    &mut tx,
                    self.log,
                    &CALL_RUN_LIMIT_ARRIVE_LOCKED
                        .bind()
                        .value(&lim_id)
                        .value(&digest)
                        .value(&child_run_id)
                        .value(&2_i16)
                        .value(&self.begun.retention_class_id)
                        .finish(),
                    deadline,
                )
                .await?;
                let arr_row = arr_rows.first().ok_or_else(|| {
                    BrokerError::HistoryReadContract(
                        "child run limit arrive returned no row".to_owned(),
                    )
                })?;
                let status: String = column(arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "status")?;
                match status.as_str() {
                    "HELD" => {
                        let place_due: Option<DateTime<Utc>> =
                            column(arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "due_at")?;
                        if let Some(d) = place_due {
                            due_at = d.max(db_now);
                        }
                    }
                    "WAITING" => {
                        limit_wait_seq =
                            column(arr_row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "wait_seq")?;
                        queue_state = 6;
                        parked_at = Some(db_now);
                    }
                    "REFUSED" => {
                        let code = BuiltInCode::RunLimitFull.as_str();
                        let err_id =
                            lookup_error_code_id_in(&mut tx, self.log, code, deadline).await?;
                        let msg = format!(
                            "child workflow {:?} refused because run limit {:?} is full",
                            req.workflow_name, lim_name
                        );
                        let env = encode_step_error_envelope(code, Some(&msg), None);
                        let rank = run.next_ended_rank;
                        self.insert_failed_step_in_tx(
                            &mut tx,
                            step_seq,
                            DurableStepKind::ChildWorkflow,
                            None,
                            None,
                            Some(input_digest),
                            db_now,
                            rank,
                            &meta_bytes,
                            err_id,
                            &env,
                            deadline,
                        )
                        .await?;
                        return Ok((
                            RecordedStepRow {
                                step_seq,
                                kind: DurableStepKind::ChildWorkflow,
                                state: DurableStepState::Failed,
                                segment: self.cursor.segment(),
                                task_run_id: None,
                                child_workflow_run_id: None,
                                input_digest: Some(input_digest),
                                due_at: None,
                                started_at: Some(db_now),
                                ended_at: Some(db_now),
                                ended_rank: Some(rank),
                                wait_member_step_seqs: None,
                                remaining_members: None,
                                inline_attempt_claimed_at: None,
                                inline_attempt_began_at: None,
                                inline_attempt_claim_generation: None,
                                metadata: Some(meta),
                            },
                            Some(RecordedStepOutcomeRow {
                                step_seq,
                                outcome_kind: 2,
                                error_code_id: Some(err_id),
                                error_code: Some(code.to_owned()),
                                envelope: Some(env),
                                signal_seq: None,
                            }),
                            false,
                        ));
                    }
                    other => {
                        return Err(DurableBodyError::Broker(BrokerError::HistoryReadContract(
                            format!("unexpected child run limit status {other:?}"),
                        )));
                    }
                }
            }

            let req_digest = workflow_request_digest(
                &req.workflow_name,
                child_version_num,
                &req.plain_input,
                &[],
            );
            let (child_seg, child_first_seq, child_build_stage): (
                Option<i32>,
                Option<i32>,
                Option<i16>,
            ) = if child_form == 2 {
                (Some(1), Some(0), None)
            } else {
                (None, None, Some(2))
            };

            let _ = execute_in(
                &mut tx,
                self.log,
                &UPSERT_ROUTE_PRIORITY
                    .bind()
                    .value(&route_id)
                    .value(&priority)
                    .finish(),
                deadline,
            )
            .await?;

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_CHILD_WORKFLOW_RUN_WITH_FEED
                    .bind()
                    .value(&child_run_id)
                    .value(&self.root_workflow_run_id)
                    .value(&self.begun.workflow_run_id)
                    .value(&req_digest)
                    .value(&limit_key_digest)
                    .value(&db_now)
                    .value(&due_at)
                    .value(&child_version_id)
                    .value(&step_seq)
                    .value(&child_seg)
                    .value(&child_first_seq)
                    .value(&run_limit_id)
                    .value(&child_form)
                    .value(&child_depth)
                    .value(&child_build_stage)
                    .value(&self.begun.retention_class_id)
                    .value(&encoded_input)
                    .value(&run_deadline.instant_after(due_at))
                    .finish(),
                deadline,
            )
            .await?;

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_CHILD_WAKE_UP_QUEUE
                    .bind()
                    .value(&child_run_id)
                    .value(&limit_key_digest)
                    .value(&due_at)
                    .value(&parked_at)
                    .value(&limit_wait_seq)
                    .value(&route_id)
                    .value(&run_limit_id)
                    .value(&priority)
                    .value(&queue_state)
                    .value(&self.begun.retention_class_id)
                    .value(&child_entry_deadline(queue_state, run_deadline, due_at))
                    .finish(),
                deadline,
            )
            .await?;

            let hook_target_ids = end_hooks.stored_ids();
            let ins_step_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, child_workflow_run_id, input_digest, \
                     started_at, step_seq, segment, \
                     kind, state, retention_class_id, static_input, hook_target_ids \
                 ) VALUES ( \
                     $1, $2, $3, \
                     $4, $5, $6, \
                     4::smallint, 3::smallint, $7, $8, $9 \
                 )",
                self.leaves.steps_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_insert_child_step",
                &ins_step_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int4,
                    ParameterType::Int2,
                    ParameterType::Bytea,
                    ParameterType::Int4Array,
                ],
                &[
                    &self.begun.workflow_run_id,
                    &child_run_id,
                    &input_digest,
                    &db_now,
                    &step_seq,
                    &self.cursor.segment(),
                    &self.begun.retention_class_id,
                    &meta_bytes,
                    &hook_target_ids,
                ],
                deadline,
            )
            .await?;

            let bump_sql = format!(
                "UPDATE horsies.{} SET open_steps = open_steps + 1 \
                 WHERE id = $1 AND retention_class_id = $2",
                self.leaves.run_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_child_bump_open_steps",
                &bump_sql,
                &[ParameterType::Uuid, ParameterType::Int2],
                &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
                deadline,
            )
            .await?;

            let mut notice = false;
            if queue_state == 1 {
                let ch = format!("horsies_route_{route_id}");
                let _ = query_in(
                    &mut tx,
                    self.log,
                    &OWE_NOTICE
                        .bind()
                        .value(&ch)
                        .value(&child_run_id.to_string())
                        .finish(),
                    deadline,
                )
                .await?;
                notice = true;
            }

            Ok((
                RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::ChildWorkflow,
                    state: DurableStepState::Started,
                    segment: self.cursor.segment(),
                    task_run_id: None,
                    child_workflow_run_id: Some(child_run_id),
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(db_now),
                    ended_at: None,
                    ended_rank: None,
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(meta),
                },
                None,
                notice,
            ))
        }
        .await;

        match result {
            Ok((step_row, outcome_row, notice)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                if notice {
                    self.note_owed_notices();
                }
                if step_row.state == DurableStepState::Started {
                    self.open_steps += 1;
                } else {
                    self.failed_steps += 1;
                    self.next_ended_rank += 1;
                }
                let handle = DurableHandle {
                    step_seq: step_row.step_seq,
                    kind: DurableStepKind::ChildWorkflow,
                    task_run_id: None,
                    child_workflow_run_id: step_row.child_workflow_run_id,
                };
                self.cursor.register_persisted_step(step_row, outcome_row);
                Ok(handle)
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                Err(err)
            }
        }
    }

    /// Starts a durable child workflow run and awaits its completion.
    pub async fn run_child(
        &mut self,
        req: DurableChildRequest,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let handle = self.start_child(req).await?;
        self.await_step(handle)
    }

    /// Durable sleep (`kind = 5`): validates `duration > 0` (with NO 365-day
    /// upper cap), persists the step and `horsies_workflow_run_open_waits` row,
    /// and suspends until `due_at <= horsies_now()`.
    pub async fn sleep(&mut self, req: DurableSleepRequest) -> Result<(), DurableBodyError> {
        if let GraphTimerTarget::AfterDuration { duration_micros } = req.target {
            if duration_micros <= 0 {
                return Err(DurableBodyError::InvalidCall(
                    "durable sleep duration must be strictly greater than zero".to_owned(),
                ));
            }
        }
        let input_digest = compute_sleep_input_digest(&req.target);
        let op = DurableReplayOp::Sleep { input_digest };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                if row.state.is_ended() {
                    return Ok(());
                }
                let signal = DurableSuspendSignal {
                    step_seq: row.step_seq,
                    wake_up_generation: self.begun.claim_generation,
                    reason: DurableSuspendReason::WaitingOnSleep,
                    next_due_at: row.due_at,
                };
                self.cursor.arm_suspend(signal.clone());
                return Err(DurableBodyError::Suspend(signal));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;
            let due_at = req.target.resolve_due_at(db_now);

            if due_at <= db_now {
                // Already due (e.g. `Until(past)`): immediately succeed!
                let rank = run.next_ended_rank;
                let ins_sql = format!(
                    "INSERT INTO horsies.{} ( \
                         workflow_run_id, input_digest, due_at, started_at, ended_at, \
                         step_seq, ended_rank, segment, kind, state, retention_class_id \
                     ) VALUES ( \
                         $1, $2, $3, $4, $4, \
                         $5, $6, $7, 5::smallint, 4::smallint, $8 \
                     )",
                    self.leaves.steps_leaf
                );
                execute_unnamed_in(
                    &mut tx,
                    self.log,
                    "durable_insert_sleep_immediate_done",
                    &ins_sql,
                    &[
                        ParameterType::Uuid,
                        ParameterType::Uuid,
                        ParameterType::Timestamptz,
                        ParameterType::Timestamptz,
                        ParameterType::Int4,
                        ParameterType::Int4,
                        ParameterType::Int4,
                        ParameterType::Int2,
                    ],
                    &[
                        &self.begun.workflow_run_id,
                        &input_digest,
                        &due_at,
                        &db_now,
                        &step_seq,
                        &rank,
                        &self.cursor.segment(),
                        &self.begun.retention_class_id,
                    ],
                    deadline,
                )
                .await?;
                let upd_sql = format!(
                    "UPDATE horsies.{} SET next_ended_rank = next_ended_rank + 1 \
                     WHERE id = $1 AND retention_class_id = $2",
                    self.leaves.run_leaf
                );
                execute_unnamed_in(
                    &mut tx,
                    self.log,
                    "durable_sleep_bump_rank",
                    &upd_sql,
                    &[ParameterType::Uuid, ParameterType::Int2],
                    &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
                    deadline,
                )
                .await?;
                return Ok((
                    RecordedStepRow {
                        step_seq,
                        kind: DurableStepKind::Sleep,
                        state: DurableStepState::Succeeded,
                        segment: self.cursor.segment(),
                        task_run_id: None,
                        child_workflow_run_id: None,
                        input_digest: Some(input_digest),
                        due_at: Some(due_at),
                        started_at: Some(db_now),
                        ended_at: Some(db_now),
                        ended_rank: Some(rank),
                        wait_member_step_seqs: None,
                        remaining_members: None,
                        inline_attempt_claimed_at: None,
                        inline_attempt_began_at: None,
                        inline_attempt_claim_generation: None,
                        metadata: None,
                    },
                    true,
                ));
            }

            let ins_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, input_digest, due_at, started_at, \
                     step_seq, segment, kind, state, retention_class_id \
                 ) VALUES ( \
                     $1, $2, $3, $4, \
                     $5, $6, 5::smallint, 3::smallint, $7 \
                 )",
                self.leaves.steps_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_insert_sleep_started",
                &ins_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Uuid,
                    ParameterType::Timestamptz,
                    ParameterType::Timestamptz,
                    ParameterType::Int4,
                    ParameterType::Int4,
                    ParameterType::Int2,
                ],
                &[
                    &self.begun.workflow_run_id,
                    &input_digest,
                    &due_at,
                    &db_now,
                    &step_seq,
                    &self.cursor.segment(),
                    &self.begun.retention_class_id,
                ],
                deadline,
            )
            .await?;

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_OPEN_WAIT
                    .bind()
                    .value(&self.begun.workflow_run_id)
                    .value(&Some(due_at))
                    .value(&step_seq)
                    .value(&5_i16)
                    .finish(),
                deadline,
            )
            .await?;

            let bump_sql = format!(
                "UPDATE horsies.{} SET open_steps = open_steps + 1 \
                 WHERE id = $1 AND retention_class_id = $2",
                self.leaves.run_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_sleep_bump_open_steps",
                &bump_sql,
                &[ParameterType::Uuid, ParameterType::Int2],
                &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
                deadline,
            )
            .await?;

            Ok((
                RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::Sleep,
                    state: DurableStepState::Started,
                    segment: self.cursor.segment(),
                    task_run_id: None,
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: Some(due_at),
                    started_at: Some(db_now),
                    ended_at: None,
                    ended_rank: None,
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: None,
                },
                false,
            ))
        }
        .await;

        match result {
            Ok((step_row, done_immediately)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                let due_at = step_row.due_at;
                self.cursor.register_persisted_step(step_row, None);
                if done_immediately {
                    self.next_ended_rank += 1;
                    Ok(())
                } else {
                    self.open_steps += 1;
                    let signal = DurableSuspendSignal {
                        step_seq,
                        wake_up_generation: self.begun.claim_generation,
                        reason: DurableSuspendReason::WaitingOnSleep,
                        next_due_at: due_at,
                    };
                    self.cursor.arm_suspend(signal.clone());
                    Err(DurableBodyError::Suspend(signal))
                }
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                Err(err)
            }
        }
    }

    /// Explicitly stops a list of open durable step task runs or child workflow
    /// runs (`kind = 15`), cancelling waiting/claimed/parked/limit-waiting tasks
    /// via `horsies_end_task_run_batch` (`ended_by = 6`, `STOPPED_BY_WORKFLOW_CODE`),
    /// requesting stop on begun tasks (`state = 5, stop_cause = 6`), and sending
    /// cancel commands to open child workflows.
    ///
    /// Waits (suspending cleanly if any stopped member is still winding down)
    /// until all named members have ended.
    pub async fn stop_steps(&mut self, handles: &[DurableHandle]) -> Result<(), DurableBodyError> {
        if handles.is_empty() || handles.len() > STOP_STEPS_MAXIMUM {
            return Err(DurableBodyError::InvalidCall(format!(
                "stop_steps requires 1..={STOP_STEPS_MAXIMUM} handles, got {}",
                handles.len()
            )));
        }

        let mut member_seqs: Vec<i32> = Vec::with_capacity(handles.len());
        let mut seen = BTreeSet::new();
        for h in handles {
            if seen.insert(h.step_seq) {
                member_seqs.push(h.step_seq);
            }
        }

        let op = DurableReplayOp::StopSteps {
            member_step_seqs: member_seqs.clone(),
        };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                if row.state.is_ended() {
                    return Ok(());
                }
                let signal = DurableSuspendSignal {
                    step_seq: row.step_seq,
                    wake_up_generation: self.begun.claim_generation,
                    reason: DurableSuspendReason::WaitingOnStopSteps,
                    next_due_at: None,
                };
                self.cursor.arm_suspend(signal.clone());
                return Err(DurableBodyError::Suspend(signal));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let mut cascades: Vec<ChildCascadeAction> = Vec::new();
        let mut newly_cancelled_members: Vec<(i32, DateTime<Utc>, i32)> = Vec::new();

        let result = async {
            let mut run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;

            // Collect currently open task and child members from cursor view.
            let mut open_task_members: Vec<(i32, Uuid)> = Vec::new();
            let mut open_child_members: Vec<(i32, Uuid)> = Vec::new();
            let mut open_sleep_members: Vec<i32> = Vec::new();

            for &mseq in &member_seqs {
                let Some(mstep) = self.cursor.step(mseq) else {
                    return Err(DurableBodyError::InvalidCall(format!(
                        "stop_steps target step {mseq} does not exist in active segment"
                    )));
                };
                if mstep.state.is_ended() {
                    continue;
                }
                match mstep.kind {
                    DurableStepKind::QueuedTask => {
                        if let Some(tid) = mstep.task_run_id {
                            open_task_members.push((mseq, tid));
                        }
                    }
                    DurableStepKind::ChildWorkflow => {
                        if let Some(cid) = mstep.child_workflow_run_id {
                            open_child_members.push((mseq, cid));
                        }
                    }
                    DurableStepKind::Sleep => {
                        open_sleep_members.push(mseq);
                    }
                    _ => {}
                }
            }

            // The task members that this transaction may end, with their hooks.
            let stop_open: BTreeSet<i32> = open_task_members.iter().map(|(seq, _)| *seq).collect();
            let own_run = WorkflowRunLocation {
                workflow_run_id: self.begun.workflow_run_id,
                retention_class_id: self.begun.retention_class_id,
            };
            let stop_hooks = read_step_hook_plan_in(
                &mut tx,
                self.log,
                &self.leaves.steps_leaf,
                own_run,
                &stop_open,
                deadline,
            )
            .await?;
            let hook_pairs = stop_hooks.limit_keys();

            let mut remaining_members: i32 = 0;

            // Cancel open sleeps directly.
            if !open_sleep_members.is_empty() {
                let _ = execute_in(
                    &mut tx,
                    self.log,
                    &DELETE_OPEN_WAITS
                        .bind()
                        .value(&self.begun.workflow_run_id)
                        .value(&open_sleep_members)
                        .finish(),
                    deadline,
                )
                .await?;
                for &sseq in &open_sleep_members {
                    let rank = run.next_ended_rank;
                    run.next_ended_rank += 1;
                    run.open_steps = (run.open_steps - 1).max(0);
                    let upd = format!(
                        "UPDATE horsies.{} SET state = 7::smallint, ended_at = $4, ended_rank = $5 \
                         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                           AND state = 3",
                        self.leaves.steps_leaf
                    );
                    execute_unnamed_in(
                        &mut tx,
                        self.log,
                        "durable_stop_steps_cancel_sleep",
                        &upd,
                        &[
                            ParameterType::Uuid,
                            ParameterType::Int4,
                            ParameterType::Int2,
                            ParameterType::Timestamptz,
                            ParameterType::Int4,
                        ],
                        &[
                            &self.begun.workflow_run_id,
                            &sseq,
                            &self.begun.retention_class_id,
                            &db_now,
                            &rank,
                        ],
                        deadline,
                    )
                    .await?;
                    newly_cancelled_members.push((sseq, db_now, rank));
                }
            }

            // Cancel queued/waiting/claimed/parked/limit-waiting task steps via
            // `horsies_end_task_run_batch` (`ended_by = 6`), and stop-request begun tasks.
            if !open_task_members.is_empty() {
                let task_ids: Vec<Uuid> = open_task_members.iter().map(|(_, tid)| *tid).collect();
                let by_tid: HashMap<Uuid, i32> = open_task_members
                    .iter()
                    .map(|&(s, tid)| (tid, s))
                    .collect();

                let qrows = query_in(
                    &mut tx,
                    self.log,
                    &PEEK_OPEN_TASK_ATTEMPTS.bind().value(&task_ids).finish(),
                    deadline,
                )
                .await?;

                let mut cancel_items: Vec<EndTaskRunItem> = Vec::new();
                let mut cancel_step_seqs: Vec<i32> = Vec::new();
                let mut running_tids: Vec<Uuid> = Vec::new();
                let mut limit_ids: Vec<i32> = Vec::new();
                let mut limit_keys: Vec<Uuid> = Vec::new();

                let stop_code = ERROR_CODE_STOPPED_BY_WORKFLOW_CODE;
                let _ = lookup_error_code_id_in(&mut tx, self.log, stop_code, deadline).await?;

                for row in &qrows {
                    let tid: Uuid = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "task_run_id")?;
                    let st: i16 = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "state")?;
                    let lim_id: Option<i32> =
                        column(row, &PEEK_OPEN_TASK_ATTEMPTS, "run_limit_id")?;
                    let lim_key: Option<Uuid> =
                        column(row, &PEEK_OPEN_TASK_ATTEMPTS, "limit_key_digest")?;
                    if matches!(st, 1 | 2 | 4 | 6 | 7) {
                        if let (Some(lid), Some(lk)) = (lim_id, lim_key) {
                            limit_ids.push(lid);
                            limit_keys.push(lk);
                        }
                        cancel_items.push(
                            EndTaskRunItem::cancelled(
                                tid,
                                self.begun.retention_class_id,
                                AttemptEndedBy::StoppedByWorkflowCode,
                                stop_code,
                            )
                            .with_known_key_digest(None),
                        );
                        if let Some(&mseq) = by_tid.get(&tid) {
                            cancel_step_seqs.push(mseq);
                        }
                    } else if matches!(st, 3 | 5) {
                        running_tids.push(tid);
                        remaining_members += 1;
                    }
                }

                for &(hook_limit_id, hook_key) in &hook_pairs {
                    limit_ids.push(hook_limit_id);
                    limit_keys.push(hook_key);
                }
                if !limit_ids.is_empty() {
                    let _ = query_in(
                        &mut tx,
                        self.log,
                        &LOCK_LIMIT_KEYS_EXCL_ASC
                            .bind()
                            .value(&LOCK_NS_LIMIT_KEY)
                            .value(&limit_ids)
                            .value(&limit_keys)
                            .finish(),
                        deadline,
                    )
                    .await?;
                }

                if !cancel_items.is_empty() {
                    let batch_out = end_task_run_batch_in_tx(
                        &mut tx,
                        self.log,
                        Some(self.codec.as_ref()),
                        &cancel_items,
                        EndBatchOptions::default(),
                        deadline,
                    )
                    .await
                    .map_err(|err| {
                        DurableBodyError::Broker(BrokerError::HistoryReadContract(err.to_string()))
                    })?;

                    let mut applied_seqs: Vec<i32> = Vec::new();
                    for (tid, item_out) in &batch_out.results {
                        if matches!(
                            item_out,
                            crate::broker::terminalization::EndTaskRunItemOutcome::Applied { .. }
                                | crate::broker::terminalization::EndTaskRunItemOutcome::AlreadyApplied { .. }
                        ) {
                            if let Some(&mseq) = by_tid.get(tid) {
                                applied_seqs.push(mseq);
                            }
                        } else {
                            remaining_members += 1;
                        }
                    }

                    if !applied_seqs.is_empty() {
                        // Delete inbox kind=1 items just written by end_task_run_batch so
                        // we apply cancellation directly in this transaction.
                        let _ = execute_in(
                            &mut tx,
                            self.log,
                            &DELETE_INBOX_BY_STEPS
                                .bind()
                                .value(&self.begun.workflow_run_id)
                                .value(&applied_seqs)
                                .finish(),
                            deadline,
                        )
                        .await?;

                        for &mseq in &applied_seqs {
                            let rank = run.next_ended_rank;
                            run.next_ended_rank += 1;
                            run.open_steps = (run.open_steps - 1).max(0);
                            let upd = format!(
                                "UPDATE horsies.{} SET state = 7::smallint, ended_at = $4, ended_rank = $5 \
                                 WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                                   AND state = 3",
                                self.leaves.steps_leaf
                            );
                            execute_unnamed_in(
                                &mut tx,
                                self.log,
                                "durable_stop_steps_mark_task_cancelled",
                                &upd,
                                &[
                                    ParameterType::Uuid,
                                    ParameterType::Int4,
                                    ParameterType::Int2,
                                    ParameterType::Timestamptz,
                                    ParameterType::Int4,
                                ],
                                &[
                                    &self.begun.workflow_run_id,
                                    &mseq,
                                    &self.begun.retention_class_id,
                                    &db_now,
                                    &rank,
                                ],
                                deadline,
                            )
                            .await?;
                            newly_cancelled_members.push((mseq, db_now, rank));
                        }
                        let _hook_reports = stop_hooks
                            .start_for_ended_in(&mut tx, self.log, &applied_seqs, db_now, deadline)
                            .await?;
                    }
                }

                if !running_tids.is_empty() {
                    let _ = execute_in(
                        &mut tx,
                        self.log,
                        &MARK_RUNNING_TASKS_STOP_REQUESTED
                            .bind()
                            .value(&running_tids)
                            .value(&db_now)
                            .value(&AttemptEndedBy::StoppedByWorkflowCode.to_db_code())
                            .finish(),
                        deadline,
                    )
                    .await?;
                }
            }

            // Open child workflows: queue cancel cascades; each stays remaining until inbox kind=3 arrives.
            for &(_mseq, cid) in &open_child_members {
                cascades.push(ChildCascadeAction::Cancel {
                    child_run_id: cid,
                    policy: EndingTaskPolicy::IncludeRunning.to_db_code(),
                });
                remaining_members += 1;
            }

            if remaining_members == 0 {
                // Every target member is already ended or cancelled right now!
                let rank = run.next_ended_rank;
                run.next_ended_rank += 1;
                let ins_sql = format!(
                    "INSERT INTO horsies.{} ( \
                         workflow_run_id, started_at, ended_at, step_seq, ended_rank, segment, \
                         remaining_members, kind, state, retention_class_id, wait_member_step_seqs \
                     ) VALUES ( \
                         $1, $2, $2, $3, $4, $5, \
                         0, 15::smallint, 4::smallint, $6, $7 \
                     )",
                    self.leaves.steps_leaf
                );
                execute_unnamed_in(
                    &mut tx,
                    self.log,
                    "durable_insert_stop_steps_done",
                    &ins_sql,
                    &[
                        ParameterType::Uuid,
                        ParameterType::Timestamptz,
                        ParameterType::Int4,
                        ParameterType::Int4,
                        ParameterType::Int4,
                        ParameterType::Int2,
                        ParameterType::Int4Array,
                    ],
                    &[
                        &self.begun.workflow_run_id,
                        &db_now,
                        &step_seq,
                        &rank,
                        &self.cursor.segment(),
                        &self.begun.retention_class_id,
                        &member_seqs,
                    ],
                    deadline,
                )
                .await?;

                let upd_run_sql = format!(
                    "UPDATE horsies.{} SET open_steps = $3, next_ended_rank = $4 \
                     WHERE id = $1 AND retention_class_id = $2",
                    self.leaves.run_leaf
                );
                execute_unnamed_in(
                    &mut tx,
                    self.log,
                    "durable_stop_steps_update_run_done",
                    &upd_run_sql,
                    &[
                        ParameterType::Uuid,
                        ParameterType::Int2,
                        ParameterType::Int4,
                        ParameterType::Int4,
                    ],
                    &[
                        &self.begun.workflow_run_id,
                        &self.begun.retention_class_id,
                        &run.open_steps,
                        &run.next_ended_rank,
                    ],
                    deadline,
                )
                .await?;

                Ok((
                    RecordedStepRow {
                        step_seq,
                        kind: DurableStepKind::StopSteps,
                        state: DurableStepState::Succeeded,
                        segment: self.cursor.segment(),
                        task_run_id: None,
                        child_workflow_run_id: None,
                        input_digest: None,
                        due_at: None,
                        started_at: Some(db_now),
                        ended_at: Some(db_now),
                        ended_rank: Some(rank),
                        wait_member_step_seqs: Some(member_seqs.clone()),
                        remaining_members: Some(0),
                        inline_attempt_claimed_at: None,
                        inline_attempt_began_at: None,
                        inline_attempt_claim_generation: None,
                        metadata: None,
                    },
                    run.open_steps,
                    run.next_ended_rank,
                    true,
                ))
            } else {
                // One or more stopped members are still winding down: open wait kind=15!
                run.open_steps += 1;
                let ins_sql = format!(
                    "INSERT INTO horsies.{} ( \
                         workflow_run_id, started_at, step_seq, segment, \
                         remaining_members, kind, state, retention_class_id, wait_member_step_seqs \
                     ) VALUES ( \
                         $1, $2, $3, $4, \
                         $5, 15::smallint, 3::smallint, $6, $7 \
                     )",
                    self.leaves.steps_leaf
                );
                execute_unnamed_in(
                    &mut tx,
                    self.log,
                    "durable_insert_stop_steps_open",
                    &ins_sql,
                    &[
                        ParameterType::Uuid,
                        ParameterType::Timestamptz,
                        ParameterType::Int4,
                        ParameterType::Int4,
                        ParameterType::Int4,
                        ParameterType::Int2,
                        ParameterType::Int4Array,
                    ],
                    &[
                        &self.begun.workflow_run_id,
                        &db_now,
                        &step_seq,
                        &self.cursor.segment(),
                        &remaining_members,
                        &self.begun.retention_class_id,
                        &member_seqs,
                    ],
                    deadline,
                )
                .await?;

                let _ = execute_in(
                    &mut tx,
                    self.log,
                    &INSERT_OPEN_WAIT
                        .bind()
                        .value(&self.begun.workflow_run_id)
                        .value(&None::<DateTime<Utc>>)
                        .value(&step_seq)
                        .value(&15_i16)
                        .finish(),
                    deadline,
                )
                .await?;

                let upd_run_sql = format!(
                    "UPDATE horsies.{} SET open_steps = $3, next_ended_rank = $4 \
                     WHERE id = $1 AND retention_class_id = $2",
                    self.leaves.run_leaf
                );
                execute_unnamed_in(
                    &mut tx,
                    self.log,
                    "durable_stop_steps_update_run_open",
                    &upd_run_sql,
                    &[
                        ParameterType::Uuid,
                        ParameterType::Int2,
                        ParameterType::Int4,
                        ParameterType::Int4,
                    ],
                    &[
                        &self.begun.workflow_run_id,
                        &self.begun.retention_class_id,
                        &run.open_steps,
                        &run.next_ended_rank,
                    ],
                    deadline,
                )
                .await?;

                Ok((
                    RecordedStepRow {
                        step_seq,
                        kind: DurableStepKind::StopSteps,
                        state: DurableStepState::Started,
                        segment: self.cursor.segment(),
                        task_run_id: None,
                        child_workflow_run_id: None,
                        input_digest: None,
                        due_at: None,
                        started_at: Some(db_now),
                        ended_at: None,
                        ended_rank: None,
                        wait_member_step_seqs: Some(member_seqs.clone()),
                        remaining_members: Some(remaining_members),
                        inline_attempt_claimed_at: None,
                        inline_attempt_began_at: None,
                        inline_attempt_claim_generation: None,
                        metadata: None,
                    },
                    run.open_steps,
                    run.next_ended_rank,
                    false,
                ))
            }
        }
        .await;

        match result {
            Ok((step_row, new_open_steps, new_next_rank, finished_now)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                if !cascades.is_empty() {
                    deliver_child_cascades(
                        &mut conn,
                        self.log,
                        &self.leaves.run_leaf,
                        self.begun.retention_class_id,
                        &cascades,
                        deadline,
                    )
                    .await?;
                    self.emitted_notices = true;
                }
                for (mseq, ended_at, rank) in newly_cancelled_members {
                    self.cursor.update_step_state(
                        mseq,
                        DurableStepState::Cancelled,
                        Some(ended_at),
                        Some(rank),
                        None,
                    );
                }
                self.open_steps = new_open_steps;
                self.next_ended_rank = new_next_rank;
                self.cursor.register_persisted_step(step_row, None);
                if finished_now {
                    Ok(())
                } else {
                    let signal = DurableSuspendSignal {
                        step_seq,
                        wake_up_generation: self.begun.claim_generation,
                        reason: DurableSuspendReason::WaitingOnStopSteps,
                        next_due_at: None,
                    };
                    self.cursor.arm_suspend(signal.clone());
                    Err(DurableBodyError::Suspend(signal))
                }
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                Err(err)
            }
        }
    }

    /// Deterministically records an arbitrary side-effect-free value once
    /// (`kind = 9`, `RECORDED_VALUE_MAXIMUM` = 1 MiB) and replays the stored
    /// bytes verbatim on subsequent wake-ups without calling `compute`.
    pub async fn record<F>(
        &mut self,
        name: &str,
        compute: F,
    ) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: FnOnce() -> Vec<u8>,
    {
        let op = DurableReplayOp::Record {
            name: name.to_owned(),
        };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                let decoded = self
                    .cursor
                    .decode_outcome(
                        row.step_seq,
                        self.codec.as_ref(),
                        self.root_workflow_run_id,
                        CodecRole::RecordedValue,
                    )
                    .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
                return Ok(decoded.unwrap_or(DurableStepOutcome::Succeeded(Vec::new())));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let plain_bytes = compute();
        let max_recorded = RECORDED_VALUE_MAXIMUM.min(self.stored_value_limit);
        let meta = DurableStepMetadata::for_record(name, DurableRecordSubtype::UserRecord);
        self.persist_recorded_value(step_seq, meta, &plain_bytes, max_recorded)
            .await
    }

    /// Deterministically records a boolean feature/migration branch decision
    /// (`patch_id`) on first execution and replays the exact stored boolean on
    /// every subsequent wake-up so in-flight runs stay on their recorded branch
    /// while new runs adopt the new branch.
    pub async fn patch(
        &mut self,
        patch_id: &str,
        enabled_for_new_runs: bool,
    ) -> Result<bool, DurableBodyError> {
        let op = DurableReplayOp::Patch {
            patch_id: patch_id.to_owned(),
        };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                let decoded = self
                    .cursor
                    .decode_outcome(
                        row.step_seq,
                        self.codec.as_ref(),
                        self.root_workflow_run_id,
                        CodecRole::RecordedValue,
                    )
                    .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
                if let Some(DurableStepOutcome::Succeeded(bytes)) = decoded {
                    if let Some(val) = decode_patch_decision(&bytes) {
                        return Ok(val);
                    }
                }
                return Err(DurableBodyError::Quarantine(
                    QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedValue,
                        &format!(
                            "recorded patch {:?} at step {} is unreadable",
                            patch_id, row.step_seq
                        ),
                    ),
                ));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let plain = encode_patch_decision(enabled_for_new_runs);
        let meta = DurableStepMetadata::for_record(patch_id, DurableRecordSubtype::Patch);
        let _ = self
            .persist_recorded_value(step_seq, meta, &plain, RECORDED_VALUE_MAXIMUM)
            .await?;
        Ok(enabled_for_new_runs)
    }

    /// Deterministically records database wall-clock `horsies_now()` once and
    /// replays the exact stored timestamp on subsequent wake-ups.
    pub async fn now(&mut self) -> Result<DateTime<Utc>, DurableBodyError> {
        let op = DurableReplayOp::Now;
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                let decoded = self
                    .cursor
                    .decode_outcome(
                        row.step_seq,
                        self.codec.as_ref(),
                        self.root_workflow_run_id,
                        CodecRole::RecordedValue,
                    )
                    .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
                if let Some(DurableStepOutcome::Succeeded(bytes)) = decoded {
                    if let Some(ts) = decode_recorded_now(&bytes) {
                        return Ok(ts);
                    }
                }
                return Err(DurableBodyError::Quarantine(
                    QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedValue,
                        &format!("recorded now() at step {} is unreadable", row.step_seq),
                    ),
                ));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &READ_CLOCK_AND_STORED_LIMIT, deadline).await?;
        let rows = query_on(
            &mut conn,
            self.log,
            &READ_CLOCK_AND_STORED_LIMIT
                .bind()
                .value(&(DEFAULT_STORED_VALUE_LIMIT_BYTES as i64))
                .finish(),
            deadline,
        )
        .await?;
        let ts: DateTime<Utc> = rows
            .first()
            .map(|r| column(r, &READ_CLOCK_AND_STORED_LIMIT, "db_now"))
            .transpose()?
            .unwrap_or_else(Utc::now);
        drop(conn);

        let plain = encode_recorded_now(ts);
        let meta = DurableStepMetadata::for_record("now", DurableRecordSubtype::Now);
        let _ = self
            .persist_recorded_value(step_seq, meta, &plain, RECORDED_VALUE_MAXIMUM)
            .await?;
        Ok(ts)
    }

    /// Deterministically mints and records a UUIDv7 once and replays the exact
    /// stored UUID on subsequent wake-ups.
    pub async fn new_id(&mut self) -> Result<Uuid, DurableBodyError> {
        let op = DurableReplayOp::NewId;
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                let decoded = self
                    .cursor
                    .decode_outcome(
                        row.step_seq,
                        self.codec.as_ref(),
                        self.root_workflow_run_id,
                        CodecRole::RecordedValue,
                    )
                    .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
                if let Some(DurableStepOutcome::Succeeded(bytes)) = decoded {
                    if let Some(id) = decode_recorded_id(&bytes) {
                        return Ok(id);
                    }
                }
                return Err(DurableBodyError::Quarantine(
                    QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedValue,
                        &format!("recorded new_id() at step {} is unreadable", row.step_seq),
                    ),
                ));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let id = mint_task_id().map_err(|err| {
            DurableBodyError::Broker(BrokerError::HistoryReadContract(err.to_string()))
        })?;
        let plain = encode_recorded_id(id);
        let meta = DurableStepMetadata::for_record("new_id", DurableRecordSubtype::NewId);
        let _ = self
            .persist_recorded_value(step_seq, meta, &plain, RECORDED_VALUE_MAXIMUM)
            .await?;
        Ok(id)
    }

    /// Publishes a named value (`kind = 8`) into
    /// `horsies_workflow_run_published_values` and emits change notices,
    /// replaying cleanly on subsequent wake-ups.
    pub async fn publish(
        &mut self,
        name: &str,
        plain_value: &[u8],
    ) -> Result<DurablePublishOutcome, DurableBodyError> {
        let input_digest =
            compute_durable_input_digest(DurableStepKind::PublishedValue, name, plain_value);
        let op = DurableReplayOp::Publish {
            name: name.to_owned(),
            input_digest,
        };
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => {
                if row.state == DurableStepState::Failed {
                    return Ok(DurablePublishOutcome::ValueTooLarge {
                        step_seq: row.step_seq,
                        stored_bytes: plain_value.len(),
                        limit_bytes: self.stored_value_limit,
                    });
                }
                return Ok(DurablePublishOutcome::Published {
                    step_seq: row.step_seq,
                    value_name_id: 0,
                });
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };

        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;
            let rank = run.next_ended_rank;
            let write = DurablePublishWrite {
                workflow_run_id: self.begun.workflow_run_id,
                root_workflow_run_id: self.root_workflow_run_id,
                workflow_id: self.version_meta.workflow_id,
                retention_class_id: self.begun.retention_class_id,
                segment: self.cursor.segment(),
                step_seq,
                ended_rank: rank,
                name,
                plain_value,
                input_digest,
                stored_value_limit: self.stored_value_limit,
                steps_leaf: &self.leaves.steps_leaf,
                outcomes_leaf: &self.leaves.outcomes_leaf,
                published_leaf: &self.leaves.published_leaf,
                now: db_now,
                codec: self.codec.as_ref(),
            };
            let Some((pub_out, envelope, noticed)) =
                persist_durable_publish_in_tx(&mut tx, self.log, &write, deadline).await?
            else {
                return Err(DurableBodyError::InvalidCall(format!(
                    "published value name {:?} is not registered for workflow {:?}",
                    name, self.version_meta.workflow_name
                )));
            };
            let is_failed = matches!(pub_out, DurablePublishOutcome::ValueTooLarge { .. });
            let upd_sql = if is_failed {
                format!(
                    "UPDATE horsies.{} SET failed_steps = failed_steps + 1, next_ended_rank = next_ended_rank + 1 \
                     WHERE id = $1 AND retention_class_id = $2",
                    self.leaves.run_leaf
                )
            } else {
                format!(
                    "UPDATE horsies.{} SET next_ended_rank = next_ended_rank + 1 \
                     WHERE id = $1 AND retention_class_id = $2",
                    self.leaves.run_leaf
                )
            };
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_publish_update_run",
                &upd_sql,
                &[ParameterType::Uuid, ParameterType::Int2],
                &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
                deadline,
            )
            .await?;

            Ok((pub_out, envelope, noticed, db_now, rank, is_failed))
        }
        .await;

        match result {
            Ok((pub_out, envelope, noticed, db_now, rank, is_failed)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                if noticed {
                    self.note_owed_notices();
                }
                self.next_ended_rank += 1;
                if is_failed {
                    self.failed_steps += 1;
                }
                let step_row = RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::PublishedValue,
                    state: if is_failed {
                        DurableStepState::Failed
                    } else {
                        DurableStepState::Succeeded
                    },
                    segment: self.cursor.segment(),
                    task_run_id: None,
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(db_now),
                    ended_at: Some(db_now),
                    ended_rank: Some(rank),
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(DurableStepMetadata::for_target(name)),
                };
                let out_row = RecordedStepOutcomeRow {
                    step_seq,
                    outcome_kind: if is_failed { 2 } else { 1 },
                    error_code_id: None,
                    error_code: if is_failed {
                        Some(ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH.to_owned())
                    } else {
                        None
                    },
                    envelope: Some(envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(pub_out)
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                Err(err)
            }
        }
    }

    /// Executes an in-process durable inline step (`kind = 2`, `invocation = 2`)
    /// on first execution and replays its stored outcome verbatim on subsequent
    /// wake-ups without re-running `body`. `end_hooks` (0 to
    /// `HOOKS_PER_SUBJECT_MAXIMUM` targets) start when the step ends; a step
    /// whose row exists keeps the hooks of its first attempt.
    pub async fn inline_step<F, Fut>(
        &mut self,
        task_name: &str,
        plain_input: Vec<u8>,
        mut config: InlineStepConfig,
        end_hooks: &[HookTargetSpec],
        body: F,
    ) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: FnMut(Vec<u8>) -> Fut,
        Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
    {
        config.stored_value_limit = config.stored_value_limit.min(self.stored_value_limit);
        let input_digest =
            compute_durable_input_digest(DurableStepKind::InlineTask, task_name, &plain_input);
        let op = DurableReplayOp::InlineStep {
            task_name: task_name.to_owned(),
            input_digest,
        };
        let (step_seq, open_before_this_call) = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) if row.state.is_ended() => {
                let decoded = self
                    .cursor
                    .decode_outcome(
                        row.step_seq,
                        self.codec.as_ref(),
                        self.root_workflow_run_id,
                        CodecRole::Output,
                    )
                    .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
                return Ok(decoded.unwrap_or(DurableStepOutcome::Cancelled));
            }
            // A started step has a retry due (or a lost attempt that a
            // later wake-up recovered): its next attempt runs now, and its
            // end closes one of the run's open steps.
            ReplayDecision::Replayed(row) => (row.step_seq, StepAtCall::OpenBefore),
            ReplayDecision::NewStep { step_seq } => (step_seq, StepAtCall::New),
        };

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunInlineStep, end_hooks)
            .await?;
        let req = InlineStepRequest {
            workflow_run_id: self.begun.workflow_run_id,
            workflow_version_id: self.version_meta.workflow_version_id,
            root_workflow_run_id: self.root_workflow_run_id,
            retention_class_id: self.begun.retention_class_id,
            worker_id: self.begun.worker_id,
            claim_generation: self.begun.claim_generation,
            wake_up_claimed_at: self.wake_up_claimed_at,
            segment: self.cursor.segment(),
            step_seq,
            task_name: task_name.to_owned(),
            plain_input,
            input_digest,
            config,
            end_hooks,
        };

        let out = execute_inline_step(
            &self.pool,
            self.log,
            self.codec.as_ref(),
            &req,
            &self.phase,
            self.wake_up_deadline,
            &self.cancel,
            body,
        )
        .await?;

        match out {
            InlineStepOutcome::Succeeded {
                step_seq,
                task_run_id,
                plain_output,
                stored_envelope,
                ended_at,
                ended_rank,
            } => {
                self.close_open_step(open_before_this_call);
                self.next_ended_rank = ended_rank + 1;
                let step_row = RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::InlineTask,
                    state: DurableStepState::Succeeded,
                    segment: self.cursor.segment(),
                    task_run_id: Some(task_run_id),
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(ended_at),
                    ended_at: Some(ended_at),
                    ended_rank: Some(ended_rank),
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(DurableStepMetadata::for_target(task_name)),
                };
                let out_row = RecordedStepOutcomeRow {
                    step_seq,
                    outcome_kind: 1,
                    error_code_id: None,
                    error_code: None,
                    envelope: Some(stored_envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(DurableStepOutcome::Succeeded(plain_output))
            }
            InlineStepOutcome::Failed {
                step_seq,
                task_run_id,
                error_code,
                error_message,
                error_data,
                stored_envelope,
                ended_at,
                ended_rank,
                ..
            } => {
                self.close_open_step(open_before_this_call);
                self.failed_steps += 1;
                self.next_ended_rank = ended_rank + 1;
                let step_row = RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::InlineTask,
                    state: DurableStepState::Failed,
                    segment: self.cursor.segment(),
                    task_run_id: Some(task_run_id),
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(ended_at),
                    ended_at: Some(ended_at),
                    ended_rank: Some(ended_rank),
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(DurableStepMetadata::for_target(task_name)),
                };
                let out_row = RecordedStepOutcomeRow {
                    step_seq,
                    outcome_kind: 2,
                    error_code_id: None,
                    error_code: Some(error_code.clone()),
                    envelope: Some(stored_envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(DurableStepOutcome::Failed {
                    error_code,
                    error_message,
                    error_data,
                })
            }
            InlineStepOutcome::StoppedByWakeUpTimeLimit {
                step_seq,
                task_run_id,
                ended_at,
                ended_rank,
                stored_envelope,
                retry_scheduled,
            } => {
                if !retry_scheduled {
                    self.close_open_step(open_before_this_call);
                    self.failed_steps += 1;
                    if let Some(rank) = ended_rank {
                        self.next_ended_rank = rank + 1;
                    }
                    let step_row = RecordedStepRow {
                        step_seq,
                        kind: DurableStepKind::InlineTask,
                        state: DurableStepState::Failed,
                        segment: self.cursor.segment(),
                        task_run_id: Some(task_run_id),
                        child_workflow_run_id: None,
                        input_digest: Some(input_digest),
                        due_at: None,
                        started_at: Some(ended_at),
                        ended_at: Some(ended_at),
                        ended_rank,
                        wait_member_step_seqs: None,
                        remaining_members: None,
                        inline_attempt_claimed_at: None,
                        inline_attempt_began_at: None,
                        inline_attempt_claim_generation: None,
                        metadata: Some(DurableStepMetadata::for_target(task_name)),
                    };
                    let out_row = stored_envelope.map(|env| RecordedStepOutcomeRow {
                        step_seq,
                        outcome_kind: 2,
                        error_code_id: None,
                        error_code: Some(
                            BuiltInCode::InlineStepStoppedByWakeUpTimeLimit
                                .as_str()
                                .to_owned(),
                        ),
                        envelope: Some(env),
                        signal_seq: None,
                    });
                    self.cursor.register_persisted_step(step_row, out_row);
                }
                Err(DurableBodyError::WakeUpTimeLimit { step_seq })
            }
            InlineStepOutcome::RetryScheduled {
                step_seq,
                retry_due_at,
                ..
            } => {
                let signal = DurableSuspendSignal {
                    step_seq,
                    wake_up_generation: self.begun.claim_generation,
                    reason: DurableSuspendReason::WaitingOnInlineRetry,
                    next_due_at: Some(retry_due_at),
                };
                self.cursor.arm_suspend(signal.clone());
                Err(DurableBodyError::Suspend(signal))
            }
            InlineStepOutcome::LostClaim => Err(DurableBodyError::LostClaim),
            InlineStepOutcome::RunAbsent => Err(DurableBodyError::RunAbsent),
        }
    }

    /// Executes a transactional durable database step (`kind = 3`, `invocation = 3`)
    /// on the horsies database, replaying the persisted outcome verbatim on
    /// subsequent wake-ups without re-running user SQL.
    /// `end_hooks` (0 to `HOOKS_PER_SUBJECT_MAXIMUM` targets) start in the
    /// transaction that writes the step's end.
    pub async fn database_step<F>(
        &mut self,
        target: &DatabaseStepTarget,
        task_name: &str,
        plain_input: Vec<u8>,
        mut config: DatabaseStepConfig,
        end_hooks: &[HookTargetSpec],
        body: F,
    ) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: for<'a, 'tx> FnMut(
            DatabaseStepTx<'a, 'tx>,
        ) -> Pin<
            Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>,
        >,
    {
        config.stored_value_limit = config.stored_value_limit.min(self.stored_value_limit);
        let input_digest =
            compute_durable_input_digest(DurableStepKind::DatabaseTask, task_name, &plain_input);
        let op = DurableReplayOp::DatabaseStep {
            task_name: task_name.to_owned(),
            input_digest,
        };
        let (step_seq, open_before_this_call) = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) if row.state.is_ended() => {
                let decoded = self
                    .cursor
                    .decode_outcome(
                        row.step_seq,
                        self.codec.as_ref(),
                        self.root_workflow_run_id,
                        CodecRole::Output,
                    )
                    .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
                return Ok(decoded.unwrap_or(DurableStepOutcome::Cancelled));
            }
            // A started step has a retry due: its next attempt runs when due,
            // and its end closes one of the run's open steps.
            ReplayDecision::Replayed(row) => (row.step_seq, StepAtCall::OpenBefore),
            ReplayDecision::NewStep { step_seq } => (step_seq, StepAtCall::New),
        };

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunDatabaseStep, end_hooks)
            .await?;
        let req = DatabaseStepRequest {
            workflow_run_id: self.begun.workflow_run_id,
            workflow_version_id: self.version_meta.workflow_version_id,
            root_workflow_run_id: self.root_workflow_run_id,
            retention_class_id: self.begun.retention_class_id,
            worker_id: self.begun.worker_id,
            claim_generation: self.begun.claim_generation,
            wake_up_claimed_at: self.wake_up_claimed_at,
            segment: self.cursor.segment(),
            step_seq,
            task_name: task_name.to_owned(),
            plain_input,
            input_digest,
            config,
            end_hooks,
        };

        let call = DatabaseStepCall {
            target,
            log: self.log,
            codec: self.codec.as_ref(),
            req: &req,
            phase: &self.phase,
            wake_up_deadline: self.wake_up_deadline,
            cancel: &self.cancel,
        };
        let out = execute_database_step(&call, body).await?;

        match out {
            DatabaseStepOutcome::Succeeded {
                step_seq,
                task_run_id,
                plain_output,
                stored_envelope,
                ended_at,
                ended_rank,
                ..
            } => {
                self.close_open_step(open_before_this_call);
                self.next_ended_rank = ended_rank + 1;
                let step_row = RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::DatabaseTask,
                    state: DurableStepState::Succeeded,
                    segment: self.cursor.segment(),
                    task_run_id: Some(task_run_id),
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(ended_at),
                    ended_at: Some(ended_at),
                    ended_rank: Some(ended_rank),
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(DurableStepMetadata::for_target(task_name)),
                };
                let out_row = RecordedStepOutcomeRow {
                    step_seq,
                    outcome_kind: 1,
                    error_code_id: None,
                    error_code: None,
                    envelope: Some(stored_envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(DurableStepOutcome::Succeeded(plain_output))
            }
            DatabaseStepOutcome::Failed {
                step_seq,
                task_run_id,
                error_code,
                error_message,
                error_data,
                stored_envelope,
                ended_at,
                ended_rank,
                ..
            } => {
                self.close_open_step(open_before_this_call);
                self.failed_steps += 1;
                self.next_ended_rank = ended_rank + 1;
                let step_row = RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::DatabaseTask,
                    state: DurableStepState::Failed,
                    segment: self.cursor.segment(),
                    task_run_id: Some(task_run_id),
                    child_workflow_run_id: None,
                    input_digest: Some(input_digest),
                    due_at: None,
                    started_at: Some(ended_at),
                    ended_at: Some(ended_at),
                    ended_rank: Some(ended_rank),
                    wait_member_step_seqs: None,
                    remaining_members: None,
                    inline_attempt_claimed_at: None,
                    inline_attempt_began_at: None,
                    inline_attempt_claim_generation: None,
                    metadata: Some(DurableStepMetadata::for_target(task_name)),
                };
                let out_row = RecordedStepOutcomeRow {
                    step_seq,
                    outcome_kind: 2,
                    error_code_id: None,
                    error_code: Some(error_code.clone()),
                    envelope: Some(stored_envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(DurableStepOutcome::Failed {
                    error_code,
                    error_message,
                    error_data,
                })
            }
            DatabaseStepOutcome::WakeUpTimeLimit { step_seq, .. } => {
                Err(DurableBodyError::WakeUpTimeLimit { step_seq })
            }
            DatabaseStepOutcome::RetryScheduled {
                step_seq,
                retry_due_at,
                ..
            } => {
                let signal = DurableSuspendSignal {
                    step_seq,
                    wake_up_generation: self.begun.claim_generation,
                    reason: DurableSuspendReason::WaitingOnDatabaseStepRetry,
                    next_due_at: Some(retry_due_at),
                };
                self.cursor.arm_suspend(signal.clone());
                Err(DurableBodyError::Suspend(signal))
            }
            DatabaseStepOutcome::LostClaim => Err(DurableBodyError::LostClaim),
            DatabaseStepOutcome::RunAbsent => Err(DurableBodyError::RunAbsent),
        }
    }

    /// Validates pre-conditions for transitioning to a new segment:
    /// - Refuses with [`NewSegmentError::NewSegmentWithOpenSteps`] if any step,
    ///   child, or open wait remains open in the active segment.
    /// - Validates carried state size against `stored_value_limit`.
    /// - Returns `Ok(DurableBodyResult::NewSegment { carry_bytes, target_version })`
    ///   for the wake-up driver to commit atomically after body exit.
    pub fn new_segment(
        &self,
        carry_bytes: Vec<u8>,
        target_version: Option<i16>,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        if let Err(mismatch) = self.cursor.guard_not_suspended() {
            return Err(DurableBodyError::Quarantine(mismatch.detail));
        }
        let open_in_cursor = self.cursor.steps().filter(|s| !s.state.is_ended()).count();
        let total_open = self
            .open_steps
            .max(i32::try_from(open_in_cursor).unwrap_or(i32::MAX));
        if total_open > 0 {
            return Err(DurableBodyError::NewSegment(
                NewSegmentError::NewSegmentWithOpenSteps {
                    open_steps: total_open,
                },
            ));
        }
        match encode_stored_bytes(
            Some(self.codec.as_ref()),
            &carry_bytes,
            &CodecContext {
                root: self.root_workflow_run_id,
                role: CodecRole::Input,
            },
            Some(self.stored_value_limit),
        ) {
            Ok(_) => Ok(DurableBodyResult::NewSegment {
                carry_bytes,
                target_version,
            }),
            Err(ValueCodecError::StoredSizeExceeded {
                actual: stored_bytes,
                limit: limit_bytes,
                ..
            }) => Err(DurableBodyError::NewSegment(
                NewSegmentError::CarryValueTooLarge {
                    stored_bytes,
                    limit_bytes,
                },
            )),
            Err(err) => Err(DurableBodyError::NewSegment(NewSegmentError::Codec(err))),
        }
    }

    // --- internal context helpers ---

    pub(super) async fn advance_cursor(
        &mut self,
        op: &DurableReplayOp,
    ) -> Result<ReplayDecision, DurableBodyError> {
        let advanced = self.cursor.advance(op);
        match self.version_move {
            MoveReplay::Replaying(pair) => self.advance_move_replay(advanced, pair).await,
            MoveReplay::OwnVersion | MoveReplay::Moved => {
                advanced.map_err(|mismatch| self.replay_mismatch_error(mismatch))
            }
        }
    }

    /// The body error of a replay mismatch: the quarantine with its detail.
    pub(super) fn replay_mismatch_error(&self, mismatch: ReplayMismatch) -> DurableBodyError {
        DurableBodyError::Quarantine(mismatch.detail)
    }

    pub(super) async fn lock_and_fence_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        let Some(run) = load_durable_run_row_in(
            tx,
            self.log,
            &self.leaves.run_leaf,
            self.begun.workflow_run_id,
            self.begun.retention_class_id,
            true,
            deadline,
        )
        .await?
        else {
            return Err(DurableBodyError::RunAbsent);
        };
        let _ = query_in(
            tx,
            self.log,
            &LOCK_WORKFLOW_RUN_EXCL
                .bind()
                .value(&LOCK_NS_WORKFLOW_RUN)
                .value(&self.begun.workflow_run_id)
                .finish(),
            deadline,
        )
        .await?;
        if run.wake_up_state != 2
            || run.wake_up_worker_id != Some(self.begun.worker_id)
            || run.wake_up_generation != Some(self.begun.claim_generation)
            || run.state != 1
        {
            return Err(DurableBodyError::LostClaim);
        }
        Ok(run)
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_failed_step_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        kind: DurableStepKind,
        task_run_id: Option<Uuid>,
        child_workflow_run_id: Option<Uuid>,
        input_digest: Option<Uuid>,
        now: DateTime<Utc>,
        ended_rank: i32,
        meta_bytes: &[u8],
        error_code_id: i32,
        envelope: &[u8],
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        let ins_step_sql = format!(
            "INSERT INTO horsies.{} ( \
                 workflow_run_id, task_run_id, child_workflow_run_id, input_digest, \
                 started_at, ended_at, step_seq, ended_rank, segment, \
                 kind, state, retention_class_id, static_input \
             ) VALUES ( \
                 $1, $2, $3, $4, \
                 $5, $5, $6, $7, $8, \
                 $9, 5::smallint, $10, $11 \
             )",
            self.leaves.steps_leaf
        );
        execute_unnamed_in(
            tx,
            self.log,
            "durable_insert_failed_step",
            &ins_step_sql,
            &[
                ParameterType::Uuid,
                ParameterType::Uuid,
                ParameterType::Uuid,
                ParameterType::Uuid,
                ParameterType::Timestamptz,
                ParameterType::Int4,
                ParameterType::Int4,
                ParameterType::Int4,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Bytea,
            ],
            &[
                &self.begun.workflow_run_id,
                &task_run_id,
                &child_workflow_run_id,
                &input_digest,
                &now,
                &step_seq,
                &ended_rank,
                &self.cursor.segment(),
                &kind.to_db_code(),
                &self.begun.retention_class_id,
                &meta_bytes,
            ],
            deadline,
        )
        .await?;

        let ins_out_sql = format!(
            "INSERT INTO horsies.{} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, \
                 error_code_id, outcome_kind, retention_class_id, envelope \
             ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6)",
            self.leaves.outcomes_leaf
        );
        execute_unnamed_in(
            tx,
            self.log,
            "durable_insert_failed_step_outcome",
            &ins_out_sql,
            &[
                ParameterType::Uuid,
                ParameterType::Timestamptz,
                ParameterType::Int4,
                ParameterType::Int4,
                ParameterType::Int2,
                ParameterType::Bytea,
            ],
            &[
                &self.begun.workflow_run_id,
                &now,
                &step_seq,
                &error_code_id,
                &self.begun.retention_class_id,
                &envelope,
            ],
            deadline,
        )
        .await?;

        let upd_run_sql = format!(
            "UPDATE horsies.{} SET failed_steps = failed_steps + 1, next_ended_rank = next_ended_rank + 1 \
             WHERE id = $1 AND retention_class_id = $2",
            self.leaves.run_leaf
        );
        execute_unnamed_in(
            tx,
            self.log,
            "durable_failed_step_update_run",
            &upd_run_sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
            deadline,
        )
        .await?;
        Ok(())
    }

    async fn persist_recorded_value(
        &mut self,
        step_seq: i32,
        meta: DurableStepMetadata,
        plain_bytes: &[u8],
        max_bytes: usize,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let meta_bytes = meta.encode();
        let encoded_res = encode_stored_bytes(
            Some(self.codec.as_ref()),
            plain_bytes,
            &CodecContext {
                root: self.root_workflow_run_id,
                role: CodecRole::RecordedValue,
            },
            Some(max_bytes),
        );

        let _phase = self.phase.enter(WakeUpPhase::HorsiesDbCall);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_limit_in(&mut tx, self.log, deadline).await?;
            let rank = run.next_ended_rank;

            match encoded_res {
                Ok(stored_bytes) => {
                    let ins_step_sql = format!(
                        "INSERT INTO horsies.{} ( \
                             workflow_run_id, started_at, ended_at, step_seq, ended_rank, segment, \
                             kind, state, retention_class_id, static_input \
                         ) VALUES ( \
                             $1, $2, $2, $3, $4, $5, \
                             9::smallint, 4::smallint, $6, $7 \
                         )",
                        self.leaves.steps_leaf
                    );
                    execute_unnamed_in(
                        &mut tx,
                        self.log,
                        "durable_insert_recorded_value_step",
                        &ins_step_sql,
                        &[
                            ParameterType::Uuid,
                            ParameterType::Timestamptz,
                            ParameterType::Int4,
                            ParameterType::Int4,
                            ParameterType::Int4,
                            ParameterType::Int2,
                            ParameterType::Bytea,
                        ],
                        &[
                            &self.begun.workflow_run_id,
                            &db_now,
                            &step_seq,
                            &rank,
                            &self.cursor.segment(),
                            &self.begun.retention_class_id,
                            &meta_bytes,
                        ],
                        deadline,
                    )
                    .await?;

                    let ins_out_sql = format!(
                        "INSERT INTO horsies.{} ( \
                             workflow_run_id, recorded_at, signal_seq, step_seq, \
                             error_code_id, outcome_kind, retention_class_id, envelope \
                         ) VALUES ($1, $2, NULL, $3, NULL, 1::smallint, $4, $5)",
                        self.leaves.outcomes_leaf
                    );
                    execute_unnamed_in(
                        &mut tx,
                        self.log,
                        "durable_insert_recorded_value_outcome",
                        &ins_out_sql,
                        &[
                            ParameterType::Uuid,
                            ParameterType::Timestamptz,
                            ParameterType::Int4,
                            ParameterType::Int2,
                            ParameterType::Bytea,
                        ],
                        &[
                            &self.begun.workflow_run_id,
                            &db_now,
                            &step_seq,
                            &self.begun.retention_class_id,
                            &stored_bytes,
                        ],
                        deadline,
                    )
                    .await?;

                    let upd_run_sql = format!(
                        "UPDATE horsies.{} SET next_ended_rank = next_ended_rank + 1 \
                         WHERE id = $1 AND retention_class_id = $2",
                        self.leaves.run_leaf
                    );
                    execute_unnamed_in(
                        &mut tx,
                        self.log,
                        "durable_recorded_value_bump_rank",
                        &upd_run_sql,
                        &[ParameterType::Uuid, ParameterType::Int2],
                        &[&self.begun.workflow_run_id, &self.begun.retention_class_id],
                        deadline,
                    )
                    .await?;

                    Ok((
                        RecordedStepRow {
                            step_seq,
                            kind: DurableStepKind::RecordedValue,
                            state: DurableStepState::Succeeded,
                            segment: self.cursor.segment(),
                            task_run_id: None,
                            child_workflow_run_id: None,
                            input_digest: None,
                            due_at: None,
                            started_at: Some(db_now),
                            ended_at: Some(db_now),
                            ended_rank: Some(rank),
                            wait_member_step_seqs: None,
                            remaining_members: None,
                            inline_attempt_claimed_at: None,
                            inline_attempt_began_at: None,
                            inline_attempt_claim_generation: None,
                            metadata: Some(meta),
                        },
                        RecordedStepOutcomeRow {
                            step_seq,
                            outcome_kind: 1,
                            error_code_id: None,
                            error_code: None,
                            envelope: Some(stored_bytes),
                            signal_seq: None,
                        },
                        DurableStepOutcome::Succeeded(plain_bytes.to_vec()),
                        false,
                    ))
                }
                Err(
                    ValueCodecError::RecordedValueTooLarge {
                        actual: stored_bytes,
                        limit: limit_bytes,
                    }
                    | ValueCodecError::StoredSizeExceeded {
                        actual: stored_bytes,
                        limit: limit_bytes,
                        ..
                    },
                ) => {
                    let code = ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD;
                    let err_id = lookup_error_code_id_in(&mut tx, self.log, code, deadline).await?;
                    let msg = format!(
                        "recorded value {:?} size {} exceeds limit {}",
                        meta.target_name, stored_bytes, limit_bytes
                    );
                    let env = encode_step_error_envelope(code, Some(&msg), None);
                    self.insert_failed_step_in_tx(
                        &mut tx,
                        step_seq,
                        DurableStepKind::RecordedValue,
                        None,
                        None,
                        None,
                        db_now,
                        rank,
                        &meta_bytes,
                        err_id,
                        &env,
                        deadline,
                    )
                    .await?;
                    Ok((
                        RecordedStepRow {
                            step_seq,
                            kind: DurableStepKind::RecordedValue,
                            state: DurableStepState::Failed,
                            segment: self.cursor.segment(),
                            task_run_id: None,
                            child_workflow_run_id: None,
                            input_digest: None,
                            due_at: None,
                            started_at: Some(db_now),
                            ended_at: Some(db_now),
                            ended_rank: Some(rank),
                            wait_member_step_seqs: None,
                            remaining_members: None,
                            inline_attempt_claimed_at: None,
                            inline_attempt_began_at: None,
                            inline_attempt_claim_generation: None,
                            metadata: Some(meta),
                        },
                        RecordedStepOutcomeRow {
                            step_seq,
                            outcome_kind: 2,
                            error_code_id: Some(err_id),
                            error_code: Some(code.to_owned()),
                            envelope: Some(env),
                            signal_seq: None,
                        },
                        DurableStepOutcome::Failed {
                            error_code: code.to_owned(),
                            error_message: Some(msg),
                            error_data: None,
                        },
                        true,
                    ))
                }
                Err(err) => Err(DurableBodyError::Quarantine(
                    QuarantineDetail::record_unreadable(
                        UnreadableRecord::ValueToStore,
                        &format!("failed to encode recorded value: {err}"),
                    ),
                )),
            }
        }
        .await;

        match result {
            Ok((step_row, out_row, outcome, is_failed)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                self.next_ended_rank += 1;
                if is_failed {
                    self.failed_steps += 1;
                }
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(outcome)
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                Err(err)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Top-level durable function wake-up driver
// ---------------------------------------------------------------------------

/// Drives one begun wake-up turn for a durable function workflow (`form = 2`).
///
/// Phases:
/// 1. Loads the active segment (`step_seq > segment_first_seq`), reconciles
///    incoming inbox items (`kind = 1` step task ended, `kind = 3` child ended,
///    `kind = 4` commands), resolves due timers (`kind = 5`), updates open
///    `stop_steps` (`kind = 15`), and recovers any lost inline step attempts
///    (`ended_by = 2`).
/// 2. If the run is `ENDING` (`state = 4`), drains open steps/children
///    (cancelling `Cancel` children and releasing `KeepRunning` children) and
///    calls `horsies_end_workflow_run` once `open_steps == 0`.
/// 3. Otherwise constructs [`DurableContext`] and invokes `body(&mut ctx)`,
///    enforcing `DURABLE_SUSPEND_SWALLOWED`, `JOURNAL_MISMATCH`,
///    `STEP_INPUT_CHANGED`, `SEGMENT_FULL`, `new_segment`, completion/failure,
///    and clean wake-up release.
pub(crate) async fn run_durable_wake_up<F>(
    pool: Arc<CorePool>,
    log: StatementLog,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    body: F,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: for<'a> FnOnce(
        &'a mut DurableContext,
    ) -> Pin<
        Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>,
    >,
{
    let turn_started = Instant::now();
    let wake_up_deadline = turn_started + options.wake_up_time_limit;
    let deadline = pool.worker_parent_work_deadline();

    let mut conn = checkout_batch(&pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[begun.retention_class_id], deadline).await?;
    let Some(&class_meta) = classes.get(&begun.retention_class_id) else {
        return Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::RunAbsent,
            loaded_segment_steps: 0,
            segment: 1,
            segment_first_seq: 0,
        });
    };

    let leaves = LeafNames {
        run_leaf: retention_leaf_name(
            "horsies_workflow_runs",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        steps_leaf: retention_leaf_name(
            "horsies_workflow_run_steps",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        outcomes_leaf: retention_leaf_name(
            "horsies_workflow_run_step_outcomes",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        published_leaf: retention_leaf_name(
            "horsies_workflow_run_published_values",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        events_leaf: retention_leaf_name(
            "horsies_workflow_run_events",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        wake_ups_leaf: retention_leaf_name(
            "horsies_workflow_run_wake_ups",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        signals_leaf: retention_leaf_name(
            "horsies_workflow_run_signals",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
        replies_leaf: retention_leaf_name(
            "horsies_workflow_run_signal_replies",
            begun.workflow_run_id,
            begun.retention_class_id,
            class_meta,
        )?,
    };
    let task_runs_leaf = retention_leaf_name(
        "horsies_task_runs",
        begun.workflow_run_id,
        begun.retention_class_id,
        class_meta,
    )?;
    let sup_leaf = retention_leaf_name(
        "horsies_task_run_superseded_attempts",
        begun.workflow_run_id,
        begun.retention_class_id,
        class_meta,
    )?;

    // Read wake_up_claimed_at from horsies_wake_up_queue (for inline/DB step attempt rows).
    let q_rows = query_on(
        &mut conn,
        log,
        &READ_WAKE_UP_CLAIMED_AT
            .bind()
            .value(&begun.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let wake_up_claimed_at: DateTime<Utc> = q_rows
        .first()
        .and_then(|r| {
            column::<Option<DateTime<Utc>>>(r, &READ_WAKE_UP_CLAIMED_AT, "claimed_at")
                .ok()
                .flatten()
        })
        .unwrap_or(begun.began_at);

    // Phase 1: atomic reconciliation of inbox, due timers, stop_steps, and lost inline attempts.
    let phase1 = {
        let _db_phase = options.phase.enter(WakeUpPhase::HorsiesDbCall);
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        match phase1_reconcile_in_tx(
            &mut tx,
            log,
            &leaves,
            &task_runs_leaf,
            &sup_leaf,
            begun,
            options.codec.as_ref(),
            deadline,
        )
        .await
        {
            Ok(p1) => {
                if let Err(err) = start_phase1_step_hooks_in(&mut tx, log, &p1, deadline).await {
                    let _ = roll_back(tx, deadline).await;
                    return Err(err);
                }
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                p1
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(err);
            }
        }
    };

    let Phase1Output {
        run,
        version_meta,
        stored_value_limit,
        steps,
        outcomes,
        child_cascades,
        emitted_notices,
        quarantine_defect,
        phase1_steps_recorded,
        step_hooks: _,
        open_with_work: _,
    } = match phase1 {
        Phase1Result::Ready(out) => *out,
        Phase1Result::LostClaim => {
            return Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::LostClaim,
                loaded_segment_steps: 0,
                segment: 1,
                segment_first_seq: 0,
            });
        }
        Phase1Result::RunAbsent => {
            return Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::RunAbsent,
                loaded_segment_steps: 0,
                segment: 1,
                segment_first_seq: 0,
            });
        }
    };

    // Every count of this turn is the count of the whole wake-up.
    let phase1_steps_recorded = options
        .steps_recorded_before
        .saturating_add(phase1_steps_recorded);

    if !child_cascades.is_empty() {
        deliver_child_cascades(
            &mut conn,
            log,
            &leaves.run_leaf,
            begun.retention_class_id,
            &child_cascades,
            deadline,
        )
        .await?;
    }
    let origin = run.run_origin();
    let root_origin = match run.root_workflow_run_id == run.id {
        true => origin.clone(),
        false => {
            let root = (run.root_workflow_run_id, begun.retention_class_id);
            load_root_origin_on(&mut conn, log, &leaves.run_leaf, root, deadline).await?
        }
    };
    drop(conn);

    if emitted_notices {
        if let Some(open_pools) = &options.notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    let loaded_segment_steps = steps.len();
    let end_window_ends_at = run.end_window_ends_at;
    let open_wait_due = steps
        .iter()
        .filter(|step| !step.state.is_ended())
        .filter_map(|step| step.due_at)
        .min();
    let active_segment = run.segment;
    let active_segment_first_seq = run.segment_first_seq;

    // Quarantine immediately if Phase 1 detected an unrecorded older wake-up defect (code 15).
    if let Some(detail) = quarantine_defect {
        quarantine_durable_run(
            &pool,
            log,
            begun,
            &detail,
            phase1_steps_recorded,
            options.notice_pump.as_ref(),
        )
        .await?;
        return Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::Quarantined {
                reason: detail.reason(),
                steps_recorded: phase1_steps_recorded,
            },
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        });
    }

    // If run is Paused (state 2), suspend cleanly without running body.
    if run.state == 2 {
        let _ = suspend_wake_up(
            &pool,
            log,
            &SuspendWakeUpRequest {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
                worker_id: begun.worker_id,
                claim_generation: begun.claim_generation,
                steps_recorded: phase1_steps_recorded,
                next_due_at: earliest_due(open_wait_due, end_window_ends_at),
                next_route_id: None,
            },
        )
        .await?;
        return Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::Suspend {
                steps_recorded: phase1_steps_recorded,
                next_due_at: earliest_due(open_wait_due, end_window_ends_at),
            },
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        });
    }

    // If run is ENDING (state 4), drain open steps & children, and finish if open_steps == 0.
    if run.state == 4 {
        let outcome = drive_ending_drain(
            &pool,
            log,
            &leaves,
            begun,
            &run,
            &steps,
            options.codec.as_ref(),
            phase1_steps_recorded,
            options.notice_pump.as_ref(),
        )
        .await?;
        return Ok(DurableWakeUpReport {
            outcome,
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        });
    }

    // Decode active-segment input bytes through ValueCodec.
    let decoded_input = match durable_run_input(&pool, log, &run, options.codec.as_ref()).await? {
        Ok(bytes) => bytes,
        Err(err) => {
            let detail = QuarantineDetail::record_unreadable(
                UnreadableRecord::RunInput,
                &format!("failed to decode durable run input: {err}"),
            );
            let reason = detail.reason();
            quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                phase1_steps_recorded,
                options.notice_pump.as_ref(),
            )
            .await?;
            return Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Quarantined {
                    reason,
                    steps_recorded: phase1_steps_recorded,
                },
                loaded_segment_steps,
                segment: active_segment,
                segment_first_seq: active_segment_first_seq,
            });
        }
    };

    let max_cap = options
        .max_steps_per_segment
        .clamp(1, MAX_STEPS_PER_SEGMENT_MAXIMUM as i32);
    let cursor = ReplayCursor::new(
        run.segment,
        run.segment_first_seq,
        Some(max_cap),
        steps,
        outcomes,
    );

    let mut ctx = DurableContext {
        pool: Arc::clone(&pool),
        log,
        codec: Arc::clone(&options.codec),
        leaves: leaves.clone(),
        begun: begun.clone(),
        wake_up_claimed_at,
        version_meta,
        root_workflow_run_id: run.root_workflow_run_id,
        depth: run.depth,
        stored_value_limit,
        decoded_input,
        cursor,
        open_steps: run.open_steps,
        failed_steps: run.failed_steps,
        next_ended_rank: run.next_ended_rank,
        phase: options.phase.clone(),
        wake_up_deadline,
        cancel: options.cancel.clone(),
        notice_pump: options.notice_pump.clone(),
        emitted_notices: false,
        pending_child_cascades: Vec::new(),
        hook_targets: Arc::clone(&options.hook_targets),
        version_move: MoveReplay::of_begun(begun),
        origin,
        root_origin,
    };

    // Phase 2: execute user durable function body over the deterministic replay cursor.
    let body_res = {
        let _user_phase = options.phase.enter(WakeUpPhase::ReplayOrUserCode);
        CaughtBody::new(body(&mut ctx)).await
    };
    // A wake-up that replays a pending version settles the move first.
    let body_res = settle_move_replay(&mut ctx, body_res).await;

    let total_steps_recorded =
        phase1_steps_recorded.saturating_add(ctx.cursor.new_steps_recorded());
    if ctx.emitted_notices {
        if let Some(open_pools) = &options.notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    // Phase 3: settle the wake-up turn based on body result.
    match body_res {
        Err(DurableBodyError::Suspend(sig)) => Ok(DurableWakeUpReport {
            outcome: suspend_or_linger(
                &pool,
                log,
                &leaves.steps_leaf,
                begun,
                options.linger,
                &sig,
                SuspendFacts {
                    steps_recorded: total_steps_recorded,
                    next_due_at: earliest_due(sig.next_due_at, end_window_ends_at),
                },
            )
            .await?,
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        }),
        Err(DurableBodyError::Quarantine(detail)) => {
            quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                options.notice_pump.as_ref(),
            )
            .await?;
            Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Quarantined {
                    reason: detail.reason(),
                    steps_recorded: total_steps_recorded,
                },
                loaded_segment_steps,
                segment: active_segment,
                segment_first_seq: active_segment_first_seq,
            })
        }
        Err(DurableBodyError::WakeUpTimeLimit { .. }) => Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::WakeUpTimeLimit {
                steps_recorded: total_steps_recorded,
            },
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        }),
        Err(DurableBodyError::CallDeferred { .. }) => {
            // Nothing of the call is recorded: the wake-up yields, and the
            // next wake-up replays to the call and makes it again.
            let _ = yield_wake_up(
                &pool,
                log,
                &YieldWakeUpRequest {
                    workflow_run_id: begun.workflow_run_id,
                    retention_class_id: begun.retention_class_id,
                    worker_id: begun.worker_id,
                    claim_generation: begun.claim_generation,
                    steps_recorded: total_steps_recorded,
                    next_route_id: None,
                },
            )
            .await?;
            Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Yield {
                    steps_recorded: total_steps_recorded,
                },
                loaded_segment_steps,
                segment: active_segment,
                segment_first_seq: active_segment_first_seq,
            })
        }
        Err(DurableBodyError::LostClaim) => Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::LostClaim,
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        }),
        Err(DurableBodyError::VersionMoveRefused(difference)) => Ok(DurableWakeUpReport {
            outcome: end_wake_up_of_unsettled_move(
                &ctx,
                UnsettledMove::Refused(difference),
                total_steps_recorded,
            )
            .await?,
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        }),
        Err(DurableBodyError::VersionMoveSuperseded) => Ok(DurableWakeUpReport {
            outcome: end_wake_up_of_unsettled_move(
                &ctx,
                UnsettledMove::Superseded,
                total_steps_recorded,
            )
            .await?,
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        }),
        Err(DurableBodyError::RunAbsent) => Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::RunAbsent,
            loaded_segment_steps,
            segment: active_segment,
            segment_first_seq: active_segment_first_seq,
        }),
        Err(DurableBodyError::Broker(err)) => Err(err),
        Err(DurableBodyError::NewSegment(err)) => {
            // Uncaught new_segment error (e.g. NewSegmentWithOpenSteps) -> WorkflowCodeRaised.
            let detail = QuarantineDetail::code_raised(
                CodePlace::DurableFunctionBody,
                &format!("uncaught new_segment error: {err}"),
            );
            let reason = detail.reason();
            quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                options.notice_pump.as_ref(),
            )
            .await?;
            Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Quarantined {
                    reason,
                    steps_recorded: total_steps_recorded,
                },
                loaded_segment_steps,
                segment: active_segment,
                segment_first_seq: active_segment_first_seq,
            })
        }
        Err(DurableBodyError::InvalidCall(msg)) => {
            let detail = QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, &msg);
            let reason = detail.reason();
            quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                options.notice_pump.as_ref(),
            )
            .await?;
            Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Quarantined {
                    reason,
                    steps_recorded: total_steps_recorded,
                },
                loaded_segment_steps,
                segment: active_segment,
                segment_first_seq: active_segment_first_seq,
            })
        }
        Err(DurableBodyError::WorkflowFailed {
            error_code,
            error_message,
            error_data,
        }) => {
            // Check for swallowed suspend or unconsumed steps BEFORE failing the run!
            if let Err(mismatch) = ctx.cursor.verify_body_return_complete() {
                quarantine_durable_run(
                    &pool,
                    log,
                    begun,
                    &mismatch.detail,
                    total_steps_recorded,
                    options.notice_pump.as_ref(),
                )
                .await?;
                return Ok(DurableWakeUpReport {
                    outcome: DurableTurnOutcome::Quarantined {
                        reason: mismatch.reason(),
                        steps_recorded: total_steps_recorded,
                    },
                    loaded_segment_steps,
                    segment: active_segment,
                    segment_first_seq: active_segment_first_seq,
                });
            }
            let outcome = settle_durable_terminal_return(
                &pool,
                log,
                &leaves,
                begun,
                &ctx,
                8,
                None,
                Some(DeclaredEndError {
                    code: &error_code,
                    message: error_message.as_deref(),
                    data_plain: error_data.as_deref(),
                }),
                total_steps_recorded,
                options.notice_pump.as_ref(),
            )
            .await?;
            Ok(DurableWakeUpReport {
                outcome,
                loaded_segment_steps,
                segment: active_segment,
                segment_first_seq: active_segment_first_seq,
            })
        }
        Ok(body_val) => {
            // CRITICAL: Check for swallowed suspend signal (user caught Suspend and returned Ok)
            // OR early return with unconsumed recorded steps!
            if let Err(mismatch) = ctx.cursor.verify_body_return_complete() {
                quarantine_durable_run(
                    &pool,
                    log,
                    begun,
                    &mismatch.detail,
                    total_steps_recorded,
                    options.notice_pump.as_ref(),
                )
                .await?;
                return Ok(DurableWakeUpReport {
                    outcome: DurableTurnOutcome::Quarantined {
                        reason: mismatch.reason(),
                        steps_recorded: total_steps_recorded,
                    },
                    loaded_segment_steps,
                    segment: active_segment,
                    segment_first_seq: active_segment_first_seq,
                });
            }

            match body_val {
                DurableBodyResult::Completed(plain_output) => {
                    let outcome = settle_durable_terminal_return(
                        &pool,
                        log,
                        &leaves,
                        begun,
                        &ctx,
                        7,
                        Some(&plain_output),
                        None,
                        total_steps_recorded,
                        options.notice_pump.as_ref(),
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome,
                        loaded_segment_steps,
                        segment: active_segment,
                        segment_first_seq: active_segment_first_seq,
                    })
                }
                DurableBodyResult::Failed {
                    error_code,
                    error_message,
                    error_data,
                } => {
                    let outcome = settle_durable_terminal_return(
                        &pool,
                        log,
                        &leaves,
                        begun,
                        &ctx,
                        8,
                        None,
                        Some(DeclaredEndError {
                            code: &error_code,
                            message: error_message.as_deref(),
                            data_plain: error_data.as_deref(),
                        }),
                        total_steps_recorded,
                        options.notice_pump.as_ref(),
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome,
                        loaded_segment_steps,
                        segment: active_segment,
                        segment_first_seq: active_segment_first_seq,
                    })
                }
                DurableBodyResult::NewSegment {
                    carry_bytes,
                    target_version,
                } => {
                    let seg_req = NewSegmentRequest {
                        workflow_run_id: begun.workflow_run_id,
                        root_workflow_run_id: ctx.root_workflow_run_id,
                        workflow_id: ctx.version_meta.workflow_id,
                        current_workflow_version_id: ctx.version_meta.workflow_version_id,
                        retention_class_id: begun.retention_class_id,
                        worker_id: begun.worker_id,
                        claim_generation: begun.claim_generation,
                        current_segment: ctx.cursor.segment(),
                        last_step_seq: ctx.cursor.last_recorded_seq(),
                        steps_recorded: total_steps_recorded,
                        carry_bytes,
                        target_version,
                        stored_value_limit: ctx.stored_value_limit,
                    };
                    match commit_new_segment(
                        &pool,
                        log,
                        ctx.codec.as_ref(),
                        &seg_req,
                        options.notice_pump.as_ref(),
                    )
                    .await
                    {
                        Ok(SegmentTransitionOutcome::Advanced {
                            new_segment,
                            new_segment_first_seq,
                            ..
                        }) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::NewSegment {
                                new_segment,
                                new_segment_first_seq,
                                steps_recorded: total_steps_recorded,
                            },
                            loaded_segment_steps,
                            segment: new_segment,
                            segment_first_seq: new_segment_first_seq,
                        }),
                        Ok(SegmentTransitionOutcome::QuarantinedVersionNotRegistered {
                            ..
                        }) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::Quarantined {
                                reason: QuarantineReason::NewSegmentVersionNotRegistered,
                                steps_recorded: total_steps_recorded,
                            },
                            loaded_segment_steps,
                            segment: active_segment,
                            segment_first_seq: active_segment_first_seq,
                        }),
                        Ok(SegmentTransitionOutcome::LostClaim) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::LostClaim,
                            loaded_segment_steps,
                            segment: active_segment,
                            segment_first_seq: active_segment_first_seq,
                        }),
                        Ok(SegmentTransitionOutcome::RunAbsent) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::RunAbsent,
                            loaded_segment_steps,
                            segment: active_segment,
                            segment_first_seq: active_segment_first_seq,
                        }),
                        Err(NewSegmentError::Broker(err)) => Err(err),
                        Err(other) => {
                            let detail = QuarantineDetail::code_raised(
                                CodePlace::DurableFunctionBody,
                                &format!("new_segment refused at commit: {other}"),
                            );
                            let reason = detail.reason();
                            quarantine_durable_run(
                                &pool,
                                log,
                                begun,
                                &detail,
                                total_steps_recorded,
                                options.notice_pump.as_ref(),
                            )
                            .await?;
                            Ok(DurableWakeUpReport {
                                outcome: DurableTurnOutcome::Quarantined {
                                    reason,
                                    steps_recorded: total_steps_recorded,
                                },
                                loaded_segment_steps,
                                segment: active_segment,
                                segment_first_seq: active_segment_first_seq,
                            })
                        }
                    }
                }
                DurableBodyResult::CancelledByEndRequest(_accepted) => {
                    let outcome = settle_durable_terminal_return(
                        &pool,
                        log,
                        &leaves,
                        begun,
                        &ctx,
                        WorkflowRunState::Cancelled.to_db_code(),
                        None,
                        None,
                        total_steps_recorded,
                        options.notice_pump.as_ref(),
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome,
                        loaded_segment_steps,
                        segment: active_segment,
                        segment_first_seq: active_segment_first_seq,
                    })
                }
                DurableBodyResult::Yield => {
                    let _ = yield_wake_up(
                        &pool,
                        log,
                        &YieldWakeUpRequest {
                            workflow_run_id: begun.workflow_run_id,
                            retention_class_id: begun.retention_class_id,
                            worker_id: begun.worker_id,
                            claim_generation: begun.claim_generation,
                            steps_recorded: total_steps_recorded,
                            next_route_id: None,
                        },
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome: DurableTurnOutcome::Yield {
                            steps_recorded: total_steps_recorded,
                        },
                        loaded_segment_steps,
                        segment: active_segment,
                        segment_first_seq: active_segment_first_seq,
                    })
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Phase 1: Active-segment loading + inbox / timer / stop_steps / inline recovery
// ---------------------------------------------------------------------------

enum Phase1Result {
    Ready(Box<Phase1Output>),
    LostClaim,
    RunAbsent,
}

struct Phase1Output {
    run: DurableRunRow,
    version_meta: VersionMeta,
    stored_value_limit: usize,
    steps: Vec<RecordedStepRow>,
    outcomes: Vec<RecordedStepOutcomeRow>,
    child_cascades: Vec<ChildCascadeAction>,
    emitted_notices: bool,
    quarantine_defect: Option<QuarantineDetail>,
    phase1_steps_recorded: i32,
    /// The steps that were open with work when phase 1 read them, with their
    /// hooks; the hooks of those that phase 1 ended start before its commit.
    step_hooks: StepHookPlan,
    open_with_work: BTreeSet<i32>,
}

/// Starts the hooks of the steps that phase 1 ended, in its transaction.
async fn start_phase1_step_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    phase1: &Phase1Result,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let out = match phase1 {
        Phase1Result::Ready(out) => out,
        Phase1Result::LostClaim | Phase1Result::RunAbsent => return Ok(()),
    };
    let ended = steps_ended_since(&out.open_with_work, &out.steps);
    if ended.is_empty() {
        return Ok(());
    }
    let (now, _limit) = read_clock_and_limit_in(tx, log, deadline).await?;
    let _reports = out
        .step_hooks
        .start_for_ended_in(tx, log, &ended, now, deadline)
        .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn phase1_reconcile_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    task_runs_leaf: &str,
    sup_leaf: &str,
    begun: &BegunWakeUp,
    _codec: &dyn ValueCodec,
    deadline: WorkDeadline,
) -> Result<Phase1Result, BrokerError> {
    let Some(mut run) = load_durable_run_row_in(
        tx,
        log,
        &leaves.run_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        true,
        deadline,
    )
    .await?
    else {
        return Ok(Phase1Result::RunAbsent);
    };

    let own_location = WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    };
    lock_open_wait_targets_in_phase1(tx, log, leaves, own_location, deadline).await?;

    if run.wake_up_state != 2
        || run.wake_up_worker_id != Some(begun.worker_id)
        || run.wake_up_generation != Some(begun.claim_generation)
    {
        return Ok(Phase1Result::LostClaim);
    }

    let (db_now, stored_value_limit) = read_clock_and_limit_in(tx, log, deadline).await?;
    let ver_rows = query_in(
        tx,
        log,
        &LOAD_VERSION_META
            .bind()
            .value(&run.workflow_version_id)
            .finish(),
        deadline,
    )
    .await?;
    let Some(vrow) = ver_rows.first() else {
        return Ok(Phase1Result::RunAbsent);
    };
    let version_meta = VersionMeta {
        workflow_id: column(vrow, &LOAD_VERSION_META, "workflow_id")?,
        workflow_version_id: column(vrow, &LOAD_VERSION_META, "workflow_version_id")?,
        workflow_name: column(vrow, &LOAD_VERSION_META, "workflow_name")?,
        version: column(vrow, &LOAD_VERSION_META, "version")?,
    };

    // Load ONLY active-segment steps (`step_seq > segment_first_seq`) -> O(segment)!
    let mut steps = load_active_segment_steps_in(
        tx,
        log,
        &leaves.steps_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        run.segment_first_seq,
        deadline,
    )
    .await?;

    let mut phase1_steps_recorded: i32 = 0;
    let mut child_cascades: Vec<ChildCascadeAction> = Vec::new();
    let mut emitted_notices = false;

    // The steps that phase 1 may end: their hooks' limit key locks before the first in-flight write.
    let open_with_work = open_steps_with_work(&steps);
    let step_hooks = read_step_hook_plan_in(
        tx,
        log,
        &leaves.steps_leaf,
        own_location,
        &open_with_work,
        deadline,
    )
    .await?;
    step_hooks.lock_limit_keys_in(tx, log, deadline).await?;

    // 1. Recover any stale inline step attempts (`ended_by = 2`).
    let lost_inline_run = LostInlineRun {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        current_claim_generation: begun.claim_generation,
        leaves: LostInlineLeaves {
            run: &leaves.run_leaf,
            steps: &leaves.steps_leaf,
            outcomes: &leaves.outcomes_leaf,
            wake_ups: &leaves.wake_ups_leaf,
            task_runs: task_runs_leaf,
            superseded: sup_leaf,
        },
    };
    let inline_recovery = reconcile_lost_inline_steps_in_tx(
        tx,
        log,
        &lost_inline_run,
        &mut RunStepCounters {
            next_ended_rank: &mut run.next_ended_rank,
            open_steps: &mut run.open_steps,
            failed_steps: &mut run.failed_steps,
        },
        &mut steps,
        deadline,
    )
    .await?;
    if let Some(defect_gen) = inline_recovery.wake_up_end_not_recorded_gen {
        let outcomes = load_active_segment_outcomes_in(
            tx,
            log,
            &leaves.outcomes_leaf,
            begun.workflow_run_id,
            begun.retention_class_id,
            run.segment_first_seq,
            deadline,
        )
        .await?;
        return Ok(Phase1Result::Ready(Box::new(Phase1Output {
            run,
            version_meta,
            stored_value_limit,
            steps,
            outcomes,
            child_cascades,
            emitted_notices,
            quarantine_defect: Some(QuarantineDetail::WakeUpEndNotRecorded {
                wake_up_generation: defect_gen,
            }),
            phase1_steps_recorded,
            step_hooks,
            open_with_work,
        })));
    }

    let mut step_index_by_seq: HashMap<i32, usize> = steps
        .iter()
        .enumerate()
        .map(|(i, s)| (s.step_seq, i))
        .collect();
    let mut newly_ended_step_seqs: BTreeSet<i32> = BTreeSet::new();

    // 2. Consume inbox items (kind 1 step task ended, kind 3 child ended, kind 4 commands).
    let inbox_rows = query_in(
        tx,
        log,
        &LOAD_INBOX_ITEMS
            .bind()
            .value(&begun.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let mut consumed_inbox_seqs: Vec<i64> = Vec::with_capacity(inbox_rows.len());
    let mut wait_items: Vec<WaitInboxItem> = Vec::with_capacity(inbox_rows.len());
    let mut run_counters_dirty = false;

    for row in &inbox_rows {
        let item = InboxItemRow {
            seq: column(row, &LOAD_INBOX_ITEMS, "seq")?,
            kind: column(row, &LOAD_INBOX_ITEMS, "kind")?,
            step_seq: column(row, &LOAD_INBOX_ITEMS, "step_seq")?,
            outcome_kind: column(row, &LOAD_INBOX_ITEMS, "outcome_kind")?,
            command: column(row, &LOAD_INBOX_ITEMS, "command")?,
            ending_task_policy: column(row, &LOAD_INBOX_ITEMS, "ending_task_policy")?,
            signal_seq: column(row, &LOAD_INBOX_ITEMS, "signal_seq")?,
            other_run_id: column(row, &LOAD_INBOX_ITEMS, "other_run_id")?,
            fact_kind: column(row, &LOAD_INBOX_ITEMS, "fact_kind")?,
        };
        wait_items.push(WaitInboxItem::from_row(
            item.kind,
            item.step_seq,
            item.signal_seq,
            item.other_run_id,
        )?);
        match item.kind {
            1 | 3 => {
                consumed_inbox_seqs.push(item.seq);
                if let (Some(sseq), Some(okind)) = (item.step_seq, item.outcome_kind) {
                    if let Some(&idx) = step_index_by_seq.get(&sseq) {
                        if !steps[idx].state.is_ended() {
                            let new_state = match okind {
                                1 => DurableStepState::Succeeded,
                                3 => DurableStepState::Cancelled,
                                _ => DurableStepState::Failed,
                            };
                            // For child workflow ended (kind = 3), mirror the child's
                            // `result_or_error` into `horsies_workflow_run_step_outcomes_<leaf>`
                            // on the parent so replay reads it directly.
                            if item.kind == 3 {
                                if let Some(cid) = steps[idx].child_workflow_run_id {
                                    if let Some(child_run) = load_durable_run_row_in(
                                        tx,
                                        log,
                                        &leaves.run_leaf,
                                        cid,
                                        begun.retention_class_id,
                                        false,
                                        deadline,
                                    )
                                    .await?
                                    {
                                        if new_state == DurableStepState::Succeeded {
                                            let env = child_run.result_or_error.unwrap_or_else(
                                                crate::workflow_engine::args_merge::encode_plain_null_bytes,
                                            );
                                            let ins_out_sql = format!(
                                                "INSERT INTO horsies.{} ( \
                                                     workflow_run_id, recorded_at, signal_seq, step_seq, \
                                                     error_code_id, outcome_kind, retention_class_id, envelope \
                                                 ) VALUES ($1, $2, NULL, $3, NULL, 1::smallint, $4, $5) \
                                                 ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING",
                                                leaves.outcomes_leaf
                                            );
                                            execute_unnamed_in(
                                                tx,
                                                log,
                                                "durable_phase1_insert_child_success_outcome",
                                                &ins_out_sql,
                                                &[
                                                    ParameterType::Uuid,
                                                    ParameterType::Timestamptz,
                                                    ParameterType::Int4,
                                                    ParameterType::Int2,
                                                    ParameterType::Bytea,
                                                ],
                                                &[
                                                    &begun.workflow_run_id,
                                                    &db_now,
                                                    &sseq,
                                                    &begun.retention_class_id,
                                                    &env,
                                                ],
                                                deadline,
                                            )
                                            .await?;
                                        } else if new_state == DurableStepState::Failed {
                                            let (code_str, env) = match child_run.result_or_error {
                                                Some(raw) => {
                                                    let code = crate::workflow_engine::args_merge::decode_step_error_envelope(&raw)
                                                        .map(|d| d.code)
                                                        .unwrap_or_else(|_| {
                                                            if child_run.state == 9 {
                                                                "WORKFLOW_CANCELLED".to_owned()
                                                            } else {
                                                                BuiltInCode::UnhandledException
                                                                    .as_str()
                                                                    .to_owned()
                                                            }
                                                        });
                                                    (code, raw)
                                                }
                                                None => {
                                                    let code = if child_run.state == 9 {
                                                        "WORKFLOW_CANCELLED".to_owned()
                                                    } else {
                                                        BuiltInCode::UnhandledException
                                                            .as_str()
                                                            .to_owned()
                                                    };
                                                    let env = encode_step_error_envelope(
                                                        &code,
                                                        Some("child workflow did not complete"),
                                                        None,
                                                    );
                                                    (code, env)
                                                }
                                            };
                                            let err_id = lookup_error_code_id_in(
                                                tx, log, &code_str, deadline,
                                            )
                                            .await?;
                                            let ins_out_sql = format!(
                                                "INSERT INTO horsies.{} ( \
                                                     workflow_run_id, recorded_at, signal_seq, step_seq, \
                                                     error_code_id, outcome_kind, retention_class_id, envelope \
                                                 ) VALUES ($1, $2, NULL, $3, $4, 2::smallint, $5, $6) \
                                                 ON CONFLICT (workflow_run_id, step_seq, retention_class_id) DO NOTHING",
                                                leaves.outcomes_leaf
                                            );
                                            execute_unnamed_in(
                                                tx,
                                                log,
                                                "durable_phase1_insert_child_failed_outcome",
                                                &ins_out_sql,
                                                &[
                                                    ParameterType::Uuid,
                                                    ParameterType::Timestamptz,
                                                    ParameterType::Int4,
                                                    ParameterType::Int4,
                                                    ParameterType::Int2,
                                                    ParameterType::Bytea,
                                                ],
                                                &[
                                                    &begun.workflow_run_id,
                                                    &db_now,
                                                    &sseq,
                                                    &err_id,
                                                    &begun.retention_class_id,
                                                    &env,
                                                ],
                                                deadline,
                                            )
                                            .await?;
                                        }
                                    }
                                }
                            }
                            let rank = run.next_ended_rank;
                            run.next_ended_rank += 1;
                            run.open_steps = (run.open_steps - 1).max(0);
                            if new_state == DurableStepState::Failed {
                                run.failed_steps += 1;
                            }
                            run_counters_dirty = true;
                            let upd_step_sql = format!(
                                "UPDATE horsies.{} \
                                 SET state = $4, ended_at = $5, ended_rank = $6 \
                                 WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                                   AND state = 3",
                                leaves.steps_leaf
                            );
                            execute_unnamed_in(
                                tx,
                                log,
                                "durable_phase1_apply_inbox_step_end",
                                &upd_step_sql,
                                &[
                                    ParameterType::Uuid,
                                    ParameterType::Int4,
                                    ParameterType::Int2,
                                    ParameterType::Int2,
                                    ParameterType::Timestamptz,
                                    ParameterType::Int4,
                                ],
                                &[
                                    &begun.workflow_run_id,
                                    &sseq,
                                    &begun.retention_class_id,
                                    &new_state.to_db_code(),
                                    &db_now,
                                    &rank,
                                ],
                                deadline,
                            )
                            .await?;
                            steps[idx].state = new_state;
                            steps[idx].ended_at = Some(db_now);
                            steps[idx].ended_rank = Some(rank);
                            newly_ended_step_seqs.insert(sseq);
                            phase1_steps_recorded += 1;
                        }
                    }
                }
            }
            4 => {
                consumed_inbox_seqs.push(item.seq);
                match item.command {
                    // Commands 1 to 5 are the follow-up of a command whose compare-and-swap
                    // already changed the state (`workflow_engine::lifecycle`); commands 7
                    // and 8 are a parent's cascade, which this wake-up applies.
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
                        for s in &steps {
                            if s.kind == DurableStepKind::ChildWorkflow
                                && s.state == DurableStepState::Started
                            {
                                if let Some(cid) = s.child_workflow_run_id {
                                    child_cascades
                                        .push(ChildCascadeAction::Pause { child_run_id: cid });
                                }
                            }
                        }
                    }
                    Some(2) | Some(4) if run.state == 1 => {
                        // The resume and unblock follow-up (the restore): unpark the step
                        // tasks; a resume also resumes the children.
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
                            let tid: Uuid =
                                column(urow, &UNPARK_WAITING_STEP_TASKS, "task_run_id")?;
                            let rid: i32 = column(urow, &UNPARK_WAITING_STEP_TASKS, "route_id")?;
                            let ch = format!("horsies_route_{rid}");
                            let _owed_rows = query_in(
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
                        if item.command == Some(2) {
                            for s in &steps {
                                if s.kind == DurableStepKind::ChildWorkflow
                                    && s.state == DurableStepState::Started
                                {
                                    if let Some(cid) = s.child_workflow_run_id {
                                        child_cascades
                                            .push(ChildCascadeAction::Resume { child_run_id: cid });
                                    }
                                }
                            }
                        }
                    }
                    Some(8) if run.state == 1 => {
                        let pause_reason: i16 = 3;
                        let ev_seq = insert_durable_workflow_event_in(
                            tx,
                            log,
                            &leaves.events_leaf,
                            begun.workflow_run_id,
                            begun.retention_class_id,
                            db_now,
                            WorkflowEventKind::StateChange.to_db_code(),
                            Some(pause_reason),
                            None,
                            None,
                            deadline,
                        )
                        .await?;
                        let upd_sql = format!(
                            "UPDATE horsies.{} SET state = 2::smallint, pause_reason = $3, pause_event_seq = $4 \
                             WHERE id = $1 AND retention_class_id = $2",
                            leaves.run_leaf
                        );
                        execute_unnamed_in(
                            tx,
                            log,
                            "durable_phase1_pause_run",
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
                        for s in &steps {
                            if s.kind == DurableStepKind::ChildWorkflow
                                && s.state == DurableStepState::Started
                            {
                                if let Some(cid) = s.child_workflow_run_id {
                                    child_cascades
                                        .push(ChildCascadeAction::Pause { child_run_id: cid });
                                }
                            }
                        }
                    }
                    Some(7) if run.state == 2 => {
                        let resume_code: i16 = 5;
                        let _ = insert_durable_workflow_event_in(
                            tx,
                            log,
                            &leaves.events_leaf,
                            begun.workflow_run_id,
                            begun.retention_class_id,
                            db_now,
                            WorkflowEventKind::StateChange.to_db_code(),
                            Some(resume_code),
                            None,
                            None,
                            deadline,
                        )
                        .await?;
                        let upd_sql = format!(
                            "UPDATE horsies.{} SET state = 1::smallint, pause_reason = NULL, pause_event_seq = NULL \
                             WHERE id = $1 AND retention_class_id = $2",
                            leaves.run_leaf
                        );
                        execute_unnamed_in(
                            tx,
                            log,
                            "durable_phase1_resume_run",
                            &upd_sql,
                            &[ParameterType::Uuid, ParameterType::Int2],
                            &[&begun.workflow_run_id, &begun.retention_class_id],
                            deadline,
                        )
                        .await?;
                        run.state = 1;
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
                            let tid: Uuid =
                                column(urow, &UNPARK_WAITING_STEP_TASKS, "task_run_id")?;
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
                        for s in &steps {
                            if s.kind == DurableStepKind::ChildWorkflow
                                && s.state == DurableStepState::Started
                            {
                                if let Some(cid) = s.child_workflow_run_id {
                                    child_cascades
                                        .push(ChildCascadeAction::Resume { child_run_id: cid });
                                }
                            }
                        }
                    }
                    Some(3) | Some(5) => {
                        let intended: i16 = if item.command == Some(3) { 9 } else { 8 };
                        let pol = item.ending_task_policy.unwrap_or(2);
                        let cause: i16 = if item.command == Some(3) {
                            if run.parent_workflow_run_id.is_some() {
                                11
                            } else {
                                10
                            }
                        } else {
                            9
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
                                    .value(&None::<Vec<u8>>)
                                    .value(&None::<String>)
                                    .value(&None::<Vec<u8>>)
                                    .finish(),
                                deadline,
                            )
                            .await?;
                            run.state = 4;
                            run.intended_end = Some(intended);
                            run.ending_task_policy = Some(pol);
                        }
                    }
                    _ => {}
                }
            }
            _ => {
                // Signal, change and reply items: the open wait settles them below;
                // an item that answers no wait leaves its signal buffered.
                consumed_inbox_seqs.push(item.seq);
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

    // 2b. The open wait for first or wait for all: its answer in inbox order, then its time.
    let mut wait_counters = Phase1Counters {
        open_steps: run.open_steps,
        next_ended_rank: run.next_ended_rank,
    };
    let settled = settle_open_wait_in_phase1(
        tx,
        log,
        &Phase1Wait {
            run: own_location,
            leaves,
            db_now,
            items: &wait_items,
        },
        &mut steps,
        &mut wait_counters,
        deadline,
    )
    .await?;
    if settled > 0 {
        run.open_steps = wait_counters.open_steps;
        run.next_ended_rank = wait_counters.next_ended_rank;
        run_counters_dirty = true;
        phase1_steps_recorded += settled;
    }

    // 2c. The end window of an end request: past it, the run ends cancelled by the window.
    if end_window_passed(&run, db_now) {
        let _ending_status = query_in(
            tx,
            log,
            &CALL_ENTER_WORKFLOW_ENDING
                .bind()
                .value(&begun.workflow_run_id)
                .value(&begun.retention_class_id)
                .value(&WorkflowRunState::Cancelled.to_db_code())
                .value(&EndingTaskPolicy::IncludeRunning.to_db_code())
                .value(&WorkflowStateChangeCause::EndingByEndWindow.to_db_code())
                .value(&None::<Vec<u8>>)
                .value(&None::<String>)
                .value(&None::<Vec<u8>>)
                .finish(),
            deadline,
        )
        .await?;
        run.state = WorkflowRunState::Ending.to_db_code();
        run.intended_end = Some(WorkflowRunState::Cancelled.to_db_code());
        run.ending_task_policy = Some(EndingTaskPolicy::IncludeRunning.to_db_code());
    }

    // 3. Resolve due sleeps (`kind = 5`) and open `stop_steps` (`kind = 15`).
    let open_wait_rows = query_in(
        tx,
        log,
        &LOAD_OPEN_WAITS
            .bind()
            .value(&begun.workflow_run_id)
            .finish(),
        deadline,
    )
    .await?;
    let mut closed_wait_seqs: Vec<i32> = Vec::new();

    for wrow in &open_wait_rows {
        let wseq: i32 = column(wrow, &LOAD_OPEN_WAITS, "step_seq")?;
        let wkind: i16 = column(wrow, &LOAD_OPEN_WAITS, "kind")?;
        let wdue: Option<DateTime<Utc>> = column(wrow, &LOAD_OPEN_WAITS, "due_at")?;

        if wkind == 5 {
            if let Some(due_at) = wdue {
                if due_at <= db_now {
                    if let Some(&idx) = step_index_by_seq.get(&wseq) {
                        if !steps[idx].state.is_ended() {
                            let rank = run.next_ended_rank;
                            run.next_ended_rank += 1;
                            run.open_steps = (run.open_steps - 1).max(0);
                            run_counters_dirty = true;
                            let upd_sql = format!(
                                "UPDATE horsies.{} SET state = 4::smallint, ended_at = $4, ended_rank = $5 \
                                 WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                                   AND state = 3",
                                leaves.steps_leaf
                            );
                            execute_unnamed_in(
                                tx,
                                log,
                                "durable_phase1_complete_due_sleep",
                                &upd_sql,
                                &[
                                    ParameterType::Uuid,
                                    ParameterType::Int4,
                                    ParameterType::Int2,
                                    ParameterType::Timestamptz,
                                    ParameterType::Int4,
                                ],
                                &[
                                    &begun.workflow_run_id,
                                    &wseq,
                                    &begun.retention_class_id,
                                    &db_now,
                                    &rank,
                                ],
                                deadline,
                            )
                            .await?;
                            steps[idx].state = DurableStepState::Succeeded;
                            steps[idx].ended_at = Some(db_now);
                            steps[idx].ended_rank = Some(rank);
                            newly_ended_step_seqs.insert(wseq);
                            closed_wait_seqs.push(wseq);
                            phase1_steps_recorded += 1;
                        }
                    }
                }
            }
        } else if wkind == 15 {
            if let Some(&idx) = step_index_by_seq.get(&wseq) {
                if !steps[idx].state.is_ended() {
                    let members = steps[idx].wait_member_step_seqs.clone().unwrap_or_default();
                    let still_open = members
                        .iter()
                        .filter(|mseq| {
                            step_index_by_seq
                                .get(mseq)
                                .is_some_and(|&mi| !steps[mi].state.is_ended())
                        })
                        .count();
                    let rem = i32::try_from(still_open).unwrap_or(0);
                    if rem == 0 {
                        let rank = run.next_ended_rank;
                        run.next_ended_rank += 1;
                        run.open_steps = (run.open_steps - 1).max(0);
                        run_counters_dirty = true;
                        let upd_sql = format!(
                            "UPDATE horsies.{} \
                             SET state = 4::smallint, remaining_members = 0, ended_at = $4, ended_rank = $5 \
                             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                               AND state = 3",
                            leaves.steps_leaf
                        );
                        execute_unnamed_in(
                            tx,
                            log,
                            "durable_phase1_complete_stop_steps",
                            &upd_sql,
                            &[
                                ParameterType::Uuid,
                                ParameterType::Int4,
                                ParameterType::Int2,
                                ParameterType::Timestamptz,
                                ParameterType::Int4,
                            ],
                            &[
                                &begun.workflow_run_id,
                                &wseq,
                                &begun.retention_class_id,
                                &db_now,
                                &rank,
                            ],
                            deadline,
                        )
                        .await?;
                        steps[idx].state = DurableStepState::Succeeded;
                        steps[idx].remaining_members = Some(0);
                        steps[idx].ended_at = Some(db_now);
                        steps[idx].ended_rank = Some(rank);
                        closed_wait_seqs.push(wseq);
                        phase1_steps_recorded += 1;
                    } else if steps[idx].remaining_members != Some(rem) {
                        let upd_rem_sql = format!(
                            "UPDATE horsies.{} SET remaining_members = $4 \
                             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3",
                            leaves.steps_leaf
                        );
                        execute_unnamed_in(
                            tx,
                            log,
                            "durable_phase1_update_stop_steps_rem",
                            &upd_rem_sql,
                            &[
                                ParameterType::Uuid,
                                ParameterType::Int4,
                                ParameterType::Int2,
                                ParameterType::Int4,
                            ],
                            &[
                                &begun.workflow_run_id,
                                &wseq,
                                &begun.retention_class_id,
                                &rem,
                            ],
                            deadline,
                        )
                        .await?;
                        steps[idx].remaining_members = Some(rem);
                    }
                }
            }
        }
    }

    if !closed_wait_seqs.is_empty() {
        let _ = execute_in(
            tx,
            log,
            &DELETE_OPEN_WAITS
                .bind()
                .value(&begun.workflow_run_id)
                .value(&closed_wait_seqs)
                .finish(),
            deadline,
        )
        .await?;
    }

    if run_counters_dirty {
        let upd_run_sql = format!(
            "UPDATE horsies.{} \
             SET open_steps = $3, failed_steps = $4, next_ended_rank = $5 \
             WHERE id = $1 AND retention_class_id = $2",
            leaves.run_leaf
        );
        execute_unnamed_in(
            tx,
            log,
            "durable_phase1_update_run_counters",
            &upd_run_sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Int4,
                ParameterType::Int4,
            ],
            &[
                &begun.workflow_run_id,
                &begun.retention_class_id,
                &run.open_steps,
                &run.failed_steps,
                &run.next_ended_rank,
            ],
            deadline,
        )
        .await?;
    }

    let _ = &mut step_index_by_seq;
    let _ = newly_ended_step_seqs;

    let outcomes = load_active_segment_outcomes_in(
        tx,
        log,
        &leaves.outcomes_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        run.segment_first_seq,
        deadline,
    )
    .await?;

    Ok(Phase1Result::Ready(Box::new(Phase1Output {
        run,
        version_meta,
        stored_value_limit,
        steps,
        outcomes,
        child_cascades,
        emitted_notices,
        quarantine_defect: None,
        phase1_steps_recorded,
        step_hooks,
        open_with_work,
    })))
}

// ---------------------------------------------------------------------------
// Terminal settlement & ENDING drain (`ChildAtParentEnd::Cancel` vs `KeepRunning`)
// ---------------------------------------------------------------------------

/// The declared error that ends a durable run as failed: its code, message and plain error data.
struct DeclaredEndError<'a> {
    code: &'a str,
    message: Option<&'a str>,
    data_plain: Option<&'a [u8]>,
}

#[allow(clippy::too_many_arguments)]
async fn settle_durable_terminal_return(
    pool: &CorePool,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    ctx: &DurableContext,
    intended_end: i16,
    plain_output: Option<&[u8]>,
    error_spec: Option<DeclaredEndError<'_>>,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<DurableTurnOutcome, BrokerError> {
    let payload: Option<Vec<u8>> = if intended_end == 7 {
        match plain_output {
            Some(plain) => Some(
                encode_stored_bytes(
                    Some(ctx.codec.as_ref()),
                    plain,
                    &CodecContext {
                        root: ctx.root_workflow_run_id,
                        role: CodecRole::Output,
                    },
                    Some(ctx.stored_value_limit),
                )
                .map_err(|err| {
                    BrokerError::HistoryReadContract(format!(
                        "failed to encode durable workflow output: {err}"
                    ))
                })?,
            ),
            None => None,
        }
    } else if let Some(DeclaredEndError {
        code,
        message: msg,
        data_plain,
    }) = error_spec
    {
        let encoded_data = match data_plain {
            Some(plain) => encode_stored_bytes(
                Some(ctx.codec.as_ref()),
                plain,
                &CodecContext {
                    root: ctx.root_workflow_run_id,
                    role: CodecRole::ErrorData,
                },
                Some(ctx.stored_value_limit),
            )
            .ok(),
            None => None,
        };
        Some(encode_step_error_envelope(
            code,
            msg,
            encoded_data.as_deref(),
        ))
    } else {
        None
    };

    let return_cause = return_end_cause(intended_end).to_db_code();
    // If no open steps remain, call `horsies_end_workflow_run` directly!
    if ctx.open_steps <= 0 {
        return finish_end_durable_run(
            pool,
            log,
            begun,
            intended_end,
            payload.as_deref(),
            None,
            return_cause,
            steps_recorded,
            notice_pump,
        )
        .await;
    }

    // Open steps/children remain: transition to ENDING (`state = 4`), then immediately drain.
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let _ = query_in(
        &mut tx,
        log,
        &CALL_ENTER_WORKFLOW_ENDING
            .bind()
            .value(&begun.workflow_run_id)
            .value(&begun.retention_class_id)
            .value(&intended_end)
            .value(&EndingTaskPolicy::IncludeRunning.to_db_code())
            .value(&return_cause)
            .value(&payload)
            .value(&None::<String>)
            .value(&None::<Vec<u8>>)
            .finish(),
        deadline,
    )
    .await?;

    let updated_run = load_durable_run_row_in(
        &mut tx,
        log,
        &leaves.run_leaf,
        begun.workflow_run_id,
        begun.retention_class_id,
        false,
        deadline,
    )
    .await?;
    tx.commit(deadline).await.map_err(BrokerError::from)?;
    drop(conn);

    let Some(mut run_row) = updated_run else {
        return Ok(DurableTurnOutcome::RunAbsent);
    };
    run_row.intended_end = Some(intended_end);
    run_row.result_or_error = payload;
    let steps_vec: Vec<RecordedStepRow> = ctx.cursor.steps().cloned().collect();

    drive_ending_drain(
        pool,
        log,
        leaves,
        begun,
        &run_row,
        &steps_vec,
        ctx.codec.as_ref(),
        steps_recorded,
        notice_pump,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn drive_ending_drain(
    pool: &CorePool,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    run_snapshot: &DurableRunRow,
    steps_snapshot: &[RecordedStepRow],
    codec: &dyn ValueCodec,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<DurableTurnOutcome, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;

    let (remaining_open, cascades, emitted_notices, end_state, end_policy, result_or_error) = {
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;

        let res = async {
            let Some(mut run) = load_durable_run_row_in(
                &mut tx,
                log,
                &leaves.run_leaf,
                begun.workflow_run_id,
                begun.retention_class_id,
                true,
                deadline,
            )
            .await?
            else {
                return Ok::<_, BrokerError>(None);
            };
            let _ = query_in(
                &mut tx,
                log,
                &LOCK_WORKFLOW_RUN_EXCL
                    .bind()
                    .value(&LOCK_NS_WORKFLOW_RUN)
                    .value(&begun.workflow_run_id)
                    .finish(),
                deadline,
            )
            .await?;

            let (db_now, _) = read_clock_and_limit_in(&mut tx, log, deadline).await?;
            // The steps with work that the drain may end, with their hooks.
            let drain_open = open_steps_with_work(steps_snapshot);
            let own_run = WorkflowRunLocation {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
            };
            let drain_hooks = read_step_hook_plan_in(
                &mut tx,
                log,
                &leaves.steps_leaf,
                own_run,
                &drain_open,
                deadline,
            )
            .await?;
            let hook_pairs = drain_hooks.limit_keys();
            let mut drain_ended: Vec<i32> = Vec::new();
            let pol = run.ending_task_policy.unwrap_or(2);
            let mut cascades: Vec<ChildCascadeAction> = Vec::new();
            let mut emitted_notices = false;
            let mut open_wait_seqs_to_delete: Vec<i32> = Vec::new();
            let mut open_task_steps: Vec<(i32, Uuid)> = Vec::new();

            for step in steps_snapshot {
                if step.state.is_ended() {
                    continue;
                }
                match step.kind {
                    DurableStepKind::Sleep
                    | DurableStepKind::StopSteps
                    | DurableStepKind::WaitFirst
                    | DurableStepKind::WaitAll => {
                        open_wait_seqs_to_delete.push(step.step_seq);
                        let rank = run.next_ended_rank;
                        run.next_ended_rank += 1;
                        run.open_steps = (run.open_steps - 1).max(0);
                        let upd = format!(
                            "UPDATE horsies.{} SET state = 7::smallint, ended_at = $4, ended_rank = $5 \
                             WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                               AND state = 3",
                            leaves.steps_leaf
                        );
                        execute_unnamed_in(
                            &mut tx,
                            log,
                            "durable_ending_cancel_wait_step",
                            &upd,
                            &[
                                ParameterType::Uuid,
                                ParameterType::Int4,
                                ParameterType::Int2,
                                ParameterType::Timestamptz,
                                ParameterType::Int4,
                            ],
                            &[
                                &begun.workflow_run_id,
                                &step.step_seq,
                                &begun.retention_class_id,
                                &db_now,
                                &rank,
                            ],
                            deadline,
                        )
                        .await?;
                    }
                    DurableStepKind::QueuedTask => {
                        if let Some(tid) = step.task_run_id {
                            open_task_steps.push((step.step_seq, tid));
                        }
                    }
                    DurableStepKind::ChildWorkflow => {
                        if let Some(cid) = step.child_workflow_run_id {
                            let child_policy = step
                                .metadata
                                .as_ref()
                                .map(|m| m.when_parent_ends)
                                .unwrap_or(ChildAtParentEnd::Cancel);
                            match child_policy {
                                ChildAtParentEnd::Cancel => {
                                    cascades.push(ChildCascadeAction::Cancel {
                                        child_run_id: cid,
                                        policy: pol,
                                    });
                                }
                                ChildAtParentEnd::KeepRunning => {
                                    // Release the detached child step (`state = 8`)!
                                    let rank = run.next_ended_rank;
                                    run.next_ended_rank += 1;
                                    run.open_steps = (run.open_steps - 1).max(0);
                                    let upd = format!(
                                        "UPDATE horsies.{} SET state = 8::smallint, ended_at = $4, ended_rank = $5 \
                                         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                                           AND state = 3 RETURNING step_seq",
                                        leaves.steps_leaf
                                    );
                                    let released_rows = query_unnamed_in(
                                        &mut tx,
                                        log,
                                        "durable_ending_release_child_step",
                                        &upd,
                                        &[
                                            ParameterType::Uuid,
                                            ParameterType::Int4,
                                            ParameterType::Int2,
                                            ParameterType::Timestamptz,
                                            ParameterType::Int4,
                                        ],
                                        &[
                                            &begun.workflow_run_id,
                                            &step.step_seq,
                                            &begun.retention_class_id,
                                            &db_now,
                                            &rank,
                                        ],
                                        deadline,
                                    )
                                    .await?;
                                    if !released_rows.is_empty() {
                                        drain_ended.push(step.step_seq);
                                    }
                                    let _ = insert_durable_workflow_event_in(
                                        &mut tx,
                                        log,
                                        &leaves.events_leaf,
                                        begun.workflow_run_id,
                                        begun.retention_class_id,
                                        db_now,
                                        WorkflowEventKind::ReleasedChildStep.to_db_code(),
                                        None,
                                        Some(step.step_seq),
                                        None,
                                        deadline,
                                    )
                                    .await?;
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }

            if !open_wait_seqs_to_delete.is_empty() {
                let _ = execute_in(
                    &mut tx,
                    log,
                    &DELETE_OPEN_WAITS
                        .bind()
                        .value(&begun.workflow_run_id)
                        .value(&open_wait_seqs_to_delete)
                        .finish(),
                    deadline,
                )
                .await?;
                delete_member_answers_in_tx(
                    &mut tx,
                    log,
                    begun.workflow_run_id,
                    &open_wait_seqs_to_delete,
                    deadline,
                )
                .await?;
            }
            // The ending ends every wait: the run waits on no other run any more.
            let _deleted_waiters = execute_in(
                &mut tx,
                log,
                &DELETE_OWN_CHANGE_WAITERS
                    .bind()
                    .value(&begun.workflow_run_id)
                    .finish(),
                deadline,
            )
            .await?;

            if open_task_steps.is_empty() {
                lock_limit_key_pairs_in(&mut tx, log, &hook_pairs, deadline).await?;
            }
            if !open_task_steps.is_empty() {
                let tids: Vec<Uuid> = open_task_steps.iter().map(|(_, tid)| *tid).collect();
                let by_tid: HashMap<Uuid, i32> =
                    open_task_steps.iter().map(|&(s, tid)| (tid, s)).collect();
                let qrows = query_in(
                    &mut tx,
                    log,
                    &PEEK_OPEN_TASK_ATTEMPTS.bind().value(&tids).finish(),
                    deadline,
                )
                .await?;

                let mut cancel_items: Vec<EndTaskRunItem> = Vec::new();
                let mut running_tids: Vec<Uuid> = Vec::new();
                let mut limit_ids: Vec<i32> = Vec::new();
                let mut limit_keys: Vec<Uuid> = Vec::new();
                let cancel_code = ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING;
                let _ = lookup_error_code_id_in(&mut tx, log, cancel_code, deadline).await?;

                for row in &qrows {
                    let tid: Uuid = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "task_run_id")?;
                    let st: i16 = column(row, &PEEK_OPEN_TASK_ATTEMPTS, "state")?;
                    let lim_id: Option<i32> =
                        column(row, &PEEK_OPEN_TASK_ATTEMPTS, "run_limit_id")?;
                    let lim_key: Option<Uuid> =
                        column(row, &PEEK_OPEN_TASK_ATTEMPTS, "limit_key_digest")?;
                    if matches!(st, 1 | 2 | 4 | 6 | 7) {
                        if let (Some(lid), Some(lk)) = (lim_id, lim_key) {
                            limit_ids.push(lid);
                            limit_keys.push(lk);
                        }
                        cancel_items.push(
                            EndTaskRunItem::cancelled(
                                tid,
                                begun.retention_class_id,
                                AttemptEndedBy::WorkflowRunEnding,
                                cancel_code,
                            )
                            .with_known_key_digest(None),
                        );
                    } else if st == 3 && pol == 2 {
                        running_tids.push(tid);
                    }
                }

                for &(hook_limit_id, hook_key) in &hook_pairs {
                    limit_ids.push(hook_limit_id);
                    limit_keys.push(hook_key);
                }
                if !limit_ids.is_empty() {
                    let _ = query_in(
                        &mut tx,
                        log,
                        &LOCK_LIMIT_KEYS_EXCL_ASC
                            .bind()
                            .value(&LOCK_NS_LIMIT_KEY)
                            .value(&limit_ids)
                            .value(&limit_keys)
                            .finish(),
                        deadline,
                    )
                    .await?;
                }

                if !cancel_items.is_empty() {
                    let batch_out = end_task_run_batch_in_tx(
                        &mut tx,
                        log,
                        Some(codec),
                        &cancel_items,
                        EndBatchOptions::default(),
                        deadline,
                    )
                    .await
                    .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?;
                    emitted_notices |= batch_out.emitted_notices;

                    let mut applied_seqs: Vec<i32> = Vec::new();
                    for (tid, item_out) in &batch_out.results {
                        if matches!(
                            item_out,
                            crate::broker::terminalization::EndTaskRunItemOutcome::Applied { .. }
                                | crate::broker::terminalization::EndTaskRunItemOutcome::AlreadyApplied { .. }
                        ) {
                            if let Some(&sseq) = by_tid.get(tid) {
                                applied_seqs.push(sseq);
                            }
                        }
                    }

                    if !applied_seqs.is_empty() {
                        let _ = execute_in(
                            &mut tx,
                            log,
                            &DELETE_INBOX_BY_STEPS
                                .bind()
                                .value(&begun.workflow_run_id)
                                .value(&applied_seqs)
                                .finish(),
                            deadline,
                        )
                        .await?;
                        for &sseq in &applied_seqs {
                            let rank = run.next_ended_rank;
                            run.next_ended_rank += 1;
                            run.open_steps = (run.open_steps - 1).max(0);
                            let upd = format!(
                                "UPDATE horsies.{} SET state = 7::smallint, ended_at = $4, ended_rank = $5 \
                                 WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 \
                                   AND state = 3 RETURNING step_seq",
                                leaves.steps_leaf
                            );
                            let cancelled_rows = query_unnamed_in(
                                &mut tx,
                                log,
                                "durable_ending_mark_task_cancelled",
                                &upd,
                                &[
                                    ParameterType::Uuid,
                                    ParameterType::Int4,
                                    ParameterType::Int2,
                                    ParameterType::Timestamptz,
                                    ParameterType::Int4,
                                ],
                                &[
                                    &begun.workflow_run_id,
                                    &sseq,
                                    &begun.retention_class_id,
                                    &db_now,
                                    &rank,
                                ],
                                deadline,
                            )
                            .await?;
                            if !cancelled_rows.is_empty() {
                                drain_ended.push(sseq);
                            }
                        }
                    }
                }

                if !running_tids.is_empty() {
                    let _ = execute_in(
                        &mut tx,
                        log,
                        &MARK_RUNNING_TASKS_STOP_REQUESTED
                            .bind()
                            .value(&running_tids)
                            .value(&db_now)
                            .value(&AttemptEndedBy::WorkflowRunEnding.to_db_code())
                            .finish(),
                        deadline,
                    )
                    .await?;
                }
            }

            let upd_run_sql = format!(
                "UPDATE horsies.{} SET open_steps = $3, next_ended_rank = $4 \
                 WHERE id = $1 AND retention_class_id = $2",
                leaves.run_leaf
            );
            execute_unnamed_in(
                &mut tx,
                log,
                "durable_ending_update_run",
                &upd_run_sql,
                &[
                    ParameterType::Uuid,
                    ParameterType::Int2,
                    ParameterType::Int4,
                    ParameterType::Int4,
                ],
                &[
                    &begun.workflow_run_id,
                    &begun.retention_class_id,
                    &run.open_steps,
                    &run.next_ended_rank,
                ],
                deadline,
            )
            .await?;

            let _hook_reports = drain_hooks
                .start_for_ended_in(&mut tx, log, &drain_ended, db_now, deadline)
                .await?;

            let end_state = run
                .intended_end
                .or(run_snapshot.intended_end)
                .unwrap_or(9);
            let payload = run
                .result_or_error
                .or_else(|| run_snapshot.result_or_error.clone());
            Ok(Some((
                run.open_steps,
                cascades,
                emitted_notices,
                end_state,
                pol,
                payload,
            )))
        }
        .await;

        match res {
            Ok(Some(tuple)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                tuple
            }
            Ok(None) => {
                let _ = roll_back(tx, deadline).await;
                return Ok(DurableTurnOutcome::RunAbsent);
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(err);
            }
        }
    };

    if !cascades.is_empty() {
        deliver_child_cascades(
            &mut conn,
            log,
            &leaves.run_leaf,
            begun.retention_class_id,
            &cascades,
            deadline,
        )
        .await?;
    }
    drop(conn);

    if emitted_notices || !cascades.is_empty() {
        if let Some(open_pools) = notice_pump {
            NoticePump::poke(open_pools);
        }
    }

    if remaining_open <= 0 {
        // The run went through its ending, whose event names the cause: the
        // end event is 'ended'.
        let cause = WorkflowStateChangeCause::Ended.to_db_code();
        return finish_end_durable_run(
            pool,
            log,
            begun,
            end_state,
            result_or_error.as_deref(),
            Some(end_policy),
            cause,
            steps_recorded,
            notice_pump,
        )
        .await;
    }

    let _ = suspend_wake_up(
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

    Ok(DurableTurnOutcome::Ending {
        steps_recorded,
        open_steps_remaining: remaining_open,
    })
}

#[allow(clippy::too_many_arguments)]
async fn finish_end_durable_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    end_state: i16,
    result_or_error: Option<&[u8]>,
    ending_task_policy: Option<i16>,
    cause: i16,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<DurableTurnOutcome, BrokerError> {
    let Some(state) = WorkflowRunState::from_db_code(end_state) else {
        panic!(
            "durable run {}: the engine ends it with state code {end_state}, which is no state",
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
        result_or_error: result_or_error.map(<[u8]>::to_vec),
        ending_task_policy,
        ending_cause: cause,
        operator_reason: None,
        event_data: None,
        limit_locks: EndLimitLocks::TakenByTheEnd,
    };
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_END_WORKFLOW_RUN, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    let written = match end_workflow_run_in(&mut tx, log, &end, deadline).await {
        Ok(written) => written,
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    };
    tx.commit(deadline).await.map_err(BrokerError::from)?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    match written {
        WorkflowRunEndWrite::Ended { .. }
        | WorkflowRunEndWrite::AlreadyEnded { same_state: true } => {
            Ok(match state {
                WorkflowRunState::Completed => DurableTurnOutcome::Completed { steps_recorded },
                WorkflowRunState::Cancelled => DurableTurnOutcome::Cancelled { steps_recorded },
                // Failed and expired ends report a failed turn.
                WorkflowRunState::Failed
                | WorkflowRunState::Expired
                | WorkflowRunState::Active
                | WorkflowRunState::Paused
                | WorkflowRunState::Quarantined
                | WorkflowRunState::Ending
                | WorkflowRunState::QuarantinedWhileEnding
                | WorkflowRunState::QuarantinedWhilePaused => {
                    DurableTurnOutcome::Failed { steps_recorded }
                }
            })
        }
        WorkflowRunEndWrite::RunAbsent => Ok(DurableTurnOutcome::RunAbsent),
        WorkflowRunEndWrite::AlreadyEnded { same_state: false }
        | WorkflowRunEndWrite::LostClaim => Ok(DurableTurnOutcome::LostClaim),
    }
}

async fn quarantine_durable_run(
    pool: &CorePool,
    log: StatementLog,
    begun: &BegunWakeUp,
    detail: &QuarantineDetail,
    steps_recorded: i32,
    notice_pump: Option<&Arc<OpenPools>>,
) -> Result<QuarantineWrite, BrokerError> {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, quarantine::first_statement(), deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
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
    tx.commit(deadline).await.map_err(BrokerError::from)?;
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(written)
}

// ---------------------------------------------------------------------------
// Low-level leaf readers & child cascade delivery
// ---------------------------------------------------------------------------

pub(super) async fn read_clock_and_limit_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(DateTime<Utc>, usize), BrokerError> {
    let rows = query_in(
        tx,
        log,
        &READ_CLOCK_AND_STORED_LIMIT
            .bind()
            .value(&(DEFAULT_STORED_VALUE_LIMIT_BYTES as i64))
            .finish(),
        deadline,
    )
    .await?;
    let Some(row) = rows.first() else {
        return Ok((Utc::now(), DEFAULT_STORED_VALUE_LIMIT_BYTES as usize));
    };
    let db_now: DateTime<Utc> = column(row, &READ_CLOCK_AND_STORED_LIMIT, "db_now")?;
    let limit_i64: i64 = column(row, &READ_CLOCK_AND_STORED_LIMIT, "stored_value_limit")?;
    let limit =
        usize::try_from(limit_i64.max(1)).unwrap_or(DEFAULT_STORED_VALUE_LIMIT_BYTES as usize);
    Ok((db_now, limit))
}

pub(super) async fn load_durable_run_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    for_update: bool,
    deadline: WorkDeadline,
) -> Result<Option<DurableRunRow>, BrokerError> {
    let suffix = if for_update { " FOR UPDATE" } else { "" };
    let sql = format!(
        "SELECT \
             id, root_workflow_run_id, parent_workflow_run_id, \
             workflow_version_id, pending_version_id, state, \
             intended_end, ending_task_policy, depth, origin, \
             open_steps, failed_steps, next_ended_rank, \
             coalesce(segment, 1) AS segment, \
             coalesce(segment_first_seq, 0) AS segment_first_seq, \
             wake_up_state, wake_up_worker_id, wake_up_generation, \
             wake_up_placement, run_limit_id, limit_key_digest, \
             input, result_or_error, end_window_ends_at, {LINEAGE_COLUMNS}, \
             (SELECT sn.name FROM horsies.horsies_schedule_names sn \
              WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM horsies.{run_leaf} r \
         WHERE id = $1 AND retention_class_id = $2{suffix}"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "durable_load_run_row",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Ok(None),
        Err(err) => return Err(BrokerError::from(err)),
    };
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let origin_code: i16 = get_col(row, "durable_load_run_row", "origin")?;
    let Some(origin) = WorkflowOrigin::from_db_code(origin_code) else {
        panic!("durable run {workflow_run_id} has origin {origin_code}, outside its CHECK");
    };
    Ok(Some(DurableRunRow {
        id: get_col(row, "durable_load_run_row", "id")?,
        origin,
        root_workflow_run_id: get_col(row, "durable_load_run_row", "root_workflow_run_id")?,
        parent_workflow_run_id: get_col(row, "durable_load_run_row", "parent_workflow_run_id")?,
        workflow_version_id: get_col(row, "durable_load_run_row", "workflow_version_id")?,
        pending_version_id: get_col(row, "durable_load_run_row", "pending_version_id")?,
        state: get_col(row, "durable_load_run_row", "state")?,
        intended_end: get_col(row, "durable_load_run_row", "intended_end")?,
        ending_task_policy: get_col(row, "durable_load_run_row", "ending_task_policy")?,
        depth: get_col(row, "durable_load_run_row", "depth")?,
        open_steps: get_col(row, "durable_load_run_row", "open_steps")?,
        failed_steps: get_col(row, "durable_load_run_row", "failed_steps")?,
        next_ended_rank: get_col(row, "durable_load_run_row", "next_ended_rank")?,
        segment: get_col(row, "durable_load_run_row", "segment")?,
        segment_first_seq: get_col(row, "durable_load_run_row", "segment_first_seq")?,
        wake_up_state: get_col(row, "durable_load_run_row", "wake_up_state")?,
        wake_up_worker_id: get_col(row, "durable_load_run_row", "wake_up_worker_id")?,
        wake_up_generation: get_col(row, "durable_load_run_row", "wake_up_generation")?,
        wake_up_placement: get_col(row, "durable_load_run_row", "wake_up_placement")?,
        run_limit_id: get_col(row, "durable_load_run_row", "run_limit_id")?,
        limit_key_digest: get_col(row, "durable_load_run_row", "limit_key_digest")?,
        input: get_col(row, "durable_load_run_row", "input")?,
        result_or_error: get_col(row, "durable_load_run_row", "result_or_error")?,
        end_window_ends_at: get_col(row, "durable_load_run_row", "end_window_ends_at")?,
        schedule_name: get_col(row, "durable_load_run_row", "schedule_name")?,
        lineage: RunLineage::of_row(row, "durable_load_run_row")?,
    }))
}

/// The input that the body of `run` receives: the stored input decoded with
/// `codec` under its context (a scheduled run's first segment: its schedule's
/// synthetic root); for a hook workflow run (origin 6), the end hook input
/// text that its stored reference resolves to, in a snapshot of its own (each
/// wake-up resolves it again). Errors: a failed statement (outer); a value
/// that cannot be read, with its cause (inner).
async fn durable_run_input(
    pool: &CorePool,
    log: StatementLog,
    run: &DurableRunRow,
    codec: &dyn ValueCodec,
) -> Result<Result<Vec<u8>, String>, BrokerError> {
    let owner = StoredInputOwner {
        workflow_run_id: run.id,
        root_workflow_run_id: run.root_workflow_run_id,
        origin: run.origin,
        segment: Some(run.segment),
        schedule_name: run.schedule_name.as_deref(),
    };
    match owner.input_form() {
        StoredInputForm::SubjectReference => {
            let text = resolve_end_hook_input_text(pool, log, &run.input, Some(codec)).await?;
            Ok(text.map_err(|cause| cause.to_string()))
        }
        StoredInputForm::Value(context) => {
            Ok(decode_stored_bytes(Some(codec), &run.input, &context)
                .map_err(|cause| cause.to_string()))
        }
    }
}

async fn load_active_segment_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    steps_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    segment_first_seq: i32,
    deadline: WorkDeadline,
) -> Result<Vec<RecordedStepRow>, BrokerError> {
    let sql = format!(
        "SELECT \
             step_seq, kind, state, coalesce(segment, 1) AS segment, \
             task_run_id, child_workflow_run_id, input_digest, \
             due_at, started_at, ended_at, ended_rank, \
             wait_member_step_seqs, remaining_members, \
             inline_attempt_claimed_at, inline_attempt_began_at, \
             inline_attempt_claim_generation, static_input \
         FROM horsies.{steps_leaf} \
         WHERE workflow_run_id = $1 \
           AND retention_class_id = $2 \
           AND step_seq > $3 \
         ORDER BY step_seq ASC"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "durable_load_active_segment_steps",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[&workflow_run_id, &retention_class_id, &segment_first_seq],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Ok(Vec::new()),
        Err(err) => return Err(BrokerError::from(err)),
    };

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let kind_code: i16 = get_col(row, "durable_load_active_segment_steps", "kind")?;
        let state_code: i16 = get_col(row, "durable_load_active_segment_steps", "state")?;
        let kind = DurableStepKind::from_db_code(kind_code).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!("unknown step kind {kind_code}"))
        })?;
        let state = DurableStepState::from_db_code(state_code).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!("unknown step state {state_code}"))
        })?;
        let raw_meta: Option<Vec<u8>> =
            get_col(row, "durable_load_active_segment_steps", "static_input")?;
        let metadata = raw_meta.as_deref().and_then(DurableStepMetadata::decode);
        out.push(RecordedStepRow {
            step_seq: get_col(row, "durable_load_active_segment_steps", "step_seq")?,
            kind,
            state,
            segment: get_col(row, "durable_load_active_segment_steps", "segment")?,
            task_run_id: get_col(row, "durable_load_active_segment_steps", "task_run_id")?,
            child_workflow_run_id: get_col(
                row,
                "durable_load_active_segment_steps",
                "child_workflow_run_id",
            )?,
            input_digest: get_col(row, "durable_load_active_segment_steps", "input_digest")?,
            due_at: get_col(row, "durable_load_active_segment_steps", "due_at")?,
            started_at: get_col(row, "durable_load_active_segment_steps", "started_at")?,
            ended_at: get_col(row, "durable_load_active_segment_steps", "ended_at")?,
            ended_rank: get_col(row, "durable_load_active_segment_steps", "ended_rank")?,
            wait_member_step_seqs: get_col(
                row,
                "durable_load_active_segment_steps",
                "wait_member_step_seqs",
            )?,
            remaining_members: get_col(
                row,
                "durable_load_active_segment_steps",
                "remaining_members",
            )?,
            inline_attempt_claimed_at: get_col(
                row,
                "durable_load_active_segment_steps",
                "inline_attempt_claimed_at",
            )?,
            inline_attempt_began_at: get_col(
                row,
                "durable_load_active_segment_steps",
                "inline_attempt_began_at",
            )?,
            inline_attempt_claim_generation: get_col(
                row,
                "durable_load_active_segment_steps",
                "inline_attempt_claim_generation",
            )?,
            metadata,
        });
    }
    Ok(out)
}

async fn load_active_segment_outcomes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    outcomes_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    segment_first_seq: i32,
    deadline: WorkDeadline,
) -> Result<Vec<RecordedStepOutcomeRow>, BrokerError> {
    let sql = format!(
        "SELECT \
             o.step_seq, o.outcome_kind, o.error_code_id, ec.code AS error_code, \
             o.envelope, o.signal_seq \
         FROM horsies.{outcomes_leaf} o \
         LEFT JOIN horsies.horsies_error_codes ec ON ec.error_code_id = o.error_code_id \
         WHERE o.workflow_run_id = $1 \
           AND o.retention_class_id = $2 \
           AND o.step_seq > $3 \
         ORDER BY o.step_seq ASC"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        "durable_load_active_segment_outcomes",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[&workflow_run_id, &retention_class_id, &segment_first_seq],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(err) if is_undefined_table(&err) => return Ok(Vec::new()),
        Err(err) => return Err(BrokerError::from(err)),
    };
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(RecordedStepOutcomeRow {
            step_seq: get_col(row, "durable_load_active_segment_outcomes", "step_seq")?,
            outcome_kind: get_col(row, "durable_load_active_segment_outcomes", "outcome_kind")?,
            error_code_id: get_col(row, "durable_load_active_segment_outcomes", "error_code_id")?,
            error_code: get_col(row, "durable_load_active_segment_outcomes", "error_code")?,
            envelope: get_col(row, "durable_load_active_segment_outcomes", "envelope")?,
            signal_seq: get_col(row, "durable_load_active_segment_outcomes", "signal_seq")?,
        });
    }
    Ok(out)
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
    let mut by_child: BTreeMap<Uuid, ChildCascadeAction> = BTreeMap::new();
    for &action in cascades {
        let cid = match action {
            ChildCascadeAction::Pause { child_run_id }
            | ChildCascadeAction::Resume { child_run_id }
            | ChildCascadeAction::Cancel { child_run_id, .. } => child_run_id,
        };
        by_child.insert(cid, action);
    }
    let child_ids: Vec<Uuid> = by_child.keys().copied().collect();

    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let res = async {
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

        for (cid, action) in by_child {
            let Some(child_run) = load_durable_run_row_in(
                &mut tx,
                log,
                run_leaf,
                cid,
                retention_class_id,
                false,
                deadline,
            )
            .await?
            else {
                continue;
            };
            if child_run.state >= 7 {
                continue;
            }
            let (command, policy): (i16, Option<i16>) = match action {
                ChildCascadeAction::Pause { .. } => (8, None),
                ChildCascadeAction::Resume { .. } => (7, None),
                ChildCascadeAction::Cancel { policy, .. } => (3, Some(policy)),
            };
            let _ = execute_in(
                &mut tx,
                log,
                &INSERT_INBOX_COMMAND
                    .bind()
                    .value(&cid)
                    .value(&command)
                    .value(&policy)
                    .finish(),
                deadline,
            )
            .await?;

            if matches!(child_run.state, 1 | 2 | 4) {
                let eff_ver = child_run
                    .pending_version_id
                    .unwrap_or(child_run.workflow_version_id);
                let rrows = query_in(
                    &mut tx,
                    log,
                    &RESOLVE_WORKFLOW_WAKE_UP_ROUTE
                        .bind()
                        .value(&eff_ver)
                        .value(&child_run.wake_up_placement)
                        .finish(),
                    deadline,
                )
                .await?;
                if let Some(rrow) = first_row(rrows) {
                    let route_id: i32 = column(&rrow, &RESOLVE_WORKFLOW_WAKE_UP_ROUTE, "route_id")?;
                    let prio: i16 =
                        column(&rrow, &RESOLVE_WORKFLOW_WAKE_UP_ROUTE, "wake_up_priority")?;
                    let _ = query_in(
                        &mut tx,
                        log,
                        &CALL_ARM_WAKE_UP
                            .bind()
                            .value(&cid)
                            .value(&retention_class_id)
                            .value(&route_id)
                            .value(&prio)
                            .value(&db_now)
                            .value(&child_run.run_limit_id)
                            .value(&child_run.limit_key_digest)
                            .finish(),
                        deadline,
                    )
                    .await?;
                }
            }
        }
        Ok::<(), BrokerError>(())
    }
    .await;

    match res {
        Ok(()) => {
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            Ok(())
        }
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            Err(err)
        }
    }
}

fn compute_limit_key_digest(
    scope_code: i16,
    limit_name: &str,
    creating_run_id: Uuid,
    input_field_value: Option<&str>,
) -> Result<Uuid, DurableBodyError> {
    let scope = RunLimitScope::from_i16(scope_code).map_err(|err| {
        DurableBodyError::Broker(BrokerError::HistoryReadContract(err.to_string()))
    })?;
    match scope {
        RunLimitScope::WholeLimit => Ok(whole_limit_key_digest(limit_name)),
        RunLimitScope::CreatingRun => Ok(creating_run_limit_key_digest(creating_run_id)),
        RunLimitScope::InputField => {
            let Some(val) = input_field_value else {
                return Err(DurableBodyError::InvalidCall(format!(
                    "run limit {limit_name:?} requires an input-field key value"
                )));
            };
            Ok(input_field_limit_key_digest(
                limit_name,
                "key",
                val.as_bytes(),
            ))
        }
    }
}

fn get_col<T>(
    row: &tokio_postgres::Row,
    statement: &'static str,
    col: &'static str,
) -> Result<T, BrokerError>
where
    T: for<'a> tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column: col,
            cause,
        })
    })
}

/// Whether the end window of the run's end request has passed while the run
/// is active or paused (the states whose wake-up applies the window).
fn end_window_passed(run: &DurableRunRow, db_now: DateTime<Utc>) -> bool {
    let window_passed = run
        .end_window_ends_at
        .is_some_and(|ends_at| ends_at <= db_now);
    let applies = matches!(
        WorkflowRunState::from_db_code(run.state),
        Some(WorkflowRunState::Active | WorkflowRunState::Paused)
    );
    window_passed && applies
}

/// The state change cause of a run that its code ends: after an accepted end
/// request it is its own cause, else the return.
fn return_end_cause(intended_end: i16) -> WorkflowStateChangeCause {
    match WorkflowRunState::from_db_code(intended_end) {
        Some(WorkflowRunState::Cancelled) => WorkflowStateChangeCause::EndingByCodeAfterEndRequest,
        // Completed and failed returns; the other codes are not an intended end of a return.
        Some(
            WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Expired
            | WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::QuarantinedWhilePaused,
        )
        | None => WorkflowStateChangeCause::EndingByReturn,
    }
}

/// The earliest of a wait's due time and the run's end window: the next timer.
/// The facts of a suspend: the steps the wake-up recorded and its next
/// timer.
struct SuspendFacts {
    steps_recorded: i32,
    next_due_at: Option<DateTime<Utc>>,
}

/// The end of a turn whose body suspended at `sig`: with the window
/// `linger` open, the linger reading decides whether the wake-up keeps its
/// claim (nothing is committed); otherwise the suspend commits now.
async fn suspend_or_linger(
    pool: &CorePool,
    log: StatementLog,
    steps_leaf: &str,
    begun: &BegunWakeUp,
    linger: LingerWindow,
    sig: &DurableSuspendSignal,
    facts: SuspendFacts,
) -> Result<DurableTurnOutcome, BrokerError> {
    let reading = match linger {
        LingerWindow::Open => read_linger(pool, log, steps_leaf, begun, sig.step_seq).await?,
        LingerWindow::Closed => LingerReading::Suspend,
    };
    match reading {
        LingerReading::Linger(wait) => Ok(DurableTurnOutcome::Lingering {
            steps_recorded: facts.steps_recorded,
            next_due_at: facts.next_due_at,
            wait,
        }),
        LingerReading::Suspend => {
            let _released: WakeUpReleaseOutcome = suspend_wake_up(
                pool,
                log,
                &SuspendWakeUpRequest {
                    workflow_run_id: begun.workflow_run_id,
                    retention_class_id: begun.retention_class_id,
                    worker_id: begun.worker_id,
                    claim_generation: begun.claim_generation,
                    steps_recorded: facts.steps_recorded,
                    next_due_at: facts.next_due_at,
                    next_route_id: None,
                },
            )
            .await?;
            Ok(DurableTurnOutcome::Suspend {
                steps_recorded: facts.steps_recorded,
                next_due_at: facts.next_due_at,
            })
        }
    }
}

fn earliest_due(
    wait_due: Option<DateTime<Utc>>,
    end_window_ends_at: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    match (wait_due, end_window_ends_at) {
        (Some(due), Some(window)) => Some(due.min(window)),
        (Some(due), None) => Some(due),
        (None, window) => window,
    }
}
