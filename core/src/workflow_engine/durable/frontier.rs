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
//! - A frontier decides the commands to its child runs (`Pause`, `Resume`,
//!   `Cancel`) and holds no lock of a child. They are delivered after its
//!   commit (`crate::workflow_engine::child_cascade`).
//! - Active-segment step loading queries `WHERE step_seq > $segment_first_seq`
//!   so replay cost is strictly `O(segment)`.

use crate::workflow_engine::durable::invalid_call::{
    refused_by_codec, step_input_failure, InvalidDurableCall, StepHandleArgument,
};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::broker::claims::{is_undefined_table, load_retention_classes_on, retention_leaf_name};
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, execute_unnamed_in, first_row, one_row, query_in, query_on,
    query_unnamed_in, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::NoticePump;
use crate::broker::pools::OpenPools;
use crate::broker::registries::HookTargetSpec;
use crate::broker::registries::WorkflowRunDeadline;
use crate::broker::terminalization::{end_task_runs_in_tx, EndBatchOptions, EndTaskRunItem};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{
    AttemptEndedBy, BuiltInCode, DeadlineCause, EndingTaskPolicy, QuarantineReason,
    WorkflowEventKind,
};
use crate::catalog::{DeployCode, WorkflowOrigin, WorkflowRunState, WorkflowStateChangeCause};
use crate::core::defaults::{
    DEFAULT_STORED_VALUE_LIMIT_BYTES, LOCK_NS_LIMIT_KEY, LOCK_NS_WORKFLOW_RUN,
    MAX_STEPS_PER_SEGMENT_MAXIMUM, STOP_STEPS_MAXIMUM, WORKFLOW_TREE_DEPTH_MAXIMUM,
};
use crate::core::history::enqueue::TaskSendDeadline;
use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::core::history::identity::key_text::CanonicalKeyText;
use crate::core::history::identity::keys::input_field_limit_key_digest;
use crate::core::history::identity::uuid7::mint_task_id;
use crate::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, RECORDED_VALUE_MAXIMUM,
};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use crate::host::hosted_steps::CodeAccess;
use crate::host::{DurableBody, DurableContextHandle, HostedCode};
use crate::refusal::BoundedText;
use crate::test_runtime::{crash_site, CrashPoint};
use crate::worker::executor::child_host::{WakeUpBodyScope, WakeUpTime};
use crate::worker::executor::protocol::WakeUpPhase;
use crate::worker::executor::wake_up_host::{
    SuspendLinger, WakeUpBodyDecision, WakeUpPhaseTracker, WakeUpWorkBell,
};
use crate::workflow_engine::args_merge::encode_step_error_envelope;
use crate::workflow_engine::child_cascade::{
    deliver_child_cascades, ChildCascades, ChildCommand, ParentRun,
};
use crate::workflow_engine::durable::body_panic::{
    run_body_to_its_end, settle_ended_body, CaughtBody,
};
use crate::workflow_engine::durable::database_step::{
    execute_database_step, DatabaseStepBodyError, DatabaseStepCall, DatabaseStepConfig,
    DatabaseStepOutcome, DatabaseStepRequest, DatabaseStepTarget, DatabaseStepTx,
};
use crate::workflow_engine::durable::inline_step::{
    execute_inline_step, reconcile_lost_inline_steps_in_tx, InlineAttemptFacts,
    InlineStepBodyError, InlineStepConfig, InlineStepOutcome, InlineStepRequest, LostInlineLeaves,
    LostInlineRun, RunStepCounters, WakeUpOfInlineStep,
};
use crate::workflow_engine::durable::linger::{read_linger, LingerReading, LingerWindow};
use crate::workflow_engine::durable::origin::{
    load_root_origin_on, OriginFacts, RunLineage, WorkflowRunOrigin, LINEAGE_COLUMNS,
};
use crate::workflow_engine::durable::registry_cache::DurableRegistryCache;
use crate::workflow_engine::durable::replay::{
    compute_durable_input_digest, compute_sleep_input_digest, decode_recorded_id,
    decode_recorded_now, decode_segment_refusal, encode_recorded_id, encode_recorded_now,
    encode_segment_refusal, is_patch_marker_payload, DurableReplayOp, PatchAtCursor,
    RecordedStepOutcomeRow, RecordedStepRow, ReplayCursor, ReplayDecision, ReplayMismatch,
    PATCH_MARKER_PAYLOAD, SEGMENT_REFUSAL_NAME, USER_RECORD_NAME,
};
use crate::workflow_engine::durable::run_stop_watch::RunStopWatch;
use crate::workflow_engine::durable::segments::{
    commit_new_segment, NewSegmentError, NewSegmentRequest, SegmentTransitionOutcome,
};
use crate::workflow_engine::durable::step_deadline::{
    child_timing, first_wake_up_due, resolve_child_deadline, resolve_step_deadline, step_timing,
    NoTimeToBegin,
};
use crate::workflow_engine::durable::step_definitions::{require_step_listed_in, StepDefinition};
use crate::workflow_engine::durable::step_hooks::{
    open_steps_with_work, read_step_hook_plan_in, steps_ended_since,
};
use crate::workflow_engine::durable::step_hooks::{
    read_declared_step_hook_plan_in, resolve_step_end_hooks, StepCall,
};
use crate::workflow_engine::durable::steps_between_attempts::{
    end_step_between_attempts_in, EndByWakeUp, StepBetweenAttempts,
};
use crate::workflow_engine::durable::version_move::{
    end_wake_up_of_unsettled_move, settle_move_replay, MoveReplay, UnsettledMove,
};
use crate::workflow_engine::durable::waits::{
    delete_member_answers_in_tx, lock_open_wait_targets_in_phase1, settle_open_wait_in_phase1,
    Phase1Counters, Phase1Wait, WaitInboxItem,
};
use crate::workflow_engine::durable::{
    insert_durable_workflow_event_in, lookup_engine_error_code_id_in, lookup_error_code_id_in,
    persist_durable_publish_in_tx, refuse_undeclarable_end_code, stored_error_code_of,
    ChildRefusal, ChildStart, DurableBodyError, DurableBodyResult, DurableHandle,
    DurablePublishWrite, DurableRecordSubtype, DurableStepKind, DurableStepMetadata,
    DurableStepOutcome, DurableStepState, DurableSuspendReason, DurableSuspendSignal,
    DurableTurnOutcome, DurableWorkflowEvent, HeldRunNotActive, StartedChild,
    ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING, ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
    ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
};
use crate::workflow_engine::engine_clock::{
    read_clock_and_stored_value_limit_in, READ_ENGINE_CLOCK,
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
use crate::workflow_engine::limit_keying::{RegisteredLimitColumns, ScopeKey, TargetRunLimit};
use crate::workflow_engine::quarantine::{
    self, quarantine_run_in, CodePlace, DetailTarget, QuarantineDetail, QuarantineRequest,
    QuarantineWrite, StepCallKind, StepDefinitionMiss, UnreadableRecord, WakeUpFence,
};
use crate::workflow_engine::run_ending::{ending_command_policy, EndingFacts, EnterEndingAnswer};
use crate::workflow_engine::start::ChildRunDeadline;
use crate::workflow_engine::step_events::{
    record_durable_step_change_in, record_step_changes_in, step_change_has_own_event,
    StepEventScope, StepStateChange,
};
use crate::workflow_engine::steps::child_entry_deadline;
use crate::workflow_engine::stop_notices::owe_stop_notices_in;
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use crate::workflow_engine::wake_up::{
    suspend_before_inline_retry, suspend_wake_up, yield_wake_up, BegunWakeUp, CleanReleaseOutcome,
    SuspendWakeUpRequest, WakeUpReleaseOutcome, YieldWakeUpRequest,
};

mod changed_input;
pub(crate) mod dry_replay;
mod phase1;
use phase1::{
    phase1_reconcile_in_tx, start_phase1_step_hooks_in, Phase1Input, Phase1Output, Phase1Result,
};
pub(crate) use phase1::{resolve_step_cancel_cause_in, CancelledStepSubject};

// ---------------------------------------------------------------------------
// Prepared SQL Statements
// ---------------------------------------------------------------------------

static LOCK_WORKFLOW_RUN_EXCL: TypedStatement = TypedStatement::new(
    "durable_frontier_lock_workflow_run_excl",
    "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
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

static LOAD_VERSION_META: TypedStatement = TypedStatement::new(
    "durable_frontier_load_version_meta",
    "SELECT \
         wv.workflow_version_id, \
         wf.workflow_id, \
         wf.name AS workflow_name \
     FROM horsies.horsies_workflow_versions wv \
     JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     WHERE wv.workflow_version_id = $1",
    &[ParameterType::Int4],
);

/// The claim time of the wake-up entry of a run, when the entry is claimed by
/// the worker and the generation of the begun wake-up (`claimed_at` is
/// present in state 2: CHECK `horsies_wake_up_queue_claimed_at_by_state`).
static READ_WAKE_UP_CLAIMED_AT: TypedStatement = TypedStatement::new(
    "durable_frontier_read_wake_up_claimed_at",
    "SELECT claimed_at FROM horsies.horsies_wake_up_queue \
     WHERE workflow_run_id = $1 AND state = 2 AND worker_id = $2 AND claim_generation = $3",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

/// Whether the run has accepted a stop that its wake-up has not applied: a
/// cancel or a fail command in its inbox (commands 3 and 5), or a deadline in
/// the past.
static READ_STOP_ACCEPTED: TypedStatement = TypedStatement::new(
    "durable_frontier_read_stop_accepted",
    "SELECT (EXISTS ( \
                 SELECT 1 FROM horsies.horsies_workflow_run_inbox \
                 WHERE workflow_run_id = $1 AND kind = 4 AND command IN (3, 5)) \
             OR coalesce((SELECT deadline <= horsies.horsies_now() \
                          FROM horsies.horsies_workflow_runs \
                          WHERE id = $1 AND retention_class_id = $2), false)) AS stop_accepted",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static LOAD_INBOX_ITEMS: TypedStatement = TypedStatement::new(
    "durable_frontier_load_inbox",
    "SELECT seq, kind, step_seq, outcome_kind, signal_seq, command, ending_task_policy, other_run_id \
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
             NULL, NULL, NULL, NULL, (SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r WHERE r.id = $2 AND r.retention_class_id = $13), \
             $4, $5, $15, $6, $7, \
             $8, $9, NULL, $10, NULL, \
             NULL, $11, $12, $13, 4::smallint, \
             NULL, NULL, $16, 1::smallint, $14, \
             horsies.horsies_span_carrier((SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r WHERE r.id = $2 AND r.retention_class_id = $13), horsies.horsies_step_span_id($2, $9)), \
             NULL \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq \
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
             int4send(ins.step_seq), \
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
             run_trace_id, run_span_id, \
             started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
             pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, \
             wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, \
             parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, \
             segment_first_seq, wake_up_worker_id, pending_version_id, run_limit_id, \
             started_by_step_seq, hook_of_step_seq, schedule_name_id, skipped_before, \
             state, pause_reason, quarantine_reason, intended_end, form, depth, \
             wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, \
             build_stage, origin, hook_index, fired_by, ending_task_policy, ending_cause, \
             retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, \
             state_change_seq \
         ) VALUES ( \
             $1, $2, $3, $4, NULL, \
             $5, NULL, NULL, \
             NULL, NULL, NULL, (SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r WHERE r.id = $3 AND r.retention_class_id = $16), \
             (SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r WHERE r.id = $3 AND r.retention_class_id = $16), horsies.horsies_mint_span_id(), \
             $6, $7, NULL, NULL, $18, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, $8, NULL, \
             $9, 0, 0, 1, $10, \
             $11, NULL, NULL, $12, \
             NULL, NULL, NULL, NULL, \
             1::smallint, NULL, NULL, NULL, $13, $14, \
             1::smallint, 0::smallint, 0::smallint, 1::smallint, \
             $15, 3::smallint, NULL, NULL, NULL, NULL, \
             $16, $17, NULL, NULL, NULL, horsies.horsies_span_carrier((SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r WHERE r.id = $3 AND r.retention_class_id = $16), horsies.horsies_step_span_id($3, $9)), 1 \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, parent_workflow_run_id, origin, form, workflow_version_id, started_at, parent_step_seq \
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
             int4send(ins.parent_step_seq), \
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
         stop_requested_at = greatest($2, begun_at) \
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

// ---------------------------------------------------------------------------
// Public request & option types
// ---------------------------------------------------------------------------

/// Whether the run of a wake-up has its end, for a caller that gives up on the
/// wake-up. The engine tells it before it waits for work that the body left: while
/// that work goes on, the engine gives no report.
#[derive(Debug, Clone, Default)]
pub(crate) struct RunEndNote(Arc<AtomicBool>);

impl RunEndNote {
    pub(crate) fn tell(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub(crate) fn run_has_its_end(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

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
    /// Rings when work came for the run while its body runs.
    pub work_came: WakeUpWorkBell,
    /// The cancel grace of the wake-up policy: the time that the work which the
    /// body left has to end.
    pub cancel_grace: Duration,
    /// The pools of the notice pump, poked after committing notices.
    pub(crate) notice_pump: Arc<OpenPools>,
    /// The worker's hook target ids for this database, shared by its wake-ups.
    pub hook_targets: Arc<HookTargetCache>,
    /// Shared cache of retention class ids and published value name ids for
    /// durable context wire calls.
    pub(crate) registry_cache: Arc<DurableRegistryCache>,
    /// Until when a suspend at awaited steps in flight keeps the claim
    /// ([`LingerWindow::OpenUntil`]). With [`LingerWindow::Closed`] it commits.
    pub linger: LingerWindow,
    /// The steps that the earlier turns of this wake-up recorded: a wake-up
    /// that lingered runs the engine again, and every count that this turn
    /// reports and writes is the count of the whole wake-up.
    pub steps_recorded_before: i32,
    /// Where the engine tells that the run has its end.
    pub(crate) run_end: RunEndNote,
}

#[cfg(test)]
impl DurableRunOptions {
    /// The options of a test wake-up on the database of `url`: the engine
    /// defaults and the pools of that database as the notice pump.
    pub(crate) fn for_test_url(url: &str) -> Self {
        Self {
            max_steps_per_segment: crate::core::defaults::DEFAULT_MAX_STEPS_PER_SEGMENT as i32,
            codec: Arc::new(crate::core::value_codec::NoValueCodec),
            wake_up_time_limit: Duration::from_secs(30),
            phase: WakeUpPhaseTracker::default(),
            cancel: CancellationToken::new(),
            work_came: WakeUpWorkBell::default(),
            cancel_grace: Duration::from_micros(
                crate::workflow_engine::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS,
            ),
            notice_pump: crate::broker::pools::open_pools_with_held_pump_for_test_url(url),
            hook_targets: Arc::new(HookTargetCache::new()),
            registry_cache: Arc::new(DurableRegistryCache::new()),
            linger: LingerWindow::Closed,
            steps_recorded_before: 0,
            run_end: RunEndNote::default(),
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
    /// The canonical key text of the target's run limit when the limit is
    /// keyed by an input field. Only the parser (`canonical_key_text` /
    /// `canonical_key_text_of_value`) constructs a [`CanonicalKeyText`].
    /// `None` for a target whose limit has another scope or that names no
    /// limit.
    pub limit_key_json: Option<CanonicalKeyText>,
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
            limit_key_json: None,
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
    /// The canonical key text of the target's run limit when the limit is
    /// keyed by an input field. Only the parser (`canonical_key_text` /
    /// `canonical_key_text_of_value`) constructs a [`CanonicalKeyText`].
    /// `None` for a target whose limit has another scope or that names no
    /// limit.
    pub limit_key_json: Option<CanonicalKeyText>,
    /// The step's end hooks (0 to `HOOKS_PER_SUBJECT_MAXIMUM` targets), written
    /// as target ids with the step row.
    pub end_hooks: Vec<HookTargetSpec>,
    /// The run deadline override of the child workflow run, resolved at its due
    /// time; `ChildRunDeadline::OfVersion` takes the child version's run
    /// deadline. Not part of the call's identity.
    pub deadline: ChildRunDeadline,
}

impl DurableChildRequest {
    pub fn new(workflow_name: impl Into<String>, plain_input: Vec<u8>) -> Self {
        Self {
            workflow_name: workflow_name.into(),
            version: None,
            plain_input,
            priority_override: None,
            when_parent_ends: ChildAtParentEnd::Cancel,
            limit_key_json: None,
            end_hooks: Vec::new(),
            deadline: ChildRunDeadline::OfVersion,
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

/// The slot of one `record_begin`: the step that its `record_finish` stores.
/// It is not `Clone`, so one begin has one finish.
#[derive(Debug, PartialEq, Eq)]
pub struct RecordSlot {
    step_seq: i32,
}

/// What `record_begin` answers.
#[derive(Debug, PartialEq, Eq)]
pub enum RecordBegun {
    /// The value was recorded in an earlier wake-up. The host computes nothing.
    Recorded(DurableStepOutcome),
    /// A new step: the host runs its compute function and ends the call with
    /// `record_finish`.
    ComputeNow(RecordSlot),
}

/// What the host's compute function did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordComputed {
    /// The plain bytes of the computed value.
    Value(Vec<u8>),
    /// The compute function raised.
    Raised {
        error_type: BoundedText,
        message: BoundedText,
    },
}

/// Report returned by [`run_durable_wake_up`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableWakeUpReport {
    pub outcome: DurableTurnOutcome,
    /// The active segment that the wake-up loaded at its start. A new
    /// segment that the turn began is in [`DurableTurnOutcome::NewSegment`].
    pub segment: SegmentLoad,
}

/// The active segment that a wake-up loaded at its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentLoad {
    /// Phase 1 loaded the run's active segment.
    Loaded {
        /// The number of the segment.
        segment: i32,
        /// The step number below the segment's first step: the segment holds
        /// the steps above it (`step_seq > first_seq`).
        first_seq: i32,
        /// The steps of the segment that phase 1 read from PostgreSQL.
        loaded_steps: usize,
    },
    /// The wake-up ended before it loaded a segment: the retention class of
    /// the run, the run or the wake-up's claim was gone.
    NotLoaded,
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
    /// Whether the wake-up wrote the end of its run. Pure.
    fn is_the_end_of_the_run(&self) -> bool {
        matches!(
            self.to_turn_end(),
            DurableTurnEnd::CommittedByEngine(WakeUpBodyDecision::WorkflowRunEnded { .. })
        )
    }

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
            | Self::RunPausedAtNewSegment { steps_recorded }
            | Self::RunPausedAtCall { steps_recorded }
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
            Self::WakeUpTimeLimit { .. }
            | Self::LostClaim
            | Self::RunEndedInAnotherState
            | Self::WakeUpAbsent
            | Self::RunEndedAtRelease
            | Self::RunAbsent => DurableTurnEnd::NotReached,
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
    /// The trace of the run's start; every step of the run copies it.
    pub(super) trace_id: Option<Uuid>,
    pub(super) trace_carrier: Option<String>,
    /// The name of the schedule that fired the run (origin 2).
    pub(super) schedule_name: Option<String>,
    /// The lineage columns that the run's origin reads.
    pub(super) lineage: RunLineage,
}

impl DurableRunRow {
    /// Whether the run's wake-up is the claimed and begun wake-up `begun`:
    /// the fence of every write of a wake-up. Pure.
    pub(super) fn is_claimed_by(&self, begun: &BegunWakeUp) -> bool {
        self.wake_up_state == 2
            && self.wake_up_worker_id == Some(begun.worker_id)
            && self.wake_up_generation == Some(begun.claim_generation)
    }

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

impl LeafNames {
    /// The run of the wake-up `begun` as the parent of its child runs. Pure.
    fn parent_run(&self, begun: &BegunWakeUp) -> ParentRun<'_> {
        ParentRun {
            run: WorkflowRunLocation {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
            },
            run_leaf: &self.run_leaf,
        }
    }

    /// The scope of the step change events that the wake-up `begun` writes.
    pub(super) fn step_event_scope<'leaf>(
        &'leaf self,
        begun: &BegunWakeUp,
    ) -> StepEventScope<'leaf> {
        self.step_event_scope_of(
            WorkflowRunLocation {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
            },
            begun.claim_generation,
        )
    }

    /// The scope of the step change events that the wake-up of the claim
    /// generation `wake_up_generation` writes for the run `run`.
    pub(super) fn step_event_scope_of<'leaf>(
        &'leaf self,
        run: WorkflowRunLocation,
        wake_up_generation: i64,
    ) -> StepEventScope<'leaf> {
        StepEventScope {
            events_leaf: &self.events_leaf,
            workflow_run_id: run.workflow_run_id,
            retention_class_id: run.retention_class_id,
            wake_up_generation,
        }
    }
}

// ---------------------------------------------------------------------------
// DurableContext passed into durable function bodies
// ---------------------------------------------------------------------------

/// The end of a task step that failed at its start, so it has no task run.
struct TaskStepEndedAtStart {
    step_seq: i32,
    input_digest: Uuid,
    /// The database time of the start, which is the end too.
    ended_at: DateTime<Utc>,
    ended_rank: i32,
    code: &'static str,
    message: String,
}

/// A refusal of `new_segment` whose record is not written yet: the step that
/// the refused call took and the open steps that it met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StagedSegmentRefusal {
    pub(super) step_seq: i32,
    pub(super) open_steps: i32,
}

/// The error of a `new_segment` call that met `open_steps` open steps. Pure.
fn segment_refusal_of(open_steps: i32) -> DurableBodyError {
    DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps { open_steps })
}

/// The quarantine of a record of a refused `new_segment` that cannot be read.
fn unreadable_segment_refusal(step_seq: i32) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::record_unreadable(
        UnreadableRecord::RecordedValue,
        &format!("recorded refusal of new_segment at step {step_seq} is unreadable"),
    ))
}

/// The wake-up facts of a context: a begun wake-up under its claim, or a dry
/// replay, which holds no wake-up and writes nothing.
#[derive(Debug, Clone)]
pub(super) enum ContextWakeUp {
    /// A begun wake-up under its claim, with the time it was claimed.
    Claimed {
        begun: BegunWakeUp,
        claimed_at: DateTime<Utc>,
    },
    /// A dry replay of `run`.
    DryReplay { run: WorkflowRunLocation },
}

/// The claim facts of a claimed wake-up that a context method uses.
#[derive(Debug, Clone, Copy)]
pub(super) struct ClaimedContextWakeUp<'a> {
    pub(super) begun: &'a BegunWakeUp,
    pub(super) claimed_at: DateTime<Utc>,
}

impl ContextWakeUp {
    /// The run that the context serves.
    pub(super) fn location(&self) -> WorkflowRunLocation {
        match self {
            Self::Claimed { begun, .. } => WorkflowRunLocation {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
            },
            Self::DryReplay { run } => *run,
        }
    }

    pub(super) fn workflow_run_id(&self) -> Uuid {
        self.location().workflow_run_id
    }

    pub(super) fn retention_class_id(&self) -> i16 {
        self.location().retention_class_id
    }

    /// Whether this context is a dry replay: it holds no claim and writes
    /// nothing.
    pub(super) fn is_dry_replay(&self) -> bool {
        matches!(self, Self::DryReplay { .. })
    }

    /// The claim of the wake-up; `None` for a dry replay.
    pub(super) fn claimed(&self) -> Option<ClaimedContextWakeUp<'_>> {
        match self {
            Self::Claimed { begun, claimed_at } => Some(ClaimedContextWakeUp {
                begun,
                claimed_at: *claimed_at,
            }),
            Self::DryReplay { .. } => None,
        }
    }

    /// The fence of the wake-up's claim; `None` for a dry replay.
    pub(super) fn fence(&self) -> Option<WakeUpFence> {
        self.claimed().map(|claim| WakeUpFence {
            worker_id: claim.begun.worker_id,
            claim_generation: claim.begun.claim_generation,
        })
    }

    /// The generation of the wake-up's claim; `None` for a dry replay.
    pub(super) fn generation(&self) -> Option<i64> {
        self.claimed().map(|claim| claim.begun.claim_generation)
    }

    /// The begun wake-up; panics for a dry replay, which holds no wake-up.
    pub(super) fn begun(&self) -> &BegunWakeUp {
        match self {
            Self::Claimed { begun, .. } => begun,
            Self::DryReplay { run } => panic!(
                "defect: dry replay of workflow run {} read its wake-up, which it has none",
                run.workflow_run_id
            ),
        }
    }

    /// The claim facts; panics for a dry replay, which holds no claim.
    pub(super) fn claimed_facts(&self, what: &str) -> ClaimedContextWakeUp<'_> {
        self.claimed().unwrap_or_else(|| {
            panic!(
                "defect: dry replay of workflow run {} tried to {what}, which needs a wake-up \
                 claim",
                self.workflow_run_id()
            )
        })
    }

    /// The claim generation for a write; panics for a dry replay.
    pub(super) fn claimed_generation(&self, what: &str) -> i64 {
        self.claimed_facts(what).begun.claim_generation
    }
}

/// Live deterministic execution context passed to a durable function body
/// during one begun wake-up turn.
pub struct DurableContext {
    pub(super) pool: Arc<CorePool>,
    pub(super) log: StatementLog,
    pub(super) codec: Arc<dyn ValueCodec>,
    pub(super) leaves: LeafNames,
    pub(super) wake_up: ContextWakeUp,
    pub(super) version_meta: VersionMeta,
    pub(super) root_workflow_run_id: Uuid,
    pub(super) depth: i16,
    /// The trace of the run's start; every step of the run copies it.
    pub(super) trace_id: Option<Uuid>,
    pub(super) trace_carrier: Option<String>,
    pub(super) stored_value_limit: usize,
    pub(super) decoded_input: Vec<u8>,
    pub(super) cursor: ReplayCursor,
    pub(super) open_steps: i32,
    pub(super) failed_steps: i32,
    pub(super) next_ended_rank: i32,
    pub(super) phase: WakeUpPhaseTracker,
    pub(super) wake_up_deadline: Instant,
    pub(super) cancel: CancellationToken,
    pub(super) work_came: WakeUpWorkBell,
    /// The scope of the body: it holds the work of the body, of its calls and of
    /// its inline steps.
    pub(super) work: Arc<WakeUpBodyScope>,
    pub(super) notice_pump: Arc<OpenPools>,
    pub(super) emitted_notices: bool,
    pub(super) hook_targets: Arc<HookTargetCache>,
    pub(super) registry_cache: Arc<DurableRegistryCache>,
    /// The version move that this wake-up replays, if any.
    pub(super) version_move: MoveReplay,
    /// The step of a `record_begin` that awaits its `record_finish`.
    pub(super) pending_record: Option<i32>,
    /// The refusals of `new_segment` whose records are not written yet, in the
    /// order of their steps. A refusal takes its step when the call refuses;
    /// the next call writes the records, or the end of the body does. The
    /// step cap of the segment bounds the list.
    pub(super) staged_segment_refusals: Vec<StagedSegmentRefusal>,
    /// Who made the run.
    origin: WorkflowRunOrigin,
    /// Who made the root run of the run's tree (the run's own origin for a
    /// root run).
    root_origin: WorkflowRunOrigin,
}

impl DurableContext {
    /// The connection pool of the wake-up.
    pub(crate) fn pool(&self) -> Arc<CorePool> {
        Arc::clone(&self.pool)
    }

    /// The statement log of the wake-up.
    pub(crate) fn statement_log(&self) -> StatementLog {
        self.log
    }

    /// The value codec of the app.
    pub(crate) fn value_codec(&self) -> Arc<dyn ValueCodec> {
        Arc::clone(&self.codec)
    }

    /// The pools of the wake-up child, as the notice pump holds them.
    pub(crate) fn open_pools(&self) -> Arc<OpenPools> {
        Arc::clone(&self.notice_pump)
    }

    /// The shared registry cache of retention classes and published value names.
    pub(crate) fn registry_cache(&self) -> &Arc<DurableRegistryCache> {
        &self.registry_cache
    }

    /// The last step number that the cursor gave, when nothing holds it: no
    /// step row of the journal, no refusal of `new_segment` that waits for its
    /// record, and no recorded value that waits for its end. `None`: the
    /// journal has no hole at its end. Pure.
    pub(crate) fn step_without_record(&self) -> Option<i32> {
        let last = self.cursor.next_seq() - 1;
        let held = last == self.cursor.segment_first_seq()
            || self.cursor.step(last).is_some()
            || self.pending_record == Some(last)
            || self
                .staged_segment_refusals
                .iter()
                .any(|refusal| refusal.step_seq == last);
        (!held).then_some(last)
    }

    /// The scope of the body that uses this context.
    pub(crate) fn body_work(&self) -> Arc<WakeUpBodyScope> {
        Arc::clone(&self.work)
    }

    /// The step sequence number that the next newly written step will take.
    pub(crate) fn next_step_seq(&self) -> i32 {
        self.cursor.last_recorded_seq().saturating_add(1)
    }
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

    pub fn workflow_run_id(&self) -> Uuid {
        self.wake_up.workflow_run_id()
    }

    /// The claim generation of the wake-up, or `None` for a dry replay.
    pub(super) fn wake_up_generation(&self) -> Option<i64> {
        self.wake_up.generation()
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
        NoticePump::poke(&self.notice_pump);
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
        let step_seq = match self.advance_with_input(&op, &req.plain_input).await? {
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
        self.fence_new_work_before_side_effects().await?;

        let encoded_input = encode_stored_bytes(
            Some(self.codec.as_ref()),
            &req.plain_input,
            &CodecContext {
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
                role: CodecRole::Input,
            },
            Some(self.stored_value_limit),
        )
        .map_err(|refusal| step_input_failure(step_seq, StepCallKind::RunStep, &refusal))?;

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunStep, &req.end_hooks)
            .await?;
        // A refused start starts them, and the commit owes their notices then.
        let starts_hooks = end_hooks != DeclaredEndHooks::NoHooks;
        let task_run_id = mint_step_task_run_id(
            self.root_workflow_run_id,
            self.wake_up.workflow_run_id(),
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
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;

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
            let task_options: Vec<u8> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "task_options")?;
            let max_attempts =
                crate::operations::wire::families::sends::resolve::max_attempts_of_options(
                    &task_options,
                )
                .map_err(|failure| {
                    BrokerError::HistoryReadContract(format!(
                        "task {:?} stored options do not give its attempts: {failure:?}",
                        req.task_name
                    ))
                })?;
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
            let run_limit_key_field: Option<String> =
                column(tn_row, &LOOKUP_TASK_DISPATCH_META, "run_limit_key_field")?;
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
                    return Err(step_start_deployment_problem(
                        step_seq,
                        DeployCode::QueueNotRegistered,
                    ));
                };
                (
                    column(qrow, &LOOKUP_QUEUE_BY_NAME, "queue_id")?,
                    column(qrow, &LOOKUP_QUEUE_BY_NAME, "priority")?,
                )
            } else {
                match (default_queue_id, queue_priority) {
                    (Some(qid), Some(priority)) => (qid, priority),
                    (None, _) => {
                        return Err(step_start_deployment_problem(
                            step_seq,
                            DeployCode::QueueNotRegistered,
                        ));
                    }
                    (Some(qid), None) => {
                        panic!(
                            "task {:?} has queue id {qid} and no queue priority: a task row and its queue row come together",
                            req.task_name
                        );
                    }
                }
            };
            let priority = req.priority_override.unwrap_or(base_prio);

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
                return Err(step_start_deployment_problem(
                    step_seq,
                    DeployCode::QueueNotServedForTaskMode,
                ));
            };
            let route_id: i32 = column(rrow, &LOOKUP_ATTEMPT_ROUTE, "route_id")?;

            // Run-limit arrival if the task carries a run limit.
            let mut limit_key_digest: Option<Uuid> = None;
            let mut limit_wait_seq: Option<i64> = None;
            let mut queue_state: i16 = 1;
            let deadline_at_start = match resolve_step_deadline(req.deadline, db_now) {
                Ok(resolved) => resolved,
                Err(NoTimeToBegin::DeadlinePassed { deadline: passed }) => {
                    let ended = TaskStepEndedAtStart {
                        step_seq,
                        input_digest,
                        ended_at: db_now,
                        ended_rank: run.next_ended_rank,
                        code: DeadlineCause::DeadlinePassedBeforeAttempt.as_str(),
                        message: format!(
                            "the deadline {passed} of task step {:?} passed before its start",
                            req.task_name
                        ),
                    };
                    let recorded =
                        self.fail_task_step_at_start_in(&mut tx, ended, meta, &end_hooks, deadline);
                    // Boxed: the future of each task step does not grow by a rare end.
                    let (step_row, outcome_row) = Box::pin(recorded).await?;
                    return Ok((step_row, Some(outcome_row), starts_hooks));
                }
                Err(NoTimeToBegin::LengthGivesNoLaterTime { due_at }) => {
                    return Err(DurableBodyError::InvalidCall(
                        InvalidDurableCall::StepDeadlineNotAfterDueTime { due_at },
                    ));
                }
            };
            let mut due_at = db_now;
            let mut parked_at: Option<DateTime<Utc>> = None;

            let target_limit = TargetRunLimit::of_columns(
                &format!("task {:?}", req.task_name),
                RegisteredLimitColumns {
                    run_limit_id,
                    scope: run_limit_scope,
                    name: run_limit_name.as_deref(),
                    key_field: run_limit_key_field.as_deref(),
                },
            )?;
            if let Some(target_limit) = target_limit {
                let lim_id = target_limit.run_limit_id;
                let lim_name = target_limit.limit_name;
                let digest = step_limit_key_digest(
                    target_limit,
                    self.wake_up.workflow_run_id(),
                    req.limit_key_json.as_ref(),
                )?;
                limit_key_digest = Some(digest);
                let hook_plan = self
                    .refusal_hook_plan_in(&mut tx, step_seq, &end_hooks, deadline)
                    .await?;
                let mut limit_keys = vec![(lim_id, digest)];
                limit_keys.extend(hook_plan.iter().flat_map(StepHookPlan::limit_keys));
                lock_limit_key_pairs_in(&mut tx, self.log, &limit_keys, deadline).await?;
                let arr_rows = query_in(
                    &mut tx,
                    self.log,
                    &CALL_RUN_LIMIT_ARRIVE_LOCKED
                        .bind()
                        .value(&lim_id)
                        .value(&digest)
                        .value(&task_run_id)
                        .value(&1_i16)
                        .value(&self.wake_up.retention_class_id())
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
                            lookup_engine_error_code_id_in(&mut tx, self.log, code, deadline)
                                .await?;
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
                            &end_hooks,
                            deadline,
                        )
                        .await?;
                        let plan = hook_plan.as_ref();
                        self.start_refusal_hooks_in(&mut tx, step_seq, plan, db_now, deadline)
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
                            starts_hooks,
                        ));
                    }
                    other => {
                        return Err(DurableBodyError::Broker(BrokerError::HistoryReadContract(
                            format!("unexpected run limit status {other:?}"),
                        )));
                    }
                }
            }

            let (run_due_at, resolved_deadline) =
                step_timing(req.deadline, db_now, deadline_at_start, due_at);
            let (step_deadline, deadline_scope) = resolved_deadline.columns();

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
                    .value(&self.wake_up.workflow_run_id())
                    .value(&limit_key_digest)
                    .value(&db_now)
                    .value(&run_due_at)
                    .value(&task_name_id)
                    .value(&route_id)
                    .value(&options_id)
                    .value(&step_seq)
                    .value(&run_limit_id)
                    .value(&priority)
                    .value(&max_attempts)
                    .value(&self.wake_up.retention_class_id())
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
                    .value(&self.wake_up.workflow_run_id())
                    .value(&limit_key_digest)
                    .value(&due_at)
                    .value(&parked_at)
                    .value(&limit_wait_seq)
                    .value(&route_id)
                    .value(&task_name_id)
                    .value(&run_limit_id)
                    .value(&priority)
                    .value(&queue_state)
                    .value(&self.wake_up.retention_class_id())
                    .value(&step_deadline)
                    .finish(),
                deadline,
            )
            .await?;

            let hook_target_ids = end_hooks.stored_ids();
            let ins_step_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, task_run_id, input_digest, \
                     started_at, recorded_at, step_seq, segment, span_id, wake_up_span_id, \
                     kind, state, retention_class_id, static_input, hook_target_ids \
                 ) VALUES ( \
                     $1, $2, $3, \
                     $4, $4, $5, $6, horsies.horsies_step_span_id($1, $5), horsies.horsies_active_wake_up_span_id($1, $7), \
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
                    &self.wake_up.workflow_run_id(),
                    &task_run_id,
                    &input_digest,
                    &db_now,
                    &step_seq,
                    &self.cursor.segment(),
                    &self.wake_up.retention_class_id(),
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
                &[&self.wake_up.workflow_run_id(), &self.wake_up.retention_class_id()],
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
                crash_site(CrashPoint::AfterFrontierCommit);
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
            return Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::StepHandleNotInSegment {
                    step_seq: handle.step_seq,
                    argument: StepHandleArgument::Step,
                },
            ));
        };

        if step.state.is_ended() {
            let role = match step.kind {
                DurableStepKind::RecordedValue => CodecRole::RecordedValue,
                DurableStepKind::PublishedValue => CodecRole::PublishedValue,
                DurableStepKind::QueuedTask
                | DurableStepKind::InlineTask
                | DurableStepKind::DatabaseTask
                | DurableStepKind::ChildWorkflow
                | DurableStepKind::Sleep
                | DurableStepKind::SignalWait
                | DurableStepKind::RecordedCommand
                | DurableStepKind::SignalReply
                | DurableStepKind::RecordedRead
                | DurableStepKind::SignalOrStart
                | DurableStepKind::WaitFirst
                | DurableStepKind::WaitAll
                | DurableStepKind::StopSteps
                | DurableStepKind::Signal
                | DurableStepKind::JoinNode
                | DurableStepKind::Send
                | DurableStepKind::Start => CodecRole::Output,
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
            return Ok(decoded);
        }

        let reason = match step.kind {
            DurableStepKind::ChildWorkflow => DurableSuspendReason::WaitingOnChild,
            DurableStepKind::Sleep => DurableSuspendReason::WaitingOnSleep,
            DurableStepKind::StopSteps => DurableSuspendReason::WaitingOnStopSteps,
            DurableStepKind::InlineTask => DurableSuspendReason::WaitingOnInlineRetry,
            DurableStepKind::QueuedTask
            | DurableStepKind::DatabaseTask
            | DurableStepKind::SignalWait
            | DurableStepKind::RecordedCommand
            | DurableStepKind::PublishedValue
            | DurableStepKind::RecordedValue
            | DurableStepKind::SignalReply
            | DurableStepKind::RecordedRead
            | DurableStepKind::SignalOrStart
            | DurableStepKind::WaitFirst
            | DurableStepKind::WaitAll
            | DurableStepKind::Signal
            | DurableStepKind::JoinNode
            | DurableStepKind::Send
            | DurableStepKind::Start => DurableSuspendReason::WaitingOnStep,
        };
        let signal = DurableSuspendSignal {
            step_seq: handle.step_seq,
            wake_up_generation: self.wake_up.generation(),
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
        let step_seq = match self.advance_with_input(&op, &req.plain_input).await? {
            ReplayDecision::Replayed(row) => {
                return self.child_handle(row.step_seq, row.child_workflow_run_id);
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        self.fence_new_work_before_side_effects().await?;

        let encoded_input = encode_stored_bytes(
            Some(self.codec.as_ref()),
            &req.plain_input,
            &CodecContext {
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
                role: CodecRole::Input,
            },
            Some(self.stored_value_limit),
        )
        .map_err(|refusal| step_input_failure(step_seq, StepCallKind::RunChild, &refusal))?;

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunChild, &req.end_hooks)
            .await?;
        // A refused start starts them, and the commit owes their notices then.
        let starts_hooks = end_hooks != DeclaredEndHooks::NoHooks;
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
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );

        let result = async {
            let run = self.lock_and_fence_in_tx(&mut tx, deadline).await?;
            if self.stop_accepted_in_tx(&mut tx, deadline).await? {
                return Err(DurableBodyError::Suspend(stop_pending_signal(
                    step_seq,
                    self.wake_up.generation(),
                )));
            }
            let (db_now, _) =
                read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;

            // Enforce max child depth <= WORKFLOW_TREE_DEPTH_MAXIMUM (32).
            if child_depth > WORKFLOW_TREE_DEPTH_MAXIMUM as i16 {
                let hook_plan = self
                    .locked_refusal_hook_plan_in(&mut tx, step_seq, &end_hooks, deadline)
                    .await?;
                let code = BuiltInCode::ChildDepthLimitReached.as_str();
                let err_id =
                    lookup_engine_error_code_id_in(&mut tx, self.log, code, deadline).await?;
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
                    &end_hooks,
                    deadline,
                )
                .await?;
                self.start_refusal_hooks_in(
                    &mut tx,
                    step_seq,
                    hook_plan.as_ref(),
                    db_now,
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
                    starts_hooks,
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
            let run_limit_key_field: Option<String> =
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_limit_key_field")?;
            let route_id: i32 = column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "route_id")?;
            let run_deadline = WorkflowRunDeadline::from_stored(
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_deadline_kind")?,
                column(crow, &LOOKUP_CHILD_WORKFLOW_VERSION, "run_deadline_micros")?,
            )
            .unwrap_or_else(|cause| panic!("child version {child_version_id}: {cause}"));
            let priority = req.priority_override.unwrap_or(wake_up_priority);

            let child_run_id = mint_child_workflow_run_id(
                self.root_workflow_run_id,
                self.wake_up.workflow_run_id(),
                step_seq,
            )?;

            // Run-limit arrival if the child workflow carries a run limit.
            let mut limit_key_digest: Option<Uuid> = None;
            let mut limit_wait_seq: Option<i64> = None;
            let mut queue_state: i16 = 1;
            let deadline_at_start = resolve_child_deadline(req.deadline, run_deadline, db_now)
                .map_err(DurableBodyError::InvalidCall)?;
            let mut due_at = db_now;
            let mut parked_at: Option<DateTime<Utc>> = None;

            let target_limit = TargetRunLimit::of_columns(
                &format!(
                    "version {child_version_num} of workflow {:?}",
                    req.workflow_name
                ),
                RegisteredLimitColumns {
                    run_limit_id,
                    scope: run_limit_scope,
                    name: run_limit_name.as_deref(),
                    key_field: run_limit_key_field.as_deref(),
                },
            )?;
            if let Some(target_limit) = target_limit {
                let lim_id = target_limit.run_limit_id;
                let lim_name = target_limit.limit_name;
                let digest = step_limit_key_digest(
                    target_limit,
                    self.wake_up.workflow_run_id(),
                    req.limit_key_json.as_ref(),
                )?;
                limit_key_digest = Some(digest);
                let hook_plan = self
                    .refusal_hook_plan_in(&mut tx, step_seq, &end_hooks, deadline)
                    .await?;
                let mut limit_keys = vec![(lim_id, digest)];
                limit_keys.extend(hook_plan.iter().flat_map(StepHookPlan::limit_keys));
                lock_limit_key_pairs_in(&mut tx, self.log, &limit_keys, deadline).await?;
                let arr_rows = query_in(
                    &mut tx,
                    self.log,
                    &CALL_RUN_LIMIT_ARRIVE_LOCKED
                        .bind()
                        .value(&lim_id)
                        .value(&digest)
                        .value(&child_run_id)
                        .value(&2_i16)
                        .value(&self.wake_up.retention_class_id())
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
                            lookup_engine_error_code_id_in(&mut tx, self.log, code, deadline)
                                .await?;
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
                            &end_hooks,
                            deadline,
                        )
                        .await?;
                        let plan = hook_plan.as_ref();
                        self.start_refusal_hooks_in(&mut tx, step_seq, plan, db_now, deadline)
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
                            starts_hooks,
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

            let (run_due_at, resolved_deadline) = child_timing(
                req.deadline,
                run_deadline,
                (db_now, deadline_at_start),
                due_at,
            );
            let entry_due_at = first_wake_up_due(due_at, resolved_deadline);

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_CHILD_WORKFLOW_RUN_WITH_FEED
                    .bind()
                    .value(&child_run_id)
                    .value(&self.root_workflow_run_id)
                    .value(&self.wake_up.workflow_run_id())
                    .value(&req_digest)
                    .value(&limit_key_digest)
                    .value(&db_now)
                    .value(&run_due_at)
                    .value(&child_version_id)
                    .value(&step_seq)
                    .value(&child_seg)
                    .value(&child_first_seq)
                    .value(&run_limit_id)
                    .value(&child_form)
                    .value(&child_depth)
                    .value(&child_build_stage)
                    .value(&self.wake_up.retention_class_id())
                    .value(&encoded_input)
                    .value(&resolved_deadline)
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
                    .value(&entry_due_at)
                    .value(&parked_at)
                    .value(&limit_wait_seq)
                    .value(&route_id)
                    .value(&run_limit_id)
                    .value(&priority)
                    .value(&queue_state)
                    .value(&self.wake_up.retention_class_id())
                    .value(&child_entry_deadline(queue_state, resolved_deadline))
                    .finish(),
                deadline,
            )
            .await?;

            let hook_target_ids = end_hooks.stored_ids();
            let ins_step_sql = format!(
                "INSERT INTO horsies.{} ( \
                     workflow_run_id, child_workflow_run_id, input_digest, \
                     started_at, recorded_at, step_seq, segment, span_id, wake_up_span_id, \
                     kind, state, retention_class_id, static_input, hook_target_ids \
                 ) VALUES ( \
                     $1, $2, $3, \
                     $4, $4, $5, $6, horsies.horsies_step_span_id($1, $5), horsies.horsies_active_wake_up_span_id($1, $7), \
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
                    &self.wake_up.workflow_run_id(),
                    &child_run_id,
                    &input_digest,
                    &db_now,
                    &step_seq,
                    &self.cursor.segment(),
                    &self.wake_up.retention_class_id(),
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
                &[
                    &self.wake_up.workflow_run_id(),
                    &self.wake_up.retention_class_id(),
                ],
                deadline,
            )
            .await?;
            self.record_step_change_in(
                &mut tx,
                DurableStepKind::ChildWorkflow,
                step_seq,
                DurableStepState::Started,
                db_now,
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
                crash_site(CrashPoint::AfterFrontierCommit);
                if notice {
                    self.note_owed_notices();
                }
                if step_row.state == DurableStepState::Started {
                    self.open_steps += 1;
                } else {
                    self.failed_steps += 1;
                    self.next_ended_rank += 1;
                }
                let handle =
                    self.child_handle(step_row.step_seq, step_row.child_workflow_run_id)?;
                self.cursor.register_persisted_step(step_row, outcome_row);
                Ok(handle)
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                if let DurableBodyError::Suspend(signal) = &err {
                    self.cursor.arm_suspend(signal.clone());
                }
                Err(err)
            }
        }
    }

    /// The handle of the child step `step_seq`, whose record names the run
    /// `started`. A child that was refused at its start (a full run limit, the
    /// nesting depth) has no run: its handle names the id that the run would
    /// have. So a body always has the ref of its child, the end of the step
    /// says why the child did not start, and a call on the ref finds no run.
    ///
    /// Errors: the root run id of this run holds no time. Pure.
    fn child_handle(
        &self,
        step_seq: i32,
        started: Option<Uuid>,
    ) -> Result<DurableHandle, DurableBodyError> {
        let child = match started {
            Some(child) => child,
            None => mint_child_workflow_run_id(
                self.root_workflow_run_id,
                self.wake_up.workflow_run_id(),
                step_seq,
            )?,
        };
        Ok(DurableHandle {
            step_seq,
            kind: DurableStepKind::ChildWorkflow,
            task_run_id: None,
            child_workflow_run_id: Some(child),
        })
    }

    /// The child of `handle` as its start left it, from the record of its step:
    /// each replay gives the same answer.
    ///
    /// Errors: the outcome of the step does not read, or a step with no run has
    /// an outcome that is no failure.
    pub(crate) fn child_as_started(
        &self,
        handle: DurableHandle,
    ) -> Result<StartedChild, DurableBodyError> {
        let step_seq = handle.step_seq;
        let refused = self
            .cursor
            .step(step_seq)
            .is_some_and(|step| step.child_workflow_run_id.is_none());
        if !refused {
            return Ok(StartedChild {
                handle,
                start: ChildStart::Began,
            });
        }
        match self.recorded_step_outcome(step_seq)? {
            DurableStepOutcome::Failed {
                error_code,
                error_message,
                ended_at,
                ..
            } => Ok(StartedChild {
                handle,
                start: ChildStart::Refused(ChildRefusal {
                    error_code,
                    error_message,
                    ended_at,
                }),
            }),
            other @ (DurableStepOutcome::Succeeded(_)
            | DurableStepOutcome::Cancelled { .. }
            | DurableStepOutcome::Released { .. }) => Err(DurableBodyError::Quarantine(
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!("child step {step_seq} has no run and the outcome {other:?}"),
                ),
            )),
        }
    }

    /// Whether the run accepted a stop (a cancel or fail command in its inbox,
    /// or a passed deadline) as read in `tx`. The caller reads it under the
    /// run's lock X, so a cascade that took the shared lock first commits its
    /// inbox command before this statement's snapshot.
    async fn stop_accepted_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<bool, BrokerError> {
        let workflow_run_id = self.wake_up.workflow_run_id();
        let retention_class_id = self.wake_up.retention_class_id();
        let statement = READ_STOP_ACCEPTED
            .bind()
            .value(&workflow_run_id)
            .value(&retention_class_id)
            .finish();
        let rows = query_in(tx, self.log, &statement, deadline).await?;
        let row = one_row(rows, &READ_STOP_ACCEPTED).map_err(BrokerError::from)?;
        column(&row, &READ_STOP_ACCEPTED, "stop_accepted").map_err(BrokerError::from)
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
                    InvalidDurableCall::SleepNotAboveZero,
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
                    wake_up_generation: self.wake_up.generation(),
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
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );

        let result = async {
            let run = self
                .lock_and_fence_resolving_in_tx(&mut tx, deadline)
                .await?;
            let (db_now, _) =
                read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
            let due_at = req.target.resolve_due_at(db_now);

            if due_at <= db_now {
                // Already due (e.g. `Until(past)`): immediately succeed!
                let rank = run.next_ended_rank;
                let ins_sql = format!(
                    "INSERT INTO horsies.{} ( \
                         workflow_run_id, input_digest, due_at, started_at, ended_at, recorded_at, \
                         step_seq, ended_rank, segment, span_id, kind, state, retention_class_id, wake_up_span_id \
                     ) VALUES ( \
                         $1, $2, $3, $4, $4, $4, \
                         $5, $6, $7, horsies.horsies_step_span_id($1, $5), 5::smallint, 4::smallint, $8, horsies.horsies_active_wake_up_span_id($1, $8) \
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
                        &self.wake_up.workflow_run_id(),
                        &input_digest,
                        &due_at,
                        &db_now,
                        &step_seq,
                        &rank,
                        &self.cursor.segment(),
                        &self.wake_up.retention_class_id(),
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
                    &[
                        &self.wake_up.workflow_run_id(),
                        &self.wake_up.retention_class_id(),
                    ],
                    deadline,
                )
                .await?;
                self.record_step_change_in(
                    &mut tx,
                    DurableStepKind::Sleep,
                    step_seq,
                    DurableStepState::Succeeded,
                    db_now,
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
                     workflow_run_id, input_digest, due_at, started_at, recorded_at, \
                     step_seq, segment, span_id, kind, state, retention_class_id, wake_up_span_id \
                 ) VALUES ( \
                     $1, $2, $3, $4, $4, \
                     $5, $6, horsies.horsies_step_span_id($1, $5), 5::smallint, 3::smallint, $7, horsies.horsies_active_wake_up_span_id($1, $7) \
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
                    &self.wake_up.workflow_run_id(),
                    &input_digest,
                    &due_at,
                    &db_now,
                    &step_seq,
                    &self.cursor.segment(),
                    &self.wake_up.retention_class_id(),
                ],
                deadline,
            )
            .await?;

            let _ = execute_in(
                &mut tx,
                self.log,
                &INSERT_OPEN_WAIT
                    .bind()
                    .value(&self.wake_up.workflow_run_id())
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
                &[
                    &self.wake_up.workflow_run_id(),
                    &self.wake_up.retention_class_id(),
                ],
                deadline,
            )
            .await?;
            self.record_step_change_in(
                &mut tx,
                DurableStepKind::Sleep,
                step_seq,
                DurableStepState::Started,
                db_now,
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
                        wake_up_generation: self.wake_up.generation(),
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
            return Err(DurableBodyError::InvalidCall(
                InvalidDurableCall::StopStepsCountOutOfRange {
                    given: handles.len(),
                },
            ));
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
                    wake_up_generation: self.wake_up.generation(),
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
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );

        let mut cascades = ChildCascades::default();
        let mut owes_notices = false;
        let mut newly_cancelled_members: Vec<(i32, DateTime<Utc>, i32)> = Vec::new();

        let result = async {
            let mut run = self.lock_and_fence_resolving_in_tx(&mut tx, deadline).await?;
            let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;

            // Collect currently open task and child members from cursor view.
            let mut open_task_members: Vec<(i32, Uuid)> = Vec::new();
            let mut open_child_members: Vec<(i32, Uuid)> = Vec::new();
            let mut open_sleep_members: Vec<i32> = Vec::new();

            for &mseq in &member_seqs {
                let Some(mstep) = self.cursor.step(mseq) else {
                    return Err(DurableBodyError::InvalidCall(
                        InvalidDurableCall::StepHandleNotInSegment {
                            step_seq: mseq,
                            argument: StepHandleArgument::Pending,
                        },
                    ));
                };
                if mstep.state.is_ended() {
                    continue;
                }
                match mstep.kind {
                    DurableStepKind::QueuedTask => {
                        let Some(tid) = mstep.task_run_id else {
                            return Err(started_step_without_work(
                                self.wake_up.workflow_run_id(),
                                mstep,
                                "task_run_id",
                            )
                            .into());
                        };
                        open_task_members.push((mseq, tid));
                    }
                    DurableStepKind::ChildWorkflow => {
                        let Some(cid) = mstep.child_workflow_run_id else {
                            return Err(started_step_without_work(
                                self.wake_up.workflow_run_id(),
                                mstep,
                                "child_workflow_run_id",
                            )
                            .into());
                        };
                        open_child_members.push((mseq, cid));
                    }
                    DurableStepKind::Sleep => {
                        open_sleep_members.push(mseq);
                    }
                    // No open work of these kinds is stopped here.
                    DurableStepKind::InlineTask
                    | DurableStepKind::DatabaseTask
                    | DurableStepKind::SignalWait
                    | DurableStepKind::RecordedCommand
                    | DurableStepKind::PublishedValue
                    | DurableStepKind::RecordedValue
                    | DurableStepKind::SignalReply
                    | DurableStepKind::RecordedRead
                    | DurableStepKind::SignalOrStart
                    | DurableStepKind::WaitFirst
                    | DurableStepKind::WaitAll
                    | DurableStepKind::StopSteps
                    | DurableStepKind::Signal
                    | DurableStepKind::JoinNode
                    | DurableStepKind::Send
                    | DurableStepKind::Start => {}
                }
            }

            // The task members that this transaction may end, with their hooks.
            let stop_open: BTreeSet<i32> = open_task_members.iter().map(|(seq, _)| *seq).collect();
            let own_run = WorkflowRunLocation {
                workflow_run_id: self.wake_up.workflow_run_id(),
                retention_class_id: self.wake_up.retention_class_id(),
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
                        .value(&self.wake_up.workflow_run_id())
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
                            &self.wake_up.workflow_run_id(),
                            &sseq,
                            &self.wake_up.retention_class_id(),
                            &db_now,
                            &rank,
                        ],
                        deadline,
                    )
                    .await?;
                    self.record_step_change_in(
                        &mut tx,
                        DurableStepKind::Sleep,
                        sseq,
                        DurableStepState::Cancelled,
                        db_now,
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
                let _ = lookup_engine_error_code_id_in(&mut tx, self.log, stop_code, deadline).await?;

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
                                self.wake_up.retention_class_id(),
                                AttemptEndedBy::StoppedByWorkflowCode,
                                stop_code,
                            )
                            .with_known_key_digest(None),
                        );
                        if let Some(&mseq) = by_tid.get(&tid) {
                            cancel_step_seqs.push(mseq);
                        }
                    } else if st == 3 {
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
                    let batch_out = end_task_runs_in_tx(
                        &mut tx,
                        self.log,
                        Some(self.codec.as_ref()),
                        &cancel_items,
                        EndBatchOptions::of_run_locked_at(db_now),
                        deadline,
                    )
                    .await
                    .map_err(BrokerError::from)?;

                    let mut applied_seqs: Vec<i32> = Vec::new();
                    owes_notices |= batch_out.emitted_notices;
                    for (tid, item_out) in &batch_out.results {
                        if matches!(
                            item_out,
                            crate::broker::terminalization::EndTaskRunItemOutcome::Applied { .. }
                                | crate::broker::terminalization::EndTaskRunItemOutcome::AlreadyApplied { .. }
                        ) {
                            if let Some(&mseq) = by_tid.get(tid) {
                                applied_seqs.push(mseq);
                            }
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
                                .value(&self.wake_up.workflow_run_id())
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
                                    &self.wake_up.workflow_run_id(),
                                    &mseq,
                                    &self.wake_up.retention_class_id(),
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
                    owe_stop_notices_in(&mut tx, self.log, &running_tids, deadline).await?;
                    owes_notices = true;
                }

                // A task member that this call did not end stays open in the journal: its
                // attempt runs, or its end waits in the inbox for the next wake-up.
                let ended_now: BTreeSet<i32> = newly_cancelled_members
                    .iter()
                    .map(|(mseq, _, _)| *mseq)
                    .collect();
                for (mseq, _) in &open_task_members {
                    if !ended_now.contains(mseq) {
                        remaining_members += 1;
                    }
                }
            }

            // Open child workflows: queue cancel cascades; each stays remaining until inbox kind=3 arrives.
            for &(_mseq, cid) in &open_child_members {
                cascades.send(cid, ChildCommand::Cancel(EndingTaskPolicy::IncludeRunning));
                remaining_members += 1;
            }

            if remaining_members == 0 {
                // Every target member is already ended or cancelled right now!
                let rank = run.next_ended_rank;
                run.next_ended_rank += 1;
                let ins_sql = format!(
                    "INSERT INTO horsies.{} ( \
                         workflow_run_id, started_at, ended_at, recorded_at, step_seq, ended_rank, segment, \
                         remaining_members, span_id, kind, state, retention_class_id, wait_member_step_seqs, wake_up_span_id \
                     ) VALUES ( \
                         $1, $2, $2, $2, $3, $4, $5, \
                         0, horsies.horsies_step_span_id($1, $3), 15::smallint, 4::smallint, $6, $7, horsies.horsies_active_wake_up_span_id($1, $6) \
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
                        &self.wake_up.workflow_run_id(),
                        &db_now,
                        &step_seq,
                        &rank,
                        &self.cursor.segment(),
                        &self.wake_up.retention_class_id(),
                        &member_seqs,
                    ],
                    deadline,
                )
                .await?;
                self.record_step_change_in(
                    &mut tx,
                    DurableStepKind::StopSteps,
                    step_seq,
                    DurableStepState::Succeeded,
                    db_now,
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
                        &self.wake_up.workflow_run_id(),
                        &self.wake_up.retention_class_id(),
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
                         workflow_run_id, started_at, recorded_at, step_seq, segment, \
                         remaining_members, span_id, kind, state, retention_class_id, wait_member_step_seqs, wake_up_span_id \
                     ) VALUES ( \
                         $1, $2, $2, $3, $4, \
                         $5, horsies.horsies_step_span_id($1, $3), 15::smallint, 3::smallint, $6, $7, horsies.horsies_active_wake_up_span_id($1, $6) \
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
                        &self.wake_up.workflow_run_id(),
                        &db_now,
                        &step_seq,
                        &self.cursor.segment(),
                        &remaining_members,
                        &self.wake_up.retention_class_id(),
                        &member_seqs,
                    ],
                    deadline,
                )
                .await?;
                self.record_step_change_in(
                    &mut tx,
                    DurableStepKind::StopSteps,
                    step_seq,
                    DurableStepState::Started,
                    db_now,
                    deadline,
                )
                .await?;

                let _ = execute_in(
                    &mut tx,
                    self.log,
                    &INSERT_OPEN_WAIT
                        .bind()
                        .value(&self.wake_up.workflow_run_id())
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
                        &self.wake_up.workflow_run_id(),
                        &self.wake_up.retention_class_id(),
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
                crash_site(CrashPoint::AfterFrontierCommit);
                if owes_notices {
                    self.note_owed_notices();
                }
                if !cascades.is_empty() {
                    Box::pin(deliver_child_cascades(
                        &self.pool,
                        &mut conn,
                        self.log,
                        self.leaves.parent_run(self.wake_up.begun()),
                        &cascades,
                    ))
                    .await?;
                    self.note_owed_notices();
                }
                for (mseq, ended_at, rank) in newly_cancelled_members {
                    self.cursor.update_step_state(
                        mseq,
                        DurableStepState::Cancelled,
                        Some(ended_at),
                        Some(rank),
                        None,
                    );
                    self.cursor.record_step_cancel_cause(
                        mseq,
                        Some(crate::catalog::CancelCause::StoppedByWorkflowCode),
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
                        wake_up_generation: self.wake_up.generation(),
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

    /// Begins a recorded value (`kind = 9`): a replay answers the stored
    /// value and never asks for a compute; a new step answers the slot that
    /// [`Self::record_finish`] ends. One begin has one finish: no other call
    /// is allowed between them.
    ///
    /// Errors: [`DurableBodyError::InvalidCall`] when another begin awaits its
    /// finish; the quarantine, claim and statement errors of any recorded call.
    pub async fn record_begin(&mut self) -> Result<RecordBegun, DurableBodyError> {
        let op = DurableReplayOp::Record;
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
                return Ok(RecordBegun::Recorded(decoded));
            }
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        self.pending_record = Some(step_seq);
        Ok(RecordBegun::ComputeNow(RecordSlot { step_seq }))
    }

    /// Ends a recorded value with what the host computed. A value is stored
    /// (`RECORDED_VALUE_MAXIMUM` = 1 MiB); a raised compute quarantines the
    /// run with the code raised in the compute function.
    ///
    /// Errors: the quarantine of a raised compute; the errors of storing the
    /// value as in any recorded call.
    pub async fn record_finish(
        &mut self,
        slot: RecordSlot,
        computed: RecordComputed,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        self.pending_record = None;
        let plain_bytes = match computed {
            RecordComputed::Value(bytes) => bytes,
            RecordComputed::Raised {
                error_type,
                message,
            } => {
                return Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                    CodePlace::RecordedFunction,
                    &format!("{}: {}", error_type.as_str(), message.as_str()),
                )))
            }
        };
        let max_recorded = RECORDED_VALUE_MAXIMUM.min(self.stored_value_limit);
        let meta =
            DurableStepMetadata::for_record(USER_RECORD_NAME, DurableRecordSubtype::UserRecord);
        self.persist_recorded_value(slot.step_seq, meta, &plain_bytes, max_recorded)
            .await
    }

    /// Deterministically records an arbitrary side-effect-free value once and
    /// replays the stored bytes verbatim on subsequent wake-ups without
    /// calling `compute`: [`Self::record_begin`] and [`Self::record_finish`]
    /// for a compute function that runs in this process.
    pub async fn record<F>(&mut self, compute: F) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: FnOnce() -> Vec<u8>,
    {
        match self.record_begin().await? {
            RecordBegun::Recorded(outcome) => Ok(outcome),
            RecordBegun::ComputeNow(slot) => {
                self.record_finish(slot, RecordComputed::Value(compute()))
                    .await
            }
        }
    }

    /// Whether the patch `patch_id` applies to this run (`patch_applies`).
    ///
    /// - At the end of the recorded history (a new execution): records the
    ///   patch marker and answers `true`.
    /// - On replay, with the marker of this patch at the cursor: replays it
    ///   and answers `true`.
    /// - On replay, with another record at the cursor (the history was
    ///   recorded before the patch): answers `false`, consumes no step and
    ///   writes nothing. It is no replay mismatch.
    ///
    /// Errors: a recorded marker that cannot be read quarantines the run
    /// (`DurableBodyError::Quarantine`); a swallowed suspend, a full segment,
    /// a lost claim and a failed statement as for [`Self::record`].
    pub async fn patch(&mut self, patch_id: &str) -> Result<bool, DurableBodyError> {
        let op = DurableReplayOp::Patch {
            patch_id: patch_id.to_owned(),
        };
        self.cursor
            .guard_not_suspended()
            .map_err(|mismatch| self.replay_mismatch_error(mismatch))?;
        if self.cursor.patch_at_cursor(patch_id) == PatchAtCursor::OtherRecord {
            return Ok(false);
        }
        let step_seq = match self.advance_cursor(&op).await? {
            ReplayDecision::Replayed(row) => return self.replayed_patch_marker(patch_id, &row),
            ReplayDecision::NewStep { step_seq } => step_seq,
        };
        let meta = DurableStepMetadata::for_record(patch_id, DurableRecordSubtype::Patch);
        let _ = self
            .persist_recorded_value(step_seq, meta, PATCH_MARKER_PAYLOAD, RECORDED_VALUE_MAXIMUM)
            .await?;
        Ok(true)
    }

    /// The answer of a replayed patch marker: `true`, when its stored payload
    /// is the marker.
    ///
    /// Errors: [`DurableBodyError::Quarantine`] when the payload cannot be
    /// read or is not the marker.
    fn replayed_patch_marker(
        &self,
        patch_id: &str,
        row: &RecordedStepRow,
    ) -> Result<bool, DurableBodyError> {
        let decoded = self
            .cursor
            .decode_outcome(
                row.step_seq,
                self.codec.as_ref(),
                self.root_workflow_run_id,
                CodecRole::RecordedValue,
            )
            .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
        match decoded {
            DurableStepOutcome::Succeeded(bytes) if is_patch_marker_payload(&bytes) => Ok(true),
            DurableStepOutcome::Succeeded(_)
            | DurableStepOutcome::Failed { .. }
            | DurableStepOutcome::Cancelled { .. }
            | DurableStepOutcome::Released { .. } => Err(DurableBodyError::Quarantine(
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::RecordedValue,
                    &format!(
                        "recorded patch {patch_id:?} at step {} is unreadable",
                        row.step_seq
                    ),
                ),
            )),
        }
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
                if let DurableStepOutcome::Succeeded(bytes) = decoded {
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
        let mut conn = checkout_batch(&self.pool, &READ_ENGINE_CLOCK, deadline).await?;
        let rows = query_on(
            &mut conn,
            self.log,
            &READ_ENGINE_CLOCK.bind().finish(),
            deadline,
        )
        .await?;
        // A select with no `FROM`: one row always.
        let ts: DateTime<Utc> = column(
            &one_row(rows, &READ_ENGINE_CLOCK)?,
            &READ_ENGINE_CLOCK,
            "db_now",
        )?;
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
                if let DurableStepOutcome::Succeeded(bytes) = decoded {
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
    ///
    /// Errors: a value name that the workflow does not register; a value above
    /// the stored value limit. No step records such a call.
    pub async fn publish(
        &mut self,
        name: &str,
        plain_value: &[u8],
    ) -> Result<(), DurableBodyError> {
        let input_digest =
            compute_durable_input_digest(DurableStepKind::PublishedValue, name, plain_value);
        let op = DurableReplayOp::Publish {
            name: name.to_owned(),
            input_digest,
        };
        let step_seq = match self.advance_with_input(&op, plain_value).await? {
            ReplayDecision::Replayed(row) => {
                if row.state == DurableStepState::Succeeded {
                    return Ok(());
                }
                let (step_seq, state) = (row.step_seq, row.state);
                return Err(DurableBodyError::Quarantine(
                    QuarantineDetail::record_unreadable(
                        UnreadableRecord::RecordedCall,
                        &format!("publish step {step_seq} is recorded as {state:?}"),
                    ),
                ));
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
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );

        let result = async {
            let run = self
                .lock_and_fence_resolving_in_tx(&mut tx, deadline)
                .await?;
            let (db_now, _) =
                read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
            let rank = run.next_ended_rank;
            let write = DurablePublishWrite {
                workflow_run_id: self.wake_up.workflow_run_id(),
                root_workflow_run_id: self.root_workflow_run_id,
                workflow_id: self.version_meta.workflow_id,
                retention_class_id: self.wake_up.retention_class_id(),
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
                events_leaf: &self.leaves.events_leaf,
                wake_up_generation: self.wake_up.claimed_generation("publish a value"),
                now: db_now,
                codec: self.codec.as_ref(),
            };
            let Some(envelope) =
                persist_durable_publish_in_tx(&mut tx, self.log, &write, deadline).await?
            else {
                return Err(DurableBodyError::InvalidCall(
                    InvalidDurableCall::PublishedValueNotDeclared {
                        name: name.to_owned(),
                        workflow: self.version_meta.workflow_name.clone(),
                    },
                ));
            };
            let upd_sql = format!(
                "UPDATE horsies.{} SET next_ended_rank = next_ended_rank + 1 \
                 WHERE id = $1 AND retention_class_id = $2",
                self.leaves.run_leaf
            );
            execute_unnamed_in(
                &mut tx,
                self.log,
                "durable_publish_update_run",
                &upd_sql,
                &[ParameterType::Uuid, ParameterType::Int2],
                &[
                    &self.wake_up.workflow_run_id(),
                    &self.wake_up.retention_class_id(),
                ],
                deadline,
            )
            .await?;

            Ok((envelope, db_now, rank))
        }
        .await;

        match result {
            Ok((envelope, db_now, rank)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                self.note_owed_notices();
                self.next_ended_rank += 1;
                let step_row = RecordedStepRow {
                    step_seq,
                    kind: DurableStepKind::PublishedValue,
                    state: DurableStepState::Succeeded,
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
                    outcome_kind: 1,
                    error_code_id: None,
                    error_code: None,
                    envelope: Some(envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                Ok(())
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
        config: InlineStepConfig,
        end_hooks: &[HookTargetSpec],
        mut body: F,
    ) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: FnMut(Vec<u8>) -> Fut,
        Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
    {
        self.inline_step_attempt(
            task_name,
            plain_input,
            config,
            end_hooks,
            move |_facts, input| body(input),
        )
        .await
    }

    /// [`Self::inline_step`] for a body that runs as an attempt: it gets the
    /// facts of the attempt ([`InlineAttemptFacts`]) with its input, so that
    /// it can fence the calls of its `attempt.app`.
    pub async fn inline_step_attempt<F, Fut>(
        &mut self,
        task_name: &str,
        plain_input: Vec<u8>,
        mut config: InlineStepConfig,
        end_hooks: &[HookTargetSpec],
        body: F,
    ) -> Result<DurableStepOutcome, DurableBodyError>
    where
        F: FnMut(InlineAttemptFacts, Vec<u8>) -> Fut,
        Fut: Future<Output = Result<Vec<u8>, InlineStepBodyError>> + Send,
    {
        config.stored_value_limit = config.stored_value_limit.min(self.stored_value_limit);
        let input_digest =
            compute_durable_input_digest(DurableStepKind::InlineTask, task_name, &plain_input);
        let op = DurableReplayOp::InlineStep {
            task_name: task_name.to_owned(),
            input_digest,
        };
        let advanced = self.advance_with_input(&op, &plain_input).await?;
        let (step_seq, open_before_this_call) = match advanced {
            ReplayDecision::Replayed(row) if row.state.is_ended() => {
                return self.recorded_step_outcome(row.step_seq);
            }
            // A started step has a retry (after a failure, or after a lost
            // attempt that a later wake-up recovered): its next attempt runs
            // when it is due, and its end closes one of the run's open steps.
            ReplayDecision::Replayed(row) => (row.step_seq, StepAtCall::OpenBefore),
            ReplayDecision::NewStep { step_seq } => (step_seq, StepAtCall::New),
        };
        self.fence_new_work_before_side_effects().await?;

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunInlineStep, end_hooks)
            .await?;
        let claim = self.wake_up.claimed_facts("run an inline step");
        let req = InlineStepRequest {
            workflow_run_id: self.wake_up.workflow_run_id(),
            workflow_version_id: self.version_meta.workflow_version_id,
            root_workflow_run_id: self.root_workflow_run_id,
            retention_class_id: self.wake_up.retention_class_id(),
            worker_id: claim.begun.worker_id,
            claim_generation: claim.begun.claim_generation,
            wake_up_claimed_at: claim.claimed_at,
            segment: self.cursor.segment(),
            step_seq,
            task_name: task_name.to_owned(),
            plain_input,
            input_digest,
            config,
            trace_id: self.trace_id,
            trace_carrier: self.trace_carrier.clone(),
            root_origin: crate::core::task::RootOrigin::Known(self.root_origin().attempt_origin()),
            end_hooks,
        };

        let wake_up = WakeUpOfInlineStep {
            phase: &self.phase,
            deadline: self.wake_up_deadline,
            cancel: &self.cancel,
            run_stop: RunStopWatch {
                pool: &self.pool,
                log: self.log,
                run: self.wake_up.location(),
                wake_up_generation: claim.begun.claim_generation,
                work_came: &self.work_came,
            },
            work: &self.work,
        };
        let out = execute_inline_step(
            &self.pool,
            self.log,
            self.codec.as_ref(),
            &req,
            &wake_up,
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
                    error_code: Some(error_code),
                    envelope: Some(stored_envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                self.recorded_step_outcome(step_seq)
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
                    wake_up_generation: self.wake_up.generation(),
                    reason: DurableSuspendReason::WaitingOnInlineRetry,
                    next_due_at: Some(retry_due_at),
                };
                self.cursor.arm_suspend(signal.clone());
                Err(DurableBodyError::Suspend(signal))
            }
            InlineStepOutcome::RetryNotDue {
                step_seq,
                retry_due_at,
            } => {
                let signal = DurableSuspendSignal {
                    step_seq,
                    wake_up_generation: self.wake_up.generation(),
                    reason: DurableSuspendReason::WaitingOnInlineRetry,
                    next_due_at: Some(retry_due_at),
                };
                self.cursor.arm_suspend_before_inline_retry(signal.clone());
                Err(DurableBodyError::Suspend(signal))
            }
            InlineStepOutcome::ReleasedAtWorkerStop { step_seq } => {
                Err(DurableBodyError::WakeUpTimeLimit { step_seq })
            }
            // The next wake-up, due at once, applies the stop of the run.
            InlineStepOutcome::CancelledByRunStop {
                step_seq,
                ended_rank,
            } => {
                self.close_open_step(open_before_this_call);
                self.next_ended_rank = ended_rank + 1;
                let signal = stop_pending_signal(step_seq, self.wake_up.generation());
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
        let advanced = self.advance_with_input(&op, &plain_input).await?;
        let (step_seq, open_before_this_call) = match advanced {
            ReplayDecision::Replayed(row) if row.state.is_ended() => {
                return self.recorded_step_outcome(row.step_seq);
            }
            // A started step has a retry due: its next attempt runs when due,
            // and its end closes one of the run's open steps.
            ReplayDecision::Replayed(row) => (row.step_seq, StepAtCall::OpenBefore),
            ReplayDecision::NewStep { step_seq } => (step_seq, StepAtCall::New),
        };
        self.fence_new_work_before_side_effects().await?;

        let end_hooks = self
            .step_end_hooks(step_seq, StepCallKind::RunDatabaseStep, end_hooks)
            .await?;
        let claim = self.wake_up.claimed_facts("run a database step");
        let req = DatabaseStepRequest {
            workflow_run_id: self.wake_up.workflow_run_id(),
            workflow_version_id: self.version_meta.workflow_version_id,
            root_workflow_run_id: self.root_workflow_run_id,
            retention_class_id: self.wake_up.retention_class_id(),
            worker_id: claim.begun.worker_id,
            claim_generation: claim.begun.claim_generation,
            wake_up_claimed_at: claim.claimed_at,
            segment: self.cursor.segment(),
            step_seq,
            task_name: task_name.to_owned(),
            plain_input,
            input_digest,
            config,
            trace_id: self.trace_id,
            trace_carrier: self.trace_carrier.clone(),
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
        // The core committed the attempt's transaction (or rolled it back): a
        // drain sends the relay notices that its commit owes, as a watched
        // caller commit does.
        NoticePump::poke(&self.notice_pump);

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
                    error_code: Some(error_code),
                    envelope: Some(stored_envelope),
                    signal_seq: None,
                };
                self.cursor.register_persisted_step(step_row, Some(out_row));
                self.recorded_step_outcome(step_seq)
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
                    wake_up_generation: self.wake_up.generation(),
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

    /// The workflow name of the run that this context serves. Pure.
    pub fn own_workflow_name(&self) -> &str {
        &self.version_meta.workflow_name
    }

    /// Validates pre-conditions for transitioning to a new segment:
    /// - Refuses with [`NewSegmentError::NewSegmentWithOpenSteps`] if any step,
    ///   child, or open wait remains open in the active segment.
    /// - Calls no codec: the encode of the carry and its size check run at the
    ///   commit of the body end (`commit_new_segment`), which quarantines the
    ///   run with the code raised in the body when the carry does not fit.
    /// - Returns `Ok(DurableBodyResult::NewSegment { carry_bytes, target_version })`
    ///   for the wake-up driver to commit atomically after body exit.
    pub fn new_segment(
        &mut self,
        carry_bytes: Vec<u8>,
        target_version: Option<i16>,
    ) -> Result<DurableBodyResult, DurableBodyError> {
        if let Err(mismatch) = self.cursor.guard_not_suspended() {
            return Err(DurableBodyError::Quarantine(mismatch.detail));
        }
        if self.cursor.is_segment_refusal_at_cursor() {
            return Err(segment_refusal_of(self.replay_segment_refusal()?));
        }
        let open_in_cursor = self.cursor.steps().filter(|s| !s.state.is_ended()).count();
        let total_open = self
            .open_steps
            .max(i32::try_from(open_in_cursor).unwrap_or(i32::MAX));
        if total_open > 0 {
            self.stage_segment_refusal(total_open)?;
            return Err(segment_refusal_of(total_open));
        }
        Ok(DurableBodyResult::NewSegment {
            carry_bytes,
            target_version,
        })
    }

    /// Takes the step of a refusal of `new_segment` that met `open_steps`
    /// open steps, and keeps it for the record. A wake-up that replays a
    /// pending version move, and a replay test, take no step: the refusal
    /// is not recorded there.
    ///
    /// Errors: a journal that holds another step at the cursor, or a full
    /// segment, quarantines the run.
    fn stage_segment_refusal(&mut self, open_steps: i32) -> Result<(), DurableBodyError> {
        let recorded = !self.wake_up.is_dry_replay()
            && match self.version_move {
                MoveReplay::OwnVersion | MoveReplay::Moved => true,
                MoveReplay::Replaying(_) => false,
            };
        if !recorded {
            return Ok(());
        }
        match self.cursor.advance(&DurableReplayOp::SegmentRefusal) {
            Ok(ReplayDecision::NewStep { step_seq }) => {
                self.staged_segment_refusals.push(StagedSegmentRefusal {
                    step_seq,
                    open_steps,
                });
                Ok(())
            }
            Ok(ReplayDecision::Replayed(row)) => Err(unreadable_segment_refusal(row.step_seq)),
            Err(mismatch) => Err(self.replay_mismatch_error(mismatch)),
        }
    }

    /// Takes the recorded refusal that the cursor holds, and answers its open
    /// steps. The record decides: the steps that were open when the body
    /// first called `new_segment` are not open in the replay any more.
    ///
    /// Errors: a record that cannot be read quarantines the run.
    fn replay_segment_refusal(&mut self) -> Result<i32, DurableBodyError> {
        let row = match self.cursor.advance(&DurableReplayOp::SegmentRefusal) {
            Ok(ReplayDecision::Replayed(row)) => row,
            Ok(ReplayDecision::NewStep { step_seq }) => {
                return Err(unreadable_segment_refusal(step_seq))
            }
            Err(mismatch) => return Err(DurableBodyError::Quarantine(mismatch.detail)),
        };
        let decoded = self
            .cursor
            .decode_outcome(
                row.step_seq,
                self.codec.as_ref(),
                self.root_workflow_run_id,
                CodecRole::RecordedValue,
            )
            .map_err(|m| DurableBodyError::Quarantine(m.detail))?;
        let open_steps = match decoded {
            DurableStepOutcome::Succeeded(bytes) => decode_segment_refusal(&bytes),
            DurableStepOutcome::Failed { .. }
            | DurableStepOutcome::Cancelled { .. }
            | DurableStepOutcome::Released { .. } => None,
        };
        let Some(open_steps) = open_steps else {
            return Err(unreadable_segment_refusal(row.step_seq));
        };
        Ok(open_steps)
    }

    /// Writes the records of the refusals that `new_segment` gave and no
    /// record holds yet, each at the step that its call took. It runs before
    /// the next call writes its own step, and when the body ends.
    ///
    /// Errors: as [`Self::record`]. A refusal that was not written stays
    /// staged.
    pub(super) async fn write_staged_segment_refusals(&mut self) -> Result<(), DurableBodyError> {
        while let Some(refusal) = self.staged_segment_refusals.first().copied() {
            let meta = DurableStepMetadata::for_record(
                SEGMENT_REFUSAL_NAME,
                DurableRecordSubtype::SegmentRefusal,
            );
            let _ = self
                .persist_recorded_value(
                    refusal.step_seq,
                    meta,
                    &encode_segment_refusal(refusal.open_steps),
                    RECORDED_VALUE_MAXIMUM,
                )
                .await?;
            let _written = self.staged_segment_refusals.remove(0);
        }
        Ok(())
    }

    // --- internal context helpers ---

    /// Writes the step change event of the step `step_seq` of kind `kind` that
    /// this call's transaction `tx` wrote in the state `state_after` at the
    /// time `at`. A step whose task run carries its state writes none.
    pub(super) async fn record_step_change_in(
        &self,
        tx: &mut Transaction<'_>,
        kind: DurableStepKind,
        step_seq: i32,
        state_after: DurableStepState,
        at: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        record_durable_step_change_in(
            tx,
            self.log,
            self.leaves.step_event_scope_of(
                self.wake_up.location(),
                self.wake_up
                    .claimed_generation("record a step change event"),
            ),
            kind,
            step_seq,
            state_after,
            at,
            deadline,
        )
        .await
    }

    /// The decision of the journal for a call that stores no input.
    pub(super) async fn advance_cursor(
        &mut self,
        op: &DurableReplayOp,
    ) -> Result<ReplayDecision, DurableBodyError> {
        self.advance_call(op, None).await
    }

    /// The decision of the journal for a call that stores `live_input`. When
    /// the record has another input, the difference names the fields that
    /// changed.
    pub(super) async fn advance_with_input(
        &mut self,
        op: &DurableReplayOp,
        live_input: &[u8],
    ) -> Result<ReplayDecision, DurableBodyError> {
        self.advance_call(op, Some(live_input)).await
    }

    async fn advance_call(
        &mut self,
        op: &DurableReplayOp,
        live_input: Option<&[u8]>,
    ) -> Result<ReplayDecision, DurableBodyError> {
        self.write_staged_segment_refusals().await?;
        if self.pending_record.is_some() {
            return Err(crate::host::CallWhileAnotherRuns.body_error());
        }
        let advanced = match (self.cursor.advance(op), live_input) {
            (Err(mismatch), Some(live)) => Err(self.with_changed_fields(mismatch, live).await),
            (advanced, _) => advanced,
        };
        if self.wake_up.is_dry_replay() {
            return self.advance_dry_replay(advanced);
        }
        match self.version_move {
            MoveReplay::Replaying(pair) => self.advance_move_replay(advanced, pair).await,
            MoveReplay::OwnVersion | MoveReplay::Moved => {
                let decision = advanced.map_err(|mismatch| self.replay_mismatch_error(mismatch))?;
                self.refuse_new_step_after_stop(decision).await
            }
        }
    }

    /// A new recorded call of a run that accepted a cancel, a fail or its
    /// deadline creates nothing: the call suspends the body, and the next
    /// wake-up (due at once: the stop is in the inbox) applies the stop. A
    /// replayed step passes.
    async fn refuse_new_step_after_stop(
        &mut self,
        decision: ReplayDecision,
    ) -> Result<ReplayDecision, DurableBodyError> {
        let ReplayDecision::NewStep { step_seq } = decision else {
            return Ok(decision);
        };
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &READ_STOP_ACCEPTED, deadline).await?;
        let location = self.wake_up.location();
        let statement = READ_STOP_ACCEPTED
            .bind()
            .value(&location.workflow_run_id)
            .value(&location.retention_class_id)
            .finish();
        let rows = query_on(&mut conn, self.log, &statement, deadline).await?;
        let row = one_row(rows, &READ_STOP_ACCEPTED).map_err(BrokerError::from)?;
        let accepted: bool =
            column(&row, &READ_STOP_ACCEPTED, "stop_accepted").map_err(BrokerError::from)?;
        match accepted {
            true => {
                let signal = stop_pending_signal(step_seq, self.wake_up.generation());
                self.cursor.arm_suspend(signal.clone());
                Err(DurableBodyError::Suspend(signal))
            }
            false => Ok(decision),
        }
    }

    /// The advance of a replay test: a recorded step is replayed, a
    /// mismatch is the difference, and the first call beyond the journal
    /// suspends the body before anything is written.
    fn advance_dry_replay(
        &mut self,
        advanced: Result<ReplayDecision, ReplayMismatch>,
    ) -> Result<ReplayDecision, DurableBodyError> {
        match advanced {
            Ok(ReplayDecision::NewStep { step_seq }) => Err(self.stop_dry_replay_at(step_seq)),
            Ok(replayed @ ReplayDecision::Replayed(_)) => Ok(replayed),
            Err(mismatch) => Err(self.replay_mismatch_error(mismatch)),
        }
    }

    /// The suspend that ends the body of a replay test at the step `step_seq`,
    /// which has no recorded outcome: the test runs no step.
    pub(super) fn stop_dry_replay_at(&mut self, step_seq: i32) -> DurableBodyError {
        let signal = DurableSuspendSignal {
            step_seq,
            wake_up_generation: self.wake_up.generation(),
            reason: DurableSuspendReason::WaitingOnStep,
            next_due_at: None,
        };
        self.cursor.arm_suspend(signal.clone());
        DurableBodyError::Suspend(signal)
    }

    /// The outcome of the ended step `step_seq` as its record gives it. The
    /// record of a failure can hold less than the body raised (a cut message,
    /// no data over the stored value limit), so the first run of the body reads
    /// the record too: it gets the outcome that each replay gets.
    ///
    /// Errors: a record that cannot be read quarantines the run.
    pub(super) fn recorded_step_outcome(
        &self,
        step_seq: i32,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        self.cursor
            .decode_outcome(
                step_seq,
                self.codec.as_ref(),
                self.root_workflow_run_id,
                CodecRole::Output,
            )
            .map_err(|mismatch| self.replay_mismatch_error(mismatch))
    }

    /// The body error of a replay mismatch: the quarantine with its detail.
    pub(super) fn replay_mismatch_error(&self, mismatch: ReplayMismatch) -> DurableBodyError {
        DurableBodyError::Quarantine(mismatch.detail)
    }

    /// Locks the run row and its advisory lock, checks that this wake-up
    /// holds the claim and the run is active, and writes nothing. Every
    /// new-work call runs it before validation, end-hook target resolution,
    /// and input encoding: a call on a paused or ending run writes nothing
    /// and quarantines nothing.
    pub(super) async fn fence_new_work_before_side_effects(&self) -> Result<(), DurableBodyError> {
        let deadline = self.pool.worker_parent_work_deadline();
        let mut conn = checkout_batch(&self.pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        let checked = self.lock_and_fence_in_tx(&mut tx, deadline).await;
        let released = roll_back(tx, deadline).await;
        checked?;
        released?;
        Ok(())
    }

    /// The fence of a new-work call: a paused run refuses it with
    /// `RunNotActive { Paused }`, and an ending run with
    /// `RunNotActive { Ending }`.
    pub(super) async fn lock_and_fence_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        self.lock_and_fence_for(tx, FenceCall::StartsNewWork, deadline)
            .await
    }

    /// The fence of a call that resolves while a run is paused: a paused run
    /// lets it resolve, and an ending run refuses it with
    /// `RunNotActive { Ending }`.
    pub(super) async fn lock_and_fence_resolving_in_tx(
        &self,
        tx: &mut Transaction<'_>,
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        self.lock_and_fence_for(tx, FenceCall::ResolvesWhilePaused, deadline)
            .await
    }

    async fn lock_and_fence_for(
        &self,
        tx: &mut Transaction<'_>,
        call: FenceCall,
        deadline: WorkDeadline,
    ) -> Result<DurableRunRow, DurableBodyError> {
        let Some(run) = load_durable_run_row_in(
            tx,
            self.log,
            &self.leaves.run_leaf,
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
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
                .value(&self.wake_up.workflow_run_id())
                .finish(),
            deadline,
        )
        .await?;
        let Some(fence) = self.wake_up.fence() else {
            return Err(DurableBodyError::LostClaim);
        };
        if run.wake_up_state != 2
            || run.wake_up_worker_id != Some(fence.worker_id)
            || run.wake_up_generation != Some(fence.claim_generation)
        {
            return Err(DurableBodyError::LostClaim);
        }
        match held_run_state(run.id, fence.claim_generation, run.state)? {
            HeldRunState::Active => Ok(run),
            HeldRunState::Paused => match call {
                FenceCall::StartsNewWork => Err(DurableBodyError::RunNotActive {
                    state: HeldRunNotActive::Paused,
                }),
                FenceCall::ResolvesWhilePaused => Ok(run),
            },
            HeldRunState::Ending => Err(DurableBodyError::RunNotActive {
                state: HeldRunNotActive::Ending,
            }),
        }
    }

    /// The plan of the end hooks `hooks` of the step `step_seq`, for a start
    /// that the transaction can refuse; `None` for a step with no hook. Reads
    /// only: the caller takes the limit key locks of the plan with its own, in
    /// one ascending order, before its first in-flight write.
    async fn refusal_hook_plan_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        hooks: &DeclaredEndHooks,
        deadline: WorkDeadline,
    ) -> Result<Option<StepHookPlan>, BrokerError> {
        match hooks {
            DeclaredEndHooks::NoHooks => Ok(None),
            DeclaredEndHooks::Listed(_) => {
                let run = self.wake_up.location();
                let declared = (step_seq, hooks);
                read_declared_step_hook_plan_in(tx, self.log, run, declared, deadline)
                    .await
                    .map(Some)
            }
        }
    }

    /// [`Self::refusal_hook_plan_in`] with the limit key locks of the plan, for
    /// a transaction that holds no other limit key lock.
    async fn locked_refusal_hook_plan_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        hooks: &DeclaredEndHooks,
        deadline: WorkDeadline,
    ) -> Result<Option<StepHookPlan>, BrokerError> {
        let plan = self
            .refusal_hook_plan_in(tx, step_seq, hooks, deadline)
            .await?;
        if let Some(plan) = &plan {
            plan.lock_limit_keys_in(tx, self.log, deadline).await?;
        }
        Ok(plan)
    }

    /// Starts the end hooks of the step `step_seq`, which `tx` wrote as failed
    /// at its start: they run for each end of the step.
    async fn start_refusal_hooks_in(
        &self,
        tx: &mut Transaction<'_>,
        step_seq: i32,
        plan: Option<&StepHookPlan>,
        now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        if let Some(plan) = plan {
            let _reports = plan
                .start_for_ended_in(tx, self.log, &[step_seq], now, deadline)
                .await?;
        }
        Ok(())
    }

    /// Writes a step that failed at its start, with the targets of its end
    /// hooks. The caller starts the hooks ([`Self::start_refusal_hooks_in`]).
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
        hooks: &DeclaredEndHooks,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        let ins_step_sql = format!(
            "INSERT INTO horsies.{} ( \
                 workflow_run_id, task_run_id, child_workflow_run_id, input_digest, \
                 started_at, ended_at, recorded_at, step_seq, ended_rank, segment, \
                 span_id, kind, state, retention_class_id, static_input, wake_up_span_id, \
                 hook_target_ids \
             ) VALUES ( \
                 $1, $2, $3, $4, \
                 $5, $5, $5, $6, $7, $8, \
                 horsies.horsies_step_span_id($1, $6), $9, 5::smallint, $10, $11, \
                 horsies.horsies_active_wake_up_span_id($1, $10), $12 \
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
                ParameterType::Int4Array,
            ],
            &[
                &self.wake_up.workflow_run_id(),
                &task_run_id,
                &child_workflow_run_id,
                &input_digest,
                &now,
                &step_seq,
                &ended_rank,
                &self.cursor.segment(),
                &kind.to_db_code(),
                &self.wake_up.retention_class_id(),
                &meta_bytes,
                &hooks.stored_ids(),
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
                &self.wake_up.workflow_run_id(),
                &now,
                &step_seq,
                &error_code_id,
                &self.wake_up.retention_class_id(),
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
            &[
                &self.wake_up.workflow_run_id(),
                &self.wake_up.retention_class_id(),
            ],
            deadline,
        )
        .await?;
        if step_change_has_own_event(kind, task_run_id, DurableStepState::Failed) {
            record_step_changes_in(
                tx,
                self.log,
                self.leaves.step_event_scope_of(
                    self.wake_up.location(),
                    self.wake_up
                        .claimed_generation("record a step change event"),
                ),
                &[StepStateChange {
                    step_seq,
                    step_kind: kind.to_db_code(),
                    state_after: DurableStepState::Failed.to_db_code(),
                }],
                now,
                deadline,
            )
            .await?;
        }
        Ok(())
    }

    /// Records the task step of `ended` as failed at its start, in `tx`: it
    /// has no task run. Gives its rows, as a replay loads them.
    async fn fail_task_step_at_start_in(
        &self,
        tx: &mut Transaction<'_>,
        ended: TaskStepEndedAtStart,
        metadata: DurableStepMetadata,
        hooks: &DeclaredEndHooks,
        deadline: WorkDeadline,
    ) -> Result<(RecordedStepRow, RecordedStepOutcomeRow), BrokerError> {
        let hook_plan = self
            .locked_refusal_hook_plan_in(tx, ended.step_seq, hooks, deadline)
            .await?;
        let error_code_id =
            lookup_engine_error_code_id_in(tx, self.log, ended.code, deadline).await?;
        let envelope = encode_step_error_envelope(ended.code, Some(&ended.message), None);
        self.insert_failed_step_in_tx(
            tx,
            ended.step_seq,
            DurableStepKind::QueuedTask,
            None,
            None,
            Some(ended.input_digest),
            ended.ended_at,
            ended.ended_rank,
            &metadata.encode(),
            error_code_id,
            &envelope,
            hooks,
            deadline,
        )
        .await?;
        let ended_at = ended.ended_at;
        self.start_refusal_hooks_in(tx, ended.step_seq, hook_plan.as_ref(), ended_at, deadline)
            .await?;
        let step = RecordedStepRow {
            step_seq: ended.step_seq,
            kind: DurableStepKind::QueuedTask,
            state: DurableStepState::Failed,
            segment: self.cursor.segment(),
            task_run_id: None,
            child_workflow_run_id: None,
            input_digest: Some(ended.input_digest),
            due_at: None,
            started_at: Some(ended.ended_at),
            ended_at: Some(ended.ended_at),
            ended_rank: Some(ended.ended_rank),
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata: Some(metadata),
        };
        let outcome = RecordedStepOutcomeRow {
            step_seq: ended.step_seq,
            outcome_kind: 2,
            error_code_id: Some(error_code_id),
            error_code: Some(ended.code.to_owned()),
            envelope: Some(envelope),
            signal_seq: None,
        };
        Ok((step, outcome))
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
                root: CodecRoot::workflow_run(self.root_workflow_run_id),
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
        tx.watch_spans(
            self.wake_up.workflow_run_id(),
            self.wake_up.retention_class_id(),
        );

        let result = async {
            let run = self
                .lock_and_fence_resolving_in_tx(&mut tx, deadline)
                .await?;
            let (db_now, _) =
                read_clock_and_stored_value_limit_in(&mut tx, self.log, deadline).await?;
            let rank = run.next_ended_rank;

            match encoded_res {
                Ok(stored_bytes) => {
                    let ins_step_sql = format!(
                        "INSERT INTO horsies.{} ( \
                             workflow_run_id, started_at, ended_at, recorded_at, step_seq, ended_rank, segment, \
                             span_id, kind, state, retention_class_id, static_input, wake_up_span_id \
                         ) VALUES ( \
                             $1, $2, $2, $2, $3, $4, $5, \
                             horsies.horsies_step_span_id($1, $3), 9::smallint, 4::smallint, $6, $7, horsies.horsies_active_wake_up_span_id($1, $6) \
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
                            &self.wake_up.workflow_run_id(),
                            &db_now,
                            &step_seq,
                            &rank,
                            &self.cursor.segment(),
                            &self.wake_up.retention_class_id(),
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
                            &self.wake_up.workflow_run_id(),
                            &db_now,
                            &step_seq,
                            &self.wake_up.retention_class_id(),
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
                        &[
                            &self.wake_up.workflow_run_id(),
                            &self.wake_up.retention_class_id(),
                        ],
                        deadline,
                    )
                    .await?;
                    self.record_step_change_in(
                        &mut tx,
                        DurableStepKind::RecordedValue,
                        step_seq,
                        DurableStepState::Succeeded,
                        db_now,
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
                    let err_id =
                        lookup_engine_error_code_id_in(&mut tx, self.log, code, deadline).await?;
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
                        &DeclaredEndHooks::NoHooks,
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
                            ended_at: Some(db_now),
                            deadline_cause: None,
                        },
                        true,
                    ))
                }
                Err(refusal) => Err(refused_by_codec(
                    step_seq,
                    StepCallKind::RecordValue,
                    &refusal,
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

/// The suspend signal of a new recorded call of a run that accepted a stop:
/// the body suspends with [`DurableSuspendReason::StopPending`], and the next
/// wake-up (due at once: the stop is in the inbox) applies the stop. Pure.
pub(super) fn stop_pending_signal(
    step_seq: i32,
    wake_up_generation: Option<i64>,
) -> DurableSuspendSignal {
    DurableSuspendSignal {
        step_seq,
        wake_up_generation,
        reason: DurableSuspendReason::StopPending,
        next_due_at: None,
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
///    and clean wake-up release ([`EndOrder`] beside the work that the body
///    left).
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
    run_driven_wake_up(
        pool,
        log,
        begun,
        options,
        CodeAccess::NoCode,
        move |handle: DurableContextHandle| async move {
            let mut context = handle.context().lock().await;
            body(&mut context).await
        },
    )
    .await
}

/// Runs the wake-up of `begun` over the body of the host code `body`: the body
/// gets the handle of the wake-up's context, and its end is settled by the
/// one rule of the engine (`settle_body_end`).
///
/// Errors: as [`run_durable_wake_up`].
pub(crate) async fn run_hosted_wake_up(
    pool: Arc<CorePool>,
    log: StatementLog,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    hosted: HostedCode,
    body: &dyn DurableBody,
) -> Result<DurableWakeUpReport, BrokerError> {
    run_driven_wake_up(
        pool,
        log,
        begun,
        options,
        CodeAccess::Hosted(Arc::new(hosted)),
        |handle| body.run(handle),
    )
    .await
}

/// The wake-up driver: everything of a wake-up except the way that the body
/// runs. `drive` starts the body over the handle of the wake-up's context.
///
/// It gives its report when nothing of the code of the body runs any more, nor
/// the work that this code left: the caller gives the seat to another run then.
async fn run_driven_wake_up<F, Body>(
    pool: Arc<CorePool>,
    log: StatementLog,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    code: CodeAccess,
    drive: F,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: FnOnce(DurableContextHandle) -> Body,
    Body: Future<Output = Result<DurableBodyResult, DurableBodyError>>,
{
    let work = Arc::new(WakeUpBodyScope::new(
        begun.workflow_run_id,
        WakeUpTime {
            left: options.wake_up_time_limit,
            cancel_grace: options.cancel_grace,
        },
        options.cancel.clone(),
    ));
    let written = Box::pin(run_and_write_end(
        pool, log, begun, options, code, drive, &work,
    ));
    let report = written.await;
    let run_has_its_end = report
        .as_ref()
        .is_ok_and(|report| report.outcome.is_the_end_of_the_run());
    if run_has_its_end {
        options.run_end.tell();
    }
    // A time limit that passes in this wait passed in the code of the run.
    let _user_phase = options.phase.enter(WakeUpPhase::ReplayOrUserCode);
    work.all_ended().await;
    report
}

/// When the end of a wake-up is written, beside the work that its body left. An
/// end after which the same work can start again waits for that work. An end that
/// the body gives its run does not: work that does not stop never holds back a
/// result.
///
/// That end is the end of the run when no step of the run is open. With an open
/// step the return starts the ending of the run, and a later wake-up writes the
/// end. That wake-up runs no code of the run, so it can start beside the work. But
/// a worker claims no wake-up of a run whose seat it still holds: with one worker
/// the end of such a run comes after the work.
///
/// A command (a cancel, a fail) can move the run into its ending while the body
/// runs. The next call of the body then stops it, and the end of such a run waits.
/// It has no result that work could hold back. And its end starts what must not
/// run beside the body: the end hooks, what waits for the run, and the next run in
/// its place of a run limit. The same holds when that body makes no other call and
/// gives an end: the end of the command stays, and it waits
/// ([`settle_run_not_active`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndOrder {
    /// At once: the body gave the end of the run, and no code of the run starts
    /// again after it.
    BeforeTheWorkEnded,
    /// When the work ended, or when it did not stop after its cancel rounds. An
    /// operator can let a quarantined run go on, so the end waits; but work that
    /// does not stop must not hide the cause of the quarantine. The rest: an
    /// operator who lets the run go on before the worker ended the child of such
    /// work starts the next wake-up beside it.
    AfterTheRounds,
    /// When the work ended: the next wake-up of the run can start at once, on
    /// each worker, or the end is the one of a run that a command stopped.
    AfterTheWorkEnded,
}

impl EndOrder {
    /// The order of the end of a body that ended with `ended`. Pure.
    fn of(ended: &Result<DurableBodyResult, DurableBodyError>) -> Self {
        match ended {
            Ok(
                DurableBodyResult::Completed(_)
                | DurableBodyResult::Failed { .. }
                | DurableBodyResult::CancelledByEndRequest(_),
            )
            | Err(DurableBodyError::WorkflowFailed { .. }) => Self::BeforeTheWorkEnded,
            Err(
                DurableBodyError::Quarantine(_)
                | DurableBodyError::NewSegment(_)
                | DurableBodyError::InvalidCall(_)
                | DurableBodyError::DatabaseFailureOfCall { .. },
            ) => Self::AfterTheRounds,
            Ok(DurableBodyResult::NewSegment { .. } | DurableBodyResult::Yield)
            | Err(
                DurableBodyError::Suspend(_)
                | DurableBodyError::WakeUpTimeLimit { .. }
                | DurableBodyError::LostClaim
                | DurableBodyError::RunNotActive {
                    state: HeldRunNotActive::Paused | HeldRunNotActive::Ending,
                }
                | DurableBodyError::RunAbsent
                | DurableBodyError::CallDeferred { .. }
                | DurableBodyError::VersionMoveRefused(_)
                | DurableBodyError::VersionMoveSuperseded
                | DurableBodyError::Broker(_),
            ) => Self::AfterTheWorkEnded,
        }
    }

    /// Waits until an end of this order may be written, beside `work`.
    async fn wait_for(self, work: &WakeUpBodyScope) {
        match self {
            Self::BeforeTheWorkEnded => {}
            Self::AfterTheRounds => work.rounds_over().await,
            Self::AfterTheWorkEnded => work.all_ended().await,
        }
    }
}

/// The end of a body, with the refusal of an end that came too early: a body
/// that returned (also a declared failure) after a suspend that it caught, or
/// before the last recorded step, quarantines the run. Any other end is
/// unchanged. Pure.
fn refuse_early_return(
    cursor: &ReplayCursor,
    ended: Result<DurableBodyResult, DurableBodyError>,
) -> Result<DurableBodyResult, DurableBodyError> {
    match &ended {
        Ok(_) | Err(DurableBodyError::WorkflowFailed { .. }) => {}
        Err(_) => return ended,
    }
    match cursor.verify_body_return_complete() {
        Ok(()) => ended,
        Err(mismatch) => Err(DurableBodyError::Quarantine(mismatch.detail)),
    }
}

/// Runs the body of the wake-up as the code of the scope `work`, and writes the
/// end of the wake-up in its order beside the work that the body left
/// ([`EndOrder`]).
///
/// Errors: as [`run_durable_wake_up`].
async fn run_and_write_end<F, Body>(
    pool: Arc<CorePool>,
    log: StatementLog,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    code: CodeAccess,
    drive: F,
    work: &Arc<WakeUpBodyScope>,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: FnOnce(DurableContextHandle) -> Body,
    Body: Future<Output = Result<DurableBodyResult, DurableBodyError>>,
{
    // The clock of the timers that stop the body: each reader of the deadline
    // reads the same one.
    let turn_started = tokio::time::Instant::now().into_std();
    let wake_up_deadline = turn_started + options.wake_up_time_limit;
    let deadline = pool.worker_parent_work_deadline();

    let mut conn = checkout_batch(&pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let classes =
        load_retention_classes_on(&mut conn, log, &[begun.retention_class_id], deadline).await?;
    let Some(&class_meta) = classes.get(&begun.retention_class_id) else {
        return Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::RunAbsent,
            segment: SegmentLoad::NotLoaded,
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

    // The claim time of the wake-up's entry (for inline and database step
    // attempt rows). No claimed entry of this wake-up: its claim is gone, and
    // the wake-up writes nothing.
    let q_rows = query_on(
        &mut conn,
        log,
        &READ_WAKE_UP_CLAIMED_AT
            .bind()
            .value(&begun.workflow_run_id)
            .value(&begun.worker_id)
            .value(&begun.claim_generation)
            .finish(),
        deadline,
    )
    .await?;
    let Some(claimed_row) = first_row(q_rows) else {
        return Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::LostClaim,
            segment: SegmentLoad::NotLoaded,
        });
    };
    let wake_up_claimed_at: DateTime<Utc> =
        column(&claimed_row, &READ_WAKE_UP_CLAIMED_AT, "claimed_at")?;

    // Phase 1: atomic reconciliation of inbox, due timers, stop_steps, and lost inline attempts.
    let phase1 = {
        let _db_phase = options.phase.enter(WakeUpPhase::HorsiesDbCall);
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
        match phase1_reconcile_in_tx(
            &mut tx,
            &Phase1Input {
                log,
                leaves: &leaves,
                task_runs_leaf: &task_runs_leaf,
                sup_leaf: &sup_leaf,
                begun,
                deadline,
            },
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
        cancelled_step_causes,
        child_cascades,
        emitted_notices,
        quarantine_defect,
        phase1_steps_recorded,
        step_hooks: _,
        open_with_work: _,
        reconciled_at: _,
    } = match phase1 {
        Phase1Result::Ready(out) => *out,
        Phase1Result::LostClaim => {
            return Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::LostClaim,
                segment: SegmentLoad::NotLoaded,
            });
        }
        Phase1Result::RunAbsent => {
            return Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::RunAbsent,
                segment: SegmentLoad::NotLoaded,
            });
        }
    };

    // Every count of this turn is the count of the whole wake-up.
    let phase1_steps_recorded = options
        .steps_recorded_before
        .saturating_add(phase1_steps_recorded);

    if !child_cascades.is_empty() {
        let _db_phase = options.phase.enter(WakeUpPhase::HorsiesDbCall);
        Box::pin(deliver_child_cascades(
            &pool,
            &mut conn,
            log,
            leaves.parent_run(begun),
            &child_cascades,
        ))
        .await?;
    }
    let origin = run.run_origin();
    let root_origin = match run.root_workflow_run_id == run.id {
        true => origin.clone(),
        false => {
            let root = (run.root_workflow_run_id, begun.retention_class_id);
            // The delivery to many children can use the time of the first phase.
            let deadline = pool.worker_parent_work_deadline();
            load_root_origin_on(&mut conn, log, &leaves.run_leaf, root, deadline).await?
        }
    };
    drop(conn);

    if emitted_notices || !child_cascades.is_empty() {
        NoticePump::poke(&options.notice_pump);
    }

    let loaded_segment = SegmentLoad::Loaded {
        segment: run.segment,
        first_seq: run.segment_first_seq,
        loaded_steps: steps.len(),
    };
    let end_window_ends_at = run.end_window_ends_at;
    let open_wait_due = steps
        .iter()
        .filter(|step| !step.state.is_ended())
        .filter_map(|step| step.due_at)
        .min();

    // Quarantine immediately if Phase 1 detected an unrecorded older wake-up defect (code 15).
    if let Some(detail) = quarantine_defect {
        let written = quarantine_durable_run(
            &pool,
            log,
            begun,
            &detail,
            phase1_steps_recorded,
            Some(&options.notice_pump),
        )
        .await?;
        if let QuarantineWrite::StateKept(state) = written {
            panic!(
                "phase-1 quarantine of {:?} kept state {state:?}",
                detail.reason()
            );
        }
        return Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::Quarantined {
                reason: detail.reason(),
                steps_recorded: phase1_steps_recorded,
            },
            segment: loaded_segment,
        });
    }

    // If run is Paused (state 2), suspend cleanly without running body.
    if run.state == 2 {
        let released = suspend_wake_up(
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
        let outcome = turn_outcome_of_release(
            begun,
            released,
            DurableTurnOutcome::Suspend {
                steps_recorded: phase1_steps_recorded,
                next_due_at: earliest_due(open_wait_due, end_window_ends_at),
            },
        )?;
        return Ok(DurableWakeUpReport {
            outcome,
            segment: loaded_segment,
        });
    }

    // If run is ENDING (state 4), drain open steps & children, and finish if open_steps == 0.
    if run.state == 4 {
        let _db_phase = options.phase.enter(WakeUpPhase::HorsiesDbCall);
        let outcome = drive_ending_drain(
            &pool,
            log,
            &leaves,
            begun,
            &steps,
            options.codec.as_ref(),
            phase1_steps_recorded,
            Some(&options.notice_pump),
        )
        .await?;
        return Ok(DurableWakeUpReport {
            outcome,
            segment: loaded_segment,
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
            let written = quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                phase1_steps_recorded,
                Some(&options.notice_pump),
            )
            .await?;
            if let QuarantineWrite::StateKept(state) = written {
                panic!(
                    "input quarantine of {:?} kept state {state:?}",
                    detail.reason()
                );
            }
            return Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Quarantined {
                    reason,
                    steps_recorded: phase1_steps_recorded,
                },
                segment: loaded_segment,
            });
        }
    };

    let max_cap = options
        .max_steps_per_segment
        .clamp(1, MAX_STEPS_PER_SEGMENT_MAXIMUM as i32);
    let mut cursor = ReplayCursor::new(
        run.segment,
        run.segment_first_seq,
        Some(max_cap),
        steps,
        outcomes,
    );
    cursor.set_cancelled_step_causes(cancelled_step_causes);

    let context = DurableContext {
        pool: Arc::clone(&pool),
        log,
        codec: Arc::clone(&options.codec),
        leaves: leaves.clone(),
        wake_up: ContextWakeUp::Claimed {
            begun: begun.clone(),
            claimed_at: wake_up_claimed_at,
        },
        version_meta,
        root_workflow_run_id: run.root_workflow_run_id,
        depth: run.depth,
        trace_id: run.trace_id,
        trace_carrier: run.trace_carrier.clone(),
        stored_value_limit,
        decoded_input,
        cursor,
        open_steps: run.open_steps,
        failed_steps: run.failed_steps,
        next_ended_rank: run.next_ended_rank,
        phase: options.phase.clone(),
        wake_up_deadline,
        cancel: options.cancel.clone(),
        work_came: options.work_came.clone(),
        work: Arc::clone(work),
        notice_pump: Arc::clone(&options.notice_pump),
        emitted_notices: false,
        hook_targets: Arc::clone(&options.hook_targets),
        registry_cache: Arc::clone(&options.registry_cache),
        version_move: MoveReplay::of_begun(begun),
        pending_record: None,
        staged_segment_refusals: Vec::new(),
        origin,
        root_origin,
    };

    // Phase 2: execute user durable function body over the deterministic replay cursor.
    let handle = DurableContextHandle::with_code(context, code);
    let ended = {
        let _user_phase = options.phase.enter(WakeUpPhase::ReplayOrUserCode);
        let body = CaughtBody::watching(async { drive(handle.clone()).await }, handle.clone());
        run_body_to_its_end(body, &handle, work).await
    };
    // The engine writes the end of the turn: a time limit that passes from here
    // on did not pass in the code of the run, but for the wait for the work that
    // the body left.
    let _db_phase = options.phase.enter(WakeUpPhase::HorsiesDbCall);
    let body_res = settle_ended_body(&handle, ended).await;
    let mut ctx = handle.context().lock().await;
    // A refusal of `new_segment` that no call wrote yet is written now.
    let body_res = match (ctx.write_staged_segment_refusals().await, body_res) {
        (Ok(()), ended) => ended,
        (Err(error), Ok(_) | Err(DurableBodyError::Suspend(_))) => Err(error),
        (Err(_), failed @ Err(_)) => failed,
    };
    // A wake-up that replays a pending version settles the move first.
    let body_res = settle_move_replay(&mut ctx, body_res).await;
    let body_res = refuse_undeclarable_end_code(body_res);
    let body_res = refuse_early_return(&ctx.cursor, body_res);
    {
        let _user_phase = options.phase.enter(WakeUpPhase::ReplayOrUserCode);
        EndOrder::of(&body_res).wait_for(work).await;
    }

    let total_steps_recorded =
        phase1_steps_recorded.saturating_add(ctx.cursor.new_steps_recorded());
    if ctx.emitted_notices {
        NoticePump::poke(&options.notice_pump);
    }

    // Phase 3: settle the wake-up turn based on body result.
    match body_res {
        Err(DurableBodyError::Suspend(sig)) => Ok(DurableWakeUpReport {
            outcome: suspend_or_linger(
                &pool,
                log,
                &leaves,
                begun,
                options.linger,
                &sig,
                SuspendFacts {
                    steps_recorded: total_steps_recorded,
                    next_due_at: earliest_due(sig.next_due_at, end_window_ends_at),
                    before_inline_retry: ctx.cursor.stands_before_inline_retry(),
                },
            )
            .await?,
            segment: loaded_segment,
        }),
        Err(DurableBodyError::Quarantine(detail)) => {
            let written = quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                Some(&options.notice_pump),
            )
            .await?;
            let outcome = Box::pin(settle_quarantine_write(
                &ctx,
                written,
                detail.reason(),
                total_steps_recorded,
            ))
            .await?;
            Ok(DurableWakeUpReport {
                outcome,
                segment: loaded_segment,
            })
        }
        Err(DurableBodyError::WakeUpTimeLimit { .. }) => Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::WakeUpTimeLimit {
                steps_recorded: total_steps_recorded,
            },
            segment: loaded_segment,
        }),
        Err(DurableBodyError::CallDeferred { .. }) => {
            // Nothing of the call is recorded: the wake-up yields, and the
            // next wake-up replays to the call and makes it again.
            let released = yield_wake_up(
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
                outcome: turn_outcome_of_release(
                    begun,
                    released,
                    DurableTurnOutcome::Yield {
                        steps_recorded: total_steps_recorded,
                    },
                )?,
                segment: loaded_segment,
            })
        }
        Err(DurableBodyError::RunNotActive { state }) => Ok(DurableWakeUpReport {
            outcome: settle_run_not_active(&ctx, state, total_steps_recorded).await?,
            segment: loaded_segment,
        }),
        Err(DurableBodyError::LostClaim) => Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::LostClaim,
            segment: loaded_segment,
        }),
        Err(DurableBodyError::VersionMoveRefused(difference)) => Ok(DurableWakeUpReport {
            outcome: end_wake_up_of_unsettled_move(
                &ctx,
                UnsettledMove::Refused(difference),
                total_steps_recorded,
            )
            .await?,
            segment: loaded_segment,
        }),
        Err(DurableBodyError::VersionMoveSuperseded) => Ok(DurableWakeUpReport {
            outcome: end_wake_up_of_unsettled_move(
                &ctx,
                UnsettledMove::Superseded,
                total_steps_recorded,
            )
            .await?,
            segment: loaded_segment,
        }),
        Err(DurableBodyError::RunAbsent) => Ok(DurableWakeUpReport {
            outcome: DurableTurnOutcome::RunAbsent,
            segment: loaded_segment,
        }),
        Err(DurableBodyError::Broker(err)) => Err(err),
        Err(DurableBodyError::NewSegment(err)) => {
            // Uncaught new_segment error (e.g. NewSegmentWithOpenSteps) -> WorkflowCodeRaised.
            let detail = QuarantineDetail::code_raised(
                CodePlace::DurableFunctionBody,
                &format!("uncaught new_segment error: {err}"),
            );
            let reason = detail.reason();
            let written = quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                Some(&options.notice_pump),
            )
            .await?;
            let outcome = Box::pin(settle_quarantine_write(
                &ctx,
                written,
                reason,
                total_steps_recorded,
            ))
            .await?;
            Ok(DurableWakeUpReport {
                outcome,
                segment: loaded_segment,
            })
        }
        Err(DurableBodyError::InvalidCall(cause)) => {
            let detail =
                QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, &cause.to_string());
            let reason = detail.reason();
            let written = quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                Some(&options.notice_pump),
            )
            .await?;
            let outcome = Box::pin(settle_quarantine_write(
                &ctx,
                written,
                reason,
                total_steps_recorded,
            ))
            .await?;
            Ok(DurableWakeUpReport {
                outcome,
                segment: loaded_segment,
            })
        }
        // The reply of a database failure that a body saw is returned with an
        // open seal only by a body that made it up: the seal of a real failure
        // ends the wake-up with the original error before this match.
        Err(DurableBodyError::DatabaseFailureOfCall { detail: seen }) => {
            let detail =
                QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, seen.as_str());
            let reason = detail.reason();
            let written = quarantine_durable_run(
                &pool,
                log,
                begun,
                &detail,
                total_steps_recorded,
                Some(&options.notice_pump),
            )
            .await?;
            let outcome = Box::pin(settle_quarantine_write(
                &ctx,
                written,
                reason,
                total_steps_recorded,
            ))
            .await?;
            Ok(DurableWakeUpReport {
                outcome,
                segment: loaded_segment,
            })
        }
        Err(DurableBodyError::WorkflowFailed {
            error_code,
            error_message,
            error_data,
        }) => {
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
                Some(&options.notice_pump),
            )
            .await?;
            Ok(DurableWakeUpReport {
                outcome,
                segment: loaded_segment,
            })
        }
        Ok(body_val) => {
            match body_val {
                DurableBodyResult::Completed(plain_output) => {
                    let (intended_end, output, error) =
                        match result_exceeds_limit(&ctx, &plain_output) {
                            false => (7, Some(plain_output.as_slice()), None),
                            true => (
                                8,
                                None,
                                Some(DeclaredEndError {
                                    code: BuiltInCode::ResultTooLarge.as_str(),
                                    message: Some(RESULT_TOO_LARGE_MESSAGE),
                                    data_plain: None,
                                }),
                            ),
                        };
                    let outcome = settle_durable_terminal_return(
                        &pool,
                        log,
                        &leaves,
                        begun,
                        &ctx,
                        intended_end,
                        output,
                        error,
                        total_steps_recorded,
                        Some(&options.notice_pump),
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome,
                        segment: loaded_segment,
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
                        Some(&options.notice_pump),
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome,
                        segment: loaded_segment,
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
                        Some(&options.notice_pump),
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
                            segment: loaded_segment,
                        }),
                        Ok(SegmentTransitionOutcome::QuarantinedVersionNotRegistered {
                            ..
                        }) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::Quarantined {
                                reason: QuarantineReason::NewSegmentVersionNotRegistered,
                                steps_recorded: total_steps_recorded,
                            },
                            segment: loaded_segment,
                        }),
                        Ok(SegmentTransitionOutcome::LostClaim) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::LostClaim,
                            segment: loaded_segment,
                        }),
                        // A pause moved the run while its body ran: nothing of the
                        // segment is written, and the wake-up yields. The next
                        // wake-up finds the run paused and suspends; after the
                        // resume, the body replays to its new segment again.
                        Ok(SegmentTransitionOutcome::RunPaused) => {
                            let released = yield_wake_up(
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
                                outcome: turn_outcome_of_release(
                                    begun,
                                    released,
                                    DurableTurnOutcome::RunPausedAtNewSegment {
                                        steps_recorded: total_steps_recorded,
                                    },
                                )?,
                                segment: loaded_segment,
                            })
                        }
                        // A command moved the run into its ending while its body
                        // ran. An ending keeps its first end: the new segment is
                        // dropped, and the ending drains, as for a return.
                        Ok(SegmentTransitionOutcome::RunInItsEnding) => Ok(DurableWakeUpReport {
                            outcome: settle_run_not_active(
                                &ctx,
                                HeldRunNotActive::Ending,
                                total_steps_recorded,
                            )
                            .await?,
                            segment: loaded_segment,
                        }),
                        Ok(SegmentTransitionOutcome::WakeUpAbsent) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::WakeUpAbsent,
                            segment: loaded_segment,
                        }),
                        Ok(SegmentTransitionOutcome::RunEndedAtRelease) => {
                            Ok(DurableWakeUpReport {
                                outcome: DurableTurnOutcome::RunEndedAtRelease,
                                segment: loaded_segment,
                            })
                        }
                        Ok(SegmentTransitionOutcome::RunAbsent) => Ok(DurableWakeUpReport {
                            outcome: DurableTurnOutcome::RunAbsent,
                            segment: loaded_segment,
                        }),
                        Err(NewSegmentError::Broker(err)) => Err(err),
                        Err(other) => {
                            let detail = QuarantineDetail::code_raised(
                                CodePlace::DurableFunctionBody,
                                &format!("new_segment refused at commit: {other}"),
                            );
                            let reason = detail.reason();
                            let written = quarantine_durable_run(
                                &pool,
                                log,
                                begun,
                                &detail,
                                total_steps_recorded,
                                Some(&options.notice_pump),
                            )
                            .await?;
                            let outcome = Box::pin(settle_quarantine_write(
                                &ctx,
                                written,
                                reason,
                                total_steps_recorded,
                            ))
                            .await?;
                            Ok(DurableWakeUpReport {
                                outcome,
                                segment: loaded_segment,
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
                        Some(&options.notice_pump),
                    )
                    .await?;
                    Ok(DurableWakeUpReport {
                        outcome,
                        segment: loaded_segment,
                    })
                }
                DurableBodyResult::Yield => {
                    let released = yield_wake_up(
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
                        outcome: turn_outcome_of_release(
                            begun,
                            released,
                            DurableTurnOutcome::Yield {
                                steps_recorded: total_steps_recorded,
                            },
                        )?,
                        segment: loaded_segment,
                    })
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Terminal settlement & ENDING drain (`ChildAtParentEnd::Cancel` vs `KeepRunning`)
// ---------------------------------------------------------------------------

/// The message of the failure of a run whose result is above the stored
/// value limit.
const RESULT_TOO_LARGE_MESSAGE: &str =
    "the result of the durable function is above the stored value limit";

/// Whether the result `plain_output` of the run is above its stored value
/// limit once the codec encoded it. Pure.
fn result_exceeds_limit(ctx: &DurableContext, plain_output: &[u8]) -> bool {
    matches!(
        encode_stored_bytes(
            Some(ctx.codec.as_ref()),
            plain_output,
            &CodecContext {
                root: CodecRoot::workflow_run(ctx.root_workflow_run_id),
                role: CodecRole::Output,
            },
            Some(ctx.stored_value_limit),
        ),
        Err(ValueCodecError::StoredSizeExceeded { .. })
    )
}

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
                        root: CodecRoot::workflow_run(ctx.root_workflow_run_id),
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
        // Error data above the stored value limit is dropped, as the end of a
        // task run drops it (`broker::terminalization`); any other encode
        // failure is an error, never data that silently disappears.
        let encoded_data = match data_plain {
            Some(plain) => match encode_stored_bytes(
                Some(ctx.codec.as_ref()),
                plain,
                &CodecContext {
                    root: CodecRoot::workflow_run(ctx.root_workflow_run_id),
                    role: CodecRole::ErrorData,
                },
                Some(ctx.stored_value_limit),
            ) {
                Ok(encoded) => Some(encoded),
                Err(ValueCodecError::StoredSizeExceeded { .. }) => None,
                Err(err) => {
                    return Err(BrokerError::HistoryReadContract(format!(
                        "failed to encode the error data of durable workflow run {}: {err}",
                        begun.workflow_run_id
                    )))
                }
            },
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
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_WORKFLOW_RUN_EXCL, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);
    let meets = match return_meets_in(&mut tx, log, leaves, begun, deadline).await {
        Ok(meets) => meets,
        Err(err) => {
            let _ = roll_back(tx, deadline).await;
            return Err(err);
        }
    };
    let steps_vec: Vec<RecordedStepRow> = ctx.cursor.steps().cloned().collect();
    match meets {
        ReturnMeets::RunAbsent => {
            roll_back(tx, deadline).await?;
            Ok(DurableTurnOutcome::RunAbsent)
        }
        ReturnMeets::LostClaim => {
            roll_back(tx, deadline).await?;
            Ok(DurableTurnOutcome::LostClaim)
        }
        // A command (an operator's cancel or fail) moved the run into its
        // ending while the body ran. An ending keeps its first end: the return
        // is dropped, and the ending drains with its own end and result.
        ReturnMeets::RunInItsEnding => {
            roll_back(tx, deadline).await?;
            drop(conn);
            settle_run_not_active(ctx, HeldRunNotActive::Ending, steps_recorded).await
        }
        // No open step: the return ends the run in the transaction that
        // holds the run row since its state was read.
        ReturnMeets::OpenRun if ctx.open_steps <= 0 => {
            let end = durable_run_end(
                begun,
                intended_end,
                payload.as_deref(),
                None,
                return_cause,
                steps_recorded,
            );
            commit_durable_run_end(tx, log, &end, notice_pump, deadline).await
        }
        // Open steps remain: the run enters its ending (`state = 4`) with the
        // return's end and result, then drains.
        ReturnMeets::OpenRun => {
            let entered = query_in(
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
                    .value(&None::<DateTime<Utc>>)
                    .finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)
            .and_then(|rows| {
                EnterEndingAnswer::of_rows(rows, &CALL_ENTER_WORKFLOW_ENDING, begun.workflow_run_id)
            })
            .and_then(|answer| {
                answer.require(
                    EnterEndingAnswer::Entered,
                    CALL_ENTER_WORKFLOW_ENDING.name(),
                    begun.workflow_run_id,
                )
            });
            if let Err(err) = entered {
                let _ = roll_back(tx, deadline).await;
                return Err(err);
            }
            tx.commit(deadline).await.map_err(BrokerError::from)?;
            drop(conn);
            drive_ending_drain(
                pool,
                log,
                leaves,
                begun,
                &steps_vec,
                ctx.codec.as_ref(),
                steps_recorded,
                notice_pump,
            )
            .await
        }
    }
}

/// The run of a wake-up whose body returned, as the locked run row shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReturnMeets {
    /// The run has no row.
    RunAbsent,
    /// The run's wake-up is no longer the claim of this wake-up.
    LostClaim,
    /// The run is active or paused: the return ends it.
    OpenRun,
    /// The run entered its ending by a command while the body ran.
    RunInItsEnding,
}

/// Locks the run row of `begun` (`FOR UPDATE`, the first lock of the
/// engine's order) in `tx` and reads what the return of its body meets.
/// It writes nothing.
///
/// Errors: [`BrokerError`] for a statement that failed or a row that does
/// not decode; [`BrokerError::ClaimContract`] naming the run, the
/// generation and the state for a run that this wake-up holds claimed
/// while it is quarantined or ended: every writer of these states ends or
/// replaces the claim in the same transaction.
async fn return_meets_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    deadline: WorkDeadline,
) -> Result<ReturnMeets, BrokerError> {
    let Some(run) = load_durable_run_row_in(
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
        return Ok(ReturnMeets::RunAbsent);
    };
    if !run.is_claimed_by(begun) {
        return Ok(ReturnMeets::LostClaim);
    }
    Ok(
        match held_run_state(begun.workflow_run_id, begun.claim_generation, run.state)? {
            HeldRunState::Active | HeldRunState::Paused => ReturnMeets::OpenRun,
            HeldRunState::Ending => ReturnMeets::RunInItsEnding,
        },
    )
}

/// Whether a fenced call starts new work or resolves inside a paused run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FenceCall {
    /// A call that would start a new run or a new attempt: a paused run
    /// refuses it with `RunNotActive { Paused }`.
    StartsNewWork,
    /// A call that resolves (wait, sleep, read, command to another run,
    /// publish, record, reply, signal, stop of steps): a paused run lets it
    /// resolve, and an ending run still refuses it.
    ResolvesWhilePaused,
}

/// The state of a durable run whose wake-up the reader holds claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeldRunState {
    Active,
    /// A pause command moved the run to paused while its body ran.
    Paused,
    /// A command (an operator's cancel or fail) moved the run into its ending
    /// while its body ran.
    Ending,
}

/// The state code `state` of run `workflow_run_id`, read under the claim of
/// the wake-up of generation `generation`, as a [`HeldRunState`]. Pure.
///
/// Errors: [`BrokerError::ClaimContract`] naming the run, the generation and
/// the state for a quarantined or ended run, whose writer ends or replaces
/// the claim in the same transaction, and for a code outside the CHECK.
pub(super) fn held_run_state(
    workflow_run_id: Uuid,
    generation: i64,
    state: i16,
) -> Result<HeldRunState, BrokerError> {
    match WorkflowRunState::from_db_code(state) {
        Some(WorkflowRunState::Active) => Ok(HeldRunState::Active),
        Some(WorkflowRunState::Paused) => Ok(HeldRunState::Paused),
        Some(WorkflowRunState::Ending) => Ok(HeldRunState::Ending),
        Some(
            WorkflowRunState::Quarantined
            | WorkflowRunState::QuarantinedWhilePaused
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired,
        )
        | None => Err(BrokerError::ClaimContract(format!(
            "durable run {workflow_run_id} is in state {state} while its wake-up of generation \
             {generation} holds the claim: the writer of that state ends or replaces the claim"
        ))),
    }
}

/// The engine rule for a wake-up that found its run not active under the held
/// claim, at a call of its body or at the write of the end that the body gave: a
/// paused run yields the wake-up without new work, and an ending run drains its
/// ending.
///
/// A command moved the run into that ending while the body ran. The drain can end
/// the run, so it waits until nothing of the body runs any more, whatever end the
/// body gave ([`EndOrder`]).
pub(in crate::workflow_engine::durable) async fn settle_run_not_active(
    ctx: &DurableContext,
    state: HeldRunNotActive,
    steps_recorded: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = ctx.wake_up.begun();
    match state {
        HeldRunNotActive::Paused => {
            let released = yield_wake_up(
                &ctx.pool,
                ctx.log,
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
            turn_outcome_of_release(
                begun,
                released,
                DurableTurnOutcome::RunPausedAtCall { steps_recorded },
            )
        }
        HeldRunNotActive::Ending => {
            {
                // A time limit that passes in this wait passed in the code of the run.
                let _user_phase = ctx.phase.enter(WakeUpPhase::ReplayOrUserCode);
                ctx.body_work().all_ended().await;
            }
            let steps: Vec<RecordedStepRow> = ctx.cursor.steps().cloned().collect();
            drive_ending_drain(
                &ctx.pool,
                ctx.log,
                &ctx.leaves,
                begun,
                &steps,
                ctx.codec.as_ref(),
                steps_recorded,
                Some(&ctx.notice_pump),
            )
            .await
        }
    }
}

/// Drains the ending of the run of `begun`: ends or stops its open steps
/// by the ending's task policy, and ends the run with the ending's end and
/// stored result once no step is open; else suspends the wake-up. The end,
/// the policy and the result are the facts of the locked run row, never of a
/// copy that the turn read earlier.
///
/// A run that is gone answers `RunAbsent` and a wake-up that lost its claim
/// answers `LostClaim`; both write nothing.
#[allow(clippy::too_many_arguments)]
async fn drive_ending_drain(
    pool: &CorePool,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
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
        tx.watch_spans(begun.workflow_run_id, begun.retention_class_id);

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
                return Ok::<_, BrokerError>(DrainLock::RunAbsent);
            };
            if !run.is_claimed_by(begun) {
                return Ok(DrainLock::LostClaim);
            }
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

            let (db_now, _) = read_clock_and_stored_value_limit_in(&mut tx, log, deadline).await?;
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
            let ending = EndingFacts::of_run(
                LOAD_DURABLE_RUN_ROW,
                run.id,
                run.state,
                run.intended_end,
                run.ending_task_policy,
            )?;
            let pol = ending.task_policy().to_db_code();
            let mut cascades = ChildCascades::default();
            let mut emitted_notices = false;
            let mut open_wait_seqs_to_delete: Vec<i32> = Vec::new();
            let mut open_task_steps: Vec<(i32, Uuid)> = Vec::new();
            let mut steps_between_attempts: Vec<StepBetweenAttempts> = Vec::new();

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
                        record_durable_step_change_in(
                            &mut tx,
                            log,
                            leaves.step_event_scope(begun),
                            step.kind,
                            step.step_seq,
                            DurableStepState::Cancelled,
                            db_now,
                            deadline,
                        )
                        .await?;
                    }
                    DurableStepKind::QueuedTask => {
                        let Some(tid) = step.task_run_id else {
                            return Err(started_step_without_work(
                                begun.workflow_run_id,
                                step,
                                "task_run_id",
                            ));
                        };
                        open_task_steps.push((step.step_seq, tid));
                    }
                    DurableStepKind::ChildWorkflow => {
                        let Some(cid) = step.child_workflow_run_id else {
                            return Err(started_step_without_work(
                                begun.workflow_run_id,
                                step,
                                "child_workflow_run_id",
                            ));
                        };
                        // `start_child` writes the metadata of every child step.
                        let Some(meta) = step.metadata.as_ref() else {
                            return Err(BrokerError::HistoryReadContract(format!(
                                "child step {} of durable workflow run {} has no metadata: \
                                 its policy at the parent's end is not known",
                                step.step_seq, begun.workflow_run_id
                            )));
                        };
                        let child_policy = meta.when_parent_ends;
                        match child_policy {
                            ChildAtParentEnd::Cancel => {
                                cascades.send(cid, ChildCommand::Cancel(ending.task_policy()));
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
                                    record_durable_step_change_in(
                                        &mut tx,
                                        log,
                                        leaves.step_event_scope(begun),
                                        DurableStepKind::ChildWorkflow,
                                        step.step_seq,
                                        DurableStepState::Released,
                                        db_now,
                                        deadline,
                                    )
                                    .await?;
                                }
                                let _ = insert_durable_workflow_event_in(
                                    &mut tx,
                                    log,
                                    &leaves.events_leaf,
                                    (begun.workflow_run_id, begun.retention_class_id),
                                    &DurableWorkflowEvent {
                                        at: db_now,
                                        kind: WorkflowEventKind::ReleasedChildStep,
                                        code: None,
                                        step_seq: Some(step.step_seq),
                                        data: Some(cid.as_bytes()),
                                        state_after: None,
                                    },
                                    deadline,
                                )
                                .await?;
                            }
                        }
                    }
                    // Its attempts run inside a wake-up of this run, and this
                    // wake-up drains: no attempt is in flight.
                    DurableStepKind::InlineTask | DurableStepKind::DatabaseTask => {
                        let Some(task_run_id) = step.task_run_id else {
                            return Err(started_step_without_work(
                                begun.workflow_run_id,
                                step,
                                "task_run_id",
                            ));
                        };
                        steps_between_attempts.push(StepBetweenAttempts {
                            step_seq: step.step_seq,
                            task_run_id,
                        });
                    }
                    // No open work of these kinds is ended by the drain here.
                    DurableStepKind::SignalWait
                    | DurableStepKind::RecordedCommand
                    | DurableStepKind::PublishedValue
                    | DurableStepKind::RecordedValue
                    | DurableStepKind::SignalReply
                    | DurableStepKind::RecordedRead
                    | DurableStepKind::SignalOrStart
                    | DurableStepKind::Signal
                    | DurableStepKind::JoinNode
                    | DurableStepKind::Send
                    | DurableStepKind::Start => {}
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
                let _ = lookup_engine_error_code_id_in(&mut tx, log, cancel_code, deadline).await?;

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
                    let batch_out = end_task_runs_in_tx(
                        &mut tx,
                        log,
                        Some(codec),
                        &cancel_items,
                        EndBatchOptions::of_run_locked_at(db_now),
                        deadline,
                    )
                    .await?;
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
                    owe_stop_notices_in(&mut tx, log, &running_tids, deadline).await?;
                    emitted_notices = true;
                }
            }

            // The limit key locks of the hooks are held in both branches above.
            for step in steps_between_attempts {
                end_step_between_attempts_in(
                    &mut tx,
                    log,
                    own_run,
                    &leaves.steps_leaf,
                    step,
                    EndByWakeUp {
                        run_locked_at: db_now,
                        ended_rank: run.next_ended_rank,
                    },
                    deadline,
                )
                .await?;
                run.next_ended_rank += 1;
                run.open_steps = (run.open_steps - 1).max(0);
                drain_ended.push(step.step_seq);
                emitted_notices = true;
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

            let end_state = ending.intended_end().to_db_code();
            Ok(DrainLock::Drained((
                run.open_steps,
                cascades,
                emitted_notices,
                end_state,
                pol,
                run.result_or_error,
            )))
        }
        .await;

        match res {
            Ok(DrainLock::Drained(tuple)) => {
                tx.commit(deadline).await.map_err(BrokerError::from)?;
                tuple
            }
            Ok(DrainLock::RunAbsent) => {
                roll_back(tx, deadline).await?;
                return Ok(DurableTurnOutcome::RunAbsent);
            }
            Ok(DrainLock::LostClaim) => {
                roll_back(tx, deadline).await?;
                return Ok(DurableTurnOutcome::LostClaim);
            }
            Err(err) => {
                let _ = roll_back(tx, deadline).await;
                return Err(err);
            }
        }
    };

    if !cascades.is_empty() {
        Box::pin(deliver_child_cascades(
            pool,
            &mut conn,
            log,
            leaves.parent_run(begun),
            &cascades,
        ))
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

    let released = suspend_wake_up(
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

    turn_outcome_of_release(
        begun,
        released,
        DurableTurnOutcome::Ending {
            steps_recorded,
            open_steps_remaining: remaining_open,
        },
    )
}

/// What the locked part of an ending drain found: the run gone, the claim
/// lost (nothing written in either), or the drain's facts for the end.
enum DrainLock<T> {
    RunAbsent,
    LostClaim,
    Drained(T),
}

/// The outcome of the turn of `begun` after its clean release answered
/// `released`: `applied` when the release applied its end. Pure.
///
/// Errors: [`BrokerError::ClaimContract`] for an answer that a clean release
/// of a held claim never gives (see [`CleanReleaseOutcome::of_release`]).
pub(crate) fn turn_outcome_of_release(
    begun: &BegunWakeUp,
    released: WakeUpReleaseOutcome,
    applied: DurableTurnOutcome,
) -> Result<DurableTurnOutcome, BrokerError> {
    let release =
        CleanReleaseOutcome::of_release(begun.workflow_run_id, begun.claim_generation, released)?;
    Ok(match release {
        CleanReleaseOutcome::Applied => applied,
        CleanReleaseOutcome::LostClaim => DurableTurnOutcome::LostClaim,
        CleanReleaseOutcome::WakeUpAbsent => DurableTurnOutcome::WakeUpAbsent,
        CleanReleaseOutcome::RunAbsent => DurableTurnOutcome::RunAbsent,
        CleanReleaseOutcome::RunEnded => DurableTurnOutcome::RunEndedAtRelease,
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
    let end = durable_run_end(
        begun,
        end_state,
        result_or_error,
        ending_task_policy,
        cause,
        steps_recorded,
    );
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_END_WORKFLOW_RUN, deadline).await?;
    let tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;
    commit_durable_run_end(tx, log, &end, notice_pump, deadline).await
}

/// The end that the wake-up `begun` writes for its run with
/// `horsies_end_workflow_run`, under the wake-up's claim. Pure.
///
/// Panics (a defect of the caller): `end_state` is no end state (7 to 10).
fn durable_run_end(
    begun: &BegunWakeUp,
    end_state: i16,
    result_or_error: Option<&[u8]>,
    ending_task_policy: Option<i16>,
    cause: i16,
    steps_recorded: i32,
) -> WorkflowRunEnd {
    let state = match WorkflowRunState::from_db_code(end_state) {
        Some(
            state @ (WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired),
        ) => state,
        Some(
            WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::QuarantinedWhilePaused,
        )
        | None => panic!(
            "durable run {}: the engine ends it with state code {end_state}, which is no end state",
            begun.workflow_run_id
        ),
    };
    WorkflowRunEnd {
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
    }
}

/// Writes `end` in `tx`, commits it, and pokes the notice pump. It answers
/// the turn's outcome by what the end wrote.
///
/// Errors: [`BrokerError`] for a statement that failed or a commit that
/// failed; the transaction is rolled back (or, after a failed statement,
/// dropped) and nothing of the end stays.
async fn commit_durable_run_end(
    mut tx: Transaction<'_>,
    log: StatementLog,
    end: &WorkflowRunEnd,
    notice_pump: Option<&Arc<OpenPools>>,
    deadline: WorkDeadline,
) -> Result<DurableTurnOutcome, BrokerError> {
    let written = match end_workflow_run_in(&mut tx, log, end, deadline).await {
        Ok(written) => written,
        // The statement failed: the transaction is aborted and is dropped, not rolled back.
        Err(err @ BrokerError::EndingCauseMissing { .. }) => return Err(err),
        Err(err) => {
            roll_back(tx, deadline).await?;
            return Err(err);
        }
    };
    tx.commit(deadline).await.map_err(BrokerError::from)?;
    crash_site(CrashPoint::AfterRunEndBeforeNotice);
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(turn_outcome_of_end_write(end, &written))
}

/// The outcome of the turn whose end `end` wrote `written`: the end's own
/// outcome when the run ended now or had ended the same way; each other
/// answer is its own outcome. Pure.
///
/// Panics (a defect of the caller): `end` holds no end state (7 to 10).
fn turn_outcome_of_end_write(
    end: &WorkflowRunEnd,
    written: &WorkflowRunEndWrite,
) -> DurableTurnOutcome {
    let steps_recorded = end.steps_recorded;
    match written {
        WorkflowRunEndWrite::Ended { .. }
        | WorkflowRunEndWrite::AlreadyEnded { same_state: true } => match end.end_state {
            WorkflowRunState::Completed => DurableTurnOutcome::Completed { steps_recorded },
            WorkflowRunState::Cancelled => DurableTurnOutcome::Cancelled { steps_recorded },
            // Failed and expired ends report a failed turn.
            WorkflowRunState::Failed | WorkflowRunState::Expired => {
                DurableTurnOutcome::Failed { steps_recorded }
            }
            WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::QuarantinedWhilePaused => panic!(
                "durable run {}: the end wrote the state {:?}, which is no end state",
                end.run.workflow_run_id, end.end_state
            ),
        },
        WorkflowRunEndWrite::RunAbsent => DurableTurnOutcome::RunAbsent,
        WorkflowRunEndWrite::AlreadyEnded { same_state: false } => {
            DurableTurnOutcome::RunEndedInAnotherState
        }
        WorkflowRunEndWrite::LostClaim => DurableTurnOutcome::LostClaim,
    }
}

/// Settles a durable quarantine write: a reason of an active run that met a
/// paused or ending run kept the state and quarantined nothing, so the run
/// goes on by its policy (a paused run yields, an ending run drains); every
/// other write quarantines the run.
async fn settle_quarantine_write(
    ctx: &DurableContext,
    written: QuarantineWrite,
    reason: QuarantineReason,
    steps_recorded: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    match written {
        QuarantineWrite::StateKept(WorkflowRunState::Paused) => {
            settle_run_not_active(ctx, HeldRunNotActive::Paused, steps_recorded).await
        }
        QuarantineWrite::StateKept(WorkflowRunState::Ending) => {
            settle_run_not_active(ctx, HeldRunNotActive::Ending, steps_recorded).await
        }
        QuarantineWrite::StateKept(other) => panic!(
            "durable run {}: a quarantine reason kept state {other:?}; only a paused or an ending run refuses a reason of an active run",
            ctx.wake_up.workflow_run_id()
        ),
        QuarantineWrite::Quarantined(_)
        | QuarantineWrite::AlreadyQuarantined(_)
        | QuarantineWrite::AlreadyEnded(_)
        | QuarantineWrite::LostClaim
        | QuarantineWrite::RunAbsent => Ok(DurableTurnOutcome::Quarantined {
            reason,
            steps_recorded,
        }),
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
    crash_site(CrashPoint::AfterQuarantineCommit);
    if let Some(open_pools) = notice_pump {
        NoticePump::poke(open_pools);
    }
    Ok(written)
}

// ---------------------------------------------------------------------------
// Low-level leaf readers
// ---------------------------------------------------------------------------

/// The statement that reads a [`DurableRunRow`].
const LOAD_DURABLE_RUN_ROW: &str = "durable_load_run_row";

/// The statement that reads the step rows of a durable run's active segment.
const LOAD_ACTIVE_SEGMENT_STEPS: &str = "durable_load_active_segment_steps";

/// The defect of the started step `step` of durable run `workflow_run_id`
/// that names no work: the call that starts a queued task step
/// (`start_queued_task`) or a child step (`start_child`) writes its task run
/// or its child run in the statement that writes its state 3, and no writer
/// clears it. Pure.
pub(super) fn started_step_without_work(
    workflow_run_id: Uuid,
    step: &RecordedStepRow,
    work_column: &'static str,
) -> BrokerError {
    RowDecodeError::Shape {
        statement: LOAD_ACTIVE_SEGMENT_STEPS,
        reason: format!(
            "{} step {} of durable run {workflow_run_id} is {:?} and its {work_column} is NULL: \
             its start writes it with its state",
            step.kind.label(),
            step.step_seq,
            step.state,
        ),
    }
    .into()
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
             segment, segment_first_seq, \
             wake_up_state, wake_up_worker_id, wake_up_generation, \
             wake_up_placement, run_limit_id, limit_key_digest, \
             input, result_or_error, end_window_ends_at, trace_id, trace_carrier, \
             {LINEAGE_COLUMNS}, \
             (SELECT sn.name FROM horsies.horsies_schedule_names sn \
              WHERE sn.schedule_name_id = r.schedule_name_id) AS schedule_name \
         FROM horsies.{run_leaf} r \
         WHERE id = $1 AND retention_class_id = $2{suffix}"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        LOAD_DURABLE_RUN_ROW,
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
    let origin_code: i16 = get_col(row, LOAD_DURABLE_RUN_ROW, "origin")?;
    let Some(origin) = WorkflowOrigin::from_db_code(origin_code) else {
        panic!("durable run {workflow_run_id} has origin {origin_code}, outside its CHECK");
    };
    // A durable run (form 2) holds both (CHECK
    // `horsies_workflow_runs_graph_facts_by_form`); a graph run holds
    // neither, and its parent reads it with `load_child_run_row_in`.
    let segment: Option<i32> = get_col(row, LOAD_DURABLE_RUN_ROW, "segment")?;
    let segment_first_seq: Option<i32> = get_col(row, LOAD_DURABLE_RUN_ROW, "segment_first_seq")?;
    let (Some(segment), Some(segment_first_seq)) = (segment, segment_first_seq) else {
        return Err(RowDecodeError::Shape {
            statement: LOAD_DURABLE_RUN_ROW,
            reason: format!(
                "durable run {workflow_run_id} has segment {segment:?} and first step \
                 {segment_first_seq:?}: a durable run holds both (CHECK \
                 horsies_workflow_runs_graph_facts_by_form)"
            ),
        }
        .into());
    };
    Ok(Some(DurableRunRow {
        id: get_col(row, LOAD_DURABLE_RUN_ROW, "id")?,
        origin,
        root_workflow_run_id: get_col(row, LOAD_DURABLE_RUN_ROW, "root_workflow_run_id")?,
        parent_workflow_run_id: get_col(row, LOAD_DURABLE_RUN_ROW, "parent_workflow_run_id")?,
        workflow_version_id: get_col(row, LOAD_DURABLE_RUN_ROW, "workflow_version_id")?,
        pending_version_id: get_col(row, LOAD_DURABLE_RUN_ROW, "pending_version_id")?,
        state: get_col(row, LOAD_DURABLE_RUN_ROW, "state")?,
        intended_end: get_col(row, LOAD_DURABLE_RUN_ROW, "intended_end")?,
        ending_task_policy: get_col(row, LOAD_DURABLE_RUN_ROW, "ending_task_policy")?,
        depth: get_col(row, LOAD_DURABLE_RUN_ROW, "depth")?,
        open_steps: get_col(row, LOAD_DURABLE_RUN_ROW, "open_steps")?,
        failed_steps: get_col(row, LOAD_DURABLE_RUN_ROW, "failed_steps")?,
        next_ended_rank: get_col(row, LOAD_DURABLE_RUN_ROW, "next_ended_rank")?,
        segment,
        segment_first_seq,
        wake_up_state: get_col(row, LOAD_DURABLE_RUN_ROW, "wake_up_state")?,
        wake_up_worker_id: get_col(row, LOAD_DURABLE_RUN_ROW, "wake_up_worker_id")?,
        wake_up_generation: get_col(row, LOAD_DURABLE_RUN_ROW, "wake_up_generation")?,
        wake_up_placement: get_col(row, LOAD_DURABLE_RUN_ROW, "wake_up_placement")?,
        run_limit_id: get_col(row, LOAD_DURABLE_RUN_ROW, "run_limit_id")?,
        limit_key_digest: get_col(row, LOAD_DURABLE_RUN_ROW, "limit_key_digest")?,
        input: get_col(row, LOAD_DURABLE_RUN_ROW, "input")?,
        result_or_error: get_col(row, LOAD_DURABLE_RUN_ROW, "result_or_error")?,
        end_window_ends_at: get_col(row, LOAD_DURABLE_RUN_ROW, "end_window_ends_at")?,
        trace_id: get_col(row, LOAD_DURABLE_RUN_ROW, "trace_id")?,
        trace_carrier: get_col(row, LOAD_DURABLE_RUN_ROW, "trace_carrier")?,
        schedule_name: get_col(row, LOAD_DURABLE_RUN_ROW, "schedule_name")?,
        lineage: RunLineage::of_row(row, LOAD_DURABLE_RUN_ROW)?,
    }))
}

/// The statement that reads a [`ChildRunRow`].
const LOAD_CHILD_RUN_ROW: &str = "durable_load_child_run_row";

/// The facts of an ended child run, of either form, that its durable parent
/// reads: a graph child holds no segment, so its parent never reads one.
#[derive(Debug, Clone)]
pub(super) struct ChildRunRow {
    pub(super) id: Uuid,
    pub(super) state: i16,
    pub(super) result_or_error: Option<Vec<u8>>,
}

/// Reads the child run `workflow_run_id` from `run_leaf` in `tx`; `None`
/// when it has no row or its leaf is gone. Reads only.
pub(super) async fn load_child_run_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_leaf: &str,
    workflow_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<Option<ChildRunRow>, BrokerError> {
    let sql = format!(
        "SELECT id, state, result_or_error \
         FROM horsies.{run_leaf} \
         WHERE id = $1 AND retention_class_id = $2"
    );
    let rows = match query_unnamed_in(
        tx,
        log,
        LOAD_CHILD_RUN_ROW,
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
    Ok(Some(ChildRunRow {
        id: get_col(row, LOAD_CHILD_RUN_ROW, "id")?,
        state: get_col(row, LOAD_CHILD_RUN_ROW, "state")?,
        result_or_error: get_col(row, LOAD_CHILD_RUN_ROW, "result_or_error")?,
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
             step_seq, kind, state, segment, \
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
        LOAD_ACTIVE_SEGMENT_STEPS,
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
        let kind_code: i16 = get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "kind")?;
        let state_code: i16 = get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "state")?;
        let kind = DurableStepKind::from_db_code(kind_code).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!("unknown step kind {kind_code}"))
        })?;
        let state = DurableStepState::from_db_code(state_code).ok_or_else(|| {
            BrokerError::HistoryReadContract(format!("unknown step state {state_code}"))
        })?;
        let step_seq: i32 = get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "step_seq")?;
        // Every durable call writes its step with its segment.
        let segment: Option<i32> = get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "segment")?;
        let Some(segment) = segment else {
            return Err(RowDecodeError::Shape {
                statement: LOAD_ACTIVE_SEGMENT_STEPS,
                reason: format!(
                    "{} step {step_seq} of durable run {workflow_run_id} has no segment: every \
                     durable call writes its step with its segment",
                    kind.label()
                ),
            }
            .into());
        };
        let raw_meta: Option<Vec<u8>> = get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "static_input")?;
        let metadata = if kind.carries_metadata() {
            let Some(raw) = raw_meta.as_deref() else {
                return Err(RowDecodeError::Shape {
                    statement: LOAD_ACTIVE_SEGMENT_STEPS,
                    reason: format!(
                        "{} step {step_seq} of durable run {workflow_run_id} has no step metadata",
                        kind.label()
                    ),
                }
                .into());
            };
            let Some(metadata) = DurableStepMetadata::decode(raw) else {
                return Err(RowDecodeError::Shape {
                    statement: LOAD_ACTIVE_SEGMENT_STEPS,
                    reason: format!(
                        "{} step {step_seq} of durable run {workflow_run_id} has step metadata \
                         that does not decode",
                        kind.label()
                    ),
                }
                .into());
            };
            Some(metadata)
        } else {
            None
        };
        out.push(RecordedStepRow {
            step_seq,
            kind,
            state,
            segment,
            task_run_id: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "task_run_id")?,
            child_workflow_run_id: get_col(
                row,
                LOAD_ACTIVE_SEGMENT_STEPS,
                "child_workflow_run_id",
            )?,
            input_digest: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "input_digest")?,
            due_at: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "due_at")?,
            started_at: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "started_at")?,
            ended_at: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "ended_at")?,
            ended_rank: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "ended_rank")?,
            wait_member_step_seqs: get_col(
                row,
                LOAD_ACTIVE_SEGMENT_STEPS,
                "wait_member_step_seqs",
            )?,
            remaining_members: get_col(row, LOAD_ACTIVE_SEGMENT_STEPS, "remaining_members")?,
            inline_attempt_claimed_at: get_col(
                row,
                LOAD_ACTIVE_SEGMENT_STEPS,
                "inline_attempt_claimed_at",
            )?,
            inline_attempt_began_at: get_col(
                row,
                LOAD_ACTIVE_SEGMENT_STEPS,
                "inline_attempt_began_at",
            )?,
            inline_attempt_claim_generation: get_col(
                row,
                LOAD_ACTIVE_SEGMENT_STEPS,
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

/// The quarantine of a task step whose start meets the deployment cause
/// `deploy_code`: no step is written, and the call is made again at the next
/// wake-up after an unblock. Pure.
fn step_start_deployment_problem(step_seq: i32, deploy_code: DeployCode) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::StepStartDeploymentProblem {
        step_seq,
        call: StepCallKind::RunStep,
        deploy_code,
    })
}

/// The key of a run that the durable run `creating_run` starts as a step under
/// the limit `limit`: the key that a send of the same input takes. For a
/// limit keyed by an input field, `key_json` is the plain canonical JSON of
/// the key value that the client's key function gave. Pure.
///
/// Errors: [`InvalidDurableCall::RunLimitKeyMissingAtRun`] when the limit is
/// keyed by an input field and the call carries no key value.
fn step_limit_key_digest(
    limit: TargetRunLimit<'_>,
    creating_run: Uuid,
    key_json: Option<&CanonicalKeyText>,
) -> Result<Uuid, DurableBodyError> {
    match (limit.scope_key(creating_run), key_json) {
        (ScopeKey::Known(digest), _) => Ok(digest),
        (
            ScopeKey::FromKeyValue {
                limit_name,
                key_field,
            },
            Some(key_json),
        ) => Ok(input_field_limit_key_digest(
            limit_name,
            key_field,
            key_json.as_bytes(),
        )),
        (ScopeKey::FromKeyValue { limit_name, .. }, None) => Err(DurableBodyError::InvalidCall(
            InvalidDurableCall::RunLimitKeyMissingAtRun {
                limit: limit_name.to_owned(),
            },
        )),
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

/// Whether the end window of a run in `state` is due at `db_now`. An active
/// run and a paused run apply it here; the run deadline and a window that was
/// due at the begin of the wake-up are applied by `horsies_begin_wake_up`.
/// Pure.
fn end_window_is_due(
    state: i16,
    end_window_ends_at: Option<DateTime<Utc>>,
    db_now: DateTime<Utc>,
) -> bool {
    let applies = match WorkflowRunState::from_db_code(state) {
        Some(WorkflowRunState::Active | WorkflowRunState::Paused) => true,
        Some(
            WorkflowRunState::Quarantined
            | WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::QuarantinedWhilePaused
            | WorkflowRunState::Completed
            | WorkflowRunState::Failed
            | WorkflowRunState::Cancelled
            | WorkflowRunState::Expired,
        ) => false,
        None => panic!("a durable run has the state {state}, outside its CHECK"),
    };
    applies && end_window_ends_at.is_some_and(|ends_at| ends_at <= db_now)
}

/// The state change cause of a run that its code ends: after an accepted end
/// request it is its own cause, else the return.
fn return_end_cause(intended_end: i16) -> WorkflowStateChangeCause {
    match WorkflowRunState::from_db_code(intended_end) {
        Some(WorkflowRunState::Cancelled) => WorkflowStateChangeCause::EndingByCodeAfterEndRequest,
        Some(WorkflowRunState::Completed | WorkflowRunState::Failed) => {
            WorkflowStateChangeCause::EndingByReturn
        }
        // A return ends a run completed or failed: no caller passes another
        // end, so another code is a defect, not the cause of a return.
        Some(
            WorkflowRunState::Expired
            | WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::QuarantinedWhilePaused,
        )
        | None => panic!(
            "the return of a durable run names the end {intended_end}, which no return writes"
        ),
    }
}

/// The earliest of a wait's due time and the run's end window: the next timer.
/// The facts of a suspend: the steps the wake-up recorded and its next
/// timer.
struct SuspendFacts {
    steps_recorded: i32,
    next_due_at: Option<DateTime<Utc>>,
    /// The body stands at an inline step whose retry is not due yet.
    before_inline_retry: bool,
}

/// The end of a turn whose body suspended at `sig`: with the window
/// `linger` open now, the linger reading decides whether the wake-up keeps its
/// claim (nothing is committed); otherwise the suspend commits now.
async fn suspend_or_linger(
    pool: &CorePool,
    log: StatementLog,
    leaves: &LeafNames,
    begun: &BegunWakeUp,
    linger: LingerWindow,
    sig: &DurableSuspendSignal,
    facts: SuspendFacts,
) -> Result<DurableTurnOutcome, BrokerError> {
    let reading = match linger.is_open_at(Instant::now()) {
        true => read_linger(pool, log, leaves, begun, sig.step_seq, facts.next_due_at).await?,
        false => LingerReading::Suspend,
    };
    match reading {
        LingerReading::Linger(wait) => Ok(DurableTurnOutcome::Lingering {
            steps_recorded: facts.steps_recorded,
            next_due_at: facts.next_due_at,
            wait,
        }),
        LingerReading::Suspend => {
            let request = SuspendWakeUpRequest {
                workflow_run_id: begun.workflow_run_id,
                retention_class_id: begun.retention_class_id,
                worker_id: begun.worker_id,
                claim_generation: begun.claim_generation,
                steps_recorded: facts.steps_recorded,
                next_due_at: facts.next_due_at,
                next_route_id: None,
            };
            let released = match facts.before_inline_retry {
                true => suspend_before_inline_retry(pool, log, &request).await?,
                false => suspend_wake_up(pool, log, &request).await?,
            };
            turn_outcome_of_release(
                begun,
                released,
                DurableTurnOutcome::Suspend {
                    steps_recorded: facts.steps_recorded,
                    next_due_at: facts.next_due_at,
                },
            )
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

#[cfg(test)]
mod end_order_tests {
    use super::*;
    use crate::workflow_engine::durable::{DeferredCallCause, InvalidDurableCall};

    /// The end that a body gives its run is written at once, and a quarantine
    /// after the cancel rounds of the left work. Each end after which the next
    /// wake-up can start waits for that work, and so does the end of a run that a
    /// command stopped.
    #[test]
    fn an_end_waits_for_the_left_work_unless_the_body_gave_the_end_of_its_run() {
        let failed = DurableBodyError::WorkflowFailed {
            error_code: "DECLINED".to_owned(),
            error_message: None,
            error_data: None,
        };
        let not_active = |state| Err(DurableBodyError::RunNotActive { state });
        let quarantine = QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, "raised");
        let deferred = DurableBodyError::CallDeferred {
            step_seq: 1,
            cause: DeferredCallCause::KeyMovedDuringCall { tries: 1 },
        };
        let segment = DurableBodyResult::NewSegment {
            carry_bytes: Vec::new(),
            target_version: None,
        };
        let suspend = DurableBodyError::Suspend(stop_pending_signal(1, Some(1)));
        let sleep_refused = DurableBodyError::InvalidCall(InvalidDurableCall::SleepNotAboveZero);
        for (ended, order) in [
            (
                Ok(DurableBodyResult::Completed(Vec::new())),
                EndOrder::BeforeTheWorkEnded,
            ),
            (Err(failed), EndOrder::BeforeTheWorkEnded),
            // A cancelled run has no result that work could hold back, and its end
            // starts its end hooks, what waits for it, and the next run of its limit.
            (
                not_active(HeldRunNotActive::Ending),
                EndOrder::AfterTheWorkEnded,
            ),
            (
                Err(DurableBodyError::Quarantine(quarantine)),
                EndOrder::AfterTheRounds,
            ),
            (Err(sleep_refused), EndOrder::AfterTheRounds),
            (Err(suspend), EndOrder::AfterTheWorkEnded),
            (Err(deferred), EndOrder::AfterTheWorkEnded),
            (Ok(segment), EndOrder::AfterTheWorkEnded),
            (Ok(DurableBodyResult::Yield), EndOrder::AfterTheWorkEnded),
            (
                not_active(HeldRunNotActive::Paused),
                EndOrder::AfterTheWorkEnded,
            ),
            (
                Err(DurableBodyError::WakeUpTimeLimit { step_seq: 1 }),
                EndOrder::AfterTheWorkEnded,
            ),
            (
                Err(DurableBodyError::LostClaim),
                EndOrder::AfterTheWorkEnded,
            ),
        ] {
            assert_eq!(EndOrder::of(&ended), order, "{ended:?}");
        }
    }
}

#[cfg(test)]
mod end_window_is_due_tests {
    use chrono::TimeZone;

    use super::*;

    fn at(second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 11, 12, 0, second)
            .single()
            .expect("a valid time")
    }

    const ACTIVE: i16 = 1;
    const PAUSED: i16 = 2;
    const ENDING: i16 = 4;
    const QUARANTINED: i16 = 3;

    #[test]
    fn no_end_window_is_due_when_none_is_set_or_none_has_passed() {
        assert!(!end_window_is_due(ACTIVE, None, at(30)));
        assert!(!end_window_is_due(ACTIVE, Some(at(31)), at(30)));
    }

    #[test]
    fn a_passed_end_window_is_due_in_an_active_and_in_a_paused_run() {
        for state in [ACTIVE, PAUSED] {
            assert!(end_window_is_due(state, Some(at(10)), at(30)));
            assert!(end_window_is_due(state, Some(at(30)), at(30)));
        }
    }

    #[test]
    fn a_run_in_another_state_applies_no_end_window_here() {
        for state in [ENDING, QUARANTINED] {
            assert!(!end_window_is_due(state, Some(at(1)), at(30)));
        }
    }
}

#[cfg(test)]
mod end_write_and_held_state_tests {
    use super::*;
    use crate::workflow_engine::hooks::run_end::{EndLimitLocks, EndingWakeUp};

    fn run() -> Uuid {
        Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_00a1)
    }

    fn failed_end() -> WorkflowRunEnd {
        WorkflowRunEnd {
            run: WorkflowRunLocation {
                workflow_run_id: run(),
                retention_class_id: 1,
            },
            end_state: WorkflowRunState::Failed,
            wake_up: EndingWakeUp::Claimed {
                worker_id: 1,
                generation: 1,
            },
            steps_recorded: 3,
            result_or_error: None,
            ending_task_policy: None,
            ending_cause: WorkflowStateChangeCause::EndingByReturn.to_db_code(),
            operator_reason: None,
            event_data: None,
            limit_locks: EndLimitLocks::TakenByTheEnd,
        }
    }

    /// Each answer of the end is its own outcome: a run that ended before in
    /// another state is never a lost claim (the engine once answered
    /// `LostClaim` for both).
    #[test]
    fn each_answer_of_the_end_of_a_durable_run_is_its_own_outcome() {
        let end = failed_end();
        let outcome = |written| turn_outcome_of_end_write(&end, &written);
        assert_eq!(
            outcome(WorkflowRunEndWrite::AlreadyEnded { same_state: true }),
            DurableTurnOutcome::Failed { steps_recorded: 3 }
        );
        assert_eq!(
            outcome(WorkflowRunEndWrite::AlreadyEnded { same_state: false }),
            DurableTurnOutcome::RunEndedInAnotherState
        );
        assert_eq!(
            outcome(WorkflowRunEndWrite::LostClaim),
            DurableTurnOutcome::LostClaim
        );
        assert_eq!(
            outcome(WorkflowRunEndWrite::RunAbsent),
            DurableTurnOutcome::RunAbsent
        );
    }

    /// The state of a run whose wake-up the reader holds: active, paused and
    /// ending each read as their own state; a quarantined or ended run under
    /// a held claim, and a code outside the CHECK, are a claim contract
    /// defect.
    #[test]
    fn a_held_run_reads_as_its_own_state_and_a_stopped_one_is_a_claim_defect() {
        let held = |state: WorkflowRunState| held_run_state(run(), 7, state.to_db_code());
        assert_eq!(
            held(WorkflowRunState::Active).ok(),
            Some(HeldRunState::Active)
        );
        assert_eq!(
            held(WorkflowRunState::Paused).ok(),
            Some(HeldRunState::Paused)
        );
        assert_eq!(
            held(WorkflowRunState::Ending).ok(),
            Some(HeldRunState::Ending)
        );
        for stopped in [
            WorkflowRunState::Quarantined,
            WorkflowRunState::QuarantinedWhilePaused,
            WorkflowRunState::QuarantinedWhileEnding,
            WorkflowRunState::Completed,
            WorkflowRunState::Failed,
            WorkflowRunState::Cancelled,
            WorkflowRunState::Expired,
        ] {
            assert!(
                matches!(held(stopped), Err(BrokerError::ClaimContract(_))),
                "{stopped:?}"
            );
        }
        assert!(matches!(
            held_run_state(run(), 7, 0),
            Err(BrokerError::ClaimContract(_))
        ));
    }
}
