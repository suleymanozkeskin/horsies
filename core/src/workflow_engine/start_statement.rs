//! Atomic root workflow start and start-batch execution against PostgreSQL.
//!
//! Executes in a single synchronous `READ COMMITTED` transaction obeying the
//! locked advisory and row lock hierarchy:
//! 1. Read database clock (`horsies_now()`) and `horsies_cluster_settings`.
//! 2. Validate sizes, clock skew (for [`StartMode::Fresh`]), timings, and
//!    workflow-family retention classes (`family = 2`).
//! 3. Load `horsies_workflows`, `horsies_workflow_versions`,
//!    `horsies_run_limits`, and declared wake-up `horsies_claim_routes`
//!    (`kind = 2`, `execution_mode = wv.execution_mode`).
//! 4. Acquire advisory locks in strict namespace and ascending key order:
//!    - `LOCK_NS_ROOT_START_ID` (`1213354826`), ascending `horsies_workflow_run_lock_key(id)`
//!    - `LOCK_NS_ID_RANGE` (`1213354825`) via `horsies_id_range_admit(integer[])`
//!    - `LOCK_NS_LIMIT_KEY` (`1213354828`), ascending `horsies_run_limit_lock_key(limit_id, key_digest)`
//!      for immediate limited items (delayed limited items take no limit key lock
//!      and enter state 7).
//! 5. Upsert `horsies_route_priorities` in ascending `(route_id, priority)`
//!    order BEFORE locking any `horsies_idempotency_keys` row.
//! 6. Claim or resolve `horsies_idempotency_keys` (`subject_kind = 2`) in
//!    ascending `key_digest` order (`KeyConflict` rolls back the entire batch
//!    and waits for synchronous replication).
//! 7. Drain due state-7 entries for each touched limit key, then arrive
//!    non-replayed immediate limited items via `horsies_run_limit_arrive_locked`
//!    (`subject_kind = 2`; `REFUSED` rolls back the entire batch).
//! 8. Batch-insert `horsies_workflow_runs` + packed feed event kind 4 into
//!    `horsies_feed_pending` in ONE statement (`build_stage = 2` deferred for
//!    graphs; `segment = 1, segment_first_seq = 0` for durable functions).
//! 9. Batch-insert `horsies_wake_up_queue` in ascending `workflow_run_id` order,
//!    owe one route notice per distinct route with a state-1 entry, commit
//!    synchronously, and drain the owed notices as the caller's [`NoticeDrain`] says.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, execute_in, one_row, query_in, query_on, roll_back, RowDecodeError,
    StatementLog,
};
use crate::broker::enqueue_task::{NoticeDrain, ScheduleFireLineage};
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkflowForm;
use crate::broker::registries::WorkflowRunDeadline;
use crate::broker::run_limits::{arrive_due_state7_for_key, arrive_due_state7_wake_ups_for_key};
use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};
use crate::core::defaults::{
    BATCH_ITEM_MAXIMUM, LOCK_NS_LIMIT_KEY, LOCK_NS_ROOT_START_ID, MAX_CLIENT_CLOCK_SKEW_SECS,
    STORED_VALUE_MAXIMUM,
};
use crate::core::history::identity::uuid7::uuid7_birth_at;
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, PooledConnection,
    RefusalCause, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch, WorkflowStartDeadline, WorkflowStartDue,
    WorkflowStartValidationError,
};

static READ_CLOCK_AND_SETTINGS: TypedStatement = TypedStatement::new(
    "wf_start_read_clock_and_settings",
    "SELECT \
         horsies.horsies_now() AS db_now, \
         cs.stored_value_limit \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN horsies.horsies_cluster_settings cs ON true",
    &[],
);

static LOAD_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "wf_start_load_retention_classes",
    "SELECT retention_class_id, family, kind \
     FROM horsies.horsies_retention_classes \
     WHERE retention_class_id = ANY($1::smallint[])",
    &[ParameterType::Int2Array],
);

static RESOLVE_PERIOD_RANGES: TypedStatement = TypedStatement::new(
    "wf_start_resolve_period_ranges",
    "SELECT u.item_index, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, workflow_run_id) \
     LEFT JOIN horsies.horsies_partition_ranges p \
       ON p.retention_class_id = u.retention_class_id \
      AND p.lower_id <= u.workflow_run_id \
      AND p.upper_id > u.workflow_run_id",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

static LOAD_WORKFLOW_VERSIONS: TypedStatement = TypedStatement::new(
    "wf_start_load_workflow_versions",
    "SELECT \
         w.name AS workflow_name, \
         w.workflow_id, \
         w.form, \
         wv.workflow_version_id, \
         wv.version, \
         wv.execution_mode, \
         wv.wake_up_queue_id, \
         wv.wake_up_priority, \
         wv.run_limit_id, \
         wv.run_limit_scope, \
         l.name AS run_limit_name, \
         r.route_id, \
         wv.run_deadline_kind, \
         (EXTRACT(EPOCH FROM wv.run_deadline_length) * 1000000)::int8 AS run_deadline_micros \
     FROM horsies.horsies_workflows w \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_id = w.workflow_id \
     LEFT JOIN horsies.horsies_run_limits l ON l.run_limit_id = wv.run_limit_id \
     LEFT JOIN horsies.horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = wv.workflow_version_id \
      AND r.execution_mode = wv.execution_mode \
     WHERE w.name = ANY($1::text[]) \
     ORDER BY w.name, wv.version DESC",
    &[ParameterType::TextArray],
);

static ACQUIRE_ROOT_START_ID_LOCKS: TypedStatement = TypedStatement::new(
    "wf_start_acquire_root_start_id_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT horsies.horsies_workflow_run_lock_key(u.id) AS k \
         FROM unnest($2::uuid[]) AS u(id) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock($1, k) FROM sorted",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static ADMIT_ID_RANGES: TypedStatement = TypedStatement::new(
    "wf_start_admit_id_ranges",
    "SELECT horsies.horsies_id_range_admit($1::integer[]) AS not_open",
    &[ParameterType::Int4Array],
);

static ACQUIRE_LIMIT_KEY_LOCKS: TypedStatement = TypedStatement::new(
    "wf_start_acquire_limit_key_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT horsies.horsies_run_limit_lock_key(u.limit_id, u.key_digest) AS k \
         FROM unnest($2::integer[], $3::uuid[]) AS u(limit_id, key_digest) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock($1, k) FROM sorted",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

static UPSERT_ROUTE_PRIORITIES: TypedStatement = TypedStatement::new(
    "wf_start_upsert_route_priorities",
    "INSERT INTO horsies.horsies_route_priorities (route_id, priority) \
     SELECT DISTINCT p.route_id, p.priority \
     FROM unnest($1::integer[], $2::smallint[]) AS p(route_id, priority) \
     ORDER BY 1, 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

static INSERT_IDEMPOTENCY_KEYS: TypedStatement = TypedStatement::new(
    "wf_start_insert_idempotency_keys",
    "INSERT INTO horsies.horsies_idempotency_keys ( \
         key_digest, subject_id, request_digest, expires_at, keep, \
         subject_kind, state, end_kind \
     ) \
     SELECT \
         u.key_digest, \
         u.subject_id, \
         u.request_digest, \
         NULL, \
         u.keep_micros * interval '1 microsecond', \
         2::smallint, \
         1::smallint, \
         NULL \
     FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[]) \
          AS u(key_digest, subject_id, request_digest, keep_micros) \
     ORDER BY u.key_digest \
     ON CONFLICT (key_digest) DO NOTHING \
     RETURNING key_digest",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
    ],
);

static LOCK_CONFLICTING_KEYS: TypedStatement = TypedStatement::new(
    "wf_start_lock_conflicting_keys",
    "SELECT \
         key_digest, \
         subject_id, \
         request_digest, \
         state, \
         end_kind, \
         CASE WHEN expires_at IS NOT NULL AND isfinite(expires_at) \
              THEN expires_at \
              ELSE NULL \
         END AS expires_at, \
         (state = 1 OR (state = 2 AND expires_at IS NOT NULL AND horsies.horsies_clock_timestamp() < expires_at)) AS still_active \
     FROM horsies.horsies_idempotency_keys \
     WHERE key_digest = ANY($1::uuid[]) \
     ORDER BY key_digest \
     FOR UPDATE",
    &[ParameterType::UuidArray],
);

static MOVE_EXPIRED_KEYS: TypedStatement = TypedStatement::new(
    "wf_start_move_expired_keys",
    "UPDATE horsies.horsies_idempotency_keys AS k \
     SET subject_id = u.subject_id, \
         request_digest = u.request_digest, \
         expires_at = NULL, \
         keep = u.keep_micros * interval '1 microsecond', \
         state = 1::smallint, \
         end_kind = NULL \
     FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[]) \
          AS u(key_digest, subject_id, request_digest, keep_micros) \
     WHERE k.key_digest = u.key_digest",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
    ],
);

static ARRIVE_RUN_LIMIT_LOCKED: TypedStatement = TypedStatement::new(
    "wf_start_arrive_run_limit_locked",
    "SELECT status, due_at, wait_seq \
     FROM horsies.horsies_run_limit_arrive_locked($1, $2, $3, 2::smallint, $4)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
    ],
);

static INSERT_WORKFLOW_RUNS_AND_FEED: TypedStatement = TypedStatement::new(
    "wf_start_insert_workflow_runs_and_feed",
    "WITH inserted AS ( \
         INSERT INTO horsies.horsies_workflow_runs ( \
             id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, \
             limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
             started_by_workflow_run_id, fire_command_id, hook_of_workflow_run_id, trace_id, \
             started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
             pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, \
             wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, \
             parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, \
             segment_first_seq, wake_up_worker_id, pending_version_id, run_limit_id, \
             started_by_step_seq, hook_of_step_seq, schedule_name_id, skipped_before, state, \
             pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, \
             wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, \
             origin, hook_index, fired_by, ending_task_policy, ending_cause, retention_class_id, input, \
             result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq \
         ) \
         SELECT \
             u.id, u.id, NULL, u.request_digest, u.key_digest, \
             u.limit_key_digest, u.rerun_of_workflow_run_id, u.rerun_root_workflow_run_id, \
             u.started_by_workflow_run_id, u.fire_command_id, NULL, u.trace_id, \
             u.started_at, u.due_at, NULL, NULL, u.deadline, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, u.workflow_version_id, NULL, \
             NULL, 0, 0, 1, \
             CASE WHEN u.form = 2 THEN 1 ELSE NULL END, \
             CASE WHEN u.form = 2 THEN 0 ELSE NULL END, \
             NULL, NULL, u.run_limit_id, \
             u.started_by_step_seq, NULL, u.schedule_name_id, u.skipped_before, 1::smallint, \
             NULL, NULL, NULL, u.form, 0::smallint, 1::smallint, \
             0::smallint, 0::smallint, 1::smallint, \
             CASE WHEN u.form = 1 THEN 2::smallint ELSE NULL END, \
             u.origin, NULL, u.fired_by, NULL, NULL, u.retention_class_id, u.input, \
             NULL, u.key_text, NULL, u.trace_carrier, 1 \
         FROM unnest( \
             $1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::uuid[], \
             $6::timestamptz[], $7::timestamptz[], $8::timestamptz[], \
             $9::integer[], $10::integer[], $11::smallint[], $12::smallint[], \
             $13::bytea[], $14::bytea[], $15::text[], \
             $16::smallint[], $17::uuid[], $18::integer[], $19::uuid[], $20::uuid[], \
             $21::integer[], $22::smallint[], $23::uuid[], $24::integer[] \
         ) AS u( \
             id, request_digest, key_digest, limit_key_digest, trace_id, \
             started_at, due_at, deadline, \
             workflow_version_id, run_limit_id, form, retention_class_id, \
             input, key_text, trace_carrier, \
             origin, started_by_workflow_run_id, started_by_step_seq, \
             rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
             schedule_name_id, fired_by, fire_command_id, skipped_before \
         ) \
         ORDER BY u.id \
         RETURNING id, origin, form, workflow_version_id, started_at, rerun_of_workflow_run_id, \
                   started_by_workflow_run_id, started_by_step_seq, schedule_name_id \
     ) \
     INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('horsies.horsies_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             horsies.horsies_feed_event( \
                 4::smallint, \
                 i.id, \
                 coalesce(i.rerun_of_workflow_run_id, i.started_by_workflow_run_id), \
                 i.origin, \
                 i.form, \
                 i.workflow_version_id::bigint, \
                 i.started_at, \
                 CASE i.origin \
                     WHEN 2 THEN int4send(i.schedule_name_id) || timestamptz_send($25::timestamptz) \
                     WHEN 5 THEN int4send(i.started_by_step_seq) \
                 END, \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.id \
         ) \
     FROM inserted i \
     HAVING count(*) > 0",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::ByteaArray,
        ParameterType::ByteaArray,
        ParameterType::TextArray,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Timestamptz,
    ],
);

static INSERT_WAKE_UP_QUEUE: TypedStatement = TypedStatement::new(
    "wf_start_insert_wake_up_queue",
    "INSERT INTO horsies.horsies_wake_up_queue ( \
         workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
         parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
         worker_id, run_limit_id, priority, state, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) \
     SELECT \
         u.workflow_run_id, u.limit_key_digest, u.due_at, u.arrives_at, NULL, \
         u.parked_at, NULL, u.limit_wait_seq, u.deadline, u.route_id, \
         NULL, u.run_limit_id, u.priority, u.state, u.retention_class_id, \
         NULL, NULL \
     FROM unnest( \
         $1::uuid[], $2::uuid[], $3::timestamptz[], $4::timestamptz[], \
         $5::timestamptz[], $6::bigint[], $7::timestamptz[], $8::integer[], \
         $9::integer[], $10::smallint[], $11::smallint[], $12::smallint[] \
     ) AS u( \
         workflow_run_id, limit_key_digest, due_at, arrives_at, \
         parked_at, limit_wait_seq, deadline, route_id, \
         run_limit_id, priority, state, retention_class_id \
     ) \
     ORDER BY u.workflow_run_id",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int8Array,
        ParameterType::TimestamptzArray,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
    ],
);

static OWE_ROUTE_NOTICES: TypedStatement = TypedStatement::new(
    "wf_start_owe_route_notices",
    "SELECT horsies.horsies_owe_notice('horsies_route_' || r.route_id::text, 'start') \
     FROM unnest($1::integer[]) AS r(route_id)",
    &[ParameterType::Int4Array],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "wf_start_commit_waits_for_replication",
    "SELECT horsies.horsies_commit_waits_for_replication()",
    &[],
);

/// Controls clock-skew checking between fresh starts and `app.repeat` repairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartMode {
    /// Normal start: enforces `MAX_CLIENT_CLOCK_SKEW_SECS` against `horsies_now()`.
    Fresh,
    /// `app.repeat` recovery after `OutcomeUnknown`: skips clock-skew check
    /// while keeping full `horsies_id_range_admit` admission safety.
    Repeat,
}

/// Who started a root workflow run: a caller (origin 1), a schedule fire
/// (origin 2), a durable function run by a recorded start or
/// signal-or-start (origin 5), or a rerun of an ended root run that did not
/// complete (origin 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartLineage {
    Caller,
    /// The fire of a schedule: its schedule, who fired it and the fire times
    /// that the schedule skipped before it.
    ScheduleFire(ScheduleFireLineage),
    StartedByDurableRun {
        started_by_workflow_run_id: Uuid,
        started_by_step_seq: i32,
    },
    RerunOf {
        /// The rerun's source run.
        rerun_of_workflow_run_id: Uuid,
        /// The first run of the source's rerun chain.
        rerun_root_workflow_run_id: Uuid,
    },
}

impl StartLineage {
    /// The run's origin code and its starter columns.
    const fn columns(self) -> (i16, Option<Uuid>, Option<i32>) {
        match self {
            Self::Caller => (1, None, None),
            Self::ScheduleFire(_) => (2, None, None),
            Self::StartedByDurableRun {
                started_by_workflow_run_id,
                started_by_step_seq,
            } => (
                5,
                Some(started_by_workflow_run_id),
                Some(started_by_step_seq),
            ),
            Self::RerunOf { .. } => (4, None, None),
        }
    }

    /// The run's rerun source and rerun chain root.
    const fn rerun_columns(self) -> (Option<Uuid>, Option<Uuid>) {
        match self {
            Self::RerunOf {
                rerun_of_workflow_run_id,
                rerun_root_workflow_run_id,
            } => (
                Some(rerun_of_workflow_run_id),
                Some(rerun_root_workflow_run_id),
            ),
            Self::Caller | Self::ScheduleFire(_) | Self::StartedByDurableRun { .. } => (None, None),
        }
    }

    /// The run's fire facts: its schedule, who fired it, the fire_slot
    /// command of a manual fire, and the fire times skipped before it.
    const fn fire_columns(self) -> (Option<i32>, Option<i16>, Option<Uuid>, Option<i32>) {
        match self {
            Self::ScheduleFire(fire) => (
                Some(fire.schedule_name_id),
                Some(fire.fired_by),
                fire.fire_command_id,
                Some(fire.skipped_before),
            ),
            Self::Caller | Self::StartedByDurableRun { .. } | Self::RerunOf { .. } => {
                (None, None, None, None)
            }
        }
    }

    /// The slot time of a schedule fire; none for every other start.
    const fn fire_time(self) -> Option<DateTime<Utc>> {
        match self {
            Self::ScheduleFire(fire) => Some(fire.fire_time),
            Self::Caller | Self::StartedByDurableRun { .. } | Self::RerunOf { .. } => None,
        }
    }
}

/// Where a root start runs: in an engine transaction, or inline in a
/// caller's open transaction on the horsies database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartTxPolicy {
    /// An app start, a relay apply, a fire or a recorded start: takes the
    /// root start id lock and the limit key lock of an immediate limited
    /// run, writes the route priority pair and the key row.
    EngineTransaction,
    /// The unkeyed rerun of a workflow run in a caller's transaction: no
    /// root start id lock (its id is fresh and has no resend), no limit key
    /// lock (a limited run arrives when due, in state 7), no route priority
    /// write (the client writes the pair before the caller's statements), no
    /// key (a keyed call is held).
    InlineCallerTransaction,
}

/// Run-limit admission outcome for a newly inserted workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartLimitDisposition {
    /// Workflow version has no run limit.
    Unlimited,
    /// Admitted to wake-up state 1 holding a limit place, claimable from `may_run_from`.
    HoldsPlace {
        run_limit_id: i32,
        may_run_from: DateTime<Utc>,
    },
    /// Placed in the WAIT limit's FIFO wait line (`state = 6`).
    WaitingForPlace { run_limit_id: i32, wait_seq: i64 },
    /// Delayed limited run stored in state 7 (`arrives_at = due_at`).
    ArrivesWhenDue {
        run_limit_id: i32,
        arrives_at: DateTime<Utc>,
    },
}

/// Outcome of one item within a workflow start or start batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartWorkflowItemOutcome {
    /// New workflow run row and wake-up queue entry committed.
    Started {
        workflow_run_id: Uuid,
        workflow_version_id: i32,
        version: i16,
        form: WorkflowForm,
        due_at: DateTime<Utc>,
        deadline: Option<DateTime<Utc>>,
        route_id: i32,
        limit: StartLimitDisposition,
    },
    /// Keyed item matched an existing open or kept ended workflow run with the
    /// same `request_digest`.
    Replayed {
        workflow_run_id: Uuid,
        end_kind: Option<i16>,
        kept_until: Option<DateTime<Utc>>,
    },
}

/// Answer returned by [`start_workflow`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartWorkflowAnswer {
    pub item: StartWorkflowItemOutcome,
}

/// Answer returned by [`start_workflow_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartWorkflowBatchAnswer {
    pub items: Vec<StartWorkflowItemOutcome>,
}

/// Typed failure returned by [`start_workflow`] or [`start_workflow_batch`].
#[derive(Debug, thiserror::Error)]
pub enum StartWorkflowError {
    #[error(transparent)]
    Validation(#[from] WorkflowStartValidationError),
    #[error("cluster settings are not registered in horsies_cluster_settings")]
    ClusterSettingsNotRegistered,
    #[error(
        "item {item_index} stored input of {actual_bytes} bytes exceeds registered limit of \
         {limit_bytes} bytes"
    )]
    ValueOverRegisteredLimit {
        item_index: usize,
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error(
        "batch total stored payload of {total_bytes} bytes exceeds registered limit of \
         {limit_bytes} bytes"
    )]
    BatchTooLarge {
        total_bytes: usize,
        limit_bytes: usize,
    },
    #[error(
        "item {item_index} workflow_run_id {workflow_run_id} timestamp {id_time} differs from \
         database clock {db_now} by more than {MAX_CLIENT_CLOCK_SKEW_SECS}s"
    )]
    ClientClockSkewTooLarge {
        item_index: usize,
        workflow_run_id: Uuid,
        id_time: DateTime<Utc>,
        db_now: DateTime<Utc>,
    },
    #[error("item {item_index} deadline {deadline} must be strictly after due_at {due_at}")]
    DeadlineNotAfterDueTime {
        item_index: usize,
        due_at: DateTime<Utc>,
        deadline: DateTime<Utc>,
    },
    #[error(
        "item {item_index} retention class {retention_class_id} is not registered for workflows"
    )]
    RetentionClassNotRegistered {
        item_index: usize,
        retention_class_id: i16,
    },
    #[error(
        "item {item_index} partition range {range_id:?} of retention class {retention_class_id} \
         is not open"
    )]
    IdRangeNotOpen {
        item_index: usize,
        retention_class_id: i16,
        range_id: Option<i32>,
    },
    #[error("item {item_index} workflow {workflow_name:?} version {version:?} is not registered")]
    WorkflowVersionNotRegistered {
        item_index: usize,
        workflow_name: String,
        version: Option<i16>,
    },
    #[error(
        "item {item_index} workflow {workflow_name:?} version {version} has no declared wake-up \
         claim route"
    )]
    WakeUpRouteNotRegistered {
        item_index: usize,
        workflow_name: String,
        version: i16,
    },
    #[error(
        "item {item_index} workflow {workflow_name:?} version {version} run limit declaration \
         disagrees with registered definition"
    )]
    RunLimitOfDefinitionDiffers {
        item_index: usize,
        workflow_name: String,
        version: i16,
    },
    #[error(
        "item {item_index} idempotency key {key_digest} conflicts with existing workflow run \
         {existing_workflow_run_id}"
    )]
    KeyConflict {
        item_index: usize,
        key_digest: Uuid,
        existing_workflow_run_id: Uuid,
        existing_end_kind: Option<i16>,
        kept_until: Option<DateTime<Utc>>,
    },
    #[error(
        "item {item_index} run limit {limit_name:?} (id {run_limit_id}) key {limit_key_digest} \
         is full"
    )]
    RunLimitFull {
        item_index: usize,
        run_limit_id: i32,
        limit_name: String,
        limit_key_digest: Uuid,
    },
    #[error("workflow_run_id {workflow_run_id} already exists")]
    WorkflowRunIdConflict { workflow_run_id: Uuid },
    #[error(
        "commit reply for `{statement}` was lost; repeat using app.repeat with the same ids: \
         {source}"
    )]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl StartWorkflowError {
    pub const fn invalid_call_code(&self) -> Option<InvalidCallCode> {
        match self {
            Self::Validation(v) => v.invalid_call_code(),
            Self::DeadlineNotAfterDueTime { .. } => Some(InvalidCallCode::DeadlineNotAfterDueTime),
            Self::ClusterSettingsNotRegistered
            | Self::ValueOverRegisteredLimit { .. }
            | Self::BatchTooLarge { .. }
            | Self::ClientClockSkewTooLarge { .. }
            | Self::RetentionClassNotRegistered { .. }
            | Self::IdRangeNotOpen { .. }
            | Self::WorkflowVersionNotRegistered { .. }
            | Self::WakeUpRouteNotRegistered { .. }
            | Self::RunLimitOfDefinitionDiffers { .. }
            | Self::KeyConflict { .. }
            | Self::RunLimitFull { .. }
            | Self::WorkflowRunIdConflict { .. }
            | Self::OutcomeUnknown { .. }
            | Self::Broker(_) => None,
        }
    }

    pub const fn deploy_code(&self) -> Option<DeployCode> {
        match self {
            Self::Validation(v) => v.deploy_code(),
            Self::ClusterSettingsNotRegistered => Some(DeployCode::ClusterSettingsNotRegistered),
            Self::ValueOverRegisteredLimit { .. } => Some(DeployCode::ValueOverRegisteredLimit),
            Self::BatchTooLarge { .. } => Some(DeployCode::BatchTooLarge),
            Self::ClientClockSkewTooLarge { .. } => Some(DeployCode::ClientClockSkewTooLarge),
            Self::RetentionClassNotRegistered { .. } => {
                Some(DeployCode::RetentionClassNotRegistered)
            }
            Self::WorkflowVersionNotRegistered { .. } | Self::WakeUpRouteNotRegistered { .. } => {
                Some(DeployCode::WorkflowVersionNotRegistered)
            }
            Self::RunLimitOfDefinitionDiffers { .. } => {
                Some(DeployCode::RunLimitOfDefinitionDiffers)
            }
            Self::DeadlineNotAfterDueTime { .. }
            | Self::IdRangeNotOpen { .. }
            | Self::KeyConflict { .. }
            | Self::RunLimitFull { .. }
            | Self::WorkflowRunIdConflict { .. }
            | Self::OutcomeUnknown { .. }
            | Self::Broker(_) => None,
        }
    }

    pub const fn transient_code(&self) -> Option<TransientCode> {
        match self {
            Self::IdRangeNotOpen { .. } => Some(TransientCode::IdRangeNotOpen),
            _ => None,
        }
    }
}

/// Starts a single prepared root workflow run in one synchronous transaction.
pub async fn start_workflow(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedWorkflowStart,
    mode: StartMode,
) -> Result<StartWorkflowAnswer, StartWorkflowError> {
    let answer = start_items_in_tx(pool, log, drain, std::slice::from_ref(item), mode).await?;
    let outcome = answer.items.into_iter().next().ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: "start_workflow",
            reason: "single-item start produced no item outcome".to_owned(),
        })
    })?;
    Ok(StartWorkflowAnswer { item: outcome })
}

/// Atomically starts a prepared batch of `1..=1,000` root workflow runs in one
/// synchronous transaction. Either every non-replayed item commits, or none does.
pub async fn start_workflow_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedWorkflowStartBatch,
    mode: StartMode,
) -> Result<StartWorkflowBatchAnswer, StartWorkflowError> {
    start_items_in_tx(pool, log, drain, &batch.items, mode).await
}

#[derive(Clone)]
struct RegisteredVersionMeta {
    workflow_version_id: i32,
    version: i16,
    form: WorkflowForm,
    wake_up_priority: i16,
    run_limit_id: Option<i32>,
    run_limit_scope: Option<i16>,
    run_limit_name: Option<String>,
    route_id: Option<i32>,
    run_deadline: WorkflowRunDeadline,
}

struct ResolvedTiming {
    started_at: DateTime<Utc>,
    due_at: DateTime<Utc>,
    is_delayed: bool,
    deadline: TimingDeadline,
}

/// The deadline of a start item before its version is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimingDeadline {
    /// The item names its deadline.
    At(DateTime<Utc>),
    /// The run takes its version's run deadline after its due time.
    OfVersion,
}

/// The deadline of a started run: the start's own deadline when it names one,
/// earlier or later than the version's; otherwise the version's run deadline
/// after the due time (or none).
fn run_deadline_of(
    start: TimingDeadline,
    version: WorkflowRunDeadline,
    due_at: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    match start {
        TimingDeadline::At(instant) => Some(instant),
        TimingDeadline::OfVersion => version.instant_after(due_at),
    }
}

struct ResolvedWorkflowItem {
    index: usize,
    started_at: DateTime<Utc>,
    due_at: DateTime<Utc>,
    is_delayed: bool,
    deadline: Option<DateTime<Utc>>,
    workflow_version_id: i32,
    version: i16,
    form: WorkflowForm,
    priority: i16,
    route_id: i32,
    run_limit_id: Option<i32>,
    run_limit_name: Option<String>,
    limit_key_digest: Option<Uuid>,
}

struct PreparedInsertRow {
    item_index: usize,
    entry_due_at: DateTime<Utc>,
    arrives_at: Option<DateTime<Utc>>,
    parked_at: Option<DateTime<Utc>>,
    limit_wait_seq: Option<i64>,
    entry_deadline: Option<DateTime<Utc>>,
    state: i16,
    disposition: StartLimitDisposition,
}

pub(crate) struct AppliedStartBatch {
    pub(crate) answer: StartWorkflowBatchAnswer,
    pub(crate) notice_routes: Vec<i32>,
    pub(crate) state7_drained: usize,
}

async fn wait_for_replication_autocommit(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), StartWorkflowError> {
    let _ = query_on(
        conn,
        log,
        &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    Ok(())
}

async fn commit_start_tx(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), StartWorkflowError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(StartWorkflowError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => {
                Err(StartWorkflowError::Broker(failure.into()))
            }
        },
    }
}

fn is_unique_violation(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "23505"
    )
}

async fn start_items_in_tx(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    items: &[PreparedWorkflowStart],
    mode: StartMode,
) -> Result<StartWorkflowBatchAnswer, StartWorkflowError> {
    if items.is_empty() {
        return Err(WorkflowStartValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(WorkflowStartValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_CLOCK_AND_SETTINGS, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let applied = match apply_start_items_on_tx(&mut tx, log, items, mode, deadline).await {
        Ok(applied) => applied,
        Err(err) => {
            let needs_replication_wait = matches!(err, StartWorkflowError::KeyConflict { .. });
            let _ = roll_back(tx, deadline).await;
            if needs_replication_wait {
                wait_for_replication_autocommit(&mut conn, log, deadline).await?;
            }
            return Err(err);
        }
    };

    commit_start_tx(tx, deadline).await?;

    if !applied.notice_routes.is_empty() || applied.state7_drained > 0 {
        drain.after_commit();
    }

    Ok(applied.answer)
}

/// Applies root starts of a caller (origin 1) inside an open transaction.
pub(crate) async fn apply_start_items_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    mode: StartMode,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    apply_start_items_with_lineage_on_tx(tx, log, items, StartLineage::Caller, mode, deadline).await
}

/// Applies root starts inside an open engine transaction; `lineage` names
/// who started them. The caller owns the commit.
pub(crate) async fn apply_start_items_with_lineage_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
    mode: StartMode,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    apply_start_items_under_policy(
        tx,
        log,
        items,
        lineage,
        mode,
        StartTxPolicy::EngineTransaction,
        deadline,
    )
    .await
}

/// Applies unkeyed root starts inline in a caller's open transaction on the
/// horsies database (`StartTxPolicy::InlineCallerTransaction`), with the
/// clock skew check of a fresh id. The caller owns the commit; the route
/// priority pairs of the items exist before.
///
/// Panics on a keyed item: a keyed call is held, never inline.
pub(crate) async fn apply_start_items_inline_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    if let Some(keyed) = items.iter().find(|item| item.once.is_some()) {
        panic!(
            "the keyed start of workflow run {} reached the inline form of a caller's \
             transaction; a keyed call is held",
            keyed.workflow_run_id
        );
    }
    apply_start_items_under_policy(
        tx,
        log,
        items,
        lineage,
        StartMode::Fresh,
        StartTxPolicy::InlineCallerTransaction,
        deadline,
    )
    .await
}

async fn apply_start_items_under_policy(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
    mode: StartMode,
    policy: StartTxPolicy,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    let engine_transaction = match policy {
        StartTxPolicy::EngineTransaction => true,
        StartTxPolicy::InlineCallerTransaction => false,
    };
    // Re-verify intra-batch key uniqueness.
    {
        let mut seen: HashMap<Uuid, usize> = HashMap::new();
        for (idx, item) in items.iter().enumerate() {
            if let Some(once) = &item.once {
                if let Some(&first_index) = seen.get(&once.key_digest) {
                    return Err(WorkflowStartValidationError::KeyRepeatedInBatch {
                        first_index,
                        second_index: idx,
                        key_digest: once.key_digest,
                    }
                    .into());
                }
                seen.insert(once.key_digest, idx);
            }
        }
    }

    // 1. Read database clock + cluster stored_value_limit.
    let clock_rows = query_in(tx, log, &READ_CLOCK_AND_SETTINGS.bind().finish(), deadline)
        .await
        .map_err(BrokerError::from)?;
    let clock_row = one_row(clock_rows, &READ_CLOCK_AND_SETTINGS).map_err(BrokerError::from)?;
    let db_now: DateTime<Utc> =
        column(&clock_row, &READ_CLOCK_AND_SETTINGS, "db_now").map_err(BrokerError::from)?;
    let stored_value_limit_opt: Option<i64> =
        column(&clock_row, &READ_CLOCK_AND_SETTINGS, "stored_value_limit")
            .map_err(BrokerError::from)?;
    let Some(stored_value_limit_i64) = stored_value_limit_opt else {
        return Err(StartWorkflowError::ClusterSettingsNotRegistered);
    };
    let stored_limit = usize::try_from(stored_value_limit_i64)
        .unwrap_or(STORED_VALUE_MAXIMUM as usize)
        .min(STORED_VALUE_MAXIMUM as usize);

    let max_skew = ChronoDuration::seconds(MAX_CLIENT_CLOCK_SKEW_SECS as i64);
    let mut total_stored_bytes: usize = 0;
    let mut resolved_times: Vec<ResolvedTiming> = Vec::with_capacity(items.len());

    for (idx, item) in items.iter().enumerate() {
        if item.encoded_input.len() > stored_limit {
            return Err(StartWorkflowError::ValueOverRegisteredLimit {
                item_index: idx,
                actual_bytes: item.encoded_input.len(),
                limit_bytes: stored_limit,
            });
        }
        total_stored_bytes = total_stored_bytes.saturating_add(item.stored_bytes());
        if total_stored_bytes > stored_limit {
            return Err(StartWorkflowError::BatchTooLarge {
                total_bytes: total_stored_bytes,
                limit_bytes: stored_limit,
            });
        }

        let Some(id_time) = uuid7_birth_at(item.workflow_run_id) else {
            return Err(WorkflowStartValidationError::InvalidWorkflowRunId {
                id: item.workflow_run_id,
            }
            .into());
        };
        if mode == StartMode::Fresh {
            let diff = if id_time >= db_now {
                id_time - db_now
            } else {
                db_now - id_time
            };
            if diff > max_skew {
                return Err(StartWorkflowError::ClientClockSkewTooLarge {
                    item_index: idx,
                    workflow_run_id: item.workflow_run_id,
                    id_time,
                    db_now,
                });
            }
        }

        // `horsies_workflow_runs_due_shape` requires `due_at >= started_at`.
        // Anchoring `started_at = db_now` and clamping `due_at >= db_now` guarantees
        // this CHECK always holds even under slight client clock drift.
        let started_at = db_now;
        let due_at = match item.due {
            WorkflowStartDue::Immediate => db_now,
            WorkflowStartDue::At(at) => at.max(db_now),
            WorkflowStartDue::AfterDelay(delay) => {
                let delta = ChronoDuration::from_std(delay).map_err(|_| {
                    WorkflowStartValidationError::DueTimeOverMaximum {
                        delay_secs: delay.as_secs(),
                    }
                })?;
                match db_now.checked_add_signed(delta) {
                    Some(ts) => ts.max(db_now),
                    None => {
                        return Err(WorkflowStartValidationError::DueTimeOverMaximum {
                            delay_secs: delay.as_secs(),
                        }
                        .into());
                    }
                }
            }
        };
        let is_delayed = due_at > db_now;

        let resolved_deadline = match item.deadline {
            WorkflowStartDeadline::OfVersion => TimingDeadline::OfVersion,
            WorkflowStartDeadline::At(instant) => {
                if instant <= due_at {
                    return Err(StartWorkflowError::DeadlineNotAfterDueTime {
                        item_index: idx,
                        due_at,
                        deadline: instant,
                    });
                }
                TimingDeadline::At(instant)
            }
            WorkflowStartDeadline::AfterDue(duration) => {
                if duration.is_zero() {
                    return Err(StartWorkflowError::DeadlineNotAfterDueTime {
                        item_index: idx,
                        due_at,
                        deadline: due_at,
                    });
                }
                let delta = ChronoDuration::from_std(duration)
                    .map_err(|_| WorkflowStartValidationError::DeadlineNotAfterDueTime)?;
                let Some(instant) = due_at.checked_add_signed(delta) else {
                    return Err(WorkflowStartValidationError::DeadlineNotAfterDueTime.into());
                };
                if instant <= due_at {
                    return Err(StartWorkflowError::DeadlineNotAfterDueTime {
                        item_index: idx,
                        due_at,
                        deadline: instant,
                    });
                }
                TimingDeadline::At(instant)
            }
        };

        resolved_times.push(ResolvedTiming {
            started_at,
            due_at,
            is_delayed,
            deadline: resolved_deadline,
        });
    }

    // 2. Validate workflow-family retention classes (`family = 2`) and resolve period ranges.
    let unique_classes: Vec<i16> = items
        .iter()
        .map(|item| item.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let class_rows = query_in(
        tx,
        log,
        &LOAD_RETENTION_CLASSES
            .bind()
            .value(&unique_classes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut class_kinds: HashMap<i16, (i16, i16)> = HashMap::with_capacity(class_rows.len());
    for row in &class_rows {
        let cid: i16 = column(row, &LOAD_RETENTION_CLASSES, "retention_class_id")
            .map_err(BrokerError::from)?;
        let family: i16 =
            column(row, &LOAD_RETENTION_CLASSES, "family").map_err(BrokerError::from)?;
        let kind: i16 = column(row, &LOAD_RETENTION_CLASSES, "kind").map_err(BrokerError::from)?;
        class_kinds.insert(cid, (family, kind));
    }

    let mut period_indexes: Vec<i32> = Vec::new();
    let mut period_classes: Vec<i16> = Vec::new();
    let mut period_ids: Vec<Uuid> = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        match class_kinds.get(&item.retention_class_id).copied() {
            Some((2, 1)) => {
                period_indexes.push(i32::try_from(idx).unwrap_or(0));
                period_classes.push(item.retention_class_id);
                period_ids.push(item.workflow_run_id);
            }
            Some((2, 2)) => {
                // Forever class: single permanent leaf, always open.
            }
            _ => {
                return Err(StartWorkflowError::RetentionClassNotRegistered {
                    item_index: idx,
                    retention_class_id: item.retention_class_id,
                });
            }
        }
    }

    let mut item_range_ids: HashMap<usize, i32> = HashMap::new();
    let mut sorted_ranges: Vec<i32> = Vec::new();
    if !period_indexes.is_empty() {
        let range_rows = query_in(
            tx,
            log,
            &RESOLVE_PERIOD_RANGES
                .bind()
                .value(&period_indexes)
                .value(&period_classes)
                .value(&period_ids)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let mut unique_ranges: BTreeSet<i32> = BTreeSet::new();
        for row in &range_rows {
            let item_idx_i32: i32 =
                column(row, &RESOLVE_PERIOD_RANGES, "item_index").map_err(BrokerError::from)?;
            let item_idx = usize::try_from(item_idx_i32).unwrap_or(0);
            let range_id: Option<i32> =
                column(row, &RESOLVE_PERIOD_RANGES, "range_id").map_err(BrokerError::from)?;
            let Some(rid) = range_id else {
                return Err(StartWorkflowError::IdRangeNotOpen {
                    item_index: item_idx,
                    retention_class_id: items[item_idx].retention_class_id,
                    range_id: None,
                });
            };
            item_range_ids.insert(item_idx, rid);
            unique_ranges.insert(rid);
        }
        sorted_ranges = unique_ranges.into_iter().collect();
    }

    // 3. Load registered workflow versions, limits, and declared wake-up routes.
    let unique_wf_names: Vec<String> = items
        .iter()
        .map(|item| item.workflow_name.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let version_rows = query_in(
        tx,
        log,
        &LOAD_WORKFLOW_VERSIONS
            .bind()
            .value(&unique_wf_names)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    let mut by_name_version: HashMap<(String, i16), RegisteredVersionMeta> =
        HashMap::with_capacity(version_rows.len());
    let mut latest_by_name: HashMap<String, RegisteredVersionMeta> = HashMap::new();
    for row in &version_rows {
        let workflow_name: String =
            column(row, &LOAD_WORKFLOW_VERSIONS, "workflow_name").map_err(BrokerError::from)?;
        let form_code: i16 =
            column(row, &LOAD_WORKFLOW_VERSIONS, "form").map_err(BrokerError::from)?;
        let form = match form_code {
            1 => WorkflowForm::Graph,
            2 => WorkflowForm::DurableFunction,
            other => {
                return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: LOAD_WORKFLOW_VERSIONS.name(),
                    reason: format!("unknown workflow form code {other}"),
                })
                .into());
            }
        };
        let workflow_version_id: i32 = column(row, &LOAD_WORKFLOW_VERSIONS, "workflow_version_id")
            .map_err(BrokerError::from)?;
        let version: i16 =
            column(row, &LOAD_WORKFLOW_VERSIONS, "version").map_err(BrokerError::from)?;
        let wake_up_priority: i16 =
            column(row, &LOAD_WORKFLOW_VERSIONS, "wake_up_priority").map_err(BrokerError::from)?;
        let run_limit_id: Option<i32> =
            column(row, &LOAD_WORKFLOW_VERSIONS, "run_limit_id").map_err(BrokerError::from)?;
        let run_limit_scope: Option<i16> =
            column(row, &LOAD_WORKFLOW_VERSIONS, "run_limit_scope").map_err(BrokerError::from)?;
        let run_limit_name: Option<String> =
            column(row, &LOAD_WORKFLOW_VERSIONS, "run_limit_name").map_err(BrokerError::from)?;
        let route_id: Option<i32> =
            column(row, &LOAD_WORKFLOW_VERSIONS, "route_id").map_err(BrokerError::from)?;
        let run_deadline_kind: i16 =
            column(row, &LOAD_WORKFLOW_VERSIONS, "run_deadline_kind").map_err(BrokerError::from)?;
        let run_deadline_micros: Option<i64> =
            column(row, &LOAD_WORKFLOW_VERSIONS, "run_deadline_micros")
                .map_err(BrokerError::from)?;
        let run_deadline = WorkflowRunDeadline::from_stored(run_deadline_kind, run_deadline_micros)
            .unwrap_or_else(|cause| {
                panic!("workflow version {workflow_version_id}: {cause}, outside its CHECK")
            });

        let meta = RegisteredVersionMeta {
            run_deadline,
            workflow_version_id,
            version,
            form,
            wake_up_priority,
            run_limit_id,
            run_limit_scope,
            run_limit_name,
            route_id,
        };
        latest_by_name
            .entry(workflow_name.clone())
            .or_insert_with(|| meta.clone());
        by_name_version.insert((workflow_name, version), meta);
    }

    let mut resolved: Vec<ResolvedWorkflowItem> = Vec::with_capacity(items.len());
    for (idx, (item, timing)) in items.iter().zip(resolved_times).enumerate() {
        let meta = match item.version {
            Some(v) => by_name_version.get(&(item.workflow_name.clone(), v)),
            None => latest_by_name.get(&item.workflow_name),
        };
        let Some(meta) = meta else {
            return Err(StartWorkflowError::WorkflowVersionNotRegistered {
                item_index: idx,
                workflow_name: item.workflow_name.clone(),
                version: item.version,
            });
        };
        let Some(route_id) = meta.route_id else {
            return Err(StartWorkflowError::WakeUpRouteNotRegistered {
                item_index: idx,
                workflow_name: item.workflow_name.clone(),
                version: meta.version,
            });
        };

        let (resolved_limit_id, resolved_limit_name, resolved_limit_key) = match (
            &item.declared_run_limit,
            meta.run_limit_id,
            meta.run_limit_scope,
            &meta.run_limit_name,
        ) {
            (None, None, None, None) => (None, None, None),
            (Some(decl), Some(reg_id), Some(reg_scope), Some(reg_name))
                if decl.limit_name == *reg_name && decl.scope.as_i16() == reg_scope =>
            {
                (
                    Some(reg_id),
                    Some(reg_name.clone()),
                    Some(decl.limit_key_digest),
                )
            }
            _ => {
                return Err(StartWorkflowError::RunLimitOfDefinitionDiffers {
                    item_index: idx,
                    workflow_name: item.workflow_name.clone(),
                    version: meta.version,
                });
            }
        };

        let priority = item.priority_override.unwrap_or(meta.wake_up_priority);
        resolved.push(ResolvedWorkflowItem {
            index: idx,
            started_at: timing.started_at,
            due_at: timing.due_at,
            is_delayed: timing.is_delayed,
            deadline: run_deadline_of(timing.deadline, meta.run_deadline, timing.due_at),
            workflow_version_id: meta.workflow_version_id,
            version: meta.version,
            form: meta.form,
            priority,
            route_id,
            run_limit_id: resolved_limit_id,
            run_limit_name: resolved_limit_name,
            limit_key_digest: resolved_limit_key,
        });
    }

    // 4a. Advisory lock 1: LOCK_NS_ROOT_START_ID (1213354826) in ascending hash order.
    //     The inline form takes none: its id is fresh and has no resend.
    if engine_transaction {
        let root_ids: Vec<Uuid> = items.iter().map(|i| i.workflow_run_id).collect();
        let ns = LOCK_NS_ROOT_START_ID;
        let _ = query_in(
            tx,
            log,
            &ACQUIRE_ROOT_START_ID_LOCKS
                .bind()
                .value(&ns)
                .value(&root_ids)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
    }

    // 4b. Advisory lock 2: LOCK_NS_ID_RANGE (1213354825) via horsies_id_range_admit.
    if !sorted_ranges.is_empty() {
        let admit_rows = query_in(
            tx,
            log,
            &ADMIT_ID_RANGES.bind().value(&sorted_ranges).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let admit_row = one_row(admit_rows, &ADMIT_ID_RANGES).map_err(BrokerError::from)?;
        let not_open: Vec<i32> =
            column(&admit_row, &ADMIT_ID_RANGES, "not_open").map_err(BrokerError::from)?;
        if !not_open.is_empty() {
            let not_open_set: BTreeSet<i32> = not_open.into_iter().collect();
            let failing_idx = (0..items.len())
                .find(|idx| {
                    item_range_ids
                        .get(idx)
                        .is_some_and(|rid| not_open_set.contains(rid))
                })
                .unwrap_or(0);
            let failing_rid = item_range_ids.get(&failing_idx).copied();
            return Err(StartWorkflowError::IdRangeNotOpen {
                item_index: failing_idx,
                retention_class_id: items[failing_idx].retention_class_id,
                range_id: failing_rid,
            });
        }
    }

    // 4c. Advisory lock 3: LOCK_NS_LIMIT_KEY (1213354828) in ascending lock-key
    //     order for non-delayed limited items BEFORE any in-flight row lock/write.
    //     The inline form takes none: its limited runs arrive when due.
    if engine_transaction {
        let mut direct_limit_ids: Vec<i32> = Vec::new();
        let mut direct_limit_keys: Vec<Uuid> = Vec::new();
        for r in &resolved {
            if !r.is_delayed {
                if let (Some(lid), Some(lk)) = (r.run_limit_id, r.limit_key_digest) {
                    direct_limit_ids.push(lid);
                    direct_limit_keys.push(lk);
                }
            }
        }
        if !direct_limit_ids.is_empty() {
            let ns = LOCK_NS_LIMIT_KEY;
            let _ = query_in(
                tx,
                log,
                &ACQUIRE_LIMIT_KEY_LOCKS
                    .bind()
                    .value(&ns)
                    .value(&direct_limit_ids)
                    .value(&direct_limit_keys)
                    .finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;
        }
    }

    // 5. Upsert horsies_route_priorities ascending (route_id, priority) BEFORE
    //    locking any horsies_idempotency_keys row. The inline form's client
    //    wrote its pairs before the caller's statements.
    if engine_transaction {
        let route_priority_pairs: BTreeSet<(i32, i16)> =
            resolved.iter().map(|r| (r.route_id, r.priority)).collect();
        let rp_routes: Vec<i32> = route_priority_pairs.iter().map(|(r, _)| *r).collect();
        let rp_priorities: Vec<i16> = route_priority_pairs.iter().map(|(_, p)| *p).collect();
        let _ = execute_in(
            tx,
            log,
            &UPSERT_ROUTE_PRIORITIES
                .bind()
                .value(&rp_routes)
                .value(&rp_priorities)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
    }

    // 6. Claim or resolve horsies_idempotency_keys (subject_kind = 2) in ascending key_digest order.
    let mut keyed_by_digest: BTreeMap<Uuid, usize> = BTreeMap::new();
    for (idx, item) in items.iter().enumerate() {
        if let Some(once) = &item.once {
            keyed_by_digest.insert(once.key_digest, idx);
        }
    }

    let mut replayed_outcomes: HashMap<usize, StartWorkflowItemOutcome> = HashMap::new();
    if !keyed_by_digest.is_empty() {
        let mut ins_digests = Vec::with_capacity(keyed_by_digest.len());
        let mut ins_subjects = Vec::with_capacity(keyed_by_digest.len());
        let mut ins_requests = Vec::with_capacity(keyed_by_digest.len());
        let mut ins_keeps: Vec<Option<i64>> = Vec::with_capacity(keyed_by_digest.len());
        for (&digest, &idx) in &keyed_by_digest {
            let item = &items[idx];
            if let Some(once) = &item.once {
                ins_digests.push(digest);
                ins_subjects.push(item.workflow_run_id);
                ins_requests.push(item.request_digest);
                ins_keeps.push(once.keep_micros);
            }
        }

        let inserted_rows = query_in(
            tx,
            log,
            &INSERT_IDEMPOTENCY_KEYS
                .bind()
                .value(&ins_digests)
                .value(&ins_subjects)
                .value(&ins_requests)
                .value(&ins_keeps)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let mut inserted_set: BTreeSet<Uuid> = BTreeSet::new();
        for row in &inserted_rows {
            let d: Uuid =
                column(row, &INSERT_IDEMPOTENCY_KEYS, "key_digest").map_err(BrokerError::from)?;
            inserted_set.insert(d);
        }

        let conflicting_digests: Vec<Uuid> = ins_digests
            .iter()
            .copied()
            .filter(|d| !inserted_set.contains(d))
            .collect();

        if !conflicting_digests.is_empty() {
            let locked_rows = query_in(
                tx,
                log,
                &LOCK_CONFLICTING_KEYS
                    .bind()
                    .value(&conflicting_digests)
                    .finish(),
                deadline,
            )
            .await
            .map_err(BrokerError::from)?;

            let mut move_digests: Vec<Uuid> = Vec::new();
            let mut move_subjects: Vec<Uuid> = Vec::new();
            let mut move_requests: Vec<Uuid> = Vec::new();
            let mut move_keeps: Vec<Option<i64>> = Vec::new();

            for row in &locked_rows {
                let digest: Uuid =
                    column(row, &LOCK_CONFLICTING_KEYS, "key_digest").map_err(BrokerError::from)?;
                let existing_subject: Uuid =
                    column(row, &LOCK_CONFLICTING_KEYS, "subject_id").map_err(BrokerError::from)?;
                let existing_request: Uuid = column(row, &LOCK_CONFLICTING_KEYS, "request_digest")
                    .map_err(BrokerError::from)?;
                let key_state: i16 =
                    column(row, &LOCK_CONFLICTING_KEYS, "state").map_err(BrokerError::from)?;
                let end_kind: Option<i16> =
                    column(row, &LOCK_CONFLICTING_KEYS, "end_kind").map_err(BrokerError::from)?;
                let expires_at: Option<DateTime<Utc>> =
                    column(row, &LOCK_CONFLICTING_KEYS, "expires_at").map_err(BrokerError::from)?;
                let still_active: bool = column(row, &LOCK_CONFLICTING_KEYS, "still_active")
                    .map_err(BrokerError::from)?;

                let Some(&idx) = keyed_by_digest.get(&digest) else {
                    continue;
                };
                let item = &items[idx];
                if !matches!(key_state, 1 | 2) {
                    return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                        statement: LOCK_CONFLICTING_KEYS.name(),
                        reason: format!("unknown idempotency key state {key_state}"),
                    })
                    .into());
                }

                if still_active {
                    if existing_request == item.request_digest {
                        replayed_outcomes.insert(
                            idx,
                            StartWorkflowItemOutcome::Replayed {
                                workflow_run_id: existing_subject,
                                end_kind: if key_state == 2 { end_kind } else { None },
                                kept_until: if key_state == 2 { expires_at } else { None },
                            },
                        );
                    } else {
                        return Err(StartWorkflowError::KeyConflict {
                            item_index: idx,
                            key_digest: digest,
                            existing_workflow_run_id: existing_subject,
                            existing_end_kind: if key_state == 2 { end_kind } else { None },
                            kept_until: if key_state == 2 { expires_at } else { None },
                        });
                    }
                } else if let Some(once) = &item.once {
                    move_digests.push(digest);
                    move_subjects.push(item.workflow_run_id);
                    move_requests.push(item.request_digest);
                    move_keeps.push(once.keep_micros);
                }
            }

            if !move_digests.is_empty() {
                let _ = execute_in(
                    tx,
                    log,
                    &MOVE_EXPIRED_KEYS
                        .bind()
                        .value(&move_digests)
                        .value(&move_subjects)
                        .value(&move_requests)
                        .value(&move_keeps)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
            }
        }
    }

    // 7. Pure replay shortcut: confirm synchronous replication before answering.
    if replayed_outcomes.len() == items.len() {
        let _ = query_in(
            tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let mut ordered = Vec::with_capacity(items.len());
        for idx in 0..items.len() {
            if let Some(outcome) = replayed_outcomes.remove(&idx) {
                ordered.push(outcome);
            }
        }
        return Ok(AppliedStartBatch {
            answer: StartWorkflowBatchAnswer { items: ordered },
            notice_routes: Vec::new(),
            state7_drained: 0,
        });
    }

    // 8. Drain due state-7 entries for each touched non-delayed limit key, then
    //    arrive every non-replayed item in batch order.
    let mut state7_drained: usize = 0;
    if engine_transaction {
        let mut touched_direct_keys: BTreeSet<(i32, Uuid)> = BTreeSet::new();
        for r in &resolved {
            if !replayed_outcomes.contains_key(&r.index) && !r.is_delayed {
                if let (Some(lid), Some(lk)) = (r.run_limit_id, r.limit_key_digest) {
                    touched_direct_keys.insert((lid, lk));
                }
            }
        }
        for (lid, lk) in touched_direct_keys {
            state7_drained += arrive_due_state7_for_key(tx, log, lid, lk, deadline).await?;
            state7_drained +=
                arrive_due_state7_wake_ups_for_key(tx, log, lid, lk, deadline).await?;
        }
    }

    let mut to_insert: Vec<PreparedInsertRow> =
        Vec::with_capacity(items.len().saturating_sub(replayed_outcomes.len()));
    let mut routes_with_state1: BTreeSet<i32> = BTreeSet::new();

    for r in &resolved {
        if replayed_outcomes.contains_key(&r.index) {
            continue;
        }
        let item = &items[r.index];
        match (r.run_limit_id, r.limit_key_digest) {
            (None, None) => {
                routes_with_state1.insert(r.route_id);
                to_insert.push(PreparedInsertRow {
                    item_index: r.index,
                    entry_due_at: r.due_at,
                    arrives_at: None,
                    parked_at: None,
                    limit_wait_seq: None,
                    entry_deadline: None,
                    state: 1,
                    disposition: StartLimitDisposition::Unlimited,
                });
            }
            (Some(run_limit_id), Some(_limit_key_digest))
                if r.is_delayed || !engine_transaction =>
            {
                to_insert.push(PreparedInsertRow {
                    item_index: r.index,
                    entry_due_at: r.due_at,
                    arrives_at: Some(r.due_at),
                    parked_at: Some(db_now),
                    limit_wait_seq: None,
                    entry_deadline: None,
                    state: 7,
                    disposition: StartLimitDisposition::ArrivesWhenDue {
                        run_limit_id,
                        arrives_at: r.due_at,
                    },
                });
            }
            (Some(run_limit_id), Some(limit_key_digest)) => {
                let arrive_rows = query_in(
                    tx,
                    log,
                    &ARRIVE_RUN_LIMIT_LOCKED
                        .bind()
                        .value(&run_limit_id)
                        .value(&limit_key_digest)
                        .value(&item.workflow_run_id)
                        .value(&item.retention_class_id)
                        .finish(),
                    deadline,
                )
                .await
                .map_err(BrokerError::from)?;
                let arrive_row =
                    one_row(arrive_rows, &ARRIVE_RUN_LIMIT_LOCKED).map_err(BrokerError::from)?;
                let status: String = column(&arrive_row, &ARRIVE_RUN_LIMIT_LOCKED, "status")
                    .map_err(BrokerError::from)?;
                let arrived_due: Option<DateTime<Utc>> =
                    column(&arrive_row, &ARRIVE_RUN_LIMIT_LOCKED, "due_at")
                        .map_err(BrokerError::from)?;
                let wait_seq: Option<i64> =
                    column(&arrive_row, &ARRIVE_RUN_LIMIT_LOCKED, "wait_seq")
                        .map_err(BrokerError::from)?;

                match status.as_str() {
                    "REFUSED" => {
                        return Err(StartWorkflowError::RunLimitFull {
                            item_index: r.index,
                            run_limit_id,
                            limit_name: r.run_limit_name.clone().unwrap_or_default(),
                            limit_key_digest,
                        });
                    }
                    "HELD" => {
                        let may_run_from = arrived_due.map_or(r.due_at, |t| t.max(r.due_at));
                        routes_with_state1.insert(r.route_id);
                        to_insert.push(PreparedInsertRow {
                            item_index: r.index,
                            entry_due_at: may_run_from,
                            arrives_at: None,
                            parked_at: None,
                            limit_wait_seq: None,
                            entry_deadline: None,
                            state: 1,
                            disposition: StartLimitDisposition::HoldsPlace {
                                run_limit_id,
                                may_run_from,
                            },
                        });
                    }
                    "WAITING" => {
                        let Some(seq) = wait_seq else {
                            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                                statement: ARRIVE_RUN_LIMIT_LOCKED.name(),
                                reason: "WAITING status returned NULL wait_seq".to_owned(),
                            })
                            .into());
                        };
                        to_insert.push(PreparedInsertRow {
                            item_index: r.index,
                            entry_due_at: r.due_at,
                            arrives_at: None,
                            parked_at: Some(db_now),
                            limit_wait_seq: Some(seq),
                            entry_deadline: r.deadline,
                            state: 6,
                            disposition: StartLimitDisposition::WaitingForPlace {
                                run_limit_id,
                                wait_seq: seq,
                            },
                        });
                    }
                    other => {
                        return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                            statement: ARRIVE_RUN_LIMIT_LOCKED.name(),
                            reason: format!("unexpected run-limit arrival status {other:?}"),
                        })
                        .into());
                    }
                }
            }
            _ => {
                return Err(StartWorkflowError::RunLimitOfDefinitionDiffers {
                    item_index: r.index,
                    workflow_name: item.workflow_name.clone(),
                    version: r.version,
                });
            }
        }
    }

    // 9. Batch-insert horsies_workflow_runs + packed feed event kind 4 in ONE statement.
    let n = to_insert.len();
    let mut wr_ids = Vec::with_capacity(n);
    let mut wr_req_digests = Vec::with_capacity(n);
    let mut wr_key_digests = Vec::with_capacity(n);
    let mut wr_limit_keys = Vec::with_capacity(n);
    let mut wr_trace_ids = Vec::with_capacity(n);
    let mut wr_started_ats = Vec::with_capacity(n);
    let mut wr_due_ats = Vec::with_capacity(n);
    let mut wr_deadlines = Vec::with_capacity(n);
    let mut wr_version_ids = Vec::with_capacity(n);
    let mut wr_run_limit_ids = Vec::with_capacity(n);
    let mut wr_forms = Vec::with_capacity(n);
    let mut wr_classes = Vec::with_capacity(n);
    let mut wr_inputs = Vec::with_capacity(n);
    let mut wr_key_texts = Vec::with_capacity(n);
    let mut wr_trace_carriers = Vec::with_capacity(n);

    let mut wq_ids = Vec::with_capacity(n);
    let mut wq_limit_keys = Vec::with_capacity(n);
    let mut wq_due_ats = Vec::with_capacity(n);
    let mut wq_arrives_ats = Vec::with_capacity(n);
    let mut wq_parked_ats = Vec::with_capacity(n);
    let mut wq_wait_seqs = Vec::with_capacity(n);
    let mut wq_deadlines = Vec::with_capacity(n);
    let mut wq_route_ids = Vec::with_capacity(n);
    let mut wq_run_limit_ids = Vec::with_capacity(n);
    let mut wq_priorities = Vec::with_capacity(n);
    let mut wq_states = Vec::with_capacity(n);
    let mut wq_classes = Vec::with_capacity(n);

    let mut started_outcomes: HashMap<usize, StartWorkflowItemOutcome> = HashMap::with_capacity(n);

    for row in &to_insert {
        let item = &items[row.item_index];
        let meta = &resolved[row.item_index];

        wr_ids.push(item.workflow_run_id);
        wr_req_digests.push(item.request_digest);
        wr_key_digests.push(item.once.as_ref().map(|k| k.key_digest));
        wr_limit_keys.push(meta.limit_key_digest);
        wr_trace_ids.push(item.trace.as_ref().map(|t| t.trace_id));
        wr_started_ats.push(meta.started_at);
        wr_due_ats.push(meta.due_at);
        wr_deadlines.push(meta.deadline);
        wr_version_ids.push(meta.workflow_version_id);
        wr_run_limit_ids.push(meta.run_limit_id);
        wr_forms.push(meta.form.as_i16());
        wr_classes.push(item.retention_class_id);
        wr_inputs.push(item.encoded_input.clone());
        wr_key_texts.push(item.once.as_ref().map(|k| k.encoded_key_text.clone()));
        wr_trace_carriers.push(item.trace.as_ref().map(|t| t.trace_carrier.clone()));

        wq_ids.push(item.workflow_run_id);
        wq_limit_keys.push(meta.limit_key_digest);
        wq_due_ats.push(row.entry_due_at);
        wq_arrives_ats.push(row.arrives_at);
        wq_parked_ats.push(row.parked_at);
        wq_wait_seqs.push(row.limit_wait_seq);
        wq_deadlines.push(row.entry_deadline);
        wq_route_ids.push(meta.route_id);
        wq_run_limit_ids.push(meta.run_limit_id);
        wq_priorities.push(meta.priority);
        wq_states.push(row.state);
        wq_classes.push(item.retention_class_id);

        started_outcomes.insert(
            row.item_index,
            StartWorkflowItemOutcome::Started {
                workflow_run_id: item.workflow_run_id,
                workflow_version_id: meta.workflow_version_id,
                version: meta.version,
                form: meta.form,
                due_at: row.entry_due_at,
                deadline: meta.deadline,
                route_id: meta.route_id,
                limit: row.disposition,
            },
        );
    }

    let (origin, started_by_run, started_by_step) = lineage.columns();
    let wr_origins = vec![origin; wr_ids.len()];
    let wr_started_by_runs = vec![started_by_run; wr_ids.len()];
    let wr_started_by_steps = vec![started_by_step; wr_ids.len()];
    let (rerun_of, rerun_root) = lineage.rerun_columns();
    let wr_rerun_ofs = vec![rerun_of; wr_ids.len()];
    let wr_rerun_roots = vec![rerun_root; wr_ids.len()];
    let (schedule_name_id, fired_by, fire_command_id, skipped_before) = lineage.fire_columns();
    let wr_schedule_name_ids = vec![schedule_name_id; wr_ids.len()];
    let wr_fired_bys = vec![fired_by; wr_ids.len()];
    let wr_fire_command_ids = vec![fire_command_id; wr_ids.len()];
    let wr_skipped_befores = vec![skipped_before; wr_ids.len()];
    let insert_runs_res = execute_in(
        tx,
        log,
        &INSERT_WORKFLOW_RUNS_AND_FEED
            .bind()
            .value(&wr_ids)
            .value(&wr_req_digests)
            .value(&wr_key_digests)
            .value(&wr_limit_keys)
            .value(&wr_trace_ids)
            .value(&wr_started_ats)
            .value(&wr_due_ats)
            .value(&wr_deadlines)
            .value(&wr_version_ids)
            .value(&wr_run_limit_ids)
            .value(&wr_forms)
            .value(&wr_classes)
            .value(&wr_inputs)
            .value(&wr_key_texts)
            .value(&wr_trace_carriers)
            .value(&wr_origins)
            .value(&wr_started_by_runs)
            .value(&wr_started_by_steps)
            .value(&wr_rerun_ofs)
            .value(&wr_rerun_roots)
            .value(&wr_schedule_name_ids)
            .value(&wr_fired_bys)
            .value(&wr_fire_command_ids)
            .value(&wr_skipped_befores)
            .value(&lineage.fire_time())
            .finish(),
        deadline,
    )
    .await;

    if let Err(failure) = insert_runs_res {
        if is_unique_violation(&failure) {
            let first_id = wr_ids.first().copied().unwrap_or_else(Uuid::nil);
            return Err(StartWorkflowError::WorkflowRunIdConflict {
                workflow_run_id: first_id,
            });
        }
        return Err(BrokerError::from(failure).into());
    }

    // 10. Batch-insert horsies_wake_up_queue in ascending workflow_run_id order.
    let _ = execute_in(
        tx,
        log,
        &INSERT_WAKE_UP_QUEUE
            .bind()
            .value(&wq_ids)
            .value(&wq_limit_keys)
            .value(&wq_due_ats)
            .value(&wq_arrives_ats)
            .value(&wq_parked_ats)
            .value(&wq_wait_seqs)
            .value(&wq_deadlines)
            .value(&wq_route_ids)
            .value(&wq_run_limit_ids)
            .value(&wq_priorities)
            .value(&wq_states)
            .value(&wq_classes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;

    // 11. Owe route wake-up notices for each distinct route with a state-1 entry.
    let notice_routes: Vec<i32> = routes_with_state1.into_iter().collect();
    if !notice_routes.is_empty() {
        let _ = query_in(
            tx,
            log,
            &OWE_ROUTE_NOTICES.bind().value(&notice_routes).finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
    }

    let mut ordered = Vec::with_capacity(items.len());
    for idx in 0..items.len() {
        if let Some(outcome) = replayed_outcomes
            .remove(&idx)
            .or_else(|| started_outcomes.remove(&idx))
        {
            ordered.push(outcome);
        }
    }

    Ok(AppliedStartBatch {
        answer: StartWorkflowBatchAnswer { items: ordered },
        notice_routes,
        state7_drained,
    })
}

#[cfg(test)]
mod tests;
