//! Run-limit runtime operations: state-7 delayed/transactional arrivals,
//! operator `set_max_open` command (kind 19), bounded grow pass
//! (`perennial_run_limit_growths`), idle key sweep, and live limit fact reads.
//!
//! Lock order discipline:
//! - Every transaction that mutates run-limit key state acquires all required
//!   advisory locks (`LOCK_NS_LIMIT_KEY = 1213354828`, sorted ascending by
//!   `perennial_run_limit_lock_key(run_limit_id, key_digest)`) BEFORE locking or
//!   modifying any in-flight row.
//! - `set_max_open` locks only the single `perennial_run_limits` row (`FOR UPDATE`),
//!   probes `perennial_operator_commands` and `perennial_sweep_marks`, updates
//!   `max_open`, records the operator command row, and upserts
//!   `perennial_run_limit_growths` on raises without acquiring any limit-key lock.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::time::Instant;
use uuid::Uuid;

use crate::broker::claims::NextDue;
use crate::broker::core_rows::{
    checkout_batch, checkout_reserved, column, count_column, execute_in, one_row, query_in,
    query_on, query_unnamed_in, required_column, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::failed_rows::FailedRows;
use crate::broker::registries::{PlaceReuse, PlaceReuseStart, RunLimitWhenFull};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, GROW_BATCH, LOCK_NS_LIMIT_KEY, LOCK_NS_WORKFLOW_RUN,
    MAX_CLIENT_CLOCK_SKEW_SECS, OPERATOR_REASON_MAXIMUM, RUN_LIMIT_MAXIMUM,
};
use crate::core::history::identity::uuid7::is_client_uuid7;
use crate::core::length::postgres_millis_setting;
use crate::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, Row, SqlScript,
    StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::hooks::run_end::{
    read_run_hook_plan_in, start_run_hooks_of_ended_run_in,
};
use crate::workflow_engine::hooks::start::insert_route_pairs_in;

mod call_arrivals;

pub(crate) use call_arrivals::{
    arrive_due_entries_of_keys, arrive_new_runs, NewRun, NewRunArrival, NewRunArrivals, NewRunKind,
};

/// Default number of run-limit keys promoted per grow-pass transaction.
pub const DEFAULT_GROW_BATCH: usize = GROW_BATCH;

/// Operator command kind for `set_max_open` (`perennial_operator_commands.kind`).
pub const OPERATOR_COMMAND_SET_MAX_OPEN: i16 = 19;

/// Closed answer code written to `perennial_operator_commands.answer` when applied.
pub const OPERATOR_COMMAND_ANSWER_APPLIED: i16 = 1;

/// Record kind for operator commands in `perennial_sweep_marks`.
pub const SWEEP_MARK_OPERATOR_COMMANDS: i16 = 2;

static ACQUIRE_LIMIT_KEY_LOCKS: TypedStatement = TypedStatement::new(
    "run_limit_acquire_key_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT k \
         FROM unnest($2::integer[]) AS u(k) \
         ORDER BY k \
     ) \
     SELECT pg_advisory_xact_lock($1, k) FROM sorted",
    &[ParameterType::Int4, ParameterType::Int4Array],
);

static SCAN_DUE_STATE7_BATCH: TypedStatement = TypedStatement::new(
    "run_limit_scan_due_state7_batch",
    "SELECT task_run_id, \
            perennial.perennial_run_limit_lock_key(run_limit_id, limit_key_digest) AS lock_key \
     FROM perennial.perennial_attempt_queue \
     WHERE arrives_at >= '-infinity'::timestamptz \
       AND arrives_at <= perennial.perennial_now() \
     ORDER BY arrives_at, task_run_id \
     LIMIT $1",
    &[ParameterType::Int4],
);

/// Arrives each scanned attempt that is still due, in due order. Every entry
/// is locked before the first arrival.
static ARRIVE_DUE_ATTEMPTS: TypedStatement = TypedStatement::new(
    "run_limit_arrive_due_attempts",
    "WITH due AS MATERIALIZED ( \
         SELECT task_run_id \
         FROM perennial.perennial_attempt_queue \
         WHERE task_run_id = ANY($1::uuid[]) \
           AND state = 7 \
           AND arrives_at >= '-infinity'::timestamptz \
           AND arrives_at <= perennial.perennial_now() \
         ORDER BY arrives_at, task_run_id \
         FOR UPDATE \
     ) \
     SELECT perennial.perennial_run_limit_arrive_attempt_locked(due.task_run_id) AS status FROM due",
    &[ParameterType::UuidArray],
);

static SCAN_DUE_STATE7_WAKE_UP_BATCH: TypedStatement = TypedStatement::new(
    "run_limit_scan_due_state7_wake_up_batch",
    "SELECT \
         workflow_run_id, \
         retention_class_id, \
         perennial.perennial_workflow_run_lock_key(workflow_run_id) AS wf_lock_key, \
         perennial.perennial_run_limit_lock_key(run_limit_id, limit_key_digest) AS limit_lock_key, \
         perennial.perennial_workflow_fact_leaf_name('perennial_workflow_runs', retention_class_id, workflow_run_id) AS run_leaf \
     FROM perennial.perennial_wake_up_queue \
     WHERE arrives_at >= '-infinity'::timestamptz \
       AND arrives_at <= perennial.perennial_now() \
     ORDER BY arrives_at, workflow_run_id \
     LIMIT $1",
    &[ParameterType::Int4],
);

/// How far the first later due time of a run that waits for its arrival is
/// away on the clock of the database, over both queues: one index probe for
/// each.
static READ_NEXT_ARRIVAL: TypedStatement = TypedStatement::new(
    "run_limit_read_next_arrival",
    "SELECT extract(epoch FROM \
                least( \
                    (SELECT q.arrives_at FROM perennial.perennial_attempt_queue q \
                     WHERE q.arrives_at > perennial.perennial_now() \
                     ORDER BY q.arrives_at LIMIT 1), \
                    (SELECT q.arrives_at FROM perennial.perennial_wake_up_queue q \
                     WHERE q.arrives_at > perennial.perennial_now() \
                     ORDER BY q.arrives_at LIMIT 1) \
                ) - perennial.perennial_clock_timestamp() \
            )::float8 AS next_arrival_seconds",
    &[],
);

static ACQUIRE_SINGLE_ADVISORY_LOCK: TypedStatement = TypedStatement::new(
    "run_limit_acquire_single_advisory_lock",
    "SELECT pg_advisory_xact_lock($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

static ARRIVE_WAKE_UP_LOCKED: TypedStatement = TypedStatement::new(
    "run_limit_arrive_wake_up_locked",
    "SELECT perennial.perennial_run_limit_arrive_wake_up_locked($1, true) AS status",
    &[ParameterType::Uuid],
);

static MOVE_PROMOTED_ATTEMPTS: TypedStatement = TypedStatement::new(
    "run_limit_move_promoted_attempts",
    "WITH moved AS ( \
         UPDATE perennial.perennial_attempt_queue q \
         SET state = 1::smallint, \
             parked_at = NULL, \
             limit_wait_seq = NULL, \
             due_at = greatest(q.due_at, p.taken_from) \
         FROM perennial.perennial_run_limit_places p \
         WHERE q.task_run_id = ANY($1::uuid[]) \
           AND q.state = 6 \
           AND p.holder_id = q.task_run_id \
         RETURNING q.route_id, q.task_run_id \
     ) \
     SELECT perennial.perennial_owe_notice('perennial_route_' || m.route_id, m.task_run_id::text) \
     FROM moved m",
    &[ParameterType::UuidArray],
);

static MOVE_PROMOTED_WAKE_UPS: TypedStatement = TypedStatement::new(
    "run_limit_move_promoted_wake_ups",
    "WITH moved AS ( \
         UPDATE perennial.perennial_wake_up_queue q \
         SET state = 1::smallint, \
             parked_at = NULL, \
             limit_wait_seq = NULL, \
             due_at = least(greatest(q.due_at, p.taken_from), q.deadline), \
             deadline = NULL \
         FROM perennial.perennial_run_limit_places p \
         WHERE q.workflow_run_id = ANY($1::uuid[]) \
           AND q.state = 6 \
           AND p.holder_id = q.workflow_run_id \
         RETURNING q.route_id, q.workflow_run_id \
     ) \
     SELECT perennial.perennial_owe_notice('perennial_route_' || m.route_id, m.workflow_run_id::text) \
     FROM moved m",
    &[ParameterType::UuidArray],
);

static LOCK_RUN_LIMIT_BY_NAME: TypedStatement = TypedStatement::new(
    "run_limit_lock_by_name",
    "SELECT run_limit_id, max_open \
     FROM perennial.perennial_run_limits \
     WHERE name = $1 \
     FOR UPDATE",
    &[ParameterType::Text],
);

static PROBE_SET_MAX_OPEN_COMMAND: TypedStatement = TypedStatement::new(
    "run_limit_probe_set_max_open_command",
    "SELECT \
         c.command_id, \
         c.kind, \
         c.subject_number, \
         c.applied_at, \
         c.answer_detail, \
         CASE WHEN m.deleted_below IS NOT NULL AND isfinite(m.deleted_below) \
              THEN m.deleted_below \
              ELSE NULL \
         END AS deleted_below, \
         coalesce( \
             perennial.perennial_uuid_time($1) - ($2::bigint * interval '1 second') < m.deleted_below, \
             false \
         ) AS lost_to_retention \
     FROM (SELECT 1) AS _probe \
     LEFT JOIN perennial.perennial_operator_commands c ON c.command_id = $1 \
     LEFT JOIN perennial.perennial_sweep_marks m ON m.record_kind = 2",
    &[ParameterType::Uuid, ParameterType::Int8],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "run_limit_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

static UPDATE_RUN_LIMIT_MAX_OPEN: TypedStatement = TypedStatement::new(
    "run_limit_update_max_open",
    "UPDATE perennial.perennial_run_limits \
     SET max_open = $1 \
     WHERE run_limit_id = $2",
    &[ParameterType::Int4, ParameterType::Int4],
);

static INSERT_SET_MAX_OPEN_COMMAND: TypedStatement = TypedStatement::new(
    "run_limit_insert_set_max_open_command",
    "INSERT INTO perennial.perennial_operator_commands ( \
         command_id, subject_id, issued_by_run_id, applied_at, subject_number, \
         issued_by_step_seq, kind, answer, answer_detail, operator_reason \
     ) \
     VALUES ( \
         $1, NULL, NULL, perennial.perennial_now(), $2, \
         NULL, 19::smallint, 1::smallint, $3, $4 \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Bytea,
        ParameterType::Text,
    ],
);

static UPSERT_RUN_LIMIT_GROWTH: TypedStatement = TypedStatement::new(
    "run_limit_upsert_growth",
    "INSERT INTO perennial.perennial_run_limit_growths (run_limit_id, command_id, grown_below) \
     VALUES ($1, $2, NULL) \
     ON CONFLICT (run_limit_id) DO UPDATE \
     SET command_id = EXCLUDED.command_id, \
         grown_below = NULL",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static COUNT_HOLDERS_OVER_MAXIMUM: TypedStatement = TypedStatement::new(
    "run_limit_count_holders_over_maximum",
    "SELECT coalesce(sum(holders - $2), 0)::bigint AS holders_over \
     FROM perennial.perennial_run_limit_keys \
     WHERE run_limit_id = $1 \
       AND holders > $2",
    &[ParameterType::Int4, ParameterType::Int4],
);

static LIST_PENDING_GROWTHS: TypedStatement = TypedStatement::new(
    "run_limit_list_pending_growths",
    "SELECT run_limit_id, command_id, grown_below \
     FROM perennial.perennial_run_limit_growths \
     ORDER BY run_limit_id",
    &[],
);

/// Waits for each limit key lock that another transaction holds when the
/// script starts, one after the other, and keeps none: it gives a lock back
/// before it asks for the next one. A lock key does not name its limit, so the
/// locks of every limit count.
///
/// Each lock belongs to a subtransaction, and the error that ends it gives the
/// lock back. A session lock (`pg_advisory_lock`) is wrong here: when the wait
/// ends with a timeout or a cancel at the moment of the grant, PostgreSQL keeps
/// the lock, and a rollback releases locks of the transaction only. The session
/// would then hold the key for the next unit of work on it.
///
/// `1213354828` is [`LOCK_NS_LIMIT_KEY`]: a `DO` block takes no parameter.
static WAIT_FOR_HELD_KEY_LOCKS: SqlScript = SqlScript::new(
    "run_limit_wait_for_held_key_locks",
    "DO $wait$ \
     DECLARE \
         v_held integer[] := ARRAY( \
             SELECT DISTINCT \
                 (l.objid::bigint \
                  - CASE WHEN l.objid::bigint > 2147483647 THEN 4294967296 ELSE 0 END \
                 )::integer \
             FROM pg_catalog.pg_locks l \
             WHERE l.locktype = 'advisory' \
               AND l.database = ( \
                   SELECT d.oid FROM pg_catalog.pg_database d \
                   WHERE d.datname = pg_catalog.current_database() \
               ) \
               AND l.classid::bigint = 1213354828 \
               AND l.objsubid = 2 \
               AND l.granted \
               AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid() \
         ); \
         v_lock_key integer; \
     BEGIN \
         FOREACH v_lock_key IN ARRAY v_held LOOP \
             BEGIN \
                 PERFORM pg_catalog.pg_advisory_xact_lock(1213354828, v_lock_key); \
                 RAISE EXCEPTION 'the lock is given back' USING ERRCODE = 'HZ001'; \
             EXCEPTION WHEN SQLSTATE 'HZ001' THEN \
                 NULL; \
             END; \
         END LOOP; \
     END $wait$",
);

/// The next keys of a limit whose oldest waiters can take a new place, after
/// the key `$2` (NULL: from the first key). The lower bound is one comparison
/// with the key digest, so the primary key of the table serves it in every plan,
/// and a sweep reads each key once, however many batches it takes.
static SCAN_GROWTH_KEYS: TypedStatement = TypedStatement::new(
    "run_limit_scan_growth_keys",
    "SELECT k.key_digest, \
            perennial.perennial_run_limit_lock_key($1, k.key_digest) AS lock_key \
     FROM perennial.perennial_run_limit_keys k \
     WHERE k.run_limit_id = $1 \
       AND k.key_digest >= coalesce($2, '00000000-0000-0000-0000-000000000000'::uuid) \
       AND k.key_digest IS DISTINCT FROM $2 \
       AND k.waiters > 0 \
       AND k.places < ( \
           SELECT l.max_open FROM perennial.perennial_run_limits l WHERE l.run_limit_id = $1 \
       ) \
     ORDER BY k.key_digest \
     LIMIT $3",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Int8,
    ],
);

/// Gives the free places of each key to its oldest waiters: one row for each
/// key. The caller holds the lock of each key.
static GROW_KEYS: TypedStatement = TypedStatement::new(
    "run_limit_grow_keys",
    "SELECT perennial.perennial_run_limit_grow_key($1, k.key_digest) AS promoted \
     FROM unnest($2::uuid[]) AS k(key_digest)",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static ADVANCE_GROWTH_CURSOR: TypedStatement = TypedStatement::new(
    "run_limit_advance_growth_cursor",
    "UPDATE perennial.perennial_run_limit_growths \
     SET grown_below = $4 \
     WHERE run_limit_id = $1 \
       AND command_id = $2 \
       AND grown_below IS NOT DISTINCT FROM $3",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Uuid,
    ],
);

static DELETE_COMPLETED_GROWTH: TypedStatement = TypedStatement::new(
    "run_limit_delete_completed_growth",
    "DELETE FROM perennial.perennial_run_limit_growths \
     WHERE run_limit_id = $1 \
       AND command_id = $2 \
       AND grown_below IS NOT DISTINCT FROM $3",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
    ],
);

static SCAN_IDLE_LIMIT_KEYS: TypedStatement = TypedStatement::new(
    "run_limit_scan_idle_keys",
    "SELECT run_limit_id, key_digest, \
            perennial.perennial_run_limit_lock_key(run_limit_id, key_digest) AS lock_key \
     FROM perennial.perennial_run_limit_keys \
     WHERE idle_from IS NOT NULL \
       AND idle_from <= perennial.perennial_now() \
     ORDER BY idle_from, run_limit_id, key_digest \
     LIMIT $1",
    &[ParameterType::Int4],
);

static RECHECK_IDLE_LIMIT_KEY: TypedStatement = TypedStatement::new(
    "run_limit_recheck_idle_key",
    "SELECT k.run_limit_id, k.key_digest \
     FROM perennial.perennial_run_limit_keys k \
     JOIN unnest($1::int4[], $2::uuid[]) AS c(run_limit_id, key_digest) \
       ON k.run_limit_id = c.run_limit_id AND k.key_digest = c.key_digest \
     WHERE k.holders = 0 \
       AND k.waiters = 0 \
       AND k.idle_from IS NOT NULL \
       AND k.idle_from <= perennial.perennial_now() \
     ORDER BY k.run_limit_id ASC, k.key_digest ASC \
     FOR UPDATE OF k",
    &[ParameterType::Int4Array, ParameterType::UuidArray],
);

static DELETE_IDLE_KEY_PLACES: TypedStatement = TypedStatement::new(
    "run_limit_delete_idle_key_places",
    "DELETE FROM perennial.perennial_run_limit_places p \
     USING unnest($1::int4[], $2::uuid[]) AS c(run_limit_id, key_digest) \
     WHERE p.run_limit_id = c.run_limit_id \
       AND p.key_digest = c.key_digest",
    &[ParameterType::Int4Array, ParameterType::UuidArray],
);

static DELETE_IDLE_KEY_ROW: TypedStatement = TypedStatement::new(
    "run_limit_delete_idle_key_row",
    "DELETE FROM perennial.perennial_run_limit_keys k \
     USING unnest($1::int4[], $2::uuid[]) AS c(run_limit_id, key_digest) \
     WHERE k.run_limit_id = c.run_limit_id \
       AND k.key_digest = c.key_digest",
    &[ParameterType::Int4Array, ParameterType::UuidArray],
);

static READ_RUN_LIMIT_FACTS: TypedStatement = TypedStatement::new(
    "run_limit_read_facts",
    "SELECT \
         l.run_limit_id, \
         l.name, \
         l.max_open, \
         l.initial_max_open, \
         l.when_full, \
         CASE WHEN l.place_reuse_after IS NULL THEN NULL \
              ELSE round(extract(epoch FROM l.place_reuse_after) * 1000000)::bigint \
         END AS place_reuse_after_micros, \
         l.place_reuse_from, \
         coalesce(sum(k.holders), 0)::bigint AS total_holders, \
         coalesce(sum(k.waiters), 0)::bigint AS total_waiters, \
         count(k.key_digest)::bigint AS active_keys \
     FROM perennial.perennial_run_limits l \
     LEFT JOIN perennial.perennial_run_limit_keys k ON k.run_limit_id = l.run_limit_id \
     WHERE l.name = $1 \
     GROUP BY l.run_limit_id, l.name, l.max_open, l.initial_max_open, l.when_full, \
              l.place_reuse_after, l.place_reuse_from",
    &[ParameterType::Text],
);

/// Counts produced by one [`run_arrival_pass`] execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArrivalPassReport {
    /// State-7 attempts admitted into state 1 (waiting) holding a place.
    pub admitted_waiting: usize,
    /// State-7 attempts moved to state 6 (queued in the WAIT limit's line).
    pub queued_waiter: usize,
    /// State-7 attempts of a full REFUSE limit ended cancelled (`ended_by = 8`).
    pub refused_ended: usize,
    /// Scanned candidates that were no longer in state 7 when re-locked.
    pub skipped: usize,
}

impl ArrivalPassReport {
    /// Total state-7 entries transitioned by this pass.
    pub const fn total_arrived(&self) -> usize {
        self.admitted_waiting + self.queued_waiter + self.refused_ended
    }
}

/// Request payload for [`set_max_open`] (operator command kind 19).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetMaxOpenRequest {
    pub command_id: Uuid,
    pub limit_name: String,
    pub new_max_open: i32,
    pub operator_reason: String,
}

/// Outcome returned by [`set_max_open`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetMaxOpenOutcome {
    /// `max_open` was updated and recorded in `perennial_operator_commands`.
    Applied {
        run_limit_id: i32,
        old_max_open: i32,
        new_max_open: i32,
        holders_over_new_maximum: i64,
    },
    /// Live `max_open` already equalled `new_max_open`; no command row was written.
    AlreadyInTargetState { run_limit_id: i32, max_open: i32 },
    /// Repeat of an already-applied `command_id`.
    AlreadyApplied {
        run_limit_id: i32,
        applied_at: DateTime<Utc>,
        old_max_open: i32,
        new_max_open: i32,
        current_max_open: i32,
    },
}

/// Error returned by [`set_max_open`].
#[derive(Debug, thiserror::Error)]
pub enum RunLimitError {
    #[error("run limit max_open {max_open} is outside 1..={RUN_LIMIT_MAXIMUM}")]
    MaxOpenOutOfRange { max_open: i32 },
    #[error("run limit name {limit_name:?} must be 1..={DEFINITION_NAME_MAX_BYTES} UTF-8 bytes")]
    InvalidLimitName { limit_name: String },
    #[error(
        "operator reason of {actual_bytes} UTF-8 bytes is outside 1..={OPERATOR_REASON_MAXIMUM}"
    )]
    InvalidOperatorReason { actual_bytes: usize },
    #[error("command_id {command_id} must be a valid RFC 9562 UUIDv7")]
    InvalidCommandId { command_id: Uuid },
    #[error("run limit {limit_name:?} is not registered")]
    NotRegistered { limit_name: String },
    #[error(
        "operator command {command_id} cannot be verified because records before {deleted_below} \
         were removed by retention"
    )]
    RequestRecordLostToRetention {
        command_id: Uuid,
        deleted_below: DateTime<Utc>,
    },
    #[error(
        "operator command_id {command_id} was already used for command kind {stored_kind} \
         (subject {stored_subject:?})"
    )]
    CommandIdReused {
        command_id: Uuid,
        stored_kind: i16,
        stored_subject: Option<i32>,
    },
    #[error("commit reply for `{statement}` was lost; repeat with the same command_id: {source}")]
    OutcomeUnknown {
        statement: &'static str,
        source: StatementFailure,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

/// Counts produced by one [`run_grow_pass`] execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GrowPassReport {
    pub limits_scanned: usize,
    pub keys_grown: usize,
    pub waiters_promoted: usize,
    pub growths_completed: usize,
}

/// Live configuration and occupancy snapshot for one registered run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitFacts {
    pub run_limit_id: i32,
    pub name: String,
    pub max_open: i32,
    /// The `max_open` that the first registration of the limit wrote.
    pub initial_max_open: i32,
    pub when_full: RunLimitWhenFull,
    /// `None`: a place is free again at its holder's end.
    pub place_reuse: Option<PlaceReuse>,
    pub total_holders: i64,
    pub total_waiters: i64,
    pub active_keys: i64,
}

/// Acquires transaction-scoped limit-key advisory locks (`LOCK_NS_LIMIT_KEY`)
/// in strictly ascending second-key order.
pub(crate) async fn acquire_limit_key_locks(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    lock_keys: &[i32],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if lock_keys.is_empty() {
        return Ok(());
    }
    let sorted: Vec<i32> = lock_keys
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let ns = LOCK_NS_LIMIT_KEY;
    let bound = ACQUIRE_LIMIT_KEY_LOCKS
        .bind()
        .value(&ns)
        .value(&sorted)
        .finish();
    let _ = query_in(tx, log, &bound, deadline).await?;
    Ok(())
}

/// Reads when the first run that waits for a later arrival is due: a delayed
/// run of a run limit, for which no notice comes when it is due.
///
/// Errors: the failure of the statement, or a row that breaks its contract.
pub(crate) async fn read_next_arrival(
    pool: &CorePool,
    log: StatementLog,
) -> Result<NextDue, BrokerError> {
    let statement = &READ_NEXT_ARRIVAL;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let rows = query_on(&mut conn, log, &statement.bind().finish(), deadline).await?;
    let answered_at = Instant::now();
    let row = one_row(rows, statement)?;
    let seconds_away: Option<f64> = column(&row, statement, "next_arrival_seconds")?;
    Ok(NextDue::from_seconds_away(seconds_away, answered_at))
}

/// The answer of `perennial_run_limit_arrive_attempt_locked` and of
/// `perennial_run_limit_arrive_wake_up_locked` for one entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrivalStatus {
    Held,
    Waiting,
    /// The full REFUSE limit ended the run.
    Refused,
    /// The full REFUSE limit left the entry of a workflow run for the pass.
    RefusedLater,
    /// The entry is not in state 7 any more.
    NotArriving,
}

impl ArrivalStatus {
    /// Reads the column `status` of a row of `statement`. Errors: a status
    /// that no arrival function answers.
    fn of_row(row: &Row, statement: &TypedStatement) -> Result<Self, RowDecodeError> {
        let status: String = column(row, statement, "status")?;
        match status.as_str() {
            "HELD" => Ok(Self::Held),
            "WAITING" => Ok(Self::Waiting),
            "REFUSED" => Ok(Self::Refused),
            "REFUSED_DEFERRED" => Ok(Self::RefusedLater),
            "NOT_ARRIVING" => Ok(Self::NotArriving),
            other => Err(RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("unexpected arrival status {other:?}"),
            }),
        }
    }
}

/// Bounded background pass arriving due state-7 attempts (`arrives_at <= perennial_now()`).
///
/// Acquires all distinct `(run_limit_id, limit_key_digest)` advisory locks in
/// strictly ascending lock-key order BEFORE re-locking attempt entries `FOR UPDATE`.
pub async fn run_arrival_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i32,
) -> Result<ArrivalPassReport, BrokerError> {
    if batch_size <= 0 {
        return Ok(ArrivalPassReport::default());
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &SCAN_DUE_STATE7_BATCH, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await?;

    let scan_stmt = SCAN_DUE_STATE7_BATCH.bind().value(&batch_size).finish();
    let scanned = query_in(&mut tx, log, &scan_stmt, deadline).await?;
    if scanned.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(ArrivalPassReport::default());
    }

    let mut candidate_ids = Vec::with_capacity(scanned.len());
    let mut lock_keys = Vec::with_capacity(scanned.len());
    for row in &scanned {
        let task_run_id: Uuid = column(row, &SCAN_DUE_STATE7_BATCH, "task_run_id")?;
        let lock_key: i32 = column(row, &SCAN_DUE_STATE7_BATCH, "lock_key")?;
        candidate_ids.push(task_run_id);
        lock_keys.push(lock_key);
    }

    acquire_limit_key_locks(&mut tx, log, &lock_keys, deadline).await?;

    let arrive = ARRIVE_DUE_ATTEMPTS.bind().value(&candidate_ids).finish();
    let arrived = query_in(&mut tx, log, &arrive, deadline).await?;
    let mut report = ArrivalPassReport {
        skipped: candidate_ids.len().saturating_sub(arrived.len()),
        ..ArrivalPassReport::default()
    };
    for row in &arrived {
        match ArrivalStatus::of_row(row, &ARRIVE_DUE_ATTEMPTS)? {
            ArrivalStatus::Held => report.admitted_waiting += 1,
            ArrivalStatus::Waiting => report.queued_waiter += 1,
            ArrivalStatus::Refused => report.refused_ended += 1,
            ArrivalStatus::RefusedLater | ArrivalStatus::NotArriving => report.skipped += 1,
        }
    }

    tx.commit(deadline).await?;
    Ok(report)
}

/// The runs whose arrival in this transaction answered that they wait for a
/// place, and whose entries the transaction wrote since.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ArrivedWaiting {
    TaskRuns(Vec<Uuid>),
    WorkflowRuns(Vec<Uuid>),
}

/// Moves the entry of each run of `arrived` that holds a place by now from the
/// wait line to waiting, and owes the notice of its route. Gives how many
/// moved.
///
/// Every arrival and every place move of a key first gives the places of a
/// raised `max_open` to its oldest waiters. Such a waiter can be a run of the
/// same transaction that arrived earlier and has no entry yet, so there is no
/// entry to move at that time. The transaction holds the limit key locks since
/// the arrivals: from this statement on, a place finds the entry of its run.
pub(crate) async fn move_promoted_entries_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    arrived: &ArrivedWaiting,
    deadline: WorkDeadline,
) -> Result<usize, BrokerError> {
    let (statement, runs) = match arrived {
        ArrivedWaiting::TaskRuns(runs) => (&MOVE_PROMOTED_ATTEMPTS, runs),
        ArrivedWaiting::WorkflowRuns(runs) => (&MOVE_PROMOTED_WAKE_UPS, runs),
    };
    if runs.is_empty() {
        return Ok(0);
    }
    let owed = query_in(tx, log, &statement.bind().value(runs).finish(), deadline).await?;
    Ok(owed.len())
}

/// Bounded background pass arriving due state-7 workflow wake-up entries
/// (`arrives_at <= perennial_now()`).
///
/// Processes each scanned candidate in strict lock order:
/// `perennial_workflow_runs` leaf row `FOR UPDATE` -> `LOCK_NS_WORKFLOW_RUN`
/// (`1213354823`) -> `LOCK_NS_LIMIT_KEY` (`1213354828`) ->
/// `perennial_run_limit_arrive_wake_up_locked(workflow_run_id, true)`, allowing
/// full `REFUSE` limits to end delayed/caller-transaction runs cleanly without
/// lock-order inversion.
pub async fn run_workflow_arrival_pass(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i32,
) -> Result<ArrivalPassReport, BrokerError> {
    if batch_size <= 0 {
        return Ok(ArrivalPassReport::default());
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &SCAN_DUE_STATE7_WAKE_UP_BATCH, deadline).await?;

    let scanned = query_on(
        &mut conn,
        log,
        &SCAN_DUE_STATE7_WAKE_UP_BATCH
            .bind()
            .value(&batch_size)
            .finish(),
        deadline,
    )
    .await?;
    if scanned.is_empty() {
        return Ok(ArrivalPassReport::default());
    }

    let mut report = ArrivalPassReport::default();
    let mut failed = FailedRows::default();
    for row in &scanned {
        let Some(run) = ArrivingRun::of_row(row)? else {
            report.skipped += 1;
            continue;
        };
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await?;
        tx.watch_spans(
            run.location.workflow_run_id,
            run.location.retention_class_id,
        );
        match arrive_workflow_run_in(&mut tx, log, &run, deadline).await {
            Ok(None) => {
                roll_back(tx, deadline).await?;
                report.skipped += 1;
            }
            Ok(Some(status)) => {
                tx.commit(deadline).await?;
                match status {
                    ArrivalStatus::Held => report.admitted_waiting += 1,
                    ArrivalStatus::Waiting => report.queued_waiter += 1,
                    ArrivalStatus::Refused => report.refused_ended += 1,
                    ArrivalStatus::RefusedLater | ArrivalStatus::NotArriving => {
                        report.skipped += 1;
                    }
                }
            }
            Err(failure) => {
                // The failure is the answer; a refused rollback discards the connection.
                let _rolled_back = roll_back(tx, deadline).await;
                failed.record(
                    "arrival pass of delayed runs",
                    run.location.workflow_run_id,
                    failure,
                )?;
            }
        }
    }
    failed.finish(report)
}

/// One scanned wake-up entry that is due to arrive at its run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ArrivingRun {
    location: WorkflowRunLocation,
    /// The second keys of the workflow run lock and of the limit key lock.
    run_lock_key: i32,
    limit_lock_key: i32,
    run_leaf: String,
}

impl ArrivingRun {
    /// `None`: the run has no leaf.
    fn of_row(row: &Row) -> Result<Option<Self>, RowDecodeError> {
        let statement = &SCAN_DUE_STATE7_WAKE_UP_BATCH;
        let run_leaf: Option<String> = column(row, statement, "run_leaf")?;
        let Some(run_leaf) = run_leaf else {
            return Ok(None);
        };
        Ok(Some(Self {
            location: WorkflowRunLocation {
                workflow_run_id: column(row, statement, "workflow_run_id")?,
                retention_class_id: column(row, statement, "retention_class_id")?,
            },
            run_lock_key: column(row, statement, "wf_lock_key")?,
            limit_lock_key: column(row, statement, "limit_lock_key")?,
            run_leaf,
        }))
    }
}

/// Arrives the due entry of `run` at its run limit in `tx`, and starts the run
/// hooks of a run that its full REFUSE limit ended. It does not commit.
/// `None`: the run row is gone, and nothing was written.
///
/// Locks: the run row, lock X(R), then the limit keys of the run and of its
/// run hook targets in ascending second key, then the entry.
///
/// Errors: a statement failed, or a hook start broke a rule of the stored
/// model. The caller rolls back.
async fn arrive_workflow_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &ArrivingRun,
    deadline: WorkDeadline,
) -> Result<Option<ArrivalStatus>, BrokerError> {
    let WorkflowRunLocation {
        workflow_run_id,
        retention_class_id,
    } = run.location;
    let lock_run_sql = format!(
        "SELECT 1 FROM perennial.{} WHERE id = $1 AND retention_class_id = $2 FOR UPDATE",
        run.run_leaf
    );
    let locked = query_unnamed_in(
        tx,
        log,
        "run_limit_lock_workflow_run_leaf",
        &lock_run_sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&workflow_run_id, &retention_class_id],
        deadline,
    )
    .await?;
    if locked.is_empty() {
        return Ok(None);
    }
    let run_lock = ACQUIRE_SINGLE_ADVISORY_LOCK
        .bind()
        .value(&LOCK_NS_WORKFLOW_RUN)
        .value(&run.run_lock_key)
        .finish();
    let _locked_rows = query_in(tx, log, &run_lock, deadline).await?;
    let Some(hook_plan) = read_run_hook_plan_in(tx, log, run.location, deadline).await? else {
        return Ok(None);
    };
    let hook_pairs = hook_plan.limit_keys();
    if hook_pairs.is_empty() {
        let limit_lock = ACQUIRE_SINGLE_ADVISORY_LOCK
            .bind()
            .value(&LOCK_NS_LIMIT_KEY)
            .value(&run.limit_lock_key)
            .finish();
        let _locked_rows = query_in(tx, log, &limit_lock, deadline).await?;
    } else {
        lock_run_and_hook_limit_keys_in(tx, log, run.limit_lock_key, &hook_pairs, deadline).await?;
    }
    // The route pairs of the run hooks, before the arrival locks the wake-up entry and a
    // refusal's end moves the key row that a send can wait for.
    insert_route_pairs_in(tx, log, &hook_plan.route_pairs(), deadline).await?;
    let arrive = ARRIVE_WAKE_UP_LOCKED
        .bind()
        .value(&workflow_run_id)
        .finish();
    let answer = one_row(
        query_in(tx, log, &arrive, deadline).await?,
        &ARRIVE_WAKE_UP_LOCKED,
    )?;
    let status = ArrivalStatus::of_row(&answer, &ARRIVE_WAKE_UP_LOCKED)?;
    match status {
        ArrivalStatus::Refused => {
            let _started = start_run_hooks_of_ended_run_in(tx, log, &hook_plan, deadline).await?;
        }
        ArrivalStatus::Held
        | ArrivalStatus::Waiting
        | ArrivalStatus::RefusedLater
        | ArrivalStatus::NotArriving => {}
    }
    Ok(Some(status))
}

fn encode_max_open_detail(old_max: i32, new_max: i32) -> Vec<u8> {
    let mut detail = Vec::with_capacity(8);
    detail.extend_from_slice(&old_max.to_be_bytes());
    detail.extend_from_slice(&new_max.to_be_bytes());
    detail
}

/// The `(old, new)` maximum that an applied `set_max_open` command recorded
/// in its answer detail. Pure.
///
/// The apply path always writes the 8-byte detail with the command, so a
/// missing or short detail is a corrupt record and the result of the first
/// call stays unknown; no live value stands in for it.
///
/// Errors: [`RowDecodeError::Shape`] for an absent detail or one that is not
/// 8 bytes, with the name `statement` of the read that gave it.
pub(crate) fn decode_max_open_detail(
    statement: &'static str,
    bytes: Option<&[u8]>,
) -> Result<(i32, i32), RowDecodeError> {
    let shape = |reason: String| RowDecodeError::Shape { statement, reason };
    let raw = bytes.ok_or_else(|| shape("the applied command has no answer detail".to_owned()))?;
    let [o0, o1, o2, o3, n0, n1, n2, n3] = *raw else {
        return Err(shape(format!(
            "the answer detail of the applied command holds {} bytes, not 8",
            raw.len()
        )));
    };
    Ok((
        i32::from_be_bytes([o0, o1, o2, o3]),
        i32::from_be_bytes([n0, n1, n2, n3]),
    ))
}

/// Applies or repeats operator command `set_max_open` (kind 19) for a
/// registered run limit in one synchronous transaction.
pub async fn set_max_open(
    pool: &CorePool,
    log: StatementLog,
    request: &SetMaxOpenRequest,
) -> Result<SetMaxOpenOutcome, RunLimitError> {
    if request.limit_name.is_empty() || request.limit_name.len() > DEFINITION_NAME_MAX_BYTES {
        return Err(RunLimitError::InvalidLimitName {
            limit_name: request.limit_name.clone(),
        });
    }
    let max_allowed = i32::try_from(RUN_LIMIT_MAXIMUM).unwrap_or(10_000);
    if !(1..=max_allowed).contains(&request.new_max_open) {
        return Err(RunLimitError::MaxOpenOutOfRange {
            max_open: request.new_max_open,
        });
    }
    if request.operator_reason.is_empty() || request.operator_reason.len() > OPERATOR_REASON_MAXIMUM
    {
        return Err(RunLimitError::InvalidOperatorReason {
            actual_bytes: request.operator_reason.len(),
        });
    }
    if !is_client_uuid7(request.command_id) {
        return Err(RunLimitError::InvalidCommandId {
            command_id: request.command_id,
        });
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_RUN_LIMIT_BY_NAME, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let lock_stmt = LOCK_RUN_LIMIT_BY_NAME
        .bind()
        .value(&request.limit_name)
        .finish();
    let limit_rows = query_in(&mut tx, log, &lock_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(limit_row) = limit_rows.first() else {
        roll_back(tx, deadline).await?;
        return Err(RunLimitError::NotRegistered {
            limit_name: request.limit_name.clone(),
        });
    };
    let run_limit_id: i32 =
        column(limit_row, &LOCK_RUN_LIMIT_BY_NAME, "run_limit_id").map_err(BrokerError::from)?;
    let old_max_open: i32 =
        column(limit_row, &LOCK_RUN_LIMIT_BY_NAME, "max_open").map_err(BrokerError::from)?;

    let probe_stmt = PROBE_SET_MAX_OPEN_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&MAX_CLIENT_CLOCK_SKEW_SECS)
        .finish();
    let probe_rows = query_in(&mut tx, log, &probe_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let probe_row = one_row(probe_rows, &PROBE_SET_MAX_OPEN_COMMAND).map_err(BrokerError::from)?;

    let found_command_id: Option<Uuid> =
        column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "command_id").map_err(BrokerError::from)?;
    if found_command_id.is_some() {
        let stored_kind: i16 =
            column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "kind").map_err(BrokerError::from)?;
        let stored_subject: Option<i32> =
            column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "subject_number")
                .map_err(BrokerError::from)?;
        if stored_kind != OPERATOR_COMMAND_SET_MAX_OPEN || stored_subject != Some(run_limit_id) {
            roll_back(tx, deadline).await?;
            return Err(RunLimitError::CommandIdReused {
                command_id: request.command_id,
                stored_kind,
                stored_subject,
            });
        }
        let applied_at: DateTime<Utc> =
            column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "applied_at")
                .map_err(BrokerError::from)?;
        let answer_detail: Option<Vec<u8>> =
            column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "answer_detail")
                .map_err(BrokerError::from)?;
        let (recorded_old, recorded_new) =
            decode_max_open_detail(PROBE_SET_MAX_OPEN_COMMAND.name(), answer_detail.as_deref())
                .map_err(BrokerError::RowDecode)?;

        let _ = query_in(
            &mut tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        commit_or_outcome_unknown(tx, deadline).await?;
        return Ok(SetMaxOpenOutcome::AlreadyApplied {
            run_limit_id,
            applied_at,
            old_max_open: recorded_old,
            new_max_open: recorded_new,
            current_max_open: old_max_open,
        });
    }

    let lost_to_retention: bool =
        column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "lost_to_retention")
            .map_err(BrokerError::from)?;
    let deleted_below: Option<DateTime<Utc>> =
        column(&probe_row, &PROBE_SET_MAX_OPEN_COMMAND, "deleted_below")
            .map_err(BrokerError::from)?;
    if lost_to_retention {
        roll_back(tx, deadline).await?;
        return Err(RunLimitError::RequestRecordLostToRetention {
            command_id: request.command_id,
            deleted_below: required_column(
                PROBE_SET_MAX_OPEN_COMMAND.name(),
                "deleted_below",
                deleted_below,
            )
            .map_err(BrokerError::RowDecode)?,
        });
    }

    if old_max_open == request.new_max_open {
        let _ = query_in(
            &mut tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        commit_or_outcome_unknown(tx, deadline).await?;
        return Ok(SetMaxOpenOutcome::AlreadyInTargetState {
            run_limit_id,
            max_open: old_max_open,
        });
    }

    let upd_stmt = UPDATE_RUN_LIMIT_MAX_OPEN
        .bind()
        .value(&request.new_max_open)
        .value(&run_limit_id)
        .finish();
    let _ = execute_in(&mut tx, log, &upd_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;

    let detail = encode_max_open_detail(old_max_open, request.new_max_open);
    let ins_cmd = INSERT_SET_MAX_OPEN_COMMAND
        .bind()
        .value(&request.command_id)
        .value(&run_limit_id)
        .value(&detail)
        .value(&request.operator_reason)
        .finish();
    let _ = execute_in(&mut tx, log, &ins_cmd, deadline)
        .await
        .map_err(BrokerError::from)?;

    if request.new_max_open > old_max_open {
        let growth_stmt = UPSERT_RUN_LIMIT_GROWTH
            .bind()
            .value(&run_limit_id)
            .value(&request.command_id)
            .finish();
        let _ = execute_in(&mut tx, log, &growth_stmt, deadline)
            .await
            .map_err(BrokerError::from)?;
    }

    let count_stmt = COUNT_HOLDERS_OVER_MAXIMUM
        .bind()
        .value(&run_limit_id)
        .value(&request.new_max_open)
        .finish();
    let count_rows = query_in(&mut tx, log, &count_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;
    let count_row = one_row(count_rows, &COUNT_HOLDERS_OVER_MAXIMUM).map_err(BrokerError::from)?;
    let holders_over_new_maximum: i64 =
        column(&count_row, &COUNT_HOLDERS_OVER_MAXIMUM, "holders_over")
            .map_err(BrokerError::from)?;

    commit_or_outcome_unknown(tx, deadline).await?;
    Ok(SetMaxOpenOutcome::Applied {
        run_limit_id,
        old_max_open,
        new_max_open: request.new_max_open,
        holders_over_new_maximum,
    })
}

async fn commit_or_outcome_unknown(
    tx: Transaction<'_>,
    deadline: WorkDeadline,
) -> Result<(), RunLimitError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(RunLimitError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(RunLimitError::Broker(failure.into())),
        },
    }
}

/// The longest wait for one held limit key lock at the start of a sweep.
/// Engine tuning: a longer wait holds the recovery turn longer beside a long
/// caller transaction, a shorter one leaves more raises for the next turn. No
/// waiter depends on it: the growth row stays until a pass met no open arrival.
const OPEN_ARRIVAL_WAIT: Duration = Duration::from_secs(1);

/// Whether the arrivals that were open when a sweep started have ended.
///
/// A raise takes no limit key lock, so an arrival that read the old maximum may
/// commit its waiter after the raise, and until then no scan sees that waiter.
/// Such an arrival holds its key lock from before that read to its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenArrivals {
    Ended,
    /// One of them held its key lock longer than [`OPEN_ARRIVAL_WAIT`].
    StillOpen,
}

/// One raise whose limit still has keys to grow.
#[derive(Debug, Clone, Copy)]
struct PendingGrowth {
    run_limit_id: i32,
    command_id: Uuid,
    /// The sweep has grown every key up to this one; `None`: it starts.
    grown_below: Option<Uuid>,
}

/// Whether the growth row keeps the cursor of a sweep.
#[derive(Debug, Clone, Copy)]
enum SweepCursor {
    /// The row keeps it: the next pass goes on from it.
    KeptInRow,
    /// Only this pass knows it: an arrival that is still open may commit a
    /// waiter below it, so the next pass starts the sweep again.
    OfThisPass,
}

impl SweepCursor {
    /// The cursor of `growth` in a pass that met `arrivals`. A row that has a
    /// cursor got it from a pass that met [`OpenArrivals::Ended`], so no
    /// arrival can commit a waiter below it. Pure.
    fn of(growth: &PendingGrowth, arrivals: OpenArrivals) -> Self {
        match (growth.grown_below, arrivals) {
            (None, OpenArrivals::StillOpen) => Self::OfThisPass,
            (None, OpenArrivals::Ended)
            | (Some(_), OpenArrivals::Ended | OpenArrivals::StillOpen) => Self::KeptInRow,
        }
    }
}

/// The sweep of one raise in a pass.
#[derive(Debug, Clone, Copy)]
struct GrowthSweep {
    growth: PendingGrowth,
    cursor: SweepCursor,
}

/// How far a batch of keys brought the sweep of its limit.
#[derive(Debug, Clone, Copy)]
enum SweepReach {
    EveryKey,
    KeysUpTo(Uuid),
}

/// What became of the record of a batch in the growth row.
#[derive(Debug, Clone, Copy)]
enum SweepRecord {
    /// The row has the new cursor, or it is gone after the last key.
    Written,
    /// Nothing was written: the cursor is [`SweepCursor::OfThisPass`].
    NotKept,
    /// Nothing was written: another worker or a newer raise wrote the row since
    /// this pass read it.
    Overtaken,
}

/// What a batch left of its sweep for this pass.
#[derive(Debug, Clone, Copy)]
enum SweepRest {
    /// Keys are left, after the new cursor.
    GoesOn(GrowthSweep),
    /// No key is left for this pass: the batch reached the last key, another
    /// worker goes on with the sweep, or a newer raise starts it again in the
    /// next pass.
    Ended,
}

/// Gives the new places of each raised limit to its oldest waiters, in rounds:
/// a round grows at most `grow_batch` (default [`DEFAULT_GROW_BATCH`]) waiting
/// keys of each limit in `perennial_run_limit_growths`, the keys of each limit in
/// a synchronous transaction of their own.
///
/// One more round starts while a limit has keys left and half of the time of the
/// pass is left: it ends before the deadline when it takes no longer than all
/// the rounds before it. The next pass goes on with the keys that are left.
///
/// A batch moves `grown_below` to its last key; the batch that finds fewer than
/// `grow_batch` keys deletes the growth row. A sweep starts when the arrivals
/// that may have read the old maximum have ended; while one of them is open, the
/// pass grows the keys that it sees and leaves the growth row as it is, so the
/// next pass starts the sweep again.
///
/// Errors: [`BrokerError`] of the statement that failed. The batches before it
/// stay committed, and the next pass grows the keys that are left.
pub async fn run_grow_pass(
    pool: &CorePool,
    log: StatementLog,
    grow_batch: usize,
) -> Result<GrowPassReport, BrokerError> {
    if grow_batch == 0 {
        return Ok(GrowPassReport::default());
    }
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &LIST_PENDING_GROWTHS, deadline).await?;
    let mut sweeps = read_sweeps(&mut conn, log, deadline).await?;
    let mut report = GrowPassReport {
        limits_scanned: sweeps.len(),
        ..GrowPassReport::default()
    };
    loop {
        let mut unfinished = Vec::with_capacity(sweeps.len());
        for sweep in sweeps {
            match grow_one_batch(&mut conn, log, sweep, grow_batch, &mut report, deadline).await? {
                SweepRest::GoesOn(rest) => unfinished.push(rest),
                SweepRest::Ended => {}
            }
        }
        if unfinished.is_empty() || !deadline.half_is_left() {
            return Ok(report);
        }
        sweeps = unfinished;
    }
}

/// The sweep of each raise that has keys to grow, after the wait for the open
/// arrivals when a sweep starts.
async fn read_sweeps(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Vec<GrowthSweep>, BrokerError> {
    let pending = read_pending_growths(conn, log, deadline).await?;
    let arrivals = match pending.iter().any(|growth| growth.grown_below.is_none()) {
        true => wait_for_open_arrivals(conn, log, deadline).await?,
        false => OpenArrivals::Ended,
    };
    Ok(pending
        .into_iter()
        .map(|growth| GrowthSweep {
            growth,
            cursor: SweepCursor::of(&growth, arrivals),
        })
        .collect())
}

async fn read_pending_growths(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Vec<PendingGrowth>, BrokerError> {
    let list = LIST_PENDING_GROWTHS.bind().finish();
    let rows = query_on(conn, log, &list, deadline).await?;
    rows.iter()
        .map(|row| -> Result<PendingGrowth, BrokerError> {
            Ok(PendingGrowth {
                run_limit_id: column(row, &LIST_PENDING_GROWTHS, "run_limit_id")?,
                command_id: column(row, &LIST_PENDING_GROWTHS, "command_id")?,
                grown_below: column(row, &LIST_PENDING_GROWTHS, "grown_below")?,
            })
        })
        .collect()
}

/// Waits until each limit key lock that is held now was given up once, at most
/// [`OPEN_ARRIVAL_WAIT`] for each. Holds no lock at its end.
async fn wait_for_open_arrivals(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<OpenArrivals, BrokerError> {
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let longest = postgres_millis_setting(OPEN_ARRIVAL_WAIT);
    let bound = crate::broker::migrations::SET_LOCAL_LOCK_TIMEOUT
        .bind()
        .value(&longest)
        .finish();
    let _set = query_in(&mut tx, log, &bound, deadline).await?;
    log.log_script(&WAIT_FOR_HELD_KEY_LOCKS);
    match tx
        .run_script(&WAIT_FOR_HELD_KEY_LOCKS, deadline)
        .await
        .map_err(BrokerError::from)
    {
        Ok(()) => {
            tx.commit(deadline).await?;
            Ok(OpenArrivals::Ended)
        }
        Err(error) if error.is_lock_not_available() => {
            roll_back(tx, deadline).await?;
            Ok(OpenArrivals::StillOpen)
        }
        Err(error) => Err(error),
    }
}

/// Grows the next `grow_batch` keys of `sweep` in one transaction, and counts
/// them in `report`.
async fn grow_one_batch(
    conn: &mut crate::db::PooledConnection,
    log: StatementLog,
    sweep: GrowthSweep,
    grow_batch: usize,
    report: &mut GrowPassReport,
    deadline: WorkDeadline,
) -> Result<SweepRest, BrokerError> {
    let GrowthSweep { growth, cursor } = sweep;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    let reach = grow_next_keys_in(&mut tx, log, &growth, grow_batch, report, deadline).await?;
    let record = match cursor {
        SweepCursor::KeptInRow => record_sweep_in(&mut tx, log, &growth, reach, deadline).await?,
        SweepCursor::OfThisPass => SweepRecord::NotKept,
    };
    tx.commit(deadline).await?;
    Ok(match (reach, record) {
        (SweepReach::KeysUpTo(last), SweepRecord::Written | SweepRecord::NotKept) => {
            SweepRest::GoesOn(GrowthSweep {
                growth: PendingGrowth {
                    grown_below: Some(last),
                    ..growth
                },
                cursor,
            })
        }
        (SweepReach::EveryKey, SweepRecord::Written) => {
            report.growths_completed += 1;
            SweepRest::Ended
        }
        (SweepReach::EveryKey, SweepRecord::NotKept)
        | (SweepReach::EveryKey | SweepReach::KeysUpTo(_), SweepRecord::Overtaken) => {
            SweepRest::Ended
        }
    })
}

/// Grows the next `grow_batch` keys of the limit of `growth` that have waiters
/// beside free places, under their key locks, and counts them in `report`. The
/// caller commits.
async fn grow_next_keys_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    growth: &PendingGrowth,
    grow_batch: usize,
    report: &mut GrowPassReport,
    deadline: WorkDeadline,
) -> Result<SweepReach, BrokerError> {
    let batch_limit = i64::try_from(grow_batch).unwrap_or(i64::MAX);
    let scan_stmt = SCAN_GROWTH_KEYS
        .bind()
        .value(&growth.run_limit_id)
        .value(&growth.grown_below)
        .value(&batch_limit)
        .finish();
    let key_rows = query_in(tx, log, &scan_stmt, deadline).await?;

    let mut digests: Vec<Uuid> = Vec::with_capacity(key_rows.len());
    let mut lock_keys: Vec<i32> = Vec::with_capacity(key_rows.len());
    for row in &key_rows {
        digests.push(column(row, &SCAN_GROWTH_KEYS, "key_digest")?);
        lock_keys.push(column(row, &SCAN_GROWTH_KEYS, "lock_key")?);
    }
    acquire_limit_key_locks(tx, log, &lock_keys, deadline).await?;

    let grow_stmt = GROW_KEYS
        .bind()
        .value(&growth.run_limit_id)
        .value(&digests)
        .finish();
    let grown_rows = query_in(tx, log, &grow_stmt, deadline).await?;
    for row in &grown_rows {
        let promoted: i32 = column(row, &GROW_KEYS, "promoted")?;
        let promoted: usize = count_column(GROW_KEYS.name(), "promoted", promoted)?;
        report.keys_grown += 1;
        report.waiters_promoted += promoted;
    }

    Ok(match digests.last() {
        Some(last) if digests.len() >= grow_batch => SweepReach::KeysUpTo(*last),
        Some(_) | None => SweepReach::EveryKey,
    })
}

/// Records how far the sweep of `growth` came: moves its cursor, or deletes its
/// row after the last key. A row that another worker or a newer raise wrote
/// meanwhile stays as it is.
async fn record_sweep_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    growth: &PendingGrowth,
    reach: SweepReach,
    deadline: WorkDeadline,
) -> Result<SweepRecord, BrokerError> {
    let rows_written = match reach {
        SweepReach::EveryKey => {
            let del_stmt = DELETE_COMPLETED_GROWTH
                .bind()
                .value(&growth.run_limit_id)
                .value(&growth.command_id)
                .value(&growth.grown_below)
                .finish();
            execute_in(tx, log, &del_stmt, deadline).await?
        }
        SweepReach::KeysUpTo(last_digest) => {
            let adv_stmt = ADVANCE_GROWTH_CURSOR
                .bind()
                .value(&growth.run_limit_id)
                .value(&growth.command_id)
                .value(&growth.grown_below)
                .value(&last_digest)
                .finish();
            execute_in(tx, log, &adv_stmt, deadline).await?
        }
    };
    Ok(match rows_written {
        0 => SweepRecord::Overtaken,
        _ => SweepRecord::Written,
    })
}

/// Bounded sweep deleting idle run-limit keys (`holders = 0 AND waiters = 0 AND
/// idle_from <= perennial_now()`) and their free place rows under their advisory
/// key locks acquired in strictly ascending order.
pub async fn sweep_idle_limit_keys(
    pool: &CorePool,
    log: StatementLog,
    batch_size: i32,
) -> Result<usize, BrokerError> {
    if batch_size <= 0 {
        return Ok(0);
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_reserved(pool, &SCAN_IDLE_LIMIT_KEYS, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let scan_stmt = SCAN_IDLE_LIMIT_KEYS.bind().value(&batch_size).finish();
    let rows = query_in(&mut tx, log, &scan_stmt, deadline).await?;
    if rows.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(0);
    }

    let mut candidates = Vec::with_capacity(rows.len());
    let mut lock_keys = Vec::with_capacity(rows.len());
    for row in &rows {
        let run_limit_id: i32 = column(row, &SCAN_IDLE_LIMIT_KEYS, "run_limit_id")?;
        let key_digest: Uuid = column(row, &SCAN_IDLE_LIMIT_KEYS, "key_digest")?;
        let lock_key: i32 = column(row, &SCAN_IDLE_LIMIT_KEYS, "lock_key")?;
        candidates.push((run_limit_id, key_digest));
        lock_keys.push(lock_key);
    }

    acquire_limit_key_locks(&mut tx, log, &lock_keys, deadline).await?;

    // Order row mutations canonically by `(run_limit_id, key_digest)` and
    // batch recheck + place delete + key delete into 3 `unnest` statements.
    candidates.sort();
    candidates.dedup();

    let mut cand_limits = Vec::with_capacity(candidates.len());
    let mut cand_digests = Vec::with_capacity(candidates.len());
    for &(run_limit_id, key_digest) in &candidates {
        cand_limits.push(run_limit_id);
        cand_digests.push(key_digest);
    }

    let recheck_stmt = RECHECK_IDLE_LIMIT_KEY
        .bind()
        .value(&cand_limits)
        .value(&cand_digests)
        .finish();
    let still_idle_rows = query_in(&mut tx, log, &recheck_stmt, deadline).await?;
    if still_idle_rows.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(0);
    }

    let mut idle_limits = Vec::with_capacity(still_idle_rows.len());
    let mut idle_digests = Vec::with_capacity(still_idle_rows.len());
    for row in &still_idle_rows {
        idle_limits.push(column::<i32>(row, &RECHECK_IDLE_LIMIT_KEY, "run_limit_id")?);
        idle_digests.push(column::<Uuid>(row, &RECHECK_IDLE_LIMIT_KEY, "key_digest")?);
    }

    let del_places = DELETE_IDLE_KEY_PLACES
        .bind()
        .value(&idle_limits)
        .value(&idle_digests)
        .finish();
    let _ = execute_in(&mut tx, log, &del_places, deadline).await?;

    let del_keys = DELETE_IDLE_KEY_ROW
        .bind()
        .value(&idle_limits)
        .value(&idle_digests)
        .finish();
    let deleted = execute_in(&mut tx, log, &del_keys, deadline).await?;
    let swept = usize::try_from(deleted).unwrap_or(usize::MAX);

    tx.commit(deadline).await?;
    Ok(swept)
}

/// Counts the holders above `max_open` over the keys of the run limit
/// `run_limit_id`: for each key that holds more places than `max_open`, the
/// places above it. Reads only.
///
/// Errors: a failed statement or a row that does not decode.
pub(crate) async fn read_holders_over_maximum(
    pool: &CorePool,
    log: StatementLog,
    run_limit_id: i32,
    max_open: i32,
) -> Result<u64, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &COUNT_HOLDERS_OVER_MAXIMUM, deadline).await?;
    let stmt = COUNT_HOLDERS_OVER_MAXIMUM
        .bind()
        .value(&run_limit_id)
        .value(&max_open)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &COUNT_HOLDERS_OVER_MAXIMUM)?;
    let over: i64 = column(&row, &COUNT_HOLDERS_OVER_MAXIMUM, "holders_over")?;
    Ok(count_column(
        COUNT_HOLDERS_OVER_MAXIMUM.name(),
        "holders_over",
        over,
    )?)
}

/// Reads live configuration and aggregate key occupancy for a registered run limit.
pub async fn read_run_limit_facts(
    pool: &CorePool,
    log: StatementLog,
    name: &str,
) -> Result<Option<RunLimitFacts>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_RUN_LIMIT_FACTS, deadline).await?;
    let stmt = READ_RUN_LIMIT_FACTS.bind().value(&name).finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };

    let run_limit_id: i32 = column(row, &READ_RUN_LIMIT_FACTS, "run_limit_id")?;
    let limit_name: String = column(row, &READ_RUN_LIMIT_FACTS, "name")?;
    let max_open: i32 = column(row, &READ_RUN_LIMIT_FACTS, "max_open")?;
    let initial_max_open: i32 = column(row, &READ_RUN_LIMIT_FACTS, "initial_max_open")?;
    let when_full_code: i16 = column(row, &READ_RUN_LIMIT_FACTS, "when_full")?;
    let when_full = match when_full_code {
        1 => RunLimitWhenFull::Wait,
        2 => RunLimitWhenFull::Refuse,
        other => {
            return Err(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: READ_RUN_LIMIT_FACTS.name(),
                reason: format!("unknown when_full code {other}"),
            }));
        }
    };
    let reuse_micros: Option<i64> = column(row, &READ_RUN_LIMIT_FACTS, "place_reuse_after_micros")?;
    let reuse_from: Option<i16> = column(row, &READ_RUN_LIMIT_FACTS, "place_reuse_from")?;
    let place_reuse = stored_place_reuse(&READ_RUN_LIMIT_FACTS, reuse_micros, reuse_from)?;
    let total_holders: i64 = column(row, &READ_RUN_LIMIT_FACTS, "total_holders")?;
    let total_waiters: i64 = column(row, &READ_RUN_LIMIT_FACTS, "total_waiters")?;
    let active_keys: i64 = column(row, &READ_RUN_LIMIT_FACTS, "active_keys")?;

    Ok(Some(RunLimitFacts {
        run_limit_id,
        name: limit_name,
        max_open,
        initial_max_open,
        when_full,
        place_reuse,
        total_holders,
        total_waiters,
        active_keys,
    }))
}

/// The reuse delay that a row of `perennial_run_limits` holds: its length in
/// microseconds and the code of the point from which it counts. Pure.
///
/// Errors: [`BrokerError::RowDecode`] for a length that is not above 0, an
/// unknown code, or one of the two with no other.
pub(crate) fn stored_place_reuse(
    statement: &TypedStatement,
    micros: Option<i64>,
    counts_from: Option<i16>,
) -> Result<Option<PlaceReuse>, BrokerError> {
    if micros.is_none() && counts_from.is_none() {
        return Ok(None);
    }
    let length = micros
        .and_then(|micros| u64::try_from(micros).ok())
        .filter(|micros| *micros > 0);
    match (length, counts_from.and_then(PlaceReuseStart::of_stored)) {
        (Some(length), Some(counts_from)) => Ok(Some(PlaceReuse {
            delay: Duration::from_micros(length),
            counts_from,
        })),
        (Some(_) | None, Some(_) | None) => Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!(
                "a reuse delay of {micros:?} microseconds with the start code {counts_from:?}"
            ),
        })),
    }
}

static LOCK_RUN_AND_HOOK_LIMIT_KEYS: TypedStatement = TypedStatement::new(
    "run_limit_lock_run_and_hook_limit_keys",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT k FROM ( \
             SELECT $2::int4 AS k \
             UNION ALL \
             SELECT perennial.perennial_run_limit_lock_key(lim_id, key_digest) \
             FROM unnest($3::int4[], $4::uuid[]) AS u(lim_id, key_digest) \
         ) keys \
         ORDER BY 1 \
     ) s",
    &[
        ParameterType::Int4,
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

/// Takes the run's own limit key lock (by its lock key) and the limit key
/// locks of its run hook targets, in ascending second key.
async fn lock_run_and_hook_limit_keys_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_lock_key: i32,
    hook_pairs: &[(i32, Uuid)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let limit_ids: Vec<i32> = hook_pairs.iter().map(|pair| pair.0).collect();
    let digests: Vec<Uuid> = hook_pairs.iter().map(|pair| pair.1).collect();
    let bound = LOCK_RUN_AND_HOOK_LIMIT_KEYS
        .bind()
        .value(&LOCK_NS_LIMIT_KEY)
        .value(&run_lock_key)
        .value(&limit_ids)
        .value(&digests)
        .finish();
    let _locked = query_in(tx, log, &bound, deadline).await?;
    Ok(())
}

#[cfg(test)]
mod held_key_wait_tests;

#[cfg(test)]
mod detail_tests {
    use super::{decode_max_open_detail, RowDecodeError};

    /// The answer detail of an applied command holds both maxima; an absent
    /// or short detail is a corrupt record, never the live bound.
    #[test]
    fn the_answer_detail_of_an_applied_command_holds_both_maxima_and_nothing_else_reads() {
        let mut detail = 1_i32.to_be_bytes().to_vec();
        detail.extend(2_i32.to_be_bytes());
        assert_eq!(
            decode_max_open_detail("a_read", Some(&detail)).expect("8 bytes"),
            (1, 2)
        );
        for bad in [None, Some([].as_slice()), Some(&detail[..7])] {
            assert!(
                matches!(
                    decode_max_open_detail("a_read", bad),
                    Err(RowDecodeError::Shape { .. })
                ),
                "{bad:?}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Duration as ChronoDuration;

    use super::*;
    use crate::broker::enqueue_task::{
        send_task, send_task_batch, NoticeDrain, SendItemOutcome, SendLimitDisposition, SendMode,
        SendTaskError,
    };
    use crate::core::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig,
        TaskSendBatch, TaskSendDue, TaskSendItem,
    };
    use crate::core::history::identity::uuid7::mint_task_id;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    #[tokio::test]
    async fn wait_limit_fifo_promotion_and_live_facts() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        let mut sent_ids = Vec::new();
        let mut wait_seqs = Vec::new();

        for i in 0..4 {
            let mut item = TaskSendItem::new(
                "wait_whole_task",
                fx.period_14d_class,
                format!(r#"{{"i":{i}}}"#).into_bytes(),
            );
            item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
            let prep = prepare_task_send(&item, &cfg).unwrap();
            let ans = send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep,
                SendMode::Fresh,
            )
            .await
            .expect("wait_whole send succeeds");
            match ans.item {
                SendItemOutcome::Sent {
                    task_run_id, limit, ..
                } => {
                    if i < 2 {
                        assert!(matches!(limit, SendLimitDisposition::HoldsPlace { .. }));
                    } else if let SendLimitDisposition::WaitingForPlace { wait_seq, .. } = limit {
                        wait_seqs.push(wait_seq);
                    } else {
                        panic!("expected WaitingForPlace for item {i}, got {limit:?}");
                    }
                    sent_ids.push(task_run_id);
                }
                other => panic!("expected Sent, got {other:?}"),
            }
        }
        assert!(wait_seqs[0] < wait_seqs[1], "FIFO arrival_seq order");

        let facts = read_run_limit_facts(&fx.core, StatementLog::Off, "wait_whole")
            .await
            .unwrap()
            .expect("wait_whole facts");
        assert_eq!(facts.max_open, 2);
        assert_eq!(facts.when_full, RunLimitWhenFull::Wait);
        assert_eq!(facts.place_reuse, None);
        assert_eq!(facts.total_holders, 2);
        assert_eq!(facts.total_waiters, 2);
        assert_eq!(facts.active_keys, 1);

        // End holder 0 -> oldest waiter (sent_ids[2]) promoted to state 1; sent_ids[3] stays state 6.
        fx.end_task_run_completed(sent_ids[0], fx.period_14d_class)
            .await;
        let s2_state: i16 = sql::query_scalar(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(sent_ids[2])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let s3_state: i16 = sql::query_scalar(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(sent_ids[3])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(s2_state, 1, "oldest waiter promoted first");
        assert_eq!(s3_state, 6, "second waiter still queued");

        // End holder 1 -> second waiter (sent_ids[3]) promoted to state 1.
        fx.end_task_run_completed(sent_ids[1], fx.period_14d_class)
            .await;
        let s3_state_after: i16 = sql::query_scalar(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(sent_ids[3])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(s3_state_after, 1);

        // End remaining two holders -> key row cleaned up immediately (no reuse delay).
        fx.end_task_run_completed(sent_ids[2], fx.period_14d_class)
            .await;
        fx.end_task_run_completed(sent_ids[3], fx.period_14d_class)
            .await;
        let facts_end = read_run_limit_facts(&fx.core, StatementLog::Off, "wait_whole")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(facts_end.total_holders, 0);
        assert_eq!(facts_end.total_waiters, 0);
        assert_eq!(facts_end.active_keys, 0);
    }

    /// A send that declares the input-field limit `wait_per_field` (registered
    /// with the key field `tenant`) under another key field makes a key that
    /// `limits.list_runs` cannot name: it is refused, and nothing is written.
    #[tokio::test]
    async fn a_send_that_declares_another_key_field_than_the_registered_one_is_refused() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();
        let mut item = TaskSendItem::new(
            "wait_per_field_task",
            fx.period_14d_class,
            br#"{"tenant":"acme","org":"acme"}"#.to_vec(),
        );
        item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
            "wait_per_field",
            "org",
            br#""acme""#,
        ));
        let prepared = prepare_task_send(&item, &cfg).unwrap();
        let refused = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await;
        assert!(
            matches!(
                refused,
                Err(SendTaskError::RunLimitOfDefinitionDiffers { item_index: 0, .. })
            ),
            "{refused:?}"
        );
        let run_count: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(run_count, 0, "a refused send writes no run");

        item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
            "wait_per_field",
            "tenant",
            br#""acme""#,
        ));
        let prepared = prepare_task_send(&item, &cfg).unwrap();
        assert!(send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn refuse_limit_full_returns_error_and_writes_zero_rows() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        let mut item = TaskSendItem::new("refuse_whole_task", fx.period_14d_class, b"a".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
        let p1 = prepare_task_send(&item, &cfg).unwrap();
        let a1 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p1,
            SendMode::Fresh,
        )
        .await
        .expect("first refuse_whole send holds place");
        let id1 = match a1.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        let p2 = prepare_task_send(&item, &cfg).unwrap();
        let err = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p2,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SendTaskError::RunLimitFull { .. }));

        let run_count: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(run_count, 1, "refused send writes zero rows");

        fx.end_task_run_completed(id1, fx.period_14d_class).await;
        let p3 = prepare_task_send(&item, &cfg).unwrap();
        assert!(send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p3,
            SendMode::Fresh
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn place_reuse_after_enforces_due_at_wait_and_refuse_and_idle_key_sweep() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // --- WAIT limit with 60s place_reuse_after ---
        let mut wait_item =
            TaskSendItem::new("wait_reuse_task", fx.period_14d_class, b"w".to_vec());
        wait_item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_reuse"));
        let t0 = fx.db_now().await;
        let p1 = prepare_task_send(&wait_item, &cfg).unwrap();
        let a1 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p1,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let h1 = match a1.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // Advance 10s and end h1 -> place reuse_from = T0 + 60s.
        fx.advance_clock(Duration::from_secs(10)).await;
        fx.end_task_run_completed(h1, fx.period_14d_class).await;

        // Idle sweep BEFORE reuse_from must NOT delete the key!
        let swept_early = sweep_idle_limit_keys(&fx.core, StatementLog::Off, 64)
            .await
            .unwrap();
        assert_eq!(swept_early, 0);

        // Next WAIT send at T0 + 10s gets place with due_at == reuse_from (~T0 + 60s).
        let p2 = prepare_task_send(&wait_item, &cfg).unwrap();
        let a2 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &p2,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let (h2, may_run_from) = match a2.item {
            SendItemOutcome::Sent {
                task_run_id,
                due_at,
                limit: SendLimitDisposition::HoldsPlace { may_run_from, .. },
                ..
            } => {
                assert_eq!(due_at, may_run_from);
                (task_run_id, may_run_from)
            }
            other => panic!("expected HoldsPlace, got {other:?}"),
        };
        let min_expected_reuse = t0 + ChronoDuration::seconds(59);
        assert!(
            may_run_from >= min_expected_reuse,
            "expected may_run_from ({may_run_from}) >= reuse_from ({min_expected_reuse})"
        );
        let q_due: DateTime<Utc> = sql::query_scalar(
            "SELECT due_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(h2)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(q_due, may_run_from);

        // Advance past reuse_from, end h2, advance past its reuse_from, then sweep idle key!
        fx.advance_clock(Duration::from_secs(65)).await;
        fx.end_task_run_completed(h2, fx.period_14d_class).await;
        fx.advance_clock(Duration::from_secs(65)).await;
        let swept = sweep_idle_limit_keys(&fx.core, StatementLog::Off, 64)
            .await
            .unwrap();
        assert_eq!(swept, 1);

        let facts = read_run_limit_facts(&fx.core, StatementLog::Off, "wait_reuse")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(facts.active_keys, 0);
        let remaining_places: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_run_limit_places WHERE run_limit_id = $1",
        )
        .bind(fx.ids.run_limits["wait_reuse"])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(remaining_places, 0);

        // --- REFUSE limit with 60s place_reuse_after ---
        let mut ref_item =
            TaskSendItem::new("refuse_reuse_task", fx.period_14d_class, b"r".to_vec());
        ref_item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_reuse"));
        ref_item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let pr1 = prepare_task_send(&ref_item, &cfg).unwrap();
        let ar1 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &pr1,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let r1 = match ar1.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };
        fx.advance_clock(Duration::from_secs(10)).await;
        fx.end_task_run_completed(r1, fx.period_14d_class).await;

        // Before reuse_from: REFUSE must reject with RunLimitFull!
        ref_item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let pr2 = prepare_task_send(&ref_item, &cfg).unwrap();
        assert!(matches!(
            send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &pr2,
                SendMode::Fresh
            )
            .await,
            Err(SendTaskError::RunLimitFull { .. })
        ));

        // After reuse_from passes: REFUSE succeeds!
        fx.advance_clock(Duration::from_secs(55)).await;
        ref_item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let pr3 = prepare_task_send(&ref_item, &cfg).unwrap();
        assert!(send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &pr3,
            SendMode::Fresh
        )
        .await
        .is_ok());
    }

    /// Sends one run of `wait_reuse` now, and gives its id and its place in the
    /// limit.
    async fn send_to_wait_reuse(fx: &TaskSendFixture) -> (Uuid, SendLimitDisposition) {
        let mut item = TaskSendItem::new("wait_reuse_task", fx.period_14d_class, b"g".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_reuse"));
        item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
        let (log, drain) = (StatementLog::Off, NoticeDrain::LeaveInOutbox);
        let answer = send_task(&fx.core, log, drain, &prepared, SendMode::Fresh)
            .await
            .expect("the send");
        match answer.item {
            SendItemOutcome::Sent {
                task_run_id, limit, ..
            } => (task_run_id, limit),
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    /// When the held place of `run` may be used.
    async fn place_taken_from(fx: &TaskSendFixture, run: Uuid) -> DateTime<Utc> {
        sql::query_scalar(
            "SELECT taken_from FROM perennial.perennial_run_limit_places WHERE holder_id = $1",
        )
        .bind(run)
        .fetch_one(&fx.pool)
        .await
        .expect("the place of the run")
    }

    /// A delay that counts from the end of the holder is a gap: the next run gets
    /// the place the whole delay after the end, also when the run before it was
    /// longer than the delay. A holder that ends before it may use its place
    /// moves no time: the place stays free from the time it had.
    #[tokio::test]
    async fn a_reuse_delay_from_the_end_is_a_gap_after_the_end_of_each_holder() {
        let fx = TaskSendFixture::new().await;
        sql::query(
            "UPDATE perennial.perennial_run_limits SET place_reuse_from = 2 WHERE name = 'wait_reuse'",
        )
        .execute(&fx.pool)
        .await
        .expect("the delay counts from the end");
        let delay = ChronoDuration::seconds(60);

        let (first, _) = send_to_wait_reuse(&fx).await;
        let (waiting, disposition) = send_to_wait_reuse(&fx).await;
        assert!(matches!(
            disposition,
            SendLimitDisposition::WaitingForPlace { .. }
        ));
        fx.advance_clock(Duration::from_secs(90)).await;
        let before_end = fx.db_now().await;
        fx.end_task_run_completed(first, fx.period_14d_class).await;
        let after_end = fx.db_now().await;
        let free_from = place_taken_from(&fx, waiting).await;
        assert!(
            (before_end + delay..=after_end + delay).contains(&free_from),
            "the run ended between {before_end} and {after_end}; the next may run from {free_from}"
        );

        fx.end_task_run_completed(waiting, fx.period_14d_class)
            .await;
        let (third, _) = send_to_wait_reuse(&fx).await;
        assert_eq!(place_taken_from(&fx, third).await, free_from);
    }

    /// The statements of one direct send on a key with `due` delayed runs that
    /// are due and did not arrive yet.
    async fn statements_of_a_direct_send(fx: &TaskSendFixture, due: usize) -> u64 {
        let mut item = TaskSendItem::new("wait_delayed_task", fx.period_14d_class, b"d".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_delayed"));
        item.due = TaskSendDue::AfterDelay(Duration::from_secs(20));
        let cfg = PrepareSendConfig::default();
        let (log, drain) = (StatementLog::Off, NoticeDrain::LeaveInOutbox);
        for _ in 0..due {
            item.task_run_id = Some(fx.mint_id_at_db_now().await);
            let prepared = prepare_task_send(&item, &cfg).expect("a delayed send");
            let _delayed = send_task(&fx.core, log, drain, &prepared, SendMode::Fresh)
                .await
                .expect("the delayed send");
        }
        fx.advance_clock(Duration::from_secs(21)).await;
        item.due = TaskSendDue::Immediate;
        item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prepared = prepare_task_send(&item, &cfg).expect("a direct send");
        let before = fx.core.statements_sent();
        let direct = send_task(&fx.core, log, drain, &prepared, SendMode::Fresh)
            .await
            .expect("the direct send");
        let sent = fx.core.statements_sent() - before;
        assert!(
            matches!(
                direct.item,
                SendItemOutcome::Sent {
                    limit: SendLimitDisposition::WaitingForPlace { .. },
                    ..
                }
            ),
            "the direct send waits behind the runs that were due before it: {direct:?}"
        );
        sent
    }

    /// A direct send arrives every due run of its key first. The count of its
    /// statements does not grow with them: with one round trip for each due run,
    /// a backlog of a thousand passes the work bound of a remote database.
    #[tokio::test]
    async fn a_direct_send_takes_the_same_statements_for_any_count_of_due_runs() {
        let fx = TaskSendFixture::new().await;
        let _warm = statements_of_a_direct_send(&fx, 1).await;
        let one = statements_of_a_direct_send(&fx, 1).await;
        let many = statements_of_a_direct_send(&fx, 25).await;
        assert_eq!(many, one, "statements with 25 due runs, and with one");
    }

    #[tokio::test]
    async fn delayed_state7_arrival_on_wait_and_refuse_and_direct_send_drains_due_state7_first() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // --- Part A: Delayed REFUSE arrival when key is full ---
        let mut ref_direct =
            TaskSendItem::new("refuse_delayed_task", fx.period_14d_class, b"h".to_vec());
        ref_direct.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_delayed"));
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&ref_direct, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .expect("fill refuse_delayed");

        let mut ref_delayed = ref_direct.clone();
        ref_delayed.due = TaskSendDue::AfterDelay(Duration::from_secs(30));
        let prep_ref_del = prepare_task_send(&ref_delayed, &cfg).unwrap();
        let ans_ref_del = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_ref_del,
            SendMode::Fresh,
        )
        .await
        .expect("delayed refuse send enters state 7");
        let delayed_ref_id = match ans_ref_del.item {
            SendItemOutcome::Sent {
                task_run_id,
                limit: SendLimitDisposition::ArrivesWhenDue { .. },
                ..
            } => task_run_id,
            other => panic!("expected ArrivesWhenDue, got {other:?}"),
        };

        // Arrival pass before due time touches nothing.
        let early = run_arrival_pass(&fx.core, StatementLog::Off, 64)
            .await
            .unwrap();
        assert_eq!(early.total_arrived(), 0);

        // Advance past delay -> arrival pass ends delayed REFUSE cancelled (ended_by=8, REFUSED_BY_RUN_LIMIT).
        fx.advance_clock(Duration::from_secs(31)).await;
        let arrived_ref = run_arrival_pass(&fx.core, StatementLog::Off, 64)
            .await
            .unwrap();
        assert_eq!(arrived_ref.refused_ended, 1);
        assert_eq!(arrived_ref.admitted_waiting, 0);
        assert_eq!(arrived_ref.queued_waiter, 0);

        let end_row = sql::query(
            "SELECT e.outcome, e.ended_by, ec.code \
             FROM perennial.perennial_task_run_ends e \
             JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
             WHERE e.task_run_id = $1 AND e.retention_class_id = $2",
        )
        .bind(delayed_ref_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .expect("refused state-7 end row exists");
        assert_eq!(end_row.get::<_, i16>("outcome"), 3);
        assert_eq!(end_row.get::<_, i16>("ended_by"), 8);
        assert_eq!(end_row.get::<_, String>("code"), "REFUSED_BY_RUN_LIMIT");

        // --- Part B: Direct send drains due state-7 entries of same key FIRST ---
        let mut wait_item =
            TaskSendItem::new("wait_delayed_task", fx.period_14d_class, b"w".to_vec());
        wait_item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_delayed"));
        wait_item.task_run_id = Some(fx.mint_id_at_db_now().await);
        let ans_h2 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&wait_item, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let h2 = match ans_h2.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // Enqueue delayed run (+20s) in state 7.
        let mut wait_del = wait_item.clone();
        wait_del.task_run_id = Some(fx.mint_id_at_db_now().await);
        wait_del.due = TaskSendDue::AfterDelay(Duration::from_secs(20));
        let ans_d2 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&wait_del, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let d2_id = match ans_d2.item {
            SendItemOutcome::Sent {
                task_run_id,
                limit: SendLimitDisposition::ArrivesWhenDue { .. },
                ..
            } => task_run_id,
            other => panic!("expected ArrivesWhenDue, got {other:?}"),
        };

        // End holder H2 early (+5s), then advance +20s so delayed_run is due (still in state 7).
        fx.advance_clock(Duration::from_secs(5)).await;
        fx.end_task_run_completed(h2, fx.period_14d_class).await;
        fx.advance_clock(Duration::from_secs(20)).await;

        // Send a direct item immediately on the same key: must drain delayed_run first, so
        // delayed_run gets the free place (state 1) and the direct send waits behind it (state 6)!
        let mut direct_after = wait_item.clone();
        direct_after.task_run_id = Some(fx.mint_id_at_db_now().await);
        let ans_direct = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&direct_after, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        assert!(
            matches!(
                ans_direct.item,
                SendItemOutcome::Sent {
                    limit: SendLimitDisposition::WaitingForPlace { .. },
                    ..
                }
            ),
            "direct send must wait behind due state-7 run, got {:?}",
            ans_direct.item
        );

        let d2_state: i16 = sql::query_scalar(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(d2_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(
            d2_state, 1,
            "due state-7 entry took the place before direct send"
        );
    }

    /// The cursor of a sweep is a bound of the key index in a plan that knows
    /// no parameter value, so no batch reads the keys below it again.
    #[tokio::test]
    async fn the_scan_of_the_next_growth_keys_starts_at_the_cursor_in_the_key_index() {
        let fx = TaskSendFixture::new().await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        client
            .batch_execute(&format!(
                "SET plan_cache_mode = 'force_generic_plan'; \
                 SET enable_seqscan = off; SET enable_bitmapscan = off; \
                 PREPARE next_growth_keys(int4, uuid, int8) AS {}",
                SCAN_GROWTH_KEYS.sql()
            ))
            .await
            .expect("prepare the scan");

        let plan: Vec<String> = client
            .query(
                "EXPLAIN (COSTS OFF) EXECUTE next_growth_keys(1, NULL, 64)",
                &[],
            )
            .await
            .expect("explain the scan")
            .iter()
            .map(|row| row.get(0))
            .collect();

        assert!(
            plan.iter()
                .any(|line| line.contains("Index Cond:") && line.contains("key_digest >=")),
            "got\n{}",
            plan.join("\n")
        );
    }

    #[tokio::test]
    async fn set_max_open_repeat_retention_and_grow_pass_across_more_than_64_keys() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // Validation errors before DB I/O.
        let bad_zero = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "wait_per_field".to_owned(),
            new_max_open: 0,
            operator_reason: "invalid".to_owned(),
        };
        let err_zero = set_max_open(&fx.core, StatementLog::Off, &bad_zero)
            .await
            .unwrap_err();
        assert!(matches!(err_zero, RunLimitError::MaxOpenOutOfRange { .. }));

        let bad_high = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "wait_per_field".to_owned(),
            new_max_open: 10_001,
            operator_reason: "invalid".to_owned(),
        };
        assert!(matches!(
            set_max_open(&fx.core, StatementLog::Off, &bad_high).await,
            Err(RunLimitError::MaxOpenOutOfRange { .. })
        ));

        let missing_lim = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "does_not_exist".to_owned(),
            new_max_open: 5,
            operator_reason: "missing".to_owned(),
        };
        let err_missing = set_max_open(&fx.core, StatementLog::Off, &missing_lim)
            .await
            .unwrap_err();
        assert!(matches!(err_missing, RunLimitError::NotRegistered { .. }));

        // Seed 70 distinct InputField keys on `wait_per_field` (max_open = 1),
        // each with 1 holder + 1 waiter (140 runs total in 1 batch).
        let mut items = Vec::with_capacity(140);
        for key_idx in 0..70_u32 {
            let field_bytes = format!(r#""tenant-{key_idx:03}""#).into_bytes();
            let limit =
                DeclaredRunLimitBinding::input_field("wait_per_field", "tenant", &field_bytes);
            for slot in 0..2 {
                let mut item = TaskSendItem::new(
                    "wait_per_field_task",
                    fx.period_14d_class,
                    format!(r#"{{"tenant":"tenant-{key_idx:03}","slot":{slot}}}"#).into_bytes(),
                );
                item.declared_run_limit = Some(limit.clone());
                items.push(item);
            }
        }
        let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &cfg).unwrap();
        let _ = send_task_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &batch,
            SendMode::Fresh,
        )
        .await
        .expect("seed 70 keys x 2 runs");

        let facts_before = read_run_limit_facts(&fx.core, StatementLog::Off, "wait_per_field")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(facts_before.active_keys, 70);
        assert_eq!(facts_before.total_holders, 70);
        assert_eq!(facts_before.total_waiters, 70);

        // Raise max_open 1 -> 2.
        let cmd1 = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "wait_per_field".to_owned(),
            new_max_open: 2,
            operator_reason: "scale out tenant limit".to_owned(),
        };
        let applied = set_max_open(&fx.core, StatementLog::Off, &cmd1)
            .await
            .expect("raise max_open to 2");
        assert_eq!(
            applied,
            SetMaxOpenOutcome::Applied {
                run_limit_id: fx.ids.run_limits["wait_per_field"],
                old_max_open: 1,
                new_max_open: 2,
                holders_over_new_maximum: 0,
            }
        );

        // Repeat same command_id -> AlreadyApplied.
        let repeated = set_max_open(&fx.core, StatementLog::Off, &cmd1)
            .await
            .expect("repeat same command_id returns AlreadyApplied");
        assert!(matches!(
            repeated,
            SetMaxOpenOutcome::AlreadyApplied {
                old_max_open: 1,
                new_max_open: 2,
                current_max_open: 2,
                ..
            }
        ));

        // New command_id targeting current value (2) -> AlreadyInTargetState, no row written.
        let cmd2 = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "wait_per_field".to_owned(),
            new_max_open: 2,
            operator_reason: "no-op".to_owned(),
        };
        let noop = set_max_open(&fx.core, StatementLog::Off, &cmd2)
            .await
            .expect("no-op returns AlreadyInTargetState");
        assert_eq!(
            noop,
            SetMaxOpenOutcome::AlreadyInTargetState {
                run_limit_id: fx.ids.run_limits["wait_per_field"],
                max_open: 2,
            }
        );
        let cmd2_exists: bool = sql::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM perennial.perennial_operator_commands WHERE command_id = $1)",
        )
        .bind(cmd2.command_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert!(!cmd2_exists, "AlreadyInTargetState writes no command row");

        // One grow pass (DEFAULT_GROW_BATCH = 64) promotes the 70 keys in two
        // batches and deletes the growth row.
        let grown = run_grow_pass(&fx.core, StatementLog::Off, DEFAULT_GROW_BATCH)
            .await
            .expect("the grow pass");
        assert_eq!(
            grown,
            GrowPassReport {
                limits_scanned: 1,
                keys_grown: 70,
                waiters_promoted: 70,
                growths_completed: 1,
            }
        );

        let growth_rows: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_run_limit_growths")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(growth_rows, 0);

        let facts_grown = read_run_limit_facts(&fx.core, StatementLog::Off, "wait_per_field")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(facts_grown.total_holders, 140);
        assert_eq!(facts_grown.total_waiters, 0);

        // Shrink max_open 2 -> 1: reports 70 holders_over_new_maximum (1 excess per key x 70 keys).
        let cmd3 = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "wait_per_field".to_owned(),
            new_max_open: 1,
            operator_reason: "scale back".to_owned(),
        };
        let shrunk = set_max_open(&fx.core, StatementLog::Off, &cmd3)
            .await
            .expect("shrink max_open to 1");
        assert_eq!(
            shrunk,
            SetMaxOpenOutcome::Applied {
                run_limit_id: fx.ids.run_limits["wait_per_field"],
                old_max_open: 2,
                new_max_open: 1,
                holders_over_new_maximum: 70,
            }
        );

        // Retention mark beyond command_time - 5m -> RequestRecordLostToRetention.
        sql::query(
            "INSERT INTO perennial.perennial_sweep_marks (deleted_below, record_kind) \
             VALUES (perennial.perennial_now() + interval '1 hour', 2) \
             ON CONFLICT (record_kind) DO UPDATE SET deleted_below = EXCLUDED.deleted_below",
        )
        .execute(&fx.pool)
        .await
        .unwrap();
        let cmd_old = SetMaxOpenRequest {
            command_id: mint_task_id().unwrap(),
            limit_name: "wait_per_field".to_owned(),
            new_max_open: 3,
            operator_reason: "lost repeat".to_owned(),
        };
        let lost_err = set_max_open(&fx.core, StatementLog::Off, &cmd_old)
            .await
            .unwrap_err();
        assert!(matches!(
            lost_err,
            RunLimitError::RequestRecordLostToRetention { .. }
        ));
    }

    /// Exact-count test: sweeping 20 idle limit keys runs 3 batched `unnest`
    /// statements total (1 recheck + 1 delete places + 1 delete key rows)
    /// instead of 3 * 20 = 60 per-key statements.
    #[tokio::test]
    async fn sweep_idle_limit_keys_batches_20_keys_into_3_statements() {
        use crate::test_support::LogCapture;

        let fx = TaskSendFixture::new().await;
        let run_limit_id = fx.ids.run_limits["wait_per_field"];
        sql::query(
            "UPDATE perennial.perennial_run_limits \
             SET place_reuse_after = interval '60 seconds', place_reuse_from = 2 \
             WHERE run_limit_id = $1",
        )
        .bind(run_limit_id)
        .execute(&fx.pool)
        .await
        .unwrap();
        let cfg = PrepareSendConfig::default();

        for i in 0..20_u32 {
            let field_bytes = format!(r#""idle-{i}""#).into_bytes();
            let mut item = TaskSendItem::new(
                "wait_per_field_task",
                fx.period_14d_class,
                format!(r#"{{"tenant":"idle-{i}"}}"#).into_bytes(),
            );
            item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
                "wait_per_field",
                "tenant",
                &field_bytes,
            ));
            let prepared = prepare_task_send(&item, &cfg).unwrap();
            let ans = send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                SendMode::Fresh,
            )
            .await
            .unwrap();
            let task_run_id = match ans.item {
                SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
                other => panic!("expected Sent, got {other:?}"),
            };
            fx.end_task_run_completed(task_run_id, fx.period_14d_class)
                .await;
        }

        // Advance past idle_from so all 20 keys are eligible for sweep.
        fx.advance_clock(Duration::from_secs(120)).await;

        let capture = LogCapture::new();
        let swept = {
            let _installed = capture.set_default();
            sweep_idle_limit_keys(&fx.core, StatementLog::Info, 64)
                .await
                .unwrap()
        };
        assert_eq!(swept, 20);

        let count_stmt = |name: &str| {
            capture
                .events()
                .iter()
                .filter(|event| event.target == "perennial.sql")
                .filter(|event| event.field("statement") == Some(name))
                .count()
        };
        assert_eq!(count_stmt("run_limit_recheck_idle_key"), 1);
        assert_eq!(count_stmt("run_limit_delete_idle_key_places"), 1);
        assert_eq!(count_stmt("run_limit_delete_idle_key_row"), 1);

        let remaining_keys: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_run_limit_keys WHERE run_limit_id = $1",
        )
        .bind(run_limit_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(remaining_keys, 0);
    }
}
