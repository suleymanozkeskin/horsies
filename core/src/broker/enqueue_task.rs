//! Atomic task send and batch send execution against PostgreSQL.
//!
//! Both [`send_task`] and [`send_task_batch`] execute in a single synchronous
//! `READ COMMITTED` transaction following the locked advisory and row lock
//! hierarchy:
//! 1. Read database clock (`perennial_now()`) and `perennial_cluster_settings`.
//! 2. Validate retention classes and admit period ranges via
//!    `perennial_id_range_admit` (shared locks in namespace `1213354825`,
//!    ascending `range_id`).
//! 3. Read `perennial_task_names`, `perennial_run_limits`, `perennial_queues`, and
//!    `perennial_claim_routes` in the deciding transaction.
//! 4. Acquire limit-key advisory locks (namespace `1213354828`, ascending lock
//!    key) for non-delayed limited items. Delayed limited items take no limit
//!    key lock and enter state 7 (`arrives_at = due_at`).
//! 5. Upsert `perennial_route_priorities` in ascending `(route_id, priority)`
//!    order BEFORE locking any `perennial_idempotency_keys` row.
//! 6. Claim or resolve `perennial_idempotency_keys` in ascending `key_digest`
//!    order.
//! 7. Drain due state-7 entries for each touched limit key, then arrive
//!    non-replayed non-delayed limited items in batch order (`REFUSED` rolls
//!    back the entire batch).
//! 8. Batch-insert `perennial_task_runs` + packed feed event kind 1 into
//!    `perennial_feed_pending` in ONE statement, batch-insert
//!    `perennial_attempt_queue` in ascending `task_run_id` order, owe one route
//!    notice per distinct route with a state-1 entry, commit synchronously,
//!    and drain the owed notices as the caller's [`NoticeDrain`] says.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

mod caller_tx;

#[cfg(test)]
pub(crate) use caller_tx::caller_statements_for_column_check as caller_tx_statements_for_column_check;
pub(crate) use caller_tx::{apply_send_in_caller, load_class_kinds, resolve_period_ranges};

use crate::broker::claims::load_classes_in;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, count_column, execute_in, one_row, query_in, read_on, roll_back,
    StatementLog,
};
use crate::broker::doorbells::route_doorbell_channel;
use crate::broker::error::BrokerError;
use crate::broker::owed_notices::{NoticePump, PumpPool};
use crate::broker::pools::OpenPools;
use crate::broker::run_limits::{
    arrive_due_entries_of_keys, arrive_new_runs, move_promoted_entries_in, ArrivedWaiting, NewRun,
    NewRunArrival, NewRunKind,
};
use crate::history::enqueue::resolve::{
    bind_registrations, bind_routes, forever_classes, period_requests, range_not_open,
    refuse_unopened_classes, resolve_item_timings, stored_limit_of, PeriodRequests,
    RegisteredTaskMeta, ResolvedItem,
};
use crate::history::enqueue::{
    PreparedTaskSend, PreparedTaskSendBatch, SendValidationError, TaskSendDeadline, TaskSendDue,
};
use crate::history::identity::call_clock::CallClock;
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::history::partitions::forever::{
    sql_missing_class_partitions, unopened_forever_classes_in,
};
use crate::history::partitions::range_of_id::range_of_id;
use crate::history::rerun::caller::RunsToArrive;
use crate::workflow_engine::limit_keying::{RegisteredLimitColumns, RegisteredRunLimit};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, FailedTransactionOutcome, IsolationLevel, ParameterType, PooledConnection,
    RefusalCause, StatementFailure, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, RunEndKind, TransientCode};
use perennial_core_model::core::defaults::{
    BATCH_ITEM_MAXIMUM, LOCK_NS_CALL, LOCK_NS_LIMIT_KEY, MAX_CLIENT_CLOCK_SKEW_SECS,
    RUN_TO_ARRIVE_NOTICE_PAYLOAD, STORED_VALUE_MAXIMUM, WAITING_RUNS_NOTICE_CHANNEL,
};

/// Takes the call lock of `$2` ([`CallLock`]), for which it waits, and then reads the clock and the
/// settings: a delay counts from the end of the wait. It takes no lock when `$2` is NULL.
pub(crate) static READ_CLOCK_AND_SETTINGS: TypedStatement = TypedStatement::new(
    "enqueue_read_clock_and_settings",
    "WITH call AS MATERIALIZED ( \
         SELECT CASE WHEN $2::uuid IS NULL THEN false \
              ELSE pg_advisory_xact_lock($1::integer, hashtext($2::uuid::text)) IS NOT NULL \
         END AS is_locked \
     ) \
     SELECT \
         perennial.perennial_now() AS db_now, \
         perennial.perennial_clock_timestamp() AS called_at, \
         cs.stored_value_limit, \
         call.is_locked \
     FROM call \
     LEFT JOIN perennial.perennial_cluster_settings cs ON true",
    &[ParameterType::Int4, ParameterType::Uuid],
);

/// Reads the classes `$1` with the count of the partitions that a forever class
/// of them misses in the fact tables `$2` (0 for a period class, which is open
/// by its ranges).
pub(crate) static LOAD_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "enqueue_load_retention_classes",
    concat!(
        "SELECT c.retention_class_id, c.family, c.kind, \
                CASE WHEN c.kind = 2 THEN ",
        sql_missing_class_partitions!("$2", "c.retention_class_id"),
        " ELSE 0 END AS missing_partitions \
         FROM perennial.perennial_retention_classes c \
         WHERE c.retention_class_id = ANY($1::smallint[])",
    ),
    &[ParameterType::Int2Array, ParameterType::TextArray],
);

pub(crate) static RESOLVE_PERIOD_RANGES: TypedStatement = TypedStatement::new(
    "enqueue_resolve_period_ranges",
    concat!(
        "SELECT u.item_index, p.range_id \
     FROM unnest($1::integer[], $2::smallint[], $3::uuid[]) \
          AS u(item_index, retention_class_id, task_run_id) \
     LEFT JOIN ",
        range_of_id!("u.retention_class_id", "u.task_run_id"),
        ""
    ),
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
    ],
);

pub(crate) static ADMIT_ID_RANGES: TypedStatement = TypedStatement::new(
    "enqueue_admit_id_ranges",
    "SELECT perennial.perennial_id_range_admit($1::integer[]) AS not_open",
    &[ParameterType::Int4Array],
);

pub(crate) static LOAD_TASK_REGISTRATIONS: TypedStatement = TypedStatement::new(
    "enqueue_load_task_registrations",
    "SELECT \
         t.name, \
         t.task_name_id, \
         t.kind, \
         t.queue_id, \
         t.execution_mode, \
         t.options_id, \
         t.run_limit_id, \
         t.run_limit_scope, \
         l.name AS run_limit_name, \
         l.key_field AS run_limit_key_field \
     FROM perennial.perennial_task_names t \
     LEFT JOIN perennial.perennial_run_limits l ON l.run_limit_id = t.run_limit_id \
     WHERE t.name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

pub(crate) static LOAD_QUEUES_BY_NAME: TypedStatement = TypedStatement::new(
    "enqueue_load_queues_by_name",
    "SELECT name, queue_id \
     FROM perennial.perennial_queues \
     WHERE name = ANY($1::text[])",
    &[ParameterType::TextArray],
);

pub(crate) static LOAD_ATTEMPT_ROUTES: TypedStatement = TypedStatement::new(
    "enqueue_load_attempt_routes",
    "SELECT DISTINCT r.queue_id, r.execution_mode, r.route_id \
     FROM perennial.perennial_claim_routes r \
     JOIN unnest($1::smallint[], $2::smallint[]) AS p(queue_id, execution_mode) \
       ON r.kind = 1 \
      AND r.queue_id = p.queue_id \
      AND r.execution_mode = p.execution_mode",
    &[ParameterType::Int2Array, ParameterType::Int2Array],
);

static ACQUIRE_LIMIT_KEY_LOCKS_FOR_SEND: TypedStatement = TypedStatement::new(
    "enqueue_acquire_limit_key_locks",
    "WITH sorted AS MATERIALIZED ( \
         SELECT DISTINCT perennial.perennial_run_limit_lock_key(u.limit_id, u.key_digest) AS k \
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
    "enqueue_upsert_route_priorities",
    "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
     SELECT DISTINCT p.route_id, p.priority \
     FROM unnest($1::integer[], $2::smallint[]) AS p(route_id, priority) \
     ORDER BY 1, 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

/// Inserts the key rows of the keyed items. A key that has a row already is
/// not inserted, and its row is locked by this statement (`DO UPDATE` with a
/// condition that is false writes nothing and locks): no other session can
/// move or delete it before [`LOCK_CONFLICTING_KEYS`] reads it.
static INSERT_IDEMPOTENCY_KEYS: TypedStatement = TypedStatement::new(
    "enqueue_insert_idempotency_keys",
    "INSERT INTO perennial.perennial_idempotency_keys AS k ( \
         key_digest, subject_id, request_digest, expires_at, keep, \
         subject_kind, state, end_kind \
     ) \
     SELECT \
         u.key_digest, \
         u.subject_id, \
         u.request_digest, \
         NULL, \
         u.keep_micros * interval '1 microsecond', \
         1::smallint, \
         1::smallint, \
         NULL \
     FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[]) \
          AS u(key_digest, subject_id, request_digest, keep_micros) \
     ORDER BY u.key_digest \
     ON CONFLICT (key_digest) DO UPDATE SET key_digest = k.key_digest WHERE false \
     RETURNING k.key_digest",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
    ],
);

static LOCK_CONFLICTING_KEYS: TypedStatement = TypedStatement::new(
    "enqueue_lock_conflicting_keys",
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
         (state = 1 OR (state = 2 AND expires_at IS NOT NULL AND perennial.perennial_clock_timestamp() < expires_at)) AS still_active \
     FROM perennial.perennial_idempotency_keys \
     WHERE key_digest = ANY($1::uuid[]) \
     ORDER BY key_digest \
     FOR UPDATE",
    &[ParameterType::UuidArray],
);

/// The stored facts of a task run whose key names its own request id: the
/// answer first given for that request.
static REPLAYED_OWN_SEND_OUTCOME: TypedStatement = TypedStatement::new(
    "enqueue_replayed_own_send_outcome",
    "SELECT t.answer_due_at, t.deadline, t.route_id, t.run_limit_id, \
            t.answer_limit_kind, t.answer_limit_wait_seq, t.answer_limit_arrives_at \
     FROM perennial.perennial_task_runs t \
     WHERE t.id = $1 AND t.retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

/// Checks that `statement` read the row of each key that the insert of the
/// key rows met: the insert holds each of them locked, so none can be gone. A
/// run written without its key row would run again at the next call with the
/// key. Pure.
///
/// Errors: [`RowDecodeError::Shape`] naming `statement` and both counts.
pub(crate) fn each_met_key_locked(
    statement: &'static str,
    met: usize,
    locked: usize,
) -> Result<(), BrokerError> {
    match locked == met {
        true => Ok(()),
        false => Err(BrokerError::RowDecode(RowDecodeError::Shape {
            statement,
            reason: format!("{met} keys have a row already, and {locked} of their rows were read"),
        })),
    }
}

/// Gives each expired key row to its new run. The condition on the key is a
/// lookup and not a join condition, so no plan compares each key with each row.
static MOVE_EXPIRED_KEYS: TypedStatement = TypedStatement::new(
    "enqueue_move_expired_keys",
    "UPDATE perennial.perennial_idempotency_keys AS k \
     SET subject_id = u.subject_id, \
         request_digest = u.request_digest, \
         expires_at = NULL, \
         keep = u.keep_micros * interval '1 microsecond', \
         state = 1::smallint, \
         end_kind = NULL \
     FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[]) \
          AS u(key_digest, subject_id, request_digest, keep_micros) \
     WHERE k.key_digest = ANY(ARRAY[u.key_digest])",
    &[
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
    ],
);

static READ_RUN_LIMIT_MAX_OPEN: TypedStatement = TypedStatement::new(
    "enqueue_read_run_limit_max_open",
    "SELECT max_open FROM perennial.perennial_run_limits WHERE run_limit_id = $1",
    &[ParameterType::Int4],
);

static INSERT_TASK_RUNS_AND_FEED: TypedStatement = TypedStatement::new(
    "enqueue_insert_task_runs_and_feed",
    "WITH inserted AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
             key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
             skipped_before, priority, max_attempts, retention_class_id, origin, \
             hook_index, fired_by, deadline_scope, answer_due_at, answer_limit_kind, \
             answer_limit_wait_seq, answer_limit_arrives_at, invocation, input, \
             trace_carrier, key_text, rerun_epoch \
         ) \
         SELECT \
             u.id, NULL, u.sent_by_workflow_run_id, u.limit_key_digest, u.request_digest, \
             u.key_digest, u.rerun_of_task_run_id, u.rerun_root_task_run_id, u.fire_command_id, u.trace_id, \
             u.sent_at, u.due_at, u.deadline, u.task_name_id, u.route_id, \
             u.options_id, NULL, u.sent_by_step_seq, u.run_limit_id, u.schedule_name_id, \
             u.skipped_before, u.priority, u.max_attempts, u.retention_class_id, u.origin, \
             NULL, u.fired_by, u.deadline_scope, u.answer_due_at, u.answer_limit_kind, \
             CASE WHEN u.answer_limit_kind = 3 THEN u.answer_limit_wait_seq END, \
             CASE WHEN u.answer_limit_kind = 4 THEN u.answer_limit_arrives_at END, \
             1::smallint, u.input, \
             u.trace_carrier, u.key_text, \
             CASE WHEN u.origin = 3 THEN nextval('perennial.perennial_rerun_epoch')::integer END \
         FROM unnest( \
             $1::uuid[], $2::uuid[], $3::uuid[], $4::uuid[], $5::uuid[], \
             $6::timestamptz[], $7::timestamptz[], $8::timestamptz[], $9::integer[], $10::integer[], \
             $11::integer[], $12::integer[], $13::smallint[], $14::smallint[], $15::smallint[], \
             $16::smallint[], $17::bytea[], $18::text[], $19::bytea[], \
             $20::smallint[], $21::uuid[], $22::uuid[], \
             $23::integer[], $24::smallint[], $25::uuid[], $26::integer[], \
             $27::uuid[], $28::integer[], \
             $30::timestamptz[], $31::smallint[], $32::bigint[], $33::timestamptz[] \
         ) AS u( \
             id, limit_key_digest, request_digest, key_digest, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, run_limit_id, priority, max_attempts, retention_class_id, \
             deadline_scope, input, trace_carrier, key_text, \
             origin, rerun_of_task_run_id, rerun_root_task_run_id, \
             schedule_name_id, fired_by, fire_command_id, skipped_before, \
             sent_by_workflow_run_id, sent_by_step_seq, \
             answer_due_at, answer_limit_kind, answer_limit_wait_seq, answer_limit_arrives_at \
         ) \
         ORDER BY u.id \
         RETURNING id, origin, invocation, task_name_id, sent_at, schedule_name_id, \
                   rerun_of_task_run_id, sent_by_workflow_run_id, sent_by_step_seq \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('perennial.perennial_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             perennial.perennial_feed_event( \
                 1::smallint, \
                 i.id, \
                 i.sent_by_workflow_run_id, \
                 i.origin, \
                 i.invocation, \
                 i.task_name_id::bigint, \
                 i.sent_at, \
                 CASE i.origin \
                     WHEN 2 THEN int4send(i.schedule_name_id) || timestamptz_send(f.fire_time) \
                     WHEN 3 THEN uuid_send(i.rerun_of_task_run_id) \
                     WHEN 7 THEN int4send(i.sent_by_step_seq) \
                 END, \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.id \
         ) \
     FROM inserted i \
     JOIN unnest($1::uuid[], $29::timestamptz[]) AS f(id, fire_time) ON f.id = i.id \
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
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::ByteaArray,
        ParameterType::TextArray,
        ParameterType::ByteaArray,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::Int4Array,
        ParameterType::TimestamptzArray,
        ParameterType::TimestamptzArray,
        ParameterType::Int2Array,
        ParameterType::Int8Array,
        ParameterType::TimestamptzArray,
    ],
);

static INSERT_ATTEMPT_QUEUE_BATCH: TypedStatement = TypedStatement::new(
    "enqueue_insert_attempt_queue_batch",
    "INSERT INTO perennial.perennial_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
         lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
         begun_at, stop_requested_at, deadline, route_id, worker_id, \
         task_name_id, run_limit_id, priority, state, attempt, claims, \
         origin, suspect_count, stop_cause, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) \
     SELECT \
         u.task_run_id, NULL, u.limit_key_digest, u.due_at, u.arrives_at, \
         NULL, NULL, u.parked_at, NULL, u.limit_wait_seq, \
         NULL, NULL, u.deadline, u.route_id, NULL, \
         u.task_name_id, u.run_limit_id, u.priority, u.state, 1::smallint, 0::smallint, \
         u.origin, 0::smallint, NULL, u.retention_class_id, \
         NULL, NULL \
     FROM unnest( \
         $1::uuid[], $2::uuid[], $3::timestamptz[], $4::timestamptz[], \
         $5::timestamptz[], $6::bigint[], $7::timestamptz[], $8::integer[], \
         $9::integer[], $10::integer[], $11::smallint[], $12::smallint[], $13::smallint[], \
         $14::smallint[] \
     ) AS u( \
         task_run_id, limit_key_digest, due_at, arrives_at, \
         parked_at, limit_wait_seq, deadline, route_id, \
         task_name_id, run_limit_id, priority, state, retention_class_id, \
         origin \
     ) \
     ORDER BY u.task_run_id",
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
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
    ],
);

/// Owes the notice with the channel `$1[i]` and the payload `$2[i]` for each
/// `i`, in this order.
static OWE_SEND_NOTICES: TypedStatement = TypedStatement::new(
    "enqueue_owe_send_notices",
    "SELECT perennial.perennial_owe_notice(n.channel, n.payload) \
     FROM ( \
         SELECT u.channel, u.payload \
         FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS u(channel, payload, place) \
         ORDER BY u.place \
     ) n",
    &[ParameterType::TextArray, ParameterType::TextArray],
);

/// The payload of the doorbell that a send owes on each route.
pub(crate) const SEND_DOORBELL_PAYLOAD: &str = "send";

/// The notices that a send owes in its transaction.
struct SendNotices {
    channels: Vec<String>,
    /// The payload of each channel, in the order of `channels`.
    payloads: Vec<String>,
}

impl SendNotices {
    /// The doorbell of each route in `routes` (a claimable entry was written to
    /// it), in the order of `routes`, then the notice of the arrivals. Pure.
    fn of(routes: &[i32], to_arrive: RunsToArrive) -> Self {
        let mut channels: Vec<String> = routes
            .iter()
            .map(|route_id| route_doorbell_channel(*route_id).as_str().to_owned())
            .collect();
        let mut payloads = vec![SEND_DOORBELL_PAYLOAD.to_owned(); channels.len()];
        match to_arrive {
            RunsToArrive::NoneWaits => {}
            RunsToArrive::SomeWait => {
                channels.push(WAITING_RUNS_NOTICE_CHANNEL.to_owned());
                payloads.push(RUN_TO_ARRIVE_NOTICE_PAYLOAD.to_owned());
            }
        }
        Self { channels, payloads }
    }
}

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "enqueue_commit_waits_for_replication",
    "SELECT perennial.perennial_commit_waits_for_replication()",
    &[],
);

/// Whether a send call is a fresh submission or a marked repeat after
/// `OutcomeUnknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendMode {
    /// Fresh client send: enforces `MAX_CLIENT_CLOCK_SKEW` (5 minutes).
    Fresh,
    /// Marked repeat: skips `MAX_CLIENT_CLOCK_SKEW`.
    Repeat,
}

/// Whether a send takes the lock of its call ([`LOCK_NS_CALL`]) for the rest of its transaction.
///
/// A copy of a call holds it until its commit has ended, also while the commit waits for a
/// standby. So a refused repeat sees whether another copy can still commit.
///
/// The first statement of the transaction waits for it, before the copy locks or writes a row. So
/// a copy writes only while it holds the lock, two copies cannot wait for each other, and a repeat
/// that waited reads the end of the copy before it. A repeat beside a copy that hangs holds one
/// connection, for at most the bound of its call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallLock {
    /// The transaction is that of the send alone; the id is the first one of the call.
    Asked(Uuid),
    /// The transaction belongs to a caller, a relay, an attempt or a schedule: no client
    /// repeats the send by itself.
    NotAsked,
}

/// Provenance attached when an enqueued task run is a rerun (`origin = 3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RerunLineage {
    pub rerun_of_task_run_id: Uuid,
    pub rerun_root_task_run_id: Uuid,
}

/// Provenance attached when an enqueued task run is created by a schedule fire
/// (`origin = 2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleFireLineage {
    pub schedule_name_id: i32,
    /// `1` for automatic scheduler tick, `2` for manual `fire_slot` operator command.
    pub fired_by: i16,
    /// Present exactly when `fired_by == 2` (`perennial_operator_commands`, kind `16`).
    pub fire_command_id: Option<Uuid>,
    /// Number of schedule fire times skipped before this fire (`>= 0`).
    pub skipped_before: i32,
    /// The slot time of the fire (the schedule's due time, not the time of the write).
    pub fire_time: DateTime<Utc>,
}

/// Provenance attached when an enqueued task run is sent by a durable
/// function run's recorded send (`origin = 7`): the run and its send step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableSendLineage {
    pub sent_by_workflow_run_id: Uuid,
    pub sent_by_step_seq: i32,
}

/// Optional non-plain provenance attached to an enqueued task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendTaskLineage {
    Rerun(RerunLineage),
    /// A rerun that a database step recorded: origin `RERUN` with the
    /// sender's run and step.
    RerunByDurableRun {
        rerun: RerunLineage,
        sent_by: DurableSendLineage,
    },
    ScheduleFire(ScheduleFireLineage),
    SentByDurableRun(DurableSendLineage),
    SentByTaskRun {
        task_run_id: Uuid,
    },
}

/// Outcome returned by [`apply_send_items_on_tx`] before the caller commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppliedSendBatch {
    pub(crate) answer: SendTaskBatchAnswer,
    pub(crate) all_replayed: bool,
    pub(crate) notice_routes: Vec<i32>,
    pub(crate) state7_drained: usize,
    pub(crate) to_arrive: RunsToArrive,
}

impl AppliedSendBatch {
    /// Whether the transaction owes notices, which a drain sends after its
    /// commit. Pure.
    pub(crate) fn owes_notices(&self) -> bool {
        !self.notice_routes.is_empty()
            || self.state7_drained > 0
            || self.to_arrive == RunsToArrive::SomeWait
    }
}

/// Run-limit admission outcome for a newly inserted task run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendLimitDisposition {
    /// Task definition has no run limit.
    Unlimited,
    /// Admitted to state 1 holding a limit place, claimable from `may_run_from`.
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

/// Outcome of one item within a send or send batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendItemOutcome {
    /// New task run row and queue entry committed.
    Sent {
        task_run_id: Uuid,
        due_at: DateTime<Utc>,
        deadline: Option<DateTime<Utc>>,
        route_id: i32,
        limit: SendLimitDisposition,
    },
    /// Keyed item matched an existing open or kept ended run with the same
    /// `request_digest`.
    Replayed {
        task_run_id: Uuid,
        end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
}

/// The end of the run that a keyed item replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayedRunEnd {
    /// The run has not ended: its key row is still open.
    NotEnded,
    /// The run ended in this way, and its key row is kept.
    Ended(RunEndKind),
}

/// A stored `end_kind` code that is outside the closed `RunEndKind` set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownRunEndCode(pub i16);

impl ReplayedRunEnd {
    /// Reads the stored `perennial_idempotency_keys.end_kind` of a key row.
    /// A code outside `RunEndKind` is refused; nothing is guessed.
    pub fn from_stored_code(code: Option<i16>) -> Result<Self, UnknownRunEndCode> {
        match code {
            None => Ok(Self::NotEnded),
            Some(code) => match RunEndKind::from_db_code(code) {
                Some(kind) => Ok(Self::Ended(kind)),
                None => Err(UnknownRunEndCode(code)),
            },
        }
    }

    /// The stored code of this end: `None` while the run has not ended.
    pub const fn stored_code(self) -> Option<i16> {
        match self {
            Self::NotEnded => None,
            Self::Ended(kind) => Some(kind.to_db_code()),
        }
    }

    /// The decode of a stored code at the read of `statement`; an unknown
    /// code is a refusal of the row, with subject and cause.
    pub(crate) fn decode_row(
        statement: &'static str,
        code: Option<i16>,
    ) -> Result<Self, BrokerError> {
        Self::from_stored_code(code).map_err(|UnknownRunEndCode(raw)| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement,
                reason: format!("unknown idempotency key end_kind {raw}"),
            })
        })
    }
}

/// Answer returned by [`send_task`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendTaskAnswer {
    pub item: SendItemOutcome,
}

/// Answer returned by [`send_task_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendTaskBatchAnswer {
    pub items: Vec<SendItemOutcome>,
}

/// Typed failure returned by [`send_task`] or [`send_task_batch`].
#[derive(Debug, thiserror::Error)]
pub enum SendTaskError {
    #[error(transparent)]
    Validation(#[from] SendValidationError),
    #[error("cluster settings are not registered in perennial_cluster_settings")]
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
        "item {item_index} task_run_id {task_run_id} timestamp {id_time} differs from database \
         clock {db_now} by more than {MAX_CLIENT_CLOCK_SKEW_SECS}s"
    )]
    ClientClockSkewTooLarge {
        item_index: usize,
        task_run_id: Uuid,
        id_time: DateTime<Utc>,
        db_now: DateTime<Utc>,
    },
    #[error("item {item_index} due_at {due_at} is later than {latest}, the latest time that every client reads")]
    DueTimeOverMaximum {
        item_index: usize,
        due_at: DateTime<Utc>,
        latest: DateTime<Utc>,
    },
    #[error("item {item_index} deadline {deadline} is later than {latest}, the latest time that every client reads")]
    DeadlineOverMaximum {
        item_index: usize,
        deadline: DateTime<Utc>,
        latest: DateTime<Utc>,
    },
    #[error("item {item_index} start_by {deadline} must be strictly after due_at {due_at}")]
    DeadlineNotAfterDueTime {
        item_index: usize,
        due_at: DateTime<Utc>,
        deadline: DateTime<Utc>,
    },
    #[error("item {item_index} retention class {retention_class_id} is not registered for tasks")]
    RetentionClassNotRegistered {
        item_index: usize,
        retention_class_id: i16,
    },
    #[error(
        "item {item_index}: {}",
        crate::history::partitions::catalog::no_open_range_text(
            *.retention_class_id,
            *.range_id
        )
    )]
    IdRangeNotOpen {
        item_index: usize,
        retention_class_id: i16,
        range_id: Option<i32>,
    },
    #[error("item {item_index} task {task_name:?} is not registered")]
    TaskNotRegistered {
        item_index: usize,
        task_name: String,
    },
    #[error("item {item_index} task {task_name:?} is not a queued task")]
    TaskNotQueued {
        item_index: usize,
        task_name: String,
    },
    #[error("item {item_index} queue {queue_name:?} is not registered")]
    QueueNotRegistered {
        item_index: usize,
        queue_name: String,
    },
    #[error(
        "item {item_index} queue {queue_id} has no claim route for task {task_name:?} \
         execution mode {execution_mode}"
    )]
    QueueNotServedForTaskMode {
        item_index: usize,
        task_name: String,
        queue_id: i16,
        execution_mode: i16,
    },
    #[error(
        "item {item_index} task {task_name:?} run limit declaration disagrees with registered \
         definition"
    )]
    RunLimitOfDefinitionDiffers {
        item_index: usize,
        task_name: String,
    },
    /// A repeat found that the registry has other options than the remembered ones of its call.
    /// It wrote nothing. `task_name` is the task of the first item.
    #[error(
        "the definition of task {task_name} has other options now than when the call was made"
    )]
    OptionsOfDefinitionDiffer { task_name: String },
    #[error(
        "item {item_index} idempotency key {key_digest} conflicts with existing task run \
         {existing_task_run_id}"
    )]
    KeyConflict {
        item_index: usize,
        key_digest: Uuid,
        existing_task_run_id: Uuid,
        existing_end_kind: ReplayedRunEnd,
        kept_until: Option<DateTime<Utc>>,
    },
    #[error(
        "item {item_index} run limit {limit_name:?} (id {run_limit_id}) key {limit_key_digest} \
         is full at {max_open} open runs"
    )]
    RunLimitFull {
        item_index: usize,
        run_limit_id: i32,
        limit_name: String,
        limit_key_digest: Uuid,
        /// The most runs of one key that hold a place at once.
        max_open: u32,
    },
    #[error("task_run_id {task_run_id} already exists")]
    TaskRunIdConflict { task_run_id: Uuid },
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

impl From<ContractBreach> for SendTaskError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(breach.into())
    }
}

/// What a send does with the notices that its commit owes: the doorbells of
/// the routes that it wrote a waiting entry to.
#[derive(Clone, Copy)]
pub enum NoticeDrain<'a> {
    /// The send pokes the notice pump of these open pools after its commit,
    /// and the pump sends the owed notices at once. Every send of the core
    /// that owes a notice drains, outside its tests. A send of one item by
    /// its statement on a pool that keeps its sessions owes none
    /// ([`Self::told_by_the_write`]).
    Pump(&'a Arc<OpenPools>),
    /// The send leaves the owed notices in the outbox: a test that sends
    /// with no open pools. The doorbells ring when the test drains the
    /// outbox itself, or at the claim turn of a worker (its safety poll).
    #[cfg(test)]
    LeaveInOutbox,
}

impl<'a> NoticeDrain<'a> {
    /// Drains the notices that a committed write owes, as this drain says.
    pub(crate) fn after_commit(self) {
        match self {
            Self::Pump(open_pools) => NoticePump::poke(open_pools),
            #[cfg(test)]
            Self::LeaveInOutbox => {}
        }
    }

    /// Notes a committed write that owes no notice, because its process told it itself. No drain
    /// starts; the feed sequencer of the worker still looks for the events of the write.
    pub(crate) fn told_by_the_write(self) {
        match self {
            Self::Pump(open_pools) => open_pools.pump().note_write_elsewhere(),
            #[cfg(test)]
            Self::LeaveInOutbox => {}
        }
    }
}

/// Sends a single prepared task run in one synchronous transaction.
pub async fn send_task(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
    mode: SendMode,
) -> Result<SendTaskAnswer, SendTaskError> {
    send_task_with_lineage(pool, log, drain, item, None, mode).await
}

/// Sends a single prepared task run with explicit lineage in one synchronous
/// transaction.
pub async fn send_task_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    item: &PreparedTaskSend,
    lineage: Option<SendTaskLineage>,
    mode: SendMode,
) -> Result<SendTaskAnswer, SendTaskError> {
    let lineages = [lineage];
    let answer = send_items_in_tx_with_lineage(
        pool,
        log,
        drain,
        std::slice::from_ref(item),
        Some(&lineages),
        mode,
    )
    .await?;
    let outcome = answer.items.into_iter().next().ok_or_else(|| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: "send_task",
            reason: "single-item send produced no item outcome".to_owned(),
        })
    })?;
    Ok(SendTaskAnswer { item: outcome })
}

/// Atomically sends a prepared batch of `1..=1,000` task runs in one
/// synchronous transaction. Either every non-replayed item commits, or none
/// does.
pub async fn send_task_batch(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
    mode: SendMode,
) -> Result<SendTaskBatchAnswer, SendTaskError> {
    send_task_batch_with_lineage(pool, log, drain, batch, None, mode).await
}

/// Atomically sends a prepared batch of `1..=1,000` task runs with a shared
/// lineage in one synchronous transaction.
pub async fn send_task_batch_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    batch: &PreparedTaskSendBatch,
    lineage: Option<SendTaskLineage>,
    mode: SendMode,
) -> Result<SendTaskBatchAnswer, SendTaskError> {
    let lineages = lineage.map(|value| vec![Some(value); batch.items.len()]);
    send_items_in_tx_with_lineage(pool, log, drain, &batch.items, lineages.as_deref(), mode).await
}

/// Borrowed column arrays for [`INSERT_TASK_RUNS_AND_FEED`] and
/// [`INSERT_ATTEMPT_QUEUE_BATCH`].
///
/// The payload, trace carrier, and key text columns borrow directly from the
/// prepared items with zero byte copies, and the ten columns shared with
/// `perennial_attempt_queue` are reused by reference without duplicating them.
struct TaskInsertColumns<'a> {
    ids: Vec<Uuid>,
    limit_keys: Vec<Option<Uuid>>,
    req_digests: Vec<Option<Uuid>>,
    key_digests: Vec<Option<Uuid>>,
    trace_ids: Vec<Option<Uuid>>,
    sent_ats: Vec<DateTime<Utc>>,
    due_ats: Vec<DateTime<Utc>>,
    deadlines: Vec<Option<DateTime<Utc>>>,
    task_name_ids: Vec<i32>,
    route_ids: Vec<i32>,
    options_ids: Vec<i32>,
    run_limit_ids: Vec<Option<i32>>,
    priorities: Vec<i16>,
    max_attempts: Vec<i16>,
    classes: Vec<i16>,
    deadline_scopes: Vec<Option<i16>>,
    inputs: Vec<&'a [u8]>,
    trace_carriers: Vec<Option<&'a str>>,
    key_texts: Vec<Option<&'a [u8]>>,
    origins: Vec<i16>,
    rerun_ofs: Vec<Option<Uuid>>,
    rerun_roots: Vec<Option<Uuid>>,
    schedule_name_ids: Vec<Option<i32>>,
    fired_bys: Vec<Option<i16>>,
    fire_command_ids: Vec<Option<Uuid>>,
    skipped_befores: Vec<Option<i32>>,
    sent_by_runs: Vec<Option<Uuid>>,
    sent_by_steps: Vec<Option<i32>>,
    fire_times: Vec<Option<DateTime<Utc>>>,
    answer_due_ats: Vec<DateTime<Utc>>,
    answer_limit_kinds: Vec<i16>,
    answer_limit_wait_seqs: Vec<i64>,
    answer_limit_arrives_ats: Vec<DateTime<Utc>>,
    aq_arrives_ats: Vec<Option<DateTime<Utc>>>,
    aq_parked_ats: Vec<Option<DateTime<Utc>>>,
    aq_wait_seqs: Vec<Option<i64>>,
    aq_states: Vec<i16>,
}

/// Distinct task names of `items` in ascending order, borrowing directly from
/// `items` without cloning any `String`.
fn unique_task_names(items: &[PreparedTaskSend]) -> Vec<&str> {
    items
        .iter()
        .map(|item| item.task_name.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Distinct queue overrides of `items` in ascending order, borrowing directly
/// from `items` without cloning any `String`.
fn unique_override_queues(items: &[PreparedTaskSend]) -> Vec<&str> {
    items
        .iter()
        .filter_map(|item| item.queue_override.as_deref())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

impl<'a> TaskInsertColumns<'a> {
    fn with_capacity(n: usize) -> Self {
        Self {
            ids: Vec::with_capacity(n),
            limit_keys: Vec::with_capacity(n),
            req_digests: Vec::with_capacity(n),
            key_digests: Vec::with_capacity(n),
            trace_ids: Vec::with_capacity(n),
            sent_ats: Vec::with_capacity(n),
            due_ats: Vec::with_capacity(n),
            deadlines: Vec::with_capacity(n),
            task_name_ids: Vec::with_capacity(n),
            route_ids: Vec::with_capacity(n),
            options_ids: Vec::with_capacity(n),
            run_limit_ids: Vec::with_capacity(n),
            priorities: Vec::with_capacity(n),
            max_attempts: Vec::with_capacity(n),
            classes: Vec::with_capacity(n),
            deadline_scopes: Vec::with_capacity(n),
            inputs: Vec::with_capacity(n),
            trace_carriers: Vec::with_capacity(n),
            key_texts: Vec::with_capacity(n),
            origins: Vec::with_capacity(n),
            rerun_ofs: Vec::with_capacity(n),
            rerun_roots: Vec::with_capacity(n),
            schedule_name_ids: Vec::with_capacity(n),
            fired_bys: Vec::with_capacity(n),
            fire_command_ids: Vec::with_capacity(n),
            skipped_befores: Vec::with_capacity(n),
            sent_by_runs: Vec::with_capacity(n),
            sent_by_steps: Vec::with_capacity(n),
            fire_times: Vec::with_capacity(n),
            answer_due_ats: Vec::with_capacity(n),
            answer_limit_kinds: Vec::with_capacity(n),
            answer_limit_wait_seqs: Vec::with_capacity(n),
            answer_limit_arrives_ats: Vec::with_capacity(n),
            aq_arrives_ats: Vec::with_capacity(n),
            aq_parked_ats: Vec::with_capacity(n),
            aq_wait_seqs: Vec::with_capacity(n),
            aq_states: Vec::with_capacity(n),
        }
    }

    fn of(
        items: &'a [PreparedTaskSend],
        resolved: &[ResolvedItem],
        to_insert: &[PreparedInsertRow],
        lineages: Option<&[Option<SendTaskLineage>]>,
        outcomes: &mut [Option<SendItemOutcome>],
    ) -> Self {
        let mut cols = Self::with_capacity(to_insert.len());
        for row in to_insert {
            let item = &items[row.item_index];
            let meta = &resolved[row.item_index];
            let lineage = lineages
                .and_then(|slice| slice.get(row.item_index))
                .copied()
                .flatten();
            cols.push_item(item, meta, row, lineage);
            outcomes[row.item_index] = Some(SendItemOutcome::Sent {
                task_run_id: item.task_run_id,
                due_at: row.entry_due_at,
                deadline: meta.deadline,
                route_id: meta.route_id,
                limit: row.disposition,
            });
        }
        cols
    }

    fn push_item(
        &mut self,
        item: &'a PreparedTaskSend,
        meta: &ResolvedItem,
        row: &PreparedInsertRow,
        lineage: Option<SendTaskLineage>,
    ) {
        let (
            origin_code,
            rerun_of,
            rerun_root,
            schedule_name_id,
            fired_by,
            fire_command_id,
            skipped_before,
        ) = match lineage {
            None => (1_i16, None, None, None, None, None, None),
            Some(SendTaskLineage::Rerun(r)) => (
                3_i16,
                Some(r.rerun_of_task_run_id),
                Some(r.rerun_root_task_run_id),
                None,
                None,
                None,
                None,
            ),
            Some(SendTaskLineage::RerunByDurableRun { rerun, .. }) => (
                3_i16,
                Some(rerun.rerun_of_task_run_id),
                Some(rerun.rerun_root_task_run_id),
                None,
                None,
                None,
                None,
            ),
            Some(SendTaskLineage::ScheduleFire(sf)) => (
                2_i16,
                None,
                None,
                Some(sf.schedule_name_id),
                Some(sf.fired_by),
                sf.fire_command_id,
                Some(sf.skipped_before),
            ),
            Some(SendTaskLineage::SentByDurableRun(_)) => {
                (7_i16, None, None, None, None, None, None)
            }
            Some(SendTaskLineage::SentByTaskRun { .. }) => {
                (8_i16, None, None, None, None, None, None)
            }
        };
        let (sent_by_run, sent_by_step) = match lineage {
            Some(
                SendTaskLineage::SentByDurableRun(sent_by)
                | SendTaskLineage::RerunByDurableRun { sent_by, .. },
            ) => (
                Some(sent_by.sent_by_workflow_run_id),
                Some(sent_by.sent_by_step_seq),
            ),
            Some(SendTaskLineage::SentByTaskRun { task_run_id }) => (Some(task_run_id), None),
            Some(SendTaskLineage::Rerun(_) | SendTaskLineage::ScheduleFire(_)) | None => {
                (None, None)
            }
        };
        let (answer_kind, answer_wait_seq, answer_arrives_at) = match row.disposition {
            SendLimitDisposition::Unlimited => (1_i16, 0_i64, DateTime::<Utc>::UNIX_EPOCH),
            SendLimitDisposition::HoldsPlace { .. } => (2_i16, 0_i64, DateTime::<Utc>::UNIX_EPOCH),
            SendLimitDisposition::WaitingForPlace { wait_seq, .. } => {
                (3_i16, wait_seq, DateTime::<Utc>::UNIX_EPOCH)
            }
            SendLimitDisposition::ArrivesWhenDue { arrives_at, .. } => (4_i16, 0_i64, arrives_at),
        };
        self.sent_by_runs.push(sent_by_run);
        self.sent_by_steps.push(sent_by_step);
        self.answer_due_ats.push(row.entry_due_at);
        self.answer_limit_kinds.push(answer_kind);
        self.answer_limit_wait_seqs.push(answer_wait_seq);
        self.answer_limit_arrives_ats.push(answer_arrives_at);
        self.ids.push(item.task_run_id);
        self.limit_keys.push(meta.limit_key_digest);
        // Origin 7 (a durable run's recorded send) keeps its request digest on
        // its key row only: the run row holds it for origins 1, 2, 3 and 8.
        self.req_digests.push(match lineage {
            Some(SendTaskLineage::SentByDurableRun(_)) => None,
            Some(
                SendTaskLineage::Rerun(_)
                | SendTaskLineage::RerunByDurableRun { .. }
                | SendTaskLineage::ScheduleFire(_)
                | SendTaskLineage::SentByTaskRun { .. },
            )
            | None => Some(item.request_digest),
        });
        self.key_digests
            .push(item.once.as_ref().map(|k| k.key_digest));
        self.trace_ids.push(item.trace.as_ref().map(|t| t.trace_id));
        self.sent_ats.push(item.sent_at);
        self.due_ats.push(meta.due_at);
        self.deadlines.push(meta.deadline);
        self.task_name_ids.push(meta.task_name_id);
        self.route_ids.push(meta.route_id);
        self.options_ids.push(meta.options_id);
        self.run_limit_ids.push(meta.run_limit_id);
        self.priorities.push(item.priority);
        self.max_attempts.push(item.max_attempts);
        self.classes.push(item.retention_class_id);
        self.deadline_scopes.push(meta.deadline_scope);
        self.inputs.push(item.encoded_input.as_slice());
        self.trace_carriers
            .push(item.trace.as_ref().map(|t| t.trace_carrier.as_str()));
        self.key_texts
            .push(item.once.as_ref().map(|k| k.encoded_key_text.as_slice()));
        self.origins.push(origin_code);
        self.rerun_ofs.push(rerun_of);
        self.rerun_roots.push(rerun_root);
        self.schedule_name_ids.push(schedule_name_id);
        self.fired_bys.push(fired_by);
        self.fire_command_ids.push(fire_command_id);
        self.skipped_befores.push(skipped_before);
        self.fire_times.push(match lineage {
            Some(SendTaskLineage::ScheduleFire(sf)) => Some(sf.fire_time),
            Some(
                SendTaskLineage::Rerun(_)
                | SendTaskLineage::RerunByDurableRun { .. }
                | SendTaskLineage::SentByDurableRun(_)
                | SendTaskLineage::SentByTaskRun { .. },
            )
            | None => None,
        });
        self.aq_arrives_ats.push(row.arrives_at);
        self.aq_parked_ats.push(row.parked_at);
        self.aq_wait_seqs.push(row.limit_wait_seq);
        self.aq_states.push(row.state);
    }
}

struct PreparedInsertRow {
    item_index: usize,
    entry_due_at: DateTime<Utc>,
    arrives_at: Option<DateTime<Utc>>,
    parked_at: Option<DateTime<Utc>>,
    limit_wait_seq: Option<i64>,
    state: i16,
    disposition: SendLimitDisposition,
}

async fn wait_for_replication_autocommit(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<(), SendTaskError> {
    let _ = read_on(
        conn,
        log,
        &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    Ok(())
}

fn validate_route_priority_batch(items: &[PreparedTaskSend]) -> Result<(), SendTaskError> {
    if items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }
    Ok(())
}

fn decode_task_registrations(
    task_rows: &[perennial_core_db::db::Row],
) -> Result<HashMap<String, RegisteredTaskMeta>, SendTaskError> {
    let mut task_map: HashMap<String, RegisteredTaskMeta> = HashMap::with_capacity(task_rows.len());
    for row in task_rows {
        let (name, meta) = task_registration_of_row(row)?;
        task_map.insert(name, meta);
    }
    Ok(task_map)
}

/// The task name and the registration of one row of
/// [`LOAD_TASK_REGISTRATIONS`]. Pure.
///
/// Errors: a column that does not decode, and a run limit whose columns break
/// their CHECKs (see [`RegisteredRunLimit::of_columns`]).
fn task_registration_of_row(
    row: &perennial_core_db::db::Row,
) -> Result<(String, RegisteredTaskMeta), BrokerError> {
    let statement = &LOAD_TASK_REGISTRATIONS;
    let name: String = column(row, statement, "name")?;
    let run_limit_id: Option<i32> = column(row, statement, "run_limit_id")?;
    let run_limit_scope: Option<i16> = column(row, statement, "run_limit_scope")?;
    let run_limit_name: Option<String> = column(row, statement, "run_limit_name")?;
    let run_limit_key_field: Option<String> = column(row, statement, "run_limit_key_field")?;
    let run_limit = RegisteredRunLimit::of_columns(
        &format!("task {name:?}"),
        RegisteredLimitColumns {
            run_limit_id,
            scope: run_limit_scope,
            name: run_limit_name.as_deref(),
            key_field: run_limit_key_field.as_deref(),
        },
    )?;
    let meta = RegisteredTaskMeta {
        task_name_id: column(row, statement, "task_name_id")?,
        kind: column(row, statement, "kind")?,
        queue_id: column(row, statement, "queue_id")?,
        execution_mode: column(row, statement, "execution_mode")?,
        options_id: column(row, statement, "options_id")?,
        run_limit,
    };
    Ok((name, meta))
}

fn decode_override_queues(
    queue_rows: &[perennial_core_db::db::Row],
) -> Result<HashMap<String, i16>, SendTaskError> {
    let mut queue_by_name: HashMap<String, i16> = HashMap::with_capacity(queue_rows.len());
    for row in queue_rows {
        let qname: String = column(row, &LOAD_QUEUES_BY_NAME, "name").map_err(BrokerError::from)?;
        let qid: i16 = column(row, &LOAD_QUEUES_BY_NAME, "queue_id").map_err(BrokerError::from)?;
        queue_by_name.insert(qname, qid);
    }
    Ok(queue_by_name)
}

type RoutePriorityKeys = (BTreeSet<(i16, i16)>, Vec<(i16, i16, i16)>);

fn resolve_route_keys(
    items: &[PreparedTaskSend],
    task_map: &HashMap<String, RegisteredTaskMeta>,
    queue_by_name: &HashMap<String, i16>,
) -> Result<RoutePriorityKeys, SendTaskError> {
    let mut needed_route_pairs: BTreeSet<(i16, i16)> = BTreeSet::new();
    let mut item_route_keys: Vec<(i16, i16, i16)> = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        let Some(meta) = task_map.get(&item.task_name) else {
            return Err(SendTaskError::TaskNotRegistered {
                item_index: idx,
                task_name: item.task_name.clone(),
            });
        };
        if meta.kind != 1 {
            return Err(SendTaskError::TaskNotQueued {
                item_index: idx,
                task_name: item.task_name.clone(),
            });
        }
        let (Some(default_queue_id), Some(execution_mode)) = (meta.queue_id, meta.execution_mode)
        else {
            return Err(SendTaskError::TaskNotQueued {
                item_index: idx,
                task_name: item.task_name.clone(),
            });
        };
        let effective_queue_id = match &item.queue_override {
            None => default_queue_id,
            Some(qname) => match queue_by_name.get(qname).copied() {
                Some(qid) => qid,
                None => {
                    return Err(SendTaskError::QueueNotRegistered {
                        item_index: idx,
                        queue_name: qname.clone(),
                    });
                }
            },
        };
        needed_route_pairs.insert((effective_queue_id, execution_mode));
        item_route_keys.push((effective_queue_id, execution_mode, item.priority));
    }
    Ok((needed_route_pairs, item_route_keys))
}

fn decode_route_pairs(
    route_rows: &[perennial_core_db::db::Row],
    item_route_keys: Vec<(i16, i16, i16)>,
    items: &[PreparedTaskSend],
) -> Result<BTreeSet<(i32, i16)>, SendTaskError> {
    let mut route_map: HashMap<(i16, i16), i32> = HashMap::with_capacity(route_rows.len());
    for row in route_rows {
        let qid: i16 = column(row, &LOAD_ATTEMPT_ROUTES, "queue_id").map_err(BrokerError::from)?;
        let mode_code: i16 =
            column(row, &LOAD_ATTEMPT_ROUTES, "execution_mode").map_err(BrokerError::from)?;
        let rid: i32 = column(row, &LOAD_ATTEMPT_ROUTES, "route_id").map_err(BrokerError::from)?;
        route_map.insert((qid, mode_code), rid);
    }
    let mut pairs: BTreeSet<(i32, i16)> = BTreeSet::new();
    for (idx, (qid, mode_code, priority)) in item_route_keys.into_iter().enumerate() {
        let Some(route_id) = route_map.get(&(qid, mode_code)).copied() else {
            return Err(SendTaskError::QueueNotServedForTaskMode {
                item_index: idx,
                task_name: items[idx].task_name.clone(),
                queue_id: qid,
                execution_mode: mode_code,
            });
        };
        pairs.insert((route_id, priority));
    }
    Ok(pairs)
}

/// Pre-inserts `(route_id, priority)` pairs into `perennial_route_priorities` in
/// autocommit on `pool` BEFORE a caller transaction runs inline sends/batches,
/// so the caller's transaction never inserts into shared route-priority rows.
///
/// Missing tasks, non-queued tasks, unknown queues, or unserved routes are
/// validated cleanly here before the caller transaction touches any row.
pub(crate) async fn ensure_route_priorities_for_items(
    pool: &CorePool,
    log: StatementLog,
    items: &[PreparedTaskSend],
) -> Result<Vec<(i32, i16)>, SendTaskError> {
    validate_route_priority_batch(items)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_TASK_REGISTRATIONS, deadline).await?;
    let unique_task_names = unique_task_names(items);
    let task_rows = read_on(
        &mut conn,
        log,
        &LOAD_TASK_REGISTRATIONS
            .bind()
            .value(&unique_task_names)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let task_map = decode_task_registrations(&task_rows)?;
    let unique_override_queues = unique_override_queues(items);
    let queue_by_name = if unique_override_queues.is_empty() {
        HashMap::new()
    } else {
        let queue_rows = read_on(
            &mut conn,
            log,
            &LOAD_QUEUES_BY_NAME
                .bind()
                .value(&unique_override_queues)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        decode_override_queues(&queue_rows)?
    };
    let (needed_route_pairs, item_route_keys) =
        resolve_route_keys(items, &task_map, &queue_by_name)?;
    let pair_queues: Vec<i16> = needed_route_pairs.iter().map(|(q, _)| *q).collect();
    let pair_modes: Vec<i16> = needed_route_pairs.iter().map(|(_, m)| *m).collect();
    let route_rows = read_on(
        &mut conn,
        log,
        &LOAD_ATTEMPT_ROUTES
            .bind()
            .value(&pair_queues)
            .value(&pair_modes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let pairs = decode_route_pairs(&route_rows, item_route_keys, items)?;
    let rp_routes: Vec<i32> = pairs.iter().map(|(r, _)| *r).collect();
    let rp_priorities: Vec<i16> = pairs.iter().map(|(_, p)| *p).collect();
    let bound = UPSERT_ROUTE_PRIORITIES
        .bind()
        .value(&rp_routes)
        .value(&rp_priorities)
        .finish();
    log.log(&UPSERT_ROUTE_PRIORITIES);
    let _ = conn
        .execute(&bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(pairs.into_iter().collect())
}

/// Ensures `(route_id, priority)` pairs in `perennial_route_priorities` directly
/// inside the open transaction `tx` (used by database-step caller operations
/// so an isolated child with a single-connection pool never checks out a
/// second connection).
pub(crate) async fn ensure_route_priorities_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedTaskSend],
    deadline: WorkDeadline,
) -> Result<Vec<(i32, i16)>, SendTaskError> {
    validate_route_priority_batch(items)?;
    let unique_task_names = unique_task_names(items);
    let task_rows = query_in(
        tx,
        log,
        &LOAD_TASK_REGISTRATIONS
            .bind()
            .value(&unique_task_names)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let task_map = decode_task_registrations(&task_rows)?;
    let unique_override_queues = unique_override_queues(items);
    let queue_by_name = if unique_override_queues.is_empty() {
        HashMap::new()
    } else {
        let queue_rows = query_in(
            tx,
            log,
            &LOAD_QUEUES_BY_NAME
                .bind()
                .value(&unique_override_queues)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        decode_override_queues(&queue_rows)?
    };
    let (needed_route_pairs, item_route_keys) =
        resolve_route_keys(items, &task_map, &queue_by_name)?;
    let pair_queues: Vec<i16> = needed_route_pairs.iter().map(|(q, _)| *q).collect();
    let pair_modes: Vec<i16> = needed_route_pairs.iter().map(|(_, m)| *m).collect();
    let route_rows = query_in(
        tx,
        log,
        &LOAD_ATTEMPT_ROUTES
            .bind()
            .value(&pair_queues)
            .value(&pair_modes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let pairs = decode_route_pairs(&route_rows, item_route_keys, items)?;
    let rp_routes: Vec<i32> = pairs.iter().map(|(r, _)| *r).collect();
    let rp_priorities: Vec<i16> = pairs.iter().map(|(_, p)| *p).collect();
    let bound = UPSERT_ROUTE_PRIORITIES
        .bind()
        .value(&rp_routes)
        .value(&rp_priorities)
        .finish();
    let _ = execute_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(pairs.into_iter().collect())
}

async fn send_items_in_tx_with_lineage(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    items: &[PreparedTaskSend],
    lineages: Option<&[Option<SendTaskLineage>]>,
    mode: SendMode,
) -> Result<SendTaskBatchAnswer, SendTaskError> {
    if items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_CLOCK_AND_SETTINGS, deadline).await?;
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    let applied =
        match apply_send_items_of_own_tx(&mut tx, log, items, lineages, mode, deadline).await {
            Ok(applied) => applied,
            Err(err) => {
                let needs_replication_wait = matches!(err, SendTaskError::KeyConflict { .. });
                let _ = roll_back(tx, deadline).await;
                if needs_replication_wait {
                    wait_for_replication_autocommit(&mut conn, log, deadline).await?;
                }
                return Err(err);
            }
        };

    commit_send_tx(tx, deadline).await?;

    if applied.owes_notices() {
        drain.after_commit();
    }

    Ok(applied.answer)
}

/// Applies `items` in the transaction of the send alone, which holds the call lock from its first
/// statement ([`CallLock`]).
async fn apply_send_items_of_own_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedTaskSend],
    lineages: Option<&[Option<SendTaskLineage>]>,
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<AppliedSendBatch, SendTaskError> {
    let call_lock = items.first().map_or(CallLock::NotAsked, |first| {
        CallLock::Asked(first.task_run_id)
    });
    apply_send_items_with_lineage_on_tx(tx, log, items, lineages, mode, call_lock, deadline).await
}

/// Applies `items` inside an already-open `READ COMMITTED` transaction `tx`
/// without committing or rolling back `tx`.
///
/// The caller owns transaction commit/rollback (or `SAVEPOINT` rollback).
pub(crate) async fn apply_send_items_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedTaskSend],
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<AppliedSendBatch, SendTaskError> {
    apply_send_items_with_lineage_on_tx(tx, log, items, None, mode, CallLock::NotAsked, deadline)
        .await
}

/// Applies one task rerun (`origin = 3`) inside an already-open `READ COMMITTED`
/// transaction `tx`, sharing the full send lock order, run-limit arrival,
/// idempotency key resolution, and feed-event pairing.
pub(crate) async fn apply_rerun_item_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &PreparedTaskSend,
    lineage: RerunLineage,
    origin: crate::broker::outbox::HeldCallOrigin,
    mode: SendMode,
    deadline: WorkDeadline,
) -> Result<AppliedSendBatch, SendTaskError> {
    let lineages = [Some(origin.rerun_send_lineage(lineage))];
    apply_send_items_with_lineage_on_tx(
        tx,
        log,
        std::slice::from_ref(item),
        Some(&lineages),
        mode,
        CallLock::NotAsked,
        deadline,
    )
    .await
}

/// Applies one scheduled task fire (`origin = 2`) inside an already-open
/// `READ COMMITTED` transaction `tx`, sharing range admission, run-limit arrival,
/// `perennial_task_runs` + feed event kind 1 insert, `perennial_attempt_queue` insert,
/// and route notice delivery.
pub(crate) async fn apply_schedule_fire_item_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &PreparedTaskSend,
    lineage: ScheduleFireLineage,
    deadline: WorkDeadline,
) -> Result<AppliedSendBatch, SendTaskError> {
    let lineages = [Some(SendTaskLineage::ScheduleFire(lineage))];
    // Schedule fire IDs carry the slot fire_time rather than client wall clock,
    // so SendMode::Repeat bypasses MAX_CLIENT_CLOCK_SKEW while keeping full
    // perennial_id_range_admit enforcement.
    apply_send_items_with_lineage_on_tx(
        tx,
        log,
        std::slice::from_ref(item),
        Some(&lineages),
        SendMode::Repeat,
        CallLock::NotAsked,
        deadline,
    )
    .await
}

/// The first answer of a task send whose key names its own pre-assigned run:
/// the existing run's stored send facts, as `Sent`.
///
/// Rule: the pre-assigned run id is the identity of a call. Two calls with
/// the same pre-assigned run id are the same call by definition, so both
/// answer the stored first answer `Sent` (never `Replayed`).
async fn own_replayed_send_outcome_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &PreparedTaskSend,
    deadline: WorkDeadline,
) -> Result<SendItemOutcome, SendTaskError> {
    let bound = REPLAYED_OWN_SEND_OUTCOME
        .bind()
        .value(&item.task_run_id)
        .value(&item.retention_class_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(row) = rows.first() else {
        return Err(ContractBreach::row_missing(
            format!("task run {}, which its key names,", item.task_run_id),
            "perennial_task_runs",
        )
        .into());
    };
    let stmt = &REPLAYED_OWN_SEND_OUTCOME;
    let facts = TaskAnswerFacts {
        answer_due_at: column(row, stmt, "answer_due_at").map_err(BrokerError::from)?,
        deadline: column(row, stmt, "deadline").map_err(BrokerError::from)?,
        route_id: column(row, stmt, "route_id").map_err(BrokerError::from)?,
        run_limit_id: column(row, stmt, "run_limit_id").map_err(BrokerError::from)?,
        answer_limit_kind: column(row, stmt, "answer_limit_kind").map_err(BrokerError::from)?,
        answer_limit_wait_seq: column(row, stmt, "answer_limit_wait_seq")
            .map_err(BrokerError::from)?,
        answer_limit_arrives_at: column(row, stmt, "answer_limit_arrives_at")
            .map_err(BrokerError::from)?,
    };
    send_outcome_of_answer_facts(item.task_run_id, facts)
}

/// The stored first-answer facts of a task run, as the send insert wrote them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TaskAnswerFacts {
    pub(crate) answer_due_at: Option<DateTime<Utc>>,
    pub(crate) deadline: Option<DateTime<Utc>>,
    pub(crate) route_id: Option<i32>,
    pub(crate) run_limit_id: Option<i32>,
    pub(crate) answer_limit_kind: Option<i16>,
    pub(crate) answer_limit_wait_seq: Option<i64>,
    pub(crate) answer_limit_arrives_at: Option<DateTime<Utc>>,
}

/// The first `Sent` answer of a task run from the stored answer facts.
///
/// Errors: [`SendTaskError::Broker`] with [`BrokerError::ReadContract`] when the
/// answer facts are absent or outside their closed shape. A missing fact is
/// never rebuilt from mutable queue state.
pub(crate) fn send_outcome_of_answer_facts(
    task_run_id: Uuid,
    facts: TaskAnswerFacts,
) -> Result<SendItemOutcome, SendTaskError> {
    let missing =
        |fact: &str| ContractBreach::fact_missing(format!("task run {task_run_id}"), fact);
    let answer_due_at = facts
        .answer_due_at
        .ok_or_else(|| missing("due time in its first answer"))?;
    let route_id = facts
        .route_id
        .ok_or_else(|| missing("route in its first answer"))?;
    let kind = facts
        .answer_limit_kind
        .ok_or_else(|| missing("limit kind in its first answer"))?;
    let limit = match (kind, facts.run_limit_id) {
        (1, None) => SendLimitDisposition::Unlimited,
        (2, Some(run_limit_id)) => SendLimitDisposition::HoldsPlace {
            run_limit_id,
            may_run_from: answer_due_at,
        },
        (3, Some(run_limit_id)) => {
            let wait_seq = facts
                .answer_limit_wait_seq
                .ok_or_else(|| missing("wait sequence in its first answer WaitingForPlace"))?;
            SendLimitDisposition::WaitingForPlace {
                run_limit_id,
                wait_seq,
            }
        }
        (4, Some(run_limit_id)) => {
            let arrives_at = facts
                .answer_limit_arrives_at
                .ok_or_else(|| missing("arrival time in its first answer ArrivesWhenDue"))?;
            SendLimitDisposition::ArrivesWhenDue {
                run_limit_id,
                arrives_at,
            }
        }
        _ => {
            return Err(ContractBreach::impossible(
                format!("task run {task_run_id}"),
                format!(
                    "its first answer has the limit kind {kind} with the run limit {:?}",
                    facts.run_limit_id
                ),
            )
            .into())
        }
    };
    Ok(SendItemOutcome::Sent {
        task_run_id,
        due_at: answer_due_at,
        deadline: facts.deadline,
        route_id,
        limit,
    })
}

pub(crate) async fn apply_send_items_with_lineage_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedTaskSend],
    lineages: Option<&[Option<SendTaskLineage>]>,
    mode: SendMode,
    call_lock: CallLock,
    deadline: WorkDeadline,
) -> Result<AppliedSendBatch, SendTaskError> {
    if items.is_empty() {
        return Err(SendValidationError::BatchEmpty.into());
    }
    if items.len() > BATCH_ITEM_MAXIMUM {
        return Err(SendValidationError::BatchOverMaximum {
            count: items.len(),
            maximum: BATCH_ITEM_MAXIMUM,
        }
        .into());
    }
    // Re-verify intra-batch key uniqueness .
    {
        let mut seen: HashMap<Uuid, usize> = HashMap::new();
        for (idx, item) in items.iter().enumerate() {
            if let Some(once) = &item.once {
                if let Some(&first_index) = seen.get(&once.key_digest) {
                    return Err(SendValidationError::KeyRepeatedInBatch {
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
    let first_id = match call_lock {
        CallLock::Asked(first_id) => Some(first_id),
        CallLock::NotAsked => None,
    };
    let bound = READ_CLOCK_AND_SETTINGS
        .bind()
        .value(&LOCK_NS_CALL)
        .value(&first_id)
        .finish();
    let clock_rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let clock_row = one_row(clock_rows, &READ_CLOCK_AND_SETTINGS).map_err(BrokerError::from)?;
    let db_now = CallClock {
        transaction_start: column(&clock_row, &READ_CLOCK_AND_SETTINGS, "db_now")
            .map_err(BrokerError::from)?,
        called_at: column(&clock_row, &READ_CLOCK_AND_SETTINGS, "called_at")
            .map_err(BrokerError::from)?,
    };
    let stored_value_limit_opt: Option<i64> =
        column(&clock_row, &READ_CLOCK_AND_SETTINGS, "stored_value_limit")
            .map_err(BrokerError::from)?;
    let stored_limit = stored_limit_of(stored_value_limit_opt)?;

    let resolved_times = resolve_item_timings(items, mode, db_now, stored_limit)?;

    // 2. Validate retention classes & admit period partition ranges (NS 1213354825).
    let unique_classes: Vec<i16> = items
        .iter()
        .map(|item| item.retention_class_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let classes = load_classes_in(tx, log, &unique_classes, deadline).await?;
    let class_kinds: HashMap<i16, (i16, i16)> = classes
        .iter()
        .map(|(&id, class)| (id, (class.family.as_i16(), class.meta.kind_code())))
        .collect();

    let PeriodRequests {
        indexes: period_indexes,
        classes: period_classes,
        ids: period_ids,
    } = period_requests(items, &class_kinds)?;
    let forever = forever_classes(&class_kinds);
    let family = perennial_core_model::core::declarations::RetentionFamily::Task;
    let unopened = unopened_forever_classes_in(tx, log, family, &forever, deadline).await?;
    refuse_unopened_classes(items, &unopened)?;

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
        let mut item_range_ids: HashMap<usize, i32> = HashMap::with_capacity(range_rows.len());
        let mut unique_ranges: BTreeSet<i32> = BTreeSet::new();
        for row in &range_rows {
            let item_idx_i32: i32 =
                column(row, &RESOLVE_PERIOD_RANGES, "item_index").map_err(BrokerError::from)?;
            let item_idx: usize =
                count_column(RESOLVE_PERIOD_RANGES.name(), "item_index", item_idx_i32)
                    .map_err(BrokerError::from)?;
            let range_id: Option<i32> =
                column(row, &RESOLVE_PERIOD_RANGES, "range_id").map_err(BrokerError::from)?;
            let Some(rid) = range_id else {
                return Err(SendTaskError::IdRangeNotOpen {
                    item_index: item_idx,
                    retention_class_id: items[item_idx].retention_class_id,
                    range_id: None,
                });
            };
            item_range_ids.insert(item_idx, rid);
            unique_ranges.insert(rid);
        }

        let sorted_ranges: Vec<i32> = unique_ranges.into_iter().collect();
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
            return Err(range_not_open(items, &item_range_ids, &not_open_set));
        }
    }

    // 3. Read task registrations, queue overrides, and attempt claim routes.
    let unique_task_names = unique_task_names(items);
    let task_rows = query_in(
        tx,
        log,
        &LOAD_TASK_REGISTRATIONS
            .bind()
            .value(&unique_task_names)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let task_map = decode_task_registrations(&task_rows)?;

    let unique_override_queues = unique_override_queues(items);
    let mut queue_by_name: HashMap<String, i16> = HashMap::new();
    if !unique_override_queues.is_empty() {
        let queue_rows = query_in(
            tx,
            log,
            &LOAD_QUEUES_BY_NAME
                .bind()
                .value(&unique_override_queues)
                .finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        for row in &queue_rows {
            let qname: String =
                column(row, &LOAD_QUEUES_BY_NAME, "name").map_err(BrokerError::from)?;
            let qid: i16 =
                column(row, &LOAD_QUEUES_BY_NAME, "queue_id").map_err(BrokerError::from)?;
            queue_by_name.insert(qname, qid);
        }
    }

    let (prelim, needed_route_pairs) = bind_registrations(items, &task_map, &queue_by_name)?;

    let pair_queues: Vec<i16> = needed_route_pairs.iter().map(|(q, _)| *q).collect();
    let pair_modes: Vec<i16> = needed_route_pairs.iter().map(|(_, m)| *m).collect();
    let route_rows = query_in(
        tx,
        log,
        &LOAD_ATTEMPT_ROUTES
            .bind()
            .value(&pair_queues)
            .value(&pair_modes)
            .finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut route_map: HashMap<(i16, i16), i32> = HashMap::with_capacity(route_rows.len());
    for row in &route_rows {
        let qid: i16 = column(row, &LOAD_ATTEMPT_ROUTES, "queue_id").map_err(BrokerError::from)?;
        let mode_code: i16 =
            column(row, &LOAD_ATTEMPT_ROUTES, "execution_mode").map_err(BrokerError::from)?;
        let rid: i32 = column(row, &LOAD_ATTEMPT_ROUTES, "route_id").map_err(BrokerError::from)?;
        route_map.insert((qid, mode_code), rid);
    }

    let resolved = bind_routes(items, resolved_times, prelim, &route_map)?;

    // 4. Acquire limit-key advisory locks (NS 1213354828) in ascending lock-key
    //    order for non-delayed limited items BEFORE any in-flight row lock/write.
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
            &ACQUIRE_LIMIT_KEY_LOCKS_FOR_SEND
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

    // 5. Upsert perennial_route_priorities ascending (route_id, priority) BEFORE
    //    touching perennial_idempotency_keys.
    //    Inline caller transactions pre-insert these in autocommit before BEGIN.
    let route_priority_pairs: BTreeSet<(i32, i16)> = resolved
        .iter()
        .map(|r| (r.route_id, items[r.index].priority))
        .collect();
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

    // 6. Process keyed sends in strictly ascending key_digest order.
    let mut keyed_by_digest: BTreeMap<Uuid, usize> = BTreeMap::new();
    for (idx, item) in items.iter().enumerate() {
        if let Some(once) = &item.once {
            keyed_by_digest.insert(once.key_digest, idx);
        }
    }

    let mut outcomes: Vec<Option<SendItemOutcome>> = vec![None; items.len()];
    let mut replayed_count: usize = 0;
    if !keyed_by_digest.is_empty() {
        let mut ins_digests = Vec::with_capacity(keyed_by_digest.len());
        let mut ins_subjects = Vec::with_capacity(keyed_by_digest.len());
        let mut ins_requests = Vec::with_capacity(keyed_by_digest.len());
        let mut ins_keeps: Vec<Option<i64>> = Vec::with_capacity(keyed_by_digest.len());
        for (&digest, &idx) in &keyed_by_digest {
            let item = &items[idx];
            if let Some(once) = &item.once {
                ins_digests.push(digest);
                ins_subjects.push(item.task_run_id);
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
            each_met_key_locked(
                LOCK_CONFLICTING_KEYS.name(),
                conflicting_digests.len(),
                locked_rows.len(),
            )?;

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

                // The same call again, by its pre-assigned run id: it answers its own run in every
                // state of the key. Its first reply can be lost, and its run can have ended and its
                // key expired before it comes again.
                let same_call =
                    existing_request == item.request_digest && existing_subject == item.task_run_id;
                if still_active || same_call {
                    if existing_request == item.request_digest {
                        if same_call {
                            let own =
                                own_replayed_send_outcome_in_tx(tx, log, item, deadline).await?;
                            if outcomes[idx].replace(own).is_none() {
                                replayed_count += 1;
                            }
                        } else {
                            let replayed_end = ReplayedRunEnd::decode_row(
                                LOCK_CONFLICTING_KEYS.name(),
                                if key_state == 2 { end_kind } else { None },
                            )?;
                            let replayed = SendItemOutcome::Replayed {
                                task_run_id: existing_subject,
                                end_kind: replayed_end,
                                kept_until: if key_state == 2 { expires_at } else { None },
                            };
                            if outcomes[idx].replace(replayed).is_none() {
                                replayed_count += 1;
                            }
                        }
                    } else {
                        let existing_end_kind = ReplayedRunEnd::decode_row(
                            LOCK_CONFLICTING_KEYS.name(),
                            if key_state == 2 { end_kind } else { None },
                        )?;
                        return Err(SendTaskError::KeyConflict {
                            item_index: idx,
                            key_digest: digest,
                            existing_task_run_id: existing_subject,
                            existing_end_kind,
                            kept_until: if key_state == 2 { expires_at } else { None },
                        });
                    }
                } else if let Some(once) = &item.once {
                    // Key ended and its keep window has elapsed (including keep = 0):
                    // move the key row to the new task run.
                    move_digests.push(digest);
                    move_subjects.push(item.task_run_id);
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

    // 7. Pure replay shortcut: wait for synchronous replication before answering.
    if replayed_count == items.len() {
        let _ = query_in(
            tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let ordered: Vec<SendItemOutcome> = outcomes.into_iter().flatten().collect();
        return Ok(AppliedSendBatch {
            answer: SendTaskBatchAnswer { items: ordered },
            all_replayed: true,
            notice_routes: Vec::new(),
            state7_drained: 0,
            to_arrive: RunsToArrive::NoneWaits,
        });
    }

    // 8. Arrive the due state-7 entries of each touched non-delayed limit key,
    //    then every non-replayed item in batch order.
    let arriving: Vec<NewRun> = resolved
        .iter()
        .filter(|r| outcomes[r.index].is_none() && !r.is_delayed)
        .filter_map(|r| {
            let (run_limit_id, limit_key_digest) = r.run_limit_id.zip(r.limit_key_digest)?;
            let item = &items[r.index];
            Some(NewRun {
                run_id: item.task_run_id,
                retention_class_id: item.retention_class_id,
                run_limit_id,
                limit_key_digest,
            })
        })
        .collect();
    let touched_direct_keys: BTreeSet<(i32, Uuid)> = arriving
        .iter()
        .map(|run| (run.run_limit_id, run.limit_key_digest))
        .collect();
    let state7_drained =
        arrive_due_entries_of_keys(tx, log, &touched_direct_keys, deadline).await?;
    let arrivals = arrive_new_runs(tx, log, NewRunKind::TaskRuns, &arriving, deadline).await?;

    let mut to_insert: Vec<PreparedInsertRow> =
        Vec::with_capacity(items.len().saturating_sub(replayed_count));
    let mut routes_with_state1: BTreeSet<i32> = BTreeSet::new();

    for r in &resolved {
        if outcomes[r.index].is_some() {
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
                    state: 1,
                    disposition: SendLimitDisposition::Unlimited,
                });
            }
            (Some(run_limit_id), Some(_limit_key_digest)) if r.is_delayed => {
                to_insert.push(PreparedInsertRow {
                    item_index: r.index,
                    entry_due_at: r.due_at,
                    arrives_at: Some(r.due_at),
                    parked_at: Some(db_now.transaction_start),
                    limit_wait_seq: None,
                    state: 7,
                    disposition: SendLimitDisposition::ArrivesWhenDue {
                        run_limit_id,
                        arrives_at: r.due_at,
                    },
                });
            }
            (Some(run_limit_id), Some(limit_key_digest)) => {
                match arrivals.of(item.task_run_id).map_err(BrokerError::from)? {
                    NewRunArrival::Refused => {
                        // `bind_registrations` gives a limited item the id, the
                        // name and the key of its registered limit together.
                        let Some(limit_name) = r.run_limit_name.clone() else {
                            panic!(
                                "task send item {} arrives at run limit {run_limit_id} and holds \
                                 no limit name: the resolve of its registration gives the id, \
                                 the name and the key together",
                                r.index
                            );
                        };
                        let max_open =
                            read_run_limit_max_open(tx, log, run_limit_id, deadline).await?;
                        return Err(SendTaskError::RunLimitFull {
                            item_index: r.index,
                            run_limit_id,
                            limit_name,
                            limit_key_digest,
                            max_open,
                        });
                    }
                    NewRunArrival::Held { from } => {
                        let may_run_from = from.max(r.due_at);
                        routes_with_state1.insert(r.route_id);
                        to_insert.push(PreparedInsertRow {
                            item_index: r.index,
                            entry_due_at: may_run_from,
                            arrives_at: None,
                            parked_at: None,
                            limit_wait_seq: None,
                            state: 1,
                            disposition: SendLimitDisposition::HoldsPlace {
                                run_limit_id,
                                may_run_from,
                            },
                        });
                    }
                    NewRunArrival::Waiting { wait_seq } => {
                        to_insert.push(PreparedInsertRow {
                            item_index: r.index,
                            entry_due_at: r.due_at,
                            arrives_at: None,
                            parked_at: Some(db_now.transaction_start),
                            limit_wait_seq: Some(wait_seq),
                            state: 6,
                            disposition: SendLimitDisposition::WaitingForPlace {
                                run_limit_id,
                                wait_seq,
                            },
                        });
                    }
                }
            }
            _ => {
                return Err(SendTaskError::RunLimitOfDefinitionDiffers {
                    item_index: r.index,
                    task_name: item.task_name.clone(),
                });
            }
        }
    }

    // 9. Batch-insert perennial_task_runs + packed feed event kind 1 in ONE statement.
    let cols = TaskInsertColumns::of(items, &resolved, &to_insert, lineages, &mut outcomes);

    let insert_runs_res = execute_in(
        tx,
        log,
        &INSERT_TASK_RUNS_AND_FEED
            .bind()
            .value(&cols.ids)
            .value(&cols.limit_keys)
            .value(&cols.req_digests)
            .value(&cols.key_digests)
            .value(&cols.trace_ids)
            .value(&cols.sent_ats)
            .value(&cols.due_ats)
            .value(&cols.deadlines)
            .value(&cols.task_name_ids)
            .value(&cols.route_ids)
            .value(&cols.options_ids)
            .value(&cols.run_limit_ids)
            .value(&cols.priorities)
            .value(&cols.max_attempts)
            .value(&cols.classes)
            .value(&cols.deadline_scopes)
            .value(&cols.inputs)
            .value(&cols.trace_carriers)
            .value(&cols.key_texts)
            .value(&cols.origins)
            .value(&cols.rerun_ofs)
            .value(&cols.rerun_roots)
            .value(&cols.schedule_name_ids)
            .value(&cols.fired_bys)
            .value(&cols.fire_command_ids)
            .value(&cols.skipped_befores)
            .value(&cols.sent_by_runs)
            .value(&cols.sent_by_steps)
            .value(&cols.fire_times)
            .value(&cols.answer_due_ats)
            .value(&cols.answer_limit_kinds)
            .value(&cols.answer_limit_wait_seqs)
            .value(&cols.answer_limit_arrives_ats)
            .finish(),
        deadline,
    )
    .await;

    if let Err(failure) = insert_runs_res {
        if is_unique_violation(&failure) {
            let first_id = cols.ids.first().copied().unwrap_or_else(Uuid::nil);
            return Err(SendTaskError::TaskRunIdConflict {
                task_run_id: first_id,
            });
        }
        return Err(BrokerError::from(failure).into());
    }

    let insert_queue_res = execute_in(
        tx,
        log,
        &INSERT_ATTEMPT_QUEUE_BATCH
            .bind()
            .value(&cols.ids)
            .value(&cols.limit_keys)
            .value(&cols.answer_due_ats)
            .value(&cols.aq_arrives_ats)
            .value(&cols.aq_parked_ats)
            .value(&cols.aq_wait_seqs)
            .value(&cols.deadlines)
            .value(&cols.route_ids)
            .value(&cols.task_name_ids)
            .value(&cols.run_limit_ids)
            .value(&cols.priorities)
            .value(&cols.aq_states)
            .value(&cols.classes)
            .value(&cols.origins)
            .finish(),
        deadline,
    )
    .await;

    if let Err(failure) = insert_queue_res {
        if is_unique_violation(&failure) {
            let first_id = cols.ids.first().copied().unwrap_or_else(Uuid::nil);
            return Err(SendTaskError::TaskRunIdConflict {
                task_run_id: first_id,
            });
        }
        return Err(BrokerError::from(failure).into());
    }

    // A single item has no later arrival that can give it a place.
    if to_insert.len() > 1 {
        let waiting = to_insert
            .iter()
            .filter(|row| row.state == 6)
            .map(|row| items[row.item_index].task_run_id)
            .collect();
        let arrived = ArrivedWaiting::TaskRuns(waiting);
        let _promoted = move_promoted_entries_in(tx, log, &arrived, deadline).await?;
    }

    let notice_routes: Vec<i32> = routes_with_state1.into_iter().collect();
    let to_arrive = RunsToArrive::among(to_insert.iter().filter(|row| row.state == 7));
    let notices = SendNotices::of(&notice_routes, to_arrive);
    if !notices.channels.is_empty() {
        let owe = OWE_SEND_NOTICES
            .bind()
            .value(&notices.channels)
            .value(&notices.payloads)
            .finish();
        let _owed = query_in(tx, log, &owe, deadline)
            .await
            .map_err(BrokerError::from)?;
    }

    let mut ordered = Vec::with_capacity(items.len());
    for (idx, outcome) in outcomes.into_iter().enumerate() {
        let outcome = outcome.ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "send_task_batch",
                reason: format!("missing outcome for batch item {idx}"),
            })
        })?;
        ordered.push(outcome);
    }

    Ok(AppliedSendBatch {
        answer: SendTaskBatchAnswer { items: ordered },
        all_replayed: false,
        notice_routes,
        state7_drained,
        to_arrive,
    })
}

/// The most runs of one key that hold a place of the run limit `run_limit_id`.
///
/// Errors: [`SendTaskError::Broker`] for a failed statement or a row that
/// does not fit.
async fn read_run_limit_max_open(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run_limit_id: i32,
    deadline: WorkDeadline,
) -> Result<u32, SendTaskError> {
    let rows = query_in(
        tx,
        log,
        &READ_RUN_LIMIT_MAX_OPEN.bind().value(&run_limit_id).finish(),
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let row = one_row(rows, &READ_RUN_LIMIT_MAX_OPEN).map_err(BrokerError::from)?;
    let max_open: i32 =
        column(&row, &READ_RUN_LIMIT_MAX_OPEN, "max_open").map_err(BrokerError::from)?;
    u32::try_from(max_open).map_err(|_| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: READ_RUN_LIMIT_MAX_OPEN.name(),
            reason: format!("run limit max_open {max_open} is negative"),
        })
        .into()
    })
}

async fn commit_send_tx(tx: Transaction<'_>, deadline: WorkDeadline) -> Result<(), SendTaskError> {
    match tx.commit(deadline).await {
        Ok(()) => Ok(()),
        Err(failure) => match FailedTransactionOutcome::of(&failure) {
            FailedTransactionOutcome::Unknown => Err(SendTaskError::OutcomeUnknown {
                statement: failure.statement(),
                source: failure,
            }),
            FailedTransactionOutcome::NotCommitted => Err(SendTaskError::Broker(failure.into())),
        },
    }
}

pub(crate) fn is_unique_violation(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "23505"
    )
}

#[cfg(test)]
mod tests {
    use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
    use perennial_core_model::core::call_name::CallName;
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::time::Duration;

    use chrono::Duration as ChronoDuration;

    use super::*;
    use crate::broker::partition_maintenance::{close_eligible_ranges, drop_expired_ranges};
    use crate::history::commands::{CloseOptions, DropOptions};
    use crate::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig,
        TaskSendBatch, TaskSendItem,
    };
    use crate::history::identity::uuid7::mint_task_id_at;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_model::core::task::{DeadlineScope, SendOnce};
    use perennial_core_model::core::value_codec::{
        CodecContext, ValueCodec, CODEC_HEADER_CUSTOM, CODEC_HEADER_PLAIN,
    };

    #[test]
    fn a_stored_end_code_reads_as_the_closed_run_end_kind() {
        assert_eq!(
            ReplayedRunEnd::from_stored_code(None),
            Ok(ReplayedRunEnd::NotEnded)
        );
        for kind in RunEndKind::ALL {
            let end = ReplayedRunEnd::from_stored_code(Some(kind.to_db_code()));
            assert_eq!(end, Ok(ReplayedRunEnd::Ended(kind)));
            assert_eq!(
                end.map(ReplayedRunEnd::stored_code),
                Ok(Some(kind.to_db_code()))
            );
        }
        assert_eq!(ReplayedRunEnd::NotEnded.stored_code(), None);
    }

    #[test]
    fn a_stored_end_code_outside_the_closed_set_refuses_the_row_with_statement_and_code() {
        for code in [i16::MIN, -1, 0, 5, i16::MAX] {
            assert_eq!(
                ReplayedRunEnd::from_stored_code(Some(code)),
                Err(UnknownRunEndCode(code))
            );
            match ReplayedRunEnd::decode_row("lock_conflicting_keys", Some(code)) {
                Err(BrokerError::RowDecode(RowDecodeError::Shape { statement, reason })) => {
                    assert_eq!(statement, "lock_conflicting_keys");
                    assert!(reason.contains(&code.to_string()), "{reason}");
                }
                other => panic!("expected a refused row for code {code}, got {other:?}"),
            }
        }
    }

    struct NonceXorCodec(AtomicU8);

    impl NonceXorCodec {
        fn new() -> Self {
            Self(AtomicU8::new(1))
        }
    }

    impl ValueCodec for NonceXorCodec {
        fn encode(&self, plain: &[u8], _ctx: &CodecContext) -> Vec<u8> {
            let nonce = self.0.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
            let mut out = Vec::with_capacity(plain.len() + 1);
            out.push(nonce);
            out.extend(plain.iter().map(|b| b ^ nonce));
            out
        }

        fn decode(&self, stored: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
            let (&nonce, body) = stored.split_first()?;
            Some(body.iter().map(|b| b ^ nonce).collect())
        }
    }

    /// The owed rows of the doorbell channel of `route_id`.
    async fn owed_doorbells(fx: &TaskSendFixture, route_id: i32) -> i64 {
        sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
        )
        .bind(format!("perennial_route_{route_id}"))
        .fetch_one(&fx.pool)
        .await
        .expect("count the owed doorbells")
    }

    /// The route of a sent item.
    fn sent_route(answer: SendTaskAnswer) -> i32 {
        match answer.item {
            SendItemOutcome::Sent { route_id, .. } => route_id,
            other => panic!("expected Sent, got {other:?}"),
        }
    }

    /// A send that drains through the pump of its open pools sends the
    /// doorbell that its commit owes: once the pump is idle, the outbox
    /// holds no row of its route. A send that names `LeaveInOutbox` keeps
    /// its doorbell in the outbox.
    #[tokio::test]
    async fn a_send_that_drains_sends_its_doorbell_and_one_that_leaves_it_keeps_it_owed() {
        let fx = TaskSendFixture::new().await;
        let handle = crate::test_support::core_handle(fx.pool.url());
        let open = handle.pools().expect("the pools open");
        let config = PrepareSendConfig::default();
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        let drained = prepare_task_send(&item, &config).expect("prepare the drained send");
        let answer = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::Pump(&open),
            &drained,
            SendMode::Fresh,
        )
        .await
        .expect("the drained send commits");
        let route_id = sent_route(answer);
        crate::test_support::owed_notices::pump_until_idle(open.notices()).await;
        assert_eq!(owed_doorbells(&fx, route_id).await, 0);

        let kept = prepare_task_send(&item, &config).expect("prepare the kept send");
        let answer = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &kept,
            SendMode::Fresh,
        )
        .await
        .expect("the kept send commits");
        assert_eq!(sent_route(answer), route_id);
        assert_eq!(owed_doorbells(&fx, route_id).await, 1);
        let _closed = handle.close().await;
    }

    #[tokio::test]
    async fn plain_send_writes_task_run_queue_feed_event_notice_and_route_priority() {
        let fx = TaskSendFixture::new().await;
        let trace_id = Uuid::new_v4();
        let mut item =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"x":42}"#.to_vec());
        item.priority = 37;
        item.max_attempts = 4;
        item.trace = Some(crate::history::enqueue::TaskSendTrace {
            trace_id,
            trace_carrier: r#"{"traceparent":"00-abc-def-01"}"#.to_owned(),
        });

        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();
        let answer = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("plain send commits");

        let (task_run_id, route_id) = match answer.item {
            SendItemOutcome::Sent {
                task_run_id,
                route_id,
                limit,
                ..
            } => {
                assert_eq!(limit, SendLimitDisposition::Unlimited);
                (task_run_id, route_id)
            }
            other => panic!("expected Sent, got {other:?}"),
        };
        assert_eq!(task_run_id, prepared.task_run_id);

        // Verify perennial_task_runs row.
        let run_row = sql::query(
            "SELECT origin, invocation, priority, max_attempts, trace_id, trace_carrier, input \
             FROM perennial.perennial_task_runs \
             WHERE id = $1 AND retention_class_id = $2",
        )
        .bind(task_run_id)
        .bind(fx.period_14d_class)
        .fetch_one(&fx.pool)
        .await
        .expect("task run row exists");
        assert_eq!(run_row.get::<_, i16>("origin"), 1);
        assert_eq!(run_row.get::<_, i16>("invocation"), 1);
        assert_eq!(run_row.get::<_, i16>("priority"), 37);
        assert_eq!(run_row.get::<_, i16>("max_attempts"), 4);
        assert_eq!(run_row.get::<_, Option<Uuid>>("trace_id"), Some(trace_id));
        let stored_input: Vec<u8> = run_row.get("input");
        assert_eq!(stored_input[0], CODEC_HEADER_PLAIN);
        assert_eq!(&stored_input[1..], br#"{"x":42}"#);

        // Verify perennial_attempt_queue row.
        let q_row = sql::query(
            "SELECT state, route_id, priority, attempt, claims \
             FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
        )
        .bind(task_run_id)
        .fetch_one(&fx.pool)
        .await
        .expect("attempt queue row exists");
        assert_eq!(q_row.get::<_, i16>("state"), 1);
        assert_eq!(q_row.get::<_, i32>("route_id"), route_id);
        assert_eq!(q_row.get::<_, i16>("priority"), 37);
        assert_eq!(q_row.get::<_, i16>("attempt"), 1);
        assert_eq!(q_row.get::<_, i16>("claims"), 0);

        // Verify packed feed event kind 1 in perennial_feed_pending.
        let feed_row =
            sql::query("SELECT event_count, events FROM perennial.perennial_feed_pending")
                .fetch_one(&fx.pool)
                .await
                .expect("feed pending row exists");
        assert_eq!(feed_row.get::<_, i16>("event_count"), 1);
        let events: Vec<u8> = feed_row.get("events");
        assert_eq!(events.len(), 58);
        assert_eq!(&events[0..2], &1_i16.to_be_bytes());
        assert_eq!(&events[2..18], task_run_id.as_bytes());
        let _typed = crate::feed::support::assert_pending_events_known(fx.pool.url()).await;

        // Verify owed notice on perennial_route_<route_id>.
        let expected_channel = format!("perennial_route_{route_id}");
        let notice_payload: String = sql::query_scalar(
            "SELECT payload FROM perennial.perennial_notice_outbox WHERE channel = $1",
        )
        .bind(&expected_channel)
        .fetch_one(&fx.pool)
        .await
        .expect("owed route notice exists");
        assert_eq!(notice_payload, "send");

        // Verify perennial_route_priorities pair upserted.
        let pair_exists: bool = sql::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM perennial.perennial_route_priorities WHERE route_id = $1 AND priority = 37 \
             )",
        )
        .bind(route_id)
        .fetch_one(&fx.pool)
        .await
        .expect("check route priority pair");
        assert!(pair_exists);
    }

    /// A send whose reply was lost comes again with its own ids, after its run
    /// ended and its key expired with it: it is the same call, so it gets its
    /// first answer. Another call with the key starts a run of its own.
    #[tokio::test]
    async fn a_keyed_send_that_comes_again_after_its_run_ended_gets_its_first_answer() {
        let fx = TaskSendFixture::new().await;
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.once = Some(SendOnce::new("kept-until-the-end", 0).unwrap());
        let config = PrepareSendConfig::default();
        let prepared = prepare_task_send(&item, &config).unwrap();
        let drain = NoticeDrain::LeaveInOutbox;
        let mode = SendMode::Fresh;
        let first = send_task(&fx.core, StatementLog::Off, drain, &prepared, mode)
            .await
            .expect("the first copy commits");
        fx.end_task_run_completed(prepared.task_run_id, fx.period_14d_class)
            .await;

        let again = send_task(&fx.core, StatementLog::Off, drain, &prepared, mode).await;
        assert_eq!(
            again.expect("the same call again has an answer").item,
            first.item
        );

        let other = prepare_task_send(&item, &config).unwrap();
        let of_other = send_task(&fx.core, StatementLog::Off, drain, &other, mode)
            .await
            .expect("another call takes the expired key");
        assert!(
            matches!(
                of_other.item,
                SendItemOutcome::Sent { task_run_id, .. } if task_run_id == other.task_run_id
            ),
            "{:?}",
            of_other.item
        );
    }

    #[tokio::test]
    async fn keyed_once_keep_zero_and_keep_30d_replay_conflict_post_drop_and_expiry() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // --- Part A: Once(key, keep = 0) ---
        let mut item0 =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"k":0}"#.to_vec());
        item0.once = Some(SendOnce::new("order-keep-0", 0).unwrap());
        let prep0 = prepare_task_send(&item0, &cfg).unwrap();
        let ans0 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep0,
            SendMode::Fresh,
        )
        .await
        .expect("initial keep=0 send commits");
        let first_id = match ans0.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // Exact replay while open.
        let prep0_replay = prepare_task_send(&item0, &cfg).unwrap();
        let ans0_replay = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep0_replay,
            SendMode::Fresh,
        )
        .await
        .expect("exact replay succeeds");
        assert_eq!(
            ans0_replay.item,
            SendItemOutcome::Replayed {
                task_run_id: first_id,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            }
        );

        // Different payload while open -> KeyConflict.
        let mut item0_diff = item0.clone();
        item0_diff.plain_input = br#"{"k":999}"#.to_vec();
        let prep0_diff = prepare_task_send(&item0_diff, &cfg).unwrap();
        let err0 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep0_diff,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err0,
            SendTaskError::KeyConflict {
                existing_task_run_id,
                existing_end_kind: ReplayedRunEnd::NotEnded,
                ..
            } if existing_task_run_id == first_id
        ));

        // End run completed: with keep=0, immediate reuse moves the key to a new run.
        fx.end_task_run_completed(first_id, fx.period_14d_class)
            .await;
        let prep0_reuse = prepare_task_send(&item0_diff, &cfg).unwrap();
        let ans0_reuse = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep0_reuse,
            SendMode::Fresh,
        )
        .await
        .expect("keep=0 key is reusable immediately after run end");
        let reused_id = match ans0_reuse.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent on reuse, got {other:?}"),
        };
        assert_ne!(reused_id, first_id);
        fx.end_task_run_completed(reused_id, fx.period_14d_class)
            .await;

        // --- Part B: Once(key, keep = 30d) on 14d retention class ---
        let thirty_days = 30 * 86_400_u64;
        let mut item30 =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"k":30}"#.to_vec());
        item30.once = Some(SendOnce::new("order-keep-30d", thirty_days).unwrap());
        let prep30 = prepare_task_send(&item30, &cfg).unwrap();
        let ans30 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep30,
            SendMode::Fresh,
        )
        .await
        .expect("initial keep=30d send commits");
        let kept_id = match ans30.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };
        fx.end_task_run_completed(kept_id, fx.period_14d_class)
            .await;

        // Post-end replay within 30d window returns end_kind = Some(1).
        let prep30_r1 = prepare_task_send(&item30, &cfg).unwrap();
        let ans30_r1 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep30_r1,
            SendMode::Fresh,
        )
        .await
        .expect("post-end replay within keep window succeeds");
        assert!(matches!(
            ans30_r1.item,
            SendItemOutcome::Replayed {
                task_run_id,
                end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: Some(_),
            } if task_run_id == kept_id
        ));

        // Different payload within 30d window -> KeyConflict with end_kind = Some(1).
        let mut item30_diff = item30.clone();
        item30_diff.plain_input = br#"{"k":31}"#.to_vec();
        let prep30_diff = prepare_task_send(&item30_diff, &cfg).unwrap();
        let conflict = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep30_diff,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            conflict,
            SendTaskError::KeyConflict {
                existing_task_run_id,
                existing_end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                ..
            } if existing_task_run_id == kept_id
        ));

        // Advance clock by 2 days -> close the 14d leaf range; advance 15 more days -> drop the leaf!
        // Total elapsed = 17 days (fact leaf DROPPED, yet still inside 30d keep window!).
        fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
        let close_report =
            close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
                .await
                .expect("close eligible ranges");
        assert!(
            close_report.closed_count() >= 1,
            "expected 14d range to close"
        );

        fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
        let drop_report = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
            .await
            .expect("drop expired ranges");
        assert!(
            drop_report.fact_outcomes.iter().any(|o| matches!(
                o,
                crate::history::outcomes::RangeDropOutcome::Dropped { .. }
                    | crate::history::outcomes::RangeDropOutcome::FinalizedAndDropped { .. }
            )),
            "expected 14d fact leaf to drop: {:?}",
            drop_report.fact_outcomes
        );

        // Provision coverage for day +17 and replay: STILL returns end_kind = Some(1) even after leaf drop!
        fx.ensure_coverage_now().await;
        let mut item30_after_drop = item30.clone();
        item30_after_drop.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prep30_after_drop = prepare_task_send(&item30_after_drop, &cfg).unwrap();
        let ans30_after_drop = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep30_after_drop,
            SendMode::Fresh,
        )
        .await
        .expect("replay after fact leaf dropped still answers from key row");
        assert!(matches!(
            ans30_after_drop.item,
            SendItemOutcome::Replayed {
                task_run_id,
                end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: Some(_),
            } if task_run_id == kept_id
        ));

        // Advance clock by another 14 days (total 31 days > 30d keep window) -> key expires and moves!
        fx.advance_clock(Duration::from_secs(14 * 86_400)).await;
        fx.ensure_coverage_now().await;
        let mut item30_expired = item30_diff.clone();
        item30_expired.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prep30_expired = prepare_task_send(&item30_expired, &cfg).unwrap();
        let ans30_expired = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep30_expired,
            SendMode::Fresh,
        )
        .await
        .expect("key moves to new run after keep window expires");
        let moved_id = match ans30_expired.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent after expiry, got {other:?}"),
        };
        assert_ne!(moved_id, kept_id);
    }

    #[tokio::test]
    async fn batch_1000_commits_atomically_and_rejects_oversized_empty_or_duplicate_keys() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // Empty batch refused.
        assert!(matches!(
            prepare_task_send_batch(&TaskSendBatch::new(vec![]), &cfg),
            Err(SendValidationError::BatchEmpty)
        ));

        // 1,001-item batch refused.
        let over: Vec<TaskSendItem> = (0..1_001)
            .map(|i| {
                TaskSendItem::new(
                    "plain_task",
                    fx.period_14d_class,
                    format!("{i}").into_bytes(),
                )
            })
            .collect();
        assert!(matches!(
            prepare_task_send_batch(&TaskSendBatch::new(over), &cfg),
            Err(SendValidationError::BatchOverMaximum {
                count: 1_001,
                maximum: 1_000,
            })
        ));

        // Duplicate key refused.
        let mut d0 = TaskSendItem::new("plain_task", fx.period_14d_class, b"a".to_vec());
        d0.once = Some(SendOnce::new("dup-k", 60).unwrap());
        let mut d1 = TaskSendItem::new("plain_task", fx.period_14d_class, b"a".to_vec());
        d1.once = Some(SendOnce::new("dup-k", 60).unwrap());
        assert!(matches!(
            prepare_task_send_batch(&TaskSendBatch::new(vec![d0, d1]), &cfg),
            Err(SendValidationError::KeyRepeatedInBatch {
                first_index: 0,
                second_index: 1,
                ..
            })
        ));

        // Exact 1,000-item batch commits in 1 transaction with 1 packed feed row.
        let items: Vec<TaskSendItem> = (0..1_000)
            .map(|i| {
                TaskSendItem::new(
                    "plain_task",
                    fx.period_14d_class,
                    format!(r#"{{"i":{i}}}"#).into_bytes(),
                )
            })
            .collect();
        let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &cfg).unwrap();
        let ans = send_task_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &batch,
            SendMode::Fresh,
        )
        .await
        .expect("1,000-item batch commits");
        assert_eq!(ans.items.len(), 1_000);

        let task_count: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&fx.pool)
                .await
                .expect("count task runs");
        assert_eq!(task_count, 1_000);

        let queue_count: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_attempt_queue")
                .fetch_one(&fx.pool)
                .await
                .expect("count attempt queue");
        assert_eq!(queue_count, 1_000);

        let feed_row = sql::query(
            "SELECT count(*) AS rows, sum(event_count)::bigint AS events, \
                    sum(octet_length(events))::bigint AS bytes \
             FROM perennial.perennial_feed_pending",
        )
        .fetch_one(&fx.pool)
        .await
        .expect("inspect packed feed pending");
        assert_eq!(feed_row.get::<_, i64>("rows"), 1);
        assert_eq!(feed_row.get::<_, i64>("events"), 1_000);
        assert_eq!(feed_row.get::<_, i64>("bytes"), 58_000);
    }

    #[tokio::test]
    async fn batch_rolls_back_all_items_on_single_key_conflict_or_run_limit_full() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // Seed 1 existing keyed run.
        let mut seed_keyed =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"v":1}"#.to_vec());
        seed_keyed.once = Some(SendOnce::new("existing-key", 600).unwrap());
        let prep_seed = prepare_task_send(&seed_keyed, &cfg).unwrap();
        let seed_ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_seed,
            SendMode::Fresh,
        )
        .await
        .expect("seed keyed send");
        let existing_id = match seed_ans.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // Seed 1 run holding the single place on `refuse_whole` (max_open = 1).
        let mut seed_refuse =
            TaskSendItem::new("refuse_whole_task", fx.period_14d_class, b"{}".to_vec());
        seed_refuse.declared_run_limit = Some(DeclaredRunLimitBinding::whole("refuse_whole"));
        let prep_refuse = prepare_task_send(&seed_refuse, &cfg).unwrap();
        let _ = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_refuse,
            SendMode::Fresh,
        )
        .await
        .expect("fill refuse_whole limit");

        let baseline_runs: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(baseline_runs, 2);

        // Batch of 5 where item 3 triggers KeyConflict -> 0 rows added.
        let mut conflict_items = vec![
            TaskSendItem::new("plain_task", fx.period_14d_class, b"0".to_vec()),
            TaskSendItem::new("plain_task", fx.period_14d_class, b"1".to_vec()),
            TaskSendItem::new("plain_task", fx.period_14d_class, b"2".to_vec()),
            {
                let mut c =
                    TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"v":2}"#.to_vec());
                c.once = Some(SendOnce::new("existing-key", 600).unwrap());
                c
            },
            TaskSendItem::new("plain_task", fx.period_14d_class, b"4".to_vec()),
        ];
        conflict_items[0].once = Some(SendOnce::new("should-rollback-key", 60).unwrap());
        let conflict_batch =
            prepare_task_send_batch(&TaskSendBatch::new(conflict_items), &cfg).unwrap();
        let err = send_task_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &conflict_batch,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            SendTaskError::KeyConflict {
                item_index: 3,
                existing_task_run_id,
                ..
            } if existing_task_run_id == existing_id
        ));

        let runs_after_conflict: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(runs_after_conflict, baseline_runs);
        let keys_after_conflict: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_idempotency_keys")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(keys_after_conflict, 1);

        // Batch of 4 where item 3 hits RunLimitFull -> 0 rows added.
        let refuse_items = vec![
            TaskSendItem::new("plain_task", fx.period_14d_class, b"r0".to_vec()),
            TaskSendItem::new("plain_task", fx.period_14d_class, b"r1".to_vec()),
            {
                let mut w =
                    TaskSendItem::new("wait_whole_task", fx.period_14d_class, b"r2".to_vec());
                w.declared_run_limit = Some(DeclaredRunLimitBinding::whole("wait_whole"));
                w
            },
            seed_refuse.clone(),
        ];
        let refuse_batch =
            prepare_task_send_batch(&TaskSendBatch::new(refuse_items), &cfg).unwrap();
        let err = send_task_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &refuse_batch,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            SendTaskError::RunLimitFull {
                item_index: 3,
                ref limit_name,
                ..
            } if limit_name == "refuse_whole"
        ));

        let runs_after_refuse: i64 =
            sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs")
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(runs_after_refuse, baseline_runs);
        let wait_keys: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_run_limit_keys WHERE run_limit_id = $1",
        )
        .bind(fx.ids.run_limits["wait_whole"])
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(
            wait_keys, 0,
            "item 2 limit arrival must roll back completely"
        );

        // Mixed batch: item 0 replays existing-key, item 1 is fresh -> succeeds!
        let mixed = vec![
            seed_keyed.clone(),
            TaskSendItem::new("plain_task", fx.period_14d_class, b"fresh".to_vec()),
        ];
        let mixed_batch = prepare_task_send_batch(&TaskSendBatch::new(mixed), &cfg).unwrap();
        let mixed_ans = send_task_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &mixed_batch,
            SendMode::Fresh,
        )
        .await
        .expect("mixed replay + fresh batch succeeds");
        assert_eq!(
            mixed_ans.items[0],
            SendItemOutcome::Replayed {
                task_run_id: existing_id,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            }
        );
        assert!(matches!(mixed_ans.items[1], SendItemOutcome::Sent { .. }));
    }

    #[tokio::test]
    async fn send_enforces_clock_skew_delay_deadline_limit_mismatch_and_value_codec() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();
        let now = fx.db_now().await;

        // 1. Clock skew > 5 min refused on Fresh.
        let old_id =
            mint_task_id_at((now - ChronoDuration::minutes(10)).timestamp_millis()).unwrap();
        let mut skew_item = TaskSendItem::new("plain_task", fx.period_14d_class, b"skew".to_vec());
        skew_item.task_run_id = Some(old_id);
        let prep_skew = prepare_task_send(&skew_item, &cfg).unwrap();
        let skew_err = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_skew,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            skew_err,
            SendTaskError::ClientClockSkewTooLarge { .. }
        ));
        assert_eq!(
            stored_code_in_test(skew_err, CallName::Send),
            Some(StoredRefusalCode::Deploy(
                DeployCode::ClientClockSkewTooLarge
            ))
        );

        // 2. Long future delays (> 365 days) commit cleanly without artificial cap.
        let mut far_at = TaskSendItem::new("plain_task", fx.period_14d_class, b"far-at".to_vec());
        far_at.due = TaskSendDue::At(now + ChronoDuration::days(500));
        let prep_far_at = prepare_task_send(&far_at, &cfg).unwrap();
        let far_at_ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_far_at,
            SendMode::Fresh,
        )
        .await
        .expect("500-day absolute due_at commits cleanly");
        assert!(matches!(far_at_ans.item, SendItemOutcome::Sent { .. }));

        let mut far_delay =
            TaskSendItem::new("plain_task", fx.period_14d_class, b"far-delay".to_vec());
        far_delay.due = TaskSendDue::AfterDelay(Duration::from_secs(500 * 86_400));
        let prep_far_delay = prepare_task_send(&far_delay, &cfg).unwrap();
        let far_delay_ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_far_delay,
            SendMode::Fresh,
        )
        .await
        .expect("500-day relative delay commits cleanly");
        assert!(matches!(far_delay_ans.item, SendItemOutcome::Sent { .. }));

        // 3. Deadline <= due_at refused on DB clock.
        let mut bad_dl = TaskSendItem::new("plain_task", fx.period_14d_class, b"dl".to_vec());
        bad_dl.due = TaskSendDue::Immediate;
        bad_dl.deadline = Some(TaskSendDeadline::At {
            instant: now - ChronoDuration::seconds(5),
            scope: DeadlineScope::BeforeFirstAttempt,
        });
        let prep_dl = prepare_task_send(&bad_dl, &cfg).unwrap();
        let dl_err = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_dl,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            dl_err,
            SendTaskError::DeadlineNotAfterDueTime { .. }
        ));

        // 4. Declared run limit disagrees with registered task row.
        let mut mismatch = TaskSendItem::new("wait_whole_task", fx.period_14d_class, b"m".to_vec());
        mismatch.declared_run_limit = None;
        let prep_mis = prepare_task_send(&mismatch, &cfg).unwrap();
        let mis_err = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_mis,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            mis_err,
            SendTaskError::RunLimitOfDefinitionDiffers { .. }
        ));
        assert_eq!(
            stored_code_in_test(mis_err, CallName::Send),
            Some(StoredRefusalCode::Deploy(
                DeployCode::RunLimitOfDefinitionDiffers
            ))
        );

        // 5. Database step task refused for queued send.
        let db_item = TaskSendItem::new("db_step_task", fx.period_14d_class, b"x".to_vec());
        let prep_db = prepare_task_send(&db_item, &cfg).unwrap();
        assert!(matches!(
            send_task(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prep_db,
                SendMode::Fresh
            )
            .await,
            Err(SendTaskError::TaskNotQueued { .. })
        ));

        // 6. Nonce-adding custom ValueCodec: two sends produce distinct stored bytes,
        //    yet keyed replay matches strictly on plain-bytes request_digest!
        let codec = NonceXorCodec::new();
        let codec_cfg = PrepareSendConfig::default().with_codec(&codec);
        let mut c_item = TaskSendItem::new(
            "plain_task",
            fx.forever_class,
            br#"{"secret":"ok"}"#.to_vec(),
        );
        c_item.once = Some(SendOnce::new("codec-key", 60).unwrap());
        let prep_c1 = prepare_task_send(&c_item, &codec_cfg).unwrap();
        let prep_c2 = prepare_task_send(&c_item, &codec_cfg).unwrap();
        assert_eq!(prep_c1.encoded_input[0], CODEC_HEADER_CUSTOM);
        assert_ne!(prep_c1.encoded_input, prep_c2.encoded_input);
        assert_eq!(prep_c1.request_digest, prep_c2.request_digest);

        let a1 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_c1,
            SendMode::Fresh,
        )
        .await
        .expect("first codec send commits");
        let id1 = match a1.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };
        let a2 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_c2,
            SendMode::Fresh,
        )
        .await
        .expect("second codec send replays by plain digest");
        assert_eq!(
            a2.item,
            SendItemOutcome::Replayed {
                task_run_id: id1,
                end_kind: ReplayedRunEnd::NotEnded,
                kept_until: None,
            }
        );
    }

    #[tokio::test]
    async fn once_forever_closes_at_infinity_replays_after_leaf_drop_and_100y_and_90d_keep_works() {
        let fx = TaskSendFixture::new().await;
        let cfg = PrepareSendConfig::default();

        // --- Part A: Once.forever(key) ---
        let mut forever_item = TaskSendItem::new(
            "plain_task",
            fx.period_14d_class,
            br#"{"forever":true}"#.to_vec(),
        );
        forever_item.once = Some(SendOnce::forever("order-forever-key").unwrap());
        let prep_forever = prepare_task_send(&forever_item, &cfg).unwrap();
        assert_eq!(prep_forever.once.as_ref().unwrap().keep_micros, None);
        let forever_digest = prep_forever.once.as_ref().unwrap().key_digest;

        let ans_forever = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_forever,
            SendMode::Fresh,
        )
        .await
        .expect("Once.forever send commits");
        let forever_id = match ans_forever.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        // Open key row has keep IS NULL and expires_at IS NULL.
        let open_row = sql::query(
            "SELECT state, keep IS NULL AS keep_is_null, expires_at IS NULL AS exp_is_null \
             FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
        )
        .bind(forever_digest)
        .fetch_one(&fx.pool)
        .await
        .expect("inspect open forever key");
        assert_eq!(open_row.get::<_, i16>("state"), 1);
        assert!(open_row.get::<_, bool>("keep_is_null"));
        assert!(open_row.get::<_, bool>("exp_is_null"));

        // End via perennial_end_task_run -> expires_at = 'infinity'::timestamptz.
        fx.end_task_run_completed(forever_id, fx.period_14d_class)
            .await;

        let closed_row = sql::query(
            "SELECT state, end_kind, keep IS NULL AS keep_is_null, \
                    expires_at = 'infinity'::timestamptz AS exp_is_inf \
             FROM perennial.perennial_idempotency_keys WHERE key_digest = $1",
        )
        .bind(forever_digest)
        .fetch_one(&fx.pool)
        .await
        .expect("inspect closed forever key");
        assert_eq!(closed_row.get::<_, i16>("state"), 2);
        assert_eq!(closed_row.get::<_, Option<i16>>("end_kind"), Some(1));
        assert!(closed_row.get::<_, bool>("keep_is_null"));
        assert!(closed_row.get::<_, bool>("exp_is_inf"));

        // --- Part B: Once(key, keep = 90 days) ---
        let ninety_days = 90 * 86_400_u64;
        let mut item90 =
            TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"k":90}"#.to_vec());
        item90.once = Some(SendOnce::new("order-keep-90d", ninety_days).unwrap());
        let prep90 = prepare_task_send(&item90, &cfg).unwrap();
        let ans90 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep90,
            SendMode::Fresh,
        )
        .await
        .expect("90-day keep send commits");
        let id90 = match ans90.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };
        fx.end_task_run_completed(id90, fx.period_14d_class).await;

        // Close and drop the 14d fact leaf (day +2 close, day +17 drop).
        fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
        let close_report =
            close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
                .await
                .expect("close eligible ranges");
        assert!(close_report.closed_count() >= 1);

        fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
        let drop_report = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
            .await
            .expect("drop expired ranges");
        assert!(
            drop_report.fact_outcomes.iter().any(|o| matches!(
                o,
                crate::history::outcomes::RangeDropOutcome::Dropped { .. }
                    | crate::history::outcomes::RangeDropOutcome::FinalizedAndDropped { .. }
            )),
            "expected 14d fact leaf to drop: {:?}",
            drop_report.fact_outcomes
        );

        // At day +60 (43 more days): 90d key still replays from key row after leaf drop!
        fx.advance_clock(Duration::from_secs(43 * 86_400)).await;
        fx.ensure_coverage_now().await;
        let mut item90_day60 = item90.clone();
        item90_day60.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prep90_day60 = prepare_task_send(&item90_day60, &cfg).unwrap();
        let ans90_day60 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep90_day60,
            SendMode::Fresh,
        )
        .await
        .expect("90-day key replays at day 60");
        assert!(matches!(
            ans90_day60.item,
            SendItemOutcome::Replayed {
                task_run_id,
                end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: Some(_),
            } if task_run_id == id90
        ));

        // At day +91 (31 more days): 90d key expires and moves cleanly to a new run.
        fx.advance_clock(Duration::from_secs(31 * 86_400)).await;
        fx.ensure_coverage_now().await;
        let mut item90_day91 = item90.clone();
        item90_day91.plain_input = br#"{"k":91}"#.to_vec();
        item90_day91.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prep90_day91 = prepare_task_send(&item90_day91, &cfg).unwrap();
        let ans90_day91 = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep90_day91,
            SendMode::Fresh,
        )
        .await
        .expect("90-day key moves after day 91");
        assert!(matches!(
            ans90_day91.item,
            SendItemOutcome::Sent { task_run_id, .. } if task_run_id != id90
        ));

        // Advance clock by 100 years! Once.forever STILL replays end_kind = Some(1)
        // from the key row AND refuses conflicting requests with KeyConflict!
        fx.advance_clock(Duration::from_secs(100 * 365 * 86_400))
            .await;
        fx.ensure_coverage_now().await;

        let mut forever_replay = forever_item.clone();
        forever_replay.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prep_forever_replay = prepare_task_send(&forever_replay, &cfg).unwrap();
        let ans_forever_replay = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_forever_replay,
            SendMode::Fresh,
        )
        .await
        .expect("Once.forever replays even after leaf drop and 100 years");
        assert_eq!(
            ans_forever_replay.item,
            SendItemOutcome::Replayed {
                task_run_id: forever_id,
                end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: None,
            }
        );

        let mut forever_conflict = forever_item.clone();
        forever_conflict.plain_input = br#"{"forever":false}"#.to_vec();
        forever_conflict.task_run_id = Some(fx.mint_id_at_db_now().await);
        let prep_forever_conflict = prepare_task_send(&forever_conflict, &cfg).unwrap();
        let conflict_err = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prep_forever_conflict,
            SendMode::Fresh,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            conflict_err,
            SendTaskError::KeyConflict {
                existing_task_run_id,
                existing_end_kind: ReplayedRunEnd::Ended(RunEndKind::Completed),
                kept_until: None,
                ..
            } if existing_task_run_id == forever_id
        ));
    }

    /// A send stores its `sent_at` in whole microseconds, as PostgreSQL does:
    /// the stored value is the value of the call with its nanoseconds cut.
    #[tokio::test]
    async fn a_send_stores_its_sent_at_in_whole_microseconds() {
        use chrono::Timelike;

        let fx = TaskSendFixture::new().await;
        let sent_at = DateTime::parse_from_rfc3339("2026-12-13T12:00:00.123456789Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        item.task_run_id = Some(fx.mint_id_at_db_now().await);
        item.sent_at = Some(sent_at);
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).unwrap();

        let sent = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("the send commits");

        let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
            panic!("expected Sent, got {:?}", sent.item);
        };
        let stored: DateTime<Utc> =
            sql::query_scalar("SELECT sent_at FROM perennial.perennial_task_runs WHERE id = $1")
                .bind(task_run_id)
                .fetch_one(&fx.pool)
                .await
                .unwrap();
        assert_eq!(stored.nanosecond(), 123_456_000);
        assert_eq!(stored, sent_at.with_nanosecond(123_456_000).unwrap());
    }
}

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use crate::test_support::queue_plans::{assert_linear_in_the_batch, BatchStatement};

    #[tokio::test]
    async fn the_key_statements_of_a_batch_of_sends_are_linear() {
        assert_linear_in_the_batch(
            "",
            &["perennial_idempotency_keys"],
            &[
                BatchStatement {
                    name: INSERT_IDEMPOTENCY_KEYS.name(),
                    sql: INSERT_IDEMPOTENCY_KEYS.sql(),
                    members: &["u"],
                },
                BatchStatement {
                    name: MOVE_EXPIRED_KEYS.name(),
                    sql: MOVE_EXPIRED_KEYS.sql(),
                    members: &["u"],
                },
            ],
        )
        .await;
    }
}

#[cfg(test)]
mod borrowed_insert_tests {
    use super::*;
    use crate::history::enqueue::{
        prepare_task_send, prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
        TaskSendTrace,
    };
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_model::core::SendOnce;

    #[test]
    fn task_insert_columns_borrows_payload_key_and_trace_without_copying() {
        let now = Utc::now();
        let mut items = Vec::with_capacity(10);
        let mut resolved = Vec::with_capacity(10);
        let mut rows = Vec::with_capacity(10);
        for index in 0..10 {
            let mut raw = vec![b'"'];
            raw.resize(64 * 1024 + 1, b'x');
            raw.push(b'"');
            let mut item = TaskSendItem::new("plain_task", 1, raw);
            item.once = Some(SendOnce::new(format!("key-{index}"), 60).expect("valid send key"));
            item.trace = Some(TaskSendTrace {
                trace_id: Uuid::new_v4(),
                trace_carrier: format!(r#"{{"traceparent":"00-abc-{index:04}-01"}}"#),
            });
            let prepared =
                prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepared send");
            items.push(prepared);
            resolved.push(ResolvedItem {
                index,
                due_at: now,
                is_delayed: false,
                deadline: None,
                deadline_scope: None,
                task_name_id: 1,
                options_id: 2,
                route_id: 3,
                run_limit_id: None,
                run_limit_name: None,
                limit_key_digest: None,
            });
            rows.push(PreparedInsertRow {
                item_index: index,
                entry_due_at: now,
                arrives_at: None,
                parked_at: None,
                limit_wait_seq: None,
                state: 1,
                disposition: SendLimitDisposition::Unlimited,
            });
        }

        let mut outcomes = vec![None; items.len()];
        let cols = TaskInsertColumns::of(&items, &resolved, &rows, None, &mut outcomes);
        assert_eq!(outcomes.iter().filter(|o| o.is_some()).count(), 10);
        assert_eq!(cols.inputs.len(), 10);
        for (i, item) in items.iter().enumerate() {
            assert_eq!(cols.inputs[i].as_ptr(), item.encoded_input.as_ptr());
            assert_eq!(cols.inputs[i].len(), item.encoded_input.len());
            let expected_key = &item.once.as_ref().expect("send key").encoded_key_text;
            let bound_key = cols.key_texts[i].expect("bound key text");
            assert_eq!(bound_key.as_ptr(), expected_key.as_ptr());
            assert_eq!(bound_key.len(), expected_key.len());
            let expected_carrier = &item.trace.as_ref().expect("trace").trace_carrier;
            let bound_carrier = cols.trace_carriers[i].expect("bound trace carrier");
            assert_eq!(bound_carrier.as_ptr(), expected_carrier.as_ptr());
            assert_eq!(bound_carrier.len(), expected_carrier.len());
        }
    }

    #[test]
    fn unique_task_names_and_override_queues_borrow_directly_without_cloning() {
        let mut raw_items = Vec::with_capacity(500);
        for index in 0..500_usize {
            let mut item = TaskSendItem::new(format!("task_{}", index % 5), 1, b"{}".to_vec());
            if index % 2 == 0 {
                item.queue_override = Some(format!("queue_{}", index % 3));
            }
            raw_items.push(item);
        }
        let batch = prepare_task_send_batch(
            &TaskSendBatch::new(raw_items),
            &PrepareSendConfig::default(),
        )
        .expect("prepared 500-item batch");

        let names = unique_task_names(&batch.items);
        assert_eq!(names, ["task_0", "task_1", "task_2", "task_3", "task_4"]);
        for name in &names {
            assert!(
                batch
                    .items
                    .iter()
                    .any(|item| std::ptr::eq(name.as_ptr(), item.task_name.as_ptr())),
                "unique task name {name:?} must borrow directly from items"
            );
        }

        let queues = unique_override_queues(&batch.items);
        assert_eq!(queues, ["queue_0", "queue_1", "queue_2"]);
        for queue in &queues {
            assert!(
                batch.items.iter().any(|item| item
                    .queue_override
                    .as_deref()
                    .is_some_and(|q| std::ptr::eq(queue.as_ptr(), q.as_ptr()))),
                "unique override queue {queue:?} must borrow directly from items"
            );
        }
    }

    #[tokio::test]
    async fn transactional_send_batch_writes_borrowed_payload_key_and_trace() {
        let fx = TaskSendFixture::new().await;
        let mut raw_items = Vec::with_capacity(3);
        let mut expected_payloads = Vec::with_capacity(3);
        for index in 0..3 {
            let mut payload = vec![b'"'];
            payload.resize(16 * 1024 + 1, b'a' + (index as u8));
            payload.push(b'"');
            let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, payload);
            item.once = Some(SendOnce::new(format!("borrowed-batch-{index}"), 60).expect("key"));
            item.trace = Some(TaskSendTrace {
                trace_id: Uuid::new_v4(),
                trace_carrier: format!(r#"{{"traceparent":"00-borrowed-{index:04}-01"}}"#),
            });
            raw_items.push(item);
        }
        let batch = prepare_task_send_batch(
            &TaskSendBatch::new(raw_items),
            &PrepareSendConfig::default(),
        )
        .expect("prepared batch");
        for item in &batch.items {
            expected_payloads.push(item.encoded_input.clone());
        }

        let answer = send_task_batch(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &batch,
            SendMode::Fresh,
        )
        .await
        .expect("transactional batch send commits");
        assert_eq!(answer.items.len(), 3);
        let stmt = perennial_core_db::db::TypedStatement::new(
            "test_read_borrowed_task_run",
            "SELECT input, trace_carrier, key_text FROM perennial.perennial_task_runs WHERE id = $1",
            &[ParameterType::Uuid],
        );
        let deadline = fx.core.worker_parent_work_deadline();
        let mut conn = fx
            .core
            .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
            .await
            .expect("checkout");
        for (index, outcome) in answer.items.iter().enumerate() {
            let SendItemOutcome::Sent { task_run_id, .. } = outcome else {
                panic!("expected Sent for item {index}, got {outcome:?}");
            };
            let rows = conn
                .query(&stmt.bind().value(task_run_id).finish(), deadline)
                .await
                .expect("query task run");
            assert_eq!(rows.len(), 1);
            let input: &[u8] = rows[0].get(0);
            let trace_carrier: Option<&str> = rows[0].get(1);
            let key_text: Option<&[u8]> = rows[0].get(2);
            assert_eq!(input, expected_payloads[index].as_slice());
            assert_eq!(
                trace_carrier,
                Some(
                    batch.items[index]
                        .trace
                        .as_ref()
                        .expect("trace")
                        .trace_carrier
                        .as_str()
                )
            );
            assert_eq!(
                key_text,
                Some(
                    batch.items[index]
                        .once
                        .as_ref()
                        .expect("key")
                        .encoded_key_text
                        .as_slice()
                )
            );
        }
    }
}
