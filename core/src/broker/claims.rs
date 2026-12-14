//! Attempt claiming, pre-begin input reads, parent batch `begin`, lease
//! renewal, unstarted release, and cancel-stop polling against the 0.9.0
//! queue and partitioned task tables.
//!
//! Design invariants:
//! - Claim executes in a single `READ COMMITTED` transaction with
//!   `SET LOCAL synchronous_commit = off` (claims are ephemeral and reclaimed
//!   on failure).
//! - Queue and cluster permit stripes are locked in ascending
//!   `(pool_id, stripe)` order with `FOR UPDATE SKIP LOCKED`, and only stripes
//!   actually consumed by claimed rows are updated. `Cap::Unlimited` queues
//!   and clusters have no row in `horsies_queue_permit_pools`.
//! - Paused queues are filtered inside the claim statement via
//!   `NOT EXISTS (SELECT 1 FROM horsies_queue_pauses qp WHERE qp.queue_id = r.queue_id)`.
//! - Skipped task name ids are filtered via
//!   `NOT coalesce(e.task_name_id = ANY($skipped), false)` (never `<> ALL`) so
//!   PostgreSQL generic plans stay on `horsies_attempt_queue_claim`.
//! - Pre-begin input reads and end-leaf probes compute the exact leaf table
//!   from `(retention_class_id, uuid_time_birth_at(id))` and always predicate
//!   on BOTH primary-key columns (`id` / `task_run_id` AND `retention_class_id`).
//! - Parent batch `begin` splits Group A (`origin != 4`) and Group B
//!   (`origin = 4`), acquires advisory locks strictly in global lock order
//!   (`S(R)` `1213354823` ascending -> limit key `1213354828` ascending ->
//!   `horsies_attempt_queue` rows -> permit stripes `(pool_id, stripe)`), and
//!   never inserts directly into `horsies_task_run_ends` or
//!   `horsies_task_run_superseded_attempts` (all terminalization delegates to
//!   `horsies_end_task_run`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, one_row, query_in, query_on, query_unnamed_in,
    query_unnamed_on, roll_back, RowDecodeError, StatementLog,
};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::registries::ExecutionMode;
use crate::catalog::SeatEndCode;
use crate::core::defaults::MONITORING_LIST_CAP;
use crate::core::history::ddl::classes::class_partition_name;
use crate::core::history::ddl::runtime_names::period_leaf_name;
use crate::core::history::identity::uuid7::uuid_time_birth_at;
use crate::core::history::periods::aligned_range_for_date;
use crate::core::value_codec::value_tree_root;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, RefusalCause, StatementFailure,
    Transaction, TypedStatement, WorkDeadline,
};

mod fresh_rule_walk;
mod replaced_wake_ups;
#[cfg(test)]
mod tests;

pub use fresh_rule_walk::FRESH_RULE_PROBE_DEPTH;
use fresh_rule_walk::{walk_back, FreshRuleWalk, OlderRows};
pub use replaced_wake_ups::{read_replaced_wake_ups, ReplacedWakeUpKey, ReplacedWakeUpRead};

/// Maximum skipped task name ids forwarded in one claim statement.
pub const MAX_SKIPPED_TASK_NAME_IDS: usize = MONITORING_LIST_CAP;

/// PostgreSQL advisory lock namespace for workflow runs (`S(R)` / `X(R)`).
pub const WORKFLOW_RUN_ADVISORY_LOCK_NS: i32 = 1_213_354_823;

/// PostgreSQL advisory lock namespace for run-limit keys.
pub const RUN_LIMIT_ADVISORY_LOCK_NS: i32 = 1_213_354_828;

/// Task run origin for workflow step attempts (Group B in batch `begin`).
pub const ORIGIN_WORKFLOW_STEP: i16 = 4;

/// `horsies_task_runs.deadline_scope` value for before-first-attempt deadlines.
pub const DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT: i16 = 1;

// ---------------------------------------------------------------------------
// Prepared SQL statements
// ---------------------------------------------------------------------------

static SET_LOCAL_SYNC_COMMIT_OFF: TypedStatement = TypedStatement::new(
    "claims_set_local_sync_commit_off",
    "SET LOCAL synchronous_commit = off",
    &[],
);

static LOCK_LIVE_WORKER_FOR_SHARE: TypedStatement = TypedStatement::new(
    "claims_lock_live_worker_for_share",
    "SELECT worker_id \
     FROM horsies.horsies_workers \
     WHERE worker_id = $1 \
       AND dead_at IS NULL \
     FOR SHARE",
    &[ParameterType::Int4],
);

static LOAD_PERMIT_POOLS: TypedStatement = TypedStatement::new(
    "claims_load_permit_pools",
    "SELECT pool_id, kind, queue_id \
     FROM horsies.horsies_queue_permit_pools \
     WHERE kind = 2 \
        OR (kind = 1 AND queue_id = ANY($1::int2[])) \
     ORDER BY pool_id",
    &[ParameterType::Int2Array],
);

static LOCK_FIRST_FREE_STRIPE: TypedStatement = TypedStatement::new(
    "claims_lock_first_free_stripe",
    "SELECT stripe, free \
     FROM horsies.horsies_queue_permit_stripes \
     WHERE pool_id = $1 \
       AND free > 0 \
     ORDER BY stripe \
     LIMIT 1 \
     FOR UPDATE SKIP LOCKED",
    &[ParameterType::Int2],
);

static LOCK_MORE_FREE_STRIPES: TypedStatement = TypedStatement::new(
    "claims_lock_more_free_stripes",
    "SELECT stripe, free \
     FROM horsies.horsies_queue_permit_stripes \
     WHERE pool_id = $1 \
       AND stripe > $2 \
       AND free > 0 \
     ORDER BY stripe \
     LIMIT $3 \
     FOR UPDATE SKIP LOCKED",
    &[
        ParameterType::Int2,
        ParameterType::Int2,
        ParameterType::Int4,
    ],
);

static CONSUME_LOCKED_STRIPES: TypedStatement = TypedStatement::new(
    "claims_consume_locked_stripes",
    "UPDATE horsies.horsies_queue_permit_stripes s \
     SET free = s.free - u.used \
     FROM ( \
         SELECT pool_id, stripe, used \
         FROM unnest($1::int2[], $2::int2[], $3::int4[]) AS d(pool_id, stripe, used) \
         ORDER BY pool_id, stripe \
     ) u \
     WHERE s.pool_id = u.pool_id \
       AND s.stripe = u.stripe",
    &[
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
    ],
);

/// Fast-path attempt claim when no individual queue cap is tighter than `effective_limit`.
///
/// `CROSS JOIN LATERAL ... LIMIT $6` halts scanning lower-priority routes as soon as
/// `$6` rows have been locked from higher-priority routes.
static CLAIM_ATTEMPTS_SIMPLE: TypedStatement = TypedStatement::new(
    "claims_claim_attempts_simple",
    "WITH routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority \
         FROM unnest($1::int4[], $2::int2[], $3::int2[]) \
              AS r(route_id, queue_id, queue_priority) \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             rp.priority \
         FROM routes r \
         JOIN horsies.horsies_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM horsies.horsies_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     picked AS ( \
         SELECT \
             c.task_run_id, \
             p.queue_id, \
             p.queue_priority, \
             p.priority, \
             c.due_at \
         FROM ( \
             SELECT route_id, queue_id, queue_priority, priority \
             FROM pairs \
             ORDER BY queue_priority, priority, route_id \
         ) p \
         CROSS JOIN LATERAL ( \
             SELECT \
                 e.task_run_id, \
                 e.due_at \
             FROM horsies.horsies_attempt_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= horsies.horsies_now() \
               AND (e.deadline IS NULL OR e.deadline > horsies.horsies_now()) \
               AND NOT coalesce(e.task_name_id = ANY($4::int4[]), false) \
             ORDER BY e.due_at, e.task_run_id \
             LIMIT $5 \
             FOR UPDATE OF e SKIP LOCKED \
         ) c \
         LIMIT $5 \
     ), \
     numbered AS ( \
         SELECT \
             task_run_id, \
             queue_id, \
             row_number() OVER ( \
                 PARTITION BY queue_id \
                 ORDER BY queue_priority, priority, due_at, task_run_id \
             )::int4 AS q_rn, \
             row_number() OVER ( \
                 ORDER BY queue_priority, priority, due_at, task_run_id \
             )::int4 AS g_rn \
         FROM picked \
     ), \
     assigned AS ( \
         SELECT \
             n.task_run_id, \
             n.g_rn, \
             qs.stripe AS queue_stripe, \
             cs.stripe AS cluster_stripe \
         FROM numbered n \
         LEFT JOIN unnest($8::int2[], $9::int4[], $10::int2[]) \
              AS qs(queue_id, q_rn, stripe) \
           ON qs.queue_id = n.queue_id \
          AND qs.q_rn = n.q_rn \
         LEFT JOIN unnest($11::int4[], $12::int2[]) \
              AS cs(g_rn, stripe) \
           ON cs.g_rn = n.g_rn \
     ), \
     updated AS ( \
         UPDATE horsies.horsies_attempt_queue q \
         SET state = 2, \
             worker_id = $6, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + ($7::bigint * interval '1 microsecond'), \
             claims = least(q.claims + 1, 32767)::smallint, \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE q.task_run_id = a.task_run_id \
           AND q.claimed_at IS NULL \
           AND q.parked_at IS NULL \
         RETURNING \
             a.g_rn, \
             q.task_run_id, \
             q.workflow_run_id, \
             q.limit_key_digest, \
             q.due_at, \
             q.claimed_at, \
             q.lease_until, \
             q.claim_generation, \
             q.deadline, \
             q.route_id, \
             q.task_name_id, \
             q.run_limit_id, \
             q.priority, \
             q.attempt, \
             q.claims, \
             q.origin, \
             q.suspect_count, \
             q.retention_class_id, \
             q.queue_stripe, \
             q.cluster_stripe \
     ) \
     SELECT \
         u.task_run_id, \
         u.workflow_run_id, \
         u.limit_key_digest, \
         u.due_at, \
         u.claimed_at, \
         u.lease_until, \
         u.claim_generation, \
         u.deadline, \
         u.route_id, \
         r.queue_id, \
         r.execution_mode, \
         u.task_name_id, \
         tn.name AS task_name, \
         u.run_limit_id, \
         u.priority, \
         u.attempt, \
         u.claims, \
         u.origin, \
         u.suspect_count, \
         u.retention_class_id, \
         u.queue_stripe, \
         u.cluster_stripe \
     FROM updated u \
     JOIN horsies.horsies_claim_routes r ON r.route_id = u.route_id \
     JOIN horsies.horsies_task_names tn ON tn.task_name_id = u.task_name_id \
     ORDER BY u.g_rn",
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4Array, // $4 skipped task_name_ids
        ParameterType::Int4,      // $5 effective_limit
        ParameterType::Int4,      // $6 worker_id
        ParameterType::Int8,      // $7 lease_us
        ParameterType::Int2Array, // $8 queue_slot_queues
        ParameterType::Int4Array, // $9 queue_slot_ords
        ParameterType::Int2Array, // $10 queue_slot_stripes
        ParameterType::Int4Array, // $11 cluster_slot_ords
        ParameterType::Int2Array, // $12 cluster_slot_stripes
    ],
);

/// General-path attempt claim enforcing distinct per-queue caps alongside the global limit.
static CLAIM_ATTEMPTS_CAPPED: TypedStatement = TypedStatement::new(
    "claims_claim_attempts_capped",
    "WITH routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority, r.queue_limit \
         FROM unnest($1::int4[], $2::int2[], $3::int2[], $4::int4[]) \
              AS r(route_id, queue_id, queue_priority, queue_limit) \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             r.queue_limit, \
             rp.priority \
         FROM routes r \
         JOIN horsies.horsies_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM horsies.horsies_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     candidates AS ( \
         SELECT \
             c.task_run_id, \
             p.queue_id, \
             p.queue_priority, \
             p.queue_limit, \
             p.priority, \
             c.due_at \
         FROM ( \
             SELECT route_id, queue_id, queue_priority, queue_limit, priority \
             FROM pairs \
             ORDER BY queue_priority, priority, route_id \
         ) p \
         CROSS JOIN LATERAL ( \
             SELECT \
                 e.task_run_id, \
                 e.due_at \
             FROM horsies.horsies_attempt_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= horsies.horsies_now() \
               AND (e.deadline IS NULL OR e.deadline > horsies.horsies_now()) \
               AND NOT coalesce(e.task_name_id = ANY($5::int4[]), false) \
             ORDER BY e.due_at, e.task_run_id \
             LIMIT least($6, p.queue_limit) \
             FOR UPDATE OF e SKIP LOCKED \
         ) c \
     ), \
     per_queue AS ( \
         SELECT \
             task_run_id, \
             queue_id, \
             queue_priority, \
             queue_limit, \
             priority, \
             due_at, \
             row_number() OVER ( \
                 PARTITION BY queue_id \
                 ORDER BY queue_priority, priority, due_at, task_run_id \
             )::int4 AS q_rn \
         FROM candidates \
     ), \
     bounded AS ( \
         SELECT \
             task_run_id, \
             queue_id, \
             q_rn, \
             row_number() OVER ( \
                 ORDER BY queue_priority, priority, due_at, task_run_id \
             )::int4 AS g_rn \
         FROM per_queue \
         WHERE q_rn <= queue_limit \
         ORDER BY queue_priority, priority, due_at, task_run_id \
         LIMIT $6 \
     ), \
     assigned AS ( \
         SELECT \
             b.task_run_id, \
             b.g_rn, \
             qs.stripe AS queue_stripe, \
             cs.stripe AS cluster_stripe \
         FROM bounded b \
         LEFT JOIN unnest($9::int2[], $10::int4[], $11::int2[]) \
              AS qs(queue_id, q_rn, stripe) \
           ON qs.queue_id = b.queue_id \
          AND qs.q_rn = b.q_rn \
         LEFT JOIN unnest($12::int4[], $13::int2[]) \
              AS cs(g_rn, stripe) \
           ON cs.g_rn = b.g_rn \
     ), \
     updated AS ( \
         UPDATE horsies.horsies_attempt_queue q \
         SET state = 2, \
             worker_id = $7, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), \
             lease_until = horsies.horsies_now() + ($8::bigint * interval '1 microsecond'), \
             claims = least(q.claims + 1, 32767)::smallint, \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE q.task_run_id = a.task_run_id \
           AND q.claimed_at IS NULL \
           AND q.parked_at IS NULL \
         RETURNING \
             a.g_rn, \
             q.task_run_id, \
             q.workflow_run_id, \
             q.limit_key_digest, \
             q.due_at, \
             q.claimed_at, \
             q.lease_until, \
             q.claim_generation, \
             q.deadline, \
             q.route_id, \
             q.task_name_id, \
             q.run_limit_id, \
             q.priority, \
             q.attempt, \
             q.claims, \
             q.origin, \
             q.suspect_count, \
             q.retention_class_id, \
             q.queue_stripe, \
             q.cluster_stripe \
     ) \
     SELECT \
         u.task_run_id, \
         u.workflow_run_id, \
         u.limit_key_digest, \
         u.due_at, \
         u.claimed_at, \
         u.lease_until, \
         u.claim_generation, \
         u.deadline, \
         u.route_id, \
         r.queue_id, \
         r.execution_mode, \
         u.task_name_id, \
         tn.name AS task_name, \
         u.run_limit_id, \
         u.priority, \
         u.attempt, \
         u.claims, \
         u.origin, \
         u.suspect_count, \
         u.retention_class_id, \
         u.queue_stripe, \
         u.cluster_stripe \
     FROM updated u \
     JOIN horsies.horsies_claim_routes r ON r.route_id = u.route_id \
     JOIN horsies.horsies_task_names tn ON tn.task_name_id = u.task_name_id \
     ORDER BY u.g_rn",
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4Array, // $4 queue_limits
        ParameterType::Int4Array, // $5 skipped task_name_ids
        ParameterType::Int4,      // $6 effective_limit
        ParameterType::Int4,      // $7 worker_id
        ParameterType::Int8,      // $8 lease_us
        ParameterType::Int2Array, // $9 queue_slot_queues
        ParameterType::Int4Array, // $10 queue_slot_ords
        ParameterType::Int2Array, // $11 queue_slot_stripes
        ParameterType::Int4Array, // $12 cluster_slot_ords
        ParameterType::Int2Array, // $13 cluster_slot_stripes
    ],
);

/// Fast-path wake-up claim when no individual queue cap is tighter than `effective_limit`.
///
/// The per-route read stays on `horsies_wake_up_queue_claim` under a generic plan.
static CLAIM_WAKE_UPS_SIMPLE: TypedStatement = TypedStatement::new(
    "claims_claim_wake_ups_simple",
    "WITH routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority \
         FROM unnest($1::int4[], $2::int2[], $3::int2[]) \
              AS r(route_id, queue_id, queue_priority) \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             rp.priority \
         FROM routes r \
         JOIN horsies.horsies_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM horsies.horsies_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     picked AS ( \
         SELECT \
             c.workflow_run_id, \
             p.queue_id, \
             p.queue_priority, \
             p.priority, \
             c.due_at \
         FROM ( \
             SELECT route_id, queue_id, queue_priority, priority \
             FROM pairs \
             ORDER BY queue_priority, priority, route_id \
         ) p \
         CROSS JOIN LATERAL ( \
             SELECT \
                 e.workflow_run_id, \
                 e.due_at \
             FROM horsies.horsies_wake_up_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= horsies.horsies_now() \
             ORDER BY e.due_at, e.workflow_run_id \
             LIMIT $4 \
             FOR UPDATE OF e SKIP LOCKED \
         ) c \
         LIMIT $4 \
     ), \
     numbered AS ( \
         SELECT \
             workflow_run_id, \
             queue_id, \
             row_number() OVER ( \
                 PARTITION BY queue_id \
                 ORDER BY queue_priority, priority, due_at, workflow_run_id \
             )::int4 AS q_rn, \
             row_number() OVER ( \
                 ORDER BY queue_priority, priority, due_at, workflow_run_id \
             )::int4 AS g_rn \
         FROM picked \
     ), \
     assigned AS ( \
         SELECT \
             n.workflow_run_id, \
             n.g_rn, \
             qs.stripe AS queue_stripe, \
             cs.stripe AS cluster_stripe \
         FROM numbered n \
         LEFT JOIN unnest($6::int2[], $7::int4[], $8::int2[]) \
              AS qs(queue_id, q_rn, stripe) \
           ON qs.queue_id = n.queue_id \
          AND qs.q_rn = n.q_rn \
         LEFT JOIN unnest($9::int4[], $10::int2[]) \
              AS cs(g_rn, stripe) \
           ON cs.g_rn = n.g_rn \
     ), \
     updated AS ( \
         UPDATE horsies.horsies_wake_up_queue q \
         SET state = 2, \
             worker_id = $5, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE q.workflow_run_id = a.workflow_run_id \
           AND q.claimed_at IS NULL \
           AND q.parked_at IS NULL \
         RETURNING \
             a.g_rn, \
             q.workflow_run_id, \
             q.limit_key_digest, \
             q.due_at, \
             q.claimed_at, \
             q.claim_generation, \
             q.route_id, \
             q.run_limit_id, \
             q.priority, \
             q.retention_class_id, \
             q.queue_stripe, \
             q.cluster_stripe \
     ) \
     SELECT \
         u.workflow_run_id, \
         u.limit_key_digest, \
         u.due_at, \
         u.claimed_at, \
         u.claim_generation, \
         u.route_id, \
         r.queue_id, \
         r.execution_mode, \
         r.workflow_version_id, \
         wf.name AS workflow_name, \
         wv.version AS workflow_version, \
         u.run_limit_id, \
         u.priority, \
         u.retention_class_id, \
         u.queue_stripe, \
         u.cluster_stripe \
     FROM updated u \
     JOIN horsies.horsies_claim_routes r ON r.route_id = u.route_id \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     ORDER BY u.g_rn",
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4,      // $4 effective_limit
        ParameterType::Int4,      // $5 worker_id
        ParameterType::Int2Array, // $6 queue_slot_queues
        ParameterType::Int4Array, // $7 queue_slot_ords
        ParameterType::Int2Array, // $8 queue_slot_stripes
        ParameterType::Int4Array, // $9 cluster_slot_ords
        ParameterType::Int2Array, // $10 cluster_slot_stripes
    ],
);

/// General-path wake-up claim enforcing distinct per-queue caps alongside the global limit.
static CLAIM_WAKE_UPS_CAPPED: TypedStatement = TypedStatement::new(
    "claims_claim_wake_ups_capped",
    "WITH routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority, r.queue_limit \
         FROM unnest($1::int4[], $2::int2[], $3::int2[], $4::int4[]) \
              AS r(route_id, queue_id, queue_priority, queue_limit) \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             r.queue_limit, \
             rp.priority \
         FROM routes r \
         JOIN horsies.horsies_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM horsies.horsies_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     candidates AS ( \
         SELECT \
             c.workflow_run_id, \
             p.queue_id, \
             p.queue_priority, \
             p.queue_limit, \
             p.priority, \
             c.due_at \
         FROM ( \
             SELECT route_id, queue_id, queue_priority, queue_limit, priority \
             FROM pairs \
             ORDER BY queue_priority, priority, route_id \
         ) p \
         CROSS JOIN LATERAL ( \
             SELECT \
                 e.workflow_run_id, \
                 e.due_at \
             FROM horsies.horsies_wake_up_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= horsies.horsies_now() \
             ORDER BY e.due_at, e.workflow_run_id \
             LIMIT least($5, p.queue_limit) \
             FOR UPDATE OF e SKIP LOCKED \
         ) c \
     ), \
     per_queue AS ( \
         SELECT \
             workflow_run_id, \
             queue_id, \
             queue_priority, \
             queue_limit, \
             priority, \
             due_at, \
             row_number() OVER ( \
                 PARTITION BY queue_id \
                 ORDER BY queue_priority, priority, due_at, workflow_run_id \
             )::int4 AS q_rn \
         FROM candidates \
     ), \
     bounded AS ( \
         SELECT \
             workflow_run_id, \
             queue_id, \
             q_rn, \
             row_number() OVER ( \
                 ORDER BY queue_priority, priority, due_at, workflow_run_id \
             )::int4 AS g_rn \
         FROM per_queue \
         WHERE q_rn <= queue_limit \
         ORDER BY queue_priority, priority, due_at, workflow_run_id \
         LIMIT $5 \
     ), \
     assigned AS ( \
         SELECT \
             b.workflow_run_id, \
             b.g_rn, \
             qs.stripe AS queue_stripe, \
             cs.stripe AS cluster_stripe \
         FROM bounded b \
         LEFT JOIN unnest($7::int2[], $8::int4[], $9::int2[]) \
              AS qs(queue_id, q_rn, stripe) \
           ON qs.queue_id = b.queue_id \
          AND qs.q_rn = b.q_rn \
         LEFT JOIN unnest($10::int4[], $11::int2[]) \
              AS cs(g_rn, stripe) \
           ON cs.g_rn = b.g_rn \
     ), \
     updated AS ( \
         UPDATE horsies.horsies_wake_up_queue q \
         SET state = 2, \
             worker_id = $6, \
             claim_generation = nextval('horsies.horsies_claim_generation'), \
             claimed_at = horsies.horsies_now(), \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE q.workflow_run_id = a.workflow_run_id \
           AND q.claimed_at IS NULL \
           AND q.parked_at IS NULL \
         RETURNING \
             a.g_rn, \
             q.workflow_run_id, \
             q.limit_key_digest, \
             q.due_at, \
             q.claimed_at, \
             q.claim_generation, \
             q.route_id, \
             q.run_limit_id, \
             q.priority, \
             q.retention_class_id, \
             q.queue_stripe, \
             q.cluster_stripe \
     ) \
     SELECT \
         u.workflow_run_id, \
         u.limit_key_digest, \
         u.due_at, \
         u.claimed_at, \
         u.claim_generation, \
         u.route_id, \
         r.queue_id, \
         r.execution_mode, \
         r.workflow_version_id, \
         wf.name AS workflow_name, \
         wv.version AS workflow_version, \
         u.run_limit_id, \
         u.priority, \
         u.retention_class_id, \
         u.queue_stripe, \
         u.cluster_stripe \
     FROM updated u \
     JOIN horsies.horsies_claim_routes r ON r.route_id = u.route_id \
     JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
     ORDER BY u.g_rn",
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4Array, // $4 queue_limits
        ParameterType::Int4,      // $5 effective_limit
        ParameterType::Int4,      // $6 worker_id
        ParameterType::Int2Array, // $7 queue_slot_queues
        ParameterType::Int4Array, // $8 queue_slot_ords
        ParameterType::Int2Array, // $9 queue_slot_stripes
        ParameterType::Int4Array, // $10 cluster_slot_ords
        ParameterType::Int2Array, // $11 cluster_slot_stripes
    ],
);

static LOAD_RETENTION_CLASSES: TypedStatement = TypedStatement::new(
    "claims_load_retention_classes",
    "SELECT retention_class_id, kind, leaf_days \
     FROM horsies.horsies_retention_classes \
     WHERE retention_class_id = ANY($1::int2[])",
    &[ParameterType::Int2Array],
);

static LOCK_WORKFLOW_RUNS_SHARED: TypedStatement = TypedStatement::new(
    "claims_lock_workflow_runs_shared",
    "SELECT pg_advisory_xact_lock_shared($1, k) \
     FROM ( \
         SELECT DISTINCT horsies.horsies_workflow_run_lock_key(w) AS k \
         FROM unnest($2::uuid[]) AS u(w) \
     ) s \
     ORDER BY k",
    &[ParameterType::Int4, ParameterType::UuidArray],
);

static LOCK_RUN_LIMIT_KEYS_EXCL: TypedStatement = TypedStatement::new(
    "claims_lock_run_limit_keys_excl",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT horsies.horsies_run_limit_lock_key(u.run_limit_id, u.key_digest) AS k \
         FROM unnest($2::int4[], $3::uuid[]) AS u(run_limit_id, key_digest) \
     ) s \
     ORDER BY k",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

static CHECK_REGCLASS_EXISTS: TypedStatement = TypedStatement::new(
    "claims_check_regclass_exists",
    "SELECT to_regclass('horsies.' || $1) IS NOT NULL AS exists",
    &[ParameterType::Text],
);

static BEGIN_UPDATE_BATCH: TypedStatement = TypedStatement::new(
    "claims_begin_update_batch",
    "UPDATE horsies.horsies_attempt_queue e \
     SET state = 3, \
         begun_at = greatest(horsies.horsies_now(), e.claimed_at), \
         deadline = CASE WHEN b.clear_deadline THEN NULL ELSE e.deadline END \
     FROM unnest($1::uuid[], $2::bigint[], $3::boolean[]) \
          AS b(task_run_id, claim_generation, clear_deadline) \
     WHERE e.task_run_id = ANY($1::uuid[]) \
       AND e.task_run_id = b.task_run_id \
       AND e.claim_generation = b.claim_generation \
       AND e.worker_id = $4 \
       AND e.state = 2 \
       AND e.lease_until > horsies.horsies_now() \
       AND e.due_at <= horsies.horsies_now() \
       AND (e.deadline IS NULL OR e.deadline > horsies.horsies_clock_timestamp()) \
     RETURNING e.task_run_id, e.begun_at, e.deadline",
    &[
        ParameterType::UuidArray,
        ParameterType::Int8Array,
        ParameterType::BoolArray,
        ParameterType::Int4,
    ],
);

static READ_ATTEMPT_QUEUE_FOR_CLASSIFY: TypedStatement = TypedStatement::new(
    "claims_read_attempt_queue_for_classify",
    "SELECT \
         q.task_run_id, \
         q.worker_id, \
         q.claim_generation, \
         q.state, \
         q.due_at, \
         q.lease_until, \
         q.begun_at, \
         q.deadline, \
         q.stop_cause, \
         q.stop_requested_at, \
         horsies.horsies_now() AS db_now, \
         horsies.horsies_clock_timestamp() AS db_clock \
     FROM horsies.horsies_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) \
     ORDER BY q.task_run_id",
    &[ParameterType::UuidArray],
);

static COMMIT_WAITS_FOR_REPLICATION: TypedStatement = TypedStatement::new(
    "claims_commit_waits_for_replication",
    "SELECT horsies.horsies_commit_waits_for_replication()",
    &[],
);

static PARK_CLAIMED_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_park_claimed_attempt",
    "WITH prev AS ( \
         SELECT q.task_run_id, q.route_id, q.queue_stripe, q.cluster_stripe \
         FROM horsies.horsies_attempt_queue q \
         WHERE q.task_run_id = $1 \
           AND q.worker_id = $2 \
           AND q.claim_generation = $3 \
           AND q.state = 2 \
         FOR UPDATE \
     ), \
     parked AS ( \
         UPDATE horsies.horsies_attempt_queue q \
         SET state = 4, \
             parked_at = horsies.horsies_now(), \
             worker_id = NULL, \
             claim_generation = NULL, \
             claimed_at = NULL, \
             lease_until = NULL, \
             queue_stripe = NULL, \
             cluster_stripe = NULL \
         FROM prev \
         WHERE q.task_run_id = prev.task_run_id \
         RETURNING prev.route_id, prev.queue_stripe, prev.cluster_stripe \
     ) \
     SELECT \
         p.route_id, \
         horsies.horsies_return_attempt_permits(p.route_id, p.queue_stripe, p.cluster_stripe) \
     FROM parked p",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static END_BEGIN_DEADLINE_PASSED: TypedStatement = TypedStatement::new(
    "claims_end_begin_deadline_passed",
    "SELECT write_status, ended_at \
     FROM horsies.horsies_end_task_run( \
         p_task_run_id => $1, \
         p_retention_class_id => $2, \
         p_ended_by => 5::smallint, \
         p_outcome => 4::smallint, \
         p_worker_id => $3, \
         p_claim_generation => $4, \
         p_error_code => 'DEADLINE_PASSED_BEFORE_ATTEMPT' \
     )",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

static END_BEGIN_RUN_ENDING: TypedStatement = TypedStatement::new(
    "claims_end_begin_run_ending",
    "SELECT write_status, ended_at \
     FROM horsies.horsies_end_task_run( \
         p_task_run_id => $1, \
         p_retention_class_id => $2, \
         p_ended_by => 4::smallint, \
         p_outcome => 3::smallint, \
         p_error_code => 'CANCELLED_BY_RUN' \
     )",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static CALL_RELEASE_ATTEMPT: TypedStatement = TypedStatement::new(
    "claims_release_attempt",
    "SELECT horsies.horsies_release_attempt( \
         $1, \
         $2, \
         $3, \
         CASE WHEN $4::bigint IS NULL THEN NULL ELSE ($4::bigint * interval '1 microsecond') END \
     ) AS outcome",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static CALL_RENEW_ATTEMPT_LEASES: TypedStatement = TypedStatement::new(
    "claims_renew_attempt_leases",
    "SELECT horsies.horsies_renew_attempt_leases( \
         $1, \
         $2::uuid[], \
         $3::bigint[], \
         ($4::bigint * interval '1 microsecond') \
     ) AS renewed",
    &[
        ParameterType::Int4,
        ParameterType::UuidArray,
        ParameterType::Int8Array,
        ParameterType::Int8,
    ],
);

static POLL_ATTEMPT_STOP_STATES: TypedStatement = TypedStatement::new(
    "claims_poll_attempt_stop_states",
    "SELECT \
         q.task_run_id, \
         q.worker_id, \
         q.claim_generation, \
         q.state, \
         q.stop_cause, \
         q.stop_requested_at \
     FROM horsies.horsies_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[])",
    &[ParameterType::UuidArray],
);

// ---------------------------------------------------------------------------
// Public domain types
// ---------------------------------------------------------------------------

/// Error returned when constructing [`SkippedTaskNameIds`] above [`MAX_SKIPPED_TASK_NAME_IDS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("too many skipped task name ids: got {count}, maximum is {MAX_SKIPPED_TASK_NAME_IDS}")]
pub struct TooManySkippedTaskNames {
    pub count: usize,
}

/// Deduplicated, sorted list of `task_name_id`s skipped by a worker claim pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkippedTaskNameIds {
    ids: Vec<i32>,
}

impl SkippedTaskNameIds {
    /// Empty skip list.
    #[cfg(test)]
    pub fn none() -> Self {
        Self { ids: Vec::new() }
    }

    /// Build a bounded, sorted, deduplicated skip list.
    pub fn from_ids(ids: impl IntoIterator<Item = i32>) -> Result<Self, TooManySkippedTaskNames> {
        let mut unique: BTreeSet<i32> = BTreeSet::new();
        for id in ids {
            unique.insert(id);
        }
        if unique.len() > MAX_SKIPPED_TASK_NAME_IDS {
            return Err(TooManySkippedTaskNames {
                count: unique.len(),
            });
        }
        Ok(Self {
            ids: unique.into_iter().collect(),
        })
    }

    pub fn as_slice(&self) -> &[i32] {
        &self.ids
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.ids.len()
    }
}

/// One registered attempt claim route eligible for a claim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimRouteInput {
    pub route_id: i32,
    pub queue_id: i16,
    pub queue_priority: i16,
    pub execution_mode: ExecutionMode,
}

/// Parameters for one [`claim_attempts`] transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimAttemptsRequest {
    pub worker_id: i32,
    pub routes: Vec<ClaimRouteInput>,
    pub limit: usize,
    pub lease: Duration,
    pub skipped_task_name_ids: SkippedTaskNameIds,
}

/// One claimed attempt row returned by [`claim_attempts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedAttempt {
    pub task_run_id: Uuid,
    pub workflow_run_id: Option<Uuid>,
    pub limit_key_digest: Option<Uuid>,
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
    pub claim_generation: i64,
    pub deadline: Option<DateTime<Utc>>,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub task_name_id: i32,
    pub task_name: String,
    pub run_limit_id: Option<i32>,
    pub priority: i16,
    pub attempt: i16,
    pub claims: i16,
    pub origin: i16,
    pub suspect_count: i16,
    pub retention_class_id: i16,
    pub queue_stripe: Option<i16>,
    pub cluster_stripe: Option<i16>,
}

/// Outcome of one [`claim_attempts`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimAttemptsOutcome {
    pub claimed: Vec<ClaimedAttempt>,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
}

/// One registered wake-up claim route eligible for a wake-up claim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpClaimRouteInput {
    pub route_id: i32,
    pub workflow_version_id: i32,
    pub queue_id: i16,
    pub queue_priority: i16,
    pub execution_mode: ExecutionMode,
}

/// Parameters for one [`claim_wake_ups`] transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimWakeUpsRequest {
    pub worker_id: i32,
    pub routes: Vec<WakeUpClaimRouteInput>,
    pub limit: usize,
}

/// One claimed wake-up entry returned by [`claim_wake_ups`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedWakeUp {
    pub workflow_run_id: Uuid,
    pub limit_key_digest: Option<Uuid>,
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
    pub claim_generation: i64,
    pub route_id: i32,
    pub queue_id: i16,
    pub execution_mode: ExecutionMode,
    pub workflow_version_id: i32,
    pub workflow_name: String,
    pub workflow_version: i16,
    pub run_limit_id: Option<i32>,
    pub priority: i16,
    pub retention_class_id: i16,
    pub queue_stripe: Option<i16>,
    pub cluster_stripe: Option<i16>,
}

/// Outcome of one [`claim_wake_ups`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimWakeUpsOutcome {
    pub claimed: Vec<ClaimedWakeUp>,
    pub worker_live: bool,
    pub cluster_permits_exhausted: bool,
    pub exhausted_queue_ids: Vec<i16>,
}

/// Retention class partition geometry loaded from `horsies_retention_classes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionClassMeta {
    Forever,
    Period { leaf_days: u16 },
}

/// The key of the pre-begin read of one claimed attempt: its task run, the
/// retention class of the task run's rows, and the attempt number that the
/// claim took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskRunInputKey {
    pub task_run_id: Uuid,
    pub retention_class_id: i16,
    pub attempt: i16,
}

impl TaskRunInputKey {
    /// The key of the claimed attempt `claimed`. Pure.
    pub fn of_claimed(claimed: &ClaimedAttempt) -> Self {
        Self {
            task_run_id: claimed.task_run_id,
            retention_class_id: claimed.retention_class_id,
            attempt: claimed.attempt,
        }
    }
}

/// The attempts that a claimed attempt replaces, as their superseded
/// attempt rows store them: the stored fact that decides the fresh-process
/// rule of a retry on any worker, also after a worker restart. The probe
/// walks back over the worker losses (seat end 10), newest first, at most
/// [`FRESH_RULE_PROBE_DEPTH`] rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacedAttempt {
    /// The claimed attempt is attempt 1: it replaces no attempt.
    FirstAttempt,
    /// The newest attempt before it that did not end with a worker loss
    /// ended on its seat with `seat_end`.
    Ended { seat_end: SeatEndCode },
    /// Every attempt before it ended with a worker loss: none gives a
    /// verdict on a child process.
    OnlyWorkerLosses,
    /// The probe read [`FRESH_RULE_PROBE_DEPTH`] attempts before it, all
    /// worker losses, and older attempts remain: the rule fails closed.
    ProbeBoundReached,
}

impl ReplacedAttempt {
    /// Whether the claimed attempt runs alone in a fresh isolated child as
    /// a fresh-process confirmation: the walk found an attempt lost in a
    /// reused child process that held only it (seat end 16), or it reached
    /// its bound with worker losses only. Pure.
    pub fn needs_fresh_process_confirmation(self) -> bool {
        match self {
            Self::FirstAttempt | Self::OnlyWorkerLosses => false,
            Self::Ended { seat_end } => seat_end == SeatEndCode::LostInReusedChildProcess,
            Self::ProbeBoundReached => true,
        }
    }

    /// The replaced attempts of the claimed attempt `attempt` of
    /// `task_run_id`, from the rows that the probe of its superseded
    /// attempt rows read, newest first: their attempts and their seat ends
    /// (`None`: no row).
    ///
    /// # Panics
    ///
    /// When the stored facts break their invariants, a defect: an attempt
    /// after the first with a missing superseded row of an attempt before it
    /// (every retry writes that row in the end that wrote the retry), a row
    /// for attempt 1, or a seat end outside its CHECK.
    fn of_probe(
        task_run_id: Uuid,
        attempt: i16,
        attempts: Option<Vec<i16>>,
        seat_ends: Option<Vec<i16>>,
    ) -> Self {
        let rows = probed_rows(task_run_id, attempts, seat_ends);
        match (attempt, rows) {
            (1, None) => Self::FirstAttempt,
            (1, Some(rows)) => panic!(
                "attempt 1 of task run {task_run_id} reads superseded attempt rows {rows:?}, \
                 which no attempt before it can have"
            ),
            (_, rows) => {
                let seat_ends =
                    contiguous_seat_ends(task_run_id, attempt, rows.unwrap_or_default());
                let older = match attempt - 1 > FRESH_RULE_PROBE_DEPTH {
                    true => OlderRows::MayRemain,
                    false => OlderRows::NoneLeft,
                };
                match walk_back(&seat_ends, older) {
                    FreshRuleWalk::Decided { seat_end } => Self::Ended { seat_end },
                    FreshRuleWalk::OnlyWorkerLosses => Self::OnlyWorkerLosses,
                    FreshRuleWalk::BoundReached => Self::ProbeBoundReached,
                }
            }
        }
    }
}

/// The rows of the probe of `task_run_id`: each attempt with its stored
/// seat end, newest first (`None`: no row).
///
/// # Panics
///
/// When the two aggregates of one probe disagree, a defect of the probe
/// statement: both come from the same rows.
fn probed_rows(
    task_run_id: Uuid,
    attempts: Option<Vec<i16>>,
    seat_ends: Option<Vec<i16>>,
) -> Option<Vec<(i16, i16)>> {
    match (attempts, seat_ends) {
        (None, None) => None,
        (Some(attempts), Some(seat_ends)) if attempts.len() == seat_ends.len() => {
            Some(attempts.into_iter().zip(seat_ends).collect())
        }
        (attempts, seat_ends) => panic!(
            "the probe of the superseded attempts of task run {task_run_id} gave attempts \
             {attempts:?} and seat ends {seat_ends:?}, which come from the same rows"
        ),
    }
}

/// The seat ends of `rows`, the superseded attempts before the claimed
/// attempt `attempt` of `task_run_id`, newest first.
///
/// # Panics
///
/// When `rows` are not exactly the attempts `attempt − 1` down to the
/// bound of the probe (a missing row), or a seat end is outside its CHECK:
/// defects of the stored facts.
fn contiguous_seat_ends(
    task_run_id: Uuid,
    attempt: i16,
    rows: Vec<(i16, i16)>,
) -> Vec<SeatEndCode> {
    let reach = (attempt - 1).min(FRESH_RULE_PROBE_DEPTH);
    let expected: Vec<i16> = (attempt - reach..attempt).rev().collect();
    let read: Vec<i16> = rows.iter().map(|(before, _)| *before).collect();
    if read != expected {
        panic!(
            "attempt {attempt} of task run {task_run_id} reads superseded attempt rows of \
             attempts {read:?}, not {expected:?}: the end that wrote each retry wrote the row of \
             the attempt before it"
        );
    }
    rows.into_iter()
        .map(|(before, code)| match SeatEndCode::from_db_code(code) {
            Some(seat_end) => seat_end,
            None => panic!(
                "the superseded attempt {before} of task run {task_run_id} has seat end {code}, \
                 outside its CHECK"
            ),
        })
        .collect()
}

/// Input and execution metadata loaded from `horsies_task_runs` before `begin`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRunInputRow {
    pub task_run_id: Uuid,
    /// The attempt that the claimed attempt replaces.
    pub replaced_attempt: ReplacedAttempt,
    pub retention_class_id: i16,
    pub input: Vec<u8>,
    pub options_id: i32,
    pub options_encoded: Vec<u8>,
    pub max_attempts: i16,
    pub deadline_scope: Option<i16>,
    pub trace_id: Option<Uuid>,
    pub trace_carrier: Option<String>,
    pub rerun_root_task_run_id: Option<Uuid>,
    pub step_seq: Option<i32>,
    pub invocation: i16,
    pub workflow_run_id: Option<Uuid>,
    /// The codec root of the task run's tree
    /// ([`crate::core::value_codec::value_tree_root`]): the root workflow run
    /// of its owning workflow run, or its rerun chain root, or itself.
    pub tree_root: Uuid,
    /// The name of the schedule that fired the task run (origin 2): its
    /// stored input is under the schedule's synthetic codec root.
    pub schedule_name: Option<String>,
}

/// Result of [`read_task_run_inputs`] over a batch of `(task_run_id, retention_class_id)` pairs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskRunInputReadOutcome {
    pub found: HashMap<Uuid, TaskRunInputRow>,
    pub missing_leaves: HashMap<Uuid, String>,
    pub absent: Vec<Uuid>,
}

/// Input item for [`begin_attempt_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeginAttemptItem {
    pub task_run_id: Uuid,
    pub claim_generation: i64,
    pub retention_class_id: i16,
    pub origin: i16,
    pub attempt: i16,
    pub deadline: Option<DateTime<Utc>>,
    pub deadline_scope: Option<i16>,
    pub workflow_run_id: Option<Uuid>,
    pub run_limit_id: Option<i32>,
    pub limit_key_digest: Option<Uuid>,
}

impl BeginAttemptItem {
    /// Builds a [`BeginAttemptItem`] from a [`ClaimedAttempt`] and optional `deadline_scope`.
    pub fn from_claimed(claimed: &ClaimedAttempt, deadline_scope: Option<i16>) -> Self {
        Self {
            task_run_id: claimed.task_run_id,
            claim_generation: claimed.claim_generation,
            retention_class_id: claimed.retention_class_id,
            origin: claimed.origin,
            attempt: claimed.attempt,
            deadline: claimed.deadline,
            deadline_scope,
            workflow_run_id: claimed.workflow_run_id,
            run_limit_id: claimed.run_limit_id,
            limit_key_digest: claimed.limit_key_digest,
        }
    }

    fn clears_deadline_on_begin(&self) -> bool {
        self.attempt == 1
            && self.deadline.is_some()
            && self.deadline_scope == Some(DEADLINE_SCOPE_BEFORE_FIRST_ATTEMPT)
    }

    fn is_group_b(&self) -> bool {
        self.origin == ORIGIN_WORKFLOW_STEP
    }
}

/// Stop facts present when an attempt is already in `state = 5` (stop requested).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopRequestFacts {
    pub stop_cause: i16,
    pub stop_requested_at: DateTime<Utc>,
}

/// Exact per-item reconciliation outcome of [`begin_attempt_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeginAttemptOutcome {
    /// Transitioned `state = 2 -> 3` in this transaction.
    Begun {
        begun_at: DateTime<Utc>,
        effective_deadline: Option<DateTime<Utc>>,
    },
    /// Already in `state = 3` or `state = 5` under the same `(worker_id, claim_generation)`.
    ///
    /// When `stop_requested` is `None`, the previous `begin` committed and its reply
    /// was lost — the parent dispatches to a child. When `stop_requested` is `Some`,
    /// the attempt was cancelled before launch — the parent skips child dispatch and
    /// finalizes directly with `ended_how = 20`.
    AlreadyBegun {
        begun_at: DateTime<Utc>,
        effective_deadline: Option<DateTime<Utc>>,
        stop_requested: Option<StopRequestFacts>,
    },
    /// Claim was lost to another worker/generation or row disappeared without an end row.
    LostClaim,
    /// Attempt row was already removed and its terminal row exists in `horsies_task_run_ends`.
    AlreadyEnded {
        ended_at: DateTime<Utc>,
        outcome: i16,
        ended_by: i16,
    },
    /// Target partitioned leaf relation does not exist (`to_regclass IS NULL` / `42P01`).
    MissingLeaf { leaf_name: String },
    /// Claim lease had expired before `begin`; released back to `state = 1` in this tx.
    LeaseExpired,
    /// Claim lease is live but `due_at > horsies_now()` (e.g., probation retry waiting).
    NotDue { due_at: DateTime<Utc> },
    /// Deadline passed before `begin`; ended via `horsies_end_task_run` (`ended_by = 5`).
    DeadlinePassed { ended_at: DateTime<Utc> },
    /// Owning workflow run is paused (`state = 2`); parked (`state = 4`) with permits returned.
    RunPaused,
    /// Owning workflow run is quarantined (`state IN (3, 6)`); parked (`state = 4`) with permits returned.
    RunQuarantined,
    /// Owning workflow run is ending or ended (`state IN (4, 5, 7, 8, 9, 10)`); ended (`ended_by = 4`).
    RunEnding { ended_at: DateTime<Utc> },
}

/// Batch result of [`begin_attempt_batch`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BeginBatchResult {
    pub outcomes: HashMap<Uuid, BeginAttemptOutcome>,
}

/// Outcome of [`release_attempt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseAttemptOutcome {
    Released,
    SourceStateConflict,
    LostClaim,
    TaskAbsent,
}

/// Observed state of a live attempt polled for cancel/stop routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptStopState {
    /// Still owned by this `(worker_id, claim_generation)` and running (`state = 3`).
    Running,
    /// Still owned by this `(worker_id, claim_generation)` with stop requested (`state = 5`).
    StopRequested(StopRequestFacts),
    /// Still owned by this `(worker_id, claim_generation)` in `state = 2` (claimed not begun).
    ClaimedNotBegun,
    /// Row absent or owned by a different worker/generation.
    ClaimLost,
}

// ---------------------------------------------------------------------------
// Leaf naming helpers
// ---------------------------------------------------------------------------

/// Computes the exact leaf table name for `id` in `table` (`horsies_task_runs`,
/// `horsies_task_run_ends`, or `horsies_workflow_runs`).
///
/// Uses [`uuid_time_birth_at`] so both client UUIDv7 and engine-minted UUIDv8 ids
/// map cleanly to their birth leaf.
pub(crate) fn retention_leaf_name(
    table: &str,
    id: Uuid,
    retention_class_id: i16,
    meta: RetentionClassMeta,
) -> Result<String, BrokerError> {
    let ident = match meta {
        RetentionClassMeta::Forever => class_partition_name(table, retention_class_id)
            .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?,
        RetentionClassMeta::Period { leaf_days } => {
            let birth = uuid_time_birth_at(id).ok_or_else(|| {
                BrokerError::HistoryReadContract(format!(
                    "id {id} is neither a UUIDv7 nor an engine UUIDv8 timestamped id"
                ))
            })?;
            let (lower_date, _) = aligned_range_for_date(birth.date_naive(), leaf_days);
            period_leaf_name(table, retention_class_id, lower_date)
                .map_err(|err| BrokerError::HistoryReadContract(err.to_string()))?
        }
    };
    Ok(ident.as_str().to_owned())
}

pub(crate) fn is_undefined_table(failure: &StatementFailure) -> bool {
    matches!(
        failure,
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(db_err),
            ..
        } if db_err.code().code() == "42P01"
    )
}

pub(crate) async fn load_retention_classes_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    class_ids: &[i16],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, RetentionClassMeta>, BrokerError> {
    if class_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let stmt = LOAD_RETENTION_CLASSES.bind().value(&class_ids).finish();
    let rows = query_on(conn, log, &stmt, deadline).await?;
    decode_retention_classes(&rows)
}

pub(crate) async fn load_retention_classes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    class_ids: &[i16],
    deadline: WorkDeadline,
) -> Result<HashMap<i16, RetentionClassMeta>, BrokerError> {
    if class_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let stmt = LOAD_RETENTION_CLASSES.bind().value(&class_ids).finish();
    let rows = query_in(tx, log, &stmt, deadline).await?;
    decode_retention_classes(&rows)
}

fn decode_retention_classes(
    rows: &[crate::db::Row],
) -> Result<HashMap<i16, RetentionClassMeta>, BrokerError> {
    let mut out = HashMap::with_capacity(rows.len());
    for row in rows {
        let class_id: i16 = column(row, &LOAD_RETENTION_CLASSES, "retention_class_id")?;
        let kind: i16 = column(row, &LOAD_RETENTION_CLASSES, "kind")?;
        let leaf_days: Option<i16> = column(row, &LOAD_RETENTION_CLASSES, "leaf_days")?;
        let meta = match kind {
            1 => {
                let days = leaf_days
                    .and_then(|d| u16::try_from(d).ok())
                    .ok_or_else(|| RowDecodeError::Shape {
                        statement: LOAD_RETENTION_CLASSES.name(),
                        reason: format!(
                            "period retention class {class_id} has invalid leaf_days {leaf_days:?}"
                        ),
                    })?;
                RetentionClassMeta::Period { leaf_days: days }
            }
            2 => RetentionClassMeta::Forever,
            other => {
                return Err(RowDecodeError::Shape {
                    statement: LOAD_RETENTION_CLASSES.name(),
                    reason: format!("unknown retention class kind {other}"),
                }
                .into());
            }
        };
        out.insert(class_id, meta);
    }
    Ok(out)
}

fn duration_to_micros_i64(duration: Duration, label: &'static str) -> Result<i64, BrokerError> {
    let micros = duration.as_micros();
    if micros == 0 {
        return Err(BrokerError::HistoryReadContract(format!(
            "{label} must be greater than zero"
        )));
    }
    i64::try_from(micros).map_err(|_| {
        BrokerError::HistoryReadContract(format!("{label} overflows PostgreSQL int8 microseconds"))
    })
}

async fn commit_or_error(tx: Transaction<'_>, deadline: WorkDeadline) -> Result<(), BrokerError> {
    tx.commit(deadline).await.map_err(BrokerError::from)
}

// ---------------------------------------------------------------------------
// 1. Attempt claim (`claim_attempts`)
// ---------------------------------------------------------------------------

struct LockedPoolStripes {
    stripes: Vec<(i16, i32)>,
    total_free: usize,
}

async fn lock_pool_stripes_ascending(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    pool_id: i16,
    want: usize,
    deadline: WorkDeadline,
) -> Result<LockedPoolStripes, BrokerError> {
    let mut stripes: Vec<(i16, i32)> = Vec::new();
    let mut total_free: usize = 0;

    let first_stmt = LOCK_FIRST_FREE_STRIPE.bind().value(&pool_id).finish();
    let first_rows = query_in(tx, log, &first_stmt, deadline).await?;
    let Some(first_row) = first_row(first_rows) else {
        return Ok(LockedPoolStripes {
            stripes,
            total_free: 0,
        });
    };
    let first_stripe: i16 = column(&first_row, &LOCK_FIRST_FREE_STRIPE, "stripe")?;
    let first_free: i32 = column(&first_row, &LOCK_FIRST_FREE_STRIPE, "free")?;
    if first_free > 0 {
        stripes.push((first_stripe, first_free));
        total_free = total_free.saturating_add(usize::try_from(first_free).unwrap_or(0));
    }
    let mut last_stripe = first_stripe;

    while total_free < want {
        let remaining = want.saturating_sub(total_free);
        let fetch_limit = i32::try_from(remaining.min(64)).unwrap_or(64);
        let more_stmt = LOCK_MORE_FREE_STRIPES
            .bind()
            .value(&pool_id)
            .value(&last_stripe)
            .value(&fetch_limit)
            .finish();
        let rows = query_in(tx, log, &more_stmt, deadline).await?;
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            let stripe: i16 = column(row, &LOCK_MORE_FREE_STRIPES, "stripe")?;
            let free: i32 = column(row, &LOCK_MORE_FREE_STRIPES, "free")?;
            last_stripe = stripe;
            if free > 0 {
                stripes.push((stripe, free));
                total_free = total_free.saturating_add(usize::try_from(free).unwrap_or(0));
                if total_free >= want {
                    break;
                }
            }
        }
    }

    Ok(LockedPoolStripes {
        stripes,
        total_free,
    })
}

/// Claims up to `request.limit` due waiting attempts for `request.worker_id`.
///
/// Enforces:
/// - live worker check (`horsies_workers ... dead_at IS NULL FOR SHARE`)
/// - queue pauses (`horsies_queue_pauses`)
/// - queue and cluster permit stripes (`horsies_queue_permit_pools` /
///   `horsies_queue_permit_stripes`, locked in ascending `(pool_id, stripe)` order)
/// - skipped task names (`NOT coalesce(e.task_name_id = ANY($skipped), false)`)
/// - route priority ordering `(queue_priority, priority, due_at, task_run_id)`
///   with `FOR UPDATE SKIP LOCKED`
pub(crate) async fn claim_attempts(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimAttemptsRequest,
) -> Result<ClaimAttemptsOutcome, BrokerError> {
    if request.limit == 0 || request.routes.is_empty() {
        return Ok(ClaimAttemptsOutcome {
            claimed: Vec::new(),
            worker_live: true,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
        });
    }

    let lease_us = duration_to_micros_i64(request.lease, "claim lease")?;
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_LIVE_WORKER_FOR_SHARE, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let _ = execute_in(
        &mut tx,
        log,
        &SET_LOCAL_SYNC_COMMIT_OFF.bind().finish(),
        deadline,
    )
    .await?;

    // 1. Load relevant permit pools (cluster pool + queue pools for requested queues)
    //    ordered by ascending pool_id, and lock permit stripes in ascending (pool_id, stripe)
    //    order BEFORE touching attempt rows.
    let distinct_queues: Vec<i16> = {
        let mut set = BTreeSet::new();
        for route in &request.routes {
            set.insert(route.queue_id);
        }
        set.into_iter().collect()
    };

    let pool_rows = query_in(
        &mut tx,
        log,
        &LOAD_PERMIT_POOLS.bind().value(&distinct_queues).finish(),
        deadline,
    )
    .await?;

    let mut cluster_pool_id: Option<i16> = None;
    let mut queue_pool_ids: HashMap<i16, i16> = HashMap::new();
    let mut locked_cluster: Option<LockedPoolStripes> = None;
    let mut locked_queues: HashMap<i16, LockedPoolStripes> = HashMap::new();

    for row in &pool_rows {
        let pool_id: i16 = column(row, &LOAD_PERMIT_POOLS, "pool_id")?;
        let kind: i16 = column(row, &LOAD_PERMIT_POOLS, "kind")?;
        let queue_id: Option<i16> = column(row, &LOAD_PERMIT_POOLS, "queue_id")?;
        let locked =
            lock_pool_stripes_ascending(&mut tx, log, pool_id, request.limit, deadline).await?;
        match kind {
            2 => {
                cluster_pool_id = Some(pool_id);
                locked_cluster = Some(locked);
            }
            1 => {
                if let Some(qid) = queue_id {
                    queue_pool_ids.insert(qid, pool_id);
                    locked_queues.insert(qid, locked);
                }
            }
            other => {
                roll_back(tx, deadline).await?;
                return Err(RowDecodeError::Shape {
                    statement: LOAD_PERMIT_POOLS.name(),
                    reason: format!("unknown permit pool kind {other}"),
                }
                .into());
            }
        }
    }

    // 2. Lock live worker row FOR SHARE.
    let worker_rows = query_in(
        &mut tx,
        log,
        &LOCK_LIVE_WORKER_FOR_SHARE
            .bind()
            .value(&request.worker_id)
            .finish(),
        deadline,
    )
    .await?;
    if worker_rows.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(ClaimAttemptsOutcome {
            claimed: Vec::new(),
            worker_live: false,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
        });
    }

    // 3. Determine effective cluster limit and per-queue limits from locked stripes.
    let effective_limit = match &locked_cluster {
        Some(cluster) => {
            if cluster.total_free == 0 {
                roll_back(tx, deadline).await?;
                return Ok(ClaimAttemptsOutcome {
                    claimed: Vec::new(),
                    worker_live: true,
                    cluster_permits_exhausted: true,
                    exhausted_queue_ids: Vec::new(),
                });
            }
            request.limit.min(cluster.total_free)
        }
        None => request.limit,
    };

    let mut exhausted_queue_ids = Vec::new();
    let mut eligible_routes: Vec<(ClaimRouteInput, usize)> =
        Vec::with_capacity(request.routes.len());
    let mut seen_exhausted = BTreeSet::new();

    for &route in &request.routes {
        if let Some(q_locked) = locked_queues.get(&route.queue_id) {
            if q_locked.total_free == 0 {
                if seen_exhausted.insert(route.queue_id) {
                    exhausted_queue_ids.push(route.queue_id);
                }
                continue;
            }
            eligible_routes.push((route, q_locked.total_free.min(effective_limit)));
        } else {
            eligible_routes.push((route, effective_limit));
        }
    }

    if eligible_routes.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(ClaimAttemptsOutcome {
            claimed: Vec::new(),
            worker_live: true,
            cluster_permits_exhausted: false,
            exhausted_queue_ids,
        });
    }

    eligible_routes.sort_by_key(|(r, _)| (r.queue_priority, r.route_id));

    // 4. Expand locked stripes into 1-based ordinal slot assignments.
    let mut cluster_slot_ords: Vec<i32> = Vec::new();
    let mut cluster_slot_stripes: Vec<i16> = Vec::new();
    if let Some(cluster) = &locked_cluster {
        let mut ord: i32 = 1;
        'outer_cluster: for &(stripe, free) in &cluster.stripes {
            for _ in 0..free {
                if usize::try_from(ord).unwrap_or(usize::MAX) > effective_limit {
                    break 'outer_cluster;
                }
                cluster_slot_ords.push(ord);
                cluster_slot_stripes.push(stripe);
                ord += 1;
            }
        }
    }

    let mut queue_slot_queues: Vec<i16> = Vec::new();
    let mut queue_slot_ords: Vec<i32> = Vec::new();
    let mut queue_slot_stripes: Vec<i16> = Vec::new();
    for (&qid, q_locked) in &locked_queues {
        let cap = q_locked.total_free.min(effective_limit);
        if cap == 0 {
            continue;
        }
        let mut ord: i32 = 1;
        'outer_queue: for &(stripe, free) in &q_locked.stripes {
            for _ in 0..free {
                if usize::try_from(ord).unwrap_or(usize::MAX) > cap {
                    break 'outer_queue;
                }
                queue_slot_queues.push(qid);
                queue_slot_ords.push(ord);
                queue_slot_stripes.push(stripe);
                ord += 1;
            }
        }
    }

    let route_ids: Vec<i32> = eligible_routes.iter().map(|(r, _)| r.route_id).collect();
    let queue_ids: Vec<i16> = eligible_routes.iter().map(|(r, _)| r.queue_id).collect();
    let queue_priorities: Vec<i16> = eligible_routes
        .iter()
        .map(|(r, _)| r.queue_priority)
        .collect();
    let queue_limits: Vec<i32> = eligible_routes
        .iter()
        .map(|(_, lim)| i32::try_from(*lim).unwrap_or(i32::MAX))
        .collect();
    let needs_per_queue_cap = eligible_routes
        .iter()
        .any(|(_, lim)| *lim < effective_limit);
    let skipped_ids: Vec<i32> = request.skipped_task_name_ids.as_slice().to_vec();
    let limit_i32 = i32::try_from(effective_limit).unwrap_or(i32::MAX);

    let (claim_stmt_def, rows) = if needs_per_queue_cap {
        let bound = CLAIM_ATTEMPTS_CAPPED
            .bind()
            .value(&route_ids)
            .value(&queue_ids)
            .value(&queue_priorities)
            .value(&queue_limits)
            .value(&skipped_ids)
            .value(&limit_i32)
            .value(&request.worker_id)
            .value(&lease_us)
            .value(&queue_slot_queues)
            .value(&queue_slot_ords)
            .value(&queue_slot_stripes)
            .value(&cluster_slot_ords)
            .value(&cluster_slot_stripes)
            .finish();
        (
            &CLAIM_ATTEMPTS_CAPPED,
            query_in(&mut tx, log, &bound, deadline).await?,
        )
    } else {
        let bound = CLAIM_ATTEMPTS_SIMPLE
            .bind()
            .value(&route_ids)
            .value(&queue_ids)
            .value(&queue_priorities)
            .value(&skipped_ids)
            .value(&limit_i32)
            .value(&request.worker_id)
            .value(&lease_us)
            .value(&queue_slot_queues)
            .value(&queue_slot_ords)
            .value(&queue_slot_stripes)
            .value(&cluster_slot_ords)
            .value(&cluster_slot_stripes)
            .finish();
        (
            &CLAIM_ATTEMPTS_SIMPLE,
            query_in(&mut tx, log, &bound, deadline).await?,
        )
    };

    // 5. Decode claimed rows and tally exact stripe consumption.
    let mut claimed = Vec::with_capacity(rows.len());
    let mut stripe_usage: BTreeMap<(i16, i16), i32> = BTreeMap::new();

    for row in &rows {
        let mode_code: i16 = column(row, claim_stmt_def, "execution_mode")?;
        let execution_mode =
            ExecutionMode::from_db_code(mode_code).ok_or_else(|| RowDecodeError::Shape {
                statement: claim_stmt_def.name(),
                reason: format!("unknown execution_mode code {mode_code}"),
            })?;
        let queue_id: i16 = column(row, claim_stmt_def, "queue_id")?;
        let queue_stripe: Option<i16> = column(row, claim_stmt_def, "queue_stripe")?;
        let cluster_stripe: Option<i16> = column(row, claim_stmt_def, "cluster_stripe")?;

        if let (Some(stripe), Some(&q_pool)) = (queue_stripe, queue_pool_ids.get(&queue_id)) {
            *stripe_usage.entry((q_pool, stripe)).or_insert(0) += 1;
        }
        if let (Some(stripe), Some(c_pool)) = (cluster_stripe, cluster_pool_id) {
            *stripe_usage.entry((c_pool, stripe)).or_insert(0) += 1;
        }

        claimed.push(ClaimedAttempt {
            task_run_id: column(row, claim_stmt_def, "task_run_id")?,
            workflow_run_id: column(row, claim_stmt_def, "workflow_run_id")?,
            limit_key_digest: column(row, claim_stmt_def, "limit_key_digest")?,
            due_at: column(row, claim_stmt_def, "due_at")?,
            claimed_at: column(row, claim_stmt_def, "claimed_at")?,
            lease_until: column(row, claim_stmt_def, "lease_until")?,
            claim_generation: column(row, claim_stmt_def, "claim_generation")?,
            deadline: column(row, claim_stmt_def, "deadline")?,
            route_id: column(row, claim_stmt_def, "route_id")?,
            queue_id,
            execution_mode,
            task_name_id: column(row, claim_stmt_def, "task_name_id")?,
            task_name: column(row, claim_stmt_def, "task_name")?,
            run_limit_id: column(row, claim_stmt_def, "run_limit_id")?,
            priority: column(row, claim_stmt_def, "priority")?,
            attempt: column(row, claim_stmt_def, "attempt")?,
            claims: column(row, claim_stmt_def, "claims")?,
            origin: column(row, claim_stmt_def, "origin")?,
            suspect_count: column(row, claim_stmt_def, "suspect_count")?,
            retention_class_id: column(row, claim_stmt_def, "retention_class_id")?,
            queue_stripe,
            cluster_stripe,
        });
    }

    // 6. Decrement only actually-consumed permit stripes in ascending (pool_id, stripe) order.
    if !stripe_usage.is_empty() {
        let mut up_pools = Vec::with_capacity(stripe_usage.len());
        let mut up_stripes = Vec::with_capacity(stripe_usage.len());
        let mut up_used = Vec::with_capacity(stripe_usage.len());
        for ((pid, stripe), used) in stripe_usage {
            up_pools.push(pid);
            up_stripes.push(stripe);
            up_used.push(used);
        }
        let consume_stmt = CONSUME_LOCKED_STRIPES
            .bind()
            .value(&up_pools)
            .value(&up_stripes)
            .value(&up_used)
            .finish();
        let _ = execute_in(&mut tx, log, &consume_stmt, deadline).await?;
    }

    commit_or_error(tx, deadline).await?;

    Ok(ClaimAttemptsOutcome {
        claimed,
        worker_live: true,
        cluster_permits_exhausted: false,
        exhausted_queue_ids,
    })
}

// ---------------------------------------------------------------------------
// 1b. Wake-up claim (`claim_wake_ups`)
// ---------------------------------------------------------------------------

/// Claims up to `request.limit` due waiting wake-ups for `request.worker_id`.
///
/// Enforces:
/// - live worker check (`horsies_workers ... dead_at IS NULL FOR SHARE`)
/// - queue pauses (`horsies_queue_pauses`)
/// - queue and cluster permit stripes (`horsies_queue_permit_pools` /
///   `horsies_queue_permit_stripes`, locked in ascending `(pool_id, stripe)` order;
///   unlimited queues and clusters touch no stripe table)
/// - route priority ordering `(queue_priority, priority, due_at, workflow_run_id)`
///   with `FOR UPDATE SKIP LOCKED`
/// - zero prefetch: callers pass only free seats of the routes' execution mode.
pub async fn claim_wake_ups(
    pool: &CorePool,
    log: StatementLog,
    request: &ClaimWakeUpsRequest,
) -> Result<ClaimWakeUpsOutcome, BrokerError> {
    if request.limit == 0 || request.routes.is_empty() {
        return Ok(ClaimWakeUpsOutcome {
            claimed: Vec::new(),
            worker_live: true,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
        });
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOCK_LIVE_WORKER_FOR_SHARE, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    let _ = execute_in(
        &mut tx,
        log,
        &SET_LOCAL_SYNC_COMMIT_OFF.bind().finish(),
        deadline,
    )
    .await?;

    // 1. Load relevant permit pools (cluster pool + queue pools for requested queues)
    //    ordered by ascending pool_id, and lock permit stripes in ascending (pool_id, stripe)
    //    order BEFORE touching wake-up queue rows.
    let distinct_queues: Vec<i16> = {
        let mut set = BTreeSet::new();
        for route in &request.routes {
            set.insert(route.queue_id);
        }
        set.into_iter().collect()
    };

    let pool_rows = query_in(
        &mut tx,
        log,
        &LOAD_PERMIT_POOLS.bind().value(&distinct_queues).finish(),
        deadline,
    )
    .await?;

    let mut cluster_pool_id: Option<i16> = None;
    let mut queue_pool_ids: HashMap<i16, i16> = HashMap::new();
    let mut locked_cluster: Option<LockedPoolStripes> = None;
    let mut locked_queues: HashMap<i16, LockedPoolStripes> = HashMap::new();

    for row in &pool_rows {
        let pool_id: i16 = column(row, &LOAD_PERMIT_POOLS, "pool_id")?;
        let kind: i16 = column(row, &LOAD_PERMIT_POOLS, "kind")?;
        let queue_id: Option<i16> = column(row, &LOAD_PERMIT_POOLS, "queue_id")?;
        let locked =
            lock_pool_stripes_ascending(&mut tx, log, pool_id, request.limit, deadline).await?;
        match kind {
            2 => {
                cluster_pool_id = Some(pool_id);
                locked_cluster = Some(locked);
            }
            1 => {
                if let Some(qid) = queue_id {
                    queue_pool_ids.insert(qid, pool_id);
                    locked_queues.insert(qid, locked);
                }
            }
            other => {
                roll_back(tx, deadline).await?;
                return Err(RowDecodeError::Shape {
                    statement: LOAD_PERMIT_POOLS.name(),
                    reason: format!("unknown permit pool kind {other}"),
                }
                .into());
            }
        }
    }

    // 2. Lock live worker row FOR SHARE.
    let worker_rows = query_in(
        &mut tx,
        log,
        &LOCK_LIVE_WORKER_FOR_SHARE
            .bind()
            .value(&request.worker_id)
            .finish(),
        deadline,
    )
    .await?;
    if worker_rows.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(ClaimWakeUpsOutcome {
            claimed: Vec::new(),
            worker_live: false,
            cluster_permits_exhausted: false,
            exhausted_queue_ids: Vec::new(),
        });
    }

    // 3. Determine effective cluster limit and per-queue limits from locked stripes.
    let effective_limit = match &locked_cluster {
        Some(cluster) => {
            if cluster.total_free == 0 {
                roll_back(tx, deadline).await?;
                return Ok(ClaimWakeUpsOutcome {
                    claimed: Vec::new(),
                    worker_live: true,
                    cluster_permits_exhausted: true,
                    exhausted_queue_ids: Vec::new(),
                });
            }
            request.limit.min(cluster.total_free)
        }
        None => request.limit,
    };

    let mut exhausted_queue_ids = Vec::new();
    let mut eligible_routes: Vec<(WakeUpClaimRouteInput, usize)> =
        Vec::with_capacity(request.routes.len());
    let mut seen_exhausted = BTreeSet::new();

    for &route in &request.routes {
        if let Some(q_locked) = locked_queues.get(&route.queue_id) {
            if q_locked.total_free == 0 {
                if seen_exhausted.insert(route.queue_id) {
                    exhausted_queue_ids.push(route.queue_id);
                }
                continue;
            }
            eligible_routes.push((route, q_locked.total_free.min(effective_limit)));
        } else {
            eligible_routes.push((route, effective_limit));
        }
    }

    if eligible_routes.is_empty() {
        roll_back(tx, deadline).await?;
        return Ok(ClaimWakeUpsOutcome {
            claimed: Vec::new(),
            worker_live: true,
            cluster_permits_exhausted: false,
            exhausted_queue_ids,
        });
    }

    eligible_routes.sort_by_key(|(r, _)| (r.queue_priority, r.route_id));

    // 4. Expand locked stripes into 1-based ordinal slot assignments.
    let mut cluster_slot_ords: Vec<i32> = Vec::new();
    let mut cluster_slot_stripes: Vec<i16> = Vec::new();
    if let Some(cluster) = &locked_cluster {
        let mut ord: i32 = 1;
        'outer_cluster: for &(stripe, free) in &cluster.stripes {
            for _ in 0..free {
                if usize::try_from(ord).unwrap_or(usize::MAX) > effective_limit {
                    break 'outer_cluster;
                }
                cluster_slot_ords.push(ord);
                cluster_slot_stripes.push(stripe);
                ord += 1;
            }
        }
    }

    let mut queue_slot_queues: Vec<i16> = Vec::new();
    let mut queue_slot_ords: Vec<i32> = Vec::new();
    let mut queue_slot_stripes: Vec<i16> = Vec::new();
    for (&qid, q_locked) in &locked_queues {
        let cap = q_locked.total_free.min(effective_limit);
        if cap == 0 {
            continue;
        }
        let mut ord: i32 = 1;
        'outer_queue: for &(stripe, free) in &q_locked.stripes {
            for _ in 0..free {
                if usize::try_from(ord).unwrap_or(usize::MAX) > cap {
                    break 'outer_queue;
                }
                queue_slot_queues.push(qid);
                queue_slot_ords.push(ord);
                queue_slot_stripes.push(stripe);
                ord += 1;
            }
        }
    }

    let route_ids: Vec<i32> = eligible_routes.iter().map(|(r, _)| r.route_id).collect();
    let queue_ids: Vec<i16> = eligible_routes.iter().map(|(r, _)| r.queue_id).collect();
    let queue_priorities: Vec<i16> = eligible_routes
        .iter()
        .map(|(r, _)| r.queue_priority)
        .collect();
    let queue_limits: Vec<i32> = eligible_routes
        .iter()
        .map(|(_, lim)| i32::try_from(*lim).unwrap_or(i32::MAX))
        .collect();
    let needs_per_queue_cap = eligible_routes
        .iter()
        .any(|(_, lim)| *lim < effective_limit);
    let limit_i32 = i32::try_from(effective_limit).unwrap_or(i32::MAX);

    let (claim_stmt_def, rows) = if needs_per_queue_cap {
        let bound = CLAIM_WAKE_UPS_CAPPED
            .bind()
            .value(&route_ids)
            .value(&queue_ids)
            .value(&queue_priorities)
            .value(&queue_limits)
            .value(&limit_i32)
            .value(&request.worker_id)
            .value(&queue_slot_queues)
            .value(&queue_slot_ords)
            .value(&queue_slot_stripes)
            .value(&cluster_slot_ords)
            .value(&cluster_slot_stripes)
            .finish();
        (
            &CLAIM_WAKE_UPS_CAPPED,
            query_in(&mut tx, log, &bound, deadline).await?,
        )
    } else {
        let bound = CLAIM_WAKE_UPS_SIMPLE
            .bind()
            .value(&route_ids)
            .value(&queue_ids)
            .value(&queue_priorities)
            .value(&limit_i32)
            .value(&request.worker_id)
            .value(&queue_slot_queues)
            .value(&queue_slot_ords)
            .value(&queue_slot_stripes)
            .value(&cluster_slot_ords)
            .value(&cluster_slot_stripes)
            .finish();
        (
            &CLAIM_WAKE_UPS_SIMPLE,
            query_in(&mut tx, log, &bound, deadline).await?,
        )
    };

    // 5. Decode claimed rows and tally exact stripe consumption.
    let mut claimed = Vec::with_capacity(rows.len());
    let mut stripe_usage: BTreeMap<(i16, i16), i32> = BTreeMap::new();

    for row in &rows {
        let mode_code: i16 = column(row, claim_stmt_def, "execution_mode")?;
        let execution_mode =
            ExecutionMode::from_db_code(mode_code).ok_or_else(|| RowDecodeError::Shape {
                statement: claim_stmt_def.name(),
                reason: format!("unknown execution_mode code {mode_code}"),
            })?;
        let queue_id: i16 = column(row, claim_stmt_def, "queue_id")?;
        let queue_stripe: Option<i16> = column(row, claim_stmt_def, "queue_stripe")?;
        let cluster_stripe: Option<i16> = column(row, claim_stmt_def, "cluster_stripe")?;

        if let (Some(stripe), Some(&q_pool)) = (queue_stripe, queue_pool_ids.get(&queue_id)) {
            *stripe_usage.entry((q_pool, stripe)).or_insert(0) += 1;
        }
        if let (Some(stripe), Some(c_pool)) = (cluster_stripe, cluster_pool_id) {
            *stripe_usage.entry((c_pool, stripe)).or_insert(0) += 1;
        }

        claimed.push(ClaimedWakeUp {
            workflow_run_id: column(row, claim_stmt_def, "workflow_run_id")?,
            limit_key_digest: column(row, claim_stmt_def, "limit_key_digest")?,
            due_at: column(row, claim_stmt_def, "due_at")?,
            claimed_at: column(row, claim_stmt_def, "claimed_at")?,
            claim_generation: column(row, claim_stmt_def, "claim_generation")?,
            route_id: column(row, claim_stmt_def, "route_id")?,
            queue_id,
            execution_mode,
            workflow_version_id: column(row, claim_stmt_def, "workflow_version_id")?,
            workflow_name: column(row, claim_stmt_def, "workflow_name")?,
            workflow_version: column(row, claim_stmt_def, "workflow_version")?,
            run_limit_id: column(row, claim_stmt_def, "run_limit_id")?,
            priority: column(row, claim_stmt_def, "priority")?,
            retention_class_id: column(row, claim_stmt_def, "retention_class_id")?,
            queue_stripe,
            cluster_stripe,
        });
    }

    // 6. Decrement only actually-consumed permit stripes in ascending (pool_id, stripe) order.
    if !stripe_usage.is_empty() {
        let mut up_pools = Vec::with_capacity(stripe_usage.len());
        let mut up_stripes = Vec::with_capacity(stripe_usage.len());
        let mut up_used = Vec::with_capacity(stripe_usage.len());
        for ((pid, stripe), used) in stripe_usage {
            up_pools.push(pid);
            up_stripes.push(stripe);
            up_used.push(used);
        }
        let consume_stmt = CONSUME_LOCKED_STRIPES
            .bind()
            .value(&up_pools)
            .value(&up_stripes)
            .value(&up_used)
            .finish();
        let _ = execute_in(&mut tx, log, &consume_stmt, deadline).await?;
    }

    commit_or_error(tx, deadline).await?;

    Ok(ClaimWakeUpsOutcome {
        claimed,
        worker_live: true,
        cluster_permits_exhausted: false,
        exhausted_queue_ids,
    })
}

// ---------------------------------------------------------------------------
// 2. Pre-begin leaf-named input read (`read_task_run_inputs`)
// ---------------------------------------------------------------------------

/// Reads task run input bytes and execution options from the exact leaf
/// partition(s) of `horsies_task_runs` before running `begin`, and the seat
/// ends of the attempts that each claimed attempt replaces (one primary
/// key range read of its superseded attempt rows, attempt − 1 down, newest
/// first, at most [`FRESH_RULE_PROBE_DEPTH`] rows, in the leaf of the same
/// period: [`ReplacedAttempt`]).
///
/// Every leaf query names BOTH primary-key columns (`id` and
/// `retention_class_id`; `task_run_id`, the `attempt` range and
/// `retention_class_id` for the superseded rows) so PostgreSQL stays on the
/// leaf primary-key indexes even under `plan_cache_mode =
/// force_generic_plan`: the generic plan probes the task runs leaf by
/// `id = ANY` and reads the superseded leaf by a backward range of its
/// primary key, once per claimed attempt, with no sort. Missing
/// leaves (`42P01`) are reported cleanly per task run in
/// [`TaskRunInputReadOutcome::missing_leaves`], named by the leaf of
/// `horsies_task_runs`: the coverage pass creates and drops the task fact
/// tables of one period together.
///
/// # Panics
///
/// As [`ReplacedAttempt`] when the stored superseded attempt rows break
/// their invariants (a defect).
pub(crate) async fn read_task_run_inputs(
    pool: &CorePool,
    log: StatementLog,
    keys: &[TaskRunInputKey],
) -> Result<TaskRunInputReadOutcome, BrokerError> {
    if keys.is_empty() {
        return Ok(TaskRunInputReadOutcome::default());
    }
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &LOAD_RETENTION_CLASSES, deadline).await?;
    let distinct_classes: Vec<i16> = keys
        .iter()
        .map(|key| key.retention_class_id)
        .collect::<BTreeSet<i16>>()
        .into_iter()
        .collect();
    let class_meta = load_retention_classes_on(&mut conn, log, &distinct_classes, deadline).await?;
    let mut outcome = TaskRunInputReadOutcome::default();
    for (leaf, group) in input_keys_by_leaf(keys, &class_meta)? {
        read_task_run_inputs_of_leaf(&mut conn, log, &leaf, &group, deadline, &mut outcome).await?;
    }
    Ok(outcome)
}

/// The two leaves that the pre-begin read of one retention class and
/// period names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct InputLeaf {
    retention_class_id: i16,
    task_runs: String,
    superseded_attempts: String,
    /// The leaf of the workflow runs of the same tree range. It exists only
    /// in a workflow retention class; the read names it only for task runs
    /// that a workflow run owns.
    workflow_runs: String,
}

/// `keys` grouped by the leaves of their task runs. Pure.
fn input_keys_by_leaf(
    keys: &[TaskRunInputKey],
    class_meta: &HashMap<i16, RetentionClassMeta>,
) -> Result<BTreeMap<InputLeaf, Vec<TaskRunInputKey>>, BrokerError> {
    let mut by_leaf: BTreeMap<InputLeaf, Vec<TaskRunInputKey>> = BTreeMap::new();
    for key in keys {
        let class = key.retention_class_id;
        let meta = class_meta.get(&class).copied().ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "retention_class_id {class} not registered in horsies_retention_classes"
            ))
        })?;
        let leaf = InputLeaf {
            retention_class_id: class,
            task_runs: retention_leaf_name("horsies_task_runs", key.task_run_id, class, meta)?,
            superseded_attempts: retention_leaf_name(
                "horsies_task_run_superseded_attempts",
                key.task_run_id,
                class,
                meta,
            )?,
            workflow_runs: retention_leaf_name(
                "horsies_workflow_runs",
                key.task_run_id,
                class,
                meta,
            )?,
        };
        by_leaf.entry(leaf).or_default().push(*key);
    }
    Ok(by_leaf)
}

/// Reads the inputs of the claimed attempts `group` of one `leaf` into
/// `outcome`: each found row, each task run with no row, or each task run
/// of a missing leaf.
async fn read_task_run_inputs_of_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf: &InputLeaf,
    group: &[TaskRunInputKey],
    deadline: WorkDeadline,
    outcome: &mut TaskRunInputReadOutcome,
) -> Result<(), BrokerError> {
    let sql = format!(
        "SELECT \
             t.id, \
             c.attempt, \
             t.retention_class_id, \
             t.input, \
             t.options_id, \
             o.options AS options_encoded, \
             t.max_attempts, \
             t.deadline_scope, \
             t.trace_id, \
             t.trace_carrier, \
             t.rerun_root_task_run_id, \
             t.step_seq, \
             t.invocation, \
             t.workflow_run_id, \
             (SELECT sn.name FROM horsies.horsies_schedule_names sn \
              WHERE sn.schedule_name_id = t.schedule_name_id) AS schedule_name, \
             p.attempts AS replaced_attempts, \
             p.seat_ends AS replaced_seat_ends \
         FROM horsies.{task_runs} t \
         JOIN unnest($1::uuid[], $3::int2[]) AS c(id, attempt) ON c.id = t.id \
         JOIN horsies.horsies_task_options o ON o.options_id = t.options_id \
         LEFT JOIN LATERAL ( \
             SELECT array_agg(s.attempt ORDER BY s.attempt DESC) AS attempts, \
                    array_agg(s.ended_how ORDER BY s.attempt DESC) AS seat_ends \
             FROM (SELECT s.attempt, s.ended_how FROM horsies.{superseded} s \
                   WHERE s.task_run_id = c.id AND s.retention_class_id = $2 \
                     AND s.attempt BETWEEN c.attempt - $4 AND c.attempt - 1 \
                   ORDER BY s.attempt DESC LIMIT $4) s \
         ) p ON true \
         WHERE t.id = ANY($1::uuid[]) \
           AND t.retention_class_id = $2",
        task_runs = leaf.task_runs,
        superseded = leaf.superseded_attempts,
    );
    let ids: Vec<Uuid> = group.iter().map(|key| key.task_run_id).collect();
    let attempts: Vec<i16> = group.iter().map(|key| key.attempt).collect();
    let result = query_unnamed_on(
        conn,
        log,
        "claims_read_task_run_inputs_leaf",
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Int2Array,
            ParameterType::Int2,
        ],
        &[
            &ids,
            &leaf.retention_class_id,
            &attempts,
            &FRESH_RULE_PROBE_DEPTH,
        ],
        deadline,
    )
    .await;
    let rows = match result {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            for id in ids {
                outcome.missing_leaves.insert(id, leaf.task_runs.clone());
            }
            return Ok(());
        }
        Err(failure) => return Err(BrokerError::from(failure)),
    };
    let owner_roots = read_owner_roots_of_leaf(conn, log, leaf, &rows, deadline).await?;
    let mut seen = BTreeSet::new();
    for row in &rows {
        let parsed = decode_task_run_input_row(row, &owner_roots)?;
        let _first_read = seen.insert(parsed.task_run_id);
        let _replaced = outcome.found.insert(parsed.task_run_id, parsed);
    }
    outcome
        .absent
        .extend(ids.into_iter().filter(|id| !seen.contains(id)));
    Ok(())
}

/// The root workflow run of each workflow run that owns a task run of `rows`
/// (the rows of the pre-begin read of `leaf`), by owning workflow run id.
///
/// Reads the workflow run leaf only when a row names an owner. A missing
/// leaf, or an owner with no row, is a defect of the stored data
/// (`HistoryReadContract`): the task run's tree root cannot be known.
async fn read_owner_roots_of_leaf(
    conn: &mut PooledConnection,
    log: StatementLog,
    leaf: &InputLeaf,
    rows: &[crate::db::Row],
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, Uuid>, BrokerError> {
    let mut owners: BTreeSet<Uuid> = BTreeSet::new();
    for row in rows {
        let owner: Option<Uuid> = decode_unnamed_col(row, "workflow_run_id")?;
        owners.extend(owner);
    }
    if owners.is_empty() {
        return Ok(HashMap::new());
    }
    let owner_ids: Vec<Uuid> = owners.into_iter().collect();
    let sql = format!(
        "SELECT w.id, w.root_workflow_run_id \
         FROM horsies.{workflow_runs} w \
         WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2",
        workflow_runs = leaf.workflow_runs,
    );
    let owner_rows = query_unnamed_on(
        conn,
        log,
        "claims_read_task_run_owner_roots_leaf",
        &sql,
        &[ParameterType::UuidArray, ParameterType::Int2],
        &[&owner_ids, &leaf.retention_class_id],
        deadline,
    )
    .await
    .map_err(|failure| match is_undefined_table(&failure) {
        true => BrokerError::HistoryReadContract(format!(
            "task runs of {} name an owning workflow run, and its leaf {} does not exist",
            leaf.task_runs, leaf.workflow_runs
        )),
        false => BrokerError::from(failure),
    })?;
    let mut roots = HashMap::with_capacity(owner_rows.len());
    for row in &owner_rows {
        let owner: Uuid = decode_unnamed_col(row, "id")?;
        let root: Uuid = decode_unnamed_col(row, "root_workflow_run_id")?;
        roots.insert(owner, root);
    }
    Ok(roots)
}

/// One row of the pre-begin read.
///
/// # Panics
///
/// As [`ReplacedAttempt`] when the probed superseded attempt rows break
/// their invariants (a defect).
fn decode_task_run_input_row(
    row: &crate::db::Row,
    owner_roots: &HashMap<Uuid, Uuid>,
) -> Result<TaskRunInputRow, BrokerError> {
    let task_run_id: Uuid = decode_unnamed_col(row, "id")?;
    let workflow_run_id: Option<Uuid> = decode_unnamed_col(row, "workflow_run_id")?;
    let rerun_root_task_run_id: Option<Uuid> = decode_unnamed_col(row, "rerun_root_task_run_id")?;
    let owner_root = match workflow_run_id {
        Some(owner) => Some(owner_roots.get(&owner).copied().ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "task run {task_run_id} names workflow run {owner}, whose root was not read"
            ))
        })?),
        None => None,
    };
    let attempt: i16 = decode_unnamed_col(row, "attempt")?;
    let replaced_attempts: Option<Vec<i16>> = decode_unnamed_col(row, "replaced_attempts")?;
    let replaced_seat_ends: Option<Vec<i16>> = decode_unnamed_col(row, "replaced_seat_ends")?;
    Ok(TaskRunInputRow {
        task_run_id,
        replaced_attempt: ReplacedAttempt::of_probe(
            task_run_id,
            attempt,
            replaced_attempts,
            replaced_seat_ends,
        ),
        retention_class_id: decode_unnamed_col(row, "retention_class_id")?,
        input: decode_unnamed_col(row, "input")?,
        options_id: decode_unnamed_col(row, "options_id")?,
        options_encoded: decode_unnamed_col(row, "options_encoded")?,
        max_attempts: decode_unnamed_col(row, "max_attempts")?,
        deadline_scope: decode_unnamed_col(row, "deadline_scope")?,
        trace_id: decode_unnamed_col(row, "trace_id")?,
        trace_carrier: decode_unnamed_col(row, "trace_carrier")?,
        rerun_root_task_run_id,
        step_seq: decode_unnamed_col(row, "step_seq")?,
        invocation: decode_unnamed_col(row, "invocation")?,
        workflow_run_id,
        tree_root: value_tree_root(owner_root, rerun_root_task_run_id, task_run_id),
        schedule_name: decode_unnamed_col(row, "schedule_name")?,
    })
}

fn decode_unnamed_col<'a, T>(row: &'a crate::db::Row, col: &'static str) -> Result<T, BrokerError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(col).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement: "claims_read_task_run_inputs_leaf",
            column: col,
            cause,
        })
    })
}

// ---------------------------------------------------------------------------
// 3. Parent batch `begin` (`begin_attempt_batch`)
// ---------------------------------------------------------------------------

struct LiveQueueRow {
    worker_id: Option<i32>,
    claim_generation: Option<i64>,
    state: i16,
    due_at: DateTime<Utc>,
    lease_until: Option<DateTime<Utc>>,
    begun_at: Option<DateTime<Utc>>,
    deadline: Option<DateTime<Utc>>,
    stop_cause: Option<i16>,
    stop_requested_at: Option<DateTime<Utc>>,
    db_now: DateTime<Utc>,
    db_clock: DateTime<Utc>,
}

enum WorkflowStateProbe {
    State(i16),
    MissingLeaf(String),
    NotFound,
}

async fn regclass_exists_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    table_name: &str,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let stmt = CHECK_REGCLASS_EXISTS.bind().value(&table_name).finish();
    let rows = query_in(tx, log, &stmt, deadline).await?;
    let row = one_row(rows, &CHECK_REGCLASS_EXISTS)?;
    let exists: bool = column(&row, &CHECK_REGCLASS_EXISTS, "exists")?;
    Ok(exists)
}

async fn probe_workflow_states_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[&BeginAttemptItem],
    class_meta: &HashMap<i16, RetentionClassMeta>,
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, WorkflowStateProbe>, BrokerError> {
    let mut by_leaf: BTreeMap<(i16, String), BTreeSet<Uuid>> = BTreeMap::new();
    for item in items {
        let Some(wf_id) = item.workflow_run_id else {
            return Err(BrokerError::HistoryReadContract(format!(
                "Group B (origin 4) item {} is missing workflow_run_id",
                item.task_run_id
            )));
        };
        let meta = class_meta
            .get(&item.retention_class_id)
            .copied()
            .ok_or_else(|| {
                BrokerError::HistoryReadContract(format!(
                    "retention_class_id {} not registered in horsies_retention_classes",
                    item.retention_class_id
                ))
            })?;
        let leaf_name = retention_leaf_name(
            "horsies_workflow_runs",
            wf_id,
            item.retention_class_id,
            meta,
        )?;
        by_leaf
            .entry((item.retention_class_id, leaf_name))
            .or_default()
            .insert(wf_id);
    }

    let mut out = HashMap::new();
    for ((retention_class_id, leaf_name), wf_set) in by_leaf {
        let wf_ids: Vec<Uuid> = wf_set.into_iter().collect();
        if !regclass_exists_in(tx, log, &leaf_name, deadline).await? {
            for wf_id in wf_ids {
                out.insert(wf_id, WorkflowStateProbe::MissingLeaf(leaf_name.clone()));
            }
            continue;
        }
        let sql = format!(
            "SELECT id, state \
             FROM horsies.{leaf_name} \
             WHERE id = ANY($1::uuid[]) \
               AND retention_class_id = $2"
        );
        let rows = query_unnamed_in(
            tx,
            log,
            "claims_begin_probe_workflow_runs_leaf",
            &sql,
            &[ParameterType::UuidArray, ParameterType::Int2],
            &[&wf_ids, &retention_class_id],
            deadline,
        )
        .await?;
        let mut seen = BTreeSet::new();
        for row in &rows {
            let wf_id: Uuid = row.try_get("id").map_err(|cause| RowDecodeError::Column {
                statement: "claims_begin_probe_workflow_runs_leaf",
                column: "id",
                cause,
            })?;
            let state: i16 = row
                .try_get("state")
                .map_err(|cause| RowDecodeError::Column {
                    statement: "claims_begin_probe_workflow_runs_leaf",
                    column: "state",
                    cause,
                })?;
            seen.insert(wf_id);
            out.insert(wf_id, WorkflowStateProbe::State(state));
        }
        for wf_id in wf_ids {
            if !seen.contains(&wf_id) {
                out.insert(wf_id, WorkflowStateProbe::NotFound);
            }
        }
    }

    Ok(out)
}

async fn probe_ended_task_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    item: &BeginAttemptItem,
    class_meta: &HashMap<i16, RetentionClassMeta>,
    deadline: WorkDeadline,
) -> Result<BeginAttemptOutcome, BrokerError> {
    let meta = class_meta
        .get(&item.retention_class_id)
        .copied()
        .ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "retention_class_id {} not registered in horsies_retention_classes",
                item.retention_class_id
            ))
        })?;
    let leaf_name = retention_leaf_name(
        "horsies_task_run_ends",
        item.task_run_id,
        item.retention_class_id,
        meta,
    )?;
    if !regclass_exists_in(tx, log, &leaf_name, deadline).await? {
        return Ok(BeginAttemptOutcome::MissingLeaf { leaf_name });
    }
    let sql = format!(
        "SELECT ended_at, outcome, ended_by \
         FROM horsies.{leaf_name} \
         WHERE task_run_id = $1 \
           AND retention_class_id = $2"
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "claims_begin_probe_task_run_end_leaf",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&item.task_run_id, &item.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(BeginAttemptOutcome::LostClaim);
    };
    let ended_at: DateTime<Utc> =
        row.try_get("ended_at")
            .map_err(|cause| RowDecodeError::Column {
                statement: "claims_begin_probe_task_run_end_leaf",
                column: "ended_at",
                cause,
            })?;
    let outcome: i16 = row
        .try_get("outcome")
        .map_err(|cause| RowDecodeError::Column {
            statement: "claims_begin_probe_task_run_end_leaf",
            column: "outcome",
            cause,
        })?;
    let ended_by: i16 = row
        .try_get("ended_by")
        .map_err(|cause| RowDecodeError::Column {
            statement: "claims_begin_probe_task_run_end_leaf",
            column: "ended_by",
            cause,
        })?;
    Ok(BeginAttemptOutcome::AlreadyEnded {
        ended_at,
        outcome,
        ended_by,
    })
}

async fn run_begin_group_tx(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    items: &[&BeginAttemptItem],
    is_group_b: bool,
) -> Result<(HashMap<Uuid, BeginAttemptOutcome>, bool), BrokerError> {
    if items.is_empty() {
        return Ok((HashMap::new(), false));
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &BEGIN_UPDATE_BATCH, deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;

    // 0. Acquire workflow run advisory locks S(R) in ascending key order for Group B.
    if is_group_b {
        let wf_ids: Vec<Uuid> = items
            .iter()
            .map(|item| {
                item.workflow_run_id.ok_or_else(|| {
                    BrokerError::HistoryReadContract(format!(
                        "Group B (origin 4) item {} is missing workflow_run_id",
                        item.task_run_id
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let lock_wf = LOCK_WORKFLOW_RUNS_SHARED
            .bind()
            .value(&WORKFLOW_RUN_ADVISORY_LOCK_NS)
            .value(&wf_ids)
            .finish();
        let _ = query_in(&mut tx, log, &lock_wf, deadline).await?;
    }

    // 1. Pre-acquire run-limit advisory locks (1213354828) in ascending key order
    //    for any limited entry that could call horsies_end_task_run in this transaction
    //    (deadline-bearing entries or Group B entries) BEFORE locking any queue rows.
    {
        let mut lim_ids = Vec::new();
        let mut lim_keys = Vec::new();
        for item in items {
            if let (Some(rl_id), Some(key_digest)) = (item.run_limit_id, item.limit_key_digest) {
                if is_group_b || item.deadline.is_some() {
                    lim_ids.push(rl_id);
                    lim_keys.push(key_digest);
                }
            }
        }
        if !lim_ids.is_empty() {
            let lock_lim = LOCK_RUN_LIMIT_KEYS_EXCL
                .bind()
                .value(&RUN_LIMIT_ADVISORY_LOCK_NS)
                .value(&lim_ids)
                .value(&lim_keys)
                .finish();
            let _ = query_in(&mut tx, log, &lock_lim, deadline).await?;
        }
    }

    // Load retention class metadata once for Group B probes and any refusal probes.
    let distinct_classes: Vec<i16> = {
        let mut set = BTreeSet::new();
        for item in items {
            set.insert(item.retention_class_id);
        }
        set.into_iter().collect()
    };
    let class_meta = load_retention_classes_in(&mut tx, log, &distinct_classes, deadline).await?;

    // 2. For Group B, read owning workflow run states under S(R).
    let wf_states: HashMap<Uuid, WorkflowStateProbe> = if is_group_b {
        probe_workflow_states_in(&mut tx, log, items, &class_meta, deadline).await?
    } else {
        HashMap::new()
    };

    // 3. Batch UPDATE all eligible items (Group B requires owning workflow state = 1 active).
    //    Sort by task_run_id so queue row locks are taken in deterministic ascending order.
    let mut update_items: Vec<&BeginAttemptItem> = items
        .iter()
        .copied()
        .filter(|item| {
            if !is_group_b {
                return true;
            }
            matches!(
                item.workflow_run_id.and_then(|wf| wf_states.get(&wf)),
                Some(WorkflowStateProbe::State(1))
            )
        })
        .collect();
    update_items.sort_by_key(|item| item.task_run_id);

    let mut outcomes: HashMap<Uuid, BeginAttemptOutcome> = HashMap::with_capacity(items.len());
    if !update_items.is_empty() {
        let up_ids: Vec<Uuid> = update_items.iter().map(|i| i.task_run_id).collect();
        let up_gens: Vec<i64> = update_items.iter().map(|i| i.claim_generation).collect();
        let up_clears: Vec<bool> = update_items
            .iter()
            .map(|i| i.clears_deadline_on_begin())
            .collect();
        let bound = BEGIN_UPDATE_BATCH
            .bind()
            .value(&up_ids)
            .value(&up_gens)
            .value(&up_clears)
            .value(&worker_id)
            .finish();
        let rows = query_in(&mut tx, log, &bound, deadline).await?;
        for row in &rows {
            let id: Uuid = column(row, &BEGIN_UPDATE_BATCH, "task_run_id")?;
            let begun_at: DateTime<Utc> = column(row, &BEGIN_UPDATE_BATCH, "begun_at")?;
            let effective_deadline: Option<DateTime<Utc>> =
                column(row, &BEGIN_UPDATE_BATCH, "deadline")?;
            outcomes.insert(
                id,
                BeginAttemptOutcome::Begun {
                    begun_at,
                    effective_deadline,
                },
            );
        }
    }

    // 4. Classify every item not returned by the batch UPDATE in strict priority order.
    let mut remaining: Vec<&BeginAttemptItem> = items
        .iter()
        .copied()
        .filter(|item| !outcomes.contains_key(&item.task_run_id))
        .collect();
    remaining.sort_by_key(|item| item.task_run_id);

    let mut need_replication_wait = false;
    let mut emitted_notices = false;

    if !remaining.is_empty() {
        let rem_ids: Vec<Uuid> = remaining.iter().map(|i| i.task_run_id).collect();
        let live_rows = query_in(
            &mut tx,
            log,
            &READ_ATTEMPT_QUEUE_FOR_CLASSIFY
                .bind()
                .value(&rem_ids)
                .finish(),
            deadline,
        )
        .await?;

        let mut live_by_id: HashMap<Uuid, LiveQueueRow> = HashMap::with_capacity(live_rows.len());
        for row in &live_rows {
            let id: Uuid = column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "task_run_id")?;
            live_by_id.insert(
                id,
                LiveQueueRow {
                    worker_id: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "worker_id")?,
                    claim_generation: column(
                        row,
                        &READ_ATTEMPT_QUEUE_FOR_CLASSIFY,
                        "claim_generation",
                    )?,
                    state: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "state")?,
                    due_at: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "due_at")?,
                    lease_until: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "lease_until")?,
                    begun_at: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "begun_at")?,
                    deadline: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "deadline")?,
                    stop_cause: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "stop_cause")?,
                    stop_requested_at: column(
                        row,
                        &READ_ATTEMPT_QUEUE_FOR_CLASSIFY,
                        "stop_requested_at",
                    )?,
                    db_now: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "db_now")?,
                    db_clock: column(row, &READ_ATTEMPT_QUEUE_FOR_CLASSIFY, "db_clock")?,
                },
            );
        }

        for item in remaining {
            // Case 1: Entry absent -> probe ends leaf (MissingLeaf / AlreadyEnded / LostClaim),
            // or entry present with another owner/generation -> LostClaim.
            let Some(live) = live_by_id.get(&item.task_run_id) else {
                let ended_or_lost =
                    probe_ended_task_run_in(&mut tx, log, item, &class_meta, deadline).await?;
                outcomes.insert(item.task_run_id, ended_or_lost);
                continue;
            };
            if live.worker_id != Some(worker_id)
                || live.claim_generation != Some(item.claim_generation)
            {
                outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                continue;
            }

            // Case 2: Already begun (`state IN (3, 5)`) under this (worker_id, claim_generation).
            if live.state == 3 || live.state == 5 {
                let Some(begun_at) = live.begun_at else {
                    roll_back(tx, deadline).await?;
                    return Err(RowDecodeError::Shape {
                        statement: READ_ATTEMPT_QUEUE_FOR_CLASSIFY.name(),
                        reason: format!(
                            "attempt {} in state {} has NULL begun_at",
                            item.task_run_id, live.state
                        ),
                    }
                    .into());
                };
                let stop_requested = if live.state == 5 {
                    let (Some(stop_cause), Some(stop_requested_at)) =
                        (live.stop_cause, live.stop_requested_at)
                    else {
                        roll_back(tx, deadline).await?;
                        return Err(RowDecodeError::Shape {
                            statement: READ_ATTEMPT_QUEUE_FOR_CLASSIFY.name(),
                            reason: format!(
                                "attempt {} in state 5 is missing stop_cause or stop_requested_at",
                                item.task_run_id
                            ),
                        }
                        .into());
                    };
                    Some(StopRequestFacts {
                        stop_cause,
                        stop_requested_at,
                    })
                } else {
                    None
                };
                need_replication_wait = true;
                outcomes.insert(
                    item.task_run_id,
                    BeginAttemptOutcome::AlreadyBegun {
                        begun_at,
                        effective_deadline: live.deadline,
                        stop_requested,
                    },
                );
                continue;
            }

            // Anything other than state 2 cannot be reconciled as a claimed-not-begun row.
            if live.state != 2 {
                outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                continue;
            }

            // Case 3: Lease expired (`lease_until <= horsies_now()`).
            if live.lease_until.is_some_and(|until| until <= live.db_now) {
                let null_delay: Option<i64> = None;
                let rel_stmt = CALL_RELEASE_ATTEMPT
                    .bind()
                    .value(&item.task_run_id)
                    .value(&worker_id)
                    .value(&item.claim_generation)
                    .value(&null_delay)
                    .finish();
                let rel_rows = query_in(&mut tx, log, &rel_stmt, deadline).await?;
                let rel_row = one_row(rel_rows, &CALL_RELEASE_ATTEMPT)?;
                let rel_status: String = column(&rel_row, &CALL_RELEASE_ATTEMPT, "outcome")?;
                if rel_status == "RELEASED" {
                    emitted_notices = true;
                    outcomes.insert(item.task_run_id, BeginAttemptOutcome::LeaseExpired);
                } else {
                    outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                }
                continue;
            }

            // Case 4: Not due (`due_at > horsies_now()`, e.g., fresh-process probation wait).
            if live.due_at > live.db_now {
                outcomes.insert(
                    item.task_run_id,
                    BeginAttemptOutcome::NotDue {
                        due_at: live.due_at,
                    },
                );
                continue;
            }

            // Case 5: Deadline passed (`deadline <= horsies_clock_timestamp()`).
            if live.deadline.is_some_and(|dl| dl <= live.db_clock) {
                let ends_meta = class_meta
                    .get(&item.retention_class_id)
                    .copied()
                    .ok_or_else(|| {
                        BrokerError::HistoryReadContract(format!(
                            "retention_class_id {} not registered",
                            item.retention_class_id
                        ))
                    })?;
                let ends_leaf = retention_leaf_name(
                    "horsies_task_run_ends",
                    item.task_run_id,
                    item.retention_class_id,
                    ends_meta,
                )?;
                if !regclass_exists_in(&mut tx, log, &ends_leaf, deadline).await? {
                    outcomes.insert(
                        item.task_run_id,
                        BeginAttemptOutcome::MissingLeaf {
                            leaf_name: ends_leaf,
                        },
                    );
                    continue;
                }
                let end_stmt = END_BEGIN_DEADLINE_PASSED
                    .bind()
                    .value(&item.task_run_id)
                    .value(&item.retention_class_id)
                    .value(&worker_id)
                    .value(&item.claim_generation)
                    .finish();
                let end_rows = query_in(&mut tx, log, &end_stmt, deadline).await?;
                let end_row = one_row(end_rows, &END_BEGIN_DEADLINE_PASSED)?;
                let status: String = column(&end_row, &END_BEGIN_DEADLINE_PASSED, "write_status")?;
                let ended_at: Option<DateTime<Utc>> =
                    column(&end_row, &END_BEGIN_DEADLINE_PASSED, "ended_at")?;
                match (status.as_str(), ended_at) {
                    ("APPLIED" | "ALREADY_APPLIED", Some(ts)) => {
                        emitted_notices = true;
                        outcomes.insert(
                            item.task_run_id,
                            BeginAttemptOutcome::DeadlinePassed { ended_at: ts },
                        );
                    }
                    _ => {
                        outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                    }
                }
                continue;
            }

            // Cases 6, 7, 8: Group B workflow run state checks.
            if is_group_b {
                let probe = item
                    .workflow_run_id
                    .and_then(|wf| wf_states.get(&wf))
                    .unwrap_or(&WorkflowStateProbe::NotFound);
                match probe {
                    WorkflowStateProbe::MissingLeaf(leaf_name) => {
                        outcomes.insert(
                            item.task_run_id,
                            BeginAttemptOutcome::MissingLeaf {
                                leaf_name: leaf_name.clone(),
                            },
                        );
                    }
                    WorkflowStateProbe::State(2) => {
                        let park_stmt = PARK_CLAIMED_ATTEMPT
                            .bind()
                            .value(&item.task_run_id)
                            .value(&worker_id)
                            .value(&item.claim_generation)
                            .finish();
                        let park_rows = query_in(&mut tx, log, &park_stmt, deadline).await?;
                        if !park_rows.is_empty() {
                            outcomes.insert(item.task_run_id, BeginAttemptOutcome::RunPaused);
                        } else {
                            outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                        }
                    }
                    WorkflowStateProbe::State(3 | 6) => {
                        let park_stmt = PARK_CLAIMED_ATTEMPT
                            .bind()
                            .value(&item.task_run_id)
                            .value(&worker_id)
                            .value(&item.claim_generation)
                            .finish();
                        let park_rows = query_in(&mut tx, log, &park_stmt, deadline).await?;
                        if !park_rows.is_empty() {
                            outcomes.insert(item.task_run_id, BeginAttemptOutcome::RunQuarantined);
                        } else {
                            outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                        }
                    }
                    WorkflowStateProbe::State(4 | 5 | 7 | 8 | 9 | 10) => {
                        let ends_meta = class_meta
                            .get(&item.retention_class_id)
                            .copied()
                            .ok_or_else(|| {
                                BrokerError::HistoryReadContract(format!(
                                    "retention_class_id {} not registered",
                                    item.retention_class_id
                                ))
                            })?;
                        let ends_leaf = retention_leaf_name(
                            "horsies_task_run_ends",
                            item.task_run_id,
                            item.retention_class_id,
                            ends_meta,
                        )?;
                        if !regclass_exists_in(&mut tx, log, &ends_leaf, deadline).await? {
                            outcomes.insert(
                                item.task_run_id,
                                BeginAttemptOutcome::MissingLeaf {
                                    leaf_name: ends_leaf,
                                },
                            );
                            continue;
                        }
                        let end_stmt = END_BEGIN_RUN_ENDING
                            .bind()
                            .value(&item.task_run_id)
                            .value(&item.retention_class_id)
                            .finish();
                        let end_rows = query_in(&mut tx, log, &end_stmt, deadline).await?;
                        let end_row = one_row(end_rows, &END_BEGIN_RUN_ENDING)?;
                        let status: String =
                            column(&end_row, &END_BEGIN_RUN_ENDING, "write_status")?;
                        let ended_at: Option<DateTime<Utc>> =
                            column(&end_row, &END_BEGIN_RUN_ENDING, "ended_at")?;
                        match (status.as_str(), ended_at) {
                            ("APPLIED" | "ALREADY_APPLIED", Some(ts)) => {
                                emitted_notices = true;
                                outcomes.insert(
                                    item.task_run_id,
                                    BeginAttemptOutcome::RunEnding { ended_at: ts },
                                );
                            }
                            _ => {
                                outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                            }
                        }
                    }
                    WorkflowStateProbe::State(_) | WorkflowStateProbe::NotFound => {
                        outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
                    }
                }
                continue;
            }

            // Fallback if row concurrently mutated between UPDATE and SELECT.
            outcomes.insert(item.task_run_id, BeginAttemptOutcome::LostClaim);
        }
    }

    if need_replication_wait {
        let _ = query_in(
            &mut tx,
            log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            deadline,
        )
        .await?;
    }

    commit_or_error(tx, deadline).await?;
    Ok((outcomes, emitted_notices))
}

/// Begins a batch of claimed attempts owned by `worker_id`.
///
/// Splits items into Group A (`origin != 4`, no workflow run lock) and Group B
/// (`origin = 4`, owning workflow run locked under `S(R)`), running each non-empty
/// group in one synchronous `READ COMMITTED` transaction with full 8-case
/// reconciliation for any item not transitioned `state = 2 -> 3`.
pub(crate) async fn begin_attempt_batch(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    items: &[BeginAttemptItem],
    drain: NoticeDrain<'_>,
) -> Result<BeginBatchResult, BrokerError> {
    if items.is_empty() {
        return Ok(BeginBatchResult::default());
    }

    let mut group_a: Vec<&BeginAttemptItem> = Vec::new();
    let mut group_b: Vec<&BeginAttemptItem> = Vec::new();
    for item in items {
        if item.is_group_b() {
            group_b.push(item);
        } else {
            group_a.push(item);
        }
    }

    let mut outcomes = HashMap::with_capacity(items.len());
    let mut emitted_notices = false;

    if !group_a.is_empty() {
        let (a_outcomes, a_notices) =
            run_begin_group_tx(pool, log, worker_id, &group_a, false).await?;
        outcomes.extend(a_outcomes);
        emitted_notices |= a_notices;
    }

    if !group_b.is_empty() {
        let (b_outcomes, b_notices) =
            run_begin_group_tx(pool, log, worker_id, &group_b, true).await?;
        outcomes.extend(b_outcomes);
        emitted_notices |= b_notices;
    }

    if emitted_notices {
        drain.after_commit();
    }

    Ok(BeginBatchResult { outcomes })
}

// ---------------------------------------------------------------------------
// 4. Release unstarted attempt, renew claim leases, poll stop states
// ---------------------------------------------------------------------------

/// Releases a claimed-not-begun (`state = 2`) attempt back to waiting (`state = 1`)
/// via `horsies_release_attempt`, returning its queue/cluster permits and owing a
/// route wake notice.
pub async fn release_attempt(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    worker_id: i32,
    claim_generation: i64,
    delay: Option<Duration>,
    drain: NoticeDrain<'_>,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    let delay_us: Option<i64> = match delay {
        Some(d) if !d.is_zero() => Some(duration_to_micros_i64(d, "release delay")?),
        _ => None,
    };

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RELEASE_ATTEMPT, deadline).await?;
    let stmt = CALL_RELEASE_ATTEMPT
        .bind()
        .value(&task_run_id)
        .value(&worker_id)
        .value(&claim_generation)
        .value(&delay_us)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RELEASE_ATTEMPT)?;
    let status: String = column(&row, &CALL_RELEASE_ATTEMPT, "outcome")?;
    let parsed = match status.as_str() {
        "RELEASED" => ReleaseAttemptOutcome::Released,
        "SOURCE_STATE_CONFLICT" => ReleaseAttemptOutcome::SourceStateConflict,
        "LOST_CLAIM" => ReleaseAttemptOutcome::LostClaim,
        "TASK_ABSENT" => ReleaseAttemptOutcome::TaskAbsent,
        other => {
            return Err(RowDecodeError::Shape {
                statement: CALL_RELEASE_ATTEMPT.name(),
                reason: format!("unexpected horsies_release_attempt outcome {other:?}"),
            }
            .into());
        }
    };
    if parsed == ReleaseAttemptOutcome::Released {
        drain.after_commit();
    }
    Ok(parsed)
}

/// Extends `lease_until` for claimed-not-begun (`state = 2`) attempts owned by
/// `worker_id` via `horsies_renew_attempt_leases`.
pub async fn renew_attempt_leases(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    leases: &[(Uuid, i64)],
    lease: Duration,
) -> Result<usize, BrokerError> {
    if leases.is_empty() {
        return Ok(0);
    }
    let lease_us = duration_to_micros_i64(lease, "renew lease")?;
    let mut ids = Vec::with_capacity(leases.len());
    let mut gens = Vec::with_capacity(leases.len());
    for &(id, gen) in leases {
        ids.push(id);
        gens.push(gen);
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &CALL_RENEW_ATTEMPT_LEASES, deadline).await?;
    let stmt = CALL_RENEW_ATTEMPT_LEASES
        .bind()
        .value(&worker_id)
        .value(&ids)
        .value(&gens)
        .value(&lease_us)
        .finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;
    let row = one_row(rows, &CALL_RENEW_ATTEMPT_LEASES)?;
    let renewed: i32 = column(&row, &CALL_RENEW_ATTEMPT_LEASES, "renewed")?;
    usize::try_from(renewed).map_err(|_| {
        RowDecodeError::Shape {
            statement: CALL_RENEW_ATTEMPT_LEASES.name(),
            reason: format!("negative renewed count {renewed}"),
        }
        .into()
    })
}

/// Polls `horsies_attempt_queue` for a set of `(task_run_id, claim_generation)`
/// pairs owned by `worker_id`, classifying each as running, stop-requested
/// (`state = 5`), claimed-not-begun, or claim-lost.
pub(crate) async fn poll_attempt_stop_states(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    keys: &[(Uuid, i64)],
) -> Result<HashMap<(Uuid, i64), AttemptStopState>, BrokerError> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }

    let unique_ids: Vec<Uuid> = {
        let mut set = BTreeSet::new();
        for &(id, _) in keys {
            set.insert(id);
        }
        set.into_iter().collect()
    };

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &POLL_ATTEMPT_STOP_STATES, deadline).await?;
    let stmt = POLL_ATTEMPT_STOP_STATES.bind().value(&unique_ids).finish();
    let rows = query_on(&mut conn, log, &stmt, deadline).await?;

    struct RawPollRow {
        worker_id: Option<i32>,
        claim_generation: Option<i64>,
        state: i16,
        stop_cause: Option<i16>,
        stop_requested_at: Option<DateTime<Utc>>,
    }

    let mut by_id: HashMap<Uuid, RawPollRow> = HashMap::with_capacity(rows.len());
    for row in &rows {
        let id: Uuid = column(row, &POLL_ATTEMPT_STOP_STATES, "task_run_id")?;
        by_id.insert(
            id,
            RawPollRow {
                worker_id: column(row, &POLL_ATTEMPT_STOP_STATES, "worker_id")?,
                claim_generation: column(row, &POLL_ATTEMPT_STOP_STATES, "claim_generation")?,
                state: column(row, &POLL_ATTEMPT_STOP_STATES, "state")?,
                stop_cause: column(row, &POLL_ATTEMPT_STOP_STATES, "stop_cause")?,
                stop_requested_at: column(row, &POLL_ATTEMPT_STOP_STATES, "stop_requested_at")?,
            },
        );
    }

    let mut out = HashMap::with_capacity(keys.len());
    for &(task_run_id, claim_generation) in keys {
        let Some(raw) = by_id.get(&task_run_id) else {
            out.insert((task_run_id, claim_generation), AttemptStopState::ClaimLost);
            continue;
        };
        if raw.worker_id != Some(worker_id) || raw.claim_generation != Some(claim_generation) {
            out.insert((task_run_id, claim_generation), AttemptStopState::ClaimLost);
            continue;
        }
        let state = match raw.state {
            3 => AttemptStopState::Running,
            5 => {
                let (Some(stop_cause), Some(stop_requested_at)) =
                    (raw.stop_cause, raw.stop_requested_at)
                else {
                    return Err(RowDecodeError::Shape {
                        statement: POLL_ATTEMPT_STOP_STATES.name(),
                        reason: format!(
                            "attempt {task_run_id} in state 5 is missing stop_cause or stop_requested_at"
                        ),
                    }
                    .into());
                };
                AttemptStopState::StopRequested(StopRequestFacts {
                    stop_cause,
                    stop_requested_at,
                })
            }
            2 => AttemptStopState::ClaimedNotBegun,
            _ => AttemptStopState::ClaimLost,
        };
        out.insert((task_run_id, claim_generation), state);
    }

    Ok(out)
}
