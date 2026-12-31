//! The take statements of the claim passes: one statement that locks the
//! live worker row, claims the due entries, and decrements the permit stripes
//! that the claimed entries use.
//!
//! Each statement answers one row at least, with `worker_found` (the live
//! worker row was locked), `saw_due` (it read a due entry, which another session can
//! hold locked), `pools_exist` (the statement was asked to claim
//! only without permit pools, and a pool of the served queues or the cluster
//! exists: it claimed nothing), `next_due_seconds` (how far the first later
//! due time of its routes is away) and, for each claimed entry, the columns of
//! the entry.
//!
//! With a permit pool the two forms without queue caps only look: they lock no entry and no
//! permit, and answer `due_queue_ids`, the queues that have a due entry. The look asks each
//! served queue for itself: a queue with many due entries and no free permit hides no other.
//! The look comes after the permits, read without a lock: it leaves out a queue whose permits
//! are all taken, and reads no queue at all only when those of the cluster are. So a worker that
//! also serves a queue without a cap, or one with a free permit, still finds the due work there.
//! The look reads each route from its newest due entry back and stops at the first one. The
//! claims take the oldest entries first, so the dead index entries lie at the other end. The
//! `LATERAL` with its `LIMIT` keeps the route in the condition of the index: PostgreSQL can
//! turn an `EXISTS` into a join that reads the due entries of every route.
//!
//! The order of a claim is queue priority, entry priority, due time, id. The
//! routes of one pair of priorities (a level: the queues, execution modes and
//! workflow versions that share it) are merged by due time. Each statement
//! looks before it locks:
//! - `heads`: the first entries of the order, up to the limit, read without a
//!   lock. At most the limit is read of each route.
//! - `taken`: each route locks its share of the heads in its own due order,
//!   and skips an entry that another claim holds.
//! - `rest`: only when other claims held some of the heads. It fills the
//!   places that are left from the routes in order, so a worker with a free
//!   seat does not come back empty while an entry is due.
//!
//! So a claim locks the entries that it takes. An entry that is locked and left
//! looks taken to a worker that claims at the same moment; that worker would
//! find nothing and wait for its next poll. One case is left: `rest` of a form
//! with queue caps can lock more entries of a queue than the cap has room for,
//! when several routes serve the queue. It leaves them, and it takes one entry
//! at least, so the worker claims again at once.
//!
//! The update looks each taken entry up in the primary key
//! (`entry_of_the_taken`). With a plain join a generic plan can read the whole
//! queue table for one claim, or compare each entry with every taken one.
//!
//! The statement sets `synchronous_commit = off` for its own transaction
//! (`set_config(..., true)`): claims are ephemeral and are reclaimed on
//! failure. The server reads the setting when the transaction commits, so it
//! holds for the implicit commit of a statement in autocommit.
//!
//! A take locks its entries `FOR NO KEY UPDATE`, the lock of its own update,
//! and passes over an entry that another session holds locked. The confirmation
//! of a wait holds the attempt entries of its targets `FOR KEY SHARE`
//! (`crate::workflow_engine::change_waiters::confirm`): that lock keeps an end
//! away, which deletes the entry, and hides the entry from no claim.

use perennial_core_db::db::{ParameterType, TypedStatement};

/// The predicate that skips the task runs whose earlier attempt the claiming
/// worker still holds. One source for the attempt claim statements and the
/// due-attempt check (`super::take::HAS_DUE_UNCLAIMED_ATTEMPT`).
macro_rules! not_held_by_worker {
    ($param:literal) => {
        concat!("AND e.task_run_id <> ALL($", $param, "::uuid[])")
    };
}
pub(super) use not_held_by_worker;

/// The entry `q` of the taken one `a`, still waiting: a lookup in the primary key for
/// each taken entry, whatever a plan expects.
///
/// The array of one element is an index condition and no join condition, so no plan can
/// join the entries in another way. With `=` a plan that expects few entries compares
/// each entry with every taken one, or reads the whole queue. The two times stand in one
/// expression, so that no partial index of the waiting entries serves the update.
macro_rules! entry_of_the_taken {
    ($key:literal) => {
        concat!(
            "q.",
            $key,
            " = ANY(ARRAY[a.",
            $key,
            "]) AND coalesce(q.claimed_at, q.parked_at) IS NULL"
        )
    };
}

/// The columns `queue_stripe` and `cluster_stripe` of the taken entry `$entry`: the
/// stripe at its place, or NULL where no limit holds. The stripes stand in the order of
/// the places (`super::take::TakeBindings`), so each one is a position in an array and
/// no join. `$queues` holds the limited queues; `$firsts` and `$counts` hold where the
/// places of each begin in `$queue_stripes`, and how many there are.
macro_rules! stripes_of_the_taken {
    ($entry:literal, $queues:literal, $firsts:literal, $queue_stripes:literal,
     $counts:literal, $cluster_stripes:literal) => {
        concat!(
            "(SELECT ($",
            $queue_stripes,
            "::int2[])[($",
            $firsts,
            "::int4[])[limited.place] + ",
            $entry,
            ".q_rn - 1] \
              FROM (SELECT pg_catalog.array_position($",
            $queues,
            "::int2[], ",
            $entry,
            ".queue_id) AS place) \
                   AS limited \
              WHERE ",
            $entry,
            ".q_rn <= ($",
            $counts,
            "::int4[])[limited.place]) AS queue_stripe, \
             ($",
            $cluster_stripes,
            "::int2[])[",
            $entry,
            ".g_rn] AS cluster_stripe"
        )
    };
}

/// The part `next_due` of a take statement: the first later due time among the
/// waiting entries of the pairs in `$pairs`, with one index probe
/// for each pair. It is NULL when the statement claims as many entries as it
/// may (`$limit`): more due entries can wait then, and the pass claims again.
/// `$claimed` is the part that holds the claimed entries. One source for the
/// take statements.
macro_rules! next_due {
    ($pairs:literal, $queue:literal, $claimed:literal, $limit:literal) => {
        concat!(
            "next_due AS ( \
         SELECT min(later.due_at) AS due_at \
         FROM ",
            $pairs,
            " p \
         CROSS JOIN LATERAL ( \
             SELECT e.due_at \
             FROM perennial.",
            $queue,
            " e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at > perennial.perennial_now() \
             ORDER BY e.due_at \
             LIMIT 1 \
         ) later \
         WHERE (SELECT count(*) FROM ",
            $claimed,
            ") < $",
            $limit,
            " \
     ), "
        )
    };
}

/// The column `next_due_seconds` of a take statement: how far the time of its
/// part `next_due` is away on the clock of the database. It is below zero when
/// that time passed after the transaction began.
macro_rules! next_due_seconds {
    () => {
        "(SELECT extract(epoch FROM n.due_at - perennial.perennial_clock_timestamp())::float8 \
              FROM next_due n) AS next_due_seconds, "
    };
}

/// Fast-path attempt claim when no individual queue cap is tighter than `effective_limit`.
///
/// The levels are read in order: a lower level is not read once the higher ones gave `$5` heads.
pub(super) static CLAIM_ATTEMPTS_SIMPLE: TypedStatement = TypedStatement::new(
    "claims_claim_attempts_simple",
    concat!(
        "WITH w AS MATERIALIZED ( \
         SELECT worker_id FROM perennial.perennial_workers \
         WHERE worker_id = $6 AND booted_at = $18 \
           AND dead_at IS NULL AND stopped_at IS NULL \
         FOR SHARE \
     ), \
     permit_pools AS MATERIALIZED ( \
         SELECT 1 FROM perennial.perennial_queue_permit_pools \
         WHERE kind = 2 OR (kind = 1 AND queue_id = ANY($2::int2[])) \
         LIMIT 1 \
     ), \
     full_pools AS MATERIALIZED ( \
         SELECT p.kind, p.queue_id \
         FROM perennial.perennial_queue_permit_pools p \
         WHERE $16::boolean \
           AND (p.kind = 2 OR p.queue_id = ANY($2::int2[])) \
           AND NOT EXISTS ( \
               SELECT 1 \
               FROM perennial.perennial_queue_permit_stripes s \
               WHERE s.pool_id = p.pool_id AND s.free > 0 \
           ) \
     ), \
     routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority \
         FROM unnest($1::int4[], $2::int2[], $3::int2[]) \
              AS r(route_id, queue_id, queue_priority) \
         CROSS JOIN (SELECT 1 FROM w) AS locked \
     ), \
     seen_pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             rp.priority \
         FROM routes r \
         JOIN perennial.perennial_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         AND NOT EXISTS ( \
             SELECT 1 \
             FROM full_pools f \
             WHERE f.kind = 2 OR f.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT * FROM seen_pairs \
         WHERE NOT ($16::boolean AND EXISTS (SELECT 1 FROM permit_pools)) \
     ), \
     due_queues AS ( \
         SELECT DISTINCT p.queue_id \
         FROM seen_pairs p \
         CROSS JOIN LATERAL ( \
             SELECT e.due_at \
             FROM perennial.perennial_attempt_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
               AND NOT coalesce(e.task_name_id = ANY($4::int4[]), false) \
               ",
        not_held_by_worker!("17"),
        " \
             ORDER BY e.due_at DESC \
             LIMIT 1 \
         ) newest \
         WHERE $16::boolean AND EXISTS (SELECT 1 FROM permit_pools) \
     ), \
     heads AS MATERIALIZED ( \
         SELECT m.route_id, l.priority \
         FROM ( \
             SELECT DISTINCT queue_priority, priority \
             FROM pairs \
             ORDER BY queue_priority, priority \
         ) l \
         CROSS JOIN LATERAL ( \
             SELECT p.route_id \
             FROM pairs p \
             CROSS JOIN LATERAL ( \
                 SELECT e.due_at, e.task_run_id \
                 FROM perennial.perennial_attempt_queue e \
                 WHERE e.route_id = p.route_id \
                   AND e.priority = p.priority \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
                   AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
                   AND NOT coalesce(e.task_name_id = ANY($4::int4[]), false) \
                   ",
        not_held_by_worker!("17"),
        " \
                 ORDER BY e.due_at, e.task_run_id \
                 LIMIT $5 \
             ) c \
             WHERE p.queue_priority = l.queue_priority \
               AND p.priority = l.priority \
             ORDER BY c.due_at, c.task_run_id \
             LIMIT $5 \
         ) m \
         LIMIT $5 \
     ), \
     shares AS ( \
         SELECT route_id, priority, count(*) AS share \
         FROM heads \
         GROUP BY route_id, priority \
     ), \
     taken AS MATERIALIZED ( \
         SELECT c.task_run_id, p.queue_id, p.queue_priority, p.priority, c.due_at \
         FROM shares s \
         JOIN pairs p ON p.route_id = s.route_id AND p.priority = s.priority \
         CROSS JOIN LATERAL ( \
             SELECT e.task_run_id, e.due_at \
             FROM perennial.perennial_attempt_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
               AND NOT coalesce(e.task_name_id = ANY($4::int4[]), false) \
               ",
        not_held_by_worker!("17"),
        " \
             ORDER BY e.due_at, e.task_run_id \
             LIMIT s.share \
             FOR NO KEY UPDATE OF e SKIP LOCKED \
         ) c \
     ), \
     rest AS ( \
         SELECT c.task_run_id, p.queue_id, p.queue_priority, p.priority, c.due_at \
         FROM ( \
             SELECT route_id, queue_id, queue_priority, priority \
             FROM pairs \
             WHERE (SELECT count(*) FROM heads) = $5 \
               AND (SELECT count(*) FROM taken) < $5 \
             ORDER BY queue_priority, priority, route_id \
         ) p \
         CROSS JOIN LATERAL ( \
             SELECT e.task_run_id, e.due_at \
             FROM perennial.perennial_attempt_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
               AND NOT coalesce(e.task_name_id = ANY($4::int4[]), false) \
               ",
        not_held_by_worker!("17"),
        " \
               AND e.task_run_id <> ALL(ARRAY(SELECT t.task_run_id FROM taken t)) \
             ORDER BY e.due_at, e.task_run_id \
             LIMIT $5 \
             FOR NO KEY UPDATE OF e SKIP LOCKED \
         ) c \
         LIMIT $5 - (SELECT count(*) FROM taken) \
     ), \
     picked AS ( \
         SELECT * FROM taken \
         UNION ALL \
         SELECT * FROM rest \
     ), \
     ",
        next_due!("seen_pairs", "perennial_attempt_queue", "picked", "5"),
        "numbered AS ( \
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
             ",
        stripes_of_the_taken!("n", "8", "9", "10", "11", "12"),
        " \
         FROM numbered n \
     ), \
     updated AS ( \
         UPDATE perennial.perennial_attempt_queue q \
         SET state = 2, \
             worker_id = $6, \
             claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
             claimed_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + ($7::bigint::float8 * interval '1 microsecond'), \
             claims = least(q.claims + 1, 32767)::smallint, \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE ",
        entry_of_the_taken!("task_run_id"),
        " \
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
             q.sent_alone, \
             q.retention_class_id, \
             q.queue_stripe, \
             q.cluster_stripe \
     ), \
     consumed AS ( \
         UPDATE perennial.perennial_queue_permit_stripes s \
         SET free = s.free - d.used \
         FROM ( \
             SELECT x.pool_id, x.stripe, count(*)::int4 AS used \
             FROM ( \
                 SELECT qp.pool_id, uq.queue_stripe AS stripe \
                 FROM updated uq \
                 JOIN perennial.perennial_claim_routes rq ON rq.route_id = uq.route_id \
                 JOIN unnest($13::int2[], $14::int2[]) AS qp(queue_id, pool_id) \
                   ON qp.queue_id = rq.queue_id \
                 WHERE uq.queue_stripe IS NOT NULL \
                 UNION ALL \
                 SELECT $15::int2, uc.cluster_stripe \
                 FROM updated uc \
                 WHERE uc.cluster_stripe IS NOT NULL AND $15::int2 IS NOT NULL \
             ) x \
             GROUP BY x.pool_id, x.stripe \
             ORDER BY x.pool_id, x.stripe \
         ) d \
         WHERE s.pool_id = d.pool_id AND s.stripe = d.stripe \
         RETURNING s.pool_id \
     ) \
     SELECT \
         f.worker_found, \
         f.saw_due, \
         f.pools_exist, \
         f.due_queue_ids, \
         f.cluster_is_full, \
         f.full_queue_ids, \
         f.next_due_seconds, \
         c.* \
     FROM ( \
         SELECT \
             EXISTS (SELECT 1 FROM w) AS worker_found, \
             EXISTS (SELECT 1 FROM heads) AS saw_due, \
             ($16::boolean AND EXISTS (SELECT 1 FROM permit_pools)) AS pools_exist, \
             ARRAY(SELECT d.queue_id FROM due_queues d ORDER BY d.queue_id)::int2[] AS due_queue_ids, \
             EXISTS (SELECT 1 FROM full_pools f WHERE f.kind = 2) AS cluster_is_full, \
             ARRAY(SELECT f.queue_id FROM full_pools f WHERE f.kind = 1 \
                   ORDER BY f.queue_id)::int2[] AS full_queue_ids, \
             ",
        next_due_seconds!(),
        "set_config('synchronous_commit', 'off', true) AS sync_setting \
     ) f \
     LEFT JOIN ( \
     SELECT \
         u.g_rn, \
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
         u.sent_alone, \
         (CASE tn.placement WHEN 1 THEN 1 WHEN 3 THEN 4 WHEN 4 THEN 5 ELSE \
             CASE WHEN tn.tests_owed > 0 AND tn.tests_open < greatest(tn.incident_streak, 1) \
                  THEN 3 ELSE 2 END END)::smallint AS task_placement, \
         u.retention_class_id, \
         u.queue_stripe, \
         u.cluster_stripe \
     FROM updated u \
     JOIN perennial.perennial_claim_routes r ON r.route_id = u.route_id \
     JOIN perennial.perennial_task_names tn ON tn.task_name_id = u.task_name_id \
     ) c ON true \
     ORDER BY c.g_rn",
    ),
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4Array, // $4 skipped task_name_ids
        ParameterType::Int4,      // $5 effective_limit
        ParameterType::Int4,      // $6 worker_id
        ParameterType::Int8,      // $7 lease_us
        ParameterType::Int2Array, // $8 queue_slot_queues
        ParameterType::Int4Array, // $9 queue_slot_firsts
        ParameterType::Int2Array, // $10 queue_slot_stripes
        ParameterType::Int4Array, // $11 queue_slot_counts
        ParameterType::Int2Array, // $12 cluster_slot_stripes
        ParameterType::Int2Array, // queue_pool_queues
        ParameterType::Int2Array, // queue_pool_ids
        ParameterType::Int2,      // cluster_pool_id
        ParameterType::Bool,      // only_without_permit_pools
        ParameterType::UuidArray, // $17 runs_held_by_worker
        ParameterType::Timestamptz, // $18 booted_at
    ],
);

/// General-path attempt claim enforcing distinct per-queue caps alongside the global limit.
///
/// `rest` ranks the entries of each queue against the limit of the queue. A queue with several routes
/// can so lock a few entries that it leaves, and only when another claim runs at the same moment.
pub(super) static CLAIM_ATTEMPTS_CAPPED: TypedStatement = TypedStatement::new(
    "claims_claim_attempts_capped",
    concat!(
        "WITH w AS MATERIALIZED ( \
         SELECT worker_id FROM perennial.perennial_workers \
         WHERE worker_id = $7 AND booted_at = $19 \
           AND dead_at IS NULL AND stopped_at IS NULL \
         FOR SHARE \
     ), \
     permit_pools AS MATERIALIZED ( \
         SELECT 1 FROM perennial.perennial_queue_permit_pools \
         WHERE kind = 2 OR (kind = 1 AND queue_id = ANY($2::int2[])) \
         LIMIT 1 \
     ), \
     routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority, r.queue_limit \
         FROM unnest($1::int4[], $2::int2[], $3::int2[], $4::int4[]) \
              AS r(route_id, queue_id, queue_priority, queue_limit) \
         CROSS JOIN (SELECT 1 FROM w) AS locked \
         WHERE NOT ($17::boolean AND EXISTS (SELECT 1 FROM permit_pools)) \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             r.queue_limit, \
             rp.priority \
         FROM routes r \
         JOIN perennial.perennial_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     heads AS MATERIALIZED ( \
         SELECT r.route_id, r.priority \
         FROM ( \
             SELECT \
                 p.route_id, p.queue_priority, p.priority, p.queue_limit, c.due_at, c.task_run_id, \
                 row_number() OVER ( \
                     PARTITION BY p.queue_id \
                     ORDER BY p.queue_priority, p.priority, c.due_at, c.task_run_id \
                 ) AS q_rn \
             FROM pairs p \
             CROSS JOIN LATERAL ( \
                 SELECT e.due_at, e.task_run_id \
                 FROM perennial.perennial_attempt_queue e \
                 WHERE e.route_id = p.route_id \
                   AND e.priority = p.priority \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
                   AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
                   AND NOT coalesce(e.task_name_id = ANY($5::int4[]), false) \
                   ",
        not_held_by_worker!("18"),
        " \
                 ORDER BY e.due_at, e.task_run_id \
                 LIMIT least($6, p.queue_limit) \
             ) c \
         ) r \
         WHERE r.q_rn <= r.queue_limit \
         ORDER BY r.queue_priority, r.priority, r.due_at, r.task_run_id \
         LIMIT $6 \
     ), \
     shares AS ( \
         SELECT route_id, priority, count(*) AS share \
         FROM heads \
         GROUP BY route_id, priority \
     ), \
     taken AS MATERIALIZED ( \
         SELECT c.task_run_id, p.queue_id, p.queue_priority, p.priority, c.due_at \
         FROM shares s \
         JOIN pairs p ON p.route_id = s.route_id AND p.priority = s.priority \
         CROSS JOIN LATERAL ( \
             SELECT e.task_run_id, e.due_at \
             FROM perennial.perennial_attempt_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
               AND NOT coalesce(e.task_name_id = ANY($5::int4[]), false) \
               ",
        not_held_by_worker!("18"),
        " \
             ORDER BY e.due_at, e.task_run_id \
             LIMIT s.share \
             FOR NO KEY UPDATE OF e SKIP LOCKED \
         ) c \
     ), \
     room AS ( \
         SELECT p.*, p.queue_limit - (SELECT count(*) FROM taken t WHERE t.queue_id = p.queue_id) AS left_in_queue \
         FROM pairs p \
         WHERE (SELECT count(*) FROM taken) < (SELECT count(*) FROM heads) \
     ), \
     rest AS ( \
         SELECT r.task_run_id, r.queue_id, r.queue_priority, r.priority, r.due_at \
         FROM ( \
             SELECT \
                 f.*, \
                 row_number() OVER ( \
                     PARTITION BY f.queue_id \
                     ORDER BY f.queue_priority, f.priority, f.due_at, f.task_run_id \
                 ) AS q_rn \
             FROM ( \
                 SELECT c.task_run_id, p.queue_id, p.queue_priority, p.priority, p.left_in_queue, c.due_at \
                 FROM ( \
                     SELECT * FROM room \
                     WHERE left_in_queue > 0 \
                     ORDER BY queue_priority, priority, route_id \
                 ) p \
                 CROSS JOIN LATERAL ( \
                     SELECT e.task_run_id, e.due_at \
                     FROM perennial.perennial_attempt_queue e \
                     WHERE e.route_id = p.route_id \
                       AND e.priority = p.priority \
                       AND e.claimed_at IS NULL \
                       AND e.parked_at IS NULL \
                       AND e.due_at <= perennial.perennial_now() \
                       AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
                       AND NOT coalesce(e.task_name_id = ANY($5::int4[]), false) \
                       ",
        not_held_by_worker!("18"),
        " \
                       AND e.task_run_id <> ALL(ARRAY(SELECT t.task_run_id FROM taken t)) \
                     ORDER BY e.due_at, e.task_run_id \
                     LIMIT least($6, p.left_in_queue) \
                     FOR NO KEY UPDATE OF e SKIP LOCKED \
                 ) c \
                 LIMIT $6 - (SELECT count(*) FROM taken) \
             ) f \
         ) r \
         WHERE r.q_rn <= r.left_in_queue \
     ), \
     bounded AS ( \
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
         FROM (SELECT * FROM taken UNION ALL SELECT * FROM rest) picked \
     ), \
     ",
        next_due!("pairs", "perennial_attempt_queue", "bounded", "6"),
        "assigned AS ( \
         SELECT \
             b.task_run_id, \
             b.g_rn, \
             ",
        stripes_of_the_taken!("b", "9", "10", "11", "12", "13"),
        " \
         FROM bounded b \
     ), \
     updated AS ( \
         UPDATE perennial.perennial_attempt_queue q \
         SET state = 2, \
             worker_id = $7, \
             claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
             claimed_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + ($8::bigint::float8 * interval '1 microsecond'), \
             claims = least(q.claims + 1, 32767)::smallint, \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE ",
        entry_of_the_taken!("task_run_id"),
        " \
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
             q.sent_alone, \
             q.retention_class_id, \
             q.queue_stripe, \
             q.cluster_stripe \
     ), \
     consumed AS ( \
         UPDATE perennial.perennial_queue_permit_stripes s \
         SET free = s.free - d.used \
         FROM ( \
             SELECT x.pool_id, x.stripe, count(*)::int4 AS used \
             FROM ( \
                 SELECT qp.pool_id, uq.queue_stripe AS stripe \
                 FROM updated uq \
                 JOIN perennial.perennial_claim_routes rq ON rq.route_id = uq.route_id \
                 JOIN unnest($14::int2[], $15::int2[]) AS qp(queue_id, pool_id) \
                   ON qp.queue_id = rq.queue_id \
                 WHERE uq.queue_stripe IS NOT NULL \
                 UNION ALL \
                 SELECT $16::int2, uc.cluster_stripe \
                 FROM updated uc \
                 WHERE uc.cluster_stripe IS NOT NULL AND $16::int2 IS NOT NULL \
             ) x \
             GROUP BY x.pool_id, x.stripe \
             ORDER BY x.pool_id, x.stripe \
         ) d \
         WHERE s.pool_id = d.pool_id AND s.stripe = d.stripe \
         RETURNING s.pool_id \
     ) \
     SELECT \
         f.worker_found, \
         f.saw_due, \
         f.pools_exist, \
         f.next_due_seconds, \
         c.* \
     FROM ( \
         SELECT \
             EXISTS (SELECT 1 FROM w) AS worker_found, \
             EXISTS (SELECT 1 FROM heads) AS saw_due, \
             ($17::boolean AND EXISTS (SELECT 1 FROM permit_pools)) AS pools_exist, \
             ",
        next_due_seconds!(),
        "set_config('synchronous_commit', 'off', true) AS sync_setting \
     ) f \
     LEFT JOIN ( \
     SELECT \
         u.g_rn, \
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
         u.sent_alone, \
         (CASE tn.placement WHEN 1 THEN 1 WHEN 3 THEN 4 WHEN 4 THEN 5 ELSE \
             CASE WHEN tn.tests_owed > 0 AND tn.tests_open < greatest(tn.incident_streak, 1) \
                  THEN 3 ELSE 2 END END)::smallint AS task_placement, \
         u.retention_class_id, \
         u.queue_stripe, \
         u.cluster_stripe \
     FROM updated u \
     JOIN perennial.perennial_claim_routes r ON r.route_id = u.route_id \
     JOIN perennial.perennial_task_names tn ON tn.task_name_id = u.task_name_id \
     ) c ON true \
     ORDER BY c.g_rn",
    ),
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
        ParameterType::Int4Array, // $10 queue_slot_firsts
        ParameterType::Int2Array, // $11 queue_slot_stripes
        ParameterType::Int4Array, // $12 queue_slot_counts
        ParameterType::Int2Array, // $13 cluster_slot_stripes
        ParameterType::Int2Array, // queue_pool_queues
        ParameterType::Int2Array, // queue_pool_ids
        ParameterType::Int2,      // cluster_pool_id
        ParameterType::Bool,      // only_without_permit_pools
        ParameterType::UuidArray, // $18 runs_held_by_worker
        ParameterType::Timestamptz, // $19 booted_at
    ],
);

/// Fast-path wake-up claim when no individual queue cap is tighter than `effective_limit`.
///
/// The per-route read stays on `perennial_wake_up_queue_claim` under a generic plan.
pub(super) static CLAIM_WAKE_UPS_SIMPLE: TypedStatement = TypedStatement::new(
    "claims_claim_wake_ups_simple",
    concat!(
        "WITH w AS MATERIALIZED ( \
         SELECT worker_id FROM perennial.perennial_workers \
         WHERE worker_id = $5 AND booted_at = $16 \
           AND dead_at IS NULL AND stopped_at IS NULL \
         FOR SHARE \
     ), \
     permit_pools AS MATERIALIZED ( \
         SELECT 1 FROM perennial.perennial_queue_permit_pools \
         WHERE kind = 2 OR (kind = 1 AND queue_id = ANY($2::int2[])) \
         LIMIT 1 \
     ), \
     full_pools AS MATERIALIZED ( \
         SELECT p.kind, p.queue_id \
         FROM perennial.perennial_queue_permit_pools p \
         WHERE $14::boolean \
           AND (p.kind = 2 OR p.queue_id = ANY($2::int2[])) \
           AND NOT EXISTS ( \
               SELECT 1 \
               FROM perennial.perennial_queue_permit_stripes s \
               WHERE s.pool_id = p.pool_id AND s.free > 0 \
           ) \
     ), \
     routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority \
         FROM unnest($1::int4[], $2::int2[], $3::int2[]) \
              AS r(route_id, queue_id, queue_priority) \
         CROSS JOIN (SELECT 1 FROM w) AS locked \
     ), \
     seen_pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             rp.priority \
         FROM routes r \
         JOIN perennial.perennial_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         AND NOT EXISTS ( \
             SELECT 1 \
             FROM full_pools f \
             WHERE f.kind = 2 OR f.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT * FROM seen_pairs \
         WHERE NOT ($14::boolean AND EXISTS (SELECT 1 FROM permit_pools)) \
     ), \
     due_queues AS ( \
         SELECT DISTINCT p.queue_id \
         FROM seen_pairs p \
         CROSS JOIN LATERAL ( \
             SELECT e.due_at \
             FROM perennial.perennial_wake_up_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND e.workflow_run_id <> ALL($15::uuid[]) \
             ORDER BY e.due_at DESC \
             LIMIT 1 \
         ) newest \
         WHERE $14::boolean AND EXISTS (SELECT 1 FROM permit_pools) \
     ), \
     heads AS MATERIALIZED ( \
         SELECT m.route_id, l.priority \
         FROM ( \
             SELECT DISTINCT queue_priority, priority \
             FROM pairs \
             ORDER BY queue_priority, priority \
         ) l \
         CROSS JOIN LATERAL ( \
             SELECT p.route_id \
             FROM pairs p \
             CROSS JOIN LATERAL ( \
                 SELECT e.due_at, e.workflow_run_id \
                 FROM perennial.perennial_wake_up_queue e \
                 WHERE e.route_id = p.route_id \
                   AND e.priority = p.priority \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
                   AND e.workflow_run_id <> ALL($15::uuid[]) \
                 ORDER BY e.due_at, e.workflow_run_id \
                 LIMIT $4 \
             ) c \
             WHERE p.queue_priority = l.queue_priority \
               AND p.priority = l.priority \
             ORDER BY c.due_at, c.workflow_run_id \
             LIMIT $4 \
         ) m \
         LIMIT $4 \
     ), \
     shares AS ( \
         SELECT route_id, priority, count(*) AS share \
         FROM heads \
         GROUP BY route_id, priority \
     ), \
     taken AS MATERIALIZED ( \
         SELECT c.workflow_run_id, p.queue_id, p.queue_priority, p.priority, c.due_at \
         FROM shares s \
         JOIN pairs p ON p.route_id = s.route_id AND p.priority = s.priority \
         CROSS JOIN LATERAL ( \
             SELECT e.workflow_run_id, e.due_at \
             FROM perennial.perennial_wake_up_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND e.workflow_run_id <> ALL($15::uuid[]) \
             ORDER BY e.due_at, e.workflow_run_id \
             LIMIT s.share \
             FOR NO KEY UPDATE OF e SKIP LOCKED \
         ) c \
     ), \
     rest AS ( \
         SELECT c.workflow_run_id, p.queue_id, p.queue_priority, p.priority, c.due_at \
         FROM ( \
             SELECT route_id, queue_id, queue_priority, priority \
             FROM pairs \
             WHERE (SELECT count(*) FROM heads) = $4 \
               AND (SELECT count(*) FROM taken) < $4 \
             ORDER BY queue_priority, priority, route_id \
         ) p \
         CROSS JOIN LATERAL ( \
             SELECT e.workflow_run_id, e.due_at \
             FROM perennial.perennial_wake_up_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND e.workflow_run_id <> ALL($15::uuid[]) \
               AND e.workflow_run_id <> ALL(ARRAY(SELECT t.workflow_run_id FROM taken t)) \
             ORDER BY e.due_at, e.workflow_run_id \
             LIMIT $4 \
             FOR NO KEY UPDATE OF e SKIP LOCKED \
         ) c \
         LIMIT $4 - (SELECT count(*) FROM taken) \
     ), \
     picked AS ( \
         SELECT * FROM taken \
         UNION ALL \
         SELECT * FROM rest \
     ), \
     ",
        next_due!("seen_pairs", "perennial_wake_up_queue", "picked", "4"),
        "numbered AS ( \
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
             ",
        stripes_of_the_taken!("n", "6", "7", "8", "9", "10"),
        " \
         FROM numbered n \
     ), \
     updated AS ( \
         UPDATE perennial.perennial_wake_up_queue q \
         SET state = 2, \
             worker_id = $5, \
             claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
             claimed_at = perennial.perennial_now(), \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE ",
        entry_of_the_taken!("workflow_run_id"),
        " \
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
     ), \
     consumed AS ( \
         UPDATE perennial.perennial_queue_permit_stripes s \
         SET free = s.free - d.used \
         FROM ( \
             SELECT x.pool_id, x.stripe, count(*)::int4 AS used \
             FROM ( \
                 SELECT qp.pool_id, uq.queue_stripe AS stripe \
                 FROM updated uq \
                 JOIN perennial.perennial_claim_routes rq ON rq.route_id = uq.route_id \
                 JOIN unnest($11::int2[], $12::int2[]) AS qp(queue_id, pool_id) \
                   ON qp.queue_id = rq.queue_id \
                 WHERE uq.queue_stripe IS NOT NULL \
                 UNION ALL \
                 SELECT $13::int2, uc.cluster_stripe \
                 FROM updated uc \
                 WHERE uc.cluster_stripe IS NOT NULL AND $13::int2 IS NOT NULL \
             ) x \
             GROUP BY x.pool_id, x.stripe \
             ORDER BY x.pool_id, x.stripe \
         ) d \
         WHERE s.pool_id = d.pool_id AND s.stripe = d.stripe \
         RETURNING s.pool_id \
     ) \
     SELECT \
         f.worker_found, \
         f.saw_due, \
         f.pools_exist, \
         f.due_queue_ids, \
         f.cluster_is_full, \
         f.full_queue_ids, \
         f.next_due_seconds, \
         c.* \
     FROM ( \
         SELECT \
             EXISTS (SELECT 1 FROM w) AS worker_found, \
             EXISTS (SELECT 1 FROM heads) AS saw_due, \
             ($14::boolean AND EXISTS (SELECT 1 FROM permit_pools)) AS pools_exist, \
             ARRAY(SELECT d.queue_id FROM due_queues d ORDER BY d.queue_id)::int2[] AS due_queue_ids, \
             EXISTS (SELECT 1 FROM full_pools f WHERE f.kind = 2) AS cluster_is_full, \
             ARRAY(SELECT f.queue_id FROM full_pools f WHERE f.kind = 1 \
                   ORDER BY f.queue_id)::int2[] AS full_queue_ids, \
             ",
        next_due_seconds!(),
        "set_config('synchronous_commit', 'off', true) AS sync_setting \
     ) f \
     LEFT JOIN ( \
     SELECT \
         u.g_rn, \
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
     JOIN perennial.perennial_claim_routes r ON r.route_id = u.route_id \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
     ) c ON true \
     ORDER BY c.g_rn",
    ),
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4,      // $4 effective_limit
        ParameterType::Int4,      // $5 worker_id
        ParameterType::Int2Array, // $6 queue_slot_queues
        ParameterType::Int4Array, // $7 queue_slot_firsts
        ParameterType::Int2Array, // $8 queue_slot_stripes
        ParameterType::Int4Array, // $9 queue_slot_counts
        ParameterType::Int2Array, // $10 cluster_slot_stripes
        ParameterType::Int2Array, // queue_pool_queues
        ParameterType::Int2Array, // queue_pool_ids
        ParameterType::Int2,      // cluster_pool_id
        ParameterType::Bool,      // only_without_permit_pools
        ParameterType::UuidArray, // runs_held_by_worker
        ParameterType::Timestamptz, // $16 booted_at
    ],
);

/// General-path wake-up claim enforcing distinct per-queue caps alongside the global limit.
///
/// `rest` ranks the entries of each queue against the limit of the queue. A queue with several routes
/// can so lock a few entries that it leaves, and only when another claim runs at the same moment.
pub(super) static CLAIM_WAKE_UPS_CAPPED: TypedStatement = TypedStatement::new(
    "claims_claim_wake_ups_capped",
    concat!(
        "WITH w AS MATERIALIZED ( \
         SELECT worker_id FROM perennial.perennial_workers \
         WHERE worker_id = $6 AND booted_at = $17 \
           AND dead_at IS NULL AND stopped_at IS NULL \
         FOR SHARE \
     ), \
     permit_pools AS MATERIALIZED ( \
         SELECT 1 FROM perennial.perennial_queue_permit_pools \
         WHERE kind = 2 OR (kind = 1 AND queue_id = ANY($2::int2[])) \
         LIMIT 1 \
     ), \
     routes AS ( \
         SELECT r.route_id, r.queue_id, r.queue_priority, r.queue_limit \
         FROM unnest($1::int4[], $2::int2[], $3::int2[], $4::int4[]) \
              AS r(route_id, queue_id, queue_priority, queue_limit) \
         CROSS JOIN (SELECT 1 FROM w) AS locked \
         WHERE NOT ($15::boolean AND EXISTS (SELECT 1 FROM permit_pools)) \
     ), \
     pairs AS MATERIALIZED ( \
         SELECT \
             r.route_id, \
             r.queue_id, \
             r.queue_priority, \
             r.queue_limit, \
             rp.priority \
         FROM routes r \
         JOIN perennial.perennial_route_priorities rp \
           ON rp.route_id = r.route_id \
         WHERE NOT EXISTS ( \
             SELECT 1 \
             FROM perennial.perennial_queue_pauses qp \
             WHERE qp.queue_id = r.queue_id \
         ) \
         ORDER BY r.queue_priority, rp.priority, r.route_id \
     ), \
     heads AS MATERIALIZED ( \
         SELECT r.route_id, r.priority \
         FROM ( \
             SELECT \
                 p.route_id, p.queue_priority, p.priority, p.queue_limit, c.due_at, c.workflow_run_id, \
                 row_number() OVER ( \
                     PARTITION BY p.queue_id \
                     ORDER BY p.queue_priority, p.priority, c.due_at, c.workflow_run_id \
                 ) AS q_rn \
             FROM pairs p \
             CROSS JOIN LATERAL ( \
                 SELECT e.due_at, e.workflow_run_id \
                 FROM perennial.perennial_wake_up_queue e \
                 WHERE e.route_id = p.route_id \
                   AND e.priority = p.priority \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
                   AND e.workflow_run_id <> ALL($16::uuid[]) \
                 ORDER BY e.due_at, e.workflow_run_id \
                 LIMIT least($5, p.queue_limit) \
             ) c \
         ) r \
         WHERE r.q_rn <= r.queue_limit \
         ORDER BY r.queue_priority, r.priority, r.due_at, r.workflow_run_id \
         LIMIT $5 \
     ), \
     shares AS ( \
         SELECT route_id, priority, count(*) AS share \
         FROM heads \
         GROUP BY route_id, priority \
     ), \
     taken AS MATERIALIZED ( \
         SELECT c.workflow_run_id, p.queue_id, p.queue_priority, p.priority, c.due_at \
         FROM shares s \
         JOIN pairs p ON p.route_id = s.route_id AND p.priority = s.priority \
         CROSS JOIN LATERAL ( \
             SELECT e.workflow_run_id, e.due_at \
             FROM perennial.perennial_wake_up_queue e \
             WHERE e.route_id = p.route_id \
               AND e.priority = p.priority \
               AND e.claimed_at IS NULL \
               AND e.parked_at IS NULL \
               AND e.due_at <= perennial.perennial_now() \
               AND e.workflow_run_id <> ALL($16::uuid[]) \
             ORDER BY e.due_at, e.workflow_run_id \
             LIMIT s.share \
             FOR NO KEY UPDATE OF e SKIP LOCKED \
         ) c \
     ), \
     room AS ( \
         SELECT p.*, p.queue_limit - (SELECT count(*) FROM taken t WHERE t.queue_id = p.queue_id) AS left_in_queue \
         FROM pairs p \
         WHERE (SELECT count(*) FROM taken) < (SELECT count(*) FROM heads) \
     ), \
     rest AS ( \
         SELECT r.workflow_run_id, r.queue_id, r.queue_priority, r.priority, r.due_at \
         FROM ( \
             SELECT \
                 f.*, \
                 row_number() OVER ( \
                     PARTITION BY f.queue_id \
                     ORDER BY f.queue_priority, f.priority, f.due_at, f.workflow_run_id \
                 ) AS q_rn \
             FROM ( \
                 SELECT c.workflow_run_id, p.queue_id, p.queue_priority, p.priority, p.left_in_queue, c.due_at \
                 FROM ( \
                     SELECT * FROM room \
                     WHERE left_in_queue > 0 \
                     ORDER BY queue_priority, priority, route_id \
                 ) p \
                 CROSS JOIN LATERAL ( \
                     SELECT e.workflow_run_id, e.due_at \
                     FROM perennial.perennial_wake_up_queue e \
                     WHERE e.route_id = p.route_id \
                       AND e.priority = p.priority \
                       AND e.claimed_at IS NULL \
                       AND e.parked_at IS NULL \
                       AND e.due_at <= perennial.perennial_now() \
                       AND e.workflow_run_id <> ALL($16::uuid[]) \
                       AND e.workflow_run_id <> ALL(ARRAY(SELECT t.workflow_run_id FROM taken t)) \
                     ORDER BY e.due_at, e.workflow_run_id \
                     LIMIT least($5, p.left_in_queue) \
                     FOR NO KEY UPDATE OF e SKIP LOCKED \
                 ) c \
                 LIMIT $5 - (SELECT count(*) FROM taken) \
             ) f \
         ) r \
         WHERE r.q_rn <= r.left_in_queue \
     ), \
     bounded AS ( \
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
         FROM (SELECT * FROM taken UNION ALL SELECT * FROM rest) picked \
     ), \
     ",
        next_due!("pairs", "perennial_wake_up_queue", "bounded", "5"),
        "assigned AS ( \
         SELECT \
             b.workflow_run_id, \
             b.g_rn, \
             ",
        stripes_of_the_taken!("b", "7", "8", "9", "10", "11"),
        " \
         FROM bounded b \
     ), \
     updated AS ( \
         UPDATE perennial.perennial_wake_up_queue q \
         SET state = 2, \
             worker_id = $6, \
             claim_generation = pg_catalog.nextval('perennial.perennial_claim_generation'::regclass), \
             claimed_at = perennial.perennial_now(), \
             queue_stripe = a.queue_stripe, \
             cluster_stripe = a.cluster_stripe \
         FROM assigned a \
         WHERE ",
        entry_of_the_taken!("workflow_run_id"),
        " \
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
     ), \
     consumed AS ( \
         UPDATE perennial.perennial_queue_permit_stripes s \
         SET free = s.free - d.used \
         FROM ( \
             SELECT x.pool_id, x.stripe, count(*)::int4 AS used \
             FROM ( \
                 SELECT qp.pool_id, uq.queue_stripe AS stripe \
                 FROM updated uq \
                 JOIN perennial.perennial_claim_routes rq ON rq.route_id = uq.route_id \
                 JOIN unnest($12::int2[], $13::int2[]) AS qp(queue_id, pool_id) \
                   ON qp.queue_id = rq.queue_id \
                 WHERE uq.queue_stripe IS NOT NULL \
                 UNION ALL \
                 SELECT $14::int2, uc.cluster_stripe \
                 FROM updated uc \
                 WHERE uc.cluster_stripe IS NOT NULL AND $14::int2 IS NOT NULL \
             ) x \
             GROUP BY x.pool_id, x.stripe \
             ORDER BY x.pool_id, x.stripe \
         ) d \
         WHERE s.pool_id = d.pool_id AND s.stripe = d.stripe \
         RETURNING s.pool_id \
     ) \
     SELECT \
         f.worker_found, \
         f.saw_due, \
         f.pools_exist, \
         f.next_due_seconds, \
         c.* \
     FROM ( \
         SELECT \
             EXISTS (SELECT 1 FROM w) AS worker_found, \
             EXISTS (SELECT 1 FROM heads) AS saw_due, \
             ($15::boolean AND EXISTS (SELECT 1 FROM permit_pools)) AS pools_exist, \
             ",
        next_due_seconds!(),
        "set_config('synchronous_commit', 'off', true) AS sync_setting \
     ) f \
     LEFT JOIN ( \
     SELECT \
         u.g_rn, \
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
     JOIN perennial.perennial_claim_routes r ON r.route_id = u.route_id \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
     ) c ON true \
     ORDER BY c.g_rn",
    ),
    &[
        ParameterType::Int4Array, // $1 route_ids
        ParameterType::Int2Array, // $2 queue_ids
        ParameterType::Int2Array, // $3 queue_priorities
        ParameterType::Int4Array, // $4 queue_limits
        ParameterType::Int4,      // $5 effective_limit
        ParameterType::Int4,      // $6 worker_id
        ParameterType::Int2Array, // $7 queue_slot_queues
        ParameterType::Int4Array, // $8 queue_slot_firsts
        ParameterType::Int2Array, // $9 queue_slot_stripes
        ParameterType::Int4Array, // $10 queue_slot_counts
        ParameterType::Int2Array, // $11 cluster_slot_stripes
        ParameterType::Int2Array, // queue_pool_queues
        ParameterType::Int2Array, // queue_pool_ids
        ParameterType::Int2,      // cluster_pool_id
        ParameterType::Bool,      // only_without_permit_pools
        ParameterType::UuidArray, // runs_held_by_worker
        ParameterType::Timestamptz, // $17 booted_at
    ],
);

#[cfg(test)]
mod linear_batch_tests {
    use super::*;
    use crate::test_support::queue_plans::{assert_linear_in_the_batch, BatchStatement};

    #[tokio::test]
    async fn the_claims_are_linear_in_the_entries_that_they_take() {
        assert_linear_in_the_batch(
            "",
            &[
                "perennial_attempt_queue",
                "perennial_wake_up_queue",
                "perennial_claim_routes",
                "perennial_route_priorities",
                "perennial_queue_pauses",
                "perennial_queue_permit_stripes",
            ],
            &[
                BatchStatement {
                    name: CLAIM_ATTEMPTS_SIMPLE.name(),
                    sql: CLAIM_ATTEMPTS_SIMPLE.sql(),
                    members: &["a", "i", "n", "b", "qs", "cs"],
                },
                BatchStatement {
                    name: CLAIM_ATTEMPTS_CAPPED.name(),
                    sql: CLAIM_ATTEMPTS_CAPPED.sql(),
                    members: &["a", "i", "n", "b", "qs", "cs"],
                },
                BatchStatement {
                    name: CLAIM_WAKE_UPS_SIMPLE.name(),
                    sql: CLAIM_WAKE_UPS_SIMPLE.sql(),
                    members: &["a", "i", "n", "b", "qs", "cs"],
                },
                BatchStatement {
                    name: CLAIM_WAKE_UPS_CAPPED.name(),
                    sql: CLAIM_WAKE_UPS_CAPPED.sql(),
                    members: &["a", "i", "n", "b", "qs", "cs"],
                },
            ],
        )
        .await;
    }
}
