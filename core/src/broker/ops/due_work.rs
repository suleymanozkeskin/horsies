//! How much due work of the cluster waits for a seat, and how much for a cap.
//!
//! Reads only. One statement.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::defaults::FLEET_COUNT_LIMIT;

/// The due tasks and turns that no worker has claimed, over the queues that are
/// not paused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DueWorkNow {
    pub waits_for_seat: u64,
    pub waits_for_cap: u64,
    /// A count stopped at [`FLEET_COUNT_LIMIT`]: more work waits.
    pub past_limit: bool,
}

/// One range of a claim index for each route priority, each count stopped at the
/// limit plus one. The room of a queue is what its cap and the cap of the
/// cluster leave, the smaller one: as much of its due work waits for a seat, and
/// the rest waits for the cap. The page splits the work of each queue by the
/// same rule (`webui/src/lib/queue-load.ts`).
pub(super) static READ_DUE_WORK: TypedStatement = TypedStatement::new(
    "ops_read_due_work",
    "WITH due AS ( \
         SELECT r.queue_id, d.n FROM perennial.perennial_claim_routes r \
         JOIN perennial.perennial_route_priorities p ON p.route_id = r.route_id \
         CROSS JOIN LATERAL (SELECT count(*)::int8 AS n FROM ( \
             SELECT 1 FROM perennial.perennial_attempt_queue a \
             WHERE a.route_id = p.route_id AND a.priority = p.priority \
               AND a.claimed_at IS NULL AND a.parked_at IS NULL \
               AND a.due_at <= perennial.perennial_now() \
             LIMIT $1::int8) x) d \
         WHERE r.kind = 1 \
         UNION ALL \
         SELECT r.queue_id, d.n FROM perennial.perennial_claim_routes r \
         JOIN perennial.perennial_route_priorities p ON p.route_id = r.route_id \
         CROSS JOIN LATERAL (SELECT count(*)::int8 AS n FROM ( \
             SELECT 1 FROM perennial.perennial_wake_up_queue w \
             WHERE w.route_id = p.route_id AND w.priority = p.priority \
               AND w.claimed_at IS NULL AND w.parked_at IS NULL \
               AND w.due_at <= perennial.perennial_now() \
             LIMIT $1::int8) x) d \
         WHERE r.kind = 2 \
     ), room AS ( \
         SELECT p.kind, p.queue_id, \
                greatest(p.permit_limit - sum(s.capacity - s.free), 0)::int8 AS free \
         FROM perennial.perennial_queue_permit_pools p \
         JOIN perennial.perennial_queue_permit_stripes s ON s.pool_id = p.pool_id \
         GROUP BY p.pool_id \
     ), queue AS ( \
         SELECT sum(d.n)::int8 AS due, bool_or(d.n >= $1::int8) AS past_limit, \
                least((SELECT o.free FROM room o WHERE o.queue_id = d.queue_id), \
                      (SELECT c.free FROM room c WHERE c.kind = 2)) AS free \
         FROM due d \
         WHERE NOT EXISTS (SELECT 1 FROM perennial.perennial_queue_pauses z \
                           WHERE z.queue_id = d.queue_id) \
         GROUP BY d.queue_id \
     ) \
     SELECT coalesce(sum(least(q.due, q.free)), 0)::int8 AS waits_for_seat, \
            coalesce(sum(q.due - least(q.due, q.free)), 0)::int8 AS waits_for_cap, \
            coalesce(bool_or(q.past_limit), false) AS past_limit \
     FROM queue q",
    &[ParameterType::Int8],
);

/// Counts the due work.
///
/// Errors: the statement failed, or its answer broke its contract
/// ([`BrokerError`]). Writes nothing.
pub async fn read_due_work(pool: &CorePool, log: StatementLog) -> Result<DueWorkNow, BrokerError> {
    let statement = &READ_DUE_WORK;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, statement, deadline).await?;
    let limit = FLEET_COUNT_LIMIT + 1;
    let bound = statement.bind().value(&limit).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let Some(row) = rows.first() else {
        return Err(BrokerError::from(RowDecodeError::NoRow {
            statement: statement.name(),
        }));
    };
    let count = |name: &'static str| {
        let counted: i64 = column(row, statement, name)?;
        u64::try_from(counted).map_err(|_| RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("{name} is {counted}"),
        })
    };
    Ok(DueWorkNow {
        waits_for_seat: count("waits_for_seat")?,
        waits_for_cap: count("waits_for_cap")?,
        past_limit: column(row, statement, "past_limit")?,
    })
}
