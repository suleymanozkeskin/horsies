//! The look of a worker with shared children only at its isolated routes:
//! whether work waits there that must run alone in a child process. The claim
//! loop starts one isolated child for it.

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
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};

/// The first isolated route of `$1` (task routes, whose queues are `$2`) or of
/// `$4` (wake-up routes, whose queues are `$5`) with a due entry that a claim
/// can take: not claimed, not parked, and its queue not paused. An attempt
/// counts only for a task of `$3`, the tasks that the worker has a body for:
/// the attempts of any other task are for other workers.
static WAITING_ISOLATED_ROUTE: TypedStatement = TypedStatement::new(
    "claims_waiting_isolated_route",
    "SELECT waiting.route_id FROM ( \
         ( \
             SELECT r.route_id \
             FROM unnest($1::int4[], $2::int2[]) AS r(route_id, queue_id) \
             JOIN perennial.perennial_route_priorities rp ON rp.route_id = r.route_id \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM perennial.perennial_queue_pauses qp WHERE qp.queue_id = r.queue_id \
             ) \
             AND EXISTS ( \
                 SELECT 1 \
                 FROM perennial.perennial_attempt_queue e \
                 WHERE e.route_id = r.route_id \
                   AND e.priority = rp.priority \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
                   AND (e.deadline IS NULL OR e.deadline > perennial.perennial_now()) \
                   AND e.task_name_id = ANY($3::int4[]) \
             ) \
             LIMIT 1 \
         ) \
         UNION ALL \
         ( \
             SELECT r.route_id \
             FROM unnest($4::int4[], $5::int2[]) AS r(route_id, queue_id) \
             JOIN perennial.perennial_route_priorities rp ON rp.route_id = r.route_id \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM perennial.perennial_queue_pauses qp WHERE qp.queue_id = r.queue_id \
             ) \
             AND EXISTS ( \
                 SELECT 1 \
                 FROM perennial.perennial_wake_up_queue e \
                 WHERE e.route_id = r.route_id \
                   AND e.priority = rp.priority \
                   AND e.claimed_at IS NULL \
                   AND e.parked_at IS NULL \
                   AND e.due_at <= perennial.perennial_now() \
             ) \
             LIMIT 1 \
         ) \
     ) AS waiting \
     LIMIT 1",
    &[
        ParameterType::Int4Array,
        ParameterType::Int2Array,
        ParameterType::Int4Array,
        ParameterType::Int4Array,
        ParameterType::Int2Array,
    ],
);

/// The isolated routes of a worker, each with its queue, and the tasks that the
/// worker has a body for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct IsolatedRoutes {
    pub(crate) task_routes: Vec<(i32, i16)>,
    pub(crate) wake_up_routes: Vec<(i32, i16)>,
    pub(crate) task_name_ids: Vec<i32>,
}

/// The id of the first of `routes` on which work waits that a claim can take
/// now; none when no work waits. One read; it writes and locks nothing.
///
/// Errors: [`BrokerError`] when the read failed.
pub(crate) async fn waiting_isolated_route(
    pool: &CorePool,
    log: StatementLog,
    routes: &IsolatedRoutes,
) -> Result<Option<i32>, BrokerError> {
    if routes.task_routes.is_empty() && routes.wake_up_routes.is_empty() {
        return Ok(None);
    }
    let (task_routes, task_queues): (Vec<i32>, Vec<i16>) =
        routes.task_routes.iter().copied().unzip();
    let (wake_up_routes, wake_up_queues): (Vec<i32>, Vec<i16>) =
        routes.wake_up_routes.iter().copied().unzip();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &WAITING_ISOLATED_ROUTE, deadline).await?;
    let bound = WAITING_ISOLATED_ROUTE
        .bind()
        .value(&task_routes)
        .value(&task_queues)
        .value(&routes.task_name_ids)
        .value(&wake_up_routes)
        .value(&wake_up_queues)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    match rows.first() {
        Some(row) => Ok(Some(column(row, &WAITING_ISOLATED_ROUTE, "route_id")?)),
        None => Ok(None),
    }
}
