//! The queue entries of started runs: when the first wake-up entry of a workflow
//! run is due, and the `start` notice on the routes of the new entries.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::broker::core_rows::{query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};

/// The payload of the notice that a start owes on a route. No reader uses
/// it: a worker's doorbell takes any payload.
const START_NOTICE_PAYLOAD: &str = "start";

pub(crate) const ROOT_ROUTE_NOTICES_OWE: &str = "graph_steps_owe_start_route_notices";

static OWE_START_ROUTE_NOTICES: TypedStatement = TypedStatement::new(
    ROOT_ROUTE_NOTICES_OWE,
    "SELECT perennial.perennial_owe_notice('perennial_route_' || r.route_id::text, $2) \
     FROM ( \
         SELECT DISTINCT route_id \
         FROM unnest($1::int4[]) AS u(route_id) \
         ORDER BY route_id \
     ) r",
    &[ParameterType::Int4Array, ParameterType::Text],
);

/// When the first wake-up entry of a workflow run is due that holds its run
/// limit place, or needs none: from `may_run_from` on, or at the run deadline
/// when that comes first. The wake-up at the deadline ends the run; a later
/// one would end it late by the reuse delay of the place. Pure.
pub(crate) fn first_wake_up_due(
    may_run_from: DateTime<Utc>,
    run_deadline: Option<DateTime<Utc>>,
) -> DateTime<Utc> {
    run_deadline.map_or(may_run_from, |deadline| may_run_from.min(deadline))
}

/// Owes one `start` notice on each distinct route of `routes`; none when
/// empty. Writes in `tx`; it does not commit.
pub(crate) async fn owe_start_notices_on_routes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    routes: &[i32],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if routes.is_empty() {
        return Ok(());
    }
    let routes = routes.to_vec();
    let _owed = query_in(
        tx,
        log,
        &OWE_START_ROUTE_NOTICES
            .bind()
            .value(&routes)
            .value(&START_NOTICE_PAYLOAD)
            .finish(),
        deadline,
    )
    .await?;
    Ok(())
}
