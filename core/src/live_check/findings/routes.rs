//! The check of the routes with waiting work: a route that holds waiting
//! entries and that no live worker serves.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{CheckLiveError, LiveFinding};
use perennial_core_db::db::CorePool;
use perennial_core_store::broker::class_coverage::StreamCoverageState;
use perennial_core_store::broker::class_coverage_reads::read_class_coverage;
use perennial_core_store::broker::core_rows::{ReadUnit, StatementLog};

/// One finding for each route (queue and execution class) that holds waiting
/// entries and that either no live worker serves, or whose serving live
/// workers all have zero capacity (all seats down), in the order of the queue
/// name and the execution class.
///
/// Reads only.
///
/// Errors: [`CheckLiveError::Broker`] when the coverage read fails or refuses.
pub(super) async fn unserved_route_findings(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<LiveFinding>, CheckLiveError> {
    let coverage = read_class_coverage(pool, log, ReadUnit::Caller).await?;
    Ok(coverage
        .streams
        .into_iter()
        .filter_map(|stream| match stream.coverage {
            StreamCoverageState::Unserved => Some(LiveFinding::WaitingWorkOnUnservedRoute {
                queue: stream.queue,
                execution: stream.execution,
            }),
            StreamCoverageState::NoCapacity { workers } => {
                Some(LiveFinding::WaitingWorkOnRouteWithNoCapacity {
                    queue: stream.queue,
                    execution: stream.execution,
                    workers,
                })
            }
            StreamCoverageState::Served { .. } => None,
        })
        .collect())
}
