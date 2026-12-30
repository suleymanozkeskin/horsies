//! The `/metrics` route of the web handler: the fleet gauges of the whole
//! cluster in the Prometheus text format.
//!
//! - The database is read at most once per [`FLEET_READ_INTERVAL`]; a scrape
//!   between two reads renders the last read, so scrapes add no load. The
//!   scrape that finds the last read too old runs the read, and the
//!   scrapes that arrive meanwhile wait for it: one read at a time. The page
//!   (`GET /api/fleet`) uses the same kept read.
//! - A query that fails or passes its time limit fails alone
//!   (`perennial_fleet_query_failed{query} 1`); the route answers 200 with the
//!   queries that answered. The route answers 503 only when the schema gate
//!   or the pools refuse.
//! - The worker metrics are not here: each worker serves its own.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Instant;

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::cluster_gauges::fleet::{
    failed_queries, read_fleet, render_fleet, FleetErrors, FleetReading, FLEET_READ_INTERVAL,
};
use perennial_core_db::db::CorePool;
use perennial_core_store::broker::class_coverage::ExecutionClassCoverage;
use perennial_core_store::broker::class_coverage_reads::read_class_coverage;
use perennial_core_store::broker::core_rows::{ReadUnit, StatementLog};
use perennial_core_telemetry::telemetry::exposition::PROMETHEUS_TEXT_CONTENT_TYPE;

use super::app::WebState;
use super::common::{ApiCode, ApiError};

/// One reading of the fleet, kept for [`FLEET_READ_INTERVAL`].
pub(crate) struct KeptReading {
    pub read_at: Instant,
    pub reading: FleetReading,
}

/// The last coverage read: `None` when the read failed.
struct KeptCoverage {
    read_at: Instant,
    read: Option<Arc<ExecutionClassCoverage>>,
}

/// The kept reads of the fleet, which `/metrics` and `/api/fleet` share, and
/// the failed queries so far.
#[derive(Default)]
pub(crate) struct FleetReads {
    errors: FleetErrors,
    last: tokio::sync::Mutex<Option<Arc<KeptReading>>>,
    coverage: tokio::sync::Mutex<Option<KeptCoverage>>,
}

impl FleetReads {
    /// The kept reading, or a new one when the kept one is too old. The
    /// callers that arrive while a read runs wait for it.
    pub(crate) async fn reading(&self, pool: &CorePool) -> Arc<KeptReading> {
        let mut last = self.last.lock().await;
        if let Some(kept) = last.as_ref() {
            if kept.read_at.elapsed() < FLEET_READ_INTERVAL {
                return Arc::clone(kept);
            }
        }
        let reading = read_fleet(pool).await;
        for (query, cause) in failed_queries(&reading) {
            tracing::warn!(query = ?query, %cause, "a fleet query failed ({cause})");
            self.errors.note(query);
        }
        let kept = Arc::new(KeptReading {
            read_at: Instant::now(),
            reading,
        });
        *last = Some(Arc::clone(&kept));
        kept
    }

    /// Which classes with waiting entries live workers serve, kept as the
    /// reading is. `None`: the read failed; the log has the cause.
    pub(crate) async fn coverage(&self, pool: &CorePool) -> Option<Arc<ExecutionClassCoverage>> {
        let mut last = self.coverage.lock().await;
        if let Some(kept) = last.as_ref() {
            if kept.read_at.elapsed() < FLEET_READ_INTERVAL {
                return kept.read.clone();
            }
        }
        let read = match read_class_coverage(pool, StatementLog::Off, ReadUnit::Caller).await {
            Ok(coverage) => Some(Arc::new(coverage)),
            Err(cause) => {
                tracing::warn!(%cause, "the coverage of the fleet was not read ({cause})");
                None
            }
        };
        *last = Some(KeptCoverage {
            read_at: Instant::now(),
            read: read.clone(),
        });
        read
    }
}

fn text_response(text: String) -> Response {
    ([(header::CONTENT_TYPE, PROMETHEUS_TEXT_CONTENT_TYPE)], text).into_response()
}

/// `GET /metrics`.
pub(crate) async fn fleet_metrics(State(state): State<WebState>) -> Response {
    let pools = match state.open().await {
        Ok(pools) => pools,
        Err(refused) => return refused.into_response(),
    };
    let kept = state.fleet.reading(pools.main()).await;
    match render_fleet(&kept.reading, &state.fleet.errors) {
        Ok(text) => text_response(text),
        Err(refused) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::ReadFailed,
            format!("the fleet metrics were not rendered: {refused}"),
        )
        .into_response(),
    }
}
