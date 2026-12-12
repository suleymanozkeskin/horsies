//! The `/metrics` route of the web handler: the fleet gauges of the whole
//! cluster in the Prometheus text format.
//!
//! - The database is read at most once per [`FLEET_READ_INTERVAL`]; a scrape
//!   between two reads renders the last read, so scrapes add no load. The
//!   scrape that finds the last read too old runs the read, and the
//!   scrapes that arrive meanwhile wait for it: one read at a time.
//! - A query that fails or passes its time limit fails alone
//!   (`horsies_fleet_query_failed{query} 1`); the route answers 200 with the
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

use std::time::Instant;

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::telemetry::exposition::PROMETHEUS_TEXT_CONTENT_TYPE;
use crate::telemetry::fleet::{
    failed_queries, read_fleet, render_fleet, FleetErrors, FLEET_READ_INTERVAL,
};

use super::app::WebState;
use super::common::{ApiCode, ApiError};

/// The last render of the fleet, and the failed queries so far.
#[derive(Default)]
pub(crate) struct FleetMetrics {
    errors: FleetErrors,
    last: tokio::sync::Mutex<Option<(Instant, String)>>,
}

fn text_response(text: String) -> Response {
    ([(header::CONTENT_TYPE, PROMETHEUS_TEXT_CONTENT_TYPE)], text).into_response()
}

/// `GET /metrics`.
pub(crate) async fn fleet_metrics(State(state): State<WebState>) -> Response {
    let mut last = state.fleet.last.lock().await;
    if let Some((read_at, text)) = last.as_ref() {
        if read_at.elapsed() < FLEET_READ_INTERVAL {
            return text_response(text.clone());
        }
    }
    let pools = match state.open().await {
        Ok(pools) => pools,
        Err(refused) => return refused.into_response(),
    };
    let reading = read_fleet(pools.main()).await;
    for (query, cause) in failed_queries(&reading) {
        tracing::warn!(query = ?query, %cause, "a fleet query failed ({cause})");
        state.fleet.errors.note(query);
    }
    match render_fleet(&reading, &state.fleet.errors) {
        Ok(text) => {
            *last = Some((Instant::now(), text.clone()));
            text_response(text)
        }
        Err(refused) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::ReadFailed,
            format!("the fleet metrics were not rendered: {refused}"),
        )
        .into_response(),
    }
}
