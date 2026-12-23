//! The history route of a worker: its load over an hour, a day or a week, in
//! at most `LOAD_BUCKETS` points.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use axum::extract::{Path, RawQuery, State};
use axum::Json;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::broker::core_rows::StatementLog;
use crate::broker::ops::worker_load::{read_worker_load, LoadPoint, LoadWindow, WorkerLoad};
use crate::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS;

use super::app::WebState;
use super::common::{parse_whole, ApiError, QueryValues};
use super::time_text::utc;

const WORKER_HISTORY_PARAMETERS: &[&str] = &["window"];

/// The name of a window in the query and in the answer.
pub(super) const fn window_text(window: LoadWindow) -> &'static str {
    match window {
        LoadWindow::Hour => "HOUR",
        LoadWindow::Day => "DAY",
        LoadWindow::Week => "WEEK",
    }
}

/// The window that the query names: an hour when it names none.
fn window_of(query: &QueryValues) -> Result<LoadWindow, ApiError> {
    let Some(text) = query.last("window") else {
        return Ok(LoadWindow::Hour);
    };
    LoadWindow::ALL
        .into_iter()
        .find(|window| window_text(*window) == text)
        .ok_or_else(|| {
            let known = LoadWindow::ALL.map(window_text).join(", ");
            ApiError::invalid(format!("window is {text:?}: it is one of {known}"))
        })
}

/// The load of a worker in one bucket: the most of each number that a snapshot
/// of the bucket has, and the mean of the busy seats.
#[derive(Debug, Serialize)]
pub(crate) struct LoadPointView {
    #[serde(serialize_with = "utc")]
    pub from: DateTime<Utc>,
    pub seats: i32,
    pub seats_down: i32,
    pub seats_busy: i32,
    pub seats_busy_mean: f64,
    pub attempts_claimed: i32,
    pub cpu_millicores: Option<i32>,
    pub children_cpu_millicores: Option<i32>,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
}

impl From<&LoadPoint> for LoadPointView {
    fn from(point: &LoadPoint) -> Self {
        Self {
            from: point.from,
            seats: point.seats,
            seats_down: point.seats_down,
            seats_busy: point.seats_busy,
            seats_busy_mean: point.seats_busy_mean,
            attempts_claimed: point.attempts_claimed,
            cpu_millicores: point.cpu_millicores,
            children_cpu_millicores: point.children_cpu_millicores,
            memory_bytes: point.memory_bytes,
            children_memory_bytes: point.children_memory_bytes,
        }
    }
}

/// The load of one worker in a window, in time order.
#[derive(Debug, Serialize)]
pub(crate) struct WorkerLoadView {
    pub worker_id: i32,
    pub window: &'static str,
    #[serde(serialize_with = "utc")]
    pub from: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub until: DateTime<Utc>,
    pub bucket_seconds: i64,
    /// Two points further apart than this have a time between them in which
    /// the worker wrote no snapshot.
    pub gap_after_seconds: i64,
    pub points: Vec<LoadPointView>,
}

impl WorkerLoadView {
    pub(crate) fn of(worker_id: i32, window: LoadWindow, load: &WorkerLoad) -> Self {
        let bucket_seconds = window.bucket().num_seconds();
        let live_seconds = i64::try_from(WORKER_STATE_LIVE_WINDOW_SECONDS)
            .unwrap_or_else(|_| unreachable!("the live window of a worker is two minutes"));
        Self {
            worker_id,
            window: window_text(window),
            from: load.from,
            until: load.until,
            bucket_seconds,
            gap_after_seconds: bucket_seconds.max(live_seconds),
            points: load.points.iter().map(LoadPointView::from).collect(),
        }
    }
}

/// `GET /api/workers/{worker_id}/history?window=HOUR|DAY|WEEK`. A worker that
/// is not known, or that wrote no snapshot in the window, has no point.
pub(super) async fn worker_history(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<WorkerLoadView>, ApiError> {
    let worker_id = parse_whole("worker id", &raw_id, 1)?;
    let worker_id = i32::try_from(worker_id)
        .map_err(|_| ApiError::invalid(format!("{raw_id:?} is not a worker id")))?;
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(WORKER_HISTORY_PARAMETERS)?;
    let window = window_of(&query)?;
    let pools = state.open().await?;
    let load = read_worker_load(pools.main(), StatementLog::Off, worker_id, window)
        .await
        .map_err(|error| ApiError::from_broker("worker history", &error))?;
    Ok(Json(WorkerLoadView::of(worker_id, window, &load)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_query_names_one_of_the_three_windows_and_an_hour_by_default() {
        let window = |raw: Option<&str>| window_of(&QueryValues::parse(raw)).ok();
        assert_eq!(window(None), Some(LoadWindow::Hour));
        for each in LoadWindow::ALL {
            let query = format!("window={}", window_text(each));
            assert_eq!(window(Some(&query)), Some(each));
        }
        assert_eq!(window(Some("window=MONTH")), None);
    }

    /// A snapshot interval is at most half the live window, so two snapshots in
    /// a row of a running worker are never apart by more than the gap.
    #[test]
    fn a_gap_is_longer_than_a_bucket_and_than_the_live_window() {
        let at = DateTime::<Utc>::UNIX_EPOCH;
        let load = WorkerLoad {
            from: at,
            until: at + LoadWindow::Hour.length(),
            points: Vec::new(),
        };
        let gaps = LoadWindow::ALL.map(|window| {
            let view = WorkerLoadView::of(7, window, &load);
            (view.bucket_seconds, view.gap_after_seconds)
        });
        assert_eq!(gaps, [(15, 120), (360, 360), (2_520, 2_520)]);
    }
}
