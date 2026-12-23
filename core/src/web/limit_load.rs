//! `GET /api/run-limits/load`: the load of every run limit over the time of
//! the newest task runs, and how long their runs waited.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use axum::extract::{RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

use super::app::WebState;
use super::common::{ApiError, QueryValues};
use super::recent_tasks::WINDOW_RUNS;
use super::time_text::utc;
use crate::broker::core_rows::StatementLog;
use crate::broker::ops::limit_load::{read_limit_load, LimitLoadRead, LimitSpans, LimitedSpan};

/// The instants of one series after its first one. Engine tuning: more
/// instants make a finer chart and a longer answer.
const INSTANTS: i32 = 120;

/// The load of a limit at one instant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct LoadPointView {
    #[serde(serialize_with = "utc")]
    pub at: DateTime<Utc>,
    /// The runs that held a place: from their claim to their end.
    pub held: u32,
    /// The places that no run could use yet after the end of their holder.
    pub cooling: u32,
    /// The runs that were due and that no worker had claimed.
    pub waiting: u32,
    /// The most places of the keys that held, cooled or waited.
    pub ceiling: i64,
}

/// How long the claimed runs of a limit waited, from their due time to their
/// latest claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum WaitView {
    /// No run of the window was claimed.
    NoClaim,
    Measured {
        p50_ms: i64,
        p99_ms: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct LimitLoadView {
    pub name: String,
    /// The limited task runs of the window.
    pub runs: usize,
    pub wait: WaitView,
    pub points: Vec<LoadPointView>,
}

/// The load of each limit that the window has a task run of. A workflow run
/// keeps no time of its place, so the answer counts task runs only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum LoadView {
    /// The database has no task run.
    Empty,
    Newest {
        /// The task runs of the window, limited or not.
        runs: i64,
        #[serde(serialize_with = "utc")]
        oldest_sent_at: DateTime<Utc>,
        #[serde(serialize_with = "utc")]
        as_of: DateTime<Utc>,
        limits: Vec<LimitLoadView>,
    },
}

/// What a run did for its limit at one instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpanAt {
    /// It was not due yet, or it had left no trace any more.
    Nothing,
    Waits,
    Holds,
    Cools,
}

fn span_at(span: &LimitedSpan, reuse: TimeDelta, at: DateTime<Utc>) -> SpanAt {
    if at < span.due_at {
        return SpanAt::Nothing;
    }
    match (span.claimed_at, span.ended_at) {
        (Some(claimed), Some(ended)) if at >= ended => {
            // A time past the range of the clock is never reached.
            match claimed
                .checked_add_signed(reuse)
                .is_none_or(|free| at < free)
            {
                true => SpanAt::Cools,
                false => SpanAt::Nothing,
            }
        }
        (None, Some(ended)) if at >= ended => SpanAt::Nothing,
        (Some(claimed), _) if at >= claimed => SpanAt::Holds,
        (Some(_) | None, _) => SpanAt::Waits,
    }
}

fn point(limit: &LimitSpans, reuse: TimeDelta, at: DateTime<Utc>) -> LoadPointView {
    let (mut held, mut cooling, mut waiting) = (0, 0, 0);
    let mut keys = BTreeSet::new();
    for span in &limit.spans {
        match span_at(span, reuse, at) {
            SpanAt::Nothing => continue,
            SpanAt::Waits => waiting += 1,
            SpanAt::Holds => held += 1,
            SpanAt::Cools => cooling += 1,
        }
        let _new = keys.insert(span.key_digest);
    }
    LoadPointView {
        at,
        held,
        cooling,
        waiting,
        ceiling: i64::try_from(keys.len()).unwrap_or(i64::MAX) * i64::from(limit.max_open),
    }
}

/// The value at `percent` of the sorted `waits`: the smallest value that at
/// least that share of them does not pass.
fn percentile(waits: &[i64], percent: usize) -> Option<i64> {
    let rank = (waits.len() * percent).div_ceil(100);
    waits.get(rank.checked_sub(1)?).copied()
}

fn wait_of(spans: &[LimitedSpan]) -> WaitView {
    let mut waits: Vec<i64> = spans
        .iter()
        .filter_map(|span| {
            span.claimed_at
                .map(|at| (at - span.due_at).num_milliseconds())
        })
        .collect();
    waits.sort_unstable();
    match (percentile(&waits, 50), percentile(&waits, 99)) {
        (Some(p50_ms), Some(p99_ms)) => WaitView::Measured { p50_ms, p99_ms },
        (None, _) | (_, None) => WaitView::NoClaim,
    }
}

/// The load of the limits of `read` at equal steps of the time of its window.
/// Pure.
pub(crate) fn load_view(read: &LimitLoadRead) -> LoadView {
    let Some(oldest_sent_at) = read.oldest_sent_at else {
        return LoadView::Empty;
    };
    let step = (read.as_of - oldest_sent_at) / INSTANTS;
    let limits = read
        .limits
        .iter()
        .map(|limit| {
            // A reuse time past the range of a time difference never ends.
            let reuse = TimeDelta::from_std(limit.place_reuse).unwrap_or(TimeDelta::MAX);
            LimitLoadView {
                name: limit.limit_name.clone(),
                runs: limit.spans.len(),
                wait: wait_of(&limit.spans),
                points: (0..=INSTANTS)
                    .map(|index| point(limit, reuse, oldest_sent_at + step * index))
                    .collect(),
            }
        })
        .collect();
    LoadView::Newest {
        runs: read.runs,
        oldest_sent_at,
        as_of: read.as_of,
        limits,
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/run-limits/load", get(limit_load))
}

async fn limit_load(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<LoadView>, ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(&[])?;
    let pools = state.open().await?;
    let read = read_limit_load(pools.main(), StatementLog::Off, WINDOW_RUNS)
        .await
        .map_err(|error| ApiError::from_broker("load of the run limits", &error))?;
    Ok(Json(load_view(&read)))
}
