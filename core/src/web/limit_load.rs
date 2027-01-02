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

use std::collections::HashMap;

use axum::extract::{RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::app::WebState;
use super::common::{ApiError, QueryValues};
use super::recent_tasks::WINDOW_RUNS;
use super::time_text::utc;
use perennial_core_model::core::declarations::{PlaceReuse, PlaceReuseStart};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::limit_load::{
    read_limit_load, CoolingPlace, KeyLine, LimitLoadRead, LimitSpans, LimitedSpan, LoadWindow,
    SpanRun, SpanStanding,
};

/// The chart draws the time of the runs that the Tasks page counts, and reads as
/// many older ones. Engine tuning: with more, the start of the chart holds runs
/// that waited longer, and the read takes longer.
const LOAD_WINDOW: LoadWindow = LoadWindow {
    drawn: WINDOW_RUNS,
    read: 2 * WINDOW_RUNS,
};

/// The instants of one series after its first one. Engine tuning: more
/// instants make a finer chart and a longer answer.
const INSTANTS: i32 = 120;

/// The load of a limit at one instant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct LoadPointView {
    #[serde(serialize_with = "utc")]
    pub at: DateTime<Utc>,
    /// The runs that held a place: an ended run from its latest claim, a live
    /// one since it may run.
    pub held: u32,
    /// The places that no run could use yet after the end of their holder.
    pub cooling: u32,
    /// The runs in line. The waiting runs that the read does not hold count at
    /// every instant, so the last one has the line that the limit has now.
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
    /// The task runs of the limit whose time is drawn.
    pub runs: usize,
    /// The workflow runs of the limit that were open in the drawn time, among the
    /// newest ones and the holders.
    pub workflow_runs: usize,
    pub wait: WaitView,
    pub points: Vec<LoadPointView>,
}

/// The load of each limit that a run waited for, held or cooled down in the drawn
/// time, task runs and workflow runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum LoadView {
    /// The database has no task run.
    Empty,
    Newest {
        /// The task runs whose time is drawn, limited or not.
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

/// Whether a place of a limit with `reuse` still cools down at `at`, after a
/// holder that had it from `claimed` and ended at `ended_at`. Pure.
fn cools_at(
    reuse: Option<PlaceReuse>,
    claimed: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    at: DateTime<Utc>,
) -> bool {
    let Some(reuse) = reuse else { return false };
    let counts_from = match reuse.counts_from {
        PlaceReuseStart::Take => claimed,
        PlaceReuseStart::HolderEnd => ended_at,
    };
    // A time past the range of the clock is never reached.
    TimeDelta::from_std(reuse.delay)
        .ok()
        .and_then(|delay| counts_from.checked_add_signed(delay))
        .is_none_or(|free| at < free)
}

fn span_at(
    span: &LimitedSpan,
    reuse: Option<PlaceReuse>,
    at: DateTime<Utc>,
    as_of: DateTime<Utc>,
) -> SpanAt {
    if at < span.due_at {
        return SpanAt::Nothing;
    }
    match span.standing {
        SpanStanding::InLine => SpanAt::Waits,
        SpanStanding::NotArrived => SpanAt::Nothing,
        SpanStanding::HoldsPlace { taken_from } if at >= taken_from => SpanAt::Holds,
        // It got the place at a time that no row keeps. Now it is not in line
        // any more, and its place counts as one that cools down.
        SpanStanding::HoldsPlace { .. } if at >= as_of => SpanAt::Nothing,
        SpanStanding::HoldsPlace { .. } => SpanAt::Waits,
        SpanStanding::Ended { ended_at } if at >= ended_at => {
            let cools = span
                .claimed_at
                .is_some_and(|claimed| cools_at(reuse, claimed, ended_at, at));
            match cools {
                true => SpanAt::Cools,
                false => SpanAt::Nothing,
            }
        }
        SpanStanding::Ended { .. } => match span.claimed_at {
            Some(claimed) if at >= claimed => SpanAt::Holds,
            Some(_) | None => SpanAt::Waits,
        },
    }
}

/// The runs in the line of each key that `limit` does not hold as spans. They
/// were sent before the read, or they are workflow runs, and they count for the
/// whole time. With them, the last point has the line that the limit has now.
fn other_lines(limit: &LimitSpans) -> Vec<KeyLine> {
    let mut read: HashMap<Uuid, u32> = HashMap::new();
    for span in &limit.spans {
        if span.standing == SpanStanding::InLine {
            *read.entry(span.key_digest).or_default() += 1;
        }
    }
    limit
        .lines
        .iter()
        .map(|line| KeyLine {
            key_digest: line.key_digest,
            in_line: line
                .in_line
                .saturating_sub(read.get(&line.key_digest).copied().unwrap_or(0)),
        })
        .filter(|line| line.in_line > 0)
        .collect()
}

/// The places that cool down now after a run that `limit` does not hold as a
/// span, the ones of each key whose delay began first. With them, the last point has the cooling
/// places that the limit has now.
fn other_cooling(limit: &LimitSpans, as_of: DateTime<Utc>) -> Vec<CoolingPlace> {
    let mut after_a_span: HashMap<Uuid, usize> = HashMap::new();
    for span in &limit.spans {
        if span_at(span, limit.place_reuse, as_of, as_of) == SpanAt::Cools {
            *after_a_span.entry(span.key_digest).or_default() += 1;
        }
    }
    let mut places: HashMap<Uuid, Vec<CoolingPlace>> = HashMap::new();
    for place in &limit.cooling {
        places.entry(place.key_digest).or_default().push(*place);
    }
    places
        .into_iter()
        .flat_map(|(key, mut places)| {
            places.sort_unstable_by_key(|place| place.counts_from);
            let of_spans = after_a_span.get(&key).copied().unwrap_or(0);
            places.truncate(places.len().saturating_sub(of_spans));
            places
        })
        .collect()
}

/// The load of one limit while its runs are counted.
struct LoadCount {
    points: Vec<LoadPointView>,
    /// For each key, the instants at which a run of it holds, cools or waits.
    in_use: HashMap<Uuid, Vec<bool>>,
}

impl LoadCount {
    fn new(instants: &[DateTime<Utc>]) -> Self {
        let empty = |at: &DateTime<Utc>| LoadPointView {
            at: *at,
            held: 0,
            cooling: 0,
            waiting: 0,
            ceiling: 0,
        };
        Self {
            points: instants.iter().map(empty).collect(),
            in_use: HashMap::new(),
        }
    }

    /// Counts `runs` runs of `key` that do the same at each instant.
    fn add(&mut self, key: Uuid, runs: u32, does: impl Fn(DateTime<Utc>) -> SpanAt) {
        let instants = self.points.len();
        let key_in_use = self
            .in_use
            .entry(key)
            .or_insert_with(|| vec![false; instants]);
        for (point, in_use) in self.points.iter_mut().zip(key_in_use) {
            match does(point.at) {
                SpanAt::Nothing => continue,
                SpanAt::Waits => point.waiting += runs,
                SpanAt::Holds => point.held += runs,
                SpanAt::Cools => point.cooling += runs,
            }
            *in_use = true;
        }
    }

    /// The points, each with the places that the keys in use at its instant could
    /// give: `max_open` is the bound of a key at an instant.
    fn finish(mut self, max_open: impl Fn(DateTime<Utc>) -> i32) -> Vec<LoadPointView> {
        let bounds: Vec<i32> = self.points.iter().map(|point| max_open(point.at)).collect();
        for key in self.in_use.values() {
            for ((point, bound), in_use) in self.points.iter_mut().zip(&bounds).zip(key) {
                point.ceiling += i64::from(*bound) * i64::from(*in_use);
            }
        }
        self.points
    }
}

/// The bound of a key of `limit` at `at`: what the next change after it replaced,
/// or the bound of now.
fn max_open_at(limit: &LimitSpans, at: DateTime<Utc>) -> i32 {
    limit
        .changes
        .iter()
        .find(|change| change.changed_at > at)
        .map_or(limit.max_open, |change| change.previous_max_open)
}

/// The load of `limit` at `instants`, whose last one is `as_of`.
fn points_of(
    limit: &LimitSpans,
    instants: &[DateTime<Utc>],
    as_of: DateTime<Utc>,
) -> Vec<LoadPointView> {
    let mut load = LoadCount::new(instants);
    for span in &limit.spans {
        load.add(span.key_digest, 1, |at| {
            span_at(span, limit.place_reuse, at, as_of)
        });
    }
    for line in other_lines(limit) {
        load.add(line.key_digest, line.in_line, |_| SpanAt::Waits);
    }
    for place in other_cooling(limit, as_of) {
        load.add(place.key_digest, 1, |at| match at >= place.counts_from {
            true => SpanAt::Cools,
            false => SpanAt::Nothing,
        });
    }
    load.finish(|at| max_open_at(limit, at))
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
        .filter(|span| span.run == SpanRun::DrawnTask)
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
    let instants: Vec<DateTime<Utc>> = (0..INSTANTS)
        .map(|index| oldest_sent_at + step * index)
        .chain([read.as_of])
        .collect();
    let limits = read
        .limits
        .iter()
        .filter_map(|limit| {
            let count = |run: SpanRun| limit.spans.iter().filter(|span| span.run == run).count();
            let runs = count(SpanRun::DrawnTask);
            let points = points_of(limit, &instants, read.as_of);
            let is_loaded = |point: &LoadPointView| point.held + point.cooling + point.waiting > 0;
            (runs > 0 || points.iter().any(is_loaded)).then(|| LimitLoadView {
                name: limit.limit_name.clone(),
                runs,
                workflow_runs: count(SpanRun::Workflow),
                wait: wait_of(&limit.spans),
                points,
            })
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
    let read = read_limit_load(pools.main(), StatementLog::Off, LOAD_WINDOW)
        .await
        .map_err(|error| ApiError::from_broker("load of the run limits", &error))?;
    Ok(Json(load_view(&read)))
}
