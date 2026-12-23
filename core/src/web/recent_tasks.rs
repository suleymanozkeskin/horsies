//! `GET /api/tasks/recent-summary`: the newest task runs, counted, filtered
//! and sorted.
//!
//! One read gives the newest [`WINDOW_RUNS`] task runs. Every number and every
//! row of the answer comes from those runs, so the numbers agree with each
//! other, and the cost does not grow with the history. The answer names its
//! window.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cmp::Ordering;
use std::collections::BTreeMap;

use axum::extract::{RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use super::app::WebState;
use super::common::{ApiError, QueryValues};
use super::routes::parse_enum;
use super::time_text::utc;
use super::view::TaskEntryView;
use crate::broker::core_rows::StatementLog;
use crate::broker::history_reads::{read_recent_task_runs, RecentTaskRun};
use crate::catalog::{RunEndKind, TaskRunStateCode};
use crate::core::task::BuiltInTaskCode;

/// The runs of the window. Engine tuning: more runs reach further back and make
/// each read longer. The counts are right for any value: the answer names its
/// window.
///
/// Measured with 1,000,000 ended task runs on PostgreSQL 18.7, all pages in
/// memory, one read that joins and counts the window in the database, median
/// of 10: 5 ms for 1,000 runs, 20 ms for 5,000, 73 ms for 10,000, 113 ms for
/// 20,000.
pub(crate) const WINDOW_RUNS: u32 = 5_000;

/// The parts of the time axis of the ends. Engine tuning: more parts make a
/// finer chart and a longer answer; the counts of the window do not change.
const END_BUCKETS: i32 = 60;

const PARAMETERS: &[&str] = &[
    "task",
    "queue",
    "worker",
    "error_code",
    "status",
    "retried",
    "sort",
    "dir",
    "size",
    "offset",
];

/// Where a task run is: its live state, with the wait for a place apart, or how
/// it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum RunStatus {
    Waiting,
    WaitsForPlace,
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
}

impl RunStatus {
    fn of(recent: &RecentTaskRun) -> Self {
        match (recent.run.end_outcome, recent.run.state_code) {
            (Some(RunEndKind::Completed), _) => Self::Completed,
            (Some(RunEndKind::Failed), _) => Self::Failed,
            (Some(RunEndKind::Cancelled), _) => Self::Cancelled,
            (Some(RunEndKind::DeadlinePassed), _) => Self::DeadlinePassed,
            // A run with no live entry and no end is between the two rows of
            // its start: it waits.
            (None, TaskRunStateCode::Waiting | TaskRunStateCode::Ended) => {
                match recent.waits_for_place {
                    true => Self::WaitsForPlace,
                    false => Self::Waiting,
                }
            }
            (None, TaskRunStateCode::WaitsForWorkflowRun) => Self::WaitsForWorkflowRun,
            (None, TaskRunStateCode::Claimed) => Self::Claimed,
            (None, TaskRunStateCode::Running) => Self::Running,
            (None, TaskRunStateCode::Cancelling) => Self::Cancelling,
        }
    }
}

/// The group of an error code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ErrorFamily {
    /// An error of the task, by the code that the app declared.
    Declared,
    Operational,
    Contract,
    Retrieval,
    Outcome,
    /// A code of horsies that is in none of the four families.
    Other,
}

impl ErrorFamily {
    fn of(code: &str) -> Self {
        match BuiltInTaskCode::parse(code) {
            None => Self::Declared,
            Some(BuiltInTaskCode::Operational(_)) => Self::Operational,
            Some(BuiltInTaskCode::Contract(_)) => Self::Contract,
            Some(BuiltInTaskCode::Retrieval(_)) => Self::Retrieval,
            Some(BuiltInTaskCode::Outcome(_)) => Self::Outcome,
            Some(BuiltInTaskCode::Catalog(_)) => Self::Other,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SortKey {
    SentAt,
    EndedAt,
    Task,
    Queue,
    Worker,
    Status,
    Attempt,
    /// The time from the due time to the claim.
    Wait,
    /// The time from the begin to the end, or to the read.
    RunTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SortDirection {
    Asc,
    Desc,
}

/// The filters of a request. `None`: the filter is off.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RecentFilter {
    pub task: Option<String>,
    pub queue: Option<String>,
    pub worker: Option<i32>,
    pub error_code: Option<String>,
    pub status: Option<RunStatus>,
    /// Only the runs with a second attempt.
    pub retried_only: bool,
}

/// What a group of counts is about. A group leaves its own filter out, so it
/// shows what another choice of that filter would give.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Facet {
    Task,
    Queue,
    Worker,
    ErrorCode,
    Status,
    /// Every filter counts.
    Rows,
}

impl RecentFilter {
    fn takes(&self, recent: &RecentTaskRun, facet: Facet) -> bool {
        let run = &recent.run;
        let same = |own: Facet, is: bool| facet == own || is;
        same(
            Facet::Task,
            self.task.as_ref().is_none_or(|task| *task == run.task_name),
        ) && same(
            Facet::Queue,
            self.queue
                .as_ref()
                .is_none_or(|queue| run.queue.name() == Some(queue)),
        ) && same(
            Facet::Worker,
            self.worker
                .is_none_or(|worker| run.worker_id == Some(worker)),
        ) && same(
            Facet::ErrorCode,
            self.error_code
                .as_ref()
                .is_none_or(|code| run.error_code.as_ref() == Some(code)),
        ) && same(
            Facet::Status,
            self.status
                .is_none_or(|status| RunStatus::of(recent) == status),
        ) && (!self.retried_only || run.attempt.is_some_and(|attempt| attempt > 1))
    }
}

/// One page of the rows, in one order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RowsAsked {
    pub sort: SortKey,
    pub direction: SortDirection,
    pub size: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StatusCount {
    pub status: RunStatus,
    pub count: u32,
}

/// The counts of the runs that share a task, a queue or a worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct GroupView {
    pub name: String,
    pub counts: Vec<StatusCount>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ErrorCount {
    pub code: String,
    pub family: ErrorFamily,
    pub count: u32,
}

/// The ends in one part of the time of the window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct EndsView {
    #[serde(serialize_with = "utc")]
    pub from: DateTime<Utc>,
    pub completed: u32,
    pub failed: u32,
    pub cancelled: u32,
    pub deadline_passed: u32,
}

/// The runs that the answer is about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum WindowView {
    /// The database has no task run.
    Empty,
    Newest {
        runs: usize,
        /// Whether the window holds as many runs as it can: older runs can
        /// exist.
        full: bool,
        #[serde(serialize_with = "utc")]
        oldest_sent_at: DateTime<Utc>,
        #[serde(serialize_with = "utc")]
        as_of: DateTime<Utc>,
    },
}

#[derive(Debug, Serialize)]
pub(crate) struct RecentSummaryView {
    pub window: WindowView,
    pub statuses: Vec<StatusCount>,
    pub errors: Vec<ErrorCount>,
    pub tasks: Vec<GroupView>,
    pub queues: Vec<GroupView>,
    pub workers: Vec<GroupView>,
    pub ends: Vec<EndsView>,
    /// The runs that every filter takes.
    pub matching: usize,
    pub entries: Vec<TaskEntryView>,
}

fn status_counts(counts: BTreeMap<RunStatus, u32>) -> Vec<StatusCount> {
    counts
        .into_iter()
        .map(|(status, count)| StatusCount { status, count })
        .collect()
}

/// The counts of the runs that `filter` takes for `facet`, by the name that
/// `name` gives. A run with no name is in no group.
fn groups<K: Ord + ToString>(
    runs: &[RecentTaskRun],
    filter: &RecentFilter,
    facet: Facet,
    name: impl Fn(&RecentTaskRun) -> Option<K>,
) -> Vec<GroupView> {
    let mut groups: BTreeMap<K, BTreeMap<RunStatus, u32>> = BTreeMap::new();
    for run in runs.iter().filter(|run| filter.takes(run, facet)) {
        if let Some(name) = name(run) {
            *groups
                .entry(name)
                .or_default()
                .entry(RunStatus::of(run))
                .or_default() += 1;
        }
    }
    groups
        .into_iter()
        .map(|(name, counts)| GroupView {
            name: name.to_string(),
            counts: status_counts(counts),
        })
        .collect()
}

fn statuses(runs: &[RecentTaskRun], filter: &RecentFilter) -> Vec<StatusCount> {
    let mut counts = BTreeMap::new();
    for run in runs.iter().filter(|run| filter.takes(run, Facet::Status)) {
        *counts.entry(RunStatus::of(run)).or_default() += 1;
    }
    status_counts(counts)
}

/// The error codes, the most frequent first.
fn errors(runs: &[RecentTaskRun], filter: &RecentFilter) -> Vec<ErrorCount> {
    let mut counts: BTreeMap<&str, u32> = BTreeMap::new();
    for run in runs
        .iter()
        .filter(|run| filter.takes(run, Facet::ErrorCode))
    {
        if let Some(code) = &run.run.error_code {
            *counts.entry(code).or_default() += 1;
        }
    }
    let mut errors: Vec<ErrorCount> = counts
        .into_iter()
        .map(|(code, count)| ErrorCount {
            code: code.to_owned(),
            family: ErrorFamily::of(code),
            count,
        })
        .collect();
    errors.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.code.cmp(&b.code)));
    errors
}

/// The ends of the runs that `filter` takes, in [`END_BUCKETS`] equal parts of
/// the time from `from` to `to`.
fn ends(
    runs: &[RecentTaskRun],
    filter: &RecentFilter,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Vec<EndsView> {
    // One microsecond is the smallest time of the database, so a part is
    // never empty of time.
    let part = ((to - from) / END_BUCKETS).max(TimeDelta::microseconds(1));
    let mut buckets: Vec<EndsView> = (0..END_BUCKETS)
        .map(|index| EndsView {
            from: from + part * index,
            completed: 0,
            failed: 0,
            cancelled: 0,
            deadline_passed: 0,
        })
        .collect();
    for run in runs.iter().filter(|run| filter.takes(run, Facet::Rows)) {
        let (Some(ended_at), Some(outcome)) = (run.run.ended_at, run.run.end_outcome) else {
            continue;
        };
        let after = buckets.partition_point(|bucket| bucket.from <= ended_at);
        let Some(bucket) = after.checked_sub(1).and_then(|at| buckets.get_mut(at)) else {
            continue;
        };
        match outcome {
            RunEndKind::Completed => bucket.completed += 1,
            RunEndKind::Failed => bucket.failed += 1,
            RunEndKind::Cancelled => bucket.cancelled += 1,
            RunEndKind::DeadlinePassed => bucket.deadline_passed += 1,
        }
    }
    buckets
}

/// The order of two values in `direction`. A run with no value comes last in
/// both directions.
fn in_order<T: Ord>(a: Option<T>, b: Option<T>, direction: SortDirection) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => match direction {
            SortDirection::Asc => a.cmp(&b),
            SortDirection::Desc => b.cmp(&a),
        },
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn run_time(recent: &RecentTaskRun) -> Option<TimeDelta> {
    let end = recent.run.ended_at.unwrap_or(recent.as_of);
    recent.run.began_at.map(|began_at| end - began_at)
}

/// The order of two rows by `asked`; the newer run first when they are equal.
fn row_order(a: &RecentTaskRun, b: &RecentTaskRun, asked: RowsAsked) -> Ordering {
    let to = asked.direction;
    let (x, y) = (&a.run, &b.run);
    match asked.sort {
        SortKey::SentAt => in_order(Some(x.sent_at), Some(y.sent_at), to),
        SortKey::EndedAt => in_order(x.ended_at, y.ended_at, to),
        SortKey::Task => in_order(Some(&x.task_name), Some(&y.task_name), to),
        SortKey::Queue => in_order(x.queue.name(), y.queue.name(), to),
        SortKey::Worker => in_order(x.worker_id, y.worker_id, to),
        SortKey::Status => in_order(Some(RunStatus::of(a)), Some(RunStatus::of(b)), to),
        SortKey::Attempt => in_order(x.attempt, y.attempt, to),
        SortKey::Wait => in_order(
            x.claimed_at.map(|at| at - x.due_at),
            y.claimed_at.map(|at| at - y.due_at),
            to,
        ),
        SortKey::RunTime => in_order(run_time(a), run_time(b), to),
    }
    .then_with(|| y.task_run_id.cmp(&x.task_run_id))
}

/// The summary of `runs`, the newest first, which a read of at most `limit`
/// gave. Pure.
pub(crate) fn summary(
    runs: &[RecentTaskRun],
    limit: u32,
    filter: &RecentFilter,
    asked: RowsAsked,
) -> RecentSummaryView {
    let (window, ends) = match (runs.first(), runs.iter().map(|run| run.run.sent_at).min()) {
        (Some(newest), Some(oldest_sent_at)) => (
            WindowView::Newest {
                runs: runs.len(),
                full: u32::try_from(runs.len()).is_ok_and(|read| read >= limit),
                oldest_sent_at,
                as_of: newest.as_of,
            },
            ends(runs, filter, oldest_sent_at, newest.as_of),
        ),
        (None, _) | (_, None) => (WindowView::Empty, Vec::new()),
    };
    let mut rows: Vec<&RecentTaskRun> = runs
        .iter()
        .filter(|run| filter.takes(run, Facet::Rows))
        .collect();
    rows.sort_by(|a, b| row_order(a, b, asked));
    RecentSummaryView {
        window,
        statuses: statuses(runs, filter),
        errors: errors(runs, filter),
        tasks: groups(runs, filter, Facet::Task, |run| {
            Some(run.run.task_name.clone())
        }),
        queues: groups(runs, filter, Facet::Queue, |run| {
            run.run.queue.name().map(str::to_owned)
        }),
        workers: groups(runs, filter, Facet::Worker, |run| run.run.worker_id),
        ends,
        matching: rows.len(),
        entries: rows
            .into_iter()
            .skip(asked.offset)
            .take(asked.size)
            .map(|run| TaskEntryView::from(&run.run))
            .collect(),
    }
}

fn whole_number<T: std::str::FromStr>(
    query: &QueryValues,
    name: &str,
) -> Result<Option<T>, ApiError> {
    query
        .last(name)
        .map(|raw| {
            raw.parse()
                .map_err(|_| ApiError::invalid(format!("{name} must be a whole number: {raw:?}")))
        })
        .transpose()
}

fn filter_of(query: &QueryValues) -> Result<RecentFilter, ApiError> {
    let text = |name| query.last(name).map(str::to_owned);
    Ok(RecentFilter {
        task: text("task"),
        queue: text("queue"),
        worker: whole_number(query, "worker")?,
        error_code: text("error_code"),
        status: query
            .last("status")
            .map(|status| parse_enum("status", status))
            .transpose()?,
        retried_only: query.flag("retried")?,
    })
}

fn rows_of(query: &QueryValues) -> Result<RowsAsked, ApiError> {
    Ok(RowsAsked {
        sort: match query.last("sort") {
            None => SortKey::SentAt,
            Some(sort) => parse_enum("sort", sort)?,
        },
        direction: match query.last("dir") {
            None => SortDirection::Desc,
            Some(direction) => parse_enum("dir", direction)?,
        },
        size: query.page_size()?,
        offset: whole_number(query, "offset")?.unwrap_or(0),
    })
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/tasks/recent-summary", get(recent_summary))
}

async fn recent_summary(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<RecentSummaryView>, ApiError> {
    let query = QueryValues::parse(raw.as_deref());
    query.refuse_unknown(PARAMETERS)?;
    let (filter, asked) = (filter_of(&query)?, rows_of(&query)?);
    let pools = state.open().await?;
    let runs = read_recent_task_runs(pools.main(), StatementLog::Off, WINDOW_RUNS)
        .await
        .map_err(|error| ApiError::from_broker("recent task runs", &error))?;
    Ok(Json(summary(&runs, WINDOW_RUNS, &filter, asked)))
}
