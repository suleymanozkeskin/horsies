//! `GET /api/fleet`: what the whole cluster does now. The counts come from
//! the kept fleet reading that `/metrics` renders, so a page and a scraper
//! cause one read between them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use axum::extract::{RawQuery, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::app::WebState;
use super::common::{ApiError, QueryValues};
use super::due_history::DueHistoryView;
use super::fleet_route::KeptReading;
use super::routes::{queue_error, PausedQueueView};
use super::time_text::utc;
use crate::cluster_gauges::fleet::{
    CapUse, CapsRead, ClassKey, ClusterCap, DueWork, FleetReading, QueryOutcome, QueueTasksRead,
    WaitingCount, FLEET_COUNT_LIMIT,
};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_store::broker::class_coverage::{ExecutionClassCoverage, StreamCoverageState};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::queue_pauses::list_paused_queues;
use perennial_core_telemetry::telemetry::labels::{
    LiveTaskStatus, LiveWorkflowStatus, OpenWaitKind,
};

/// What one part of the reading gave. A part that fails fails alone; its cause
/// is in the log of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum PartView<T> {
    Read { value: T },
    Failed,
}

/// The unclaimed tasks or wake-ups of one class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WaitingView {
    pub queue: String,
    pub execution: ExecutionMode,
    pub count: u64,
    /// Whether more wait than `count`: the read stops there.
    pub capped: bool,
}

/// The age of the oldest entry of a class that a worker can claim now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct OldestView {
    pub queue: String,
    pub execution: ExecutionMode,
    pub age_ms: u64,
}

/// Where a live task run is that no worker can claim now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum HeldTaskState {
    /// It waits for its start time.
    NotClaimableYet,
    WaitsForLimitPlace,
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct HeldTasksView {
    pub queue: String,
    pub execution: ExecutionMode,
    pub state: HeldTaskState,
    pub count: u64,
}

/// The wake-ups of one class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WakeUpCountView {
    pub queue: String,
    pub execution: ExecutionMode,
    pub count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WakeUpsView {
    /// The due ones that no worker has claimed.
    pub waiting: Vec<WaitingView>,
    pub oldest: Vec<OldestView>,
    /// The claimed ones.
    pub held: Vec<WakeUpCountView>,
    pub waits_for_limit_place: Vec<WakeUpCountView>,
}

/// A cap on the claimed and running work, and how much of it is in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct CapView {
    pub limit: u64,
    pub in_use: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct QueueCapView {
    pub queue: String,
    pub cap: CapView,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CapsView {
    /// The queues with a cap.
    pub queues: Vec<QueueCapView>,
    /// `None`: the cluster has no cap.
    pub cluster: Option<CapView>,
}

/// What runs on the seats of one mode of a worker, from the moment of the queues.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct BusySeatsView {
    pub worker_id: i32,
    pub execution: ExecutionMode,
    /// The running attempts and turns.
    pub busy: u64,
}

/// The count of a state of the open workflow runs, or of a kind of open wait.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct NamedCountView {
    pub name: &'static str,
    pub count: u64,
}

/// Whether live workers serve a class that has waiting entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ServedClassView {
    pub queue: String,
    pub execution: ExecutionMode,
    pub coverage: StreamCoverageState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CoverageView {
    #[serde(serialize_with = "utc")]
    pub checked_at: DateTime<Utc>,
    pub live_workers: usize,
    pub classes: Vec<ServedClassView>,
}

/// The cluster now.
#[derive(Debug, Serialize)]
pub(crate) struct FleetView {
    /// The age of the kept reading. The pauses are read with each request.
    pub age_ms: u64,
    pub queues: Vec<String>,
    /// The tasks that a worker can claim now.
    pub waiting_tasks: PartView<Vec<WaitingView>>,
    /// The unclaimed tasks whose due time is ahead: a retry in its backoff, or a
    /// delayed start.
    pub later_tasks: PartView<Vec<WaitingView>>,
    pub held_tasks: PartView<Vec<HeldTasksView>>,
    pub oldest_tasks: PartView<Vec<OldestView>>,
    pub wake_ups: PartView<WakeUpsView>,
    pub caps: PartView<CapsView>,
    /// The workers with running work. A worker that runs nothing is absent.
    pub busy_seats: PartView<Vec<BusySeatsView>>,
    /// By `WorkflowRunState`; a state with no run is absent.
    pub open_workflow_runs: PartView<Vec<NamedCountView>>,
    /// By the kind of the step that waits.
    pub open_waits: PartView<Vec<NamedCountView>>,
    pub coverage: PartView<CoverageView>,
    pub paused_queues: Vec<PausedQueueView>,
    pub due_history: DueHistoryView,
}

fn part<T, V>(outcome: &QueryOutcome<T>, view: impl FnOnce(&T) -> V) -> PartView<V> {
    match outcome {
        QueryOutcome::Answered { value, took: _ } => PartView::Read { value: view(value) },
        QueryOutcome::Failed { cause: _, took: _ } => PartView::Failed,
    }
}

/// Whole milliseconds. A length that passes the number is its largest value.
fn whole_ms(length: Duration) -> u64 {
    u64::try_from(length.as_millis()).unwrap_or(u64::MAX)
}

fn waiting_views<'a>(
    counts: impl Iterator<Item = (&'a ClassKey, WaitingCount)>,
) -> Vec<WaitingView> {
    counts
        .map(|(class, count)| {
            let (count, capped) = match count {
                WaitingCount::Exactly(count) => (count, false),
                WaitingCount::PastLimit => (FLEET_COUNT_LIMIT.unsigned_abs(), true),
            };
            WaitingView {
                queue: class.queue.clone(),
                execution: class.execution,
                count,
                capped,
            }
        })
        .collect()
}

fn due_views(due: &[(ClassKey, DueWork)]) -> Vec<WaitingView> {
    waiting_views(due.iter().map(|(class, work)| (class, work.count())))
}

/// The oldest entry of each class that has due work.
fn oldest_views(due: &[(ClassKey, DueWork)]) -> Vec<OldestView> {
    due.iter()
        .filter_map(|(class, work)| {
            work.oldest().map(|age| OldestView {
                queue: class.queue.clone(),
                execution: class.execution,
                age_ms: whole_ms(age),
            })
        })
        .collect()
}

const fn held_state(status: LiveTaskStatus) -> HeldTaskState {
    match status {
        LiveTaskStatus::Waiting => HeldTaskState::NotClaimableYet,
        LiveTaskStatus::WaitsForWorkflowRun => HeldTaskState::WaitsForWorkflowRun,
        LiveTaskStatus::Claimed => HeldTaskState::Claimed,
        LiveTaskStatus::Running => HeldTaskState::Running,
        LiveTaskStatus::Cancelling => HeldTaskState::Cancelling,
    }
}

/// The live entries that no worker can claim now. The reading counts the ones
/// that wait for a limit place with the waiting ones; here each has its own state.
fn held_views(tasks: &QueueTasksRead) -> Vec<HeldTasksView> {
    let view = |class: &ClassKey, state: HeldTaskState, count: u64| HeldTasksView {
        queue: class.queue.clone(),
        execution: class.execution,
        state,
        count,
    };
    let in_line = |class: &ClassKey| {
        let line = tasks.limit_lines.iter().find(|(of, _)| of == class);
        line.map_or(0, |(_, count)| *count)
    };
    let others = tasks.other.iter().map(|(class, status, count)| {
        let left = match status {
            LiveTaskStatus::Waiting => count.saturating_sub(in_line(class)),
            LiveTaskStatus::WaitsForWorkflowRun
            | LiveTaskStatus::Claimed
            | LiveTaskStatus::Running
            | LiveTaskStatus::Cancelling => *count,
        };
        view(class, held_state(*status), left)
    });
    let lines = tasks
        .limit_lines
        .iter()
        .map(|(class, count)| view(class, HeldTaskState::WaitsForLimitPlace, *count));
    others.chain(lines).filter(|held| held.count > 0).collect()
}

fn wake_up_counts(counts: &[(ClassKey, u64)]) -> Vec<WakeUpCountView> {
    counts
        .iter()
        .map(|(class, count)| WakeUpCountView {
            queue: class.queue.clone(),
            execution: class.execution,
            count: *count,
        })
        .collect()
}

fn caps_view(caps: &CapsRead) -> CapsView {
    let view = |cap: &CapUse| CapView {
        limit: cap.limit,
        in_use: cap.in_use,
    };
    CapsView {
        queues: caps
            .queues
            .iter()
            .map(|(queue, cap)| QueueCapView {
                queue: queue.clone(),
                cap: view(cap),
            })
            .collect(),
        cluster: match &caps.cluster {
            ClusterCap::NoCap => None,
            ClusterCap::Capped(cap) => Some(view(cap)),
        },
    }
}

/// The attempts and the turns on the seats of each worker. It fails when one of
/// the two reads failed: a part of the busy seats is no count of them.
fn busy_seats(reading: &FleetReading) -> PartView<Vec<BusySeatsView>> {
    let (QueryOutcome::Answered { value: tasks, .. }, QueryOutcome::Answered { value: turns, .. }) =
        (&reading.queue_tasks, &reading.wake_up_backlog)
    else {
        return PartView::Failed;
    };
    let mut busy: Vec<BusySeatsView> = Vec::new();
    for work in tasks.seated.iter().chain(&turns.seated) {
        let same = |view: &&mut BusySeatsView| {
            view.worker_id == work.worker_id && view.execution == work.execution
        };
        match busy.iter_mut().find(same) {
            Some(view) => view.busy += work.count,
            None => busy.push(BusySeatsView {
                worker_id: work.worker_id,
                execution: work.execution,
                busy: work.count,
            }),
        }
    }
    PartView::Read { value: busy }
}

fn named<T: Copy>(counts: &[(T, u64)], name: fn(T) -> &'static str) -> Vec<NamedCountView> {
    counts
        .iter()
        .map(|(value, count)| NamedCountView {
            name: name(*value),
            count: *count,
        })
        .collect()
}

impl From<&ExecutionClassCoverage> for CoverageView {
    fn from(read: &ExecutionClassCoverage) -> Self {
        Self {
            checked_at: read.checked_at,
            live_workers: read.live_workers,
            classes: read
                .streams
                .iter()
                .map(|stream| ServedClassView {
                    queue: stream.queue.clone(),
                    execution: stream.execution,
                    coverage: stream.coverage,
                })
                .collect(),
        }
    }
}

impl FleetView {
    fn of(
        kept: &KeptReading,
        coverage: PartView<CoverageView>,
        paused_queues: Vec<PausedQueueView>,
        due_history: DueHistoryView,
    ) -> Self {
        let reading = &kept.reading;
        Self {
            age_ms: whole_ms(kept.read_at.elapsed()),
            queues: reading.queue_names.clone(),
            waiting_tasks: part(&reading.queue_tasks, |tasks| due_views(&tasks.due)),
            later_tasks: part(&reading.queue_tasks, |tasks| {
                waiting_views(tasks.later.iter().map(|(class, count)| (class, *count)))
            }),
            held_tasks: part(&reading.queue_tasks, held_views),
            oldest_tasks: part(&reading.queue_tasks, |tasks| oldest_views(&tasks.due)),
            wake_ups: part(&reading.wake_up_backlog, |backlog| WakeUpsView {
                waiting: due_views(&backlog.due),
                oldest: oldest_views(&backlog.due),
                held: wake_up_counts(&backlog.held),
                waits_for_limit_place: wake_up_counts(&backlog.limit_lines),
            }),
            caps: part(&reading.queue_tasks, |tasks| caps_view(&tasks.caps)),
            busy_seats: busy_seats(reading),
            open_workflow_runs: part(&reading.workflows, |counts| {
                named(counts, LiveWorkflowStatus::as_str)
            }),
            open_waits: part(&reading.open_waits, |counts| {
                named(counts, OpenWaitKind::as_str)
            }),
            coverage,
            paused_queues,
            due_history,
        }
    }
}

pub(super) fn router() -> Router<WebState> {
    Router::new().route("/fleet", get(fleet_now))
}

async fn fleet_now(
    State(state): State<WebState>,
    RawQuery(raw): RawQuery,
) -> Result<Json<FleetView>, ApiError> {
    QueryValues::parse(raw.as_deref()).refuse_unknown(&[])?;
    let pools = state.open().await?;
    let pool = pools.main();
    let kept = state.fleet.reading(pool).await;
    let coverage = match state.fleet.coverage(pool).await {
        Some(read) => PartView::Read {
            value: CoverageView::from(read.as_ref()),
        },
        None => PartView::Failed,
    };
    let paused = list_paused_queues(pool, StatementLog::Off)
        .await
        .map_err(|error| queue_error(&error))?;
    let paused = paused.iter().map(PausedQueueView::from).collect();
    let due_history = state.due_history.view(Instant::now());
    Ok(Json(FleetView::of(&kept, coverage, paused, due_history)))
}
