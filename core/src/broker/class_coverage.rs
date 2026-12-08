//! Execution classes across the fleet and partition-range coverage across
//! retention classes.
//!
//! A pending stream is the waiting (`state = 1`) rows of one queue and one
//! execution mode in `horsies_attempt_queue`. A live worker serves a stream
//! when the queue is in its `horsies_worker_states.queue_ids` and one of its
//! seat budgets serves that execution mode. A worker is live while
//! `horsies_workers.dead_at IS NULL` and its latest state snapshot is at most
//! [`WORKER_STATE_LIVE_WINDOW_SECONDS`] old.
//!
//! Partition-range coverage summarizes `horsies_partition_ranges` joined with
//! `horsies_retention_classes` so workers and operators can verify open,
//! closed, detaching, dropped, and pinned ranges per retention class.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde::{Serialize, Serializer};
use uuid::Uuid;

use crate::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS;
use crate::core::task::Execution;

fn serialize_utc<S: Serializer>(dt: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&dt.to_rfc3339_opts(SecondsFormat::Micros, true))
}

fn serialize_seconds<S: Serializer>(delta: &TimeDelta, serializer: S) -> Result<S::Ok, S::Error> {
    let micros = delta.num_microseconds().unwrap_or(0);
    serializer.serialize_f64((micros as f64) / 1_000_000.0)
}

/// One execution-class seat budget reported by a live worker snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionClassBudget {
    pub budget: Execution,
    pub capacity: u64,
    pub serves: Vec<Execution>,
}

impl ExecutionClassBudget {
    pub fn serves(&self, execution: Execution) -> bool {
        self.serves.contains(&execution)
    }
}

/// The ordered execution-class budgets of one live worker.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionClassBudgets {
    budgets: Vec<ExecutionClassBudget>,
}

impl ExecutionClassBudgets {
    /// Builds typed budgets directly from explicit [`ExecutionClassBudget`] items.
    pub fn new(mut budgets: Vec<ExecutionClassBudget>) -> Self {
        budgets.sort_by_key(|b| b.budget);
        Self { budgets }
    }

    /// Derives execution-class budgets from the typed seat columns of
    /// `horsies_worker_states`.
    ///
    /// Each mode with `declared > 0` gets a budget. If `seats_down` equals or
    /// exceeds total declared seats, every declared budget has `capacity = 0`
    /// (`NoCapacity`); otherwise `seats_down` is subtracted proportionally
    /// starting from isolated seats up to each declared mode's seat count.
    pub fn from_seat_counts(
        seats_isolated: u64,
        seats_shared_async: u64,
        seats_shared_thread: u64,
        seats_down: u64,
    ) -> Self {
        let total = seats_isolated
            .saturating_add(seats_shared_async)
            .saturating_add(seats_shared_thread);
        let all_down = total > 0 && seats_down >= total;
        let mut remaining_down = seats_down;
        let mut budgets = Vec::new();

        let take_cap = |declared: u64, rem_down: &mut u64| -> u64 {
            if all_down {
                return 0;
            }
            let down_here = (*rem_down).min(declared);
            *rem_down = rem_down.saturating_sub(down_here);
            declared.saturating_sub(down_here)
        };

        if seats_isolated > 0 {
            let cap = take_cap(seats_isolated, &mut remaining_down);
            budgets.push(ExecutionClassBudget {
                budget: Execution::Isolated,
                capacity: cap,
                serves: vec![Execution::Isolated],
            });
        }
        if seats_shared_async > 0 {
            let cap = take_cap(seats_shared_async, &mut remaining_down);
            budgets.push(ExecutionClassBudget {
                budget: Execution::SharedAsync,
                capacity: cap,
                serves: vec![Execution::SharedAsync],
            });
        }
        if seats_shared_thread > 0 {
            let cap = take_cap(seats_shared_thread, &mut remaining_down);
            budgets.push(ExecutionClassBudget {
                budget: Execution::SharedThread,
                capacity: cap,
                serves: vec![Execution::SharedThread],
            });
        }

        Self { budgets }
    }

    /// Returns the budget serving `execution`, if any.
    pub fn serving(&self, execution: Execution) -> Option<&ExecutionClassBudget> {
        self.budgets.iter().find(|b| b.serves(execution))
    }

    pub fn as_slice(&self) -> &[ExecutionClassBudget] {
        &self.budgets
    }
}

/// Whether live workers serve a pending stream.
///
/// JSON: tagged by `kind`: `served`, `no_capacity`, or `unserved`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StreamCoverageState {
    Served { workers: usize, capacity: u64 },
    NoCapacity { workers: usize },
    Unserved,
}

/// The coverage of one pending stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamCoverage {
    pub queue: String,
    pub execution: Execution,
    pub coverage: StreamCoverageState,
}

/// Fleet coverage check of every pending `(queue, execution)` stream at `checked_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionClassCoverage {
    pub checked_at: DateTime<Utc>,
    pub live_workers: usize,
    pub streams: Vec<StreamCoverage>,
}

/// How long the waiting rows of a pending stream have waited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StreamWait {
    Due {
        #[serde(serialize_with = "serialize_utc")]
        oldest_due_at: DateTime<Utc>,
        #[serde(rename = "wait_seconds", serialize_with = "serialize_seconds")]
        #[cfg_attr(test, schemars(with = "f64"))]
        wait: TimeDelta,
    },
    NoneDue {
        #[serde(serialize_with = "serialize_utc")]
        next_due_at: DateTime<Utc>,
    },
}

/// One pending stream: whether live workers serve it and how long its rows wait.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct PendingStream {
    pub queue: String,
    pub execution: Execution,
    pub coverage: StreamCoverageState,
    pub wait: StreamWait,
}

/// One seat budget of a live worker alongside its in-flight attempt count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct BudgetLoad {
    pub budget: Execution,
    pub capacity: u64,
    pub serves: Vec<Execution>,
    pub in_flight: u64,
}

impl BudgetLoad {
    pub fn free(&self) -> u64 {
        self.capacity.saturating_sub(self.in_flight)
    }
}

/// The seat budgets of one live worker, in [`Execution`] order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct WorkerExecutionClassLoad {
    pub worker_id: String,
    #[serde(serialize_with = "serialize_utc")]
    pub snapshot_at: DateTime<Utc>,
    pub budgets: Vec<BudgetLoad>,
}

/// Pending streams and seat budget load across every live worker at `checked_at`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
pub struct ExecutionClassReport {
    #[serde(serialize_with = "serialize_utc")]
    pub checked_at: DateTime<Utc>,
    #[serde(rename = "live_window_seconds", serialize_with = "serialize_seconds")]
    #[cfg_attr(test, schemars(with = "f64"))]
    pub live_window: TimeDelta,
    pub streams: Vec<PendingStream>,
    pub workers: Vec<WorkerExecutionClassLoad>,
}

/// How old the latest snapshot of a live worker may be.
pub(crate) const LIVE_WINDOW: TimeDelta =
    TimeDelta::seconds(WORKER_STATE_LIVE_WINDOW_SECONDS as i64);

/// Stored data that the class reads cannot decide on, or a read bound reached.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct ClassReadRefused {
    pub reason: String,
}

pub(crate) fn refused(reason: impl Into<String>) -> ClassReadRefused {
    ClassReadRefused {
        reason: reason.into(),
    }
}

/// A live worker with its served queue names and typed seat budgets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LiveWorker {
    pub(crate) worker_id: String,
    pub(crate) snapshot_at: DateTime<Utc>,
    pub(crate) queues: BTreeSet<String>,
    pub(crate) budgets: ExecutionClassBudgets,
}

/// Earliest `due_at` of waiting rows in one `(queue, execution, priority)` group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamHead {
    pub(crate) queue_name: String,
    pub(crate) execution: Execution,
    pub(crate) due_at: DateTime<Utc>,
}

/// Builds a [`LiveWorker`] from typed `horsies_worker_states` columns.
pub(crate) fn live_worker_from_seats(
    worker_id: String,
    snapshot_at: DateTime<Utc>,
    queues: Vec<String>,
    seats_isolated: u64,
    seats_shared_async: u64,
    seats_shared_thread: u64,
    seats_down: u64,
) -> LiveWorker {
    LiveWorker {
        worker_id,
        snapshot_at,
        queues: queues.into_iter().collect(),
        budgets: ExecutionClassBudgets::from_seat_counts(
            seats_isolated,
            seats_shared_async,
            seats_shared_thread,
            seats_down,
        ),
    }
}

/// Computes whether live `workers` serve `(queue_name, execution)`.
pub(crate) fn stream_coverage(
    queue_name: &str,
    execution: Execution,
    workers: &[LiveWorker],
) -> Result<StreamCoverageState, ClassReadRefused> {
    let serving: Vec<&ExecutionClassBudget> = workers
        .iter()
        .filter(|worker| worker.queues.contains(queue_name))
        .filter_map(|worker| worker.budgets.serving(execution))
        .collect();
    if serving.is_empty() {
        return Ok(StreamCoverageState::Unserved);
    }
    let capacity = serving
        .iter()
        .try_fold(0_u64, |sum, budget| sum.checked_add(budget.capacity))
        .ok_or_else(|| {
            refused(format!(
                "the capacity that serves queue '{queue_name}', class {} does not fit in 64 bits",
                execution.as_str()
            ))
        })?;
    match capacity {
        0 => Ok(StreamCoverageState::NoCapacity {
            workers: serving.len(),
        }),
        _ => Ok(StreamCoverageState::Served {
            workers: serving.len(),
            capacity,
        }),
    }
}

/// Computes stream wait from the earliest `due_at` per priority group.
pub(crate) fn stream_wait(
    heads: &[DateTime<Utc>],
    checked_at: DateTime<Utc>,
) -> Result<StreamWait, ClassReadRefused> {
    if heads.is_empty() {
        return Err(refused("a pending stream must have at least one head"));
    }
    match heads
        .iter()
        .copied()
        .filter(|head| *head <= checked_at)
        .min()
    {
        Some(oldest) => Ok(StreamWait::Due {
            oldest_due_at: oldest,
            wait: checked_at - oldest,
        }),
        None => {
            let next_due_at = heads
                .iter()
                .copied()
                .min()
                .ok_or_else(|| refused("a pending stream must have at least one head"))?;
            Ok(StreamWait::NoneDue { next_due_at })
        }
    }
}

/// Coverage of each pending `(queue, execution)` stream by `workers`.
pub(crate) fn class_coverage(
    checked_at: DateTime<Utc>,
    workers: &[LiveWorker],
    mut streams: Vec<(String, Execution)>,
) -> Result<ExecutionClassCoverage, ClassReadRefused> {
    streams.sort();
    streams.dedup();
    let streams = streams
        .into_iter()
        .map(|(queue, execution)| {
            let coverage = stream_coverage(&queue, execution, workers)?;
            Ok(StreamCoverage {
                queue,
                execution,
                coverage,
            })
        })
        .collect::<Result<Vec<_>, ClassReadRefused>>()?;
    Ok(ExecutionClassCoverage {
        checked_at,
        live_workers: workers.len(),
        streams,
    })
}

/// Pending streams from their heads and seat budget load of each live worker.
pub(crate) fn class_report(
    checked_at: DateTime<Utc>,
    workers: &[LiveWorker],
    heads: Vec<StreamHead>,
    in_flight: &BTreeMap<(String, Execution), u64>,
) -> Result<ExecutionClassReport, ClassReadRefused> {
    let mut grouped: BTreeMap<(String, Execution), Vec<DateTime<Utc>>> = BTreeMap::new();
    for head in heads {
        grouped
            .entry((head.queue_name, head.execution))
            .or_default()
            .push(head.due_at);
    }
    let streams = grouped
        .into_iter()
        .map(|((queue, execution), stream_heads)| {
            let coverage = stream_coverage(&queue, execution, workers)?;
            let wait = stream_wait(&stream_heads, checked_at)?;
            Ok(PendingStream {
                wait,
                coverage,
                queue,
                execution,
            })
        })
        .collect::<Result<Vec<_>, ClassReadRefused>>()?;

    let mut ordered: Vec<&LiveWorker> = workers.iter().collect();
    ordered.sort_by(|left, right| left.worker_id.cmp(&right.worker_id));
    let loads = ordered
        .into_iter()
        .map(|worker| {
            let held: BTreeMap<Execution, u64> = in_flight
                .iter()
                .filter(|((worker_id, _), _)| *worker_id == worker.worker_id)
                .map(|((_, execution), count)| (*execution, *count))
                .collect();
            Ok(WorkerExecutionClassLoad {
                worker_id: worker.worker_id.clone(),
                snapshot_at: worker.snapshot_at,
                budgets: budget_loads(worker, &held)?,
            })
        })
        .collect::<Result<Vec<_>, ClassReadRefused>>()?;

    Ok(ExecutionClassReport {
        checked_at,
        live_window: LIVE_WINDOW,
        streams,
        workers: loads,
    })
}

/// Per-budget in-flight load for one live worker.
pub(crate) fn budget_loads(
    worker: &LiveWorker,
    held: &BTreeMap<Execution, u64>,
) -> Result<Vec<BudgetLoad>, ClassReadRefused> {
    let unserved = held
        .iter()
        .find(|(execution, count)| **count > 0 && worker.budgets.serving(**execution).is_none());
    if let Some((execution, count)) = unserved {
        return Err(refused(format!(
            "worker {} holds {count} {} row(s), and no budget of its snapshot serves that class",
            worker.worker_id,
            execution.as_str()
        )));
    }
    Ok(worker
        .budgets
        .as_slice()
        .iter()
        .map(|budget| BudgetLoad {
            budget: budget.budget,
            capacity: budget.capacity,
            serves: budget.serves.clone(),
            in_flight: budget
                .serves
                .iter()
                .map(|member| held.get(member).copied().unwrap_or(0))
                .sum(),
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Partition-range coverage (`horsies_partition_ranges`)
// ---------------------------------------------------------------------------

/// Lifecycle state of one row in `horsies_partition_ranges`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionRangeState {
    Open,
    Closed,
    Detaching,
    Dropped,
    Pinned,
}

impl PartitionRangeState {
    pub fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Open),
            2 => Some(Self::Closed),
            3 => Some(Self::Detaching),
            4 => Some(Self::Dropped),
            5 => Some(Self::Pinned),
            _ => None,
        }
    }
}

/// One range entry from `horsies_partition_ranges`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionRangeEntry {
    pub range_id: i32,
    pub lower_id: Uuid,
    pub upper_id: Uuid,
    pub state: PartitionRangeState,
    pub closed_at: Option<DateTime<Utc>>,
    pub purged_at: Option<DateTime<Utc>>,
    pub dropped_at: Option<DateTime<Utc>>,
}

/// Partition-range coverage summary for one retention class.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RetentionClassRangeCoverage {
    pub retention_class_id: i16,
    pub family: i16,
    pub kind: i16,
    pub period_days: Option<i16>,
    pub leaf_days: Option<i16>,
    pub open_ranges: usize,
    pub closed_ranges: usize,
    pub detaching_ranges: usize,
    pub dropped_ranges: usize,
    pub pinned_ranges: usize,
    pub ranges: Vec<PartitionRangeEntry>,
}

/// Cluster-wide partition-range coverage across all registered retention classes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionRangeCoverage {
    #[serde(serialize_with = "serialize_utc")]
    pub checked_at: DateTime<Utc>,
    pub classes: Vec<RetentionClassRangeCoverage>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 10, 12, 0, 0).unwrap()
    }

    #[test]
    fn seat_budgets_reflect_declared_modes_and_down_seats() {
        let healthy = ExecutionClassBudgets::from_seat_counts(2, 4, 0, 0);
        assert_eq!(healthy.serving(Execution::Isolated).unwrap().capacity, 2);
        assert_eq!(healthy.serving(Execution::SharedAsync).unwrap().capacity, 4);
        assert!(healthy.serving(Execution::SharedThread).is_none());

        let all_down = ExecutionClassBudgets::from_seat_counts(2, 4, 0, 6);
        assert_eq!(all_down.serving(Execution::Isolated).unwrap().capacity, 0);
        assert_eq!(
            all_down.serving(Execution::SharedAsync).unwrap().capacity,
            0
        );
    }

    #[test]
    fn stream_coverage_distinguishes_served_no_capacity_and_unserved() {
        let w1 = live_worker_from_seats("1".to_owned(), at(), vec!["q1".to_owned()], 2, 0, 0, 0);
        let w2 = live_worker_from_seats("2".to_owned(), at(), vec!["q2".to_owned()], 0, 4, 0, 4);

        assert_eq!(
            stream_coverage("q1", Execution::Isolated, &[w1.clone(), w2.clone()]).unwrap(),
            StreamCoverageState::Served {
                workers: 1,
                capacity: 2,
            }
        );
        assert_eq!(
            stream_coverage("q2", Execution::SharedAsync, &[w1.clone(), w2.clone()]).unwrap(),
            StreamCoverageState::NoCapacity { workers: 1 }
        );
        assert_eq!(
            stream_coverage("q1", Execution::SharedThread, &[w1, w2]).unwrap(),
            StreamCoverageState::Unserved
        );
    }

    #[test]
    fn stream_wait_computes_due_and_none_due() {
        let now = at();
        let due = stream_wait(
            &[now - TimeDelta::seconds(30), now + TimeDelta::seconds(10)],
            now,
        )
        .unwrap();
        assert_eq!(
            due,
            StreamWait::Due {
                oldest_due_at: now - TimeDelta::seconds(30),
                wait: TimeDelta::seconds(30),
            }
        );

        let none_due = stream_wait(
            &[now + TimeDelta::seconds(15), now + TimeDelta::seconds(60)],
            now,
        )
        .unwrap();
        assert_eq!(
            none_due,
            StreamWait::NoneDue {
                next_due_at: now + TimeDelta::seconds(15),
            }
        );
    }

    #[test]
    fn class_report_and_budget_loads_aggregate_in_flight() {
        let now = at();
        let w1 =
            live_worker_from_seats("1".to_owned(), now, vec!["default".to_owned()], 3, 2, 0, 0);
        let mut in_flight = BTreeMap::new();
        in_flight.insert(("1".to_owned(), Execution::Isolated), 2);
        in_flight.insert(("1".to_owned(), Execution::SharedAsync), 1);

        let report = class_report(
            now,
            &[w1],
            vec![StreamHead {
                queue_name: "default".to_owned(),
                execution: Execution::Isolated,
                due_at: now - TimeDelta::seconds(5),
            }],
            &in_flight,
        )
        .unwrap();

        assert_eq!(report.streams.len(), 1);
        assert_eq!(report.workers.len(), 1);
        assert_eq!(report.workers[0].budgets[0].free(), 1);
        assert_eq!(report.workers[0].budgets[1].free(), 1);
    }
}
