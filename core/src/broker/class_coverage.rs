//! Execution classes across the fleet.
//!
//! A pending stream is the waiting (`state = 1`) rows of one queue and one
//! execution mode in `horsies_attempt_queue`. A live worker serves a stream
//! when the queue is in its `horsies_worker_states.queue_ids` and one of its
//! seat budgets serves that execution mode. A worker is live while
//! `horsies_workers.dead_at IS NULL` and its latest state snapshot is at most
//! [`crate::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS`] old.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::core::task::Execution;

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
}
