//! Execution classes across the fleet.
//!
//! A pending stream is the due waiting (`state = 1`) rows of one queue and one
//! execution mode in `horsies_attempt_queue` and `horsies_wake_up_queue`: the
//! attempts, and the wake-ups of workflow runs. A row that is not due (a delayed
//! send, a retry that waits, a run that sleeps) needs no worker yet.
//!
//! A live worker serves a stream when the queue is in its
//! `horsies_worker_states.queue_ids` and one of its seat budgets serves that
//! execution mode ([`ClaimPlan`]). A worker is live while
//! `horsies_workers.dead_at IS NULL AND stopped_at IS NULL` and its latest state
//! snapshot is at most
//! [`crate::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS`] old. A live worker
//! with a drain request claims nothing more, so it serves no stream.
//!
//! The live check and the gauge `horsies.fleet.unserved_classes` both answer
//! with [`stream_coverage`].

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::broker::contract_breach::ContractBreach;
use crate::core::task::ExecutionMode;
use crate::worker::executor::slots::route::ClaimPlan;

/// One execution-class seat budget reported by a live worker snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionClassBudget {
    pub budget: ExecutionMode,
    pub capacity: u64,
    pub serves: Vec<ExecutionMode>,
}

impl ExecutionClassBudget {
    pub fn serves(&self, execution: ExecutionMode) -> bool {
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

    /// Derives execution-class budgets from the seats of one snapshot in
    /// `horsies_worker_states`: the declared seats of each mode, the seats
    /// `seats_down` of all modes that are out of service, and the modes
    /// `serving_modes` with a child process that serves.
    ///
    /// Each mode with declared seats gets a budget, which serves the modes
    /// that the claim plan of the worker gives it: an isolated child also runs
    /// the work of a shared mode that the worker has no seats for. When every
    /// declared seat is down, every budget has `capacity = 0` (`NoCapacity`).
    /// The snapshot does not say of which mode the seats are that are down:
    /// they are taken from the modes with no serving child process first, and a
    /// mode with one keeps a seat at the least. Pure.
    pub fn from_seat_counts(
        seats_isolated: u64,
        seats_shared_async: u64,
        seats_shared_thread: u64,
        seats_down: u64,
        serving_modes: &[ExecutionMode],
    ) -> Self {
        let plan = ClaimPlan::for_children(
            usize::from(seats_isolated > 0),
            usize::from(seats_shared_async > 0),
            usize::from(seats_shared_thread > 0),
        );
        let mut budgets: Vec<ExecutionClassBudget> = [
            (ExecutionMode::Isolated, seats_isolated),
            (ExecutionMode::SharedAsync, seats_shared_async),
            (ExecutionMode::SharedThread, seats_shared_thread),
        ]
        .into_iter()
        .filter(|(_, declared)| *declared > 0)
        .map(|(mode, declared)| ExecutionClassBudget {
            budget: mode,
            capacity: declared,
            serves: plan.served_by(mode),
        })
        .collect();
        let total = budgets
            .iter()
            .fold(0_u64, |sum, budget| sum.saturating_add(budget.capacity));
        let mut down = seats_down;
        for has_serving_child in [false, true] {
            // A mode with a serving child process has a seat in service,
            // unless the snapshot has every seat down.
            let kept = u64::from(has_serving_child && seats_down < total);
            for budget in &mut budgets {
                if serving_modes.contains(&budget.budget) == has_serving_child {
                    let taken = down.min(budget.capacity.saturating_sub(kept));
                    budget.capacity -= taken;
                    down -= taken;
                }
            }
        }
        Self { budgets }
    }

    /// Returns the budget serving `execution`, if any.
    pub fn serving(&self, execution: ExecutionMode) -> Option<&ExecutionClassBudget> {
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
    pub execution: ExecutionMode,
    pub coverage: StreamCoverageState,
}

/// Fleet coverage check of every pending `(queue, execution)` stream at `checked_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionClassCoverage {
    pub checked_at: DateTime<Utc>,
    pub live_workers: usize,
    pub streams: Vec<StreamCoverage>,
}

/// A live worker with no drain request: its served queue names and typed seat
/// budgets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LiveWorker {
    pub(crate) worker_id: String,
    pub(crate) snapshot_at: DateTime<Utc>,
    pub(crate) queues: BTreeSet<String>,
    pub(crate) budgets: ExecutionClassBudgets,
}

/// Computes whether live `workers` serve `(queue_name, execution)`. Pure.
///
/// Errors: the sum of their seats does not fit 64 bits.
pub(crate) fn stream_coverage(
    queue_name: &str,
    execution: ExecutionMode,
    workers: &[LiveWorker],
) -> Result<StreamCoverageState, ContractBreach> {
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
            ContractBreach::impossible(
                format!(
                    "the capacity that serves queue '{queue_name}', class {}",
                    execution.as_str()
                ),
                "it does not fit 64 bits",
            )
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

/// Coverage of each pending `(queue, execution)` stream by `workers`. Pure.
///
/// Errors: as [`stream_coverage`].
pub(crate) fn class_coverage(
    checked_at: DateTime<Utc>,
    workers: &[LiveWorker],
    mut streams: Vec<(String, ExecutionMode)>,
) -> Result<ExecutionClassCoverage, ContractBreach> {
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
        .collect::<Result<Vec<_>, ContractBreach>>()?;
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

    /// A live worker with the declared `seats` of the three modes, `down` of
    /// them out of service, and no child process in its snapshot.
    fn worker(id: &str, queues: &[&str], seats: [u64; 3], down: u64) -> LiveWorker {
        let [isolated, shared_async, shared_thread] = seats;
        LiveWorker {
            worker_id: id.to_owned(),
            snapshot_at: at(),
            queues: queues.iter().map(|queue| (*queue).to_owned()).collect(),
            budgets: ExecutionClassBudgets::from_seat_counts(
                isolated,
                shared_async,
                shared_thread,
                down,
                &[],
            ),
        }
    }

    /// The seats out of service are of the mode with no serving child: a
    /// worker of one isolated child that serves, with its shared async child
    /// of 8 seats down, serves isolated tasks and has no capacity for shared
    /// ones. A mode with a serving child keeps a seat, whatever mode the
    /// seats out of service are of.
    #[test]
    fn the_seats_out_of_service_are_taken_from_the_modes_with_no_serving_child_first() {
        let capacity_of = |budgets: &ExecutionClassBudgets, mode| {
            budgets.serving(mode).expect("a declared mode").capacity
        };
        let (isolated, shared_async) = (ExecutionMode::Isolated, ExecutionMode::SharedAsync);

        let shared_down = ExecutionClassBudgets::from_seat_counts(1, 8, 0, 8, &[isolated]);
        assert_eq!(capacity_of(&shared_down, isolated), 1);
        assert_eq!(capacity_of(&shared_down, shared_async), 0);

        let one_of_two =
            ExecutionClassBudgets::from_seat_counts(1, 16, 0, 8, &[isolated, shared_async]);
        assert_eq!(capacity_of(&one_of_two, isolated), 1);
        assert_eq!(capacity_of(&one_of_two, shared_async), 8);
    }

    #[test]
    fn seat_budgets_reflect_declared_modes_and_down_seats() {
        let healthy = ExecutionClassBudgets::from_seat_counts(2, 4, 0, 0, &[]);
        assert_eq!(
            healthy.serving(ExecutionMode::Isolated).unwrap().capacity,
            2
        );
        assert_eq!(
            healthy
                .serving(ExecutionMode::SharedAsync)
                .unwrap()
                .capacity,
            4
        );
        let of_blocking_tasks = healthy.serving(ExecutionMode::SharedThread).unwrap();
        assert_eq!(of_blocking_tasks.budget, ExecutionMode::Isolated);
        let shared_only = ExecutionClassBudgets::from_seat_counts(0, 4, 0, 0, &[]);
        assert!(shared_only.serving(ExecutionMode::SharedThread).is_none());

        let all_down = ExecutionClassBudgets::from_seat_counts(2, 4, 0, 6, &[]);
        assert_eq!(
            all_down.serving(ExecutionMode::Isolated).unwrap().capacity,
            0
        );
        assert_eq!(
            all_down
                .serving(ExecutionMode::SharedAsync)
                .unwrap()
                .capacity,
            0
        );
    }

    #[test]
    fn stream_coverage_distinguishes_served_no_capacity_and_unserved() {
        let w1 = worker("1", &["q1"], [2, 0, 0], 0);
        let w2 = worker("2", &["q2"], [0, 4, 0], 4);

        assert_eq!(
            stream_coverage("q1", ExecutionMode::Isolated, &[w1.clone(), w2.clone()]).unwrap(),
            StreamCoverageState::Served {
                workers: 1,
                capacity: 2,
            }
        );
        assert_eq!(
            stream_coverage("q2", ExecutionMode::SharedAsync, &[w1.clone(), w2.clone()]).unwrap(),
            StreamCoverageState::NoCapacity { workers: 1 }
        );
        assert_eq!(
            stream_coverage("q2", ExecutionMode::Isolated, &[w1, w2]).unwrap(),
            StreamCoverageState::Unserved
        );
    }

    /// A worker with isolated children runs the work of each shared mode that it
    /// has no seats for, alone in its children. A worker with shared children
    /// only runs no isolated work.
    #[test]
    fn isolated_seats_serve_the_shared_modes_that_the_worker_has_no_seats_for() {
        let two_seats = StreamCoverageState::Served {
            workers: 1,
            capacity: 2,
        };
        let coverage_of = |worker: &LiveWorker| {
            ExecutionMode::ALL.map(|mode| {
                stream_coverage("q1", mode, std::slice::from_ref(worker)).expect("a small count")
            })
        };
        let isolated_only = worker("1", &["q1"], [2, 0, 0], 0);
        let shared_only = worker("2", &["q1"], [0, 2, 0], 0);

        assert_eq!(coverage_of(&isolated_only), [two_seats; 3]);
        assert_eq!(
            coverage_of(&shared_only),
            [
                StreamCoverageState::Unserved,
                two_seats,
                StreamCoverageState::Unserved
            ]
        );
    }

    #[test]
    fn served_sums_the_capacity_of_each_serving_worker() {
        let first = worker("1", &["q1"], [2, 0, 0], 0);
        let second = worker("2", &["q1"], [3, 0, 0], 1);
        let other_queue = worker("3", &["q2"], [7, 0, 0], 0);

        assert_eq!(
            stream_coverage("q1", ExecutionMode::Isolated, &[first, second, other_queue]).unwrap(),
            StreamCoverageState::Served {
                workers: 2,
                capacity: 4,
            }
        );
    }

    #[test]
    fn a_capacity_sum_past_64_bits_is_refused() {
        let workers = [u64::MAX, 1].map(|seats| LiveWorker {
            worker_id: seats.to_string(),
            snapshot_at: at(),
            queues: BTreeSet::from(["q1".to_owned()]),
            budgets: ExecutionClassBudgets::new(vec![ExecutionClassBudget {
                budget: ExecutionMode::Isolated,
                capacity: seats,
                serves: vec![ExecutionMode::Isolated],
            }]),
        });

        let refusal = stream_coverage("q1", ExecutionMode::Isolated, &workers)
            .expect_err("the sum does not fit in 64 bits");

        assert_eq!(
            refusal.subject(),
            "the capacity that serves queue 'q1', class ISOLATED"
        );
    }

    #[test]
    fn streams_come_in_queue_then_execution_order() {
        let worker = worker("1", &["a", "b"], [1, 1, 1], 0);
        let streams = vec![
            ("b".to_owned(), ExecutionMode::Isolated),
            ("a".to_owned(), ExecutionMode::SharedThread),
            ("a".to_owned(), ExecutionMode::Isolated),
            ("b".to_owned(), ExecutionMode::SharedAsync),
            ("a".to_owned(), ExecutionMode::SharedThread),
        ];

        let coverage = class_coverage(at(), &[worker], streams).unwrap();

        let order: Vec<(&str, ExecutionMode)> = coverage
            .streams
            .iter()
            .map(|stream| (stream.queue.as_str(), stream.execution))
            .collect();
        assert_eq!(
            order,
            [
                ("a", ExecutionMode::Isolated),
                ("a", ExecutionMode::SharedThread),
                ("b", ExecutionMode::Isolated),
                ("b", ExecutionMode::SharedAsync),
            ]
        );
    }

    #[test]
    fn a_worker_with_no_seat_declares_no_budget() {
        let budgets = ExecutionClassBudgets::from_seat_counts(0, 0, 0, 0, &[]);

        assert!(budgets.as_slice().is_empty());
        for execution in ExecutionMode::ALL {
            assert!(budgets.serving(execution).is_none(), "{execution:?}");
        }
        let worker = worker("1", &["q1"], [0, 0, 0], 0);
        assert_eq!(
            stream_coverage("q1", ExecutionMode::Isolated, &[worker]).unwrap(),
            StreamCoverageState::Unserved
        );
    }
}
