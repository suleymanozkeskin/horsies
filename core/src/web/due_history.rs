//! The due work of the last 15 minutes, for the line on the Workers page.
//!
//! No table stores how much work waited. So the web process counts it at each
//! interval and keeps the counts in memory.
//!
//! This is the one read of the web process that runs with no page open. Every
//! other read answers a request. The line must be there when somebody opens the
//! page to see what happened, and a count that starts with the page would be
//! empty then.
//!
//! - It starts with the first request that reaches the database, because the
//!   handler opens no connection before that.
//! - It ends when the pools of the client close, and it never keeps them open.
//! - It costs one statement for each interval and web process.
//! - A new web process starts with an empty line.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::time::MissedTickBehavior;

use crate::cluster_gauges::fleet::FLEET_READ_INTERVAL;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::due_work::{read_due_work, DueWorkNow};
use perennial_core_store::broker::pools::OpenPools;

/// How far back the line goes: what the Workers page shows.
const DUE_HISTORY_WINDOW: Duration = Duration::from_secs(15 * 60);

/// One count. `None`: the read failed, which is not zero.
#[derive(Debug, Clone, Copy)]
struct Sample {
    read_at: Instant,
    due: Option<DueWorkNow>,
}

/// The counts of the last [`DUE_HISTORY_WINDOW`], the oldest first.
#[derive(Debug, Default)]
pub(crate) struct DueHistory {
    /// Whether a task counts now.
    is_running: AtomicBool,
    samples: Mutex<VecDeque<Sample>>,
}

/// The due work at one time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct DueCountsView {
    pub waits_for_seat: u64,
    pub waits_for_cap: u64,
    /// More work waits than the counts say.
    pub past_limit: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct DuePointView {
    pub age_ms: u64,
    /// `None`: the count failed.
    pub due: Option<DueCountsView>,
}

/// The line of the due work. It is shorter than its window in a young web
/// process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DueHistoryView {
    pub window_ms: u64,
    pub interval_ms: u64,
    /// The oldest first.
    pub points: Vec<DuePointView>,
}

fn whole_ms(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl DueHistory {
    /// A history that never starts to count: for a test that counts the
    /// statements of a request, or that answers from a scripted server.
    #[cfg(test)]
    pub(crate) fn not_sampled() -> Self {
        Self {
            is_running: AtomicBool::new(true),
            ..Self::default()
        }
    }

    /// Starts the counts on `pools`, unless they run already.
    pub(crate) fn start(self: &Arc<Self>, pools: &Arc<OpenPools>) {
        if self.is_running.swap(true, Ordering::AcqRel) {
            return;
        }
        // The task ends by itself: with the history, or with the pools.
        let _detached = tokio::spawn(sample_until_closed(
            Arc::downgrade(self),
            Arc::downgrade(pools),
        ));
    }

    /// Adds a count, and drops the ones that left the window.
    fn add(&self, sample: Sample) {
        let mut samples = self.samples.lock().unwrap_or_else(PoisonError::into_inner);
        samples.push_back(sample);
        while samples
            .front()
            .is_some_and(|first| sample.read_at.duration_since(first.read_at) > DUE_HISTORY_WINDOW)
        {
            samples.pop_front();
        }
    }

    pub(crate) fn view(&self, now: Instant) -> DueHistoryView {
        let samples = self.samples.lock().unwrap_or_else(PoisonError::into_inner);
        DueHistoryView {
            window_ms: whole_ms(DUE_HISTORY_WINDOW),
            interval_ms: whole_ms(FLEET_READ_INTERVAL),
            points: samples
                .iter()
                .map(|sample| DuePointView {
                    age_ms: whole_ms(now.saturating_duration_since(sample.read_at)),
                    due: sample.due.map(|due| DueCountsView {
                        waits_for_seat: due.waits_for_seat,
                        waits_for_cap: due.waits_for_cap,
                        past_limit: due.past_limit,
                    }),
                })
                .collect(),
        }
    }
}

/// Counts at each interval, until the history or the pools are gone or closed.
async fn sample_until_closed(history: Weak<DueHistory>, pools: Weak<OpenPools>) {
    let mut ticks = tokio::time::interval(FLEET_READ_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let _tick = ticks.tick().await;
        let Some(history) = history.upgrade() else {
            return;
        };
        let open = pools.upgrade().filter(|pools| !pools.main().is_closed());
        let Some(pools) = open else {
            // A later connect of the client can start the counts again.
            history.is_running.store(false, Ordering::Release);
            return;
        };
        let due = match read_due_work(pools.main(), StatementLog::Off).await {
            Ok(due) => Some(due),
            Err(_) if pools.main().is_closed() => continue,
            Err(cause) => {
                tracing::warn!(%cause, "the due work was not counted ({cause})");
                None
            }
        };
        history.add(Sample {
            read_at: Instant::now(),
            due,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_store::broker::pools::open_pools_for_test_url;
    use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

    /// Longer than a count on a test database takes.
    const COUNT_WAIT: Duration = Duration::from_secs(20);
    const POLL: Duration = Duration::from_millis(20);

    fn due(waits_for_seat: u64) -> Option<DueWorkNow> {
        Some(DueWorkNow {
            waits_for_seat,
            waits_for_cap: 0,
            past_limit: false,
        })
    }

    #[test]
    fn the_line_keeps_its_window_and_a_failed_count_is_not_zero() {
        let history = DueHistory::not_sampled();
        let start = Instant::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        for (seconds, due) in [(0, due(1)), (15, None), (900, due(3)), (910, due(4))] {
            history.add(Sample {
                read_at: at(seconds),
                due,
            });
        }

        let view = history.view(at(912));

        let points: Vec<(u64, Option<u64>)> = view
            .points
            .iter()
            .map(|point| (point.age_ms, point.due.map(|due| due.waits_for_seat)))
            .collect();
        assert_eq!(
            points,
            [(897_000, None), (12_000, Some(3)), (2_000, Some(4))]
        );
        assert_eq!((view.window_ms, view.interval_ms), (900_000, 15_000));
    }

    /// The first count comes at once, with one statement, and a second start
    /// adds none. The counts do not keep the pools of a closed client.
    #[tokio::test]
    async fn the_counts_start_once_and_let_the_pools_go() {
        let fx = TaskSendFixture::new().await;
        let pools = open_pools_for_test_url(fx.pool.url());
        // The first statement opens the connection.
        read_due_work(pools.main(), StatementLog::Off)
            .await
            .expect("count the due work");
        let history = Arc::new(DueHistory::default());
        let before = pools.main().statements_sent();

        history.start(&pools);
        history.start(&pools);
        let deadline = Instant::now() + COUNT_WAIT;
        while history.view(Instant::now()).points.is_empty() {
            assert!(Instant::now() < deadline, "no count in {COUNT_WAIT:?}");
            tokio::time::sleep(POLL).await;
        }

        let view = history.view(Instant::now());
        assert_eq!(view.points.len(), 1, "{view:?}");
        assert!(view.points[0].due.is_some(), "{view:?}");
        assert_eq!(pools.main().statements_sent() - before, 1);
        while Arc::strong_count(&pools) > 1 {
            assert!(Instant::now() < deadline, "the counts hold the pools");
            tokio::time::sleep(POLL).await;
        }
    }
}
