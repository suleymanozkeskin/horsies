//! The occupants of a lost child whose exit was not seen within its kill
//! wait.
//!
//! A child can stay in an uninterruptible wait after `SIGKILL`, and its exit
//! can be lost to the worker. Its code may still run, so none of its
//! occupants may end yet: a second run of the same work could start beside
//! it. The occupants wait here with the verdict of the loss, which does not
//! change, while their slot boots its next child:
//!
//! - once the exit is seen, they end as at every loss of a child, with the
//!   facts of that exit;
//! - at the seat lease bound of the child ([`SeatLeaseBound`]) they end with
//!   an exit that was not seen;
//! - at the drain deadline of the stop of the pools neither may come in
//!   time. Their answers drop, so their ends are not known and the worker
//!   writes nothing: a reaper ends them after the worker is declared dead.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::seat_runs::LossSight;
use crate::worker::executor::supervisor::{wait_for_exit, ChildExit, ChildLost, ExitState};
use perennial_core_model::core::worker_liveness::WorkerLivenessTiming;

/// The time from the end of the kill wait of a lost child until none of its
/// code can write to Perennial any more.
///
/// The child gets no seat lease after its loss, so its last lease ends at
/// most the self-stop bound after that loss, and the child ends itself then.
/// The kill wait and the liveness margin cover a write that it sent before.
/// A reaper waits by the same argument before it ends the work of a dead
/// worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeatLeaseBound(Duration);

impl SeatLeaseBound {
    /// The bound of the children of a worker of `timing`. Pure.
    pub fn of(timing: &WorkerLivenessTiming) -> Self {
        Self(
            timing
                .self_stop_after
                .saturating_add(timing.child_kill_wait)
                .saturating_add(timing.liveness_margin),
        )
    }

    /// The time.
    pub const fn get(self) -> Duration {
        self.0
    }

    /// A bound of `bound`, for the tests that reach it.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) const fn for_tests(bound: Duration) -> Self {
        Self(bound)
    }
}

/// The waits for the exits that were not seen, one task per lost child that
/// held an occupant. The pools of a worker share them; the stop of each pool
/// waits for them. Their number is bounded: a slot waits one kill wait before
/// it leaves a child here, and each wait ends at the bound.
#[derive(Debug)]
pub(super) struct UnseenExits {
    bound: SeatLeaseBound,
    waits: TaskTracker,
}

impl UnseenExits {
    pub(super) fn new(bound: SeatLeaseBound) -> Self {
        Self {
            bound,
            waits: TaskTracker::new(),
        }
    }

    /// Calls `settle` with the loss of a child once none of its code can
    /// still write: now with `lost`, when its exit was seen; else with the
    /// exit that `exit` shows, at the latest at the seat lease bound from now
    /// with [`ChildExit::ExitUnknown`]. When `give_up` comes first, `settle`
    /// is dropped and never called.
    ///
    /// The caller killed the child, waited one kill wait for its exit, and
    /// ended the leases of its occupants.
    pub(super) fn settle<F>(
        &self,
        lost: ChildLost,
        exit: watch::Receiver<ExitState>,
        give_up: CancellationToken,
        settle: F,
    ) where
        F: FnOnce(&ChildLost) + Send + 'static,
    {
        match LossSight::of(lost) {
            LossSight::Seen(_) => settle(&lost),
            LossSight::NotSeen(lost) => {
                let bound = self.bound;
                tracing::error!(
                    pid = lost.pid.get(),
                    lost = %lost,
                    "the exit of a lost child was not seen within its kill wait; its occupants \
                     wait for the exit, for at most {}s",
                    bound.get().as_secs(),
                );
                drop(self.waits.spawn(async move {
                    match final_loss(lost, exit, bound, give_up).await {
                        FinalLoss::Settled(lost) => settle(&lost),
                        FinalLoss::GivenUp => drop(settle),
                    }
                }));
            }
        }
    }

    /// Waits until no occupant waits for an exit.
    pub(super) async fn none_waits(&self) {
        // The wait of a tracker ends only once it is closed; a closed tracker
        // still takes the waits of the children that are lost later.
        let _closed_now: bool = self.waits.close();
        self.waits.wait().await;
    }
}

/// How the wait for the exit of a lost child ended.
enum FinalLoss {
    /// The exit was seen, or the seat lease bound passed: no code of the child
    /// can still write.
    Settled(ChildLost),
    /// The pools stop at their drain deadline.
    GivenUp,
}

/// Waits for the exit of the child lost by `lost`, for at most `bound`, or
/// until `give_up`.
async fn final_loss(
    lost: ChildLost,
    mut exit: watch::Receiver<ExitState>,
    bound: SeatLeaseBound,
    give_up: CancellationToken,
) -> FinalLoss {
    let until = Instant::now() + bound.get();
    let waited = async {
        let seen = wait_for_exit(&mut exit, bound.get()).await;
        if seen == ChildExit::ExitUnknown {
            // The wait also ends early when the spawner ended and no exit can
            // be seen any more: the bound still holds.
            tokio::time::sleep_until(until).await;
        }
        seen
    };
    tokio::select! {
        biased;
        seen = waited => {
            let lost = ChildLost { exit: seen, ..lost };
            match seen {
                ChildExit::Reaped(_) | ChildExit::ReapedElsewhere => tracing::warn!(
                    pid = lost.pid.get(),
                    lost = %lost,
                    "the late exit of a lost child was seen; its occupants end now",
                ),
                ChildExit::ExitUnknown => tracing::error!(
                    pid = lost.pid.get(),
                    lost = %lost,
                    "the exit of a lost child was not seen, and its seat lease ended; its \
                     occupants end now",
                ),
            }
            FinalLoss::Settled(lost)
        }
        () = give_up.cancelled() => {
            tracing::error!(
                pid = lost.pid.get(),
                lost = %lost,
                "the worker stops before the exit of a lost child was seen; its occupants wait \
                 for a reaper",
            );
            FinalLoss::GivenUp
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::worker::executor::protocol::ProcessId;
    use crate::worker::executor::supervisor::{LossCause, PartialFrame, ReapedExit};

    const KILLED: ReapedExit = ReapedExit::KilledBySignal(9);

    fn unseen() -> ChildLost {
        ChildLost {
            cause: LossCause::KilledByParent,
            exit: ChildExit::ExitUnknown,
            partial: PartialFrame::NoneAtHand,
            pid: ProcessId::new(42).expect("a pid"),
        }
    }

    /// The exit that each settle call got, and the whole seconds since its
    /// loss.
    type Settled = Arc<Mutex<Vec<(ChildExit, u64)>>>;

    fn noting(settled: &Settled) -> impl FnOnce(&ChildLost) + Send + 'static {
        let settled = Arc::clone(settled);
        let started = Instant::now();
        move |lost| {
            settled
                .lock()
                .expect("the test lock is not poisoned")
                .push((lost.exit, started.elapsed().as_secs()));
        }
    }

    fn seen_by(settled: &Settled) -> Vec<(ChildExit, u64)> {
        settled
            .lock()
            .expect("the test lock is not poisoned")
            .clone()
    }

    /// The bound of a worker counts its self-stop bound, its kill wait and
    /// its liveness margin: with the defaults 120 s, 5 s and 30 s.
    #[test]
    fn the_seat_lease_bound_is_the_self_stop_the_kill_wait_and_the_margin() {
        assert_eq!(
            SeatLeaseBound::of(&WorkerLivenessTiming::default()).get(),
            Duration::from_secs(155)
        );
    }

    /// A late exit settles the loss with its facts; a loss whose exit never
    /// comes settles at the bound with the exit not seen, also when no exit
    /// can come any more (the sender of the exits is gone).
    #[tokio::test(start_paused = true)]
    async fn a_loss_settles_at_its_late_exit_or_at_the_bound() {
        let unseen_exits = UnseenExits::new(SeatLeaseBound::for_tests(Duration::from_secs(155)));
        let (publish, exit) = watch::channel(ExitState::Running);
        let (late, never, gone) = (Settled::default(), Settled::default(), Settled::default());
        let (_kept_running, never_seen) = watch::channel(ExitState::Running);
        let (dropped, no_sender) = watch::channel(ExitState::Running);
        drop(dropped);
        let stop = CancellationToken::new();
        unseen_exits.settle(unseen(), exit, stop.clone(), noting(&late));
        unseen_exits.settle(unseen(), never_seen, stop.clone(), noting(&never));
        unseen_exits.settle(unseen(), no_sender, stop.clone(), noting(&gone));

        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(seen_by(&late), Vec::new(), "no end before the exit");
        let _running = publish.send_replace(ExitState::Reaped(KILLED));
        unseen_exits.none_waits().await;

        assert_eq!(seen_by(&late), [(ChildExit::Reaped(KILLED), 60)]);
        assert_eq!(seen_by(&never), [(ChildExit::ExitUnknown, 155)]);
        assert_eq!(seen_by(&gone), [(ChildExit::ExitUnknown, 155)]);
    }

    /// At the drain deadline a loss whose exit is not seen is given up: it
    /// is never settled, and no wait is left. A loss whose exit was seen
    /// settles at once.
    #[tokio::test(start_paused = true)]
    async fn a_loss_with_no_exit_at_the_drain_deadline_is_never_settled() {
        let unseen_exits = UnseenExits::new(SeatLeaseBound::for_tests(Duration::from_secs(155)));
        let (_running, exit) = watch::channel(ExitState::Running);
        let (given_up, seen) = (Settled::default(), Settled::default());
        let drain_deadline = CancellationToken::new();
        unseen_exits.settle(
            unseen(),
            exit.clone(),
            drain_deadline.clone(),
            noting(&given_up),
        );

        drain_deadline.cancel();
        unseen_exits.none_waits().await;
        let lost = ChildLost {
            exit: ChildExit::Reaped(KILLED),
            ..unseen()
        };
        unseen_exits.settle(lost, exit, drain_deadline, noting(&seen));

        assert_eq!(seen_by(&given_up), Vec::new());
        assert_eq!(seen_by(&seen), [(ChildExit::Reaped(KILLED), 0)]);
    }
}
