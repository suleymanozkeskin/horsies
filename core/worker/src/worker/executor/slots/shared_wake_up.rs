//! The wake-ups on the seats of one shared child: each takes one seat, as
//! a task run does, and follows the seat rules of the shared slot.
//!
//! - The send: the slot holds the wake-up in the registry of held
//!   wake-ups (its lease, the kill of a self-stop, its linger signals) and
//!   sends `shared_run_wake_up` with its dispatch number and the lease.
//! - The end: `wake_up_ended` (the child committed the end) and
//!   `wake_up_end_not_written` (the worker writes the end) free the seat
//!   and count one occupant of the child toward its recycle limit.
//! - A stuck wake-up (`wake_up_stuck`, or no report within the worker's
//!   bound: its time limit, its cancel grace and the report margin) keeps
//!   its seat and makes the child drain: the child takes no new occupant
//!   and is killed when only stuck occupants remain, or at the
//!   `max_drain_time` of its pool. The wake-up is then a certain culprit of
//!   the exit (code 14).
//! - The linger signals that the worker routes to a wake-up of the child go
//!   to the child as frames; the stop of the pools sends `cancel_wake_up`
//!   once to each running wake-up.
//! - A child exit ends every wake-up of it through the one child exit
//!   path: each is an occupant of the one report of the exit, beside the
//!   task runs, also when the exit is seen late or not at all
//!   ([`super::unseen_exit`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use super::child_exit::{ChildExitReport, WakeUpSlotOccupant};
use super::dispatch::NotRunCause;
use super::first_bound::FirstBound;
use super::isolated_wake_up::{linger_frame, WAKE_UP_REPORT_MARGIN};
use super::shared::QueuedSeatWakeUp;
use super::wake_up_end::{WakeUpAnswer, WakeUpEnd};
use crate::worker::cancel_router::{
    CancelBell, HeldChildControl, HeldWakeUp, LiveWakeUps, RegistryClosed, WakeUpFenceKey,
};
use crate::worker::executor::protocol::{
    ParentFrame, ProcessId, WakeUpCodeMissingFrame, WakeUpEndNotWrittenFrame, WakeUpFrame,
};
use crate::worker::executor::supervisor::{ChildChannel, SendFailure};
use crate::worker::probation::WakeUpStuck;
use perennial_core_durable::host::running_body::wake_up_report::{
    ChildAfterFrame, WakeUpCancelCause, WakeUpEndedFrame, WakeUpStuckFrame,
};
use perennial_core_model::core::reported_work::{DispatchNumber, RssReading};
use perennial_core_model::core::task::execution::ExecutionMode;

/// Whether a wake-up on a seat still runs, as the worker sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnSeat {
    Running,
    /// It did not stop within its cancel grace (its own report, or the
    /// worker's bound of its report passed): it keeps its seat until the
    /// child is killed. The state says what held it.
    Stuck(WakeUpStuck),
}

impl OnSeat {
    /// Whether the wake-up was stuck, and what held it. Pure.
    const fn stuck(self) -> WakeUpStuck {
        match self {
            Self::Running => WakeUpStuck::NotStuck,
            Self::Stuck(held_in) => held_in,
        }
    }
}

/// One wake-up on a seat of the child.
pub struct SeatWakeUp {
    key: WakeUpFenceKey,
    dispatch: DispatchNumber,
    answer: WakeUpAnswer,
    /// The entry of the registry of held wake-ups, until a kill is sent or
    /// the child is lost.
    held: Option<HeldWakeUp>,
    /// When its time limit passes, from the send of its frame.
    time_limit_at: Instant,
    /// The worker's bound of its report, from the send of its frame.
    report_by: Instant,
    /// The part of that bound after its time limit: its cancel grace and
    /// [`WAKE_UP_REPORT_MARGIN`].
    stop_window: Duration,
    on_seat: OnSeat,
}

impl SeatWakeUp {
    /// The run of the wake-up.
    pub fn workflow_run_id(&self) -> Uuid {
        self.key.workflow_run_id
    }

    /// Answers the wake-up with `end`.
    pub fn finish(self, end: WakeUpEnd) {
        let SeatWakeUp { answer, held, .. } = self;
        drop(held);
        answer.send(end);
    }

    /// The wake-up as an occupant of a child exit at `now`: stuck when it
    /// did not stop within its cancel grace; past its own time limit when
    /// that passed. Pure.
    pub(super) fn occupant(&self, now: Instant) -> WakeUpSlotOccupant {
        let stuck = self.on_seat.stuck();
        WakeUpSlotOccupant {
            workflow_run_id: self.key.workflow_run_id,
            stuck,
            own_time_limit_passed: stuck.is_stuck() || now >= self.time_limit_at,
        }
    }
}

/// The seat that takes a wake-up: the budget of its pool, the control of
/// its child, and the child's pid.
pub struct HeldSeat {
    pub(super) budget: ExecutionMode,
    pub child: Arc<dyn HeldChildControl>,
    pub pid: ProcessId,
}

/// A wake-up frame of a shared child that names no wake-up that the child
/// holds on that seat.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "a {frame} frame of workflow run {workflow_run_id} generation {claim_generation} \
     (dispatch {dispatch:?}) names no wake-up that the shared child holds"
)]
pub(super) struct WakeUpOutOfTurn {
    frame: &'static str,
    workflow_run_id: Uuid,
    claim_generation: i64,
    dispatch: Option<DispatchNumber>,
}

/// One report of a wake-up by its shared child.
pub(super) enum WakeUpReport {
    Ended(WakeUpEndedFrame),
    EndNotWritten(WakeUpEndNotWrittenFrame),
    CodeMissing(WakeUpCodeMissingFrame),
    Stuck(WakeUpStuckFrame),
}

impl WakeUpReport {
    /// The wake-up that the report names, the dispatch it gives, and its
    /// frame kind. Pure.
    fn names(&self) -> (WakeUpFenceKey, Option<DispatchNumber>, &'static str) {
        match self {
            Self::Ended(frame) => (
                WakeUpFenceKey::new(frame.workflow_run_id, frame.claim_generation),
                frame.dispatch,
                "wake_up_ended",
            ),
            Self::EndNotWritten(frame) => (
                WakeUpFenceKey::new(frame.workflow_run_id, frame.claim_generation),
                frame.dispatch,
                "wake_up_end_not_written",
            ),
            Self::CodeMissing(frame) => (
                WakeUpFenceKey::new(frame.workflow_run_id, frame.claim_generation),
                frame.dispatch,
                "wake_up_code_missing",
            ),
            Self::Stuck(frame) => (
                WakeUpFenceKey::new(frame.workflow_run_id, frame.claim_generation),
                frame.dispatch,
                "wake_up_stuck",
            ),
        }
    }
}

/// What a report of a wake-up did to the child.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum WakeUpStep {
    /// The wake-up ended and freed its seat: one more finished occupant of
    /// the child, with the RSS and the service of its frame.
    Ended {
        rss: RssReading,
        child: ChildAfterFrame,
    },
    /// The wake-up `key` is stuck: the child drains.
    Stuck { key: WakeUpFenceKey },
}

/// A frame of the wake-up `key` that did not reach the child, because of
/// `failure`.
#[derive(Debug)]
pub(super) struct WakeUpFrameNotSent {
    pub key: WakeUpFenceKey,
    pub failure: SendFailure,
}

/// The wake-ups on the seats of one shared child.
pub(super) struct SeatWakeUps {
    wake_ups: Vec<SeatWakeUp>,
    /// How many of them are stuck.
    stuck: usize,
    /// What is known about the first report bound of a running wake-up.
    first_bound: FirstBound,
    /// Rung when the worker routes a linger signal to a wake-up of the
    /// child.
    bell: CancelBell,
    /// The cancel of the worker's stop went to the running wake-ups.
    stop_sent: bool,
}

impl SeatWakeUps {
    pub fn new() -> Self {
        Self {
            wake_ups: Vec::new(),
            stuck: 0,
            first_bound: FirstBound::NotKnown,
            bell: CancelBell::default(),
            stop_sent: false,
        }
    }

    pub fn count(&self) -> usize {
        self.wake_ups.len()
    }

    /// The bell of the linger signals of the child's wake-ups.
    pub(super) fn bell(&self) -> CancelBell {
        self.bell.clone()
    }

    /// How many wake-ups are stuck.
    pub(super) fn stuck_count(&self) -> usize {
        self.stuck
    }

    /// Whether every wake-up of the child is stuck (true with none).
    pub(super) fn all_stuck(&self) -> bool {
        self.stuck == self.wake_ups.len()
    }

    /// The earliest report bound of a wake-up that is not stuck, or `until` when
    /// that is earlier. `None`: no wake-up has a bound.
    pub(super) fn next_bound(&mut self, until: Instant) -> Option<Instant> {
        let bounds = self
            .wake_ups
            .iter()
            .filter(|wake_up| wake_up.on_seat == OnSeat::Running)
            .map(|wake_up| wake_up.report_by);
        self.first_bound.due_until(until, bounds)
    }

    /// Takes the wake-up at `at`, which ended, off its seat.
    fn take(&mut self, at: usize) -> SeatWakeUp {
        let wake_up = self.wake_ups.swap_remove(at);
        self.stuck = self
            .stuck
            .checked_sub(usize::from(wake_up.on_seat.stuck().is_stuck()))
            .expect("each stuck wake-up is in the count");
        wake_up
    }

    /// Holds `queued` on the child `pid` in `live`, with `child` as its
    /// control, and gives the frame that sends it.
    ///
    /// Errors: [`RegistryClosed`]: the runner beats failed closed; the
    /// wake-up is answered `NotDispatched` and the slot kills the child.
    pub fn hold(
        &mut self,
        live: &LiveWakeUps,
        seat: HeldSeat,
        queued: QueuedSeatWakeUp,
    ) -> Result<ParentFrame, RegistryClosed> {
        let HeldSeat { budget, child, pid } = seat;
        let QueuedSeatWakeUp {
            dispatch,
            frame,
            mut answer,
        } = queued;
        let key = WakeUpFenceKey::new(frame.workflow_run_id, frame.claim_generation);
        let held = match live.hold(budget, key, self.bell.clone(), Some(child)) {
            Ok(held) => held,
            Err(RegistryClosed) => {
                answer.send(WakeUpEnd::NotDispatched(
                    NotRunCause::RunnerBeatsFailedClosed,
                ));
                return Err(RegistryClosed);
            }
        };
        answer.child_took_it(pid);
        let sent_at = Instant::now();
        let run_lease = held.run_lease();
        let report_by = sent_at + report_bound(&frame);
        self.first_bound.note(report_by);
        self.wake_ups.push(SeatWakeUp {
            key,
            dispatch,
            answer,
            held: Some(held),
            time_limit_at: sent_at + Duration::from_micros(frame.wake_up_time_limit_micros),
            report_by,
            stop_window: stop_window(&frame),
            on_seat: OnSeat::Running,
        });
        Ok(ParentFrame::SharedRunWakeUp {
            dispatch,
            wake_up: frame,
            run_lease,
        })
    }

    /// Applies `report` of the child to the wake-up that it names.
    ///
    /// Errors: [`WakeUpOutOfTurn`] when the report names no wake-up that
    /// the child holds on that seat: a protocol violation.
    pub(super) fn on_report(
        &mut self,
        report: WakeUpReport,
    ) -> Result<WakeUpStep, WakeUpOutOfTurn> {
        let (key, dispatch, frame) = report.names();
        let at = self
            .wake_ups
            .iter()
            .position(|wake_up| wake_up.key == key && Some(wake_up.dispatch) == dispatch);
        let Some(at) = at else {
            return Err(WakeUpOutOfTurn {
                frame,
                workflow_run_id: key.workflow_run_id,
                claim_generation: key.claim_generation,
                dispatch,
            });
        };
        match report {
            WakeUpReport::Ended(ended) => {
                let step = WakeUpStep::Ended {
                    rss: ended.rss,
                    child: ended.child,
                };
                self.take(at).finish(WakeUpEnd::Ended(ended));
                Ok(step)
            }
            WakeUpReport::EndNotWritten(not_written) => {
                self.take(at).finish(WakeUpEnd::EndNotWritten(not_written));
                Ok(WakeUpStep::Ended {
                    rss: RssReading::Unreadable,
                    child: ChildAfterFrame::ServesOn,
                })
            }
            WakeUpReport::CodeMissing(_) => {
                self.take(at).finish(WakeUpEnd::CodeMissing);
                Ok(WakeUpStep::Ended {
                    rss: RssReading::Unreadable,
                    child: ChildAfterFrame::ServesOn,
                })
            }
            WakeUpReport::Stuck(reported) => {
                let held_in = WakeUpStuck::reported_in(reported.phase);
                let wake_up = &mut self.wake_ups[at];
                self.stuck += usize::from(!wake_up.on_seat.stuck().is_stuck());
                wake_up.on_seat = OnSeat::Stuck(held_in);
                Ok(WakeUpStep::Stuck { key })
            }
        }
    }

    /// This process stood still until `now`, and the child stood still too: a
    /// time limit that passed meanwhile fires now in the child. So each running
    /// wake-up has its whole stop window from now to report its end.
    pub(super) fn after_stand_still(&mut self, now: Instant) {
        for wake_up in &mut self.wake_ups {
            wake_up.report_by = wake_up.report_by.max(now + wake_up.stop_window);
            self.first_bound.note(wake_up.report_by);
        }
    }

    /// Marks stuck each running wake-up whose report bound passed at
    /// `now`, and gives them.
    pub(super) fn note_bounds(&mut self, now: Instant) -> Vec<WakeUpFenceKey> {
        let past: Vec<WakeUpFenceKey> = self
            .wake_ups
            .iter_mut()
            .filter(|wake_up| wake_up.on_seat == OnSeat::Running && wake_up.report_by <= now)
            .map(|wake_up| {
                wake_up.on_seat = OnSeat::Stuck(WakeUpStuck::InCodeOfTheRun);
                wake_up.key
            })
            .collect();
        self.stuck += past.len();
        past
    }

    /// Sends, to the child of `channel`, the linger signal that waits for
    /// each held wake-up.
    ///
    /// Errors: [`WakeUpFrameNotSent`] of the first frame that failed; the
    /// slot handles it as for a run frame.
    pub(super) async fn forward_signals(
        &self,
        channel: &mut ChildChannel,
    ) -> Result<(), WakeUpFrameNotSent> {
        for wake_up in &self.wake_ups {
            let Some(held) = &wake_up.held else {
                continue;
            };
            if let Some(signal) = held.take_signal() {
                let key = wake_up.key;
                channel
                    .send(&linger_frame(key, signal))
                    .await
                    .map_err(|failure| WakeUpFrameNotSent { key, failure })?;
            }
        }
        Ok(())
    }

    /// Sends `cancel_wake_up` for the worker's stop once to each running
    /// wake-up of the child of `channel`.
    ///
    /// Errors: [`WakeUpFrameNotSent`] of the first frame that failed.
    pub(super) async fn cancel_at_stop(
        &mut self,
        channel: &mut ChildChannel,
    ) -> Result<(), WakeUpFrameNotSent> {
        if self.stop_sent {
            return Ok(());
        }
        self.stop_sent = true;
        for wake_up in &self.wake_ups {
            let key = wake_up.key;
            let cancel = ParentFrame::CancelWakeUp {
                workflow_run_id: key.workflow_run_id,
                claim_generation: key.claim_generation,
                cause: WakeUpCancelCause::WorkerStop,
            };
            channel
                .send(&cancel)
                .await
                .map_err(|failure| WakeUpFrameNotSent { key, failure })?;
        }
        Ok(())
    }

    /// At a kill or a loss of the child: the held entries end (no lease, no
    /// signal).
    pub(super) fn end_holds(&mut self) {
        for wake_up in &mut self.wake_ups {
            drop(wake_up.held.take());
        }
    }

    /// Takes every wake-up, for the end of a lost child.
    pub fn drain(&mut self) -> Vec<SeatWakeUp> {
        self.stuck = 0;
        std::mem::take(&mut self.wake_ups)
    }
}

/// The worker's bound of the report of a wake-up of `frame`, from the send
/// of its frame: its time limit, its cancel grace and
/// [`WAKE_UP_REPORT_MARGIN`]. Pure.
fn report_bound(frame: &WakeUpFrame) -> Duration {
    Duration::from_micros(frame.wake_up_time_limit_micros).saturating_add(stop_window(frame))
}

/// The time that a wake-up of `frame` has for its report after its time
/// limit: its cancel grace and [`WAKE_UP_REPORT_MARGIN`]. Pure.
fn stop_window(frame: &WakeUpFrame) -> Duration {
    Duration::from_micros(frame.cancel_grace_micros).saturating_add(WAKE_UP_REPORT_MARGIN)
}

/// Answers each wake-up of `wake_ups` with its share of `report`, the one
/// report of the exit of their child.
pub(super) fn finish_with_exit(wake_ups: Vec<SeatWakeUp>, report: &Arc<ChildExitReport>) {
    for wake_up in wake_ups {
        let share = ChildExitReport::wake_up_share_of(report, wake_up.workflow_run_id());
        wake_up.finish(WakeUpEnd::LostWithChild(share));
    }
}

#[cfg(test)]
mod tests {
    use super::super::scripted::wake_up_frame;
    use super::*;
    use crate::worker::cancel_router::SeatLease;
    use perennial_core_durable::host::running_body::wake_up_report::WakeUpPhase;
    use perennial_core_model::catalog::SeatEndCode;
    use tokio::sync::oneshot;

    struct NoChild;

    impl HeldChildControl for NoChild {
        fn update_seat_lease(&self, _lease: SeatLease) {}
        fn kill_for_self_stop(&self) -> bool {
            false
        }
    }

    fn queued(run: u128, dispatch: u64) -> (QueuedSeatWakeUp, oneshot::Receiver<WakeUpEnd>) {
        let (sender, receiver) = oneshot::channel();
        let queued = QueuedSeatWakeUp {
            dispatch: DispatchNumber::new(dispatch).expect("a dispatch number"),
            frame: wake_up_frame(run),
            answer: WakeUpAnswer::new(sender),
        };
        (queued, receiver)
    }

    fn seat() -> HeldSeat {
        HeldSeat {
            budget: ExecutionMode::SharedAsync,
            child: Arc::new(NoChild),
            pid: ProcessId::new(42).expect("a pid"),
        }
    }

    /// The first report bound of `wake_ups`, at any time.
    fn first_bound_of(wake_ups: &mut SeatWakeUps) -> Option<Instant> {
        wake_ups.next_bound(Instant::now() + Duration::from_secs(365 * 24 * 60 * 60))
    }

    fn stuck_work() -> perennial_core_model::core::reported_work::StuckWork {
        let name = perennial_core_model::core::reported_work::LeftoverName::cut("wake_up_body");
        perennial_core_model::core::reported_work::StuckWork::new(1, 0, vec![name])
            .expect("stuck work")
    }

    /// A held wake-up takes a seat and is in the registry; its end frame on
    /// its dispatch frees the seat and answers it; a stuck report keeps the
    /// seat; a frame of another dispatch is out of turn.
    #[tokio::test]
    async fn a_wake_up_on_a_seat_ends_by_its_own_frame_only() {
        let live = LiveWakeUps::default();
        let mut wake_ups = SeatWakeUps::new();
        let (first, first_end) = queued(7, 4);
        let sent = wake_ups.hold(&live, seat(), first);
        assert!(matches!(sent, Ok(ParentFrame::SharedRunWakeUp { .. })));
        let (second, _second_end) = queued(8, 5);
        assert!(wake_ups.hold(&live, seat(), second).is_ok());
        assert_eq!((wake_ups.count(), live.len()), (2, 2));
        let wrong = WakeUpReport::Stuck(WakeUpStuckFrame {
            dispatch: DispatchNumber::new(5),
            workflow_run_id: Uuid::from_u128(7),
            claim_generation: 3,
            phase: WakeUpPhase::ReplayOrUserCode,
            work: stuck_work(),
        });
        assert!(wake_ups.on_report(wrong).is_err());
        let stuck = WakeUpReport::Stuck(WakeUpStuckFrame {
            dispatch: DispatchNumber::new(5),
            workflow_run_id: Uuid::from_u128(8),
            claim_generation: 3,
            phase: WakeUpPhase::ReplayOrUserCode,
            work: stuck_work(),
        });
        assert_eq!(
            wake_ups.on_report(stuck),
            Ok(WakeUpStep::Stuck {
                key: WakeUpFenceKey::new(Uuid::from_u128(8), 3)
            })
        );
        assert_eq!(wake_ups.stuck_count(), 1);
        let ended = WakeUpEndedFrame {
            dispatch: DispatchNumber::new(4),
            workflow_run_id: Uuid::from_u128(7),
            claim_generation: 3,
            ended_how: SeatEndCode::Suspended.to_db_code(),
            steps_recorded: 1,
            phase_at_end: WakeUpPhase::FinalCommit,
            body_dropped_before_commit: true,
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        };
        assert!(matches!(
            wake_ups.on_report(WakeUpReport::Ended(ended)),
            Ok(WakeUpStep::Ended { .. })
        ));
        assert!(matches!(first_end.await, Ok(WakeUpEnd::Ended(_))));
        assert_eq!((wake_ups.count(), live.len()), (1, 1));
        assert!(wake_ups.all_stuck());
    }

    /// The kept count of the stuck wake-ups is the one of a walk over them: after a
    /// report, a second report of the same wake-up, the end of a stuck one, a bound
    /// that passed, and the loss of the child.
    #[tokio::test]
    async fn the_count_of_the_stuck_wake_ups_follows_each_change() {
        let live = LiveWakeUps::default();
        let mut wake_ups = SeatWakeUps::new();
        let _ends: Vec<_> = [(7, 4), (8, 5), (9, 6)]
            .map(|(run, dispatch)| {
                let (queued, end) = queued(run, dispatch);
                assert!(wake_ups.hold(&live, seat(), queued).is_ok());
                end
            })
            .into();
        let stuck = || {
            WakeUpReport::Stuck(WakeUpStuckFrame {
                dispatch: DispatchNumber::new(4),
                workflow_run_id: Uuid::from_u128(7),
                claim_generation: 3,
                phase: WakeUpPhase::ReplayOrUserCode,
                work: stuck_work(),
            })
        };
        let kept = |wake_ups: &SeatWakeUps| {
            let is_stuck = |wake_up: &&SeatWakeUp| wake_up.on_seat.stuck().is_stuck();
            let by_a_walk = wake_ups.wake_ups.iter().filter(is_stuck).count();
            assert_eq!(wake_ups.stuck_count(), by_a_walk);
            by_a_walk
        };
        assert_eq!(kept(&wake_ups), 0);
        for _report in 0..2 {
            assert!(wake_ups.on_report(stuck()).is_ok());
            assert_eq!(kept(&wake_ups), 1);
        }
        let left = WakeUpReport::CodeMissing(WakeUpCodeMissingFrame {
            dispatch: DispatchNumber::new(4),
            workflow_run_id: Uuid::from_u128(7),
            claim_generation: 3,
        });
        assert!(wake_ups.on_report(left).is_ok());
        assert_eq!(kept(&wake_ups), 0);
        let bound = first_bound_of(&mut wake_ups).expect("two running wake-ups");
        let _past = wake_ups.note_bounds(bound + Duration::from_secs(1));
        assert_eq!(kept(&wake_ups), 2);
        assert!(wake_ups.all_stuck());
        assert_eq!(wake_ups.drain().len(), 2);
        assert_eq!(kept(&wake_ups), 0);
    }

    /// A running wake-up whose report bound passed is stuck; one whose
    /// bound is ahead is not.
    #[test]
    fn a_wake_up_past_its_report_bound_is_stuck() {
        let live = LiveWakeUps::default();
        let mut wake_ups = SeatWakeUps::new();
        let (first, _end) = queued(7, 4);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            assert!(wake_ups.hold(&live, seat(), first).is_ok());
            let now = Instant::now();
            assert!(wake_ups.note_bounds(now).is_empty());
            let bound = first_bound_of(&mut wake_ups).expect("a running wake-up");
            assert_eq!(
                wake_ups.note_bounds(bound),
                vec![WakeUpFenceKey::new(Uuid::from_u128(7), 3)]
            );
            assert_eq!(first_bound_of(&mut wake_ups), None);
        });
    }

    /// The worker stood still past the report bound of a wake-up, and its child
    /// with it: the wake-up is not stuck. It has its cancel grace and the
    /// report margin from the time that the worker went on.
    #[test]
    fn a_wake_up_past_its_report_bound_in_a_stand_still_is_not_stuck() {
        let live = LiveWakeUps::default();
        let mut wake_ups = SeatWakeUps::new();
        let (first, _end) = queued(7, 4);
        let grace = Duration::from_micros(first.frame.cancel_grace_micros);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            assert!(wake_ups.hold(&live, seat(), first).is_ok());
            let bound = first_bound_of(&mut wake_ups).expect("a running wake-up");
            let went_on = bound + Duration::from_secs(60);

            wake_ups.after_stand_still(went_on);

            assert!(wake_ups.note_bounds(went_on).is_empty());
            assert_eq!(
                first_bound_of(&mut wake_ups),
                Some(went_on + grace + WAKE_UP_REPORT_MARGIN)
            );
        });
    }
}
