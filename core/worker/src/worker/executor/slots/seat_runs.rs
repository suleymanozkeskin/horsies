//! The runs in flight on one shared child, the rules of their stop reports,
//! and the end of each run when its child ends. Pure.
//!
//! The stop report of a run moves one frame at a time (Python executor
//! design, section 8.4). A frame outside these rules is a protocol
//! violation, and the slot kills the child:
//!
//! | From | Frame | To | Work |
//! |---|---|---|---|
//! | `NotReported` | `deadline_fired` | `DeadlineReported` | async, thread |
//! | `DeadlineReported` | `second_cancel` | `SecondCancelReported` | async |
//! | `SecondCancelReported` | `run_stuck` | `StuckReported` | async |
//! | `NotReported` | `leftover_cancel` | `LeftoverCancelReported` | async |
//! | `LeftoverCancelReported` | `leftover_stuck` | `LeftoverStuckReported` | async |
//! | `NotReported` | `end_progress` | `EndPathReported` | async, thread |
//! | `EndPathReported` | `end_progress` with a larger count | `EndPathReported` | async, thread |
//! | `EndPathReported` | `end_progress` with a count that is not larger | out of turn | async, thread |
//! | `EndPathReported` | `leftover_cancel` | `LeftoverCancelReported` | async |
//! | `EndPathReported` | the parent sends `cancel_run` | `CancelRequested` | async, thread |
//! | `EndPathReported` | `deadline_fired`, `cancel_fired`, `second_cancel`, `run_stuck`, `leftover_stuck`, `shared_result` timed out or cancelled | out of turn | async, thread |
//! | `CancelRequested` | `end_progress` (it crossed the cancel) | `CancelRequested` | async, thread |
//! | any other report, a refusal | `end_progress` | out of turn | async, thread |
//! | `NotReported` | the parent sends `cancel_run` | `CancelRequested` | async, thread |
//! | `CancelRequested` | `cancel_fired` | `CancelReported` | async, thread |
//! | `CancelRequested` | `deadline_fired` | `DeadlineReported` (the deadline came first in the child) | async, thread |
//! | `CancelRequested` | `leftover_cancel` | `LeftoverCancelReported` (the body returned first) | async |
//! | `CancelReported` | `second_cancel` | `CancelSecondReported` | async |
//! | `CancelSecondReported` | `run_stuck` | `CancelStuckReported` | async |
//! | `CancelReported` | `deadline_fired` | `CancelDeadlineReported` | thread |
//! | any | `shared_result` finished | the run ends | every work |
//! | `EndPathReported` | the first backstop comes due, and its hold is spent | the child is killed | async, thread |
//! | not a leftover report, no cancel report | `shared_result` timed out | the run ends at its timeout | async, thread |
//! | a cancel report | `shared_result` cancelled | the run ends cancelled | async, thread |
//!
//! Besides its report, a thread run has a clock ([`BodyClock`]): the frame
//! `host_seat` stops it while the seat of the run starts, and starts it again
//! when the seat is ready. Both frames move the first backstop later.
//!
//! `EndPathReported` means that the body of the run returned before its
//! deadline and its end path works: its deadline no longer applies. Three
//! frames move the first backstop later, never earlier: `end_progress`
//! (`EndPathReported`), the `cancel_run` that the parent sends from it, and
//! `cancel_fired` of an async run ([`FirstRearm`]). After this process stood
//! still, each backstop has its whole window again
//! ([`Backstop::after_stand_still`]).
//!
//! A stop (an operator cancel, or the loss of the claim) goes to a run only
//! while its stop is not reported: a run that passed its deadline, or whose
//! body returned and has no end path in progress, is ending already. The cancel reports keep the cause of
//! the stop. Once the parent sent the stop, every end of the run at a kill
//! or a loss of its child is the end of that stop. After a stop request the
//! end statement ends the run as cancelled, whatever the seat end is. After
//! the loss of the claim (`ClaimLost`) nothing is written.

use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use super::dispatch::RetryPlacement;
use super::dispatch::{
    AttemptEnd, BodyReturn, CancelEnd, CancelledEnd, ReportedEnd, SecondCancelAfterSignal,
    TimeoutCancel, TimeoutSeen,
};
use super::pool::TaskLimit;
use super::reception_hold::{hold_check, HoldVerdict, ReceptionHold};
use super::shared_stop::{BlockedLoop, DeadlineState, LoopHolder};
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::protocol::{
    CancelGraceMicros, CancelledBody, DeadlineMovedFrame, EndProgressFrame, FailureDetail,
    LeftoverCancelFrame, LeftoverStuckFrame, LoopBlockedFrame, LoopCulprit, RunRef, RunStuckFrame,
    SeatEnd, SharedResultFrame, SharedWork, TaskTimeoutMicros, LOOP_BLOCK_LIMIT,
};
use crate::worker::executor::supervisor::{ChildExit, ChildLost, Reception};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::host_seat::{
    HostSeatReport, HOST_SEAT_START_BOUND,
};
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::reported_work::{DispatchNumber, RssReading, STUCK_REPORT_DELAY};
use perennial_core_model::events::{AttemptStart, LostClaimEnd};

/// The time past the block limit that the parent leaves for the report of a
/// blocked loop to reach it (Python `LOOP_BLOCK_REPORT_WAIT_S`).
pub const LOOP_BLOCK_REPORT_WAIT: Duration = Duration::from_secs(5);
/// The parent checks a run this long after the due step of its stop: past
/// the block limit and the wait for its report, so a blocked loop is
/// reported first, with its holder (Python `SHARED_BACKSTOP_MARGIN_S`).
pub const SHARED_BACKSTOP_MARGIN: Duration =
    LOOP_BLOCK_LIMIT.saturating_add(LOOP_BLOCK_REPORT_WAIT);
/// After the first backstop found the cancel reported, the parent checks an
/// async run again this long later (Python `SHARED_STUCK_BACKSTOP_S`).
pub const SHARED_STUCK_BACKSTOP: Duration =
    STUCK_REPORT_DELAY.saturating_add(SHARED_BACKSTOP_MARGIN);
/// A refusal runs no task code and executes no child-side database writes
/// (the parent began the attempt before dispatch), so a refusal still in
/// flight after [`SHARED_BACKSTOP_MARGIN`] means a frozen child; the margin
/// leaves room for a blocked-loop report to arrive first.
pub const SHARED_REFUSAL_BACKSTOP: Duration = SHARED_BACKSTOP_MARGIN;

/// The kind of a shared child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SharedChildKind {
    /// Async runs on one runtime; the child cancels a run at its deadline.
    Async,
    /// Blocking runs on seat threads; a thread cannot be cancelled.
    Thread,
}

/// What a run does on its seat: the deadline facts the parent keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunWork {
    AsyncTask {
        timeout: TaskTimeoutMicros,
        grace: CancelGraceMicros,
    },
    ThreadTask {
        timeout: TaskTimeoutMicros,
    },
    /// A refusal of the stored options: no task code, no deadline.
    Refusal,
}

impl RunWork {
    pub fn of(work: &SharedWork) -> Self {
        match work {
            SharedWork::AsyncTask {
                timeout_micros,
                cancel_grace_micros,
            } => Self::AsyncTask {
                timeout: *timeout_micros,
                grace: *cancel_grace_micros,
            },
            SharedWork::ThreadTask { timeout_micros } => Self::ThreadTask {
                timeout: *timeout_micros,
            },
            SharedWork::Refusal(_) => Self::Refusal,
        }
    }
}

/// What the child reported about the stop of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunStopReport {
    NotReported,
    /// The deadline fired; an async child cancelled the run.
    DeadlineReported,
    /// The cancel grace ran out while the run was alive.
    SecondCancelReported,
    /// The run did not stop after its second cancel and its cancel rounds.
    StuckReported,
    /// The body returned before its deadline; work it left was alive after
    /// one cancel grace, and the child cancels it in rounds. `returned` is
    /// what the body returned, with the start of the attempt.
    LeftoverCancelReported {
        returned: BodyReturn,
    },
    /// That work did not stop after its cancel rounds.
    LeftoverStuckReported {
        returned: BodyReturn,
    },
    /// The body returned before its deadline, its latch accepted the return,
    /// and its end path works: the child sent `end_progress`, and `work` is
    /// the last count. The deadline of the run no longer applies; a run in
    /// this stage is not at a due step, so a first backstop that comes due
    /// kills the child unless the end path reported work within its window.
    EndPathReported {
        work: EndWork,
    },
    /// The parent stopped the run for `cause` (an operator cancel, or the
    /// loss of its claim): it sent `cancel_run`, and the child has not
    /// reported that it applied it.
    CancelRequested {
        cause: StopCause,
    },
    /// The child applied the cancel (`cancel_fired`).
    CancelReported {
        cause: StopCause,
    },
    /// The cancel grace after the cancel ran out while the async run was
    /// alive; the child sent the second cancel.
    CancelSecondReported {
        cause: StopCause,
    },
    /// The run did not stop after that second cancel and its cancel rounds.
    CancelStuckReported {
        cause: StopCause,
    },
    /// A thread run that the child applied the cancel to passed its
    /// deadline: the thread runs on.
    CancelDeadlineReported {
        cause: StopCause,
    },
}

/// Whether the parent sent a stop (`cancel_run`) to a run, and for which
/// cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStopSent {
    NotSent,
    Sent(StopCause),
}

/// What the parent does with a stop routed to a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelSend {
    /// Send `cancel_run` for the run; its report is `CancelRequested`.
    Send(RunRef),
    /// The same, for a run whose end path the child had reported: the first
    /// backstop of the run moves by `rearm`, so the child has its window to
    /// stop the end path and report `cancel_fired`.
    SendAfterEndPath { run: RunRef, rearm: FirstRearm },
    /// Send nothing: the run is a refusal with no task code, or its stop is
    /// reported already (its deadline passed, or its body returned).
    Skip,
}

/// What a frame or a send does to the first backstop of its run. The first
/// backstop never moves earlier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstRearm {
    /// The first backstop stays.
    Unchanged,
    /// The first backstop is due no earlier than this long after now.
    NoEarlierThan(Duration),
}

impl FirstRearm {
    /// The end-path window `W` of a run: the time that the child has, from
    /// each frame of the end path, to report new work or to stop. An async
    /// run has its cancel grace and the margin; a thread run the margin. A
    /// refusal has no end path.
    pub fn end_path_window(work: RunWork) -> Self {
        match work {
            RunWork::AsyncTask { grace, .. } => Self::NoEarlierThan(
                Duration::from_micros(grace.get()).saturating_add(SHARED_BACKSTOP_MARGIN),
            ),
            RunWork::ThreadTask { .. } => Self::NoEarlierThan(SHARED_BACKSTOP_MARGIN),
            RunWork::Refusal => Self::Unchanged,
        }
    }

    /// The child applied the stop of an async run: it has the cancel grace
    /// and the margin for its second cancel. A thread run is at its due step
    /// from `cancel_fired` on, so its backstop stays.
    pub fn after_cancel_fired(work: RunWork) -> Self {
        match work {
            RunWork::AsyncTask { grace, .. } => Self::NoEarlierThan(
                Duration::from_micros(grace.get()).saturating_add(SHARED_BACKSTOP_MARGIN),
            ),
            RunWork::ThreadTask { .. } | RunWork::Refusal => Self::Unchanged,
        }
    }
}

/// The child applied the stop of a run (`cancel_fired`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelApplied {
    /// The cause of the stop.
    pub cause: StopCause,
    pub rearm: FirstRearm,
}

impl RunStopReport {
    fn deadline_reported(&self) -> bool {
        match self {
            Self::DeadlineReported
            | Self::SecondCancelReported
            | Self::StuckReported
            | Self::CancelDeadlineReported { .. } => true,
            Self::NotReported
            | Self::LeftoverCancelReported { .. }
            | Self::LeftoverStuckReported { .. }
            | Self::EndPathReported { .. }
            | Self::CancelRequested { .. }
            | Self::CancelReported { .. }
            | Self::CancelSecondReported { .. }
            | Self::CancelStuckReported { .. } => false,
        }
    }

    /// Whether the parent sent a stop to the run, and for which cause. A run
    /// whose deadline or return the child reported first keeps that report.
    pub fn stop_sent(&self) -> RunStopSent {
        match self {
            Self::CancelRequested { cause }
            | Self::CancelReported { cause }
            | Self::CancelSecondReported { cause }
            | Self::CancelStuckReported { cause }
            | Self::CancelDeadlineReported { cause } => RunStopSent::Sent(*cause),
            Self::NotReported
            | Self::DeadlineReported
            | Self::SecondCancelReported
            | Self::StuckReported
            | Self::LeftoverCancelReported { .. }
            | Self::LeftoverStuckReported { .. }
            | Self::EndPathReported { .. } => RunStopSent::NotSent,
        }
    }

    /// Whether the run has no time left: a thread run past its deadline,
    /// an async run that is stuck. A cancelled async run that is not stuck
    /// still has time: it is never a reason to kill its child.
    pub fn out_of_time(&self, kind: SharedChildKind) -> bool {
        match (kind, self) {
            (SharedChildKind::Thread, report) => report.deadline_reported(),
            (
                SharedChildKind::Async,
                Self::StuckReported
                | Self::LeftoverStuckReported { .. }
                | Self::CancelStuckReported { .. },
            ) => true,
            (
                SharedChildKind::Async,
                Self::NotReported
                | Self::DeadlineReported
                | Self::SecondCancelReported
                | Self::LeftoverCancelReported { .. }
                | Self::EndPathReported { .. }
                | Self::CancelRequested { .. }
                | Self::CancelReported { .. }
                | Self::CancelSecondReported { .. }
                | Self::CancelDeadlineReported { .. },
            ) => false,
        }
    }
}

/// From when the timeout of a run on a shared child counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyClock {
    /// The body begins no earlier than this: the send of the run frame, or the
    /// word that the seat of the run is ready.
    From(Instant),
    /// The seat of the run starts. No body runs, so no timeout can have passed.
    HostSeatStarting,
}

/// One run in flight on a shared child. `attached` is what the slot keeps
/// with it (its answer and its runner beat hold); tests attach `()`.
#[derive(Debug)]
pub struct SeatRun<P> {
    pub run: RunRef,
    pub work: RunWork,
    /// From when the timeout of the run counts, as far as the worker knows.
    pub clock: BodyClock,
    pub report: RunStopReport,
    pub attached: P,
}

/// Why a frame about a run breaks the rules of its stop report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutOfTurn {
    /// No run with this number is in flight.
    NoRunInFlight,
    /// The run with this number has another task.
    AnotherTask,
    /// The run has no deadline (a refusal), or its kind has no such step.
    NoSuchStep,
    /// The step does not follow the run's last report.
    StepOutOfOrder,
}

impl fmt::Display for OutOfTurn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            Self::NoRunInFlight => "no run with this number is in flight",
            Self::AnotherTask => "the run with this number has another task",
            Self::NoSuchStep => "the run has no such step",
            Self::StepOutOfOrder => "the step does not follow the run's last report",
        };
        f.write_str(text)
    }
}

/// A frame about a run that breaks the rules of its stop report: a
/// protocol violation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "a frame about run {} (task {}) is out of turn: {why}",
    .run.dispatch.get(),
    .run.task_id
)]
pub struct FrameOutOfTurn {
    pub run: RunRef,
    pub why: OutOfTurn,
}

fn out_of_turn(run: RunRef, why: OutOfTurn) -> FrameOutOfTurn {
    FrameOutOfTurn { run, why }
}

/// A report of a step of the stop of an async run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReportFrame {
    SecondCancel(RunRef),
    RunStuck(RunStuckFrame),
    LeftoverCancel(LeftoverCancelFrame),
    LeftoverStuck(LeftoverStuckFrame),
}

impl StopReportFrame {
    /// The run that the report is about.
    pub fn run(&self) -> RunRef {
        match self {
            Self::SecondCancel(run) => *run,
            Self::RunStuck(frame) => frame.run,
            Self::LeftoverCancel(frame) => frame.run,
            Self::LeftoverStuck(frame) => frame.run,
        }
    }
}

/// What the slot does after a valid stop report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopStep {
    /// Close the child for this reason.
    Close(CloseReason),
    /// Only the run's report changed.
    Recorded,
}

/// What the result frame of a run of a shared child gave.
#[derive(Debug)]
pub enum RunResult<P> {
    /// The run ended: it left the seats, with its end.
    Ended(SeatRun<P>, AttemptEnd),
    /// The child reported a failure of its own worker code for the run
    /// `run` (`detail`): a seat defect. The run stays in flight; the slot
    /// kills the child, and its exit ends every occupant with seat end 25.
    SeatDefect { run: RunRef, detail: FailureDetail },
}

#[cfg(any(test, feature = "test-support"))]
impl<P> RunResult<P> {
    /// The ended run and its end, for a test whose run ends.
    ///
    /// # Panics
    ///
    /// At a seat defect: the test expected the run to end.
    pub fn ended(self) -> (SeatRun<P>, AttemptEnd) {
        match self {
            Self::Ended(seat, end) => (seat, end),
            Self::SeatDefect { run, detail } => {
                panic!("a seat defect of run {run:?}, not an end: {detail:?}")
            }
        }
    }
}

/// How many runs this thread read through [`SeatRuns::iter`], for the count test of the
/// slot.
#[cfg(test)]
pub mod reads_of_runs {
    use std::cell::Cell;

    thread_local! {
        static SO_FAR: Cell<usize> = const { Cell::new(0) };
    }

    pub fn so_far() -> usize {
        SO_FAR.with(Cell::get)
    }

    pub(super) fn one_more() {
        SO_FAR.with(|read| read.set(read.get() + 1));
    }
}

/// How many runs are out of time ([`RunStopReport::out_of_time`]), as a child of
/// each kind counts them. It changes with the report of a run, so the slot asks
/// for it at each frame without a look at every run.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct OutOfTime {
    on_async_seats: usize,
    on_thread_seats: usize,
}

impl OutOfTime {
    fn of(self, kind: SharedChildKind) -> usize {
        match kind {
            SharedChildKind::Async => self.on_async_seats,
            SharedChildKind::Thread => self.on_thread_seats,
        }
    }

    /// Counts a run with `report`, which comes.
    fn add(&mut self, report: &RunStopReport) {
        self.on_async_seats += usize::from(report.out_of_time(SharedChildKind::Async));
        self.on_thread_seats += usize::from(report.out_of_time(SharedChildKind::Thread));
    }

    /// Takes a run with `report`, which was counted, out of the count.
    fn remove(&mut self, report: &RunStopReport) {
        let less = |count: usize, kind| {
            count
                .checked_sub(usize::from(report.out_of_time(kind)))
                .expect("each run out of time is in the count")
        };
        self.on_async_seats = less(self.on_async_seats, SharedChildKind::Async);
        self.on_thread_seats = less(self.on_thread_seats, SharedChildKind::Thread);
    }

    /// Gives a counted run the report `next` in place of `report`.
    fn change(&mut self, report: &mut RunStopReport, next: RunStopReport) {
        self.remove(report);
        self.add(&next);
        *report = next;
    }
}

/// The runs in flight on one shared child, by dispatch number; at most
/// `seats` of them.
#[derive(Debug)]
pub struct SeatRuns<P> {
    seats: NonZeroUsize,
    runs: BTreeMap<DispatchNumber, SeatRun<P>>,
    out_of_time: OutOfTime,
}

impl<P> SeatRuns<P> {
    pub fn new(seats: NonZeroUsize) -> Self {
        Self {
            seats,
            runs: BTreeMap::new(),
            out_of_time: OutOfTime::default(),
        }
    }

    pub fn count(&self) -> usize {
        self.runs.len()
    }

    pub fn has_free_seat(&self) -> bool {
        self.runs.len() < self.seats.get()
    }

    /// Hold a new run. A full table or a number in use is a defect of the
    /// placement: it crashes loud.
    pub fn add(&mut self, run: SeatRun<P>) {
        assert!(
            self.has_free_seat(),
            "run {} placed on a child with no free seat",
            run.run.dispatch.get()
        );
        let dispatch = run.run.dispatch;
        self.out_of_time.add(&run.report);
        let previous = self.runs.insert(dispatch, run);
        assert!(
            previous.is_none(),
            "run {} placed twice on one child",
            dispatch.get()
        );
    }

    pub fn get(&self, dispatch: DispatchNumber) -> Option<&SeatRun<P>> {
        self.runs.get(&dispatch)
    }

    pub fn iter(&self) -> impl Iterator<Item = &SeatRun<P>> {
        let runs = self.runs.values();
        #[cfg(test)]
        let runs = runs.inspect(|_run| reads_of_runs::one_more());
        runs
    }

    /// What the slot keeps with each run, to change. The stop reports
    /// change only through the frame rules.
    pub fn attached_mut(&mut self) -> impl Iterator<Item = &mut P> {
        self.runs.values_mut().map(|seat| &mut seat.attached)
    }

    /// The work of each run, and what the slot keeps with it, to change.
    pub fn attached_with_work(&mut self) -> impl Iterator<Item = (RunWork, &mut P)> {
        self.runs
            .values_mut()
            .map(|seat| (seat.work, &mut seat.attached))
    }

    /// What the slot keeps with run `dispatch`, to change.
    pub fn attached_of(&mut self, dispatch: DispatchNumber) -> Option<&mut P> {
        self.runs.get_mut(&dispatch).map(|seat| &mut seat.attached)
    }

    /// Drop every run, and return them in dispatch order.
    pub fn drain(&mut self) -> Vec<SeatRun<P>> {
        self.out_of_time = OutOfTime::default();
        std::mem::take(&mut self.runs).into_values().collect()
    }

    pub fn task_ids(&self) -> Vec<Uuid> {
        self.runs.values().map(|seat| seat.run.task_id).collect()
    }

    /// How many runs have no time left.
    pub fn out_of_time(&self, kind: SharedChildKind) -> usize {
        self.out_of_time.of(kind)
    }

    /// Whether a run is in flight and no run has time left.
    pub fn all_out_of_time(&self, kind: SharedChildKind) -> bool {
        !self.runs.is_empty() && self.out_of_time(kind) == self.runs.len()
    }

    /// The run `run` of `runs`, to change.
    fn checked(
        runs: &mut BTreeMap<DispatchNumber, SeatRun<P>>,
        run: RunRef,
    ) -> Result<&mut SeatRun<P>, FrameOutOfTurn> {
        match runs.get_mut(&run.dispatch) {
            None => Err(out_of_turn(run, OutOfTurn::NoRunInFlight)),
            Some(seat) if seat.run.task_id != run.task_id => {
                Err(out_of_turn(run, OutOfTurn::AnotherTask))
            }
            Some(seat) => Ok(seat),
        }
    }

    /// End the run of a result frame, and give its end (Python `_end_run`).
    /// A timeout end is valid only for a run with a deadline whose body did
    /// not return first. The timeout of an async run records how it ended
    /// after its cancel signal. A run end that the child reports as a
    /// failure of its own worker code is a seat defect: the run stays in
    /// flight, and the exit of the child that the slot kills ends it.
    pub fn end_run(&mut self, frame: SharedResultFrame) -> Result<RunResult<P>, FrameOutOfTurn> {
        let seat = Self::checked(&mut self.runs, frame.run)?;
        let end = match (frame.end, &seat.report, seat.work) {
            (SeatEnd::Finished(end), _, _) => match AttemptEnd::reported(end, frame.started_at) {
                ReportedEnd::Attempt(end) => end,
                ReportedEnd::SeatDefect(detail) => {
                    return Ok(RunResult::SeatDefect {
                        run: frame.run,
                        detail,
                    })
                }
            },
            (SeatEnd::Cancelled(body), report, _) => {
                cancelled_end_of(body, report, frame.started_at)
                    .ok_or(out_of_turn(frame.run, OutOfTurn::StepOutOfOrder))?
            }
            (
                SeatEnd::TimedOut,
                RunStopReport::LeftoverCancelReported { .. }
                | RunStopReport::LeftoverStuckReported { .. },
                _,
            )
            | (SeatEnd::TimedOut, _, RunWork::Refusal) => {
                return Err(out_of_turn(frame.run, OutOfTurn::NoSuchStep))
            }
            (
                SeatEnd::TimedOut,
                RunStopReport::EndPathReported { .. }
                | RunStopReport::CancelReported { .. }
                | RunStopReport::CancelSecondReported { .. }
                | RunStopReport::CancelStuckReported { .. }
                | RunStopReport::CancelDeadlineReported { .. },
                _,
            ) => return Err(out_of_turn(frame.run, OutOfTurn::StepOutOfOrder)),
            (SeatEnd::TimedOut, report, RunWork::AsyncTask { timeout, .. }) => {
                AttemptEnd::TimedOut {
                    timeout,
                    retry: retry_after_timeout(report),
                    cancel: TimeoutCancel::Ended(cancel_end_of(report)),
                    seen: TimeoutSeen::ReportedByChild {
                        start: frame.started_at,
                    },
                }
            }
            (SeatEnd::TimedOut, report, RunWork::ThreadTask { timeout }) => AttemptEnd::TimedOut {
                timeout,
                retry: retry_after_timeout(report),
                cancel: TimeoutCancel::NoSignal,
                seen: TimeoutSeen::ReportedByChild {
                    start: frame.started_at,
                },
            },
        };
        let seat = self
            .runs
            .remove(&frame.run.dispatch)
            .expect("the run was found in flight just above");
        self.out_of_time.remove(&seat.report);
        Ok(RunResult::Ended(seat, end))
    }

    /// Mark that the deadline of a run fired (Python `_note_deadline`).
    /// Returns its timeout, for the log. A deadline that fired in the child
    /// before it read an operator cancel is the deadline report; a thread
    /// run that the child applied the cancel to runs on past its deadline.
    pub fn note_deadline(&mut self, run: RunRef) -> Result<TaskTimeoutMicros, FrameOutOfTurn> {
        let seat = Self::checked(&mut self.runs, run)?;
        let (timeout, report) = match (seat.work, &seat.report) {
            (
                RunWork::AsyncTask { timeout, .. } | RunWork::ThreadTask { timeout },
                RunStopReport::NotReported | RunStopReport::CancelRequested { .. },
            ) => (timeout, RunStopReport::DeadlineReported),
            (RunWork::ThreadTask { timeout }, RunStopReport::CancelReported { cause }) => (
                timeout,
                RunStopReport::CancelDeadlineReported { cause: *cause },
            ),
            (RunWork::Refusal, _) => return Err(out_of_turn(run, OutOfTurn::NoSuchStep)),
            (RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. }, _) => {
                return Err(out_of_turn(run, OutOfTurn::StepOutOfOrder))
            }
        };
        self.out_of_time.change(&mut seat.report, report);
        Ok(timeout)
    }

    /// Note a stop for `cause` routed to run `dispatch`: a run of task code
    /// whose stop is not reported gets `cancel_run`, and its report is
    /// `CancelRequested` with the cause. A run that ended before the route is
    /// not in flight: `Skip`.
    pub fn note_cancel_sent(&mut self, dispatch: DispatchNumber, cause: StopCause) -> CancelSend {
        let Some(seat) = self.runs.get_mut(&dispatch) else {
            return CancelSend::Skip;
        };
        match (seat.work, &seat.report) {
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::NotReported,
            ) => {
                let report = RunStopReport::CancelRequested { cause };
                self.out_of_time.change(&mut seat.report, report);
                CancelSend::Send(seat.run)
            }
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::EndPathReported { .. },
            ) => {
                let report = RunStopReport::CancelRequested { cause };
                self.out_of_time.change(&mut seat.report, report);
                CancelSend::SendAfterEndPath {
                    run: seat.run,
                    rearm: FirstRearm::end_path_window(seat.work),
                }
            }
            (RunWork::Refusal, _)
            | (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::DeadlineReported
                | RunStopReport::SecondCancelReported
                | RunStopReport::StuckReported
                | RunStopReport::LeftoverCancelReported { .. }
                | RunStopReport::LeftoverStuckReported { .. }
                | RunStopReport::CancelRequested { .. }
                | RunStopReport::CancelReported { .. }
                | RunStopReport::CancelSecondReported { .. }
                | RunStopReport::CancelStuckReported { .. }
                | RunStopReport::CancelDeadlineReported { .. },
            ) => CancelSend::Skip,
        }
    }

    /// Mark that the child applied the stop of a run (`cancel_fired`), and
    /// give the cause of that stop and the move of the first backstop. Valid
    /// only after the parent sent it.
    pub fn note_cancel_fired(&mut self, run: RunRef) -> Result<CancelApplied, FrameOutOfTurn> {
        let seat = Self::checked(&mut self.runs, run)?;
        match (seat.work, &seat.report) {
            (RunWork::Refusal, _) => Err(out_of_turn(run, OutOfTurn::NoSuchStep)),
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::CancelRequested { cause },
            ) => {
                let cause = *cause;
                let report = RunStopReport::CancelReported { cause };
                self.out_of_time.change(&mut seat.report, report);
                Ok(CancelApplied {
                    cause,
                    rearm: FirstRearm::after_cancel_fired(seat.work),
                })
            }
            (RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. }, _) => {
                Err(out_of_turn(run, OutOfTurn::StepOutOfOrder))
            }
        }
    }

    /// Record the end-path progress of a run (`end_progress`), and give the
    /// move of its first backstop. A run in `NotReported` or in
    /// `EndPathReported` with a smaller count moves to `EndPathReported`. A
    /// frame that crossed the cancel of the parent (`CancelRequested`) is
    /// accepted and moves nothing: the cancel gave the run its window. Every
    /// other report, a count that is not larger, and a refusal are out of
    /// turn.
    pub fn note_end_progress(
        &mut self,
        frame: &EndProgressFrame,
    ) -> Result<FirstRearm, FrameOutOfTurn> {
        let seat = Self::checked(&mut self.runs, frame.run)?;
        match (seat.work, &seat.report) {
            (RunWork::Refusal, _) => Err(out_of_turn(frame.run, OutOfTurn::NoSuchStep)),
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::NotReported,
            ) => {
                let report = RunStopReport::EndPathReported { work: frame.work };
                self.out_of_time.change(&mut seat.report, report);
                Ok(FirstRearm::end_path_window(seat.work))
            }
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::EndPathReported { work: previous },
            ) => match frame.work > *previous {
                true => {
                    let report = RunStopReport::EndPathReported { work: frame.work };
                    self.out_of_time.change(&mut seat.report, report);
                    Ok(FirstRearm::end_path_window(seat.work))
                }
                false => Err(out_of_turn(frame.run, OutOfTurn::StepOutOfOrder)),
            },
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::CancelRequested { .. },
            ) => Ok(FirstRearm::Unchanged),
            (
                RunWork::AsyncTask { .. } | RunWork::ThreadTask { .. },
                RunStopReport::DeadlineReported
                | RunStopReport::SecondCancelReported
                | RunStopReport::StuckReported
                | RunStopReport::LeftoverCancelReported { .. }
                | RunStopReport::LeftoverStuckReported { .. }
                | RunStopReport::CancelReported { .. }
                | RunStopReport::CancelSecondReported { .. }
                | RunStopReport::CancelStuckReported { .. }
                | RunStopReport::CancelDeadlineReported { .. },
            ) => Err(out_of_turn(frame.run, OutOfTurn::StepOutOfOrder)),
        }
    }

    /// Record how the start of the seat of a thread run stands at `now`
    /// (`host_seat`), and give the move of its first backstop. `Starting` comes
    /// once and before `Ready`. A frame that crossed the stop of the parent
    /// (`CancelRequested`) counts too. Any other report says that the body ran
    /// already, so the frame is out of turn.
    pub fn note_host_seat(
        &mut self,
        run: RunRef,
        report: HostSeatReport,
        now: Instant,
    ) -> Result<FirstRearm, FrameOutOfTurn> {
        let seat = Self::checked(&mut self.runs, run)?;
        match seat.work {
            RunWork::ThreadTask { .. } => {}
            RunWork::AsyncTask { .. } | RunWork::Refusal => {
                return Err(out_of_turn(run, OutOfTurn::NoSuchStep))
            }
        }
        match &seat.report {
            RunStopReport::NotReported | RunStopReport::CancelRequested { .. } => {}
            RunStopReport::DeadlineReported
            | RunStopReport::SecondCancelReported
            | RunStopReport::StuckReported
            | RunStopReport::LeftoverCancelReported { .. }
            | RunStopReport::LeftoverStuckReported { .. }
            | RunStopReport::EndPathReported { .. }
            | RunStopReport::CancelReported { .. }
            | RunStopReport::CancelSecondReported { .. }
            | RunStopReport::CancelStuckReported { .. }
            | RunStopReport::CancelDeadlineReported { .. } => {
                return Err(out_of_turn(run, OutOfTurn::StepOutOfOrder))
            }
        }
        let whole_run = first_backstop(seat.work);
        match (seat.clock, report) {
            (BodyClock::From(_), HostSeatReport::Starting) => {
                seat.clock = BodyClock::HostSeatStarting;
                Ok(FirstRearm::NoEarlierThan(HOST_SEAT_START_BOUND + whole_run))
            }
            (BodyClock::HostSeatStarting, HostSeatReport::Ready) => {
                seat.clock = BodyClock::From(now);
                Ok(FirstRearm::NoEarlierThan(whole_run))
            }
            (BodyClock::From(_), HostSeatReport::Ready)
            | (BodyClock::HostSeatStarting, HostSeatReport::Starting) => {
                Err(out_of_turn(run, OutOfTurn::StepOutOfOrder))
            }
        }
    }

    /// The body of an async run has `left` of its timeout from now on
    /// (`deadline_moved`): gives the move of the first backstop of the run.
    ///
    /// The frame can cross the stop of the parent (`CancelRequested`): then the time
    /// of the stop counts, and the frame moves nothing. It can come after
    /// `end_progress`, which the child writes before its other frames: the body
    /// returned, and the frame moves nothing. Any other report comes after the end of
    /// the timeout or after a stop that the child applied, so the frame is out of
    /// turn.
    pub fn note_deadline_moved(
        &mut self,
        frame: &DeadlineMovedFrame,
    ) -> Result<FirstRearm, FrameOutOfTurn> {
        let run = frame.run;
        let left = Duration::from_micros(frame.left.get());
        let seat = Self::checked(&mut self.runs, run)?;
        let grace = match seat.work {
            RunWork::AsyncTask { grace, .. } => Duration::from_micros(grace.get()),
            RunWork::ThreadTask { .. } | RunWork::Refusal => {
                return Err(out_of_turn(run, OutOfTurn::NoSuchStep))
            }
        };
        match &seat.report {
            RunStopReport::NotReported => Ok(FirstRearm::NoEarlierThan(
                left + grace + SHARED_BACKSTOP_MARGIN,
            )),
            RunStopReport::CancelRequested { .. } | RunStopReport::EndPathReported { .. } => {
                Ok(FirstRearm::Unchanged)
            }
            RunStopReport::DeadlineReported
            | RunStopReport::SecondCancelReported
            | RunStopReport::StuckReported
            | RunStopReport::LeftoverCancelReported { .. }
            | RunStopReport::LeftoverStuckReported { .. }
            | RunStopReport::CancelReported { .. }
            | RunStopReport::CancelSecondReported { .. }
            | RunStopReport::CancelStuckReported { .. }
            | RunStopReport::CancelDeadlineReported { .. } => {
                Err(out_of_turn(run, OutOfTurn::StepOutOfOrder))
            }
        }
    }

    /// Record a step of the stop of an async run (Python
    /// `_note_stop_report`).
    pub fn note_stop_report(
        &mut self,
        frame: &StopReportFrame,
    ) -> Result<StopStep, FrameOutOfTurn> {
        let run = frame.run();
        let seat = Self::checked(&mut self.runs, run)?;
        match seat.work {
            RunWork::AsyncTask { .. } => {}
            RunWork::ThreadTask { .. } | RunWork::Refusal => {
                return Err(out_of_turn(run, OutOfTurn::NoSuchStep))
            }
        }
        let (report, step) = match (frame, &seat.report) {
            (StopReportFrame::SecondCancel(_), RunStopReport::DeadlineReported) => (
                RunStopReport::SecondCancelReported,
                StopStep::Close(CloseReason::SecondCancel),
            ),
            (StopReportFrame::RunStuck(_), RunStopReport::SecondCancelReported) => (
                RunStopReport::StuckReported,
                StopStep::Close(CloseReason::AtDeadline { culprit: run }),
            ),
            (StopReportFrame::SecondCancel(_), RunStopReport::CancelReported { cause }) => (
                RunStopReport::CancelSecondReported { cause: *cause },
                StopStep::Close(CloseReason::SecondCancel),
            ),
            (StopReportFrame::RunStuck(_), RunStopReport::CancelSecondReported { cause }) => (
                RunStopReport::CancelStuckReported { cause: *cause },
                StopStep::Close(CloseReason::SecondCancel),
            ),
            (
                StopReportFrame::LeftoverCancel(cancel),
                RunStopReport::NotReported
                | RunStopReport::EndPathReported { .. }
                | RunStopReport::CancelRequested { .. },
            ) => (
                RunStopReport::LeftoverCancelReported {
                    returned: BodyReturn {
                        end: cancel.returned.clone(),
                        started_at: cancel.started_at,
                    },
                },
                StopStep::Close(CloseReason::LeftoverWork),
            ),
            (
                StopReportFrame::LeftoverStuck(stuck),
                RunStopReport::LeftoverCancelReported { .. },
            ) => (
                RunStopReport::LeftoverStuckReported {
                    returned: BodyReturn {
                        end: stuck.returned.clone(),
                        started_at: stuck.started_at,
                    },
                },
                StopStep::Recorded,
            ),
            (
                StopReportFrame::SecondCancel(_)
                | StopReportFrame::RunStuck(_)
                | StopReportFrame::LeftoverCancel(_)
                | StopReportFrame::LeftoverStuck(_),
                _,
            ) => return Err(out_of_turn(run, OutOfTurn::StepOutOfOrder)),
        };
        self.out_of_time.change(&mut seat.report, report);
        Ok(step)
    }

    /// The blocked loop that `frame` reports (Python
    /// `_kill_for_blocked_loop`). The holder is the one that the child names,
    /// also when its run or its wake-up ended before the report was read: its
    /// neighbours are the neighbours of a known culprit. A report that names a
    /// run in flight with another task is out of turn. Pure.
    pub fn blocked_loop(&self, frame: LoopBlockedFrame) -> Result<BlockedLoop, FrameOutOfTurn> {
        let holder = match frame.culprit {
            LoopCulprit::Run(run) => match self.runs.get(&run.dispatch) {
                Some(seat) if seat.run.task_id != run.task_id => {
                    return Err(out_of_turn(run, OutOfTurn::AnotherTask))
                }
                Some(_) | None => LoopHolder::Run(run),
            },
            LoopCulprit::WakeUp {
                workflow_run_id, ..
            } => LoopHolder::WakeUp { workflow_run_id },
            LoopCulprit::Unknown => LoopHolder::Unknown,
        };
        Ok(BlockedLoop {
            holder,
            blocked_micros: frame.blocked_micros,
            location: frame.location,
        })
    }
}

// ---------------------------------------------------------------------------
// The service of a shared child
// ---------------------------------------------------------------------------

/// Why a shared child takes no new task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    TaskCount,
    MemoryLimit,
    PoolStopping,
    SecondCancel,
    LoopBlocked,
    LeftoverWork,
    /// The parent sent the stop of a lost claim to the thread run `run`. A
    /// thread cannot be stopped, so the child takes no new task, and is
    /// killed once no task in it has time left, as at a deadline.
    ClaimLost {
        run: RunRef,
    },
    /// A thread run passed its deadline, or an async run was reported
    /// stuck: `culprit` retries isolated at the kill.
    AtDeadline {
        culprit: RunRef,
    },
    /// The wake-up of `workflow_run_id` did not stop within its cancel
    /// grace: it is stuck, and the child drains.
    WakeUpStuck {
        workflow_run_id: Uuid,
    },
    /// The child said that it ends itself (its core stopped after a panic
    /// of a core task): no new run goes to it and it follows the slot rule
    /// of a closed child.
    EndsItself,
}

impl fmt::Display for CloseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TaskCount => f.write_str("the task limit per child was reached"),
            Self::MemoryLimit => f.write_str("the memory limit was reached"),
            Self::PoolStopping => f.write_str("the worker is stopping"),
            Self::SecondCancel => f.write_str("a task needed a second cancel"),
            Self::LoopBlocked => f.write_str("a task blocked the event loop"),
            Self::LeftoverWork => {
                f.write_str("work that a task left after its return needed a cancel")
            }
            Self::ClaimLost { run } => write!(
                f,
                "task {} lost its claim, and a thread cannot be stopped",
                run.task_id
            ),
            Self::AtDeadline { culprit } => {
                write!(f, "task {} closed it at its deadline", culprit.task_id)
            }
            Self::WakeUpStuck { workflow_run_id } => write!(
                f,
                "the wake-up of workflow run {workflow_run_id} did not stop within its cancel grace"
            ),
            Self::EndsItself => f.write_str("the child ends itself (its core stopped)"),
        }
    }
}

/// Whether a shared child takes new tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildService {
    Open,
    /// Its runs finish in their own time, or it is killed once no run has
    /// time left; then it retires.
    Closing(CloseReason),
}

/// The run that closed a child at its deadline, if one did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseCulprit {
    Named(RunRef),
    NotNamed,
}

impl ChildService {
    /// Close for the stop of a run, or a blocked loop. A child closed at a
    /// deadline keeps that reason and its culprit.
    pub fn close_for_stop(&mut self, reason: CloseReason) {
        match self {
            Self::Closing(CloseReason::AtDeadline { .. }) => {}
            Self::Open | Self::Closing(_) => *self = Self::Closing(reason),
        }
    }

    /// Close a thread child at the first deadline it reports: a thread
    /// cannot be cancelled. An async child cancelled its run and stays.
    pub fn close_at_deadline(&mut self, kind: SharedChildKind, culprit: RunRef) {
        match kind {
            SharedChildKind::Async => {}
            SharedChildKind::Thread => self.close_for_stop(CloseReason::AtDeadline { culprit }),
        }
    }

    /// Close a thread child when the parent sends the stop of a lost claim
    /// to its run `run`: a thread cannot be stopped, so the child takes no
    /// new task. An async child stays open: it closes after the cancel
    /// rounds of the run, as at a deadline.
    pub fn close_at_lost_claim(&mut self, kind: SharedChildKind, run: RunRef) {
        match kind {
            SharedChildKind::Async => {}
            SharedChildKind::Thread => self.close_for_stop(CloseReason::ClaimLost { run }),
        }
    }

    /// Close an open child that reached a recycle limit.
    pub fn close_after_task(&mut self, recycle: Recycle) {
        match (*self, recycle) {
            (Self::Open, Recycle::Close(reason)) => *self = Self::Closing(reason),
            (Self::Open, Recycle::ServeOn) | (Self::Closing(_), _) => {}
        }
    }

    /// Close an open child when the pool stops or fails.
    pub fn close_for_pool_stop(&mut self) {
        match self {
            Self::Open => *self = Self::Closing(CloseReason::PoolStopping),
            Self::Closing(_) => {}
        }
    }

    pub fn close_culprit(self) -> CloseCulprit {
        match self {
            Self::Closing(CloseReason::AtDeadline { culprit }) => CloseCulprit::Named(culprit),
            Self::Open | Self::Closing(_) => CloseCulprit::NotNamed,
        }
    }
}

// ---------------------------------------------------------------------------
// Ends at a lost or killed child
// ---------------------------------------------------------------------------

/// A lost child whose exit the worker saw: the verdicts apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeenLoss(ChildLost);

/// Whether the exit of a lost child was seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LossSight {
    Seen(SeenLoss),
    /// The child may still run its occupants: they wait for the exit
    /// ([`super::unseen_exit`]).
    NotSeen(ChildLost),
}

impl LossSight {
    pub fn of(lost: ChildLost) -> Self {
        match lost.exit {
            ChildExit::Reaped(_) | ChildExit::ReapedElsewhere => Self::Seen(SeenLoss(lost)),
            ChildExit::ExitUnknown => Self::NotSeen(lost),
        }
    }
}

/// Whether the deadline of a run had passed (Python `_deadline_state`):
/// the child reported it, or, for a thread run, `timeout` passed since the send, or
/// since the seat of the run was ready. The run that
/// closed its child at its deadline and a run reported stuck are the
/// culprit.
pub fn deadline_state<P>(seat: &SeatRun<P>, closer: CloseCulprit, now: Instant) -> DeadlineState {
    if let CloseCulprit::Named(culprit) = closer {
        if culprit.dispatch == seat.run.dispatch {
            return DeadlineState::Culprit;
        }
    }
    match (&seat.report, seat.work) {
        (RunStopReport::StuckReported, _) => DeadlineState::Culprit,
        (
            RunStopReport::DeadlineReported
            | RunStopReport::SecondCancelReported
            | RunStopReport::CancelDeadlineReported { .. },
            _,
        ) => DeadlineState::Passed,
        (
            RunStopReport::LeftoverCancelReported { .. }
            | RunStopReport::LeftoverStuckReported { .. }
            | RunStopReport::EndPathReported { .. },
            _,
        ) => DeadlineState::Pending,
        (
            RunStopReport::NotReported
            | RunStopReport::CancelRequested { .. }
            | RunStopReport::CancelReported { .. }
            | RunStopReport::CancelSecondReported { .. }
            | RunStopReport::CancelStuckReported { .. },
            RunWork::ThreadTask { timeout },
        ) => match seat.clock {
            BodyClock::From(begin) if now >= begin + Duration::from_micros(timeout.get()) => {
                DeadlineState::Passed
            }
            BodyClock::From(_) | BodyClock::HostSeatStarting => DeadlineState::Pending,
        },
        (
            RunStopReport::NotReported
            | RunStopReport::CancelRequested { .. }
            | RunStopReport::CancelReported { .. }
            | RunStopReport::CancelSecondReported { .. }
            | RunStopReport::CancelStuckReported { .. },
            // Only the child knows how long the body of an async run waited for its
            // begin, so its report says that the timeout passed. The backstop reads
            // no clock of the body, so it finds a child that is frozen all the same.
            RunWork::AsyncTask { .. } | RunWork::Refusal,
        ) => DeadlineState::Pending,
    }
}

/// Where the retry of a run that its child ended as a timeout runs: an
/// isolated child for a run reported stuck, else its class. Pure.
fn retry_after_timeout(report: &RunStopReport) -> RetryPlacement {
    match report {
        RunStopReport::StuckReported => RetryPlacement::Isolated,
        RunStopReport::NotReported
        | RunStopReport::DeadlineReported
        | RunStopReport::SecondCancelReported
        | RunStopReport::LeftoverCancelReported { .. }
        | RunStopReport::LeftoverStuckReported { .. }
        | RunStopReport::EndPathReported { .. }
        | RunStopReport::CancelRequested { .. }
        | RunStopReport::CancelReported { .. }
        | RunStopReport::CancelSecondReported { .. }
        | RunStopReport::CancelStuckReported { .. }
        | RunStopReport::CancelDeadlineReported { .. } => RetryPlacement::SameClass,
    }
}

/// How an async run that its child ended as a timeout ended: within the
/// grace after the cancel signal, or dropped after the grace. The child sends
/// `second_cancel` only when the run is alive after the grace, so the report
/// names it. A run that returned before its deadline never ends as a
/// timeout ([`SeatRuns::end_run`] refuses it first): a defect. Pure.
fn cancel_end_of(report: &RunStopReport) -> CancelEnd {
    match report {
        RunStopReport::NotReported
        | RunStopReport::DeadlineReported
        | RunStopReport::CancelRequested { .. } => CancelEnd::ReturnedAfterSignal,
        RunStopReport::SecondCancelReported | RunStopReport::StuckReported => {
            CancelEnd::DroppedAfterGrace
        }
        RunStopReport::LeftoverCancelReported { .. }
        | RunStopReport::LeftoverStuckReported { .. }
        | RunStopReport::EndPathReported { .. } => {
            unreachable!("a run that returned before its deadline has no cancel end ({report:?})")
        }
        RunStopReport::CancelReported { .. }
        | RunStopReport::CancelSecondReported { .. }
        | RunStopReport::CancelStuckReported { .. }
        | RunStopReport::CancelDeadlineReported { .. } => unreachable!(
            "a run that its child cancelled for a stop never ends as a timeout ({report:?})"
        ),
    }
}

/// The end of a run that its child reported `cancelled` with `body`, by its
/// report: for an operator cancel, dropped after the grace when the child
/// sent the second cancel after `cancel_fired`; for a lost claim, the end of
/// the stopped run with its start. `None` when the child reported no
/// `cancel_fired` for the run: the frame is out of turn. Pure.
fn cancelled_end_of(
    body: CancelledBody,
    report: &RunStopReport,
    start: AttemptStart,
) -> Option<AttemptEnd> {
    let (dropped, cause) = match report {
        RunStopReport::CancelReported { cause }
        | RunStopReport::CancelDeadlineReported { cause } => {
            (SecondCancelAfterSignal::NotSent, *cause)
        }
        RunStopReport::CancelSecondReported { cause }
        | RunStopReport::CancelStuckReported { cause } => (SecondCancelAfterSignal::Sent, *cause),
        RunStopReport::NotReported
        | RunStopReport::DeadlineReported
        | RunStopReport::SecondCancelReported
        | RunStopReport::StuckReported
        | RunStopReport::LeftoverCancelReported { .. }
        | RunStopReport::LeftoverStuckReported { .. }
        | RunStopReport::EndPathReported { .. }
        | RunStopReport::CancelRequested { .. } => return None,
    };
    Some(match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => {
            AttemptEnd::Cancelled(CancelledEnd::reported(body, dropped, start))
        }
        StopCause::ClaimLost => AttemptEnd::ClaimLost(LostClaimEnd::ReportedByChild { start }),
    })
}

// ---------------------------------------------------------------------------
// Backstops
// ---------------------------------------------------------------------------

/// How long after its send the parent checks a run that has not ended: the
/// due step of its stop (the deadline of a thread run; the deadline and the
/// cancel grace of an async run) and the margin. A refusal has no stop.
pub fn first_backstop(work: RunWork) -> Duration {
    match work {
        RunWork::AsyncTask { timeout, grace } => {
            Duration::from_micros(timeout.get().saturating_add(grace.get()))
                + SHARED_BACKSTOP_MARGIN
        }
        RunWork::ThreadTask { timeout } => {
            Duration::from_micros(timeout.get()) + SHARED_BACKSTOP_MARGIN
        }
        RunWork::Refusal => SHARED_REFUSAL_BACKSTOP,
    }
}

/// Whether the child reported the step of the stop that is due at the first
/// backstop: the deadline of a thread run, also after a stop, and the second
/// cancel of an async run (a leftover cancel counts the same). A refusal
/// reports none, so its backstop always kills.
pub fn due_step_reported(work: RunWork, report: &RunStopReport) -> bool {
    match (work, report) {
        (RunWork::ThreadTask { .. }, report) => report.deadline_reported(),
        (
            RunWork::AsyncTask { .. },
            RunStopReport::SecondCancelReported
            | RunStopReport::StuckReported
            | RunStopReport::LeftoverCancelReported { .. }
            | RunStopReport::LeftoverStuckReported { .. }
            | RunStopReport::CancelSecondReported { .. }
            | RunStopReport::CancelStuckReported { .. },
        ) => true,
        (
            RunWork::AsyncTask { .. },
            RunStopReport::NotReported
            | RunStopReport::DeadlineReported
            | RunStopReport::EndPathReported { .. }
            | RunStopReport::CancelRequested { .. }
            | RunStopReport::CancelReported { .. }
            | RunStopReport::CancelDeadlineReported { .. },
        ) => false,
        (RunWork::Refusal, _) => false,
    }
}

/// Whether the child reported an async run stuck, after its second cancel
/// or after the cancel of the work it left.
pub fn stuck_step_reported(report: &RunStopReport) -> bool {
    match report {
        RunStopReport::StuckReported
        | RunStopReport::LeftoverStuckReported { .. }
        | RunStopReport::CancelStuckReported { .. } => true,
        RunStopReport::NotReported
        | RunStopReport::DeadlineReported
        | RunStopReport::SecondCancelReported
        | RunStopReport::LeftoverCancelReported { .. }
        | RunStopReport::EndPathReported { .. }
        | RunStopReport::CancelRequested { .. }
        | RunStopReport::CancelReported { .. }
        | RunStopReport::CancelSecondReported { .. }
        | RunStopReport::CancelDeadlineReported { .. } => false,
    }
}

/// What a backstop that came due decides for its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackstopStep {
    /// The child is frozen: kill it, bound to this run.
    KillChild,
    /// The step was reported; check this async run again at
    /// [`SHARED_STUCK_BACKSTOP`] from now.
    CheckStuckLater,
    /// The step was reported; the run keeps its seat until it ends or its
    /// child is killed.
    WaitForEnd,
}

/// Where the backstop of a run stands. A backstop that came due and would
/// kill the child first holds for the frames of the child that are arriving
/// ([`ReceptionHold`]); a re-arm, a reported due step or a new backstop
/// clears the hold (H9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backstop {
    First { at: Instant, hold: ReceptionHold },
    Stuck { at: Instant, hold: ReceptionHold },
    Done,
}

impl Backstop {
    pub fn after_send(work: RunWork, sent_at: Instant) -> Self {
        Self::First {
            at: sent_at + first_backstop(work),
            hold: ReceptionHold::NotHeld,
        }
    }

    /// When the slot checks this backstop next, if it waits: the due time,
    /// or the next check time of its hold, which is later than the check
    /// that set it.
    pub fn due_at(self) -> Option<Instant> {
        match self {
            Self::First { at, hold } | Self::Stuck { at, hold } => Some(hold.check_time(at)),
            Self::Done => None,
        }
    }

    /// Whether this backstop came due and waits for the frames of the child. Pure.
    pub fn is_held(self) -> bool {
        match self {
            Self::First { hold, .. } | Self::Stuck { hold, .. } => match hold {
                ReceptionHold::NotHeld => false,
                ReceptionHold::HeldForFrame { .. } | ReceptionHold::HeldForGap { .. } => true,
            },
            Self::Done => false,
        }
    }

    /// The first backstop moved by `rearm` at `now` (T1, T2, T6, T8): due no
    /// earlier than the new time, and with no hold. A backstop that is not
    /// the first one stays.
    pub fn rearmed(self, rearm: FirstRearm, now: Instant) -> Self {
        match (self, rearm) {
            (Self::First { at, .. }, FirstRearm::NoEarlierThan(window)) => Self::First {
                at: at.max(now + window),
                hold: ReceptionHold::NotHeld,
            },
            (Self::First { .. } | Self::Stuck { .. } | Self::Done, FirstRearm::Unchanged)
            | (Self::Stuck { .. } | Self::Done, FirstRearm::NoEarlierThan(_)) => self,
        }
    }

    /// This backstop of a run with `work`, after this process stood still
    /// until `now`. The child stood still too, and each step of a stop that
    /// came due meanwhile starts now in it. So the backstop is due no earlier
    /// than its whole window from now, and with no hold.
    pub fn after_stand_still(self, work: RunWork, now: Instant) -> Self {
        match self {
            Self::First { at, .. } => {
                let window = match FirstRearm::end_path_window(work) {
                    FirstRearm::NoEarlierThan(window) => window,
                    FirstRearm::Unchanged => SHARED_REFUSAL_BACKSTOP,
                };
                Self::First {
                    at: at.max(now + window),
                    hold: ReceptionHold::NotHeld,
                }
            }
            Self::Stuck { at, .. } => Self::Stuck {
                at: at.max(now + SHARED_STUCK_BACKSTOP),
                hold: ReceptionHold::NotHeld,
            },
            Self::Done => Self::Done,
        }
    }

    fn with_hold(self, hold: ReceptionHold) -> Self {
        match self {
            Self::First { at, .. } => Self::First { at, hold },
            Self::Stuck { at, .. } => Self::Stuck { at, hold },
            Self::Done => Self::Done,
        }
    }
}

/// The decision of a backstop that came due for a run with `work` and
/// `report` (Python `backstop_kill`, `stuck_backstop_kill`).
pub fn backstop_step(backstop: Backstop, work: RunWork, report: &RunStopReport) -> BackstopStep {
    match (backstop, work) {
        (Backstop::First { .. }, _) if !due_step_reported(work, report) => BackstopStep::KillChild,
        (Backstop::First { .. }, RunWork::AsyncTask { .. }) => BackstopStep::CheckStuckLater,
        (Backstop::First { .. }, RunWork::ThreadTask { .. } | RunWork::Refusal) => {
            BackstopStep::WaitForEnd
        }
        (Backstop::Stuck { .. }, _) => match stuck_step_reported(report) {
            true => BackstopStep::WaitForEnd,
            false => BackstopStep::KillChild,
        },
        (Backstop::Done, _) => BackstopStep::WaitForEnd,
    }
}

/// What the slot does with a backstop that came due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DueCheck {
    /// The child is frozen: kill it, bound to this run.
    KillChild,
    /// Keep this backstop for the run: held, checked again later, or done.
    Next(Backstop),
}

/// Decide a backstop that came due at `now` for a run with `work` and
/// `report`, with the reception of its child as `reception`. A due step that
/// is reported moves the backstop on (`backstop_step`, and the hold is
/// cleared). A backstop that would kill first holds for the frame that the
/// child is writing and for one gap behind it, once per due time
/// ([`hold_check`]); it kills when the hold does not apply or is spent.
pub fn check_due_backstop(
    backstop: Backstop,
    work: RunWork,
    report: &RunStopReport,
    reception: Reception,
    now: Instant,
) -> DueCheck {
    let hold = match backstop {
        Backstop::First { hold, .. } | Backstop::Stuck { hold, .. } => hold,
        Backstop::Done => return DueCheck::Next(Backstop::Done),
    };
    match backstop_step(backstop, work, report) {
        BackstopStep::KillChild => match hold_check(hold, reception, now) {
            HoldVerdict::Hold(held) => DueCheck::Next(backstop.with_hold(held)),
            HoldVerdict::Spent => DueCheck::KillChild,
        },
        BackstopStep::CheckStuckLater => DueCheck::Next(Backstop::Stuck {
            at: now + SHARED_STUCK_BACKSTOP,
            hold: ReceptionHold::NotHeld,
        }),
        BackstopStep::WaitForEnd => DueCheck::Next(Backstop::Done),
    }
}

// ---------------------------------------------------------------------------
// Placement and recycle
// ---------------------------------------------------------------------------

/// The load of one open shared child that can take a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenChildLoad {
    pub slot: usize,
    pub runs: usize,
    pub seats: NonZeroUsize,
}

/// Where the next task goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    OnSlot(usize),
    NoSeatFree,
}

/// The open child with the fewest runs and a free seat; the lowest slot
/// among equals (Python `place_on_shared_child`). Spreading tasks keeps the
/// tasks that one crash or one kill ends few.
pub fn place_on_shared_child(loads: &[OpenChildLoad]) -> Placement {
    loads
        .iter()
        .filter(|load| load.runs < load.seats.get())
        .min_by_key(|load| (load.runs, load.slot))
        .map_or(Placement::NoSeatFree, |load| Placement::OnSlot(load.slot))
}

/// Whether a shared child serves on after a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recycle {
    ServeOn,
    Close(CloseReason),
}

/// Why a shared child closes after a task: the tasks that ended on this child
/// process reached `after`, or the RSS it reported reached the memory limit
/// in bytes. An unreadable RSS never recycles.
pub fn shared_recycle(
    after: TaskLimit,
    memory: MemoryLimit,
    tasks_done: u64,
    rss: RssReading,
) -> Recycle {
    let count_reached = match after {
        TaskLimit::Off => false,
        TaskLimit::After(limit) => tasks_done >= limit.get(),
    };
    let memory_reached = match (memory, rss) {
        (MemoryLimit::AtBytes(limit), RssReading::Mb(rss)) => rss.bytes() >= limit.get() as f64,
        (MemoryLimit::Off, _) | (MemoryLimit::AtBytes(_), RssReading::Unreadable) => false,
    };
    match (count_reached, memory_reached) {
        (true, _) => Recycle::Close(CloseReason::TaskCount),
        (false, true) => Recycle::Close(CloseReason::MemoryLimit),
        (false, false) => Recycle::ServeOn,
    }
}
