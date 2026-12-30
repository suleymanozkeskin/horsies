//! One isolated slot: boot a child, serve its occupants on it one at a time
//! (task attempts here, wake-ups in [`super::isolated_wake_up`]), hold the
//! deadline of each, recycle or replace the child.
//!
//! Rules of one task:
//! - The deadline starts when the run frame is sent. When it passes, the slot
//!   sends `cancel_run` with the cause `timeout`, and the body has the cancel
//!   grace of the run to stop ([`cancel_grace_of`]), also with
//!   [`IsolatedCancelStop::CooperativeOnly`]: the timeout bounds every body. A
//!   child that reports the stopped run in that time ends it as `TimedOut`
//!   and serves on. At the end of the grace, and at a drain deadline that
//!   comes in it, the child is killed with its session, and the end is
//!   `TimedOut` once its exit is seen. A stop that is routed to the run in the
//!   grace takes its own rule below, and the end of the grace stays its last
//!   bound.
//! - A child whose body returned before the deadline sends
//!   `isolated_end_path` at its latch, before its end path (the encode of
//!   the result) starts. The deadline no longer applies to the run. In its
//!   place the slot holds a progress bound: the later of the deadline and
//!   one [`SHARED_BACKSTOP_MARGIN`] after the frame. Each later frame with a
//!   larger work count moves the bound to one margin after that frame, never
//!   earlier. A child that sends none for the bound is killed, and the run
//!   is the occupant of its exit that was stuck after the return of its body
//!   (`TASK_STUCK_AFTER_RETURN`): the body returned, so its timeout did not end
//!   it. A count that is not larger than the
//!   count before is a protocol violation. A run with no deadline has no
//!   bound.
//! - A body that returned before its child read the stop of the timeout keeps
//!   what it returned: the result, the work left, or the frame of the end path
//!   that the child then sends counts as one before the deadline.
//! - A body that returned with work left on its loop keeps what it
//!   returned: the deadline no longer applies, and every later end of the
//!   child writes what the body returned.
//! - A child lost with its exit seen ends its run as an occupant of the one
//!   report of the exit ([`super::child_exit`]), settled once by the worker.
//! - A result frame that says the child ends itself (its core stopped)
//!   answers the task, and the slot sends that child no other task: it
//!   waits for the exit of the child, then boots a new one.
//! - A child whose exit is not seen within the kill wait may still run the
//!   task: the task keeps the end of the loss and waits for the exit, or for
//!   the seat lease bound of the child ([`super::unseen_exit`]); the slot
//!   boots its next child meanwhile.
//! - The runner beats of the task stop when its end is read or a kill is
//!   sent. A closed runner beat registry (the worker failed closed) refuses
//!   the task before it is sent: it ends `NotDispatched`, and the child is
//!   killed.
//! - A slot defect (a run frame that cannot be encoded, a panic of the slot
//!   task) kills the child; its task is an occupant of the report of the
//!   exit once the exit is seen (what the body returned, after a return). Repeated defects fail
//!   the pools ([`super::defects`]).
//! - An operator cancel routed to the run ([`CancelBell`]) sends
//!   `cancel_run` to the child. The child ends the run as cancelled
//!   (`run_cancelled`), and the end is `Cancelled`: its write ends the task
//!   run cancelled, with the cause of the stop request. With
//!   [`IsolatedCancelStop::KillAfterGrace`] the slot kills the child once the
//!   grace after the cancel passed; a deadline that passes in that time does
//!   not cut the grace. With [`IsolatedCancelStop::CooperativeOnly`] the end
//!   of the grace after the deadline is the bound. A child killed or lost
//!   after the cancel ends the run as `Cancelled` too, or as the
//!   stop-requested occupant of the exit of the child. A result that the
//!   child sent before it read the cancel is the end, as without a cancel;
//!   its write ends the task run cancelled and drops the result.
//! - Work that a stopped body left and that did not stop can still take
//!   effect. The slot kills the child first, and gives the end of the run
//!   once the exit was seen, as for the left work of a body that returned.
//! - A stop for a lost claim routed to the run sends `cancel_run` with the
//!   cause `claim_lost`, then kills the child after the task's
//!   `cancel_grace_micros` when it declares one, else at once
//!   ([`IsolatedClaimLostStop`]). The end is `ClaimLost`, and nothing is
//!   written. A result that the child sent before it read the stop is the end,
//!   as without a stop; its write finds the row not held.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::attempt_begin::AttemptBegin;
use super::board::{KilledChild, PoolBoard, SlotPhase};
use super::booting::{
    boot_child_releasing_waiting, lost_after_kill, AfterFailedBoot, BootSlot, Booted,
};
use super::child_exit::{ChildExitReport, LossTrigger, SlotOccupant};
use super::defects::{
    count_defect, AfterDefect, CatchPanic, GenerationEnd, Served, SlotDefect, SlotDefects,
    TasksFinished,
};
use super::dispatch::{
    AttemptEnd, AttemptLog, BodyReturn, CancelEnd, CancelledEnd, NotRunCause, ReportedEnd,
    RetryPlacement, SecondCancelAfterSignal, TimeoutCancel, TimeoutSeen,
};
use super::idle_deaths::{ChildLife, IdleDeaths};
use super::isolated_wake_up::serve_wake_up;
use super::on_demand::SlotWithoutChild;
use super::pool::{
    run_frame_of, Answer, AttemptWork, BusySlot, ChildHistory, ChildStart, PoolShared,
    QueuedOccupant, QueuedRun, SlotHeldChild, Taken, TaskLimit,
};
use super::replacement::{reason_of_loss, tell_replaced, ChildLeave, GenerationChild};
use super::route::{IsolatedCancelStop, IsolatedClaimLostStop, IsolatedDeadline};
use super::seat_runs::SHARED_BACKSTOP_MARGIN;
use crate::worker::cancel_router::{
    AttemptFenceKey, CancelBell, HeldDispatch, RegistryClosed, StopCause, StopTake,
};
use crate::worker::executor::protocol::{
    AttemptOccupant, CancelGraceMicros, CancelRunCause, CancelTarget, CancelledBody, CancelledLoop,
    ChildFrame, FailureDetail, IsolatedEndPathFrame, IsolatedWork, ParentFrame, ProcessId,
    ResultFrame, RunCancelledFrame, RunFrame, TaskTimeoutMicros,
};
use crate::worker::executor::supervisor::{
    admit_run, log_core_stopped_child, ChildChannel, ChildExit, ChildLost, EndWithoutTask,
    ExitState, FrameWait, LossCause, MailboxBound, RunFenceFacts, SendFailure, CHANNEL_LOST_GRACE,
};
use crate::worker::probation::{AttemptStuck, ChildExitTrigger};
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::host_seat::{
    HostSeatReport, HOST_SEAT_START_BOUND,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::reported_work::{RssReading, STUCK_REPORT_DELAY};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::OutputLimit;
use perennial_core_model::events::{AttemptStart, LostClaimEnd};
use perennial_core_telemetry::telemetry::labels::ReplaceReason;

pub(super) mod in_process;

/// The cancel grace of an isolated run from its cancel stop: the task's
/// declared grace when it has one, else the core default
/// (`DEFAULT_CANCEL_GRACE_MICROS`). It is the time that the body has to stop
/// after its timeout, and the time that work left by a body has to end.
pub(crate) fn cancel_grace_of(cancel_stop: IsolatedCancelStop) -> CancelGraceMicros {
    match cancel_stop {
        IsolatedCancelStop::KillAfterGrace(grace) => grace,
        IsolatedCancelStop::CooperativeOnly => {
            CancelGraceMicros::new(perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS)
                .expect("DEFAULT_CANCEL_GRACE_MICROS is inside the cancel grace bounds")
        }
    }
}

/// After a body returned with work left on its loop, the longest time until
/// a child reports how that work ended: the task's left-work `grace` and the
/// cancel rounds ([`STUCK_REPORT_DELAY`], 0.3 s). Under Protocol v11 no
/// database finalizing marker is written by the child.
pub(crate) fn longest_leftover_end(grace: CancelGraceMicros) -> Duration {
    Duration::from_micros(grace.get()).saturating_add(STUCK_REPORT_DELAY)
}

/// After a body returned with work left on its loop, the child reports how
/// that work ended within this time, or it is killed:
/// [`longest_leftover_end`] plus [`SHARED_BACKSTOP_MARGIN`].
pub(crate) fn isolated_leftover_backstop(grace: CancelGraceMicros) -> Duration {
    longest_leftover_end(grace).saturating_add(SHARED_BACKSTOP_MARGIN)
}

/// What the slot does after one occupant.
pub(super) enum AfterRun {
    /// The task finished; the child serves on, and `rss` decides a
    /// recycle.
    Serve { rss: RssReading },
    /// The task finished, and the child stops after a clean end (left work
    /// was cancelled in it).
    Retire,
    /// The task finished, and its result frame said that the child ends
    /// itself (its core stopped, or the start of the task was refused for
    /// good): the slot sends it no task and waits for its exit.
    EndsItself,
    /// The child is lost or killed for `reason`. The task finished when
    /// its body returned before.
    ChildGone {
        finished: TasksFinished,
        reason: ReplaceReason,
    },
    /// A slot defect: the child is killed and the task answered.
    Defect(SlotDefect),
    /// No code ran on the child: a fresh-process confirmation that its
    /// begin did not begin. The child serves on as it was.
    NothingRan,
}

/// Whether the body of the task returned with work left on its loop
/// (Python executor design, section 8.5).
enum IsolatedReturn {
    NotSeen,
    /// What the body returned: the end at every later end of the child.
    Seen(AttemptEnd),
}

/// Whether the slot sent `cancel_run` for the task, and for which stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelSent {
    NotSent,
    Sent(StopCause),
}

/// The answer of the task on the child, kept by the slot outside the code
/// that runs the task, so that a defect in that code still answers it
/// (Python `SlotHandle.finish`, `loss_outcome`).
struct TaskAnswer {
    answer: Option<Answer>,
    returned: IsolatedReturn,
    cancel: CancelSent,
    occupant: IsolatedOccupant,
    /// Where the task waits for the exit of its lost child.
    board: Arc<PoolBoard>,
}

/// What ends the task of a lost child. The slot decides it at the loss; the
/// task ends by it once none of the code of the child can still write
/// ([`TaskAnswer::end_at_loss`]).
#[derive(Debug, Clone, PartialEq, Eq)]
enum EndAtLoss {
    /// The claim of the task is lost: nothing is written for the task, so it
    /// ends at once.
    ClaimLost(LostClaimEnd),
    /// The timeout of the task passed, and the worker killed the child: at the
    /// end of the grace of its body, or at a drain deadline in the grace.
    TimedOut { timeout: TaskTimeoutMicros },
    /// An end that the loss does not change: what the body returned, the end
    /// of a stopped run that the child reported, or the stop of a stop
    /// request whose child the worker killed.
    Own(AttemptEnd),
    /// The task has no end of its own: it is the occupant of the exit of its
    /// child, by the trigger of the rule `trigger`.
    WithChild {
        trigger: LossTrigger,
        stop: StopAtLoss,
    },
    /// The body returned, and its end path made no progress up to its bound:
    /// the worker killed the child. The task is the stuck occupant of the exit.
    StuckAfterReturn,
}

impl EndAtLoss {
    /// The end of the task `occupant` of the child lost by `lost`, whose
    /// exit was seen, or was not seen until its seat lease ended. Pure.
    fn of(self, occupant: IsolatedOccupant, lost: &ChildLost) -> AttemptEnd {
        match self {
            Self::ClaimLost(end) => AttemptEnd::ClaimLost(end),
            Self::TimedOut { timeout } => AttemptEnd::TimedOut {
                timeout,
                retry: RetryPlacement::SameClass,
                cancel: TimeoutCancel::NoSignal,
                seen: match lost.exit {
                    ChildExit::Reaped(_) | ChildExit::ReapedElsewhere => TimeoutSeen::AtKill,
                    ChildExit::ExitUnknown => TimeoutSeen::AtKillExitNotSeen,
                },
            },
            Self::Own(end) => end,
            Self::WithChild { trigger, stop } => {
                occupant.lost_with_child(trigger.of(lost), lost, stop, AttemptStuck::NotStuck)
            }
            Self::StuckAfterReturn => occupant.lost_with_child(
                LossTrigger::StuckOccupant.of(lost),
                lost,
                StopAtLoss::NoStop,
                AttemptStuck::AfterReturn,
            ),
        }
    }
}

/// Whether a stop request reached the task of an isolated child when its
/// child was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopAtLoss {
    /// The slot sent the stop of a stop request (an operator cancel, a
    /// workflow ending, stop steps, a run cancel).
    StopRequested,
    NoStop,
}

/// The task of an isolated child as an occupant of the child, for the
/// report of an exit of the child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IsolatedOccupant {
    task_id: uuid::Uuid,
    /// The tasks that the child finished before this one.
    occupants_done: u64,
}

impl IsolatedOccupant {
    /// The end of the task at an exit of its child by `trigger` (lost by
    /// `lost`), with no
    /// end of its own: its share of the report of the exit, of which it is
    /// the one occupant, stuck as `stuck` says. A task that a stop request reached (`stop`) ends with the
    /// code of the loss and is cancelled by the end of its row.
    fn lost_with_child(
        self,
        trigger: ChildExitTrigger,
        lost: &ChildLost,
        stop: StopAtLoss,
        stuck: AttemptStuck,
    ) -> AttemptEnd {
        let is_stop_requested = match stop {
            StopAtLoss::StopRequested => true,
            StopAtLoss::NoStop => false,
        };
        let exit = ChildExitReport::new(
            ExecutionMode::Isolated,
            self.occupants_done,
            trigger,
            vec![SlotOccupant {
                task_run_id: self.task_id,
                stuck,
                is_stop_requested,
                own_timeout_passed: false,
            }],
            Vec::new(),
            lost,
        );
        AttemptEnd::LostWithChild(ChildExitReport::share_of(&exit, self.task_id))
    }
}

impl TaskAnswer {
    fn new(answer: Answer, occupant: IsolatedOccupant, board: Arc<PoolBoard>) -> Self {
        Self {
            answer: Some(answer),
            returned: IsolatedReturn::NotSeen,
            cancel: CancelSent::NotSent,
            occupant,
            board,
        }
    }

    /// The slot sent `cancel_run` for the task for `cause`: an end at a
    /// loss or a defect is the end of that stop, unless the body returned
    /// first.
    fn cancel_sent(&mut self, cause: StopCause) {
        self.cancel = CancelSent::Sent(cause);
    }

    fn child_took_it(&mut self, pid: ProcessId) {
        if let Some(answer) = &mut self.answer {
            answer.child_took_it(pid);
        }
    }

    /// Answer the task. A task is answered once; a second answer is a
    /// defect of the slot.
    fn send(&mut self, end: AttemptEnd) {
        match self.answer.take() {
            Some(answer) => answer.send(end),
            None => panic!("a task of an isolated slot was answered twice"),
        }
    }

    /// The body returned `end` with work left on its loop. A second return
    /// is a defect of the slot.
    fn body_returned(&mut self, end: AttemptEnd) {
        match self.returned {
            IsolatedReturn::NotSeen => self.returned = IsolatedReturn::Seen(end),
            IsolatedReturn::Seen(_) => panic!("the return of a task was noted twice"),
        }
    }

    /// What ends the task at a defect of the slot that lost its child: what
    /// the body returned, else the stop that the slot sent, else the exit of
    /// the child.
    fn end_at_slot_defect(&self) -> EndAtLoss {
        match (&self.returned, self.cancel) {
            (IsolatedReturn::Seen(returned), _) => EndAtLoss::Own(returned.clone()),
            (IsolatedReturn::NotSeen, CancelSent::Sent(cause)) => {
                stopped_run_at_loss(cause, LossTrigger::OfCause, LostClaimEnd::ChildKilled)
            }
            (IsolatedReturn::NotSeen, CancelSent::NotSent) => EndAtLoss::WithChild {
                trigger: LossTrigger::OfCause,
                stop: StopAtLoss::NoStop,
            },
        }
    }

    /// Answer the task of the child of `channel`, lost by `lost`, by `end`
    /// once none of the code of the child can still write
    /// ([`PoolBoard::settle_loss`]). The slot killed the child, waited one
    /// kill wait for its exit and ended the beats of the task.
    fn end_at_loss(&mut self, channel: &ChildChannel, lost: ChildLost, end: EndAtLoss) {
        match self.answer.take() {
            Some(answer) => self.settle(answer, channel, lost, end),
            None => panic!("a task of an isolated slot was answered twice"),
        }
    }

    /// [`Self::end_at_loss`] of the open answer `answer`.
    fn settle(&self, answer: Answer, channel: &ChildChannel, lost: ChildLost, end: EndAtLoss) {
        let occupant = self.occupant;
        match end {
            EndAtLoss::ClaimLost(end) | EndAtLoss::Own(AttemptEnd::ClaimLost(end)) => {
                answer.send(AttemptEnd::ClaimLost(end));
            }
            end @ (EndAtLoss::TimedOut { .. }
            | EndAtLoss::Own(_)
            | EndAtLoss::WithChild { .. }
            | EndAtLoss::StuckAfterReturn) => {
                self.board
                    .settle_loss(lost, channel.exit_watch(), move |lost| {
                        answer.send(end.of(occupant, lost));
                    });
            }
        }
    }
}

/// Whether a slot waiting for work tells the claim loop that its child is
/// ready (#1148).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadyNotice {
    /// The first wait of a generation: the child is new, so no claim pass
    /// counted it. The wait notes it on the board once.
    AtFirstWait,
    /// A later wait: the end of the task before it already woke the claim
    /// loop (the outcome write).
    Quiet,
}

/// What came first for an occupant in flight.
pub(super) enum FirstAnswer {
    Wait(FrameWait),
    DrainDeadline,
}

/// What came first for a task in flight whose slot watches for a stop.
enum RunWait {
    Answer(FirstAnswer),
    /// A stop was routed to the run for this cause, and the slot took it.
    StopRequested(StopCause),
    /// The worker began draining while this run is in flight; notify the child
    /// once with `CancelRunCause::WorkerDraining` and keep waiting for its
    /// normal result until the drain deadline.
    WorkerDraining,
}

/// Whether the slot watches for a stop of the run (an operator cancel, or
/// the loss of its claim): only a run of task code; a refusal of the stored
/// options runs none.
#[derive(Clone, Copy)]
enum CancelWatch<'a> {
    Watching(&'a CancelBell, &'a HeldDispatch),
    NotWatching,
}

/// The bound of the wait after `cancel_run`: the last bound of the run
/// ([`RunClock::last_bound`]), or the end of the grace of its stop, whichever
/// comes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelBound {
    /// Neither bound: the run has no deadline and no kill for the stop.
    Unbounded,
    /// The last bound that the deadline of the run gives.
    Deadline(Instant),
    GraceEnd(Instant),
}

/// When the parent kills the child of a run that it stopped for `cause`,
/// counted from `sent_at`, when the run has not ended: an operator cancel
/// kills after the grace of `cancel_stop`, or never; a lost claim kills
/// after the same grace, or at once ([`IsolatedClaimLostStop`]). Pure.
fn grace_end_of(
    cause: StopCause,
    cancel_stop: IsolatedCancelStop,
    sent_at: Instant,
) -> Option<Instant> {
    let after = |grace: CancelGraceMicros| sent_at + Duration::from_micros(grace.get());
    match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => match cancel_stop {
            IsolatedCancelStop::CooperativeOnly => None,
            IsolatedCancelStop::KillAfterGrace(grace) => Some(after(grace)),
        },
        StopCause::ClaimLost => match IsolatedClaimLostStop::of(cancel_stop) {
            IsolatedClaimLostStop::KillAfterGrace(grace) => Some(after(grace)),
            IsolatedClaimLostStop::KillAtOnce => Some(sent_at),
        },
    }
}

impl CancelBound {
    /// The earlier of `deadline` and `grace_end`. Pure.
    fn of(deadline: Option<Instant>, grace_end: Option<Instant>) -> Self {
        match (deadline, grace_end) {
            (None, None) => Self::Unbounded,
            (Some(deadline), None) => Self::Deadline(deadline),
            (None, Some(grace_end)) => Self::GraceEnd(grace_end),
            (Some(deadline), Some(grace_end)) => match grace_end < deadline {
                true => Self::GraceEnd(grace_end),
                false => Self::Deadline(deadline),
            },
        }
    }

    fn until(self) -> Option<Instant> {
        match self {
            Self::Unbounded => None,
            Self::Deadline(at) | Self::GraceEnd(at) => Some(at),
        }
    }

    /// The replace reason of the kill at this bound of a run stopped for
    /// `cause`: the deadline when it came first; else the end of the grace
    /// of the stop, a lost claim or an operator cancel. Pure.
    fn replace_reason(self, cause: StopCause) -> ReplaceReason {
        match (self, cause) {
            (Self::Deadline(_) | Self::Unbounded, _) => ReplaceReason::AtDeadline,
            (Self::GraceEnd(_), StopCause::ClaimLost) => ReplaceReason::ClaimLost,
            (
                Self::GraceEnd(_),
                StopCause::OperatorCancel
                | StopCause::WorkflowEnding
                | StopCause::WorkflowStopSteps
                | StopCause::RunCancel,
            ) => ReplaceReason::KilledByParent,
        }
    }
}

/// The slot task: boot a child, serve it, replace it, until the pools stop
/// or fail. `index` is the slot's index on the board. A defect costs the
/// child and its task; [`SLOT_DEFECT_LIMIT`] defects with no finished task
/// between them fail the pools.
///
/// [`SLOT_DEFECT_LIMIT`]: super::defects::SLOT_DEFECT_LIMIT
pub(super) async fn run_slot(shared: Arc<PoolShared>, index: usize) {
    let mut defects = SlotDefects::default();
    let mut idle_deaths = IdleDeaths::default();
    loop {
        match wait_until_a_child_is_needed(&shared, index).await {
            ChildNeed::Needed => {}
            ChildNeed::PoolEnded => return,
        }
        let mut child = GenerationChild::NotBooted;
        let served = CatchPanic::new(boot_and_serve(
            &shared,
            index,
            &mut defects,
            &mut idle_deaths,
            &mut child,
        ))
        .await;
        let (defect, leave) = match served {
            Ok(Served::PoolEnded) => return,
            Ok(Served::Generation(GenerationEnd::Ended(leave))) => (None, leave),
            Ok(Served::Generation(GenerationEnd::Defect(defect))) => {
                (Some(defect), ChildLeave::For(ReplaceReason::SlotDefect))
            }
            Err(payload) => {
                // The child of the generation was dropped with it; its
                // channel kills it on drop.
                shared.board.set(index, SlotPhase::Retiring);
                (
                    Some(SlotDefect::panicked(payload.as_ref())),
                    ChildLeave::For(ReplaceReason::SlotDefect),
                )
            }
        };
        if let Some(defect) = defect {
            match count_defect(&shared.board, index, &mut defects, defect) {
                AfterDefect::BootAgain => {}
                AfterDefect::PoolFailed => return,
            }
        }
        match shared.board.not_serving() {
            true => return,
            false => {
                tell_replaced(&shared.board, index, child, leave);
                shared.board.set(index, SlotPhase::Booting);
            }
        }
        match idle_deaths.before_next_boot(&shared.board, index).await {
            AfterFailedBoot::BootAgain => {}
            AfterFailedBoot::PoolFailed => return,
        }
    }
}

/// Whether a slot is to boot a child.
enum ChildNeed {
    Needed,
    /// The pools stop or failed.
    PoolEnded,
}

/// Returns when slot `index` is to boot a child: at once for a slot that
/// always has one; for the slot of the on-demand child, while work waits for
/// it ([`OnDemandSeat`](super::on_demand::OnDemandSeat)).
async fn wait_until_a_child_is_needed(shared: &PoolShared, index: usize) -> ChildNeed {
    let seat = match &shared.child_start {
        ChildStart::AtOnce => return ChildNeed::Needed,
        ChildStart::OnDemand(seat) => seat,
    };
    loop {
        if shared.board.not_serving() {
            return ChildNeed::PoolEnded;
        }
        match seat.slot_without_child(shared.waiting()) {
            SlotWithoutChild::BootsAChild => {
                shared.board.set(index, SlotPhase::Booting);
                return ChildNeed::Needed;
            }
            SlotWithoutChild::StaysEmpty => shared.board.set(index, SlotPhase::NoChildNeeded),
        }
        tokio::select! {
            () = seat.changed() => {}
            () = shared.queued.notified() => {}
            () = shared.board.stop.cancelled() => {}
            () = shared.board.failed.cancelled() => {}
        }
    }
}

/// Whether the idle child of the slot ends because no work waits for it.
fn no_work_waits(start: &ChildStart) -> bool {
    match start {
        ChildStart::AtOnce => false,
        ChildStart::OnDemand(seat) => seat.idle_child_ends(),
    }
}

/// Waits for a change of the demand for the child of the slot; a slot that
/// always has a child waits for ever.
async fn demand_changed(start: &ChildStart) {
    match start {
        ChildStart::AtOnce => std::future::pending().await,
        ChildStart::OnDemand(seat) => seat.changed().await,
    }
}

/// Boot a child for the slot and serve it. `child` names the booted child
/// once the boot gave one.
async fn boot_and_serve(
    shared: &Arc<PoolShared>,
    index: usize,
    defects: &mut SlotDefects,
    idle_deaths: &mut IdleDeaths,
    child: &mut GenerationChild,
) -> Served {
    let boot = BootSlot {
        board: &shared.board,
        index,
        source: shared.source.as_ref(),
        spawner: &shared.spawner,
        command: &shared.config.command,
        init: &shared.config.init,
        mailbox: MailboxBound::for_seats(NonZeroUsize::MIN),
        cpus: &shared.config.child_cpus,
        kill_wait: shared.config.kill_wait,
    };
    match boot_child_releasing_waiting(&boot, || shared.release_waiting()).await {
        Booted::Child(channel) => {
            *child = GenerationChild::Booted(channel.pid());
            Served::Generation(serve_generation(shared, index, channel, defects, idle_deaths).await)
        }
        Booted::PoolStopped | Booted::PoolFailed => Served::PoolEnded,
    }
}

/// How a child that takes no more tasks leaves the slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildLeaves {
    /// The slot retires the child for `ReplaceReason` with the stop frame,
    /// or disposes of a child that already ended.
    Retired(ReplaceReason),
    /// The child said that it ends itself: the slot waits for its exit, and
    /// its exit code names why ([`own_end_reason`]).
    EndsItself,
    /// The slot waited for work, and the child takes none.
    Idle(IdleEnd),
}

/// Why a child that waits for work takes none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdleEnd {
    /// The pools stop or failed.
    PoolNotServing,
    /// The child exited, or its channel closed, while it held no task.
    ChildEnded,
    /// The exit watch of the child closed: no exit of it can be seen.
    ExitWatchClosed,
    /// A waiting task needs a fresh child, no slot boots one for it yet,
    /// and this child ran a task: the slot retires it and boots a fresh one.
    FreshChildAsked,
    /// No work waits for the on-demand child: the slot has no child until work
    /// waits again.
    NoWorkWaits,
}

/// What the wait for work gave.
enum NextRun {
    /// An occupant, and its place in the busy occupants of the pool.
    Run(Box<QueuedOccupant>, BusySlot),
    /// The child takes no task.
    NoRun(IdleEnd),
}

/// The busy task that a child leaves its slot with.
enum LeavingTask {
    Task(BusySlot),
    /// The task is stuck: the slot killed the child for it.
    StuckTask(BusySlot),
    /// The child leaves while it waits for work.
    NoTask,
}

impl LeavingTask {
    /// The child `pid` that left with this task, as the board keeps it while
    /// its exit is not seen. Pure.
    fn killed_child(&self, pid: ProcessId) -> KilledChild {
        let (runs, stuck) = match self {
            Self::Task(_) => (1, 0),
            Self::StuckTask(_) => (1, 1),
            Self::NoTask => (0, 0),
        };
        KilledChild { pid, runs, stuck }
    }
}

/// The child `pid` left slot `index` with the task `leaving`: release the
/// task once `exit` shows the exit of the child
/// ([`BusySlot::release_after_exit`]). Until then the child is one of the
/// killed children of the slot.
fn release_after_exit(
    board: &Arc<PoolBoard>,
    index: usize,
    pid: ProcessId,
    leaving: LeavingTask,
    exit: watch::Receiver<ExitState>,
) {
    board.keep_killed_until_exit(index, leaving.killed_child(pid), exit.clone());
    match leaving {
        LeavingTask::Task(busy) | LeavingTask::StuckTask(busy) => busy.release_after_exit(exit),
        LeavingTask::NoTask => {}
    }
}

/// The lost or killed child of `channel` leaves slot `index` with the task
/// `leaving`: dispose of the child, then release the task as
/// [`release_after_exit`].
async fn leave_with_lost_child(
    board: &Arc<PoolBoard>,
    index: usize,
    channel: ChildChannel,
    leaving: LeavingTask,
) {
    board.set(index, SlotPhase::Retiring);
    let pid = channel.pid();
    let exit = channel.exit_watch();
    let _ = channel.dispose_lost().await;
    release_after_exit(board, index, pid, leaving, exit);
}

/// Whether a child that served a task serves on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterTask {
    ServeOn,
    /// The child reached a recycle limit: `ReplaceReason::TaskCount` or
    /// `ReplaceReason::MemoryLimit`.
    Recycle(ReplaceReason),
}

/// Serve tasks on one child until it is lost, retires, ends itself, or the
/// pool stops. A panic while a task runs is a defect: the child is killed
/// and the task answered here.
async fn serve_generation(
    shared: &Arc<PoolShared>,
    index: usize,
    mut channel: ChildChannel,
    defects: &mut SlotDefects,
    idle_deaths: &mut IdleDeaths,
) -> GenerationEnd {
    let mut tasks_done: u64 = 0;
    let mut notice = ReadyNotice::AtFirstWait;
    let (leaves, leaving) = loop {
        let history = match tasks_done {
            0 => ChildHistory::NoTaskRun,
            _ => ChildHistory::RanTasks,
        };
        let (run, busy) = match next_run(shared, &channel, notice, history).await {
            NextRun::Run(run, busy) => (*run, busy),
            NextRun::NoRun(idle) => break (ChildLeaves::Idle(idle), LeavingTask::NoTask),
        };
        notice = ReadyNotice::Quiet;
        *idle_deaths = IdleDeaths::default();
        let pid = channel.pid();
        shared.board.set(index, SlotPhase::Serving { pid, runs: 1 });
        tasks_done = tasks_done.saturating_add(1);
        let occupants_done = tasks_done.saturating_sub(1);
        let after = match run {
            QueuedOccupant::Attempt(run) => {
                serve_attempt(shared, &mut channel, run, occupants_done).await
            }
            QueuedOccupant::WakeUp(wake_up) => {
                serve_wake_up(shared, &mut channel, wake_up, occupants_done).await
            }
        };
        match after {
            AfterRun::Serve { rss } => {
                defects.task_finished();
                shared.board.note_rss(index, channel.pid(), rss);
                match after_task(shared, tasks_done, rss) {
                    AfterTask::ServeOn => {
                        // The child reported the end of the task and serves
                        // on: no code of the task runs on it any more.
                        drop(busy);
                        shared.board.set(index, SlotPhase::Serving { pid, runs: 0 });
                    }
                    AfterTask::Recycle(reason) => {
                        tracing::debug!(
                            slot = index,
                            pid = channel.pid().get(),
                            reason = ?reason,
                            "retiring a child"
                        );
                        break (ChildLeaves::Retired(reason), LeavingTask::Task(busy));
                    }
                }
            }
            AfterRun::Retire => {
                defects.task_finished();
                break (
                    ChildLeaves::Retired(ReplaceReason::LeftoverWork),
                    LeavingTask::Task(busy),
                );
            }
            AfterRun::EndsItself => {
                defects.task_finished();
                break (ChildLeaves::EndsItself, LeavingTask::Task(busy));
            }
            AfterRun::ChildGone { finished, reason } => {
                defects.note(finished);
                let leaving = match reason == ReplaceReason::WakeUpStuck {
                    true => LeavingTask::StuckTask(busy),
                    false => LeavingTask::Task(busy),
                };
                leave_with_lost_child(&shared.board, index, channel, leaving).await;
                return GenerationEnd::Ended(ChildLeave::For(reason));
            }
            AfterRun::Defect(defect) => {
                let leaving = LeavingTask::Task(busy);
                leave_with_lost_child(&shared.board, index, channel, leaving).await;
                return GenerationEnd::Defect(defect);
            }
            AfterRun::NothingRan => {
                // The child ran nothing: it keeps its count of occupants.
                tasks_done = tasks_done.saturating_sub(1);
                drop(busy);
                shared.board.set(index, SlotPhase::Serving { pid, runs: 0 });
            }
        }
    };
    shared.board.set(index, SlotPhase::Retiring);
    // A child that leaves with a task (work that the task left, a recycle,
    // its own end) may run the task's code until its exit.
    let pid = channel.pid();
    let exit = channel.exit_watch();
    let leave = leave_slot(channel, leaves).await;
    let life = match tasks_done {
        0 => ChildLife::TookNothing,
        _ => ChildLife::TookWork,
    };
    idle_deaths.child_left(life, leave, exit.borrow().exit_seen());
    release_after_exit(&shared.board, index, pid, leaving, exit);
    GenerationEnd::Ended(leave)
}

/// Run the task attempt `run` on the child of `channel`, which finished
/// `occupants_done` occupants before it, and answer it. A fresh-process
/// confirmation is begun first, on this ready child; one that its begin did
/// not begin is answered `NotBegun`, and the child ran nothing. A panic
/// while it runs is a defect: the child is killed and the task answered
/// here.
async fn serve_attempt(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    run: QueuedRun,
    occupants_done: u64,
) -> AfterRun {
    let QueuedRun {
        work,
        deadline,
        cancel_stop,
        output_limit,
        waits_for: _,
        answer,
        log,
    } = run;
    let occupant = IsolatedOccupant {
        task_id: work.task_id(),
        occupants_done,
    };
    let mut answer = TaskAnswer::new(answer, occupant, Arc::clone(&shared.board));
    let ran = CatchPanic::new(run_one(
        shared,
        channel,
        work,
        log,
        RunBounds {
            deadline,
            cancel_stop,
            output_limit,
        },
        &mut answer,
    ))
    .await;
    match ran {
        Ok(after) => after,
        Err(payload) => {
            let defect = SlotDefect::panicked(payload.as_ref());
            end_at_defect(channel, &mut answer).await;
            AfterRun::Defect(defect)
        }
    }
}

/// End a child that takes no more tasks as `leaves` says, and give why it
/// left.
async fn leave_slot(mut channel: ChildChannel, leaves: ChildLeaves) -> ChildLeave {
    let pid = channel.pid();
    let exited = channel.has_exited();
    let ended = exited || channel.channel_closed();
    match (leaves, ended) {
        (ChildLeaves::EndsItself, _) => {
            let exit = channel.await_own_end().await;
            log_end_without_task(pid, exit);
            ChildLeave::For(own_end_reason(exit))
        }
        (ChildLeaves::Retired(reason), true) => {
            // The child ended by itself while it held no task.
            log_end_without_task(pid, channel.dispose_lost().await);
            ChildLeave::For(reason)
        }
        (ChildLeaves::Retired(reason), false) => {
            let _ = channel.retire().await;
            ChildLeave::For(reason)
        }
        (ChildLeaves::Idle(idle), true) => {
            // The child ended by itself while it held no task. A channel
            // that closed before the exit was seen waits for the exit as
            // long as the channel's own rule for a closed channel
            // ([`CHANNEL_LOST_GRACE`]), so a child that died is told apart
            // from a channel lost while its child lived.
            let exited = match (idle, exited) {
                (IdleEnd::ChildEnded, false) => {
                    let _ = channel.wait_exit(CHANNEL_LOST_GRACE).await;
                    channel.has_exited()
                }
                (IdleEnd::ChildEnded, true)
                | (
                    IdleEnd::PoolNotServing
                    | IdleEnd::ExitWatchClosed
                    | IdleEnd::FreshChildAsked
                    | IdleEnd::NoWorkWaits,
                    _,
                ) => exited,
            };
            let exit = channel.dispose_lost().await;
            log_end_without_task(pid, exit);
            idle_leave(idle, exited, exit)
        }
        (ChildLeaves::Idle(idle), false) => {
            let exit = channel.retire().await;
            idle_leave(idle, exited, exit)
        }
    }
}

/// Why a child that said it ends itself left the slot, by its exit: the
/// core-stopped code is `CoreStopped`; any other exit (the exit code 1 of an
/// isolated child after a start refused for good, or an exit not seen) is a
/// child that died. Pure.
fn own_end_reason(exit: ChildExit) -> ReplaceReason {
    match EndWithoutTask::of(exit) {
        EndWithoutTask::CoreStopped => ReplaceReason::CoreStopped,
        EndWithoutTask::MemoryLimit => ReplaceReason::MemoryLimit,
        EndWithoutTask::Other => ReplaceReason::ChildDied,
    }
}

/// Why a child that held no task left the slot: the stop of the pools, its
/// own end, or a closed exit watch. `exited` says whether its exit was seen
/// before the slot disposed of it, and `exit` is its exit. Pure.
fn idle_leave(idle: IdleEnd, exited: bool, exit: ChildExit) -> ChildLeave {
    match (idle, EndWithoutTask::of(exit), exited) {
        (IdleEnd::PoolNotServing, _, _) => ChildLeave::AtPoolStop,
        (IdleEnd::ExitWatchClosed, _, _) => ChildLeave::For(ReplaceReason::SpawnerStopped),
        (IdleEnd::FreshChildAsked, _, _) => ChildLeave::For(ReplaceReason::FreshChild),
        (IdleEnd::NoWorkWaits, _, _) => ChildLeave::NoWorkWaits,
        (IdleEnd::ChildEnded, EndWithoutTask::CoreStopped, _) => {
            ChildLeave::For(ReplaceReason::CoreStopped)
        }
        (IdleEnd::ChildEnded, EndWithoutTask::MemoryLimit, _) => {
            ChildLeave::For(ReplaceReason::MemoryLimit)
        }
        (IdleEnd::ChildEnded, EndWithoutTask::Other, true) => {
            ChildLeave::For(ReplaceReason::ChildDied)
        }
        (IdleEnd::ChildEnded, EndWithoutTask::Other, false) => {
            ChildLeave::For(ReplaceReason::ChannelLost)
        }
    }
}

/// Log the end of a child that held no task when it ended with the
/// core-stopped code. Every other end needs no log of its own.
fn log_end_without_task(pid: ProcessId, exit: ChildExit) {
    match EndWithoutTask::of(exit) {
        EndWithoutTask::CoreStopped => log_core_stopped_child(pid),
        EndWithoutTask::MemoryLimit | EndWithoutTask::Other => {}
    }
}

/// Whether a child that served `tasks_done` tasks, with the RSS `rss` at
/// its last result, serves on or retires at a recycle limit. Pure.
fn after_task(shared: &PoolShared, tasks_done: u64, rss: RssReading) -> AfterTask {
    let count_reached = match shared.config.tasks_per_child {
        TaskLimit::Off => false,
        TaskLimit::After(limit) => tasks_done >= limit.get(),
    };
    let memory_reached = match (shared.config.memory_per_child, rss) {
        (MemoryLimit::AtBytes(limit), RssReading::Mb(rss)) => rss.bytes() >= limit.get() as f64,
        (MemoryLimit::Off, _) | (MemoryLimit::AtBytes(_), RssReading::Unreadable) => false,
    };
    match (count_reached, memory_reached) {
        (true, _) => AfterTask::Recycle(ReplaceReason::TaskCount),
        (false, true) => AfterTask::Recycle(ReplaceReason::MemoryLimit),
        (false, false) => AfterTask::ServeOn,
    }
}

/// Wait for work. [`NextRun::NoRun`]: this child must not take any, and
/// why. While it waits, the slot counts as idle in the free slots of its
/// pool. With [`ReadyNotice::AtFirstWait`], the first time the slot waits
/// with no task queued it notes the ready child on the board, after it
/// counts as idle: the claim pass that the note wakes counts this slot as
/// free.
async fn next_run(
    shared: &Arc<PoolShared>,
    channel: &ChildChannel,
    mut notice: ReadyNotice,
    history: ChildHistory,
) -> NextRun {
    let mut exit = channel.exit_watch();
    let mut idle = shared.idle_slot();
    loop {
        let child_ended = channel.has_exited() || channel.channel_closed();
        match (shared.board.not_serving(), child_ended) {
            (true, _) => return NextRun::NoRun(IdleEnd::PoolNotServing),
            (false, true) => return NextRun::NoRun(IdleEnd::ChildEnded),
            (false, false) => {}
        }
        match idle.take(history) {
            Taken::Run(run, busy) => return NextRun::Run(run, busy),
            Taken::NeedsFreshChild => return NextRun::NoRun(IdleEnd::FreshChildAsked),
            Taken::Nothing if no_work_waits(&shared.child_start) => {
                return NextRun::NoRun(IdleEnd::NoWorkWaits);
            }
            Taken::Nothing => {}
        }
        match notice {
            ReadyNotice::AtFirstWait => {
                shared.board.note_child_ready();
                notice = ReadyNotice::Quiet;
            }
            ReadyNotice::Quiet => {}
        }
        tokio::select! {
            () = shared.queued.notified() => {}
            () = demand_changed(&shared.child_start) => {}
            () = shared.board.stop.cancelled() => {}
            () = shared.board.failed.cancelled() => {}
            changed = exit.changed() => {
                if changed.is_err() {
                    return NextRun::NoRun(IdleEnd::ExitWatchClosed);
                }
            }
            () = channel.closed() => {}
        }
    }
}

/// The first answer to an occupant in flight, bounded by its deadline and by the
/// drain deadline of the pool. The child is asked first, and once more at the
/// drain deadline: an occupant that ended before the deadline has its end, also
/// when the slot looks after both.
pub(super) async fn first_answer(
    board: &PoolBoard,
    channel: &mut ChildChannel,
    until: Option<Instant>,
) -> FirstAnswer {
    let bound = until.map(|until| until.saturating_duration_since(Instant::now()));
    tokio::select! {
        biased;
        wait = channel.await_frame(bound) => return FirstAnswer::Wait(wait),
        () = board.drain_deadline.cancelled() => {}
    }
    match channel.frame_at_hand() {
        Some(frame) => FirstAnswer::Wait(FrameWait::Frame(frame)),
        None => FirstAnswer::DrainDeadline,
    }
}

/// As [`first_answer`], and a stop of the run when `watch` names its bell: a
/// ring whose stop the slot takes ends the wait. A ring with no stop to take
/// (the registry closed since) waits again.
async fn first_answer_or_cancel(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    until: Option<Instant>,
    watch: CancelWatch<'_>,
    draining_notified: bool,
) -> RunWait {
    let (bell, held) = match watch {
        CancelWatch::Watching(bell, held) => (bell, held),
        CancelWatch::NotWatching => {
            return RunWait::Answer(first_answer(&shared.board, channel, until).await)
        }
    };
    loop {
        let rung = tokio::select! {
            biased;
            first = first_answer(&shared.board, channel, until) => return RunWait::Answer(first),
            () = shared.board.stop.cancelled(), if !draining_notified => {
                return RunWait::WorkerDraining
            }
            () = bell.rung() => held.take_stop(),
        };
        match rung {
            StopTake::Requested(cause) => return RunWait::StopRequested(cause),
            StopTake::NoRequest => {}
        }
    }
}

/// The bound on the wait of one isolated run: its deadline, the end of the
/// grace that its body has after the deadline, or after the child reported its
/// end path, the progress bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RunClock {
    /// The body has not reported a return: `until` is the deadline.
    Deadline { until: Option<Instant> },
    /// The seat of the run starts, and no body runs, so the timeout does not
    /// count. The child has its own bound for the start; `until` is one margin
    /// after it.
    HostSeatStarting { until: Instant },
    /// The deadline passed, and the child got the stop of the timeout: `until`
    /// is the end of the grace of the body.
    GraceAfterDeadline { until: Instant },
    /// The child latched: `until` is the progress bound, and `last` is the
    /// largest work count it reported.
    EndPath {
        until: Option<Instant>,
        last: EndWork,
    },
}

/// What follows when the bound of a run passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AtBound {
    /// The deadline passed: the child gets the stop of the timeout, and
    /// `until` is the end of the grace of the body.
    StopTheBody { until: Instant },
    /// The child is killed, and the run ends by its timeout, or as stuck
    /// after the return of its body ([`end_at_bound`]).
    KillTheChild,
    /// The child gave no word of the seat of the run within its own bound: it
    /// broke the protocol, and is killed. No timeout passed.
    GiveUpTheChild,
}

/// An `isolated_end_path` frame whose count is not larger than the count of
/// the frame before it, or that comes before the body began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ProgressNotGrowing;

/// A `host_seat` frame that does not follow the clock of its run: `Ready` with
/// no start before it, or a start of a run whose seat starts already or whose
/// body ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HostSeatOutOfTurn;

impl RunClock {
    /// The clock of a run that starts now, with the time limit `timeout`.
    fn starting_now(timeout: Option<TaskTimeoutMicros>) -> Self {
        Self::Deadline {
            until: timeout.map(|timeout| Instant::now() + Duration::from_micros(timeout.get())),
        }
    }

    /// The instant that bounds the wait, if any.
    pub(super) fn until(self) -> Option<Instant> {
        match self {
            Self::Deadline { until } | Self::EndPath { until, .. } => until,
            Self::GraceAfterDeadline { until } | Self::HostSeatStarting { until } => Some(until),
        }
    }

    /// What follows when the bound of this clock passes at `now`, for a run
    /// with the cancel grace `grace`. Pure.
    pub(super) fn at_bound(self, now: Instant, grace: CancelGraceMicros) -> AtBound {
        match self {
            Self::Deadline { .. } => AtBound::StopTheBody {
                until: now + Duration::from_micros(grace.get()),
            },
            Self::GraceAfterDeadline { .. } | Self::EndPath { .. } => AtBound::KillTheChild,
            Self::HostSeatStarting { .. } => AtBound::GiveUpTheChild,
        }
    }

    /// The time at which the run is killed at the latest, whatever stop comes
    /// before: with the cancel grace `grace` after its deadline, or at its
    /// progress bound. Pure.
    pub(super) fn last_bound(self, grace: CancelGraceMicros) -> Option<Instant> {
        match self {
            Self::Deadline { until } => {
                until.map(|until| until + Duration::from_micros(grace.get()))
            }
            Self::GraceAfterDeadline { until } | Self::HostSeatStarting { until } => Some(until),
            Self::EndPath { until, .. } => until,
        }
    }

    /// The clock after the child sent `report` about the seat of the run at
    /// `now`, for a run with the time limit `timeout`, which counts from
    /// `Ready` on. Pure.
    pub(super) fn after_host_seat(
        self,
        report: HostSeatReport,
        timeout: Option<TaskTimeoutMicros>,
        now: Instant,
    ) -> Result<Self, HostSeatOutOfTurn> {
        match (self, report) {
            (Self::Deadline { .. }, HostSeatReport::Starting) => Ok(Self::HostSeatStarting {
                until: now + HOST_SEAT_START_BOUND + SHARED_BACKSTOP_MARGIN,
            }),
            (Self::HostSeatStarting { .. }, HostSeatReport::Ready) => Ok(Self::Deadline {
                until: timeout.map(|timeout| now + Duration::from_micros(timeout.get())),
            }),
            // The child sent it before it read the stop of the timeout.
            (Self::GraceAfterDeadline { .. }, HostSeatReport::Starting) => Ok(self),
            (Self::Deadline { .. } | Self::GraceAfterDeadline { .. }, HostSeatReport::Ready)
            | (Self::HostSeatStarting { .. }, HostSeatReport::Starting)
            | (Self::EndPath { .. }, HostSeatReport::Starting | HostSeatReport::Ready) => {
                Err(HostSeatOutOfTurn)
            }
        }
    }

    /// The clock after the child sent `frame` at `now`. The first frame
    /// (the latch) takes any count; a later frame needs a larger count than
    /// the frame before it. The bound is the later of its old value and
    /// `now` plus one [`SHARED_BACKSTOP_MARGIN`]. Pure.
    pub(super) fn after(
        self,
        frame: &IsolatedEndPathFrame,
        now: Instant,
    ) -> Result<Self, ProgressNotGrowing> {
        let moved =
            |until: Option<Instant>| until.map(|until| until.max(now + SHARED_BACKSTOP_MARGIN));
        match self {
            Self::Deadline { until } => Ok(Self::EndPath {
                until: moved(until),
                last: frame.work,
            }),
            // The body returned before its child read the stop of the timeout.
            Self::GraceAfterDeadline { until } => Ok(Self::EndPath {
                until: moved(Some(until)),
                last: frame.work,
            }),
            Self::HostSeatStarting { .. } => Err(ProgressNotGrowing),
            Self::EndPath { until, last } => match frame.work > last {
                true => Ok(Self::EndPath {
                    until: moved(until),
                    last: frame.work,
                }),
                false => Err(ProgressNotGrowing),
            },
        }
    }
}

/// The bounds that the parent holds for one isolated run: its deadline, and
/// the stop of an operator cancel and the output limit of its task.
#[derive(Debug, Clone, Copy)]
struct RunBounds {
    deadline: IsolatedDeadline,
    cancel_stop: IsolatedCancelStop,
    output_limit: OutputLimit,
}

/// Run one task on the child and answer it. A fresh-process confirmation is
/// begun once the beats cover it, before the child takes it
/// ([`frame_of_work`]).
async fn run_one(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    work: AttemptWork,
    log: AttemptLog,
    bounds: RunBounds,
    answer: &mut TaskAnswer,
) -> AfterRun {
    let task_id = work.task_id();
    let bell = CancelBell::default();
    let key = AttemptFenceKey::new(task_id, work.claim_generation());
    let held = match hold_in_the_beats(shared, channel, key, &bell, log, answer) {
        Ok(held) => held,
        Err(after) => return after,
    };
    let Some(frame) = frame_of_work(work, shared.config.worker_id).await else {
        // The hold of the dispatch ends with this return: no child took it.
        answer.send(AttemptEnd::NotBegun);
        return AfterRun::NothingRan;
    };
    let held = admit_run(
        held,
        &channel.admissions(),
        RunFenceFacts {
            occupant: AttemptOccupant::Isolated {
                task_id: frame.task_id,
                claim_generation: frame.claim_generation,
            },
            claim_generation: frame.claim_generation,
            worker_id: frame.worker_id,
            attempt: frame.attempt,
            tree_root: frame.codec_root(),
            output_limit: bounds.output_limit,
            step: log.step,
        },
    );
    answer.child_took_it(channel.pid());
    // A refusal of the stored options runs no task code: a cancel of it
    // has nothing to stop, and its writes find the row moved.
    let (watch, grace) = match &frame.work {
        IsolatedWork::Run {
            cancel_grace_micros,
        } => (CancelWatch::Watching(&bell, &held), *cancel_grace_micros),
        IsolatedWork::Refusal(_) => (
            CancelWatch::NotWatching,
            cancel_grace_of(bounds.cancel_stop),
        ),
    };
    let run = SentRun {
        task_id,
        log,
        timeout: match bounds.deadline {
            IsolatedDeadline::NoDeadline => None,
            IsolatedDeadline::After(timeout) => Some(timeout),
        },
        grace,
    };
    let sent = send_run_frame(channel, frame, &held).await;
    let (first, clock) = match sent {
        Ok(()) => match first_answer_of_sent_run(shared, channel, &run, watch).await {
            SentRunWait::Answer { first, clock } => (first, clock),
            SentRunWait::StopRequested { cause, until } => {
                let stop = StopPhase {
                    task_id,
                    log,
                    until,
                    cancel_stop: bounds.cancel_stop,
                    cause,
                };
                return end_after_stop(shared, channel, stop, held, answer).await;
            }
            SentRunWait::NoticeNotSent(failure) => {
                drop(held);
                return end_at_send_failure(channel, task_id, log, failure, answer).await;
            }
        },
        Err(failure) => {
            drop(held);
            return end_at_send_failure(channel, task_id, log, failure, answer).await;
        }
    };
    answer_first(shared, channel, run, first, clock, held, answer).await
}

/// Holds the dispatch `key` in the runner beats with the bell `bell` and
/// the child of `channel`. `Err`: the beats failed closed; no beat would
/// cover the task, so it is not sent: it is answered `NotDispatched`, and
/// the slot kills the child with its lost-child path.
fn hold_in_the_beats(
    shared: &PoolShared,
    channel: &ChildChannel,
    key: AttemptFenceKey,
    bell: &CancelBell,
    log: AttemptLog,
    answer: &mut TaskAnswer,
) -> Result<HeldDispatch, AfterRun> {
    let child = SlotHeldChild::of(channel, &shared.spawner);
    match shared.live.hold(key, bell.clone(), Some(child)) {
        Ok(held) => Ok(held),
        Err(RegistryClosed) => {
            tracing::error!(
                task_run_id = %key.task_run_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                pid = channel.pid().get(),
                "the runner heartbeats failed closed; the task is not sent",
            );
            answer.send(AttemptEnd::NotDispatched(
                NotRunCause::RunnerBeatsFailedClosed,
            ));
            Err(AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: ReplaceReason::KilledByParent,
            })
        }
    }
}

/// Sends the run frame `frame` to the child of `channel`, with the run
/// lease of `held` computed right before the send, so the child's lease
/// ends no later than the window of the beat watchdog. The input is not
/// kept once the frame is written.
async fn send_run_frame(
    channel: &mut ChildChannel,
    frame: RunFrame,
    held: &HeldDispatch,
) -> Result<(), SendFailure> {
    let parent_frame = ParentFrame::Run {
        run: frame,
        run_lease: held.run_lease(),
    };
    let sent = channel.send(&parent_frame).await;
    drop(parent_frame);
    sent
}

/// What the wait for the first answer of a sent run gave.
enum SentRunWait {
    /// The child answered, the bound at which it is killed passed, or the
    /// pool's drain deadline came, while `clock` was the clock of the run.
    Answer { first: FirstAnswer, clock: RunClock },
    /// A stop was routed to the run for `cause`. The run is killed at `until`
    /// at the latest.
    StopRequested {
        cause: StopCause,
        until: Option<Instant>,
    },
    /// The child did not take the notice that the worker drains, or the stop
    /// of the timeout could not be encoded.
    NoticeNotSent(SendFailure),
}

/// Waits for the first answer of the sent run `run`, bounded by its timeout
/// from now, then by the grace of its body after the stop of the timeout, or
/// by the progress bound of its end path ([`RunClock`]), and by the drain
/// deadline of the pool; `watch` names the bell of a stop of the run.
async fn first_answer_of_sent_run(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    run: &SentRun,
    watch: CancelWatch<'_>,
) -> SentRunWait {
    let task_id = run.task_id;
    let mut clock = RunClock::starting_now(run.timeout);
    let mut draining_notified = false;
    loop {
        match first_answer_or_cancel(shared, channel, clock.until(), watch, draining_notified).await
        {
            RunWait::Answer(FirstAnswer::Wait(FrameWait::Frame(ChildFrame::IsolatedEndPath(
                end_path,
            )))) if end_path.task_id == task_id => {
                match clock.after(&end_path, Instant::now()) {
                    Ok(next) => clock = next,
                    Err(ProgressNotGrowing) => {
                        let first = FirstAnswer::Wait(FrameWait::Frame(
                            ChildFrame::IsolatedEndPath(end_path),
                        ));
                        return SentRunWait::Answer { first, clock };
                    }
                }
                #[cfg(any(test, feature = "test-support"))]
                super::end_path_clock_seen::note(task_id);
            }
            RunWait::Answer(FirstAnswer::Wait(FrameWait::Frame(ChildFrame::HostSeat(seat))))
                if seat.occupant.task_id() == task_id =>
            {
                match clock.after_host_seat(seat.report, run.timeout, Instant::now()) {
                    Ok(next) => clock = next,
                    Err(HostSeatOutOfTurn) => {
                        let frame = ChildFrame::HostSeat(seat);
                        let first = FirstAnswer::Wait(FrameWait::Frame(frame));
                        return SentRunWait::Answer { first, clock };
                    }
                }
            }
            RunWait::Answer(first @ FirstAnswer::Wait(FrameWait::Expired)) => {
                match clock.at_bound(Instant::now(), run.grace) {
                    AtBound::KillTheChild | AtBound::GiveUpTheChild => {
                        return SentRunWait::Answer { first, clock }
                    }
                    AtBound::StopTheBody { until } => {
                        clock = RunClock::GraceAfterDeadline { until };
                        // A body that is asked to stop needs no word of the drain.
                        draining_notified = true;
                        match send_timeout_stop(channel, run, until).await {
                            Ok(()) => {}
                            // The child takes no frame, so its body cannot see
                            // the stop.
                            Err(SendFailure::TimedOut | SendFailure::Write(_)) => {
                                return SentRunWait::Answer { first, clock }
                            }
                            Err(failure @ SendFailure::Encode(_)) => {
                                return SentRunWait::NoticeNotSent(failure)
                            }
                        }
                    }
                }
            }
            RunWait::Answer(first) => return SentRunWait::Answer { first, clock },
            RunWait::StopRequested(cause) => {
                return SentRunWait::StopRequested {
                    cause,
                    until: clock.last_bound(run.grace),
                }
            }
            RunWait::WorkerDraining => {
                draining_notified = true;
                let notice = ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { task_id },
                    cause: CancelRunCause::WorkerDraining,
                };
                if let Err(failure) = channel.send_notice(&notice).await {
                    return SentRunWait::NoticeNotSent(failure);
                }
            }
        }
    }
}

/// The timeout of `run` passed: sends its child the stop of the timeout, for at
/// most the grace of the body, which ends at `until`.
///
/// Errors: [`SendFailure::TimedOut`], after which a part of the frame can be on
/// the socket and the caller kills the child; the errors of
/// [`ChildChannel::send_notice`].
async fn send_timeout_stop(
    channel: &mut ChildChannel,
    run: &SentRun,
    until: Instant,
) -> Result<(), SendFailure> {
    tracing::info!(
        task_run_id = %run.task_id, attempt = run.log.attempt.get(), workflow_run_id = run.log.step.run_field(), step_seq = run.log.step.seq_field(), trace_id = run.log.trace_id.log_field(),
        timeout_micros = run.timeout.map(TaskTimeoutMicros::get),
        cancel_grace_micros = run.grace.get(),
        pid = channel.pid().get(),
        "a task reached its timeout_micros; sending the stop to its child",
    );
    let stop = timeout_stop_frame(run.task_id);
    match tokio::time::timeout_at(until, channel.send_notice(&stop)).await {
        Ok(sent) => sent,
        Err(_elapsed) => Err(SendFailure::TimedOut),
    }
}

/// The frame that tells an isolated child that the timeout of its run of
/// `task_id` passed. Pure.
fn timeout_stop_frame(task_id: uuid::Uuid) -> ParentFrame {
    ParentFrame::CancelRun {
        target: CancelTarget::Isolated { task_id },
        cause: CancelRunCause::Timeout,
    }
}

/// The end of a run whose frame, or a notice to it, could not be sent, after
/// the slot dropped its hold. A frame that failed to encode never reached the
/// child: it fails in the slot's own path, a defect (Python `_serve_slot`),
/// and the child is killed. A write that failed or timed out loses the child.
async fn end_at_send_failure(
    channel: &mut ChildChannel,
    task_id: uuid::Uuid,
    log: AttemptLog,
    failure: SendFailure,
    answer: &mut TaskAnswer,
) -> AfterRun {
    match failure {
        SendFailure::Encode(error) => {
            tracing::error!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                error = %error,
                "a frame of the run could not be encoded: {error}",
            );
            let lost = defect_kill(channel).await;
            answer.end_at_loss(channel, lost, EXIT_OF_THE_CHILD);
            AfterRun::Defect(SlotDefect::frame_not_encoded(&error))
        }
        failure @ (SendFailure::Write(_) | SendFailure::TimedOut) => {
            tracing::warn!(
                task_run_id = %task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                failure = %failure,
                "a frame of the run could not be sent; its child is killed",
            );
            let lost = lost_after_kill(channel).await;
            let end = EndAtLoss::WithChild {
                trigger: LossTrigger::SocketNotRead,
                stop: StopAtLoss::NoStop,
            };
            answer.end_at_loss(channel, lost, end);
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
    }
}

/// A run whose frame the child took: its task, its log fields, its timeout,
/// and its cancel grace, which the body has to stop after the timeout, and the
/// work that the body left before the cancel rounds.
#[derive(Debug, Clone, Copy)]
struct SentRun {
    task_id: uuid::Uuid,
    log: AttemptLog,
    timeout: Option<TaskTimeoutMicros>,
    grace: CancelGraceMicros,
}

/// Answers the sent run `run` by its first answer `first`, which came while
/// its clock was `clock`, with the hold of its dispatch `held`: a result of the
/// run, a body that returned with work left, a body that stopped after the
/// timeout, a frame out of turn, a loss of the child, the bound of the run, or
/// the drain deadline of the pool.
async fn answer_first(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    run: SentRun,
    first: FirstAnswer,
    clock: RunClock,
    held: HeldDispatch,
    answer: &mut TaskAnswer,
) -> AfterRun {
    let SentRun {
        task_id,
        log,
        timeout,
        grace,
    } = run;
    match first {
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::Result(result)))
            if result.task_id == task_id =>
        {
            drop(held);
            answer_result(channel, log, result, answer).await
        }
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::BodyReturned(returned)))
            if returned.task_id == task_id =>
        {
            tracing::debug!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                left = returned.left.count().get(),
                "the body returned with work left on its loop; the deadline no longer applies",
            );
            let leftover = LeftoverReturn {
                returned: BodyReturn {
                    end: returned.returned,
                    started_at: returned.started_at,
                },
                grace,
            };
            end_after_return(shared, channel, task_id, log, leftover, held, answer).await
        }
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::RunCancelled(stopped)))
            if stopped.task_id == task_id
                && matches!(clock, RunClock::GraceAfterDeadline { .. }) =>
        {
            drop(held);
            let end = reported_after_timeout(timeout, &stopped);
            answer_stopped_run(channel, log, &stopped, end, answer).await
        }
        FirstAnswer::Wait(FrameWait::Frame(other)) => {
            tracing::error!(
                task_run_id = %task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                frame = ?other,
                "an isolated child sent a frame out of turn",
            );
            drop(held);
            let lost = channel.discard_violating_child().await;
            child_gone_at_loss(channel, lost, answer)
        }
        FirstAnswer::Wait(FrameWait::Lost(lost)) => {
            drop(held);
            child_gone_at_loss(channel, lost, answer)
        }
        FirstAnswer::Wait(FrameWait::Expired)
            if matches!(clock, RunClock::HostSeatStarting { .. }) =>
        {
            drop(held);
            let lost = channel.discard_violating_child().await;
            child_gone_at_loss(channel, lost, answer)
        }
        FirstAnswer::Wait(FrameWait::Expired) => {
            drop(held);
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, end_at_bound(clock, timeout));
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: ReplaceReason::AtDeadline,
            }
        }
        FirstAnswer::DrainDeadline => {
            drop(held);
            kill_at_drain_deadline(shared, channel, run, clock, answer).await
        }
    }
}

/// The drain deadline of the pool passed while `clock` was the clock of `run`:
/// kills the child and answers the run. A run whose timeout passed first ends
/// by it. Every other run ends with the exit of its child, as the kill of a
/// stopping worker.
async fn kill_at_drain_deadline(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    run: SentRun,
    clock: RunClock,
    answer: &mut TaskAnswer,
) -> AfterRun {
    shared.drain_kills.note([run.task_id]);
    let lost = lost_after_kill(channel).await;
    match clock {
        RunClock::GraceAfterDeadline { .. } => {
            answer.end_at_loss(channel, lost, timeout_end(run.timeout));
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: ReplaceReason::AtDeadline,
            }
        }
        RunClock::Deadline { .. }
        | RunClock::HostSeatStarting { .. }
        | RunClock::EndPath { .. } => child_gone_at_loss(channel, lost, answer),
    }
}

/// Answers the run with the end of the loss `lost` of its child, and gives
/// the child as gone for the cause of the loss.
fn child_gone_at_loss(
    channel: &ChildChannel,
    lost: ChildLost,
    answer: &mut TaskAnswer,
) -> AfterRun {
    answer.end_at_loss(channel, lost, EXIT_OF_THE_CHILD);
    AfterRun::ChildGone {
        finished: TasksFinished::NoTask,
        reason: reason_of_loss(&lost),
    }
}

/// The run frame of `work` for a child of the worker `worker_id`: the frame
/// of a begun attempt, or the frame of a confirmation that its begin began
/// now. `None`: the begin began no attempt.
async fn frame_of_work(work: AttemptWork, worker_id: i32) -> Option<RunFrame> {
    match work {
        AttemptWork::Begun(frame) => Some(frame),
        AttemptWork::BeginOnReady {
            begin, input, work, ..
        } => match begin.begin().await {
            AttemptBegin::Begun(task) => Some(run_frame_of(&task, input, work, worker_id)),
            AttemptBegin::NotBegun => None,
        },
    }
}

/// The timeout of a task whose deadline passed. Only a task with a deadline
/// can pass it, so `timeout` is set; without one the wait has no bound.
fn passed_timeout(timeout: Option<TaskTimeoutMicros>) -> TaskTimeoutMicros {
    match timeout {
        Some(timeout) => timeout,
        None => unreachable!("a wait with no deadline cannot pass its deadline"),
    }
}

/// What ends a task whose deadline passed and whose child was killed. Pure.
fn timeout_end(timeout: Option<TaskTimeoutMicros>) -> EndAtLoss {
    EndAtLoss::TimedOut {
        timeout: passed_timeout(timeout),
    }
}

/// What ends a task whose child was killed at the bound of `clock`: its timeout,
/// or, after the return of its body, its stuck end path. A run whose seat still
/// starts has no body, so no timeout passed: it ends with its child. Pure.
fn end_at_bound(clock: RunClock, timeout: Option<TaskTimeoutMicros>) -> EndAtLoss {
    match clock {
        RunClock::Deadline { .. } | RunClock::GraceAfterDeadline { .. } => timeout_end(timeout),
        RunClock::HostSeatStarting { .. } => EXIT_OF_THE_CHILD,
        RunClock::EndPath { .. } => EndAtLoss::StuckAfterReturn,
    }
}

/// The end of a run whose deadline passed, and which its child then reported
/// as stopped with `stopped`. Pure.
fn reported_after_timeout(
    timeout: Option<TaskTimeoutMicros>,
    stopped: &RunCancelledFrame,
) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: passed_timeout(timeout),
        retry: RetryPlacement::SameClass,
        cancel: match stopped.body {
            CancelledBody::Ran => TimeoutCancel::Ended(CancelEnd::ReturnedAfterSignal),
            CancelledBody::NotStarted => TimeoutCancel::NoSignal,
        },
        seen: TimeoutSeen::ReportedByChild {
            start: AttemptStart::Reported {
                started_at: stopped.started_at,
            },
        },
    }
}

/// What the wait after `cancel_run` needs to know of the run.
struct StopPhase {
    task_id: uuid::Uuid,
    log: AttemptLog,
    /// The last bound of the run ([`RunClock::last_bound`]), if it has one.
    until: Option<Instant>,
    cancel_stop: IsolatedCancelStop,
    cause: StopCause,
}

/// The cause of the `cancel_run` frame of a stop. Pure.
fn cancel_run_cause(cause: StopCause) -> CancelRunCause {
    cause.as_cancel_run_cause()
}

/// What ends a stopped run whose child the worker killed before the child
/// reported the end. Pure.
fn killed_after_stop(cause: StopCause) -> EndAtLoss {
    match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => EndAtLoss::Own(AttemptEnd::Cancelled(CancelledEnd::ChildKilled)),
        StopCause::ClaimLost => EndAtLoss::ClaimLost(LostClaimEnd::ChildKilled),
    }
}

/// What ends a run that the slot sent a stop for `cause`, when its child is
/// lost before the child reported the end. After a stop request the run is
/// the stop-requested occupant of the exit of its child, by the trigger of
/// the rule `trigger`: its end carries the code of the loss, and the end of
/// its row cancels it. A lost claim ends as `claim_lost`. Pure.
fn stopped_run_at_loss(
    cause: StopCause,
    trigger: LossTrigger,
    claim_lost: LostClaimEnd,
) -> EndAtLoss {
    match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => EndAtLoss::WithChild {
            trigger,
            stop: StopAtLoss::StopRequested,
        },
        StopCause::ClaimLost => EndAtLoss::ClaimLost(claim_lost),
    }
}

/// The end of a stopped run that the child reported (`run_cancelled`).
/// Pure.
fn reported_after_stop(cause: StopCause, cancelled: &RunCancelledFrame) -> AttemptEnd {
    match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => cancelled_end(cancelled),
        StopCause::ClaimLost => AttemptEnd::ClaimLost(LostClaimEnd::ReportedByChild {
            start: AttemptStart::Reported {
                started_at: cancelled.started_at,
            },
        }),
    }
}

/// Log the stop that the slot sends to the child of the run.
fn log_stop(stop: &StopPhase, pid: ProcessId) {
    let StopPhase {
        task_id,
        log,
        cancel_stop,
        cause,
        ..
    } = stop;
    match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => tracing::info!(
            task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
            workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
            pid = pid.get(), cancel_stop = ?cancel_stop, cause = ?cause,
            "a stop was requested for the task; sending cancel_run to its child",
        ),
        StopCause::ClaimLost => tracing::warn!(
            task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
            workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
            pid = pid.get(),
            claim_lost_stop = ?IsolatedClaimLostStop::of(*cancel_stop),
            "the claim of the task is lost; sending the stop to its child",
        ),
    }
}

/// A stop was routed to the run (an operator cancel, or the loss of its
/// claim): send `cancel_run` with its cause, then wait for the end of the
/// run, bounded by its last bound, by the end of the grace of its stop, and by
/// the drain deadline of the pool. The end is the end of the stop
/// (`Cancelled`, or `ClaimLost`) unless the child ended the run before it
/// read the stop.
async fn end_after_stop(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    stop: StopPhase,
    held: HeldDispatch,
    answer: &mut TaskAnswer,
) -> AfterRun {
    log_stop(&stop, channel.pid());
    let StopPhase {
        task_id,
        log,
        until,
        cancel_stop,
        cause,
    } = stop;
    answer.cancel_sent(cause);
    let sent_at = Instant::now();
    let sent = channel
        .send(&ParentFrame::CancelRun {
            target: CancelTarget::Isolated { task_id },
            cause: cancel_run_cause(cause),
        })
        .await;
    match sent {
        Ok(()) => {}
        Err(SendFailure::Encode(error)) => {
            tracing::error!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                error = %error,
                "the cancel frame could not be encoded: {error}",
            );
            drop(held);
            let lost = defect_kill(channel).await;
            let end = stopped_run_at_loss(cause, LossTrigger::OfCause, LostClaimEnd::ChildKilled);
            answer.end_at_loss(channel, lost, end);
            return AfterRun::Defect(SlotDefect::frame_not_encoded(&error));
        }
        Err(failure @ (SendFailure::Write(_) | SendFailure::TimedOut)) => {
            tracing::warn!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                failure = %failure,
                "the cancel frame could not be sent; killing the child",
            );
            drop(held);
            let lost = lost_after_kill(channel).await;
            let end =
                stopped_run_at_loss(cause, LossTrigger::SocketNotRead, LostClaimEnd::ChildKilled);
            answer.end_at_loss(channel, lost, end);
            return AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            };
        }
    }
    let bound = CancelBound::of(until, grace_end_of(cause, cancel_stop, sent_at));
    let first = loop {
        // A frame of the end path or of the seat that the child sent before it
        // read the stop is not out of turn, and it moves no bound.
        match first_answer(&shared.board, channel, bound.until()).await {
            FirstAnswer::Wait(FrameWait::Frame(ChildFrame::IsolatedEndPath(end_path)))
                if end_path.task_id == task_id => {}
            FirstAnswer::Wait(FrameWait::Frame(ChildFrame::HostSeat(seat)))
                if seat.occupant.task_id() == task_id => {}
            other @ (FirstAnswer::Wait(
                FrameWait::Frame(
                    ChildFrame::Ready(_)
                    | ChildFrame::BootFailed(_)
                    | ChildFrame::Result(_)
                    | ChildFrame::BodyReturned(_)
                    | ChildFrame::LeftWorkEnded(_)
                    | ChildFrame::LeftWorkStuck(_)
                    | ChildFrame::SharedResult(_)
                    | ChildFrame::DeadlineFired(_)
                    | ChildFrame::SecondCancel(_)
                    | ChildFrame::CancelFired(_)
                    | ChildFrame::RunCancelled(_)
                    | ChildFrame::RunStuck(_)
                    | ChildFrame::LeftoverCancel(_)
                    | ChildFrame::LeftoverStuck(_)
                    | ChildFrame::EndProgress(_)
                    | ChildFrame::IsolatedEndPath(_)
                    | ChildFrame::HostSeat(_)
                    | ChildFrame::LoopBlocked(_)
                    | ChildFrame::HandlerStats(_)
                    | ChildFrame::NoticeEvents(_)
                    | ChildFrame::FeedWritten
                    | ChildFrame::WakeUpEnded(_)
                    | ChildFrame::WakeUpEndNotWritten(_)
                    | ChildFrame::WakeUpCodeMissing(_)
                    | ChildFrame::WakeUpStuck(_)
                    | ChildFrame::AttemptCall(_),
                )
                | FrameWait::Lost(_)
                | FrameWait::Expired,
            )
            | FirstAnswer::DrainDeadline) => break other,
        }
    };
    match first {
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::RunCancelled(cancelled)))
            if cancelled.task_id == task_id =>
        {
            drop(held);
            let end = reported_after_stop(cause, &cancelled);
            answer_stopped_run(channel, log, &cancelled, end, answer).await
        }
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::Result(result)))
            if result.task_id == task_id =>
        {
            // The run ended before the child read the cancel: its end is
            // written as without a cancel, and finds the row moved.
            drop(held);
            answer_result(channel, log, result, answer).await
        }
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::BodyReturned(returned)))
            if returned.task_id == task_id =>
        {
            // The body returned with work left before the child read the
            // cancel: as without a cancel.
            let leftover = LeftoverReturn {
                returned: BodyReturn {
                    end: returned.returned,
                    started_at: returned.started_at,
                },
                grace: cancel_grace_of(cancel_stop),
            };
            end_after_return(shared, channel, task_id, log, leftover, held, answer).await
        }
        FirstAnswer::Wait(FrameWait::Frame(other)) => {
            tracing::error!(
                task_run_id = %task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                frame = ?other,
                "an isolated child sent a frame out of turn after a stop",
            );
            drop(held);
            let lost = channel.discard_violating_child().await;
            let end = stopped_run_at_loss(cause, LossTrigger::OfCause, LostClaimEnd::ChildKilled);
            answer.end_at_loss(channel, lost, end);
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
        FirstAnswer::Wait(FrameWait::Lost(lost)) => {
            drop(held);
            let end = stopped_run_at_loss(cause, LossTrigger::OfCause, LostClaimEnd::ChildLost);
            answer.end_at_loss(channel, lost, end);
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
        FirstAnswer::Wait(FrameWait::Expired) => {
            tracing::warn!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                bound = ?bound, cause = ?cause,
                "a stopped task did not end in the grace of its stop or after its deadline; \
                 killing its child",
            );
            drop(held);
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, killed_after_stop(cause));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: bound.replace_reason(cause),
            }
        }
        FirstAnswer::DrainDeadline => {
            drop(held);
            shared.drain_kills.note([task_id]);
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, killed_after_stop(cause));
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
    }
}

/// The end of a cancelled run that the child reported: before the body, or
/// after the signal. An isolated child sends no second cancel. Pure.
fn cancelled_end(cancelled: &RunCancelledFrame) -> AttemptEnd {
    AttemptEnd::Cancelled(CancelledEnd::reported(
        cancelled.body,
        SecondCancelAfterSignal::NotSent,
        AttemptStart::Reported {
            started_at: cancelled.started_at,
        },
    ))
}

/// What follows a stopped run that the child reported (`run_cancelled`).
#[derive(Debug, Clone, Copy, PartialEq)]
enum AfterStoppedRun {
    /// The child serves on, and `rss` decides a recycle.
    ServesOn { rss: RssReading },
    /// The child ends itself: the slot sends it no task.
    EndsItself,
    /// `alive` pieces of the work of the body did not stop: the child is
    /// killed before the run ends.
    KillForLeftWork { alive: NonZeroU64 },
}

/// What follows the stopped run that the child reported with `cancelled`.
/// Pure.
fn after_stopped_run(cancelled: &RunCancelledFrame) -> AfterStoppedRun {
    match (&cancelled.task_loop, cancelled.child) {
        (CancelledLoop::WorkLeft(left), _) => AfterStoppedRun::KillForLeftWork {
            alive: left.count(),
        },
        (CancelledLoop::NoLeftWork(_), ChildAfterFrame::EndsItself) => AfterStoppedRun::EndsItself,
        (CancelledLoop::NoLeftWork(_), ChildAfterFrame::ServesOn) => {
            AfterStoppedRun::ServesOn { rss: cancelled.rss }
        }
    }
}

/// Answers a stopped run with `end`, which the child reported with
/// `cancelled`. The child of a body whose work did not stop is killed first,
/// and the run ends once none of its code can still write, as after
/// [`ChildFrame::LeftWorkStuck`].
async fn answer_stopped_run(
    channel: &mut ChildChannel,
    log: AttemptLog,
    cancelled: &RunCancelledFrame,
    end: AttemptEnd,
    answer: &mut TaskAnswer,
) -> AfterRun {
    match after_stopped_run(cancelled) {
        AfterStoppedRun::ServesOn { rss } => {
            answer.send(end);
            AfterRun::Serve { rss }
        }
        AfterStoppedRun::EndsItself => {
            answer.send(end);
            AfterRun::EndsItself
        }
        AfterStoppedRun::KillForLeftWork { alive } => {
            tracing::warn!(
                task_run_id = %cancelled.task_id, attempt = log.attempt.get(), workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(), trace_id = log.trace_id.log_field(),
                alive = alive.get(),
                "the work a stopped task left did not stop; killing its child",
            );
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, EndAtLoss::Own(end));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: ReplaceReason::LeftoverWork,
            }
        }
    }
}

/// What ends a task with no end of its own, by the cause of the loss of its
/// child: the exit of the child.
const EXIT_OF_THE_CHILD: EndAtLoss = EndAtLoss::WithChild {
    trigger: LossTrigger::OfCause,
    stop: StopAtLoss::NoStop,
};

/// Kill the child of a slot that hit a defect, wait for its exit, and
/// describe its end with the defect as its cause (Python `_clear_slot`).
async fn defect_kill(channel: &mut ChildChannel) -> ChildLost {
    let _ = channel.kill_for_caller().await;
    let _ = channel.wait_exit(channel.kill_wait()).await;
    channel.lost_for(LossCause::SlotDefect)
}

/// Answers the task of `answer` by the result frame `result` of its child:
/// the end of its attempt, or, for a failure of the child's own worker
/// code, the seat defect of [`end_at_reported_failure`].
async fn answer_result(
    channel: &mut ChildChannel,
    log: AttemptLog,
    result: ResultFrame,
    answer: &mut TaskAnswer,
) -> AfterRun {
    match AttemptEnd::reported(result.end, result.started_at) {
        ReportedEnd::Attempt(end) => {
            answer.send(end);
            match result.child {
                ChildAfterFrame::ServesOn => AfterRun::Serve { rss: result.rss },
                ChildAfterFrame::EndsItself => AfterRun::EndsItself,
            }
        }
        ReportedEnd::SeatDefect(detail) => {
            end_at_reported_failure(channel, log, &detail, answer).await
        }
    }
}

/// After a run end that the child reported as a failure of its own worker
/// code (`detail`): a seat defect. The slot kills the child (a child that
/// said it ends itself is killed too: the kill only bounds its own exit),
/// and the task ends with its share of the exit as the occupant of a seat
/// defect: seat end 25 with the exit facts of the child's exit, once the
/// exit is seen.
async fn end_at_reported_failure(
    channel: &mut ChildChannel,
    log: AttemptLog,
    detail: &FailureDetail,
    answer: &mut TaskAnswer,
) -> AfterRun {
    tracing::error!(
        task_run_id = %answer.occupant.task_id,
        attempt = log.attempt.get(),
        workflow_run_id = log.step.run_field(),
        step_seq = log.step.seq_field(),
        trace_id = log.trace_id.log_field(),
        pid = channel.pid().get(),
        detail = detail.as_str(),
        "the child reported a failure of its worker code for the task: a seat defect; the \
         child is killed and the task ends with its exit",
    );
    let lost = defect_kill(channel).await;
    answer.end_at_loss(channel, lost, EXIT_OF_THE_CHILD);
    AfterRun::Defect(SlotDefect::reported_by_child(detail))
}

/// After a panic while a task ran on the child: kill the child, and answer
/// the task when the panic left it open, as at a loss (Python
/// `_clear_slot`, `SlotHandle.loss_outcome`).
async fn end_at_defect(channel: &mut ChildChannel, answer: &mut TaskAnswer) {
    let lost = defect_kill(channel).await;
    let end = answer.end_at_slot_defect();
    if let Some(open) = answer.answer.take() {
        answer.settle(open, channel, lost, end);
    }
}

/// A body return with left work and the grace the child gives that work
/// before the cancel rounds.
struct LeftoverReturn {
    returned: BodyReturn,
    grace: CancelGraceMicros,
}

/// After a return with work left: wait for the report of that work, bounded
/// by [`isolated_leftover_backstop`]. What the body returned, with the start
/// of its attempt, is the end at every end of the child. The task finished:
/// its body returned.
async fn end_after_return(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    task_id: uuid::Uuid,
    log: AttemptLog,
    leftover: LeftoverReturn,
    held: HeldDispatch,
    answer: &mut TaskAnswer,
) -> AfterRun {
    let LeftoverReturn { returned, grace } = leftover;
    let returned_end = match AttemptEnd::returned(returned) {
        ReportedEnd::Attempt(end) => end,
        ReportedEnd::SeatDefect(detail) => {
            drop(held);
            return end_at_reported_failure(channel, log, &detail, answer).await;
        }
    };
    answer.body_returned(returned_end.clone());
    let until = Some(Instant::now() + isolated_leftover_backstop(grace));
    match first_answer(&shared.board, channel, until).await {
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::LeftWorkEnded(ended)))
            if ended.task_id == task_id =>
        {
            drop(held);
            answer.send(returned_end);
            // Cancelled code can leave broken state: the child is replaced.
            AfterRun::Retire
        }
        FirstAnswer::Wait(FrameWait::Frame(ChildFrame::LeftWorkStuck(stuck)))
            if stuck.task_id == task_id =>
        {
            tracing::warn!(
                task_run_id = %task_id, attempt = log.attempt.get(), trace_id = log.trace_id.log_field(),
                workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(),
                alive = stuck.still.count().get(),
                "the work a task left did not stop; killing its child",
            );
            drop(held);
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, EndAtLoss::Own(returned_end));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: ReplaceReason::LeftoverWork,
            }
        }
        FirstAnswer::Wait(FrameWait::Expired) => {
            // The child did not report how the work it holds ended.
            drop(held);
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, EndAtLoss::Own(returned_end));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: ReplaceReason::LeftoverWork,
            }
        }
        FirstAnswer::DrainDeadline => {
            drop(held);
            // The child still holds the work the task left on its loop
            // (Python `_kill_at_deadline`: the handle still has its child).
            shared.drain_kills.note([task_id]);
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, EndAtLoss::Own(returned_end));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: ReplaceReason::KilledByParent,
            }
        }
        FirstAnswer::Wait(FrameWait::Frame(other)) => {
            tracing::error!(
                task_run_id = %task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                frame = ?other,
                "an isolated child sent a frame out of turn",
            );
            drop(held);
            let lost = channel.discard_violating_child().await;
            answer.end_at_loss(channel, lost, EndAtLoss::Own(returned_end));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: reason_of_loss(&lost),
            }
        }
        FirstAnswer::Wait(FrameWait::Lost(lost)) => {
            drop(held);
            answer.end_at_loss(channel, lost, EndAtLoss::Own(returned_end));
            AfterRun::ChildGone {
                finished: TasksFinished::AtLeastOne,
                reason: reason_of_loss(&lost),
            }
        }
    }
}

#[cfg(test)]
mod answer_at_drain_tests;
#[cfg(test)]
mod answer_tests;
#[cfg(test)]
mod stalled_notice_tests;
