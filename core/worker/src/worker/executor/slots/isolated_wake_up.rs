//! One wake-up on an isolated slot: the slot holds
//! the wake-up in the registry of held wake-ups (its lease, the kill of a
//! self-stop), sends `run_wake_up` with the lease, and waits for the end
//! that the child reports.
//!
//! Rules of one wake-up:
//! - `wake_up_ended`: the child committed the end; the child serves on (or
//!   ends itself, as its frame says).
//! - `wake_up_code_missing`: the child has no code of the workflow version, and
//!   ran nothing; the worker gives the wake-up back.
//! - `wake_up_end_not_written`: the child could not commit the end; the
//!   worker writes it, and the child serves on.
//! - `wake_up_stuck`: the body did not stop within its cancel grace; the
//!   slot kills the child, and the wake-up is a stuck occupant of the exit
//!   (a certain culprit).
//! - The bound of the worker: a child that reports nothing for the time
//!   limit of the wake-up, its cancel grace and [`WAKE_UP_REPORT_MARGIN`]
//!   after the frame is killed, and the wake-up is a stuck occupant of the
//!   exit.
//! - The stop of the pools: the slot sends `cancel_wake_up` once; the child
//!   ends the wake-up and reports it. At the drain deadline the child is
//!   killed, and the wake-up is an occupant of an exit at the worker's stop.
//! - A child lost with the wake-up, or one that sent a frame out of turn,
//!   is an exit with the wake-up as its occupant, settled once by the
//!   worker. A killed child whose exit is not seen within the kill wait may
//!   still run the wake-up: the wake-up waits for the exit, or for the seat
//!   lease bound of the child ([`super::unseen_exit`]).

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

use super::board::PoolBoard;
use super::booting::lost_after_kill;
use super::child_exit::{ChildExitReport, LossTrigger, WakeUpSlotOccupant};
use super::defects::{CatchPanic, SlotDefect, TasksFinished};
use super::dispatch::NotRunCause;
use super::isolated::{first_answer, AfterRun, FirstAnswer};
use super::pool::{PoolShared, QueuedWakeUp, SlotHeldChild};
use super::replacement::reason_of_loss;
use super::seat_runs::SHARED_BACKSTOP_MARGIN;
use super::wake_up_end::{ConfirmationBegin, WakeUpAnswer, WakeUpEnd, WakeUpWork};
use crate::worker::cancel_router::{
    CancelBell, HeldWakeUp, RegistryClosed, WakeUpFenceKey, WakeUpSignal,
};
use crate::worker::executor::child_host::CHILD_POOL_CHECKOUT_WAIT_SECONDS;
use crate::worker::executor::protocol::{ChildFrame, ParentFrame, ProcessId, WakeUpFrame};
use crate::worker::executor::supervisor::{
    ChildChannel, ChildExit, ChildLost, FrameWait, LossCause, SendFailure,
};
use crate::worker::probation::{ChildExitTrigger, WakeUpStuck};
use perennial_core_durable::host::running_body::wake_up_report::{
    ChildAfterFrame, WakeUpCancelCause, WakeUpEndedFrame, WakeUpStuckFrame,
};
use perennial_core_model::core::reported_work::RssReading;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_telemetry::telemetry::labels::ReplaceReason;

/// The time past the time limit and the cancel grace of a wake-up that the
/// worker waits for its report: the child's last transaction may wait for a
/// connection of its pool ([`CHILD_POOL_CHECKOUT_WAIT_SECONDS`]), and the
/// shared backstop margin covers the report's way.
pub const WAKE_UP_REPORT_MARGIN: Duration =
    Duration::from_secs(CHILD_POOL_CHECKOUT_WAIT_SECONDS as u64)
        .saturating_add(SHARED_BACKSTOP_MARGIN);

/// Runs the wake-up `queued` on the child of `channel`, which finished
/// `occupants_done` occupants before it, and answers it. A fresh-process
/// confirmation is begun first, on this ready child; one that its begin did
/// not begin is answered `NotBegun`, and the child ran nothing. A panic
/// while it runs is a defect: the child is killed and the wake-up answered
/// here.
pub(super) async fn serve_wake_up(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    queued: QueuedWakeUp,
    occupants_done: u64,
) -> AfterRun {
    let QueuedWakeUp {
        work,
        waits_for: _,
        answer,
    } = queued;
    let occupant = IsolatedWakeUp {
        workflow_run_id: work.workflow_run_id(),
        occupants_done,
    };
    let mut answer = WakeUpSeatAnswer::new(answer, occupant, Arc::clone(&shared.board));
    let frame = match work {
        WakeUpWork::Begun(frame) => frame,
        WakeUpWork::BeginOnReady(begin) => match begin.begin().await {
            ConfirmationBegin::Begun(frame) => *frame,
            ConfirmationBegin::NotBegun => {
                answer.send(WakeUpEnd::NotBegun);
                return AfterRun::NothingRan;
            }
        },
    };
    match CatchPanic::new(run_wake_up(shared, channel, frame, &mut answer)).await {
        Ok(after) => after,
        Err(payload) => {
            let defect = SlotDefect::panicked(payload.as_ref());
            let lost = defect_kill(channel).await;
            answer.end_at_loss(channel, lost, LossTrigger::OfCause, OccupantAtExit::Running);
            AfterRun::Defect(defect)
        }
    }
}

/// The wake-up of an isolated child as the one occupant of its exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IsolatedWakeUp {
    workflow_run_id: Uuid,
    /// The occupants that the child finished before this wake-up.
    occupants_done: u64,
}

impl IsolatedWakeUp {
    /// The end of the wake-up at an exit of its child by `trigger` (lost by
    /// `lost`): its share of the report of the exit, of which it is the one
    /// occupant. Pure.
    fn lost_with_child(
        self,
        trigger: ChildExitTrigger,
        lost: &ChildLost,
        at_exit: OccupantAtExit,
    ) -> WakeUpEnd {
        let stuck = match at_exit {
            OccupantAtExit::Running => WakeUpStuck::NotStuck,
            OccupantAtExit::Stuck(held_in) => held_in,
        };
        let exit = ChildExitReport::new(
            ExecutionMode::Isolated,
            self.occupants_done,
            trigger,
            Vec::new(),
            vec![WakeUpSlotOccupant {
                workflow_run_id: self.workflow_run_id,
                stuck,
                own_time_limit_passed: stuck.is_stuck(),
            }],
            lost,
        );
        WakeUpEnd::LostWithChild(ChildExitReport::wake_up_share_of(
            &exit,
            self.workflow_run_id,
        ))
    }
}

/// The answer of the wake-up on the slot, kept outside the code that runs
/// it, so that a defect in that code still answers it.
pub(super) struct WakeUpSeatAnswer {
    answer: Option<WakeUpAnswer>,
    occupant: IsolatedWakeUp,
    /// Where the wake-up waits for the exit of its lost child.
    board: Arc<PoolBoard>,
}

impl WakeUpSeatAnswer {
    fn new(answer: WakeUpAnswer, occupant: IsolatedWakeUp, board: Arc<PoolBoard>) -> Self {
        Self {
            answer: Some(answer),
            occupant,
            board,
        }
    }

    fn child_took_it(&mut self, pid: ProcessId) {
        if let Some(answer) = &mut self.answer {
            answer.child_took_it(pid);
        }
    }

    /// Answers the wake-up.
    ///
    /// # Panics
    ///
    /// When the wake-up was answered already: a defect of the slot.
    fn send(&mut self, end: WakeUpEnd) {
        match self.answer.take() {
            Some(answer) => answer.send(end),
            None => panic!(
                "the wake-up of workflow run {} on an isolated slot was answered twice",
                self.occupant.workflow_run_id
            ),
        }
    }

    /// Answers the wake-up, when still open, as the occupant of the exit of
    /// the child of `channel`, lost by `lost`: its share of the report of the
    /// exit, by the trigger of the rule `trigger`, once none of the code of
    /// the child can still write ([`PoolBoard::settle_loss`]). The slot
    /// killed the child, waited one kill wait for its exit and ended the
    /// lease of the wake-up. A wake-up answered before (a defect after its
    /// end) is left as it is.
    fn end_at_loss(
        &mut self,
        channel: &ChildChannel,
        lost: ChildLost,
        trigger: LossTrigger,
        at_exit: OccupantAtExit,
    ) {
        let Some(answer) = self.answer.take() else {
            return;
        };
        let occupant = self.occupant;
        self.board
            .settle_loss(lost, channel.exit_watch(), move |lost| {
                answer.send(occupant.lost_with_child(trigger.of(lost), lost, at_exit));
            });
    }
}

/// Whether the wake-up was stuck when its child exited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OccupantAtExit {
    /// It ran with no report of a stuck body.
    Running,
    /// It did not stop within its cancel grace (its own report, or the
    /// worker's bound of its time limit passed). The state says what held it.
    Stuck(WakeUpStuck),
}

/// Holds the wake-up, sends its frame, waits for its end and answers it.
async fn run_wake_up(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    frame: WakeUpFrame,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    let key = WakeUpFenceKey::new(frame.workflow_run_id, frame.claim_generation);
    let control = SlotHeldChild::of(channel, &shared.spawner);
    let bell = CancelBell::default();
    let held = match shared
        .wake_ups
        .hold(ExecutionMode::Isolated, key, bell.clone(), Some(control))
    {
        Ok(held) => held,
        Err(RegistryClosed) => {
            tracing::error!(
                workflow_run_id = %key.workflow_run_id,
                wake_up_generation = key.claim_generation,
                pid = channel.pid().get(),
                "the runner heartbeats failed closed; the wake-up is not sent",
            );
            answer.send(WakeUpEnd::NotDispatched(
                NotRunCause::RunnerBeatsFailedClosed,
            ));
            return AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: ReplaceReason::KilledByParent,
            };
        }
    };
    answer.child_took_it(channel.pid());
    let until = Instant::now() + report_bound(&frame);
    let sent = channel
        .send(&ParentFrame::RunWakeUp {
            wake_up: frame,
            run_lease: held.run_lease(),
        })
        .await;
    if let Err(failure) = sent {
        // No lease frame goes to a child that the slot kills.
        drop::<HeldWakeUp>(held);
        return after_unsent(channel, key, failure, answer).await;
    }
    let signals = HeldSignals {
        held: &held,
        bell: &bell,
    };
    let wait = wait_for_end(shared, channel, &signals, until).await;
    drop::<HeldWakeUp>(held);
    end_of(channel, key, wait, answer).await
}

/// The worker's bound of the report of a wake-up of `frame`, from the send
/// of its frame: its time limit, its cancel grace and
/// [`WAKE_UP_REPORT_MARGIN`]. Pure.
fn report_bound(frame: &WakeUpFrame) -> Duration {
    Duration::from_micros(frame.wake_up_time_limit_micros)
        .saturating_add(Duration::from_micros(frame.cancel_grace_micros))
        .saturating_add(WAKE_UP_REPORT_MARGIN)
}

/// After a run frame, a cancel or a linger signal that did not reach the
/// child: an encode failure is a defect of the slot; a write that failed or
/// timed out kills the child, an exit that no frame of the wake-up caused: an
/// unexplained death.
async fn after_unsent(
    channel: &mut ChildChannel,
    key: WakeUpFenceKey,
    failure: SendFailure,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    match failure {
        SendFailure::Encode(error) => {
            tracing::error!(
                workflow_run_id = %key.workflow_run_id,
                wake_up_generation = key.claim_generation,
                %error,
                "a frame of the wake-up could not be encoded: {error}",
            );
            let lost = defect_kill(channel).await;
            answer.end_at_loss(channel, lost, LossTrigger::OfCause, OccupantAtExit::Running);
            AfterRun::Defect(SlotDefect::frame_not_encoded(&error))
        }
        failure @ (SendFailure::Write(_) | SendFailure::TimedOut) => {
            tracing::warn!(
                workflow_run_id = %key.workflow_run_id,
                wake_up_generation = key.claim_generation,
                %failure,
                "a frame of the wake-up could not be sent; its child is killed",
            );
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(
                channel,
                lost,
                LossTrigger::SocketNotRead,
                OccupantAtExit::Running,
            );
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
    }
}

/// What ended the wait for the end of a wake-up.
enum WakeUpWait {
    Frame(ChildFrame),
    Lost(ChildLost),
    /// The worker's bound of the report passed.
    BoundPassed,
    DrainDeadline,
    /// The child did not take a cancel or a linger signal.
    NoticeNotSent(SendFailure),
}

/// The held wake-up of a slot and the bell of its linger signals.
pub(super) struct HeldSignals<'a> {
    pub held: &'a HeldWakeUp,
    pub(super) bell: &'a CancelBell,
}

/// Waits for the report of the held wake-up until `until`, the drain
/// deadline, or a loss of the child. At the stop of the pools it sends
/// `cancel_wake_up` once and waits on; each linger signal that the worker
/// routes to the wake-up goes to the child as its frame. A child that does not
/// take one of them ends the wait.
async fn wait_for_end(
    shared: &PoolShared,
    channel: &mut ChildChannel,
    signals: &HeldSignals<'_>,
    until: Instant,
) -> WakeUpWait {
    let key = signals.held.key();
    let mut cancel_sent = false;
    loop {
        let stopping = async {
            match cancel_sent {
                true => std::future::pending::<()>().await,
                false => shared.board.stop.cancelled().await,
            }
        };
        let first = tokio::select! {
            biased;
            first = first_answer(&shared.board, channel, Some(until)) => first,
            () = stopping => {
                cancel_sent = true;
                match send_cancel(channel, key).await {
                    Ok(()) => continue,
                    Err(failure) => return WakeUpWait::NoticeNotSent(failure),
                }
            }
            () = signals.bell.rung() => {
                match send_linger_signal(channel, signals.held).await {
                    Ok(()) => continue,
                    Err(failure) => return WakeUpWait::NoticeNotSent(failure),
                }
            }
        };
        return match first {
            FirstAnswer::Wait(FrameWait::Frame(frame)) => WakeUpWait::Frame(frame),
            FirstAnswer::Wait(FrameWait::Lost(lost)) => WakeUpWait::Lost(lost),
            FirstAnswer::Wait(FrameWait::Expired) => WakeUpWait::BoundPassed,
            FirstAnswer::DrainDeadline => WakeUpWait::DrainDeadline,
        };
    }
}

/// Sends `cancel_wake_up` for the worker's stop to the child of the
/// wake-up `key` ([`ChildChannel::send_notice`]).
async fn send_cancel(channel: &mut ChildChannel, key: WakeUpFenceKey) -> Result<(), SendFailure> {
    let cancel = ParentFrame::CancelWakeUp {
        workflow_run_id: key.workflow_run_id,
        claim_generation: key.claim_generation,
        cause: WakeUpCancelCause::WorkerStop,
    };
    channel.send_notice(&cancel).await
}

/// Sends the linger signal that waits for the held wake-up, if any, as its
/// frame ([`ChildChannel::send_notice`]).
async fn send_linger_signal(
    channel: &mut ChildChannel,
    held: &HeldWakeUp,
) -> Result<(), SendFailure> {
    match held.take_signal() {
        Some(signal) => channel.send_notice(&linger_frame(held.key(), signal)).await,
        None => Ok(()),
    }
}

/// The frame of the linger signal `signal` to the wake-up `key`. The run
/// and its generation name the wake-up in any child, isolated or shared.
/// Pure.
pub(super) fn linger_frame(key: WakeUpFenceKey, signal: WakeUpSignal) -> ParentFrame {
    match signal {
        WakeUpSignal::LingerWake => ParentFrame::WakeUpLingerWake {
            workflow_run_id: key.workflow_run_id,
            claim_generation: key.claim_generation,
        },
        WakeUpSignal::SuspendLingerNow => ParentFrame::SuspendLingerNow {
            workflow_run_id: key.workflow_run_id,
            claim_generation: key.claim_generation,
        },
    }
}

/// Answers the wake-up `key` by `wait`, and gives what the slot does next.
async fn end_of(
    channel: &mut ChildChannel,
    key: WakeUpFenceKey,
    wait: WakeUpWait,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    match wait {
        WakeUpWait::Frame(frame) => end_of_frame(channel, key, frame, answer).await,
        WakeUpWait::Lost(lost) => {
            answer.end_at_loss(channel, lost, LossTrigger::OfCause, OccupantAtExit::Running);
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
        WakeUpWait::BoundPassed => {
            tracing::error!(
                workflow_run_id = %key.workflow_run_id,
                wake_up_generation = key.claim_generation,
                "the child sent no end of the wake-up within its time limit, its cancel grace and \
                 the report margin; the child is killed and the wake-up is stuck"
            );
            kill_stuck(channel, WakeUpStuck::InCodeOfTheRun, answer).await
        }
        WakeUpWait::DrainDeadline => {
            let lost = lost_after_kill(channel).await;
            answer.end_at_loss(channel, lost, LossTrigger::OfCause, OccupantAtExit::Running);
            AfterRun::ChildGone {
                finished: TasksFinished::NoTask,
                reason: reason_of_loss(&lost),
            }
        }
        WakeUpWait::NoticeNotSent(failure) => after_unsent(channel, key, failure, answer).await,
    }
}

/// Answers the wake-up `key` by the child's `frame`: an end of this
/// wake-up ends it; any other frame (an end of another wake-up, a frame of
/// a task) is out of turn.
async fn end_of_frame(
    channel: &mut ChildChannel,
    key: WakeUpFenceKey,
    frame: ChildFrame,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    let out_of_turn = match frame {
        ChildFrame::WakeUpEnded(ended) => {
            match is_of(key, ended.workflow_run_id, ended.claim_generation) {
                true => return ended_by_child(ended, answer),
                false => ChildFrame::WakeUpEnded(ended),
            }
        }
        ChildFrame::WakeUpEndNotWritten(not_written) => {
            match is_of(
                key,
                not_written.workflow_run_id,
                not_written.claim_generation,
            ) {
                true => {
                    answer.send(WakeUpEnd::EndNotWritten(not_written));
                    return AfterRun::Serve {
                        rss: RssReading::Unreadable,
                    };
                }
                false => ChildFrame::WakeUpEndNotWritten(not_written),
            }
        }
        ChildFrame::WakeUpCodeMissing(missing) => {
            match is_of(key, missing.workflow_run_id, missing.claim_generation) {
                true => {
                    answer.send(WakeUpEnd::CodeMissing);
                    return AfterRun::NothingRan;
                }
                false => ChildFrame::WakeUpCodeMissing(missing),
            }
        }
        ChildFrame::WakeUpStuck(stuck) => {
            match is_of(key, stuck.workflow_run_id, stuck.claim_generation) {
                true => return stuck_by_child(channel, key, &stuck, answer).await,
                false => ChildFrame::WakeUpStuck(stuck),
            }
        }
        other @ (ChildFrame::Ready(_)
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
        | ChildFrame::DeadlineMoved(_)
        | ChildFrame::LoopBlocked(_)
        | ChildFrame::NoticeEvents(_)
        | ChildFrame::FeedWritten
        | ChildFrame::AttemptCall(_)
        | ChildFrame::HandlerStats(_)) => other,
    };
    frame_out_of_turn(channel, key, &out_of_turn, answer).await
}

/// The wake-up ended in its child with `ended`, which the child committed.
fn ended_by_child(ended: WakeUpEndedFrame, answer: &mut WakeUpSeatAnswer) -> AfterRun {
    let after = match ended.child {
        ChildAfterFrame::ServesOn => AfterRun::Serve { rss: ended.rss },
        ChildAfterFrame::EndsItself => AfterRun::EndsItself,
    };
    answer.send(WakeUpEnd::Ended(ended));
    after
}

/// The child reported the wake-up `key` stuck: the slot kills the child.
async fn stuck_by_child(
    channel: &mut ChildChannel,
    key: WakeUpFenceKey,
    stuck: &WakeUpStuckFrame,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    tracing::error!(
        workflow_run_id = %key.workflow_run_id,
        wake_up_generation = key.claim_generation,
        phase = stuck.phase.as_str(),
        "the wake-up did not stop within its cancel grace; its child is killed"
    );
    kill_stuck(channel, WakeUpStuck::reported_in(stuck.phase), answer).await
}

/// The child sent `frame` out of turn while it ran the wake-up `key`: a
/// protocol violation; the child is discarded, and the wake-up is the
/// occupant of its exit.
async fn frame_out_of_turn(
    channel: &mut ChildChannel,
    key: WakeUpFenceKey,
    frame: &ChildFrame,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    tracing::error!(
        workflow_run_id = %key.workflow_run_id,
        wake_up_generation = key.claim_generation,
        frame = ?frame,
        "an isolated child sent a frame out of turn while it ran a wake-up"
    );
    let lost = channel.discard_violating_child().await;
    answer.end_at_loss(channel, lost, LossTrigger::OfCause, OccupantAtExit::Running);
    AfterRun::ChildGone {
        finished: TasksFinished::NoTask,
        reason: reason_of_loss(&lost),
    }
}

/// Whether a frame of `workflow_run_id` and `claim_generation` is of the
/// wake-up `key`. Pure.
fn is_of(key: WakeUpFenceKey, workflow_run_id: Uuid, claim_generation: i64) -> bool {
    key.workflow_run_id == workflow_run_id && key.claim_generation == claim_generation
}

/// Kills the child of a wake-up that `held_in` held, and answers the wake-up as
/// the stuck occupant of the exit. The child is replaced for the
/// stuck wake-up ([`ReplaceReason::WakeUpStuck`]).
async fn kill_stuck(
    channel: &mut ChildChannel,
    held_in: WakeUpStuck,
    answer: &mut WakeUpSeatAnswer,
) -> AfterRun {
    let lost = lost_after_kill(channel).await;
    answer.end_at_loss(
        channel,
        lost,
        LossTrigger::StuckOccupant,
        OccupantAtExit::Stuck(held_in),
    );
    AfterRun::ChildGone {
        finished: TasksFinished::NoTask,
        reason: ReplaceReason::WakeUpStuck,
    }
}

/// Kills the child of a slot that hit a defect, waits for its exit, and
/// describes its end with the defect as its cause.
async fn defect_kill(channel: &mut ChildChannel) -> ChildLost {
    let _killed = channel.kill_for_caller().await;
    let _exit: ChildExit = channel.wait_exit(channel.kill_wait()).await;
    channel.lost_for(LossCause::SlotDefect)
}

#[cfg(test)]
mod stalled_notice_tests;
