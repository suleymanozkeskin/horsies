//! One run of a test runtime on a shared seat: the rules of the shared slot
//! for a child in this process that has one seat. The table of the run
//! ([`SeatRuns`]), its backstop, the reasons of a kill and the end at a kill
//! are those of the slot ([`super`]). No worker drains here and no neighbour
//! shares the child, so a child whose run has no time left is killed at once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;

use tokio::time::Instant;

use super::super::child_exit::ChildExitReport;
use super::super::dispatch::AttemptEnd;
use super::super::in_process::{
    exited_child, killed_child, ChildAfterRun, InProcessSlot, RunOver, SlotEvent,
};
use super::super::seat_runs::{
    check_due_backstop, Backstop, BodyClock, CancelSend, ChildService, CloseReason, DueCheck,
    FirstRearm, FrameOutOfTurn, RunResult, RunStopReport, RunWork, SeatRun, SeatRuns,
    SharedChildKind, StopReportFrame, StopStep,
};
use super::super::shared_stop::{KillReason, KillSent};
use super::{mode_of, own_end_at_exit, slot_occupant, trigger_of_shared_exit, SharedLoss};
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::child_host::FromChild;
use crate::worker::executor::protocol::{
    CancelTarget, ChildFrame, ParentFrame, RunLease, RunRef, SharedResultFrame, SharedRunFrame,
};
use crate::worker::executor::supervisor::{ChildLost, LossCause, Reception};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::events::AttemptNumber;

/// What the slot does after an event of its run.
enum Step {
    /// The run goes on.
    Wait,
    /// The child reported the end of the run.
    Ended(AttemptEnd),
    /// The slot kills the child for this reason.
    Kill(KillReason),
    /// The child broke the protocol: the slot kills it.
    Discard,
}

/// The one run of the child, as the slot knows it.
struct OneSeat {
    kind: SharedChildKind,
    run: RunRef,
    attempt: AttemptNumber,
    step: LoggedStep,
    runs: SeatRuns<()>,
    sent_at: Instant,
    backstop: Backstop,
    /// Whether the child takes another run after this one.
    service: ChildService,
}

/// Runs `frame` on the child of `slot`, a child of `kind`, to its end.
pub(in crate::worker::executor::slots) async fn run_to_end(
    slot: &mut InProcessSlot,
    kind: SharedChildKind,
    frame: SharedRunFrame,
) -> RunOver {
    let mut seat = OneSeat::of(kind, &frame, Instant::now());
    slot.send(ParentFrame::SharedRun {
        run: frame,
        run_lease: RunLease::NotEnforced,
    })
    .await;
    loop {
        let step = match slot.next(seat.backstop.due_at()).await {
            SlotEvent::FromChild(FromChild::Frame(frame)) => seat.on_frame(frame),
            SlotEvent::FromChild(FromChild::CallsOverBound) => Step::Discard,
            SlotEvent::FromChild(FromChild::Exited(exit)) => {
                return seat.end_at_loss(KillSent::NotSent, &exited_child(exit))
            }
            SlotEvent::StopRequested(cause) => {
                if let Some(run) = seat.takes_stop(cause) {
                    slot.send(ParentFrame::CancelRun {
                        target: CancelTarget::Shared(run),
                        cause: cause.as_cancel_run_cause(),
                    })
                    .await;
                }
                Step::Wait
            }
            SlotEvent::Expired => seat.on_due_backstop(Instant::now()),
        };
        match step {
            Step::Wait => {}
            Step::Ended(end) => return seat.over(end),
            Step::Kill(reason) => return seat.end_at_kill(reason),
            Step::Discard => {
                let lost = killed_child(LossCause::ProtocolViolation);
                return seat.end_at_loss(KillSent::NotSent, &lost);
            }
        }
    }
}

impl OneSeat {
    /// The run of `frame` on a child of `kind`, sent at `sent_at`.
    fn of(kind: SharedChildKind, frame: &SharedRunFrame, sent_at: Instant) -> Self {
        let run = RunRef {
            dispatch: frame.dispatch,
            task_id: frame.task_id,
        };
        let work = RunWork::of(&frame.work);
        let mut runs = SeatRuns::new(NonZeroUsize::MIN);
        runs.add(SeatRun {
            run,
            work,
            clock: BodyClock::From(sent_at),
            report: RunStopReport::NotReported,
            attached: (),
        });
        Self {
            kind,
            run,
            attempt: frame.attempt,
            step: LoggedStep::from(frame.workflow),
            runs,
            sent_at,
            backstop: Backstop::after_send(work, sent_at),
            service: ChildService::Open,
        }
    }

    /// Reads `frame`, as the slot does ([`super::on_frame`]). A frame out of
    /// turn breaks the protocol.
    fn on_frame(&mut self, frame: ChildFrame) -> Step {
        let read = match frame {
            ChildFrame::SharedResult(result) => self.on_result(result),
            ChildFrame::DeadlineFired(run) => self.on_deadline(run),
            ChildFrame::CancelFired(run) => self.on_cancel_fired(run),
            ChildFrame::SecondCancel(run) => {
                self.on_stop_report(&StopReportFrame::SecondCancel(run))
            }
            ChildFrame::RunStuck(stuck) => self.on_stop_report(&StopReportFrame::RunStuck(stuck)),
            ChildFrame::LeftoverCancel(cancel) => {
                self.on_stop_report(&StopReportFrame::LeftoverCancel(cancel))
            }
            ChildFrame::LeftoverStuck(stuck) => {
                self.on_stop_report(&StopReportFrame::LeftoverStuck(stuck))
            }
            ChildFrame::EndProgress(progress) => {
                self.runs.note_end_progress(&progress).map(|rearm| {
                    self.rearm(rearm);
                    Step::Wait
                })
            }
            ChildFrame::HostSeat(seat) => self
                .runs
                .note_host_seat(self.run, seat.report, Instant::now())
                .map(|rearm| {
                    self.rearm(rearm);
                    Step::Wait
                }),
            ChildFrame::DeadlineMoved(moved) => self
                .runs
                .note_deadline_moved(&moved, Instant::now())
                .map(|rearm| {
                    self.rearm(rearm);
                    Step::Wait
                }),
            ChildFrame::LoopBlocked(report) => self
                .runs
                .blocked_loop(report)
                .map(|blocked| Step::Kill(KillReason::BlockedLoop(blocked))),
            ChildFrame::Ready(_)
            | ChildFrame::BootFailed(_)
            | ChildFrame::Result(_)
            | ChildFrame::BodyReturned(_)
            | ChildFrame::LeftWorkEnded(_)
            | ChildFrame::LeftWorkStuck(_)
            | ChildFrame::RunCancelled(_)
            | ChildFrame::IsolatedEndPath(_)
            | ChildFrame::HandlerStats(_)
            | ChildFrame::NoticeEvents(_)
            | ChildFrame::FeedWritten
            | ChildFrame::AttemptCall(_)
            | ChildFrame::WakeUpEnded(_)
            | ChildFrame::WakeUpEndNotWritten(_)
            | ChildFrame::WakeUpCodeMissing(_)
            | ChildFrame::WakeUpStuck(_) => return Step::Discard,
        };
        match read {
            Ok(Step::Wait) => self.kill_when_out_of_time(),
            Ok(step) => step,
            Err(out_of_turn) => {
                tracing::error!(
                    task_run_id = %self.run.task_id,
                    attempt = self.attempt.get(),
                    workflow_run_id = self.step.run_field(),
                    step_seq = self.step.seq_field(),
                    error = %out_of_turn,
                    "the seat of a test runtime sent a frame out of turn: {out_of_turn}",
                );
                Step::Discard
            }
        }
    }

    fn on_result(&mut self, result: SharedResultFrame) -> Result<Step, FrameOutOfTurn> {
        if result.child == ChildAfterFrame::EndsItself {
            self.service.close_for_stop(CloseReason::EndsItself);
        }
        Ok(match self.runs.end_run(result)? {
            RunResult::Ended(_seat, end) => Step::Ended(end),
            RunResult::SeatDefect { .. } => Step::Kill(KillReason::SlotDefect),
        })
    }

    fn on_deadline(&mut self, run: RunRef) -> Result<Step, FrameOutOfTurn> {
        let _timeout = self.runs.note_deadline(run)?;
        self.service.close_at_deadline(self.kind, run);
        Ok(Step::Wait)
    }

    fn on_cancel_fired(&mut self, run: RunRef) -> Result<Step, FrameOutOfTurn> {
        let applied = self.runs.note_cancel_fired(run)?;
        self.rearm(applied.rearm);
        Ok(Step::Wait)
    }

    fn on_stop_report(&mut self, report: &StopReportFrame) -> Result<Step, FrameOutOfTurn> {
        match self.runs.note_stop_report(report)? {
            StopStep::Close(reason) => self.service.close_for_stop(reason),
            StopStep::Recorded => {}
        }
        Ok(Step::Wait)
    }

    /// The run that gets the stop for `cause`, when it takes one now.
    fn takes_stop(&mut self, cause: StopCause) -> Option<RunRef> {
        let run = match self.runs.note_cancel_sent(self.run.dispatch, cause) {
            CancelSend::Send(run) => run,
            CancelSend::SendAfterEndPath { run, rearm } => {
                self.rearm(rearm);
                run
            }
            CancelSend::Skip => return None,
        };
        if cause.is_claim_lost() {
            self.service.close_at_lost_claim(self.kind, run);
        }
        Some(run)
    }

    fn rearm(&mut self, rearm: FirstRearm) {
        self.backstop = self.backstop.rearmed(rearm, Instant::now());
    }

    /// The child is killed when its run has no time left.
    fn kill_when_out_of_time(&self) -> Step {
        match (self.runs.all_out_of_time(self.kind), self.service) {
            (true, ChildService::Closing(reason)) => Step::Kill(KillReason::PastDeadlines(reason)),
            (true, ChildService::Open) | (false, _) => Step::Wait,
        }
    }

    /// The backstop of the run is due at `now`: the child is frozen, or the
    /// slot waits on. A frame in memory is whole, so no frame is ever in
    /// reception.
    fn on_due_backstop(&mut self, now: Instant) -> Step {
        let Some(seat) = self.runs.get(self.run.dispatch) else {
            return Step::Wait;
        };
        let reception = Reception::starting(self.sent_at);
        match check_due_backstop(self.backstop, seat.work, &seat.report, reception, now) {
            DueCheck::KillChild => Step::Kill(KillReason::Backstop { run: self.run }),
            DueCheck::Next(next) => {
                self.backstop = next;
                Step::Wait
            }
        }
    }

    /// The run ended with `end`; a child that closed takes no other run.
    fn over(&self, end: AttemptEnd) -> RunOver {
        RunOver {
            end,
            child: match self.service {
                ChildService::Open => ChildAfterRun::ServesOn,
                ChildService::Closing(_) => ChildAfterRun::Ended,
            },
        }
    }

    fn end_at_kill(self, reason: KillReason) -> RunOver {
        let killed = KillSent::Sent {
            reason,
            at: Instant::now(),
        };
        self.end_at_loss(killed, &killed_child(LossCause::KilledByParent))
    }

    /// The end of the run at the loss `lost` of its child, which the slot
    /// killed as `killed` says ([`super::end_with_exit`]).
    fn end_at_loss(mut self, killed: KillSent, lost: &ChildLost) -> RunOver {
        let Some(seat) = self.runs.drain().pop() else {
            unreachable!("the run of the seat is in flight until its end is read");
        };
        let loss = SharedLoss {
            kind: self.kind,
            closer: self.service.close_culprit(),
            killed,
            occupants_done: 0,
            lost_at: Instant::now(),
        };
        let end = own_end_at_exit(&seat.report, &loss.killed).unwrap_or_else(|| {
            let (trigger, blocked_loop) = trigger_of_shared_exit(&loss.killed, lost);
            let exit = ChildExitReport::new_with_blocked_loop(
                mode_of(loss.kind),
                loss.occupants_done,
                trigger,
                vec![slot_occupant(&seat, &loss)],
                Vec::new(),
                lost,
                blocked_loop,
            );
            AttemptEnd::LostWithChild(ChildExitReport::share_of(&exit, seat.run.task_id))
        });
        RunOver {
            end,
            child: ChildAfterRun::Ended,
        }
    }
}
