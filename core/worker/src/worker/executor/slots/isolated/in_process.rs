//! One isolated run of a test runtime: the rules of the isolated slot for a
//! child in this process. The clock of the run, the stop of its timeout, the
//! bound after its stop, the grace of the work that its body left, and the end
//! of each case are those of the slot ([`super`]). No worker drains here, so no
//! drain bounds a run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio::time::Instant;
use uuid::Uuid;

use super::super::child_exit::LossTrigger;
use super::super::dispatch::{AttemptEnd, BodyReturn, ReportedEnd};
use super::super::in_process::{
    exited_child, killed_child, ChildAfterRun, InProcessSlot, RunOver, SlotEvent,
};
use super::super::route::{IsolatedCancelStop, IsolatedDeadline};
use super::{
    after_stopped_run, cancel_grace_of, end_at_bound, grace_end_of, isolated_leftover_backstop,
    killed_after_stop, reported_after_stop, reported_after_timeout, stopped_run_at_loss,
    timeout_stop_frame, AfterStoppedRun, AtBound, CancelBound, CancelSent, EndAtLoss,
    HostSeatOutOfTurn, IsolatedOccupant, ProgressNotGrowing, RunClock, EXIT_OF_THE_CHILD,
};
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::child_host::FromChild;
use crate::worker::executor::protocol::{
    BodyReturnedFrame, CancelGraceMicros, CancelTarget, ChildFrame, IsolatedWork, ParentFrame,
    RunCancelledFrame, RunFrame, RunLease,
};
use crate::worker::executor::supervisor::{ChildLost, LossCause};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::events::LostClaimEnd;

/// The run on the child, as the slot knows it.
struct RunOnChild {
    occupant: IsolatedOccupant,
    /// The cancel grace of the run: of its body after the timeout, and of the
    /// work that the body left on its runtime.
    grace: CancelGraceMicros,
    /// Whether the slot sent a stop to the run.
    stop: CancelSent,
}

impl RunOnChild {
    fn task_id(&self) -> Uuid {
        self.occupant.task_id
    }

    /// The run ended with `end`, and the child is gone.
    fn over_with_child(end: AttemptEnd) -> RunOver {
        RunOver {
            end,
            child: ChildAfterRun::Ended,
        }
    }

    /// The end of the run at the loss `lost` of its child, by `end`.
    fn lost(&self, end: EndAtLoss, lost: &ChildLost) -> RunOver {
        Self::over_with_child(end.of(self.occupant, lost))
    }

    /// The child broke the protocol: it is killed, and the run ends with it.
    fn lost_by_violation(&self) -> RunOver {
        self.lost(
            self.end_at_exit(LostClaimEnd::ChildKilled),
            &killed_child(LossCause::ProtocolViolation),
        )
    }

    /// The worker code of the child failed: the child is killed, and the run
    /// ends with it.
    fn lost_by_seat_defect(&self) -> RunOver {
        self.lost(EXIT_OF_THE_CHILD, &killed_child(LossCause::SlotDefect))
    }

    /// What ends the run when its child exits with no end of the run.
    fn end_at_exit(&self, claim_lost: LostClaimEnd) -> EndAtLoss {
        match self.stop {
            CancelSent::NotSent => EXIT_OF_THE_CHILD,
            CancelSent::Sent(cause) => stopped_run_at_loss(cause, LossTrigger::OfCause, claim_lost),
        }
    }
}

/// What comes of the child that reported the stopped run with `stopped`. Pure.
fn child_after(stopped: &RunCancelledFrame) -> ChildAfterRun {
    match after_stopped_run(stopped) {
        AfterStoppedRun::ServesOn { .. } => ChildAfterRun::ServesOn,
        AfterStoppedRun::EndsItself | AfterStoppedRun::KillForLeftWork { .. } => {
            ChildAfterRun::Ended
        }
    }
}

/// The cancel grace of `work`, and whether a stop has something to stop: a
/// refusal of the stored options runs no task code.
fn stop_of(work: &IsolatedWork, cancel_stop: IsolatedCancelStop) -> (CancelGraceMicros, bool) {
    match work {
        IsolatedWork::Run {
            cancel_grace_micros,
        } => (*cancel_grace_micros, true),
        IsolatedWork::Refusal(_) => (cancel_grace_of(cancel_stop), false),
    }
}

/// Runs `frame` on the child of `slot` to its end, as [`super::run_one`] does:
/// the body gets a stop when `deadline` passes, and `cancel_stop` says when a
/// stopped run is killed.
pub(in crate::worker::executor::slots) async fn run_to_end(
    slot: &mut InProcessSlot,
    frame: RunFrame,
    deadline: IsolatedDeadline,
    cancel_stop: IsolatedCancelStop,
) -> RunOver {
    let (grace, takes_a_stop) = stop_of(&frame.work, cancel_stop);
    let mut run = RunOnChild {
        occupant: IsolatedOccupant {
            task_id: frame.task_id,
            occupants_done: 0,
        },
        grace,
        stop: CancelSent::NotSent,
    };
    let timeout = match deadline {
        IsolatedDeadline::NoDeadline => None,
        IsolatedDeadline::After(timeout) => Some(timeout),
    };
    slot.send(ParentFrame::Run {
        run: frame,
        run_lease: RunLease::NotEnforced,
    })
    .await;
    let mut clock = RunClock::starting_now(timeout);
    loop {
        match slot.next(clock.until()).await {
            SlotEvent::FromChild(FromChild::Frame(ChildFrame::IsolatedEndPath(end_path)))
                if end_path.task_id == run.task_id() =>
            {
                match clock.after(&end_path, Instant::now()) {
                    Ok(next) => clock = next,
                    Err(ProgressNotGrowing) => return run.lost_by_violation(),
                }
            }
            SlotEvent::FromChild(FromChild::Frame(ChildFrame::HostSeat(seat)))
                if seat.occupant.task_id() == run.task_id() =>
            {
                match clock.after_host_seat(seat.report, timeout, Instant::now()) {
                    Ok(next) => clock = next,
                    Err(HostSeatOutOfTurn) => return run.lost_by_violation(),
                }
            }
            SlotEvent::FromChild(FromChild::Frame(ChildFrame::RunCancelled(stopped)))
                if stopped.task_id == run.task_id()
                    && matches!(clock, RunClock::GraceAfterDeadline { .. }) =>
            {
                return RunOver {
                    end: reported_after_timeout(timeout, &stopped),
                    child: child_after(&stopped),
                }
            }
            SlotEvent::FromChild(from_child) => return end_by(slot, &run, from_child).await,
            SlotEvent::StopRequested(cause) => {
                if takes_a_stop {
                    run.stop = CancelSent::Sent(cause);
                    let until = clock.last_bound(run.grace);
                    return end_after_stop(slot, &run, cause, until, cancel_stop).await;
                }
            }
            SlotEvent::Expired => match clock.at_bound(Instant::now(), run.grace) {
                AtBound::StopTheBody { until } => {
                    clock = RunClock::GraceAfterDeadline { until };
                    slot.send(timeout_stop_frame(run.task_id())).await;
                }
                AtBound::GiveUpTheChild => return run.lost_by_violation(),
                AtBound::KillTheChild => {
                    let killed = killed_child(LossCause::KilledByParent);
                    return run.lost(end_at_bound(clock, timeout), &killed);
                }
            },
        }
    }
}

/// The end of `run` by what its child gave: a result, a body that returned
/// with work left, a frame out of turn, or the end of the child.
async fn end_by(slot: &mut InProcessSlot, run: &RunOnChild, from_child: FromChild) -> RunOver {
    match from_child {
        FromChild::Frame(ChildFrame::Result(result)) if result.task_id == run.task_id() => {
            match AttemptEnd::reported(result.end, result.started_at) {
                ReportedEnd::Attempt(end) => RunOver {
                    end,
                    child: match result.child {
                        ChildAfterFrame::ServesOn => ChildAfterRun::ServesOn,
                        ChildAfterFrame::EndsItself => ChildAfterRun::Ended,
                    },
                },
                ReportedEnd::SeatDefect(_) => run.lost_by_seat_defect(),
            }
        }
        FromChild::Frame(ChildFrame::BodyReturned(returned))
            if returned.task_id == run.task_id() =>
        {
            end_after_return(slot, run, returned).await
        }
        FromChild::Frame(_) | FromChild::CallsOverBound => run.lost_by_violation(),
        FromChild::Exited(exit) => run.lost(
            run.end_at_exit(LostClaimEnd::ChildLost),
            &exited_child(exit),
        ),
    }
}

/// The end of `run` after a stop for `cause` reached it, as
/// [`super::end_after_stop`]: the child gets the stop, and is killed at the
/// last bound `until` of the run or at the end of the grace of `cancel_stop`.
async fn end_after_stop(
    slot: &mut InProcessSlot,
    run: &RunOnChild,
    cause: StopCause,
    until: Option<Instant>,
    cancel_stop: IsolatedCancelStop,
) -> RunOver {
    let task_id = run.task_id();
    let sent_at = Instant::now();
    slot.send(ParentFrame::CancelRun {
        target: CancelTarget::Isolated { task_id },
        cause: cause.as_cancel_run_cause(),
    })
    .await;
    let bound = CancelBound::of(until, grace_end_of(cause, cancel_stop, sent_at));
    loop {
        match slot.next(bound.until()).await {
            // The child sent it before it read the stop: it moves no bound.
            SlotEvent::FromChild(FromChild::Frame(ChildFrame::IsolatedEndPath(end_path)))
                if end_path.task_id == task_id => {}
            SlotEvent::FromChild(FromChild::Frame(ChildFrame::HostSeat(seat)))
                if seat.occupant.task_id() == task_id => {}
            SlotEvent::FromChild(FromChild::Frame(ChildFrame::RunCancelled(cancelled)))
                if cancelled.task_id == task_id =>
            {
                return RunOver {
                    end: reported_after_stop(cause, &cancelled),
                    child: child_after(&cancelled),
                }
            }
            SlotEvent::FromChild(from_child) => return end_by(slot, run, from_child).await,
            // A run takes one stop.
            SlotEvent::StopRequested(_) => {}
            SlotEvent::Expired => {
                return run.lost(
                    killed_after_stop(cause),
                    &killed_child(LossCause::KilledByParent),
                )
            }
        }
    }
}

/// The end of `run` whose body returned with work left, as
/// [`super::end_after_return`]: what the body returned, once the child reported
/// how that work ended, or at the bound of that report. The child ends then:
/// cancelled code can leave broken state in it.
async fn end_after_return(
    slot: &mut InProcessSlot,
    run: &RunOnChild,
    returned: BodyReturnedFrame,
) -> RunOver {
    let returned = BodyReturn {
        end: returned.returned,
        started_at: returned.started_at,
    };
    let end = match AttemptEnd::returned(returned) {
        ReportedEnd::Attempt(end) => end,
        ReportedEnd::SeatDefect(_) => return run.lost_by_seat_defect(),
    };
    let until = Some(Instant::now() + isolated_leftover_backstop(run.grace));
    loop {
        match slot.next(until).await {
            // The body returned: a stop has nothing to stop.
            SlotEvent::StopRequested(_) => {}
            SlotEvent::FromChild(_) | SlotEvent::Expired => {
                return RunOnChild::over_with_child(end)
            }
        }
    }
}
