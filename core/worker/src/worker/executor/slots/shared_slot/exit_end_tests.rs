//! The end of a run of a shared child whose exit was seen: what is its own
//! end ([`own_end_at_exit`]), and what makes it an occupant of the one
//! report of the exit, which the worker settles once for every occupant.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use super::{
    own_end_at_exit, slot_occupant, BlockedLoop, CloseReason, KillReason, KillSent, LoopHolder,
    SharedLoss,
};
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::protocol::{
    BodyEnd, CancelGraceMicros, ProcessId, RunRef, TaskTimeoutMicros,
};
use crate::worker::executor::slots::dispatch::{AttemptEnd, AttemptLog, BodyReturn};
use crate::worker::executor::slots::scripted::{
    ok_envelope, run_ref, seat_end_of, started_at, task,
};
use crate::worker::executor::slots::seat_runs::{
    BodyClock, CloseCulprit, RunStopReport, RunWork, SeatRun, SharedChildKind,
};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, LossCause, PartialFrame, ReapedExit,
};
use crate::worker::probation::AttemptStuck;
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::reported_work::BlockedWhere;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::events::LostClaimEnd;

fn returned() -> BodyReturn {
    BodyReturn {
        end: BodyEnd::Result(ok_envelope(1)),
        started_at: started_at(),
    }
}

fn a_run() -> RunRef {
    run_ref(&task(1, ExecutionMode::SharedAsync), 1)
}

/// The kill of the worker for `reason`.
fn killed_for(reason: KillReason) -> KillSent {
    KillSent::Sent {
        reason,
        at: Instant::now(),
    }
}

/// The kill of a child whose event loop `run` held.
fn blocked_by(run: RunRef) -> KillSent {
    killed_for(KillReason::BlockedLoop(BlockedLoop {
        holder: LoopHolder::Run(run),
        blocked_micros: 5_200_000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    }))
}

/// The kill of a closing child in which no run had time left.
fn past_deadlines() -> KillSent {
    killed_for(KillReason::PastDeadlines(CloseReason::SecondCancel))
}

/// Every way the worker sees the exit of a shared child: no kill sent, and
/// each kill.
fn every_exit() -> [KillSent; 9] {
    [
        KillSent::NotSent,
        blocked_by(a_run()),
        killed_for(KillReason::Backstop { run: a_run() }),
        killed_for(KillReason::DrainDeadline),
        past_deadlines(),
        killed_for(KillReason::MaxDrainTime),
        killed_for(KillReason::RegistryClosed),
        killed_for(KillReason::SendFailed),
        killed_for(KillReason::SlotDefect),
    ]
}

/// A run whose body returned before its left work was reported ends with
/// what it returned at every exit of its child, whatever ended the child.
#[test]
fn a_run_that_returned_keeps_what_it_returned_at_every_exit() {
    for report in [
        RunStopReport::LeftoverCancelReported {
            returned: returned(),
        },
        RunStopReport::LeftoverStuckReported {
            returned: returned(),
        },
    ] {
        for killed in every_exit() {
            assert_eq!(
                own_end_at_exit(&report, &killed),
                Some(AttemptEnd::returned(returned()).into_attempt()),
                "{report:?}, {killed:?}"
            );
        }
    }
}

/// A run whose lost claim the parent sent the stop of ends as a lost claim
/// at the exit of its child: killed when the worker sent a kill, lost
/// otherwise. No write depends on it.
#[test]
fn a_run_stopped_for_its_lost_claim_ends_as_a_lost_claim_at_the_exit() {
    let lost = StopCause::ClaimLost;
    for report in [
        RunStopReport::CancelRequested { cause: lost },
        RunStopReport::CancelReported { cause: lost },
        RunStopReport::CancelSecondReported { cause: lost },
        RunStopReport::CancelStuckReported { cause: lost },
    ] {
        for killed in every_exit() {
            let expected = match killed {
                KillSent::NotSent => AttemptEnd::ClaimLost(LostClaimEnd::ChildLost),
                KillSent::Sent { .. } => AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled),
            };
            assert_eq!(
                own_end_at_exit(&report, &killed),
                Some(expected),
                "{report:?}, {killed:?}"
            );
        }
    }
}

/// The answer of a run and the seat that holds it, sent at `sent_at`.
fn seated(
    run: RunRef,
    sent_at: Instant,
    report: RunStopReport,
) -> (oneshot::Receiver<AttemptEnd>, SeatRun<super::RunHold>) {
    let (tx, rx) = oneshot::channel();
    let seat = SeatRun {
        run,
        work: RunWork::AsyncTask {
            timeout: TaskTimeoutMicros::new(10_000_000).expect("timeout"),
            grace: CancelGraceMicros::new(1_000_000).expect("grace"),
        },
        clock: BodyClock::From(sent_at),
        report,
        attached: super::RunHold {
            answer: super::Answer::new(tx),
            beats: super::Beats::Ended,
            backstop: super::Backstop::Done,
            hold_record: super::HoldRecord::NotHeld,
            log: AttemptLog::FIRST_UNTRACED,
        },
    };
    (rx, seat)
}

/// The loss of a shared async child that finished no occupant, at `lost_at`,
/// after the kill `killed`.
fn loss_at(lost_at: Instant, killed: KillSent) -> SharedLoss {
    SharedLoss {
        kind: SharedChildKind::Async,
        closer: CloseCulprit::NotNamed,
        killed,
        occupants_done: 0,
        lost_at,
    }
}

/// An occupant past its own timeout, a stuck one and a stop-requested one
/// are read at the loss of the child, whenever its exit is seen.
#[test]
fn slot_occupant_reports_time_left_stuck_and_stop_request_facts() {
    let sent_at = Instant::now();
    let run = a_run();
    let occupant_at = |after: u64, report: RunStopReport, killed: KillSent| {
        let (_answer, seat) = seated(run, sent_at, report);
        slot_occupant(
            &seat,
            &loss_at(sent_at + Duration::from_secs(after), killed),
        )
    };

    let pending = occupant_at(1, RunStopReport::NotReported, past_deadlines());
    assert_eq!(pending.task_run_id, run.task_id);
    assert!(!pending.own_timeout_passed);
    assert_eq!(pending.stuck, AttemptStuck::NotStuck);
    assert!(!pending.is_stop_requested);

    // The child did not report the timeout of an async run: it did not pass.
    let not_reported = occupant_at(15, RunStopReport::NotReported, past_deadlines());
    assert!(!not_reported.own_timeout_passed);

    let past = occupant_at(15, RunStopReport::DeadlineReported, past_deadlines());
    assert!(past.own_timeout_passed);
    assert_eq!(past.stuck, AttemptStuck::NotStuck);

    let backstop = killed_for(KillReason::Backstop { run });
    let stuck = occupant_at(1, RunStopReport::NotReported, backstop);
    assert_eq!(stuck.stuck, AttemptStuck::InBody);

    let work = EndWork::new(10).expect("a work count");
    let returned = occupant_at(
        1,
        RunStopReport::EndPathReported { work },
        killed_for(KillReason::Backstop { run }),
    );
    assert_eq!(returned.stuck, AttemptStuck::AfterReturn);

    let cancelled = RunStopReport::CancelRequested {
        cause: StopCause::OperatorCancel,
    };
    let stopped = occupant_at(1, cancelled, past_deadlines());
    assert!(stopped.is_stop_requested);
}

/// A run whose body returned and that left work on the loop was in the child
/// with the run that has no end of its own: that run was not alone, so it is
/// not blamed for the death of its fresh child. The returned run keeps what
/// it returned.
#[test]
fn a_run_beside_a_returned_run_is_not_alone_at_the_death_of_a_fresh_child() {
    let sent_at = Instant::now();
    let running = task(2, ExecutionMode::SharedAsync);
    let died = ChildLost {
        cause: LossCause::ChildDied,
        exit: ChildExit::Reaped(ReapedExit::KilledBySignal(11)),
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(42).expect("a pid"),
    };
    let leftover = RunStopReport::LeftoverCancelReported {
        returned: returned(),
    };
    let (mut returned_answer, returned_seat) = seated(a_run(), sent_at, leftover);
    let (mut running_answer, running_seat) =
        seated(run_ref(&running, 2), sent_at, RunStopReport::NotReported);

    super::end_with_exit(
        loss_at(sent_at, KillSent::NotSent),
        vec![returned_seat, running_seat],
        Vec::new(),
        &died,
    );

    assert_eq!(
        returned_answer.try_recv().expect("the returned run ends"),
        AttemptEnd::returned(returned()).into_attempt()
    );
    let end = running_answer.try_recv().expect("the running run ends");
    assert_eq!(
        seat_end_of(&end, &running),
        SeatEndCode::LostInReusedChildProcess,
        "the run beside the returned one was not alone in its child"
    );
}

/// A run whose body returned left work that blocked the event loop. The child
/// named it, and the worker killed the child for it. The run keeps what it
/// returned, so it is no occupant of the exit. The run beside it is still the
/// neighbour of a known culprit: it is not lost in an unexplained death.
#[test]
fn a_run_beside_a_returned_run_that_blocked_the_loop_is_its_neighbour() {
    let sent_at = Instant::now();
    let running = task(2, ExecutionMode::SharedAsync);
    let killed = ChildLost {
        cause: LossCause::KilledByParent,
        exit: ChildExit::Reaped(ReapedExit::KilledBySignal(9)),
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(42).expect("a pid"),
    };
    let leftover = RunStopReport::LeftoverCancelReported {
        returned: returned(),
    };
    let (mut returned_answer, returned_seat) = seated(a_run(), sent_at, leftover);
    let (mut running_answer, running_seat) =
        seated(run_ref(&running, 2), sent_at, RunStopReport::NotReported);

    super::end_with_exit(
        loss_at(sent_at, blocked_by(a_run())),
        vec![returned_seat, running_seat],
        Vec::new(),
        &killed,
    );

    assert_eq!(
        returned_answer.try_recv().expect("the returned run ends"),
        AttemptEnd::returned(returned()).into_attempt()
    );
    let end = running_answer.try_recv().expect("the running run ends");
    assert_eq!(
        seat_end_of(&end, &running),
        SeatEndCode::KilledAsNeighbourOfBlockedLoop,
        "the child named the run that held its loop"
    );
}

/// Every other run is an occupant of the report of the exit: a run with no
/// stop, a run past its deadline, a stuck run, and a run that a stop
/// request reached (its end carries the code of the exit, and the end
/// statement cancels it).
#[test]
fn every_other_run_is_an_occupant_of_the_report_of_the_exit() {
    let stop_requested = [
        StopCause::OperatorCancel,
        StopCause::WorkflowEnding,
        StopCause::WorkflowStopSteps,
        StopCause::RunCancel,
    ]
    .map(|cause| RunStopReport::CancelReported { cause });
    let reports = [
        RunStopReport::NotReported,
        RunStopReport::DeadlineReported,
        RunStopReport::SecondCancelReported,
        RunStopReport::StuckReported,
    ];
    for report in reports.iter().chain(stop_requested.iter()) {
        for killed in every_exit() {
            assert_eq!(
                own_end_at_exit(report, &killed),
                None,
                "{report:?}, {killed:?}"
            );
        }
    }
}
