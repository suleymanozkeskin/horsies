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

use super::{own_end_at_exit, KillReason, KillSent};
use crate::events::LostClaimEnd;
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::protocol::{BodyEnd, RunRef};
use crate::worker::executor::slots::dispatch::{AttemptEnd, BodyReturn};
use crate::worker::executor::slots::scripted::{ok_envelope, run_ref, started_at, task};
use crate::worker::executor::slots::seat_runs::RunStopReport;
use crate::worker::executor::slots::ExecutionMode;

fn returned() -> BodyReturn {
    BodyReturn {
        end: BodyEnd::Result(ok_envelope(1)),
        started_at: started_at(),
    }
}

fn a_run() -> RunRef {
    run_ref(&task(1, ExecutionMode::SharedAsync), 1)
}

/// Every way the worker sees the exit of a shared child: no kill sent, and
/// each named kill.
fn every_exit() -> [KillSent; 9] {
    [
        KillSent::NotSent,
        KillSent::Sent(KillReason::BlockedLoop),
        KillSent::Sent(KillReason::Backstop { run: a_run() }),
        KillSent::Sent(KillReason::DrainDeadline),
        KillSent::Sent(KillReason::PastDeadlines),
        KillSent::Sent(KillReason::MaxDrainTime),
        KillSent::Sent(KillReason::RegistryClosed),
        KillSent::Sent(KillReason::SendFailed),
        KillSent::Sent(KillReason::SlotDefect),
    ]
}

/// A run whose body returned before its left work was reported ends with
/// what it returned at every exit of its child that was seen, whatever
/// ended the child.
#[test]
fn a_run_that_returned_keeps_what_it_returned_at_every_exit_that_was_seen() {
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
                own_end_at_exit(&report, killed),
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
                KillSent::Sent(_) => AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled),
            };
            assert_eq!(
                own_end_at_exit(&report, killed),
                Some(expected),
                "{report:?}, {killed:?}"
            );
        }
    }
}

fn seat_for_occupant_test(
    run: RunRef,
    sent_at: tokio::time::Instant,
    report: RunStopReport,
) -> crate::worker::executor::slots::seat_runs::SeatRun<super::RunHold> {
    use crate::worker::executor::protocol::{CancelGraceMicros, TaskTimeoutMicros};
    use crate::worker::executor::slots::dispatch::AttemptLog;
    use crate::worker::executor::slots::seat_runs::{RunWork, SeatRun};

    let (tx, _rx) = tokio::sync::oneshot::channel();
    SeatRun {
        run,
        work: RunWork::AsyncTask {
            timeout: TaskTimeoutMicros::new(10_000_000).expect("timeout"),
            grace: CancelGraceMicros::new(1_000_000).expect("grace"),
        },
        sent_at,
        report,
        attached: super::RunHold {
            answer: super::Answer::new(tx),
            beats: super::Beats::Ended,
            backstop: super::Backstop::Done,
            log: AttemptLog::FIRST_UNTRACED,
        },
    }
}

#[test]
fn slot_occupant_reports_time_left_stuck_and_stop_request_facts() {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{slot_occupant, SharedExit};
    use crate::catalog::ChildProcessExitKind;
    use crate::core::lifecycle::ExitFacts;
    use crate::worker::executor::slots::seat_runs::{CloseCulprit, SharedChildKind};
    use crate::worker::probation::ChildExitTrigger;

    let sent_at = Instant::now();
    let run = a_run();
    let exit_facts = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).expect("exit facts");
    let base_exit = SharedExit {
        closer: CloseCulprit::NotNamed,
        trigger: ChildExitTrigger::DrainingKill { exit_facts },
        blocked_loop: None,
        backstop: None,
        killed: KillSent::Sent(KillReason::PastDeadlines),
        occupants_done: 0,
    };

    let pending = slot_occupant(
        &seat_for_occupant_test(run, sent_at, RunStopReport::NotReported),
        SharedChildKind::Async,
        &base_exit,
        sent_at + Duration::from_secs(1),
    );
    assert_eq!(pending.task_run_id, run.task_id);
    assert!(!pending.own_timeout_passed);
    assert!(!pending.is_stuck);
    assert!(!pending.is_stop_requested);

    let past = slot_occupant(
        &seat_for_occupant_test(run, sent_at, RunStopReport::NotReported),
        SharedChildKind::Async,
        &base_exit,
        sent_at + Duration::from_secs(15),
    );
    assert!(past.own_timeout_passed);
    assert!(!past.is_stuck);

    let backstop_exit = SharedExit {
        closer: base_exit.closer,
        trigger: base_exit.trigger,
        blocked_loop: None,
        backstop: Some(run),
        killed: base_exit.killed,
        occupants_done: base_exit.occupants_done,
    };
    let stuck = slot_occupant(
        &seat_for_occupant_test(run, sent_at, RunStopReport::NotReported),
        SharedChildKind::Async,
        &backstop_exit,
        sent_at + Duration::from_secs(1),
    );
    assert!(stuck.is_stuck);

    let stopped = slot_occupant(
        &seat_for_occupant_test(
            run,
            sent_at,
            RunStopReport::CancelRequested {
                cause: StopCause::OperatorCancel,
            },
        ),
        SharedChildKind::Async,
        &base_exit,
        sent_at + Duration::from_secs(1),
    );
    assert!(stopped.is_stop_requested);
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
                own_end_at_exit(report, killed),
                None,
                "{report:?}, {killed:?}"
            );
        }
    }
}
