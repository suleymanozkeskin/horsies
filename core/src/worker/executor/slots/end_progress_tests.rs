//! Tests of the end-path report of a run and of the hold of a due backstop:
//! each transition of the stop reports, each verdict at a kill, each rule of
//! the hold, and the scenarios that the rules exist for. Every time is a
//! parameter: the tests build their times from one base, and no test sleeps.

use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use super::dispatch::{
    AttemptEnd, BodyReturn, CancelEnd, CancelledEnd, LoopKillCode, TimeoutCancel, TimeoutSeen,
};
use super::reception_hold::*;
use super::seat_runs::*;
use super::shared_stop::*;
use crate::broker::attempt_writes::RetryPlacement;
use crate::broker::run_claim_states::LostEvidence;
use crate::events::{AttemptStart, LostClaimEnd};
use crate::worker::executor::protocol::{
    BlockedWhere, BodyEnd, CancelGraceMs, CancelledBody, ChildAfterFrame, DispatchNumber,
    EndProgressFrame, EndWork, LeftoverCancelFrame, LeftoverName, LeftoverStuckFrame, ProcessId,
    ResultEnvelopeText, RssReading, RunEnd, RunRef, RunStuckFrame, SeatEnd, SharedResultFrame,
    StuckWork, TaskTimeoutMs,
};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, LossCause, PartialFrame, ReapedExit, Reception, ReceptionState,
};
use crate::worker::runner_beats::StopCause;

const TIMEOUT_MS: u64 = 1_000;
const GRACE_MS: u64 = 500;
const OPERATOR: StopCause = StopCause::OperatorCancel;
const LOST: StopCause = StopCause::ClaimLost(LostEvidence::LiveAtOtherClaim);

/// A base far enough from the start of the clock that a test can go back from
/// it.
fn base() -> Instant {
    Instant::now() + Duration::from_secs(3_600)
}

fn ms(milliseconds: u64) -> Duration {
    Duration::from_millis(milliseconds)
}

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

fn run_ref(dispatch: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(dispatch).unwrap(),
        task_id: Uuid::from_u128(u128::from(dispatch)),
    }
}

fn dispatch_of(dispatch: u64) -> DispatchNumber {
    DispatchNumber::new(dispatch).unwrap()
}

fn work_of(count: u64) -> EndWork {
    EndWork::new(count).unwrap()
}

fn progress(dispatch: u64, count: u64) -> EndProgressFrame {
    EndProgressFrame {
        run: run_ref(dispatch),
        work: work_of(count),
    }
}

fn async_work() -> RunWork {
    RunWork::AsyncTask {
        timeout: TaskTimeoutMs::new(TIMEOUT_MS).unwrap(),
        grace: CancelGraceMs::new(GRACE_MS).unwrap(),
    }
}

fn thread_work() -> RunWork {
    RunWork::ThreadTask {
        timeout: TaskTimeoutMs::new(TIMEOUT_MS).unwrap(),
    }
}

/// The two kinds of run with task code, each with its end-path window.
fn kinds() -> [(RunWork, Duration); 2] {
    [
        (async_work(), ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN),
        (thread_work(), SHARED_BACKSTOP_MARGIN),
    ]
}

fn end_path(count: u64) -> RunStopReport {
    RunStopReport::EndPathReported {
        work: work_of(count),
    }
}

fn seat(dispatch: u64, work: RunWork, sent_at: Instant, report: RunStopReport) -> SeatRun<()> {
    SeatRun {
        run: run_ref(dispatch),
        work,
        sent_at,
        report,
        attached: (),
    }
}

fn runs_of(seats: usize, entries: Vec<SeatRun<()>>) -> SeatRuns<()> {
    let mut runs = SeatRuns::new(NonZeroUsize::new(seats).unwrap());
    for entry in entries {
        runs.add(entry);
    }
    runs
}

fn report_of(runs: &SeatRuns<()>, dispatch: u64) -> RunStopReport {
    runs.get(dispatch_of(dispatch))
        .expect("the run is in flight")
        .report
        .clone()
}

fn returned() -> BodyEnd {
    BodyEnd::Result(ResultEnvelopeText::new(
        r#"{"__h_task_result__":true,"ok":1,"err":null}"#.to_owned(),
    ))
}

fn run_start() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from_timestamp(1_767_225_600, 0).expect("a time in range")
}

fn body_return() -> BodyReturn {
    BodyReturn {
        end: returned(),
        started_at: run_start(),
    }
}

fn stuck_work() -> StuckWork {
    StuckWork::new(1, 0, vec![LeftoverName::cut("leftover")]).unwrap()
}

fn result_frame(dispatch: u64, end: SeatEnd) -> SharedResultFrame {
    SharedResultFrame {
        run: run_ref(dispatch),
        end,
        started_at: AttemptStart::Reported {
            started_at: run_start(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    }
}

fn seen(cause: LossCause) -> SeenLoss {
    let lost = ChildLost {
        cause,
        exit: ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).unwrap(),
    };
    match LossSight::of(lost) {
        LossSight::Seen(seen) => seen,
        LossSight::NotSeen(lost) => panic!("a reaped exit is seen: {lost}"),
    }
}

fn first(at: Instant) -> Backstop {
    Backstop::First {
        at,
        hold: ReceptionHold::NotHeld,
    }
}

fn in_frame(frames_done: u64, last_byte_at: Instant) -> Reception {
    Reception {
        frames_done,
        state: ReceptionState::InFrame { last_byte_at },
    }
}

fn idle(frames_done: u64, last_frame_end: Instant) -> Reception {
    Reception {
        frames_done,
        state: ReceptionState::Idle { last_frame_end },
    }
}

/// A channel that has been idle for a long time: no hold applies.
fn long_idle(now: Instant) -> Reception {
    idle(7, now - secs(600))
}

// ---------------------------------------------------------------------------
// The transitions of the stop reports
// ---------------------------------------------------------------------------

/// A run with no report that gets `end_progress` has reported its end path.
/// Its first backstop is due no earlier than the window from the frame, for
/// an async run (cancel grace and margin) and a thread run (margin).
#[test]
fn a_first_end_progress_frame_reports_the_end_path_and_moves_the_first_backstop() {
    for (work, window) in kinds() {
        for count in [0, 10] {
            let sent_at = base();
            let mut runs = runs_of(1, vec![seat(1, work, sent_at, RunStopReport::NotReported)]);
            let rearm = runs.note_end_progress(&progress(1, count)).unwrap();

            assert_eq!(rearm, FirstRearm::NoEarlierThan(window), "{work:?}");
            assert_eq!(report_of(&runs, 1), end_path(count), "{work:?}");
            let late = sent_at + secs(20);
            assert_eq!(
                Backstop::after_send(work, sent_at).rearmed(rearm, late),
                first(late + window),
                "{work:?}"
            );
        }
    }
}

/// A frame long before the first backstop leaves it where it is: the
/// backstop never moves earlier.
#[test]
fn an_end_progress_frame_long_before_the_deadline_leaves_the_first_backstop_unchanged() {
    for (work, window) in kinds() {
        let sent_at = base();
        let early = sent_at + ms(100);
        let backstop = Backstop::after_send(work, sent_at);
        assert!(early + window < backstop.due_at().unwrap(), "{work:?}");

        let rearmed = backstop.rearmed(FirstRearm::NoEarlierThan(window), early);

        assert_eq!(rearmed, backstop, "{work:?}");
    }
}

#[test]
fn a_larger_count_reports_again_and_moves_the_first_backstop_again() {
    for (work, window) in kinds() {
        let sent_at = base();
        let mut runs = runs_of(1, vec![seat(1, work, sent_at, end_path(10))]);
        let rearm = runs.note_end_progress(&progress(1, 11)).unwrap();

        assert_eq!(rearm, FirstRearm::NoEarlierThan(window), "{work:?}");
        assert_eq!(report_of(&runs, 1), end_path(11), "{work:?}");
        let late = sent_at + secs(40);
        assert_eq!(
            first(sent_at + secs(30)).rearmed(rearm, late),
            first(late + window),
            "{work:?}"
        );
    }
}

#[test]
fn a_count_that_does_not_grow_is_out_of_turn() {
    for (work, _) in kinds() {
        for count in [10, 9, 0] {
            let mut runs = runs_of(1, vec![seat(1, work, base(), end_path(10))]);
            let refused = runs.note_end_progress(&progress(1, count)).unwrap_err();

            assert_eq!(refused.why, OutOfTurn::StepOutOfOrder, "{work:?} {count}");
            assert_eq!(report_of(&runs, 1), end_path(10), "{work:?} {count}");
        }
    }
}

#[test]
fn the_result_of_a_run_in_its_end_path_ends_the_run_with_its_result() {
    for (work, _) in kinds() {
        let mut runs = runs_of(1, vec![seat(1, work, base(), end_path(10))]);
        let (_, end) = runs
            .end_run(result_frame(1, SeatEnd::Finished(RunEnd::from(returned()))))
            .unwrap();

        assert_eq!(end, AttemptEnd::returned(body_return()), "{work:?}");
        assert_eq!(runs.count(), 0, "{work:?}");
    }
}

/// An async run in its end path whose child reports work left on the loop
/// is at the due step of its stop: the first backstop checks it again later,
/// and kills it when no stuck report comes.
#[test]
fn a_leftover_cancel_after_the_end_path_makes_the_due_step_and_a_stuck_report_is_awaited() {
    let sent_at = base();
    let mut runs = runs_of(1, vec![seat(1, async_work(), sent_at, end_path(10))]);
    let frame = StopReportFrame::LeftoverCancel(LeftoverCancelFrame {
        run: run_ref(1),
        returned: returned(),
        started_at: run_start(),
    });

    let step = runs.note_stop_report(&frame).unwrap();

    assert_eq!(step, StopStep::Close(CloseReason::LeftoverWork));
    let report = report_of(&runs, 1);
    assert_eq!(
        report,
        RunStopReport::LeftoverCancelReported {
            returned: body_return()
        }
    );
    let now = sent_at + secs(30);
    let backstop = first(sent_at + secs(11));
    let stuck_at = now + SHARED_STUCK_BACKSTOP;
    assert_eq!(
        check_due_backstop(backstop, async_work(), &report, long_idle(now), now),
        DueCheck::Next(Backstop::Stuck {
            at: stuck_at,
            hold: ReceptionHold::NotHeld
        })
    );
    let stuck = Backstop::Stuck {
        at: stuck_at,
        hold: ReceptionHold::NotHeld,
    };
    assert_eq!(
        check_due_backstop(stuck, async_work(), &report, long_idle(stuck_at), stuck_at),
        DueCheck::KillChild
    );
    let stuck_frame = StopReportFrame::LeftoverStuck(LeftoverStuckFrame {
        run: run_ref(1),
        work: stuck_work(),
        returned: returned(),
        started_at: run_start(),
    });
    assert_eq!(
        runs.note_stop_report(&stuck_frame).unwrap(),
        StopStep::Recorded
    );
    let stuck_report = report_of(&runs, 1);
    assert_eq!(
        check_due_backstop(
            stuck,
            async_work(),
            &stuck_report,
            long_idle(stuck_at),
            stuck_at
        ),
        DueCheck::Next(Backstop::Done)
    );
}

#[test]
fn a_thread_run_has_no_leftover_cancel() {
    let mut runs = runs_of(1, vec![seat(1, thread_work(), base(), end_path(10))]);
    let frame = StopReportFrame::LeftoverCancel(LeftoverCancelFrame {
        run: run_ref(1),
        returned: returned(),
        started_at: run_start(),
    });
    assert_eq!(
        runs.note_stop_report(&frame).unwrap_err().why,
        OutOfTurn::NoSuchStep
    );
    assert_eq!(report_of(&runs, 1), end_path(10));
}

/// The cancel that the parent sends from the end path gives the child its
/// whole window to stop the end path: the first backstop moves to the
/// window from the send, and an active hold ends.
#[test]
fn a_cancel_sent_in_the_end_path_requests_it_and_moves_the_first_backstop() {
    for (work, window) in kinds() {
        for cause in [OPERATOR, LOST] {
            let t0 = base();
            let mut runs = runs_of(1, vec![seat(1, work, t0, end_path(10))]);
            let sent = runs.note_cancel_sent(dispatch_of(1), cause);

            assert_eq!(
                sent,
                CancelSend::SendAfterEndPath {
                    run: run_ref(1),
                    rearm: FirstRearm::NoEarlierThan(window),
                },
                "{work:?} {cause:?}"
            );
            assert_eq!(
                report_of(&runs, 1),
                RunStopReport::CancelRequested { cause },
                "{work:?} {cause:?}"
            );
            // The first backstop was due in 0.2 s; the child now has its
            // window, and the hold of the old due time is gone.
            let near = t0 + secs(30);
            let held = Backstop::First {
                at: near + ms(200),
                hold: ReceptionHold::HeldForGap {
                    until: near + ms(500),
                },
            };
            assert_eq!(
                held.rearmed(FirstRearm::NoEarlierThan(window), near),
                first(near + window),
                "{work:?} {cause:?}"
            );
            // A second stop is not sent.
            assert_eq!(
                runs.note_cancel_sent(dispatch_of(1), cause),
                CancelSend::Skip
            );
        }
    }
}

/// An `end_progress` frame that the child sent before it read the cancel is
/// accepted. It changes neither the report nor the first backstop nor its hold.
#[test]
fn an_end_progress_frame_that_crossed_the_cancel_is_accepted_and_moves_nothing() {
    for (work, _) in kinds() {
        let mut runs = runs_of(1, vec![seat(1, work, base(), RunStopReport::NotReported)]);
        let _ = runs.note_end_progress(&progress(1, 10)).unwrap();
        let _ = runs.note_cancel_sent(dispatch_of(1), OPERATOR);
        let requested = report_of(&runs, 1);
        assert_eq!(
            requested,
            RunStopReport::CancelRequested { cause: OPERATOR }
        );

        let rearm = runs.note_end_progress(&progress(1, 20)).unwrap();

        assert_eq!(rearm, FirstRearm::Unchanged, "{work:?}");
        assert_eq!(report_of(&runs, 1), requested, "{work:?}");
        let now = base();
        let held = Backstop::First {
            at: now,
            hold: ReceptionHold::HeldForFrame {
                frame: 3,
                next_check: now + ms(700),
            },
        };
        assert_eq!(held.rearmed(rearm, now + secs(1)), held, "{work:?}");
    }
}

/// `cancel_fired` of an async run gives the run the cancel grace and the
/// margin for its second cancel; a thread run is at its due step from
/// `cancel_fired` on, so its backstop stays.
#[test]
fn cancel_fired_moves_the_first_backstop_of_an_async_run_only() {
    for (work, window) in kinds() {
        let sent_at = base();
        let mut runs = runs_of(
            1,
            vec![seat(
                1,
                work,
                sent_at,
                RunStopReport::CancelRequested { cause: OPERATOR },
            )],
        );

        let applied = runs.note_cancel_fired(run_ref(1)).unwrap();

        assert_eq!(applied.cause, OPERATOR, "{work:?}");
        assert_eq!(
            report_of(&runs, 1),
            RunStopReport::CancelReported { cause: OPERATOR },
            "{work:?}"
        );
        let late = sent_at + secs(40);
        let backstop = Backstop::after_send(work, sent_at);
        match work {
            RunWork::AsyncTask { .. } => {
                assert_eq!(applied.rearm, FirstRearm::NoEarlierThan(window));
                assert_eq!(backstop.rearmed(applied.rearm, late), first(late + window));
            }
            RunWork::ThreadTask { .. } | RunWork::Refusal => {
                assert_eq!(applied.rearm, FirstRearm::Unchanged);
                assert_eq!(backstop.rearmed(applied.rearm, late), backstop);
            }
        }
    }
}

/// In its end path, a run is out of turn for every frame of the stop and
/// of the deadline: the report stays, and the slot kills the child.
#[test]
fn every_frame_of_the_deadline_and_the_stop_is_out_of_turn_in_the_end_path() {
    for (work, _) in kinds() {
        let mut runs = runs_of(1, vec![seat(1, work, base(), end_path(10))]);
        let run = run_ref(1);

        assert_eq!(
            runs.note_deadline(run).unwrap_err().why,
            OutOfTurn::StepOutOfOrder,
            "{work:?}"
        );
        assert_eq!(
            runs.note_cancel_fired(run).unwrap_err().why,
            OutOfTurn::StepOutOfOrder,
            "{work:?}"
        );
        let stop_frames = [
            StopReportFrame::SecondCancel(run),
            StopReportFrame::RunStuck(RunStuckFrame {
                run,
                work: stuck_work(),
            }),
            StopReportFrame::LeftoverStuck(LeftoverStuckFrame {
                run,
                work: stuck_work(),
                returned: returned(),
                started_at: run_start(),
            }),
        ];
        for frame in &stop_frames {
            assert!(runs.note_stop_report(frame).is_err(), "{work:?} {frame:?}");
        }
        for end in [SeatEnd::TimedOut, SeatEnd::Cancelled(CancelledBody::Ran)] {
            assert_eq!(
                runs.end_run(result_frame(1, end.clone())).unwrap_err().why,
                OutOfTurn::StepOutOfOrder,
                "{work:?} {end:?}"
            );
        }
        assert_eq!(report_of(&runs, 1), end_path(10), "{work:?}");
    }
}

/// An async run in its end path is out of turn for the stop frames in the
/// same way: each names the step that it does not follow.
#[test]
fn the_stop_frames_of_an_async_run_in_its_end_path_do_not_follow_its_report() {
    let mut runs = runs_of(1, vec![seat(1, async_work(), base(), end_path(10))]);
    let run = run_ref(1);
    for frame in [
        StopReportFrame::SecondCancel(run),
        StopReportFrame::RunStuck(RunStuckFrame {
            run,
            work: stuck_work(),
        }),
        StopReportFrame::LeftoverStuck(LeftoverStuckFrame {
            run,
            work: stuck_work(),
            returned: returned(),
            started_at: run_start(),
        }),
    ] {
        assert_eq!(
            runs.note_stop_report(&frame).unwrap_err().why,
            OutOfTurn::StepOutOfOrder,
            "{frame:?}"
        );
    }
}

fn every_report_but_the_end_path_and_the_cancel_request() -> Vec<RunStopReport> {
    vec![
        RunStopReport::DeadlineReported,
        RunStopReport::SecondCancelReported,
        RunStopReport::StuckReported,
        RunStopReport::LeftoverCancelReported {
            returned: body_return(),
        },
        RunStopReport::LeftoverStuckReported {
            returned: body_return(),
        },
        RunStopReport::CancelReported { cause: OPERATOR },
        RunStopReport::CancelSecondReported { cause: OPERATOR },
        RunStopReport::CancelStuckReported { cause: OPERATOR },
        RunStopReport::CancelDeadlineReported { cause: OPERATOR },
    ]
}

#[test]
fn an_end_progress_frame_after_any_other_report_is_out_of_turn() {
    for (work, _) in kinds() {
        for report in every_report_but_the_end_path_and_the_cancel_request() {
            let mut runs = runs_of(1, vec![seat(1, work, base(), report.clone())]);
            let refused = runs.note_end_progress(&progress(1, 10)).unwrap_err();

            assert_eq!(
                refused.why,
                OutOfTurn::StepOutOfOrder,
                "{work:?} {report:?}"
            );
            assert_eq!(report_of(&runs, 1), report, "{work:?}");
        }
    }
}

#[test]
fn an_end_progress_frame_of_a_refusal_is_out_of_turn() {
    let mut runs = runs_of(
        1,
        vec![seat(
            1,
            RunWork::Refusal,
            base(),
            RunStopReport::NotReported,
        )],
    );
    let refused = runs.note_end_progress(&progress(1, 10)).unwrap_err();

    assert_eq!(refused.why, OutOfTurn::NoSuchStep);
    assert_eq!(report_of(&runs, 1), RunStopReport::NotReported);
}

#[test]
fn an_end_progress_frame_of_no_run_or_of_another_task_is_out_of_turn() {
    let mut runs = runs_of(
        1,
        vec![seat(1, async_work(), base(), RunStopReport::NotReported)],
    );
    assert_eq!(
        runs.note_end_progress(&progress(2, 10)).unwrap_err().why,
        OutOfTurn::NoRunInFlight
    );
    let other_task = EndProgressFrame {
        run: RunRef {
            dispatch: dispatch_of(1),
            task_id: Uuid::from_u128(99),
        },
        work: work_of(10),
    };
    assert_eq!(
        runs.note_end_progress(&other_task).unwrap_err().why,
        OutOfTurn::AnotherTask
    );
}

/// What a report in its end path says to the functions that read it.
#[test]
fn a_run_in_its_end_path_is_not_at_a_due_step_and_has_time_left() {
    let report = end_path(10);
    for (work, _) in kinds() {
        assert!(!due_step_reported(work, &report), "{work:?}");
    }
    assert!(!stuck_step_reported(&report));
    for kind in [SharedChildKind::Async, SharedChildKind::Thread] {
        assert!(!report.out_of_time(kind), "{kind:?}");
    }
    assert_eq!(report.stop_sent(), RunStopSent::NotSent);
}

// ---------------------------------------------------------------------------
// The first backstop of a run in its end path
// ---------------------------------------------------------------------------

/// The first backstop comes due and the end path reported no new work: the
/// hold of the frame in reception is spent, and the child is killed. A thread
/// run never reaches `WaitForEnd` from its end path.
#[test]
fn a_first_backstop_that_is_due_with_no_new_work_kills_the_child() {
    for (work, window) in kinds() {
        let t0 = base();
        let report = end_path(10);
        let last_frame_at = t0;
        let due = last_frame_at + window;
        let backstop = first(due);

        assert_eq!(
            backstop_step(backstop, work, &report),
            BackstopStep::KillChild,
            "{work:?}"
        );
        assert_eq!(
            check_due_backstop(backstop, work, &report, long_idle(due), due),
            DueCheck::KillChild,
            "{work:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Verdicts at a kill
// ---------------------------------------------------------------------------

fn timed_out_isolated(work: RunWork) -> AttemptEnd {
    let cancel = match work {
        RunWork::AsyncTask { .. } => TimeoutCancel::Ended(CancelEnd::KilledWithChild),
        RunWork::ThreadTask { .. } | RunWork::Refusal => TimeoutCancel::NoSignal,
    };
    AttemptEnd::TimedOut {
        timeout: TaskTimeoutMs::new(TIMEOUT_MS).unwrap(),
        retry: RetryPlacement::Isolated,
        cancel,
        seen: TimeoutSeen::AtKill,
    }
}

fn blocked_kill(holder: RunRef) -> ChildKill {
    ChildKill::BlockedLoop {
        holder: LoopHolder::Run(holder),
        blocked_ms: 5_200,
        location: BlockedWhere::cut("app/tasks.py:12"),
    }
}

/// The end path reported no new work for its window past the first backstop,
/// and the backstop of the run killed the child: `TASK_TIMEOUT`, retried
/// isolated.
#[test]
fn a_run_whose_own_backstop_killed_the_child_in_its_end_path_times_out_and_retries_isolated() {
    for (work, _) in kinds() {
        let t0 = base();
        let in_end_path = seat(1, work, t0, end_path(10));
        let kill = ChildKill::OwnBackstop { run: run_ref(1) };
        let killed = seen(LossCause::KilledByParent);

        assert_eq!(
            end_at_loss(
                &in_end_path,
                &kill,
                CloseCulprit::NotNamed,
                killed,
                t0 + secs(30)
            ),
            timed_out_isolated(work),
            "{work:?}"
        );
        // The same kill ends a run with no report past its deadline in its
        // class: only a run in its end path is retried isolated.
        let past = seat(1, work, t0, RunStopReport::NotReported);
        match end_at_loss(&past, &kill, CloseCulprit::NotNamed, killed, t0 + secs(30)) {
            AttemptEnd::TimedOut { retry, .. } => {
                assert_eq!(retry, RetryPlacement::SameClass, "{work:?}");
            }
            other => panic!("expected a timeout, got {other:?}"),
        }
    }
}

/// The exit of the child is seen only after the bounded wait: the late end
/// gives the same retry placement.
#[test]
fn a_late_exit_after_the_own_backstop_in_the_end_path_retries_isolated() {
    let killed = seen(LossCause::KilledByParent);
    for (work, _) in kinds() {
        assert_eq!(
            end_at_late_backstop_exit(work, run_ref(1), &end_path(10), killed),
            timed_out_isolated(work),
            "{work:?}"
        );
        let mut others = every_report_but_the_end_path_and_the_cancel_request();
        others.push(RunStopReport::NotReported);
        others.push(RunStopReport::CancelRequested { cause: OPERATOR });
        for report in others {
            match end_at_late_backstop_exit(work, run_ref(1), &report, killed) {
                AttemptEnd::TimedOut { retry, .. } => {
                    assert_eq!(retry, RetryPlacement::SameClass, "{work:?} {report:?}");
                }
                other => panic!("expected a timeout, got {other:?}"),
            }
        }
    }
}

/// A user hook in the end path held the loop: the run held it, before any
/// deadline. `TASK_BLOCKED_LOOP`, retried isolated.
#[test]
fn a_run_in_its_end_path_that_held_the_blocked_loop_ends_blocked_and_retries_isolated() {
    let t0 = base();
    let holder = seat(1, async_work(), t0, end_path(10));
    match end_at_loss(
        &holder,
        &blocked_kill(run_ref(1)),
        CloseCulprit::NotNamed,
        seen(LossCause::KilledByParent),
        t0 + secs(30),
    ) {
        AttemptEnd::KilledForLoop { code, retry, .. } => {
            assert_eq!(code, LoopKillCode::TaskBlockedLoop);
            assert_eq!(retry, RetryPlacement::Isolated);
        }
        other => panic!("expected the blocked-loop verdict, got {other:?}"),
    }
}

/// The wall clock is not a stand-in for the deadline of a run in its end
/// path: it counts as before its deadline however late it is.
#[test]
fn a_run_in_its_end_path_beside_a_blocked_loop_ends_as_a_neighbour_in_its_class() {
    let t0 = base();
    let beside = seat(1, async_work(), t0, end_path(10));
    match end_at_loss(
        &beside,
        &blocked_kill(run_ref(2)),
        CloseCulprit::NotNamed,
        seen(LossCause::KilledByParent),
        t0 + secs(3_000),
    ) {
        AttemptEnd::KilledForLoop { code, retry, .. } => {
            assert_eq!(code, LoopKillCode::NeighbourBlockedLoop);
            assert_eq!(retry, RetryPlacement::SameClass);
        }
        other => panic!("expected the neighbour verdict, got {other:?}"),
    }
}

/// The backstop of another run, the drain deadline, a failed send and a slot
/// defect name no verdict for a run in its end path: the crash path.
#[test]
fn a_run_in_its_end_path_takes_the_crash_path_at_a_kill_that_names_no_verdict_for_it() {
    let t0 = base();
    let in_end_path = seat(1, async_work(), t0, end_path(10));
    let kills = [
        ChildKill::OwnBackstop { run: run_ref(2) },
        ChildKill::NoNamedKill,
    ];
    for kill in kills {
        assert!(
            matches!(
                end_at_loss(
                    &in_end_path,
                    &kill,
                    CloseCulprit::NotNamed,
                    seen(LossCause::KilledByParent),
                    t0 + secs(3_000)
                ),
                AttemptEnd::Crashed { .. }
            ),
            "{kill:?}"
        );
    }
}

/// A run that the parent stopped after its end path ends as the stop
/// whatever killed the child.
#[test]
fn a_run_stopped_after_its_end_path_ends_cancelled_or_claim_lost_at_every_kill() {
    let t0 = base();
    for (cause, expected) in [
        (OPERATOR, AttemptEnd::Cancelled(CancelledEnd::ChildKilled)),
        (LOST, AttemptEnd::ClaimLost(LostClaimEnd::ChildKilled)),
    ] {
        for requested_only in [true, false] {
            let mut runs = runs_of(1, vec![seat(1, async_work(), t0, end_path(10))]);
            let _ = runs.note_cancel_sent(dispatch_of(1), cause);
            if !requested_only {
                let _ = runs.note_cancel_fired(run_ref(1)).unwrap();
            }
            let stopped = runs.get(dispatch_of(1)).unwrap();
            for kill in [
                ChildKill::OwnBackstop { run: run_ref(1) },
                ChildKill::NoNamedKill,
                blocked_kill(run_ref(1)),
            ] {
                assert_eq!(
                    end_at_loss(
                        stopped,
                        &kill,
                        CloseCulprit::NotNamed,
                        seen(LossCause::KilledByParent),
                        t0 + secs(30)
                    ),
                    expected,
                    "{cause:?} {kill:?}"
                );
            }
        }
    }
}

/// A closing child is never killed for "no run has time left" while a run is
/// in its end path.
#[test]
fn no_run_has_time_left_is_false_while_a_run_is_in_its_end_path() {
    let t0 = base();
    let async_runs = runs_of(
        2,
        vec![
            seat(1, async_work(), t0, RunStopReport::StuckReported),
            seat(2, async_work(), t0, end_path(10)),
        ],
    );
    assert!(!async_runs.all_out_of_time(SharedChildKind::Async));
    let thread_runs = runs_of(
        2,
        vec![
            seat(1, thread_work(), t0, RunStopReport::DeadlineReported),
            seat(2, thread_work(), t0, end_path(10)),
        ],
    );
    assert!(!thread_runs.all_out_of_time(SharedChildKind::Thread));
}

#[test]
fn a_named_backstop_kill_stays_and_a_blocked_loop_report_replaces_it() {
    let mut runs = runs_of(
        2,
        vec![
            seat(1, async_work(), base(), end_path(10)),
            seat(2, async_work(), base(), RunStopReport::NotReported),
        ],
    );
    assert_eq!(runs.kill(), &ChildKill::NoNamedKill);
    runs.note_backstop_kill(run_ref(1));
    assert_eq!(runs.kill(), &ChildKill::OwnBackstop { run: run_ref(1) });
    runs.note_backstop_kill(run_ref(2));
    assert_eq!(runs.kill(), &ChildKill::OwnBackstop { run: run_ref(1) });

    let blocked = crate::worker::executor::protocol::LoopBlockedFrame {
        culprit: crate::worker::executor::protocol::LoopCulprit::Run(run_ref(1)),
        blocked_ms: 5_200,
        location: BlockedWhere::cut("app/tasks.py:12"),
    };
    assert_eq!(
        runs.note_loop_blocked(&blocked).unwrap(),
        LoopBlockStep::KillNow {
            holder: LoopHolder::Run(run_ref(1))
        }
    );
    assert_eq!(runs.kill(), &blocked_kill(run_ref(1)));
    runs.note_backstop_kill(run_ref(2));
    assert_eq!(runs.kill(), &blocked_kill(run_ref(1)));
}

// ---------------------------------------------------------------------------
// The hold of a due backstop
// ---------------------------------------------------------------------------

/// The next check time of a hold is always later than the check that set it.
fn assert_later_than(verdict: HoldVerdict, now: Instant) -> ReceptionHold {
    match verdict {
        HoldVerdict::Hold(hold) => {
            assert!(hold.check_time(now) > now, "{hold:?}");
            hold
        }
        HoldVerdict::Spent => panic!("expected a hold"),
    }
}

#[test]
fn a_frame_in_reception_holds_the_backstop_for_that_frame() {
    let now = base();
    let reception = in_frame(4, now - secs(2));

    let hold = assert_later_than(hold_check(ReceptionHold::NotHeld, reception, now), now);

    // The frame after the 4 that are complete; one gap from now, before the
    // stall of the frame.
    assert_eq!(
        hold,
        ReceptionHold::HeldForFrame {
            frame: 5,
            next_check: now + RECEPTION_GAP
        }
    );
}

#[test]
fn a_frame_close_to_its_stall_is_checked_when_the_stall_ends() {
    let now = base();
    let last_byte_at = now - RECEPTION_STALL + ms(300);

    let hold = assert_later_than(
        hold_check(ReceptionHold::NotHeld, in_frame(0, last_byte_at), now),
        now,
    );

    assert_eq!(
        hold,
        ReceptionHold::HeldForFrame {
            frame: 1,
            next_check: last_byte_at + RECEPTION_STALL
        }
    );
}

/// A frame whose last byte came a stall ago is stalled: no hold. One
/// nanosecond less, and it is held, with a next check later than now.
#[test]
fn a_frame_with_no_byte_for_the_stall_does_not_hold_the_backstop() {
    let now = base();
    assert_eq!(
        hold_check(
            ReceptionHold::NotHeld,
            in_frame(0, now - RECEPTION_STALL),
            now
        ),
        HoldVerdict::Spent
    );
    let hold = assert_later_than(
        hold_check(
            ReceptionHold::NotHeld,
            in_frame(0, now - RECEPTION_STALL + Duration::from_nanos(1)),
            now,
        ),
        now,
    );
    assert_eq!(
        hold,
        ReceptionHold::HeldForFrame {
            frame: 1,
            next_check: now + Duration::from_nanos(1)
        }
    );
}

#[test]
fn a_frame_that_ended_less_than_a_gap_ago_holds_the_backstop_for_the_rest_of_the_gap() {
    let now = base();
    let ended = now - ms(400);

    let hold = assert_later_than(hold_check(ReceptionHold::NotHeld, idle(3, ended), now), now);

    assert_eq!(
        hold,
        ReceptionHold::HeldForGap {
            until: ended + RECEPTION_GAP
        }
    );
    assert_eq!(
        hold_check(ReceptionHold::NotHeld, idle(3, now - RECEPTION_GAP), now),
        HoldVerdict::Spent
    );
}

#[test]
fn an_idle_channel_or_a_stalled_frame_gives_no_hold() {
    let now = base();
    for reception in [long_idle(now), in_frame(2, now - secs(60))] {
        assert_eq!(
            hold_check(ReceptionHold::NotHeld, reception, now),
            HoldVerdict::Spent,
            "{reception:?}"
        );
    }
}

#[test]
fn a_hold_for_a_frame_goes_on_while_that_frame_receives_bytes() {
    let now = base();
    let held = ReceptionHold::HeldForFrame {
        frame: 5,
        next_check: now,
    };
    let reception = in_frame(4, now - ms(800));

    let next = assert_later_than(hold_check(held, reception, now), now);

    assert_eq!(
        next,
        ReceptionHold::HeldForFrame {
            frame: 5,
            next_check: now + RECEPTION_GAP
        }
    );
}

#[test]
fn a_hold_for_a_frame_ends_when_its_bytes_stop_for_the_stall() {
    let now = base();
    let held = ReceptionHold::HeldForFrame {
        frame: 5,
        next_check: now,
    };
    assert_eq!(
        hold_check(held, in_frame(4, now - RECEPTION_STALL), now),
        HoldVerdict::Spent
    );
    assert_ne!(
        hold_check(
            held,
            in_frame(4, now - RECEPTION_STALL + Duration::from_nanos(1)),
            now
        ),
        HoldVerdict::Spent
    );
}

/// The frame is complete: the hold becomes one gap from now, also while the
/// next frame is already in reception.
#[test]
fn a_hold_for_a_frame_becomes_a_gap_when_the_frame_is_complete() {
    let now = base();
    let held = ReceptionHold::HeldForFrame {
        frame: 5,
        next_check: now,
    };
    for reception in [idle(5, now - ms(100)), in_frame(5, now - ms(1))] {
        let next = assert_later_than(hold_check(held, reception, now), now);
        assert_eq!(
            next,
            ReceptionHold::HeldForGap {
                until: now + RECEPTION_GAP
            },
            "{reception:?}"
        );
    }
}

#[test]
fn a_hold_for_a_gap_waits_until_its_end_and_then_is_spent() {
    let now = base();
    let until = now + ms(600);
    let held = ReceptionHold::HeldForGap { until };
    for reception in [long_idle(now), in_frame(1, now - ms(1))] {
        assert_eq!(
            hold_check(held, reception, now),
            HoldVerdict::Hold(held),
            "{reception:?}"
        );
        assert_eq!(
            hold_check(held, reception, until),
            HoldVerdict::Spent,
            "{reception:?}"
        );
        assert_eq!(
            hold_check(held, reception, until + ms(1)),
            HoldVerdict::Spent,
            "{reception:?}"
        );
    }
}

#[test]
fn a_held_backstop_is_checked_at_the_next_check_time_of_its_hold() {
    let at = base();
    let gap = Backstop::First {
        at,
        hold: ReceptionHold::HeldForGap {
            until: at + ms(700),
        },
    };
    let frame = Backstop::Stuck {
        at,
        hold: ReceptionHold::HeldForFrame {
            frame: 2,
            next_check: at + ms(400),
        },
    };
    assert_eq!(gap.due_at(), Some(at + ms(700)));
    assert_eq!(frame.due_at(), Some(at + ms(400)));
    assert_eq!(first(at).due_at(), Some(at));
    assert_eq!(Backstop::Done.due_at(), None);
}

/// A re-arm, a reported due step and a new backstop each clear the hold.
#[test]
fn a_re_arm_a_reported_due_step_and_a_new_backstop_clear_the_hold() {
    let now = base();
    let held = Backstop::First {
        at: now,
        hold: ReceptionHold::HeldForFrame {
            frame: 2,
            next_check: now + ms(500),
        },
    };
    let window = ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN;
    assert_eq!(
        held.rearmed(FirstRearm::NoEarlierThan(window), now),
        first(now + window)
    );
    let reception = in_frame(1, now - ms(10));
    assert_eq!(
        check_due_backstop(
            held,
            async_work(),
            &RunStopReport::SecondCancelReported,
            reception,
            now
        ),
        DueCheck::Next(Backstop::Stuck {
            at: now + SHARED_STUCK_BACKSTOP,
            hold: ReceptionHold::NotHeld
        })
    );
    assert_eq!(
        check_due_backstop(
            held,
            thread_work(),
            &RunStopReport::DeadlineReported,
            reception,
            now
        ),
        DueCheck::Next(Backstop::Done)
    );
    assert_eq!(
        Backstop::after_send(thread_work(), now),
        first(now + first_backstop(thread_work()))
    );
}

/// The hold applies to every backstop: the due-step frame of a run that is
/// not in its end path, behind one large frame of another seat, does not
/// kill the child either.
#[test]
fn a_due_step_frame_behind_a_large_frame_of_another_seat_does_not_kill_the_child() {
    let now = base();
    let backstop = first(now);
    let large_frame = in_frame(9, now - ms(30));

    match check_due_backstop(
        backstop,
        thread_work(),
        &RunStopReport::NotReported,
        large_frame,
        now,
    ) {
        DueCheck::Next(Backstop::First { hold, .. }) => assert_eq!(
            hold,
            ReceptionHold::HeldForFrame {
                frame: 10,
                next_check: now + RECEPTION_GAP
            }
        ),
        other => panic!("expected a held backstop, got {other:?}"),
    }
}

/// A frame whose bytes stop for the stall kills the child: at the first
/// check, and at a check of a hold for that frame.
#[test]
fn a_frame_whose_bytes_stop_for_the_stall_does_not_save_a_frozen_run() {
    let now = base();
    let report = end_path(10);
    let stalled = in_frame(0, now - RECEPTION_STALL);
    let held = Backstop::First {
        at: now,
        hold: ReceptionHold::HeldForFrame {
            frame: 1,
            next_check: now,
        },
    };

    assert_eq!(
        check_due_backstop(first(now), async_work(), &report, stalled, now),
        DueCheck::KillChild
    );
    assert_eq!(
        check_due_backstop(held, async_work(), &report, stalled, now),
        DueCheck::KillChild
    );
    let just_inside = in_frame(0, now - RECEPTION_STALL + Duration::from_nanos(1));
    assert!(matches!(
        check_due_backstop(first(now), async_work(), &report, just_inside, now),
        DueCheck::Next(_)
    ));
    assert!(matches!(
        check_due_backstop(held, async_work(), &report, just_inside, now),
        DueCheck::Next(_)
    ));
}

/// While a backstop is held, the slot is woken once per gap at most: every
/// next check time is later than the check that set it, and a frame that
/// receives bytes is checked once per gap.
#[test]
fn a_held_backstop_wakes_the_slot_once_per_gap_at_most() {
    let t0 = base();
    let report = end_path(10);
    // One large frame arrives for 6 s, a byte every 100 ms; no other frame.
    let frame_ends = t0 + secs(6);
    let reception_at = |now: Instant| -> Reception {
        match now < frame_ends {
            true => {
                let since = now.duration_since(t0).as_millis() as u64;
                in_frame(0, t0 + ms(since / 100 * 100))
            }
            false => idle(1, frame_ends),
        }
    };
    let mut backstop = first(t0);
    let mut now = t0;
    let mut wakes = 0_u64;
    let kill_at = loop {
        match check_due_backstop(backstop, async_work(), &report, reception_at(now), now) {
            DueCheck::KillChild => break now,
            DueCheck::Next(next) => {
                let at = next.due_at().expect("a held backstop waits");
                assert!(at > now, "{next:?}");
                assert!(at - now >= RECEPTION_GAP.min(ms(100)), "{next:?}");
                wakes += 1;
                backstop = next;
                now = at;
            }
        }
        assert!(wakes < 100, "the slot checks in a loop");
    };

    // The frame is held through its 6 s, and one gap after it ends.
    assert_eq!(kill_at, frame_ends + RECEPTION_GAP);
    let held_secs = kill_at.duration_since(t0).as_secs();
    assert!(wakes <= held_secs + 1, "{wakes} wakes in {held_secs} s");
}

/// A hold that was set for a frame in reception is spent one gap after that
/// frame, whatever frames come after: a stream of frames of other seats does
/// not keep a frozen run alive.
#[test]
fn a_frozen_run_behind_a_stream_of_frames_of_other_seats_is_killed_when_the_gap_ends() {
    let t0 = base();
    let report = end_path(10);
    // A small frame of another seat every 200 ms, for a minute.
    let reception_at = |now: Instant| -> Reception {
        let since = now.duration_since(t0).as_millis() as u64;
        let count = since / 200;
        idle(count, t0 + ms(count * 200))
    };
    let mut backstop = first(t0 + ms(50));
    let mut now = t0 + ms(50);
    let kill_at = loop {
        match check_due_backstop(backstop, async_work(), &report, reception_at(now), now) {
            DueCheck::KillChild => break now,
            DueCheck::Next(next) => {
                let at = next.due_at().expect("a held backstop waits");
                assert!(at > now, "{next:?}");
                backstop = next;
                now = at;
            }
        }
        assert!(now < t0 + secs(60), "a stream of frames kept the run alive");
    };

    // The first check found the last frame 50 ms old: one gap from its end.
    assert_eq!(kill_at, t0 + RECEPTION_GAP);
}

/// The due time of a backstop comes while one large frame arrives, and the
/// next large frame starts as that one ends. With no progress frame between
/// them, the hold ends one gap after the first frame while the second is in
/// reception: the child is killed.
#[test]
fn back_to_back_large_frames_hold_a_due_backstop_for_the_first_frame_and_one_gap() {
    let t0 = base();
    let report = end_path(10);
    // Frame 1 arrives until 8 s; frame 2 starts at once and arrives until 20 s.
    let first_ends = t0 + secs(8);
    let reception_at = |now: Instant| -> Reception {
        match now < first_ends {
            true => in_frame(0, now - ms(50)),
            false => in_frame(1, now - ms(50)),
        }
    };
    let mut backstop = first(t0);
    let mut now = t0;
    let kill_at = loop {
        match check_due_backstop(backstop, async_work(), &report, reception_at(now), now) {
            DueCheck::KillChild => break now,
            DueCheck::Next(next) => {
                let at = next.due_at().expect("a held backstop waits");
                assert!(at > now, "{next:?}");
                backstop = next;
                now = at;
            }
        }
        assert!(now < t0 + secs(20), "the second frame kept the run alive");
    };

    assert_eq!(kill_at, first_ends + RECEPTION_GAP);
}

/// With the progress frame of the run between the two large frames, the
/// frame re-arms the backstop, and no kill follows.
#[test]
fn a_progress_frame_between_two_large_frames_saves_the_run() {
    let t0 = base();
    let (work, window) = (async_work(), ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN);
    let mut runs = runs_of(1, vec![seat(1, work, t0, end_path(10))]);
    let first_ends = t0 + secs(8);
    let mut backstop = first(t0);
    let mut now = t0;
    let reception_first = in_frame(0, t0 - ms(50));
    // The check at the due time holds the backstop for the first frame.
    match check_due_backstop(backstop, work, &report_of(&runs, 1), reception_first, now) {
        DueCheck::Next(next) => backstop = next,
        DueCheck::KillChild => panic!("the first frame is in reception"),
    }
    // The first frame ends; the progress frame of the run follows it.
    now = first_ends + ms(300);
    let rearm = runs.note_end_progress(&progress(1, 11)).unwrap();
    backstop = backstop.rearmed(rearm, now);

    assert_eq!(backstop, first(now + window));
    // One gap after the first frame, with the second frame in reception.
    let at = first_ends + RECEPTION_GAP;
    assert!(backstop.due_at().unwrap() > at);
}

// ---------------------------------------------------------------------------
// A cancel in the end path
// ---------------------------------------------------------------------------

/// 16 seats; the run `1` is in its end path, with the first backstop due
/// while the cancel of an operator arrives. The child gets its window from
/// the cancel, whether the backstop had a hold or not, and no backstop of
/// the 16 seats is due before it.
#[test]
fn a_cancel_during_the_end_path_with_16_seats_gives_the_child_its_window_to_report() {
    let t0 = base();
    let window = ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN;
    let mut entries = vec![seat(1, async_work(), t0, end_path(50))];
    for dispatch in 2..=16 {
        entries.push(seat(dispatch, async_work(), t0, RunStopReport::NotReported));
    }
    let mut runs = runs_of(16, entries);
    let mut backstops: Vec<Backstop> = (0..16).map(|_| first(t0 + secs(100))).collect();

    // The last progress frame came at 20 s: the first backstop is due at 30 s
    // (the window is 10.5 s here; the first backstop of the run is later than
    // that, so use the due time of the case: 30 s).
    backstops[0] = first(t0 + secs(30));
    // Case A: the cancel comes at 29.8 s, with no hold.
    let cancel_at = t0 + ms(29_800);
    let sent = runs.note_cancel_sent(dispatch_of(1), OPERATOR);
    let rearm = match sent {
        CancelSend::SendAfterEndPath { rearm, .. } => rearm,
        other => panic!("expected a send after the end path, got {other:?}"),
    };
    backstops[0] = backstops[0].rearmed(rearm, cancel_at);
    assert_eq!(backstops[0], first(cancel_at + window));
    for check_at in [t0 + secs(30), t0 + secs(35), cancel_at + window - ms(1)] {
        for backstop in &backstops {
            assert!(backstop.due_at().unwrap() > check_at);
        }
    }
    // The child applies the cancel in time: an async run gets the grace and
    // the margin again from `cancel_fired`.
    let applied_at = t0 + secs(36);
    let applied = runs.note_cancel_fired(run_ref(1)).unwrap();
    backstops[0] = backstops[0].rearmed(applied.rearm, applied_at);
    assert_eq!(backstops[0], first(applied_at + window));
}

#[test]
fn a_cancel_during_a_hold_for_a_large_frame_gives_the_child_its_window_to_report() {
    let t0 = base();
    let window = ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN;
    let mut runs = runs_of(
        16,
        (1..=16)
            .map(|dispatch| {
                let report = match dispatch {
                    1 => end_path(50),
                    _ => RunStopReport::NotReported,
                };
                seat(dispatch, async_work(), t0, report)
            })
            .collect(),
    );
    // A large frame of another seat arrives from 20.5 s to 34 s. At 30 s the
    // first backstop of the run held for it.
    let mut backstop = Backstop::First {
        at: t0 + secs(30),
        hold: ReceptionHold::HeldForFrame {
            frame: 1,
            next_check: t0 + secs(31),
        },
    };
    // The operator cancels at 33.9 s.
    let cancel_at = t0 + ms(33_900);
    let rearm = match runs.note_cancel_sent(dispatch_of(1), OPERATOR) {
        CancelSend::SendAfterEndPath { rearm, .. } => rearm,
        other => panic!("expected a send after the end path, got {other:?}"),
    };
    backstop = backstop.rearmed(rearm, cancel_at);
    assert_eq!(backstop, first(cancel_at + window));

    // The progress frame that crossed the cancel arrives when the large frame
    // ends, at 34 s: it is accepted and moves nothing.
    let crossed = runs.note_end_progress(&progress(1, 51)).unwrap();
    assert_eq!(crossed, FirstRearm::Unchanged);
    backstop = backstop.rearmed(crossed, t0 + secs(34));
    assert_eq!(backstop, first(cancel_at + window));

    // One second after the large frame ended, the backstop is not due.
    let now = t0 + secs(35);
    let reception = idle(2, t0 + secs(34));
    let report = report_of(&runs, 1);
    assert!(backstop.due_at().unwrap() > now);
    assert!(matches!(
        check_due_backstop(backstop, async_work(), &report, reception, now),
        DueCheck::Next(_) | DueCheck::KillChild
    ));
    // Before the window from the cancel is spent, the child is not killed.
    assert!(backstop.due_at().unwrap() > cancel_at + secs(10));
}

// ---------------------------------------------------------------------------
// The windows
// ---------------------------------------------------------------------------

#[test]
fn the_end_path_window_is_the_cancel_grace_and_the_margin_for_async_and_the_margin_for_thread() {
    assert_eq!(
        FirstRearm::end_path_window(async_work()),
        FirstRearm::NoEarlierThan(ms(GRACE_MS) + SHARED_BACKSTOP_MARGIN)
    );
    assert_eq!(
        FirstRearm::end_path_window(thread_work()),
        FirstRearm::NoEarlierThan(SHARED_BACKSTOP_MARGIN)
    );
    assert_eq!(
        FirstRearm::end_path_window(RunWork::Refusal),
        FirstRearm::Unchanged
    );
}

#[test]
fn the_gap_and_the_stall_are_one_progress_interval_and_one_margin() {
    assert_eq!(RECEPTION_GAP, secs(1));
    assert_eq!(RECEPTION_STALL, SHARED_BACKSTOP_MARGIN);
    assert_eq!(RECEPTION_STALL, secs(10));
}

#[test]
fn a_backstop_that_is_not_the_first_one_stays_when_a_re_arm_comes() {
    let now = base();
    let window = FirstRearm::NoEarlierThan(secs(10));
    let stuck = Backstop::Stuck {
        at: now,
        hold: ReceptionHold::NotHeld,
    };
    assert_eq!(stuck.rearmed(window, now + secs(5)), stuck);
    assert_eq!(Backstop::Done.rearmed(window, now), Backstop::Done);
}
