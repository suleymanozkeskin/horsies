//! Tests of the rules of shared children: verdicts at a kill, stop reports,
//! ends at a loss, backstops, placement and recycle.

use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

use super::dispatch::{AttemptEnd, BodyReturn, CancelEnd, TimeoutCancel};
use super::pool::TaskLimit;
use super::reception_hold::ReceptionHold;
use super::seat_runs::*;
use super::shared_stop::*;
use super::RetryPlacement;
use crate::worker::cancel_router::StopCause;
use crate::worker::executor::protocol::{
    BodyEnd, CancelGraceMicros, LeftoverCancelFrame, LeftoverStuckFrame, LoopBlockedFrame,
    LoopCulprit, ProcessId, ReportedResult, RunEnd, RunRef, RunStuckFrame, SeatEnd,
    SharedResultFrame, TaskTimeoutMicros,
};
use crate::worker::executor::protocol::{DeadlineMovedFrame, EndProgressFrame, TimeLeftMicros};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, LossCause, PartialFrame, ReapedExit,
};
use perennial_core_durable::host::running_body::body_time::HOST_WAIT_REPORT_INTERVAL;
use perennial_core_durable::host::running_body::end_path::EndWork;
use perennial_core_durable::host::running_body::host_seat::{
    HostSeatReport, HOST_SEAT_START_BOUND,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::reported_work::{
    BlockedWhere, DispatchNumber, LeftoverName, RssMb, RssReading, StuckWork,
};

fn run_ref(dispatch: u64) -> RunRef {
    RunRef {
        dispatch: DispatchNumber::new(dispatch).unwrap(),
        task_id: Uuid::from_u128(u128::from(dispatch)),
    }
}

fn timeout() -> TaskTimeoutMicros {
    TaskTimeoutMicros::new(1_000_000).unwrap()
}

fn async_work() -> RunWork {
    RunWork::AsyncTask {
        timeout: timeout(),
        grace: CancelGraceMicros::new(500_000).unwrap(),
    }
}

fn thread_work() -> RunWork {
    RunWork::ThreadTask { timeout: timeout() }
}

fn seat(dispatch: u64, work: RunWork, sent_at: Instant) -> SeatRun<()> {
    SeatRun {
        run: run_ref(dispatch),
        work,
        clock: BodyClock::From(sent_at),
        report: RunStopReport::NotReported,
        attached: (),
    }
}

fn runs_with(seats: usize, entries: Vec<SeatRun<()>>) -> SeatRuns<()> {
    let mut runs = SeatRuns::new(NonZeroUsize::new(seats).unwrap());
    for entry in entries {
        runs.add(entry);
    }
    runs
}

fn returned() -> BodyEnd {
    BodyEnd::Result(ReportedResult::of_envelope_text(
        r#"{"__h_task_result__":true,"ok":1,"err":null}"#,
    ))
}

/// The start that the frames of a run that returned report.
fn run_start() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from_timestamp(1_767_225_600, 0).expect("a time in range")
}

/// What [`returned`] is, with the start of its attempt.
fn body_return() -> BodyReturn {
    BodyReturn {
        end: returned(),
        started_at: run_start(),
    }
}

fn stuck_work() -> StuckWork {
    StuckWork::new(1, 0, vec![LeftoverName::cut("leftover")]).unwrap()
}

fn loss(cause: LossCause, exit: ChildExit) -> ChildLost {
    ChildLost {
        cause,
        exit,
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(4242).unwrap(),
    }
}

fn seen(cause: LossCause) -> SeenLoss {
    match LossSight::of(loss(
        cause,
        ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
    )) {
        LossSight::Seen(seen) => seen,
        LossSight::NotSeen(lost) => panic!("a reaped exit is seen: {lost}"),
    }
}

fn blocked_by(holder: LoopHolder) -> BlockedLoop {
    BlockedLoop {
        holder,
        blocked_micros: 5200000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    }
}

// ---------------------------------------------------------------------------
// Verdicts at a kill
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Stop reports
// ---------------------------------------------------------------------------

#[test]
fn an_async_run_reports_its_stop_in_order() {
    let now = Instant::now();
    let mut runs = runs_with(2, vec![seat(1, async_work(), now)]);
    let run = run_ref(1);
    assert_eq!(runs.note_deadline(run), Ok(timeout()));
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::SecondCancel(run)),
        Ok(StopStep::Close(CloseReason::SecondCancel))
    );
    assert!(!runs.all_out_of_time(SharedChildKind::Async));
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::RunStuck(RunStuckFrame {
            run,
            work: stuck_work(),
        })),
        Ok(StopStep::Close(CloseReason::AtDeadline { culprit: run }))
    );
    assert!(runs.all_out_of_time(SharedChildKind::Async));
    let (_, end) = runs
        .end_run(SharedResultFrame {
            run,
            end: SeatEnd::TimedOut,
            started_at: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            },
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        })
        .unwrap()
        .ended();
    assert_eq!(
        end,
        AttemptEnd::TimedOut {
            timeout: timeout(),
            retry: RetryPlacement::Isolated,
            cancel: TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace),
            seen: crate::worker::executor::slots::TimeoutSeen::ReportedByChild {
                start: perennial_core_model::events::AttemptStart::Reported {
                    started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                }
            },
        }
    );
    assert_eq!(runs.count(), 0);
}

#[test]
fn a_step_out_of_order_or_of_another_kind_is_refused() {
    let now = Instant::now();
    let mut runs = runs_with(
        3,
        vec![
            seat(1, async_work(), now),
            seat(2, thread_work(), now),
            seat(3, RunWork::Refusal, now),
        ],
    );
    let refused = |result: Result<StopStep, FrameOutOfTurn>| result.unwrap_err().why;
    assert_eq!(
        refused(runs.note_stop_report(&StopReportFrame::SecondCancel(run_ref(1)))),
        OutOfTurn::StepOutOfOrder
    );
    assert_eq!(
        refused(runs.note_stop_report(&StopReportFrame::SecondCancel(run_ref(2)))),
        OutOfTurn::NoSuchStep
    );
    assert_eq!(
        runs.note_deadline(run_ref(3)).unwrap_err().why,
        OutOfTurn::NoSuchStep
    );
    assert_eq!(
        runs.note_deadline(run_ref(9)).unwrap_err().why,
        OutOfTurn::NoRunInFlight
    );
    let other_task = RunRef {
        dispatch: run_ref(1).dispatch,
        task_id: Uuid::from_u128(77),
    };
    assert_eq!(
        runs.note_deadline(other_task).unwrap_err().why,
        OutOfTurn::AnotherTask
    );
    assert_eq!(runs.note_deadline(run_ref(2)), Ok(timeout()));
    assert_eq!(
        runs.note_deadline(run_ref(2)).unwrap_err().why,
        OutOfTurn::StepOutOfOrder
    );
    assert!(!runs.all_out_of_time(SharedChildKind::Thread));
}

#[test]
fn a_return_with_left_work_keeps_what_it_returned() {
    let now = Instant::now();
    let mut runs = runs_with(1, vec![seat(1, async_work(), now)]);
    let run = run_ref(1);
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::LeftoverCancel(LeftoverCancelFrame {
            run,
            returned: returned(),
            started_at: run_start(),
        })),
        Ok(StopStep::Close(CloseReason::LeftoverWork))
    );
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::LeftoverStuck(LeftoverStuckFrame {
            run,
            work: stuck_work(),
            returned: returned(),
            started_at: run_start(),
        })),
        Ok(StopStep::Recorded)
    );
    assert!(runs.all_out_of_time(SharedChildKind::Async));
    // A timeout end after a return is out of turn.
    assert_eq!(
        runs.end_run(SharedResultFrame {
            run,
            end: SeatEnd::TimedOut,
            started_at: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH
            },
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        })
        .unwrap_err()
        .why,
        OutOfTurn::NoSuchStep
    );
    let (_, end) = runs
        .end_run(SharedResultFrame {
            run,
            end: SeatEnd::Finished(RunEnd::from(returned())),
            started_at: perennial_core_model::events::AttemptStart::Reported {
                started_at: run_start(),
            },
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        })
        .unwrap()
        .ended();
    assert_eq!(end, AttemptEnd::returned(body_return()).into_attempt());
}

#[test]
fn a_refusal_never_ends_at_a_timeout() {
    let mut runs = runs_with(1, vec![seat(1, RunWork::Refusal, Instant::now())]);
    assert_eq!(
        runs.end_run(SharedResultFrame {
            run: run_ref(1),
            end: SeatEnd::TimedOut,
            started_at: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH
            },
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        })
        .unwrap_err()
        .why,
        OutOfTurn::NoSuchStep
    );
}

#[test]
fn a_thread_run_is_out_of_time_once_its_deadline_is_reported() {
    let now = Instant::now();
    let mut runs = runs_with(2, vec![seat(1, thread_work(), now)]);
    assert!(!runs.all_out_of_time(SharedChildKind::Thread));
    assert_eq!(runs.note_deadline(run_ref(1)), Ok(timeout()));
    assert!(runs.all_out_of_time(SharedChildKind::Thread));
    runs.add(seat(2, thread_work(), now));
    assert!(!runs.all_out_of_time(SharedChildKind::Thread));
    let empty: SeatRuns<()> = SeatRuns::new(NonZeroUsize::MIN);
    assert!(!empty.all_out_of_time(SharedChildKind::Thread));
}

/// The kept count of the runs out of time, for an async and a thread child. It is
/// the one of a walk over the reports.
fn out_of_time(runs: &SeatRuns<()>) -> [usize; 2] {
    [SharedChildKind::Async, SharedChildKind::Thread].map(|kind| {
        let by_a_walk = runs.iter().filter(|seat| seat.report.out_of_time(kind));
        let kept = runs.out_of_time(kind);
        assert_eq!(kept, by_a_walk.count(), "{kind:?}");
        kept
    })
}

/// Each report that puts a run out of time, the end of such a run, and the loss of
/// the child.
#[test]
fn the_count_of_the_runs_out_of_time_follows_each_report_and_end() {
    let now = Instant::now();
    let async_runs = (1..=3).map(|dispatch| seat(dispatch, async_work(), now));
    let thread_runs = (4..=5).map(|dispatch| seat(dispatch, thread_work(), now));
    let mut runs = runs_with(5, async_runs.chain(thread_runs).collect());
    let second_cancel = |run| StopReportFrame::SecondCancel(run);
    let stuck = |run| {
        StopReportFrame::RunStuck(RunStuckFrame {
            run,
            work: stuck_work(),
        })
    };
    assert_eq!(out_of_time(&runs), [0, 0]);

    assert!(runs.note_deadline(run_ref(1)).is_ok());
    assert_eq!(out_of_time(&runs), [0, 1]);
    assert!(runs.note_stop_report(&second_cancel(run_ref(1))).is_ok());
    assert!(runs.note_stop_report(&stuck(run_ref(1))).is_ok());
    assert_eq!(out_of_time(&runs), [1, 1]);

    let cancelled = run_ref(2);
    let _sent = runs.note_cancel_sent(cancelled.dispatch, StopCause::OperatorCancel);
    assert!(runs.note_cancel_fired(cancelled).is_ok());
    assert!(runs.note_stop_report(&second_cancel(cancelled)).is_ok());
    assert_eq!(out_of_time(&runs), [1, 1]);
    assert!(runs.note_stop_report(&stuck(cancelled)).is_ok());
    assert_eq!(out_of_time(&runs), [2, 1]);

    let leaves_work = run_ref(3);
    let leftover_cancel = StopReportFrame::LeftoverCancel(LeftoverCancelFrame {
        run: leaves_work,
        returned: returned(),
        started_at: run_start(),
    });
    let leftover_stuck = StopReportFrame::LeftoverStuck(LeftoverStuckFrame {
        run: leaves_work,
        work: stuck_work(),
        returned: returned(),
        started_at: run_start(),
    });
    assert!(runs.note_stop_report(&leftover_cancel).is_ok());
    assert!(runs.note_stop_report(&leftover_stuck).is_ok());
    assert_eq!(out_of_time(&runs), [3, 1]);

    assert!(runs.note_deadline(run_ref(4)).is_ok());
    let _sent = runs.note_cancel_sent(run_ref(5).dispatch, StopCause::OperatorCancel);
    assert!(runs.note_cancel_fired(run_ref(5)).is_ok());
    assert_eq!(out_of_time(&runs), [3, 2]);
    assert!(runs.note_deadline(run_ref(5)).is_ok());
    assert_eq!(out_of_time(&runs), [3, 3]);

    let ended = runs.end_run(SharedResultFrame {
        run: run_ref(1),
        end: SeatEnd::TimedOut,
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: run_start(),
        },
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    });
    assert!(ended.is_ok());
    assert_eq!(out_of_time(&runs), [2, 2]);
    assert!(!runs.all_out_of_time(SharedChildKind::Async));

    assert_eq!(runs.drain().len(), 4);
    assert_eq!(out_of_time(&runs), [0, 0]);
}

#[test]
fn a_blocked_loop_names_its_holder_also_when_the_run_ended_before_the_report() {
    let now = Instant::now();
    let runs = runs_with(2, vec![seat(1, async_work(), now)]);
    let frame = |culprit| LoopBlockedFrame {
        culprit,
        blocked_micros: 5200000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    };
    let other_task = RunRef {
        dispatch: run_ref(1).dispatch,
        task_id: Uuid::from_u128(77),
    };
    assert_eq!(
        runs.blocked_loop(frame(LoopCulprit::Run(other_task)))
            .unwrap_err()
            .why,
        OutOfTurn::AnotherTask
    );
    for (culprit, holder) in [
        (LoopCulprit::Run(run_ref(1)), LoopHolder::Run(run_ref(1))),
        (LoopCulprit::Run(run_ref(5)), LoopHolder::Run(run_ref(5))),
        (LoopCulprit::Unknown, LoopHolder::Unknown),
    ] {
        assert_eq!(
            runs.blocked_loop(frame(culprit)),
            Ok(blocked_by(holder)),
            "{culprit:?}"
        );
    }
}

/// A blocked loop that names a wake-up has that wake-up as its holder.
#[test]
fn a_blocked_loop_names_the_wake_up_that_held_it() {
    let now = Instant::now();
    let runs = runs_with(2, vec![seat(1, async_work(), now)]);
    let workflow_run_id = Uuid::from_u128(500);
    let frame = LoopBlockedFrame {
        culprit: LoopCulprit::WakeUp {
            dispatch: DispatchNumber::new(9).expect("a dispatch number"),
            workflow_run_id,
        },
        blocked_micros: 5200000,
        location: BlockedWhere::cut("app/tasks.py:12"),
    };

    assert_eq!(
        runs.blocked_loop(frame),
        Ok(blocked_by(LoopHolder::WakeUp { workflow_run_id }))
    );
}

// ---------------------------------------------------------------------------
// The service of a child
// ---------------------------------------------------------------------------

#[test]
fn a_child_closed_at_a_deadline_keeps_its_culprit() {
    let mut service = ChildService::Open;
    service.close_at_deadline(SharedChildKind::Async, run_ref(1));
    assert_eq!(service, ChildService::Open);
    service.close_for_stop(CloseReason::SecondCancel);
    assert_eq!(service, ChildService::Closing(CloseReason::SecondCancel));
    service.close_at_deadline(SharedChildKind::Thread, run_ref(1));
    service.close_for_stop(CloseReason::AtDeadline {
        culprit: run_ref(2),
    });
    service.close_for_stop(CloseReason::LoopBlocked);
    assert_eq!(service.close_culprit(), CloseCulprit::Named(run_ref(1)));
    service.close_for_pool_stop();
    service.close_after_task(Recycle::Close(CloseReason::TaskCount));
    assert_eq!(
        service,
        ChildService::Closing(CloseReason::AtDeadline {
            culprit: run_ref(1)
        })
    );
    let mut open = ChildService::Open;
    open.close_after_task(Recycle::ServeOn);
    assert_eq!(open.close_culprit(), CloseCulprit::NotNamed);
    open.close_for_pool_stop();
    assert_eq!(open, ChildService::Closing(CloseReason::PoolStopping));
}

// ---------------------------------------------------------------------------
// Ends at a loss or a kill
// ---------------------------------------------------------------------------

/// The timeout of a thread run counts from the word that its seat is ready, and
/// its first backstop moves with it.
#[test]
fn the_start_of_a_host_seat_does_not_count_against_the_timeout() {
    let work = thread_work();
    let sent_at = Instant::now();
    let mut runs = SeatRuns::new(NonZeroUsize::MIN);
    runs.add(seat(1, work, sent_at));
    let run = run_ref(1);
    let state = |runs: &SeatRuns<()>, now| {
        let seat = runs.get(run.dispatch).expect("the run is in flight");
        deadline_state(seat, CloseCulprit::NotNamed, now)
    };

    let starting = runs.note_host_seat(run, HostSeatReport::Starting, sent_at);
    let whole_run = first_backstop(work);
    let bound = HOST_SEAT_START_BOUND + whole_run;
    assert_eq!(starting, Ok(FirstRearm::NoEarlierThan(bound)));
    let ready_at = sent_at + Duration::from_secs(20);
    assert_eq!(state(&runs, ready_at), DeadlineState::Pending);

    let ready = runs.note_host_seat(run, HostSeatReport::Ready, ready_at);
    assert_eq!(ready, Ok(FirstRearm::NoEarlierThan(whole_run)));
    let before = ready_at + Duration::from_millis(999);
    assert_eq!(state(&runs, before), DeadlineState::Pending);
    let after = ready_at + Duration::from_millis(1_000);
    assert_eq!(state(&runs, after), DeadlineState::Passed);
}

fn moved(run: RunRef, left: Duration) -> DeadlineMovedFrame {
    let micros = u64::try_from(left.as_micros()).expect("a short time");
    DeadlineMovedFrame {
        run,
        left: TimeLeftMicros::new(micros).expect("in bounds"),
    }
}

/// Only the child knows how long the body of an async run waited for its begin, so
/// the timeout passed when the child reports it, not by the clock of the parent.
/// While the body waits, each frame moves the first backstop. A child that is frozen
/// sends none, so the backstop comes due and finds it.
#[test]
fn the_wait_of_a_body_for_its_host_does_not_count_against_the_timeout() {
    let work = async_work();
    let sent_at = Instant::now();
    let mut runs = SeatRuns::new(NonZeroUsize::MIN);
    runs.add(seat(1, work, sent_at));
    let run = run_ref(1);
    let state = |runs: &SeatRuns<()>, now| {
        let seat = runs.get(run.dispatch).expect("the run is in flight");
        deadline_state(seat, CloseCulprit::NotNamed, now)
    };
    let RunWork::AsyncTask { timeout, grace } = work else {
        panic!("an async run, got {work:?}");
    };
    let timeout = Duration::from_micros(timeout.get());
    let grace = Duration::from_micros(grace.get());

    // The body has not begun: its whole timeout is left, each time.
    let mut now = sent_at;
    for _ in 0..3 {
        now += timeout;
        // The child was lost before its frame came: the run did not time out.
        assert_eq!(state(&runs, now), DeadlineState::Pending);
        let rearm = runs.note_deadline_moved(&moved(run, timeout));
        let whole_run = timeout + grace + SHARED_BACKSTOP_MARGIN;
        assert_eq!(rearm, Ok(FirstRearm::NoEarlierThan(whole_run)));
        assert_eq!(whole_run, first_backstop(work));
    }
    let _timeout = runs.note_deadline(run).expect("the deadline fired");
    assert_eq!(state(&runs, now + timeout), DeadlineState::Passed);
    // The next report of a child that lives comes before the backstop is due.
    assert!(timeout.max(HOST_WAIT_REPORT_INTERVAL) < first_backstop(work));
    assert!(HOST_WAIT_REPORT_INTERVAL < SHARED_BACKSTOP_MARGIN);
}

/// The child writes `end_progress` before a `deadline_moved` that it queued
/// earlier: the body returned, so the frame moves nothing.
#[test]
fn a_moved_deadline_that_comes_after_the_progress_of_the_end_path_moves_nothing() {
    let now = Instant::now();
    let mut runs = SeatRuns::new(NonZeroUsize::MIN);
    runs.add(seat(1, async_work(), now));
    let run = run_ref(1);
    let progress = EndProgressFrame {
        run,
        work: EndWork::new(1).expect("in bounds"),
    };
    let _window = runs
        .note_end_progress(&progress)
        .expect("the first progress of the run");
    let late = runs.note_deadline_moved(&moved(run, Duration::from_millis(5)));
    assert_eq!(late, Ok(FirstRearm::Unchanged));
}

/// The frame crossed the cancel of the parent: the time of the stop counts, and the
/// time that the body has left does not move the check of a child that is frozen.
#[test]
fn a_moved_deadline_that_crosses_a_cancel_moves_nothing() {
    let now = Instant::now();
    let mut runs = SeatRuns::new(NonZeroUsize::MIN);
    runs.add(seat(1, async_work(), now));
    let run = run_ref(1);
    let sent = runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel);
    assert!(matches!(sent, CancelSend::Send(_)), "{sent:?}");
    let crossed = runs.note_deadline_moved(&moved(run, Duration::from_secs(1)));
    assert_eq!(crossed, Ok(FirstRearm::Unchanged));
    let _applied = runs.note_cancel_fired(run).expect("the stop was sent");
}

#[test]
fn a_moved_deadline_out_of_order_or_of_a_thread_run_is_out_of_turn() {
    let now = Instant::now();
    let mut runs = SeatRuns::new(NonZeroUsize::new(2).unwrap());
    runs.add(seat(1, thread_work(), now));
    runs.add(seat(2, async_work(), now));
    let left = Duration::from_millis(5);
    let why = |noted: Result<FirstRearm, FrameOutOfTurn>| noted.unwrap_err().why;

    let of_thread = runs.note_deadline_moved(&moved(run_ref(1), left));
    assert_eq!(why(of_thread), OutOfTurn::NoSuchStep);
    let _timeout = runs.note_deadline(run_ref(2)).expect("the deadline fired");
    let late = runs.note_deadline_moved(&moved(run_ref(2), left));
    assert_eq!(why(late), OutOfTurn::StepOutOfOrder);
}

#[test]
fn a_host_seat_report_out_of_order_or_of_an_async_run_is_out_of_turn() {
    let now = Instant::now();
    let mut runs = SeatRuns::new(NonZeroUsize::new(2).unwrap());
    runs.add(seat(1, thread_work(), now));
    runs.add(seat(2, async_work(), now));
    let why = |noted: Result<FirstRearm, FrameOutOfTurn>| noted.unwrap_err().why;

    let ready_first = runs.note_host_seat(run_ref(1), HostSeatReport::Ready, now);
    assert_eq!(why(ready_first), OutOfTurn::StepOutOfOrder);
    let _starting = runs
        .note_host_seat(run_ref(1), HostSeatReport::Starting, now)
        .expect("the first report of a run");
    let twice = runs.note_host_seat(run_ref(1), HostSeatReport::Starting, now);
    assert_eq!(why(twice), OutOfTurn::StepOutOfOrder);
    let of_async = runs.note_host_seat(run_ref(2), HostSeatReport::Starting, now);
    assert_eq!(why(of_async), OutOfTurn::NoSuchStep);
}

#[test]
fn the_deadline_state_comes_from_the_report_the_clock_and_the_closer() {
    let sent_at = Instant::now();
    let mut run = seat(1, thread_work(), sent_at);
    let before = sent_at + Duration::from_millis(999);
    let after = sent_at + Duration::from_millis(1_000);
    assert_eq!(
        deadline_state(&run, CloseCulprit::NotNamed, before),
        DeadlineState::Pending
    );
    assert_eq!(
        deadline_state(&run, CloseCulprit::NotNamed, after),
        DeadlineState::Passed
    );
    assert_eq!(
        deadline_state(&run, CloseCulprit::Named(run_ref(1)), before),
        DeadlineState::Culprit
    );
    run.report = RunStopReport::DeadlineReported;
    assert_eq!(
        deadline_state(&run, CloseCulprit::NotNamed, before),
        DeadlineState::Passed
    );
    run.report = RunStopReport::StuckReported;
    assert_eq!(
        deadline_state(&run, CloseCulprit::NotNamed, before),
        DeadlineState::Culprit
    );
    run.report = RunStopReport::LeftoverStuckReported {
        returned: body_return(),
    };
    assert_eq!(
        deadline_state(&run, CloseCulprit::NotNamed, after),
        DeadlineState::Pending
    );
    let refusal = seat(2, RunWork::Refusal, sent_at);
    assert_eq!(
        deadline_state(&refusal, CloseCulprit::NotNamed, after),
        DeadlineState::Pending
    );
}

// ---------------------------------------------------------------------------
// Backstops
// ---------------------------------------------------------------------------

#[test]
fn the_backstops_keep_their_times() {
    assert_eq!(LOOP_BLOCK_REPORT_WAIT, Duration::from_secs(5));
    assert_eq!(SHARED_BACKSTOP_MARGIN, Duration::from_secs(10));
    assert_eq!(SHARED_STUCK_BACKSTOP, Duration::from_millis(10_300));
    assert_eq!(SHARED_REFUSAL_BACKSTOP, Duration::from_secs(10));
    assert_eq!(first_backstop(async_work()), Duration::from_millis(11_500));
    assert_eq!(first_backstop(thread_work()), Duration::from_secs(11));
    assert_eq!(first_backstop(RunWork::Refusal), Duration::from_secs(10));
}

/// Refusals execute zero child-side database writes in protocol v11 (the
/// parent began the attempt before dispatch), so the refusal backstop equals
/// [`SHARED_BACKSTOP_MARGIN`] to leave room for a blocked-loop report.
#[test]
fn the_refusal_backstop_leaves_room_for_a_block_report() {
    assert_eq!(SHARED_REFUSAL_BACKSTOP, SHARED_BACKSTOP_MARGIN);
    assert!(SHARED_REFUSAL_BACKSTOP > Duration::ZERO);
}

#[test]
fn a_backstop_kills_only_a_child_that_did_not_report_the_due_step() {
    let at = Instant::now();
    let first = Backstop::First {
        at,
        hold: ReceptionHold::NotHeld,
    };
    let stuck = Backstop::Stuck {
        at,
        hold: ReceptionHold::NotHeld,
    };
    assert_eq!(
        backstop_step(first, async_work(), &RunStopReport::DeadlineReported),
        BackstopStep::KillChild
    );
    assert_eq!(
        backstop_step(first, async_work(), &RunStopReport::SecondCancelReported),
        BackstopStep::CheckStuckLater
    );
    assert_eq!(
        backstop_step(
            first,
            async_work(),
            &RunStopReport::LeftoverCancelReported {
                returned: body_return()
            }
        ),
        BackstopStep::CheckStuckLater
    );
    assert_eq!(
        backstop_step(first, thread_work(), &RunStopReport::NotReported),
        BackstopStep::KillChild
    );
    assert_eq!(
        backstop_step(first, thread_work(), &RunStopReport::DeadlineReported),
        BackstopStep::WaitForEnd
    );
    // A stop does not remove the time limit of a thread run: its deadline is
    // the due step after the stop too.
    let cause = StopCause::OperatorCancel;
    assert_eq!(
        backstop_step(
            first,
            thread_work(),
            &RunStopReport::CancelReported { cause }
        ),
        BackstopStep::KillChild
    );
    assert_eq!(
        backstop_step(
            first,
            thread_work(),
            &RunStopReport::CancelDeadlineReported { cause }
        ),
        BackstopStep::WaitForEnd
    );
    assert_eq!(
        backstop_step(first, RunWork::Refusal, &RunStopReport::NotReported),
        BackstopStep::KillChild
    );
    assert_eq!(
        backstop_step(stuck, async_work(), &RunStopReport::SecondCancelReported),
        BackstopStep::KillChild
    );
    assert_eq!(
        backstop_step(stuck, async_work(), &RunStopReport::StuckReported),
        BackstopStep::WaitForEnd
    );
    assert_eq!(Backstop::Done.due_at(), None);
    assert_eq!(
        Backstop::after_send(thread_work(), at).due_at(),
        Some(at + Duration::from_secs(11))
    );
}

// ---------------------------------------------------------------------------
// Placement and recycle
// ---------------------------------------------------------------------------

#[test]
fn a_task_goes_to_the_open_child_with_the_fewest_runs() {
    let seats = NonZeroUsize::new(2).unwrap();
    let load = |slot, runs| OpenChildLoad { slot, runs, seats };
    assert_eq!(
        place_on_shared_child(&[load(4, 1), load(5, 0), load(6, 0)]),
        Placement::OnSlot(5)
    );
    assert_eq!(
        place_on_shared_child(&[load(4, 2), load(5, 2)]),
        Placement::NoSeatFree
    );
    assert_eq!(place_on_shared_child(&[]), Placement::NoSeatFree);
}

#[test]
fn a_shared_child_recycles_by_task_count_per_child_or_exact_memory_bytes() {
    let per_child = TaskLimit::After(NonZeroU64::new(100).unwrap());
    let limit_bytes = 512 * 1_048_576 + 1;
    let memory = MemoryLimit::AtBytes(NonZeroU64::new(limit_bytes).unwrap());
    let rss_bytes = |bytes: u64| RssReading::Mb(RssMb::new(bytes as f64 / 1_048_576.0).unwrap());
    // Per child process: 99 serves on, 100 closes (NOT multiplied by seats).
    assert_eq!(
        shared_recycle(per_child, MemoryLimit::Off, 99, RssReading::Unreadable),
        Recycle::ServeOn
    );
    assert_eq!(
        shared_recycle(per_child, MemoryLimit::Off, 100, RssReading::Unreadable),
        Recycle::Close(CloseReason::TaskCount)
    );
    // Exact byte boundary: 512 MiB is 1 byte below 512 MiB + 1 byte -> serves on;
    // 512 MiB + 1 byte reaches the limit -> closes.
    assert_eq!(
        shared_recycle(TaskLimit::Off, memory, 1, rss_bytes(512 * 1_048_576)),
        Recycle::ServeOn
    );
    assert_eq!(
        shared_recycle(TaskLimit::Off, memory, 1, rss_bytes(limit_bytes)),
        Recycle::Close(CloseReason::MemoryLimit)
    );
    assert_eq!(
        shared_recycle(TaskLimit::Off, memory, 1, RssReading::Unreadable),
        Recycle::ServeOn
    );
}
