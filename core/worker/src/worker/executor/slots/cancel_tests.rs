//! The operator cancel of a running task in the slots: the rules of the
//! stop reports of a shared run after a cancel, and scripted children of
//! each kind that answer `cancel_run`.
//!
//! In each scripted test the run is held, the test routes the cancel
//! through the registry of held dispatches ([`LiveDispatches::request_stop`])
//! as the cancel router does, and the child answers the `cancel_run` frame
//! that the slot sends.

use super::scripted::{exit_of, seat_end_of};
use crate::worker::probation::ChildExitTrigger;
use perennial_core_model::catalog::SeatEndCode;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::dispatch::CancelledEnd;
use super::route::IsolatedCancelStop;
use super::scripted::{
    act_on_runs, answer_of, boot, cancel_fired, claimed_at, isolated_config, isolated_init, layout,
    process_ended, read_frame, reported, run_cancelled, run_ref, run_stuck, send, serving,
    shared_async_init, shared_cancelled, shared_config, shared_result, shared_thread_init, shell,
    start_isolated_with_live, start_shared_with_live, started_at, submit_isolated,
    submit_isolated_with_a_short_grace, submit_isolated_with_cancel_stop, submit_shared, task,
    ticket, tickets, timeout_micros, until, SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::seat_runs::{
    BodyClock, CancelSend, CloseCulprit, CloseReason, LossSight, OutOfTurn, RunStopReport,
    RunStopSent, RunWork, SeatRun, SeatRuns, SharedChildKind, StopReportFrame, StopStep,
};
use super::*;
use crate::worker::cancel_router::{AttemptFenceKey, LiveDispatches, StopCause, StopRouting};
use crate::worker::executor::protocol::{
    CancelGraceMicros, CancelledBody, CancelledLoop, ChildFrame, ChildKind, InitFrame,
    MaxDrainTimeMicros, NoLeftWork, ProcessId, SeatEnd, SharedResultFrame,
};
use crate::worker::executor::supervisor::{
    ChildExit, ChildLost, LossCause, PartialFrame, ReapedExit, Spawner,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::reported_work::{LeftoverName, LoopHoldsTasks, RssReading};
use perennial_core_model::core::task::retry::MIN_TASK_TIMEOUT_MICROS;
use perennial_core_model::events::{AttemptStart, LostClaimEnd, OperatorCancelEnd};
use perennial_core_model::model_test_support::test_dir::TestDir;

/// A long deadline: no deadline or backstop of such a run comes due in a
/// test.
const LONG_MICROS: u64 = 60_000_000;

/// The start that the scripted frames report.
fn reported_start() -> AttemptStart {
    AttemptStart::Reported {
        started_at: started_at(),
    }
}

/// The end of a cancelled run that its child reported.
fn cancelled(end: OperatorCancelEnd) -> AttemptEnd {
    AttemptEnd::Cancelled(CancelledEnd::ReportedByChild {
        end,
        start: reported_start(),
    })
}

/// Read the next parent frame; when it is a `cancel_run`, send `frames`,
/// else end the child with exit code 3.
fn on_cancel(frames: &[ChildFrame]) -> String {
    format!(
        "{}case $meta in *cancel_run*) {};; *) exit 3;; esac; ",
        read_frame(),
        send(frames)
    )
}

/// Wait until the registry holds a dispatch of `task`, then route its
/// cancel as the cancel router does.
async fn route_cancel_when_held(live: &LiveDispatches, task: &ClaimedTask) {
    route_stop_when_held(live, task, StopCause::OperatorCancel).await;
}

/// As [`route_cancel_when_held`], for a stop for `cause`.
async fn route_stop_when_held(live: &LiveDispatches, task: &ClaimedTask, cause: StopCause) {
    until("the run of the task is held", STATE_WAIT, &[], || {
        live.held_task_ids().contains(&task.task_id)
    })
    .await;
    assert_eq!(
        live.request_stop(
            AttemptFenceKey::new(task.task_id, task.claim_generation),
            cause,
        ),
        StopRouting::Routed
    );
}

// ---------------------------------------------------------------------------
// The rules of a shared run after a cancel (pure)
// ---------------------------------------------------------------------------

fn seat(work: RunWork, report: RunStopReport) -> SeatRun<()> {
    SeatRun {
        run: run_ref(&task(1, ExecutionMode::SharedAsync), 1),
        work,
        clock: BodyClock::From(tokio::time::Instant::now()),
        report,
        attached: (),
    }
}

fn async_work() -> RunWork {
    RunWork::AsyncTask {
        timeout: timeout_micros(LONG_MICROS),
        grace: CancelGraceMicros::new(100_000).unwrap(),
    }
}

fn thread_work() -> RunWork {
    RunWork::ThreadTask {
        timeout: timeout_micros(LONG_MICROS),
    }
}

fn runs_with(seat: SeatRun<()>) -> SeatRuns<()> {
    let mut runs = SeatRuns::new(NonZeroUsize::new(2).unwrap());
    runs.add(seat);
    runs
}

fn cancelled_result(
    run: crate::worker::executor::protocol::RunRef,
    body: CancelledBody,
) -> SharedResultFrame {
    match shared_cancelled(run, body) {
        ChildFrame::SharedResult(frame) => frame,
        other => panic!("a shared result, not {other:?}"),
    }
}

/// A run whose stop is not reported gets the cancel once; a refusal, a run
/// past its deadline and a run whose body returned get none.
#[test]
fn only_a_run_of_task_code_whose_stop_is_not_reported_gets_the_cancel() {
    let mut runs = runs_with(seat(async_work(), RunStopReport::NotReported));
    let run = runs.iter().next().unwrap().run;
    assert_eq!(
        runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel),
        CancelSend::Send(run)
    );
    assert_eq!(
        runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel),
        CancelSend::Skip
    );
    assert_eq!(
        runs.get(run.dispatch).unwrap().report.stop_sent(),
        RunStopSent::Sent(StopCause::OperatorCancel)
    );
    for (work, report) in [
        (RunWork::Refusal, RunStopReport::NotReported),
        (async_work(), RunStopReport::DeadlineReported),
        (thread_work(), RunStopReport::DeadlineReported),
    ] {
        let mut runs = runs_with(seat(work, report.clone()));
        assert_eq!(
            runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel),
            CancelSend::Skip,
            "{work:?} {report:?}"
        );
    }
}

/// `cancel_fired` follows the cancel only; the `cancelled` end follows
/// `cancel_fired` only.
#[test]
fn a_cancel_report_out_of_turn_is_a_violation() {
    let mut runs = runs_with(seat(async_work(), RunStopReport::NotReported));
    let run = runs.iter().next().unwrap().run;
    assert_eq!(
        runs.note_cancel_fired(run).unwrap_err().why,
        OutOfTurn::StepOutOfOrder
    );
    let _sent = runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel);
    assert_eq!(
        runs.end_run(cancelled_result(run, CancelledBody::Ran))
            .unwrap_err()
            .why,
        OutOfTurn::StepOutOfOrder
    );
    runs.note_cancel_fired(run).unwrap();
    assert_eq!(
        runs.note_cancel_fired(run).unwrap_err().why,
        OutOfTurn::StepOutOfOrder
    );
    let (_seat, end) = runs
        .end_run(cancelled_result(run, CancelledBody::Ran))
        .unwrap()
        .ended();
    assert_eq!(end, cancelled(OperatorCancelEnd::ReturnedAfterSignal));
}

/// After `cancel_fired` an async run reports the second cancel and then
/// stuck; its end is dropped after the grace. The second cancel closes the
/// child; the stuck run has no time left.
#[test]
fn an_async_run_alive_after_the_cancel_grace_is_dropped() {
    let mut runs = runs_with(seat(
        async_work(),
        RunStopReport::CancelReported {
            cause: StopCause::OperatorCancel,
        },
    ));
    let run = runs.iter().next().unwrap().run;
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::SecondCancel(run))
            .unwrap(),
        StopStep::Close(CloseReason::SecondCancel)
    );
    assert!(!runs.all_out_of_time(SharedChildKind::Async));
    let stuck = match run_stuck(run) {
        ChildFrame::RunStuck(stuck) => stuck,
        other => panic!("a stuck report, not {other:?}"),
    };
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::RunStuck(stuck))
            .unwrap(),
        StopStep::Close(CloseReason::SecondCancel)
    );
    assert!(runs.all_out_of_time(SharedChildKind::Async));
    let (_seat, end) = runs
        .end_run(cancelled_result(run, CancelledBody::Ran))
        .unwrap()
        .ended();
    assert_eq!(end, cancelled(OperatorCancelEnd::DroppedAfterGrace));
}

/// A cancelled async run that is not stuck has time left: its child is not
/// killed for it.
#[test]
fn a_cancelled_async_run_with_time_left_is_no_reason_to_kill() {
    for report in [
        RunStopReport::CancelRequested {
            cause: StopCause::OperatorCancel,
        },
        RunStopReport::CancelReported {
            cause: StopCause::OperatorCancel,
        },
        RunStopReport::CancelSecondReported {
            cause: StopCause::OperatorCancel,
        },
    ] {
        assert!(!report.out_of_time(SharedChildKind::Async), "{report:?}");
    }
    assert!(RunStopReport::CancelStuckReported {
        cause: StopCause::OperatorCancel
    }
    .out_of_time(SharedChildKind::Async));
}

/// The deadline fired in the child before it read the cancel: the deadline
/// report wins, and the run ends as a timeout.
#[test]
fn a_deadline_before_the_cancel_ends_the_run_as_a_timeout() {
    let mut runs = runs_with(seat(async_work(), RunStopReport::NotReported));
    let run = runs.iter().next().unwrap().run;
    let _sent = runs.note_cancel_sent(run.dispatch, StopCause::OperatorCancel);
    runs.note_deadline(run).unwrap();
    assert_eq!(
        runs.get(run.dispatch).unwrap().report,
        RunStopReport::DeadlineReported
    );
    let (_seat, end) = runs
        .end_run(SharedResultFrame {
            run,
            end: SeatEnd::TimedOut,
            started_at: reported_start(),
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        })
        .unwrap()
        .ended();
    assert!(matches!(end, AttemptEnd::TimedOut { .. }), "{end:?}");
}

/// The cancel came first: the deadline adds nothing to an async run (a
/// deadline report or a timeout end is out of turn), and a thread run runs
/// on past its deadline and ends cancelled.
#[test]
fn after_the_cancel_the_deadline_adds_nothing() {
    let mut runs = runs_with(seat(
        async_work(),
        RunStopReport::CancelReported {
            cause: StopCause::OperatorCancel,
        },
    ));
    let run = runs.iter().next().unwrap().run;
    assert_eq!(
        runs.note_deadline(run).unwrap_err().why,
        OutOfTurn::StepOutOfOrder
    );
    assert_eq!(
        runs.end_run(SharedResultFrame {
            run,
            end: SeatEnd::TimedOut,
            started_at: reported_start(),
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        })
        .unwrap_err()
        .why,
        OutOfTurn::StepOutOfOrder
    );

    let mut threads = runs_with(seat(
        thread_work(),
        RunStopReport::CancelReported {
            cause: StopCause::OperatorCancel,
        },
    ));
    let _timeout = threads.note_deadline(run).unwrap();
    assert_eq!(
        threads.get(run.dispatch).unwrap().report,
        RunStopReport::CancelDeadlineReported {
            cause: StopCause::OperatorCancel
        }
    );
    assert!(threads.all_out_of_time(SharedChildKind::Thread));
    let (_seat, end) = threads
        .end_run(cancelled_result(run, CancelledBody::Ran))
        .unwrap()
        .ended();
    assert_eq!(end, cancelled(OperatorCancelEnd::ReturnedAfterSignal));
}

/// The body returned before the child read the cancel: the left work is
/// reported as without a cancel, and the run ends with what it returned.
#[test]
fn a_return_before_the_cancel_keeps_what_the_body_returned() {
    let mut runs = runs_with(seat(
        async_work(),
        RunStopReport::CancelRequested {
            cause: StopCause::OperatorCancel,
        },
    ));
    let run = runs.iter().next().unwrap().run;
    let cancel = match super::scripted::leftover_cancel(run, 4) {
        ChildFrame::LeftoverCancel(cancel) => cancel,
        other => panic!("a leftover cancel, not {other:?}"),
    };
    assert_eq!(
        runs.note_stop_report(&StopReportFrame::LeftoverCancel(cancel))
            .unwrap(),
        StopStep::Close(CloseReason::LeftoverWork)
    );
    assert_eq!(
        runs.get(run.dispatch).unwrap().report.stop_sent(),
        RunStopSent::NotSent
    );
}

fn seen_loss(cause: LossCause) -> super::seat_runs::SeenLoss {
    match LossSight::of(ChildLost {
        cause,
        exit: ChildExit::Reaped(ReapedExit::KilledBySignal(libc::SIGKILL)),
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(7).unwrap(),
    }) {
        LossSight::Seen(seen) => seen,
        LossSight::NotSeen(lost) => panic!("a reaped exit is seen: {lost}"),
    }
}

// ---------------------------------------------------------------------------
// Isolated children
// ---------------------------------------------------------------------------

async fn stop_isolated(pool: IsolatedPool, spawner: Spawner) {
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// An isolated child that reads the run frame of `task`, then the cancel
/// frame, then does `after_cancel`; it exits at the stop frame.
fn isolated_child_answering_the_cancel(task: &ClaimedTask, after_cancel: &str) -> String {
    format!(
        "{}{}case $meta in *{}*) ;; *) exit 3;; esac; {}case $meta in *cancel_run*) {after_cancel};; *) exit 3;; esac; {}exit 3",
        boot(&isolated_init()),
        read_frame(),
        task.task_id,
        read_frame(),
        read_frame(),
    )
}

/// The slot sends `cancel_run` to the child of a cancelled run; the child
/// gives the cancel to the body and reports `run_cancelled`; the end is
/// cancelled after the signal, nothing is held, and the child serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_gets_the_cancel_and_ends_the_run_cancelled() {
    for (body, end) in [
        (CancelledBody::Ran, OperatorCancelEnd::ReturnedAfterSignal),
        (CancelledBody::NotStarted, OperatorCancelEnd::BeforeBody),
    ] {
        let first = task(1, ExecutionMode::Isolated);
        let script = isolated_child_answering_the_cancel(
            &first,
            &send(&[run_cancelled(
                &first,
                body,
                CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop),
            )]),
        );
        let spawner = Spawner::start().unwrap();
        let live = LiveDispatches::default();
        let (pool, _board) =
            start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

        let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
        route_cancel_when_held(&live, &first).await;

        assert_eq!(answer_of(receiver).await, cancelled(end), "{body:?}");
        assert!(live.held_task_ids().is_empty());
        assert_eq!(
            live.request_stop(
                AttemptFenceKey::new(first.task_id, first.claim_generation),
                StopCause::OperatorCancel,
            ),
            StopRouting::NotHeld
        );
        stop_isolated(pool, spawner).await;
    }
}

/// The run ended before the child read the cancel: its result is the end of
/// the slot, as without a cancel. The end statement finds the stop request on
/// the row and ends the run as cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_sent_before_the_cancel_was_read_is_the_end() {
    let first = task(1, ExecutionMode::Isolated);
    let script = isolated_child_answering_the_cancel(
        &first,
        &send(&[super::scripted::result_frame(&first, 3)]),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    route_cancel_when_held(&live, &first).await;

    assert_eq!(answer_of(receiver).await, reported(3));
    stop_isolated(pool, spawner).await;
}

/// The hard stop: a body that ignores the cancel is killed with its child
/// once the grace after the cancel passed; the end is killed after the
/// cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_hard_stop_kills_a_child_that_ignores_the_cancel_after_the_grace() {
    let first = task(1, ExecutionMode::Isolated);
    let script = isolated_child_answering_the_cancel(&first, "sleep 60");
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());
    let grace = CancelGraceMicros::new(200_000).unwrap();

    let receiver = submit_isolated_with_cancel_stop(
        &pool,
        &first,
        IsolatedDeadline::NoDeadline,
        IsolatedCancelStop::KillAfterGrace(grace),
    );
    route_cancel_when_held(&live, &first).await;
    let routed_at = Instant::now();

    assert_eq!(
        answer_of(receiver).await,
        AttemptEnd::Cancelled(CancelledEnd::ChildKilled)
    );
    assert!(routed_at.elapsed() >= Duration::from_micros(grace.get()));
    stop_isolated(pool, spawner).await;
}

/// No hard stop by default: a body that ends a while after the cancel is
/// not killed, and its end is cancelled after the signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_no_hard_stop_a_slow_body_is_not_killed() {
    let first = task(1, ExecutionMode::Isolated);
    let script = isolated_child_answering_the_cancel(
        &first,
        &format!(
            "sleep 0.5; {}",
            send(&[run_cancelled(
                &first,
                CancelledBody::Ran,
                CancelledLoop::NoLeftWork(NoLeftWork::LoopHoldsNoTask),
            )])
        ),
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    route_cancel_when_held(&live, &first).await;

    assert_eq!(
        answer_of(receiver).await,
        cancelled(OperatorCancelEnd::ReturnedAfterSignal)
    );
    stop_isolated(pool, spawner).await;
}

/// The cancel of a task that leaves its stop to the body, then the deadline: the
/// child is killed at the end of the default grace after the deadline. The run
/// ends as killed after the cancel, not as a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_after_the_cancel_kills_with_a_cancelled_end() {
    let first = task(1, ExecutionMode::Isolated);
    let script = isolated_child_answering_the_cancel(&first, "sleep 60");
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let sent_at = Instant::now();
    let receiver = submit_isolated(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(1_000_000)),
    );
    route_cancel_when_held(&live, &first).await;

    assert_eq!(
        answer_of(receiver).await,
        AttemptEnd::Cancelled(CancelledEnd::ChildKilled)
    );
    let last_bound = 1_000_000 + perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS;
    let took = sent_at.elapsed();
    assert!(took >= Duration::from_micros(last_bound), "{took:?}");
    stop_isolated(pool, spawner).await;
}

/// The deadline, then the cancel: the kill after the deadline ends the run as
/// a timeout, and a cancel after it finds no held run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_before_the_cancel_is_a_timeout() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!("{}{}sleep 60", boot(&isolated_init()), read_frame());
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let end = answer_of(submit_isolated_with_a_short_grace(
        &pool,
        &first,
        IsolatedDeadline::After(timeout_micros(MIN_TASK_TIMEOUT_MICROS)),
    ))
    .await;

    assert!(matches!(end, AttemptEnd::TimedOut { .. }), "{end:?}");
    assert_eq!(
        live.request_stop(
            AttemptFenceKey::new(first.task_id, first.claim_generation),
            StopCause::OperatorCancel,
        ),
        StopRouting::NotHeld
    );
    stop_isolated(pool, spawner).await;
}

/// The children of a test in which the body of `first` left work that does not
/// stop: the first child reports the stopped run and lives on with that work,
/// and the second one runs `second`.
fn children_after_left_work(dir: &TestDir, first: &ClaimedTask, second: &ClaimedTask) -> String {
    let left =
        LoopHoldsTasks::new(NonZeroU64::MIN, vec![LeftoverName::cut("_write_after")]).unwrap();
    let stopped = run_cancelled(first, CancelledBody::Ran, CancelledLoop::WorkLeft(left));
    let first_child =
        isolated_child_answering_the_cancel(first, &format!("{}exec sleep 60", send(&[stopped])));
    let second_child = format!(
        "{}{}",
        boot(&isolated_init()),
        super::scripted::answer_runs(
            &[(second, vec![super::scripted::result_frame(second, 2)])],
            1
        )
    );
    format!(
        "{}case $n in 1) {first_child};; *) {second_child};; esac",
        ticket(dir)
    )
}

/// Work that a stopped body left and that did not stop can still take effect:
/// the child is killed first, and the end of the run comes after its exit, for
/// a cancel and for a lost claim. The next task runs on a new child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_body_that_left_work_ends_after_the_exit_of_its_child() {
    for (cause, end) in [
        (
            StopCause::OperatorCancel,
            cancelled(OperatorCancelEnd::ReturnedAfterSignal),
        ),
        (
            StopCause::ClaimLost,
            AttemptEnd::ClaimLost(LostClaimEnd::ReportedByChild {
                start: reported_start(),
            }),
        ),
    ] {
        let dir = TestDir::new();
        let first = task(1, ExecutionMode::Isolated);
        let second = task(2, ExecutionMode::Isolated);
        let script = children_after_left_work(&dir, &first, &second);
        let spawner = Spawner::start().unwrap();
        let live = LiveDispatches::default();
        let (pool, board) =
            start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());
        let child = serving(&board, 0).await;

        let receiver = submit_isolated_with_cancel_stop(
            &pool,
            &first,
            IsolatedDeadline::NoDeadline,
            IsolatedCancelStop::KillAfterGrace(CancelGraceMicros::new(10_000_000).unwrap()),
        );
        route_stop_when_held(&live, &first, cause).await;

        assert_eq!(answer_of(receiver).await, end, "{cause:?}");
        assert!(
            process_ended(child.as_pid_t()),
            "{cause:?}: the run ended while the work of its body could still take effect"
        );
        let next = submit_isolated(&pool, &second, IsolatedDeadline::NoDeadline);
        assert_eq!(answer_of(next).await, reported(2), "{cause:?}");
        assert_eq!(tickets(&dir), 2, "{cause:?}: the children");
        stop_isolated(pool, spawner).await;
    }
}

// ---------------------------------------------------------------------------
// Shared children
// ---------------------------------------------------------------------------

async fn stop_shared(pool: SharedPool, spawner: Spawner) {
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// A shared pool of one child of `kind` with `seats` seats, on `live`.
fn shared_pool(
    spawner: &Spawner,
    kind: ExecutionMode,
    seats: u64,
    script: &str,
    live: &LiveDispatches,
) -> (SharedPool, Arc<PoolBoard>) {
    let (board_layout, init) = match kind {
        ExecutionMode::SharedAsync => (layout(0, 1, 0), shared_async_init(seats)),
        ExecutionMode::SharedThread => (layout(0, 0, 1), shared_thread_init(seats)),
        ExecutionMode::Isolated => panic!("a shared pool has a shared kind"),
    };
    let board = Arc::new(PoolBoard::new(board_layout));
    let pool = start_shared_with_live(
        spawner,
        &board,
        shared_config(shell(script), init),
        live.clone(),
    );
    (pool, board)
}

fn work_of(kind: ExecutionMode) -> crate::worker::executor::protocol::SharedWork {
    match kind {
        ExecutionMode::SharedAsync => super::scripted::async_work(LONG_MICROS, 100_000_000),
        ExecutionMode::SharedThread => super::scripted::thread_work(LONG_MICROS),
        ExecutionMode::Isolated => panic!("a shared run has a shared kind"),
    }
}

/// The slot sends `cancel_run` to the shared child of a cancelled run; the
/// child answers `cancel_fired` and ends the run cancelled. Each body end,
/// in an async and a thread child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_gets_the_cancel_and_ends_the_run_cancelled() {
    for kind in [ExecutionMode::SharedAsync, ExecutionMode::SharedThread] {
        for (body, end) in [
            (CancelledBody::Ran, OperatorCancelEnd::ReturnedAfterSignal),
            (CancelledBody::NotStarted, OperatorCancelEnd::BeforeBody),
        ] {
            let first = task(1, kind);
            let run = run_ref(&first, 1);
            let init = match kind {
                ExecutionMode::SharedThread => shared_thread_init(2),
                ExecutionMode::SharedAsync | ExecutionMode::Isolated => shared_async_init(2),
            };
            let script = format!(
                "{}{}",
                boot(&init),
                act_on_runs(
                    &[(
                        &first,
                        on_cancel(&[cancel_fired(run), shared_cancelled(run, body)])
                    )],
                    1
                )
            );
            let spawner = Spawner::start().unwrap();
            let live = LiveDispatches::default();
            let (pool, _board) = shared_pool(&spawner, kind, 2, &script, &live);

            let receiver = submit_shared(&pool, &first, work_of(kind));
            route_cancel_when_held(&live, &first).await;

            assert_eq!(answer_of(receiver).await, cancelled(end), "{kind} {body:?}");
            assert!(live.held_task_ids().is_empty());
            stop_shared(pool, spawner).await;
        }
    }
}

/// An async run alive after the cancel grace: the child sends the second
/// cancel, and the end is dropped after the grace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_run_alive_after_the_grace_ends_dropped() {
    let first = task(1, ExecutionMode::SharedAsync);
    let run = run_ref(&first, 1);
    let script = format!(
        "{}{}",
        boot(&shared_async_init(2)),
        act_on_runs(
            &[(
                &first,
                on_cancel(&[
                    cancel_fired(run),
                    ChildFrame::SecondCancel(run),
                    shared_cancelled(run, CancelledBody::Ran),
                ])
            )],
            1
        )
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) = shared_pool(&spawner, ExecutionMode::SharedAsync, 2, &script, &live);

    let receiver = submit_shared(&pool, &first, work_of(ExecutionMode::SharedAsync));
    route_cancel_when_held(&live, &first).await;

    assert_eq!(
        answer_of(receiver).await,
        cancelled(OperatorCancelEnd::DroppedAfterGrace)
    );
    stop_shared(pool, spawner).await;
}

/// A `cancelled` end with no `cancel_fired` first breaks the frame rules:
/// the child is killed, and the run, which the parent sent the cancel to,
/// is an occupant of the unexplained death of its child, with its stop
/// request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_end_without_cancel_fired_is_a_violation() {
    let first = task(1, ExecutionMode::SharedAsync);
    let run = run_ref(&first, 1);
    let script = format!(
        "{}{}",
        boot(&shared_async_init(2)),
        act_on_runs(
            &[(
                &first,
                format!(
                    "{}sleep 60",
                    on_cancel(&[shared_cancelled(run, CancelledBody::Ran)])
                )
            )],
            1
        )
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) = shared_pool(&spawner, ExecutionMode::SharedAsync, 2, &script, &live);

    let receiver = submit_shared(&pool, &first, work_of(ExecutionMode::SharedAsync));
    route_cancel_when_held(&live, &first).await;

    let end = answer_of(receiver).await;
    let (exit, occupant) = exit_of(&end, &first);
    assert!(
        matches!(exit.trigger, ChildExitTrigger::UnexpectedDeath { .. }),
        "{:?}",
        exit.trigger
    );
    assert!(occupant.is_stop_requested);
    stop_shared(pool, spawner).await;
}

/// A neighbour of a cancelled async run that does not stop ends in its own
/// time when that is before the `max_drain_time`: the child is killed only once
/// no run in it has time left, and the stuck cancelled run then ends as a stuck
/// occupant with its stop request (the end statement ends it cancelled).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_neighbour_of_a_stuck_cancelled_run_ends_in_its_own_time() {
    let stuck_task = task(1, ExecutionMode::SharedAsync);
    let neighbour = task(2, ExecutionMode::SharedAsync);
    let stuck = run_ref(&stuck_task, 1);
    let script = format!(
        "{}{}",
        boot(&shared_async_init(2)),
        act_on_runs(
            &[
                (&stuck_task, ":".to_owned()),
                (
                    &neighbour,
                    format!(
                        "{}sleep 0.5; {}sleep 60",
                        on_cancel(&[
                            cancel_fired(stuck),
                            ChildFrame::SecondCancel(stuck),
                            run_stuck(stuck),
                        ]),
                        send(&[shared_result(run_ref(&neighbour, 2), 2)]),
                    )
                ),
            ],
            2
        )
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) = shared_pool(&spawner, ExecutionMode::SharedAsync, 2, &script, &live);

    let stuck_answer = submit_shared(&pool, &stuck_task, work_of(ExecutionMode::SharedAsync));
    let neighbour_answer = submit_shared(&pool, &neighbour, work_of(ExecutionMode::SharedAsync));
    until("both runs are held", STATE_WAIT, &[], || {
        live.held_task_ids().len() == 2
    })
    .await;
    assert_eq!(
        live.request_stop(
            AttemptFenceKey::new(stuck_task.task_id, stuck_task.claim_generation),
            StopCause::OperatorCancel,
        ),
        StopRouting::Routed
    );

    assert_eq!(answer_of(neighbour_answer).await, reported(2));
    let end = answer_of(stuck_answer).await;
    let (_exit, occupant) = exit_of(&end, &stuck_task);
    assert!(
        occupant.stuck.is_stuck() && occupant.is_stop_requested,
        "{occupant:?}"
    );
    assert_eq!(
        seat_end_of(&end, &stuck_task),
        SeatEndCode::StuckChildKilled
    );
    stop_shared(pool, spawner).await;
}

/// The init frame of a shared async child with two seats and the
/// `max_drain_time` `drain`.
fn shared_async_init_that_drains_for(drain: Duration) -> InitFrame {
    let mut init = shared_async_init(2);
    let ChildKind::SharedAsync(child) = &mut init.child_kind else {
        panic!("the init frame of a shared async child");
    };
    let micros = u64::try_from(drain.as_micros()).expect("a short drain time");
    child.max_drain_time = MaxDrainTimeMicros::new(micros).expect("a drain time");
    init
}

/// A neighbour that needs longer than the `max_drain_time`: a cancelled run that
/// does not stop starts the drain clock of its child, as a run that is stuck after
/// its deadline does. The child is killed at the end of that time, and the
/// neighbour ends with it, not blamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_neighbour_that_outlasts_the_drain_of_a_stuck_cancelled_run_is_killed_with_it() {
    let drain = Duration::from_millis(500);
    let stuck_task = task(1, ExecutionMode::SharedAsync);
    let neighbour = task(2, ExecutionMode::SharedAsync);
    let stuck = run_ref(&stuck_task, 1);
    let init = shared_async_init_that_drains_for(drain);
    let reports = on_cancel(&[
        cancel_fired(stuck),
        ChildFrame::SecondCancel(stuck),
        run_stuck(stuck),
    ]);
    let script = format!(
        "{}{}",
        boot(&init),
        act_on_runs(
            &[
                (&stuck_task, ":".to_owned()),
                (&neighbour, format!("{reports}sleep 60")),
            ],
            2
        )
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let board = Arc::new(PoolBoard::new(layout(0, 1, 0)));
    let config = shared_config(shell(&script), init);
    let pool = start_shared_with_live(&spawner, &board, config, live.clone());

    let stuck_answer = submit_shared(&pool, &stuck_task, work_of(ExecutionMode::SharedAsync));
    let neighbour_answer = submit_shared(&pool, &neighbour, work_of(ExecutionMode::SharedAsync));
    until("both runs are held", STATE_WAIT, &[], || {
        live.held_task_ids().len() == 2
    })
    .await;
    let cancelled_at = Instant::now();
    route_cancel_when_held(&live, &stuck_task).await;

    let end = answer_of(neighbour_answer).await;
    assert!(
        cancelled_at.elapsed() >= drain,
        "the neighbour has the drain time"
    );
    assert_eq!(
        seat_end_of(&end, &neighbour),
        SeatEndCode::KilledAsNeighbourOfStuckOccupant
    );
    let end = answer_of(stuck_answer).await;
    let (_exit, occupant) = exit_of(&end, &stuck_task);
    assert!(
        occupant.stuck.is_stuck() && occupant.is_stop_requested,
        "{occupant:?}"
    );
    assert_eq!(
        seat_end_of(&end, &stuck_task),
        SeatEndCode::StuckChildKilled
    );
    stop_shared(pool, spawner).await;
}

/// A thread body that hangs after its cancel: the child reports the deadline
/// after `cancel_fired`, and the slot kills the child. The run ends stuck, with
/// the stop request on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_thread_run_past_its_deadline_ends_with_the_kill_of_its_child() {
    let hangs = task(1, ExecutionMode::SharedThread);
    let run = run_ref(&hangs, 1);
    let reports = on_cancel(&[cancel_fired(run), ChildFrame::DeadlineFired(run)]);
    let script = format!(
        "{}{}",
        boot(&shared_thread_init(2)),
        act_on_runs(&[(&hangs, format!("{reports}sleep 60"))], 1)
    );
    let spawner = Spawner::start().unwrap();
    let live = LiveDispatches::default();
    let (pool, _board) = shared_pool(&spawner, ExecutionMode::SharedThread, 2, &script, &live);

    let receiver = submit_shared(&pool, &hangs, work_of(ExecutionMode::SharedThread));
    route_cancel_when_held(&live, &hangs).await;

    let end = answer_of(receiver).await;
    let (_exit, occupant) = exit_of(&end, &hangs);
    assert!(
        occupant.stuck.is_stuck() && occupant.is_stop_requested,
        "{occupant:?}"
    );
    assert_eq!(seat_end_of(&end, &hangs), SeatEndCode::StuckChildKilled);
    stop_shared(pool, spawner).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_live_dispatches_refuses_the_task_at_its_child() {
    use crate::worker::runner_beats::{ChildKillHook, ChildKillOutcome, SelfStopReason};

    let claimed = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}",
        boot(&isolated_init()),
        act_on_runs(&[(&claimed, "sleep 60".to_owned())], 1),
    );
    let spawner = Spawner::start().expect("spawner starts");
    let live = LiveDispatches::default();
    assert_eq!(
        live.kill_held_children(&SelfStopReason::BeatWriterDied, Duration::from_secs(1)),
        ChildKillOutcome::AllExited { killed: 0 }
    );
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());

    let receiver = submit_isolated(&pool, &claimed, IsolatedDeadline::NoDeadline);

    assert_eq!(
        answer_of(receiver).await,
        AttemptEnd::NotDispatched(NotRunCause::RunnerBeatsFailedClosed)
    );
    assert!(live.held_task_ids().is_empty());
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _spawner = spawner.stop(SPAWNER_STOP_WAIT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_killed_at_its_deadline_is_no_longer_held() {
    use crate::worker::executor::slots::{RetryPlacement, TimeoutSeen};

    let claimed = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}",
        boot(&isolated_init()),
        act_on_runs(&[(&claimed, "exec sleep 60".to_owned())], 1),
    );
    let spawner = Spawner::start().expect("spawner starts");
    let live = LiveDispatches::default();
    let (pool, _board) =
        start_isolated_with_live(&spawner, 1, isolated_config(shell(&script)), live.clone());
    let timeout = timeout_micros(1_000_000);
    let receiver =
        submit_isolated_with_a_short_grace(&pool, &claimed, IsolatedDeadline::After(timeout));

    until("the task is held while running", STATE_WAIT, &[], || {
        live.held_task_ids().contains(&claimed.task_id)
    })
    .await;
    let end = answer_of(receiver).await;
    assert_eq!(
        end,
        AttemptEnd::TimedOut {
            timeout,
            retry: RetryPlacement::SameClass,
            cancel: TimeoutCancel::NoSignal,
            seen: TimeoutSeen::AtKill,
        }
    );
    assert!(
        live.held_task_ids().is_empty(),
        "killed task must leave LiveDispatches"
    );
    let _report = pool.stop(Duration::from_secs(5)).await;
    let _spawner = spawner.stop(SPAWNER_STOP_WAIT);
}
