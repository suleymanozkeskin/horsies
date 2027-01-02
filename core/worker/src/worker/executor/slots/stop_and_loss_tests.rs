//! The worker parent: a lost child whose exit was or was not seen, the
//! retry of a run that timed out, a start hook that fails in a replacement
//! child, and the drain of the pool at the stop.
//!
//! The end of an occupant of a lost child whose exit was seen is the share
//! of one exit report that the one child exit path settles for every
//! occupant (`settle_child_exit`); no per-run crash verdict exists to test
//! here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::scripted::{
    answer_of, boot, ended, exit_at_stop, input, isolated_config, isolated_init, own_seat_end,
    reported, result_frame, run_frame, send, serving, shell, start_isolated, submit_isolated, take,
    take_init, task, until, Shown, SPAWNER_STOP_WAIT, STATE_WAIT,
};
use super::seat_runs::{BodyClock, LossSight, RunStopReport, RunWork, SeatRun, SeatRuns};
use super::*;
use crate::worker::executor::protocol::{
    CancelGraceMicros, IsolatedWork, ProcessId, RunRef, SeatEnd, SharedResultFrame,
    TaskTimeoutMicros,
};
use crate::worker::executor::supervisor::{ChildExit, ChildLost, LossCause, PartialFrame, Spawner};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::reported_work::{DispatchNumber, RssReading};
use perennial_core_model::model_test_support::test_dir::TestDir;

// ---------------------------------------------------------------------------
// The retry of a run that timed out
// ---------------------------------------------------------------------------

/// The `NOT_STUCK` case: a run that timed out without a stuck report
/// retries in its class. The stuck case is
/// `shared_rules_tests::an_async_run_reports_its_stop_in_order`.
#[test]
fn a_timed_out_run_that_was_not_stuck_retries_in_its_class() {
    let timeout = TaskTimeoutMicros::new(1_000_000).unwrap();
    let work = RunWork::AsyncTask {
        timeout,
        grace: CancelGraceMicros::new(500_000).unwrap(),
    };
    let run = RunRef {
        dispatch: DispatchNumber::new(1).unwrap(),
        task_id: Uuid::from_u128(1),
    };
    for (report, cancel_end) in [
        (RunStopReport::NotReported, CancelEnd::ReturnedAfterSignal),
        (
            RunStopReport::DeadlineReported,
            CancelEnd::ReturnedAfterSignal,
        ),
        (
            RunStopReport::SecondCancelReported,
            CancelEnd::DroppedAfterGrace,
        ),
    ] {
        let mut runs = SeatRuns::new(NonZeroUsize::MIN);
        runs.add(SeatRun {
            run,
            work,
            clock: BodyClock::From(tokio::time::Instant::now()),
            report: report.clone(),
            attached: (),
        });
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
                timeout,
                retry: RetryPlacement::SameClass,
                cancel: TimeoutCancel::Ended(cancel_end),
                seen: crate::worker::executor::slots::TimeoutSeen::ReportedByChild {
                    start: perennial_core_model::events::AttemptStart::Reported {
                        started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                    }
                },
            },
            "{report:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// A loss whose exit was not seen
// ---------------------------------------------------------------------------

/// A lost channel, a bad frame and a cleared slot, each with no exit seen, are
/// losses whose child may still run the attempt, whatever the cause.
#[test]
fn a_loss_whose_exit_was_not_seen_is_not_seen_for_any_cause() {
    for cause in [
        LossCause::ChannelLost,
        LossCause::ProtocolViolation,
        LossCause::SlotDefect,
        LossCause::KilledByParent,
    ] {
        let lost = ChildLost {
            cause,
            exit: ChildExit::ExitUnknown,
            partial: PartialFrame::NoneAtHand,
            pid: ProcessId::new(4242).unwrap(),
        };
        assert!(
            matches!(LossSight::of(lost), LossSight::NotSeen(_)),
            "{cause}"
        );
    }
}

/// A writer on a pool whose server does not exist: a write that reached the
/// pool would fail after the acquire timeout, not settle as left to
/// recovery.
fn unreachable_writer() -> OutcomeWriter {
    OutcomeWriter::new(
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(
                "postgresql://perennial@127.0.0.1:1/perennial",
                1,
            ),
        ),
        perennial_core_store::broker::core_rows::StatementLog::Off,
        1,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(
            "postgresql://perennial@127.0.0.1:1/perennial",
        ),
        crate::worker::held_ends::test_held_ends(),
    )
}

/// An end that is not known at the stop of the worker is left to recovery and
/// sends no statement: the settle does not wait for the pool.
#[tokio::test]
async fn an_end_that_is_not_known_is_left_to_recovery_with_no_write() {
    let writer = unreachable_writer();
    let claimed = task(1, ExecutionMode::Isolated);

    let settled = tokio::time::timeout(
        Duration::from_millis(500),
        writer.settle(
            &claimed,
            AttemptEnd::EndUnknown {
                pid: ProcessId::new(4242).unwrap(),
            },
        ),
    )
    .await
    .expect("no statement is sent, so the settle does not wait for the pool");

    assert_eq!(settled, Settlement::LeftToRecovery);
}

// ---------------------------------------------------------------------------
// A start hook that fails in a replacement child
// ---------------------------------------------------------------------------

/// Python `test_child_start_hooks.py::TestRunChildStartHooks::test_mid_run_hook_failure_stops_worker_instead_of_restart_looping`
/// (the pool half; the worker stop is the worker loop's): the first child
/// serves one task and retires; its replacement exits with the hook code.
/// The pool fails with `ChildHookFailed`, boots no further child, and
/// refuses the next task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_start_hook_of_a_replacement_fails_the_pool_with_no_restart_loop() {
    let dir = TestDir::new();
    let first = task(1, ExecutionMode::Isolated);
    let init = isolated_init();
    let script = format!(
        r#"echo boot >> "{boots}"; if mkdir "{marker}" 2>/dev/null; then {boot}{take_run}{result}{stop}; else {take_init}exit 173; fi"#,
        boots = dir.file("boots"),
        marker = dir.file("first"),
        boot = boot(&init),
        take_run = take(&run_frame(&first)),
        result = send(&[result_frame(&first, 1)]),
        stop = exit_at_stop(),
        take_init = take_init(),
    );
    let spawner = Spawner::start().unwrap();
    let config = IsolatedPoolConfig {
        tasks_per_child: TaskLimit::After(NonZeroU64::MIN),
        ..isolated_config(shell(&script))
    };
    let (pool, board) = start_isolated(&spawner, 1, config);

    let answer = answer_of(submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline)).await;

    assert_eq!(answer, reported(1));
    until(
        "the pool failed",
        STATE_WAIT,
        &[Shown::Board(&board)],
        || {
            matches!(
                board.health(),
                PoolHealth::Failed(PoolFailure::ChildHookFailed { .. })
            )
        },
    )
    .await;
    // A restart loop would boot more children while the test waits.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(dir.lines("boots").len(), 2);
    let next = task(2, ExecutionMode::Isolated);
    assert!(matches!(
        pool.submit(
            &next,
            input(),
            IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS
                )
                .expect("default grace")
            },
            IsolatedDeadline::NoDeadline
        ),
        Submitted::NotDispatched(NotRunCause::PoolFailed)
    ));
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

// ---------------------------------------------------------------------------
// The drain at the stop
// ---------------------------------------------------------------------------

/// The pool half of the stop (the order of the outcome writes after the drain is the
/// worker loop's): a task that ends during the drain gets its result, and
/// the stop reports a drained pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_ends_during_the_drain_keeps_its_result() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}sleep 1; {}{}",
        boot(&isolated_init()),
        take(&run_frame(&first)),
        send(&[result_frame(&first, 5)]),
        exit_at_stop(),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let _ = serving(&board, 0).await;
    let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    // The slot waits for work, so it takes the task at once.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let report = pool.stop(Duration::from_secs(20)).await;

    assert_eq!(report, PoolStopReport::Drained);
    assert_eq!(answer_of(receiver).await, reported(5));
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// The stop gives a busy child its drain timeout, then kills it; its task
/// ends with the exit of its child. The kill is the worker's, so the exit
/// report of the child names the worker stop as its trigger, and the task
/// is an occupant of it with the drain-bound seat end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_drain_deadline_kills_a_busy_child_and_its_task_ends_with_the_exit_of_its_child() {
    let first = task(1, ExecutionMode::Isolated);
    let script = format!(
        "{}{}exec sleep 60",
        boot(&isolated_init()),
        take(&run_frame(&first)),
    );
    let spawner = Spawner::start().unwrap();
    let (pool, board) = start_isolated(&spawner, 1, isolated_config(shell(&script)));
    let pid = serving(&board, 0).await;
    let receiver = submit_isolated(&pool, &first, IsolatedDeadline::NoDeadline);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let started = Instant::now();

    let report = pool.stop(Duration::from_secs(1)).await;

    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(
        report,
        PoolStopReport::KilledAtDrainDeadline {
            killed: vec![first.task_id]
        }
    );
    let end = answer_of(receiver).await;
    assert_eq!(own_seat_end(&end), SeatEndCode::WorkerShutdownDrainBound);
    ended(pid.as_pid_t()).await;
    let _ = spawner.stop(SPAWNER_STOP_WAIT);
}

/// The report of a pool's stop names the tasks that the drain deadline
/// killed. The deadline is the board's: when another pool passes it, the
/// slots of this pool can end within their own drain timeout after their
/// kills, and the report still names those kills.
#[test]
fn the_stop_report_names_the_kills_of_the_drain_deadline() {
    use super::pool::SlotsEnded;

    let killed = vec![Uuid::from_u128(1)];
    assert_eq!(
        PoolStopReport::of(SlotsEnded::InDrain, Vec::new()),
        PoolStopReport::Drained
    );
    assert_eq!(
        PoolStopReport::of(SlotsEnded::InDrain, killed.clone()),
        PoolStopReport::KilledAtDrainDeadline {
            killed: killed.clone()
        }
    );
    assert_eq!(
        PoolStopReport::of(SlotsEnded::AfterKills, killed.clone()),
        PoolStopReport::KilledAtDrainDeadline {
            killed: killed.clone()
        }
    );
    assert_eq!(
        PoolStopReport::of(SlotsEnded::Aborted, killed.clone()),
        PoolStopReport::AbortedAfterDrain { killed }
    );
}
