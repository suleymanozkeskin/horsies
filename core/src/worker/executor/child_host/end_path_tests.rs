//! The end path of a body's result in a shared async child of a Rust
//! worker: the poll in which the result is encoded is not a held poll, and
//! no runtime worker waits for the encode or for the envelope of the
//! result.
//!
//! The poll watch reads the polls of a run with a limit. The tests give it
//! a short limit ([`PollWatch::blocked_reports_after`]) and a body that
//! holds its thread for longer than that limit.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use uuid::Uuid;

use super::cancel_tests::{
    async_task, async_work, context_with, dispatch, returns_one, shared_run_frame, LONG_TIMEOUT_MS,
};
use super::run_work::{in_end_path, RunCancelSignal, RunScope, END_PATH_ENTRIES};
use super::seats::{serve_shared_async, PollWatch, TaskServeEnd};
use super::start_tests::{remove_task, seed_claimed};
use crate::core::task::fencing::TaskAttempt;
use crate::core::task::fn_trait::{AsyncTaskFn, RawTaskResult};
use crate::events::{AttemptNumber, MaxRetries};
use crate::test_support::migrated_pool;
use crate::worker::executor::protocol::{
    ChildFrame, LoopCulprit, ParentFrame, RunEnd, RunRef, SeatEnd,
};

/// The limit of the poll watch in these tests, and how long a body holds
/// its thread: a hold of three limits.
const TEST_BLOCK_LIMIT: Duration = Duration::from_millis(100);
const HOLD: Duration = Duration::from_millis(300);

fn test_run() -> RunRef {
    RunRef {
        dispatch: dispatch(7),
        task_id: Uuid::from_u128(7),
    }
}

fn test_attempt(run: RunRef) -> TaskAttempt {
    TaskAttempt::new(run.task_id, AttemptNumber::SMALLEST, MaxRetries::SMALLEST)
}

/// The run of one body in a poll watch: the watch, and the scope that times
/// the body under the run.
fn timed_run() -> (PollWatch, RunRef, RunScope) {
    let watch = PollWatch::without_thread(Instant::now());
    let run = test_run();
    let scope = RunScope::timed(
        watch.register(run),
        test_attempt(run),
        RunCancelSignal::new(),
    );
    (watch, run, scope)
}

/// A body whose result is encoded for longer than the limit of the watch
/// gives no `loop_blocked` report, during the encode or after it returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_poll_of_a_body_in_its_end_path_is_not_reported_as_blocked() {
    let (watch, _run, scope) = timed_run();
    let sampler = watch.clone();
    let body = scope.spawn_body("app.tasks.encode", async move {
        in_end_path(|| {
            std::thread::sleep(HOLD);
            sampler.blocked_reports_after(TEST_BLOCK_LIMIT).len()
        })
    });
    let reports_during_end_path = body.await.expect("the body ends");
    assert_eq!(reports_during_end_path, 0);
    assert!(watch.blocked_reports_after(TEST_BLOCK_LIMIT).is_empty());
}

/// A body that holds its thread in its own code, outside the end path, is
/// reported with its run, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_that_blocks_in_its_own_code_is_reported_with_its_run() {
    let (watch, run, scope) = timed_run();
    let sampler = watch.clone();
    let body = scope.spawn_body("app.tasks.spin", async move {
        std::thread::sleep(HOLD);
        sampler.blocked_reports_after(TEST_BLOCK_LIMIT)
    });
    let reports = body.await.expect("the body ends");
    assert_eq!(reports.len(), 1);
    match &reports[0] {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.culprit, LoopCulprit::Run(run));
            assert_eq!(blocked.location.as_str(), "app.tasks.spin");
        }
        other => panic!("expected a loop report, got {other:?}"),
    }
}

/// The rest of the poll after the end path is timed again: a body that
/// holds its thread after its end path is reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_poll_is_timed_again_after_the_end_path() {
    let (watch, run, scope) = timed_run();
    let sampler = watch.clone();
    let body = scope.spawn_body("app.tasks.spin_after", async move {
        in_end_path(|| std::thread::sleep(HOLD));
        std::thread::sleep(HOLD);
        sampler.blocked_reports_after(TEST_BLOCK_LIMIT)
    });
    let reports = body.await.expect("the body ends");
    assert_eq!(reports.len(), 1);
    match &reports[0] {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.culprit, LoopCulprit::Run(run));
            assert!(
                blocked.blocked_ms < 2 * u64::try_from(HOLD.as_millis()).unwrap(),
                "the time before the end path is not counted: {} ms",
                blocked.blocked_ms
            );
        }
        other => panic!("expected a loop report, got {other:?}"),
    }
}

/// On a runtime with one worker thread, a timer of another task fires on
/// time while a body is in its end path: the end path leaves the worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_timer_of_another_task_fires_on_time_while_a_body_is_in_its_end_path() {
    const END_PATH_HOLD: Duration = Duration::from_secs(1);
    const TIMER: Duration = Duration::from_millis(100);
    const LATEST_FIRE: Duration = Duration::from_millis(600);
    let started = Instant::now();
    let timer = tokio::spawn(async move {
        tokio::time::sleep(TIMER).await;
        started.elapsed()
    });
    let end_path = tokio::spawn(async {
        in_end_path(|| std::thread::sleep(END_PATH_HOLD));
    });
    let fired_at = timer.await.expect("the timer task ends");
    end_path.await.expect("the end path ends");
    assert!(
        fired_at < LATEST_FIRE,
        "the timer of {TIMER:?} fired after {fired_at:?}"
    );
}

/// On a current-thread runtime `block_in_place` panics, so the end path
/// runs in place and gives its value.
#[tokio::test]
async fn the_end_path_runs_in_place_on_a_current_thread_runtime() {
    assert_eq!(in_end_path(|| 41 + 1), 42);
}

/// Outside any runtime the end path runs in place.
#[test]
fn the_end_path_runs_in_place_outside_a_runtime() {
    assert_eq!(in_end_path(|| 41 + 1), 42);
}

/// The seat of a shared async run ends the result of its body in the end
/// path (`result_end` under `block_in_place`): the entry is counted once
/// for a run, and the result arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_seat_of_a_shared_async_run_ends_the_returned_result_in_the_end_path() {
    struct ReturnsOne;
    impl AsyncTaskFn for ReturnsOne {
        fn execute(
            &self,
            _args: &[u8],
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = RawTaskResult> + Send + '_>>
        {
            Box::pin(async { returns_one() })
        }
    }
    let pool = migrated_pool().await;
    let (task_id, generation) = seed_claimed(&pool, false).await;
    let (context, mut child) = context_with(&pool, async_task(ReturnsOne));
    let run = RunRef {
        dispatch: dispatch(1),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_shared_async(
        context,
        PollWatch::without_thread(Instant::now()),
        &mut frames,
        2,
    );
    let entries_before = END_PATH_ENTRIES.load(Ordering::Acquire);
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, generation, async_work(LONG_TIMEOUT_MS)),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        ended
    };
    let (end, ended) = tokio::join!(serve, script);
    let entries_after = END_PATH_ENTRIES.load(Ordering::Acquire);

    assert_eq!(end, TaskServeEnd::Stopped);
    match ended {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, run);
            assert!(matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))));
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
    assert!(
        entries_after > entries_before,
        "the seat did not end the result in the end path"
    );
    remove_task(&pool, task_id).await;
}
