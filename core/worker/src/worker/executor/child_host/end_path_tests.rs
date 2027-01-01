//! The end path of a body's result in a shared async child of a Rust
//! worker: the poll in which the result is encoded is not a held poll, and
//! no runtime worker waits for the encode or for the envelope of the
//! result.
//!
//! The poll watch reads the polls of a run with a limit. The tests give it
//! a short limit ([`PollWatch::blocked_reports_after`]) and a body that
//! holds its thread for longer than that limit.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use uuid::Uuid;

use super::cancel_tests::{
    async_task, async_work, begun_attempt, context_with, dispatch, shared_run_frame,
    LONG_TIMEOUT_MICROS,
};
use super::run::{end_work_of, result_end};
use super::run_work::test_run::{with_test_run_scope, TestRunFacts};
use super::run_work::{
    entry_counts, in_end_path, EndPathWork, RunCancelSignal, RunScope, Watched,
    SHORT_END_PATH_BYTES,
};
use super::seats::{serve_shared_async, PollWatch, TaskServeEnd};
use crate::worker::executor::protocol::{
    ChildFrame, LoopCulprit, ParentFrame, RunEnd, RunRef, SeatEnd,
};
use perennial_core_model::core::task::error::{OperationalCode, TaskError};
use perennial_core_model::core::task::fencing::{AttemptPlace, ClaimedPlace, TaskAttempt};
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, RawTaskResult};
use perennial_core_model::core::task::ResultBlocks;
use perennial_core_model::events::{AttemptNumber, MaxRetries};

/// The limit of the poll watch in these tests, and how long a body holds
/// its thread: a hold of three limits.
const TEST_BLOCK_LIMIT: Duration = Duration::from_millis(100);
const HOLD: Duration = Duration::from_millis(300);
/// The end path before the held poll in the re-timing test. The reported
/// block is about `HOLD` when the end path is not counted and at least
/// this value when it is, so the assert has a margin of `HOLD` on each side
/// against a late wake-up.
const LONG_END_PATH: Duration = Duration::from_millis(900);

fn test_run() -> RunRef {
    RunRef {
        dispatch: dispatch(7),
        task_id: Uuid::from_u128(7),
    }
}

/// The attempt of `run` as a child makes it from a frame of its worker.
fn claimed_attempt(run: RunRef) -> TaskAttempt {
    TaskAttempt::new(
        run.task_id,
        run.task_id,
        AttemptNumber::SMALLEST,
        MaxRetries::SMALLEST,
    )
    .placed(AttemptPlace::Claimed(ClaimedPlace {
        worker_id: 1,
        retention_class_id: 1,
        origin_code: 1,
    }))
}

/// The run of one body in a poll watch: the watch, and the scope that times
/// the body under the run.
fn timed_run() -> (PollWatch, RunRef, RunScope) {
    let watch = PollWatch::without_thread(Instant::now());
    let run = test_run();
    let scope = RunScope::timed(
        watch.register(run),
        claimed_attempt(run),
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
        in_end_path(EndPathWork::MayBeLong, || {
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
        in_end_path(EndPathWork::MayBeLong, || std::thread::sleep(LONG_END_PATH));
        std::thread::sleep(HOLD);
        sampler.blocked_reports_after(TEST_BLOCK_LIMIT)
    });
    let reports = body.await.expect("the body ends");
    assert_eq!(reports.len(), 1);
    match &reports[0] {
        ChildFrame::LoopBlocked(blocked) => {
            assert_eq!(blocked.culprit, LoopCulprit::Run(run));
            assert!(
                blocked.blocked_micros < u64::try_from(LONG_END_PATH.as_micros()).unwrap(),
                "the time of the end path is not counted: {} microseconds",
                blocked.blocked_micros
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
        in_end_path(EndPathWork::MayBeLong, || std::thread::sleep(END_PATH_HOLD));
    });
    let fired_at = timer.await.expect("the timer task ends");
    end_path.await.expect("the end path ends");
    assert!(
        fired_at < LATEST_FIRE,
        "the timer of {TIMER:?} fired after {fired_at:?}"
    );
}

/// On a runtime with one worker thread, the 200 ms timer of another run
/// fires while the end of a 64 MiB result runs: `result_end` under
/// `in_end_path` leaves the worker. The end repeats until the timer fired, up
/// to a bound; a worker that the end holds lets the end repeat to its bound
/// with the timer unfired.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn the_timer_of_another_run_fires_during_the_end_of_a_64_mib_result() {
    const OTHER_RUN_DEADLINE: Duration = Duration::from_millis(200);
    const RESULT_TEXT_BYTES: usize = 64 << 20;
    const MOST_ENDS: u32 = 50;
    let fired = Arc::new(AtomicBool::new(false));
    let deadline = {
        let fired = Arc::clone(&fired);
        tokio::spawn(async move {
            tokio::time::sleep(OTHER_RUN_DEADLINE).await;
            fired.store(true, Ordering::Release);
        })
    };
    let mut result_json = Vec::with_capacity(RESULT_TEXT_BYTES + 2);
    result_json.push(b'"');
    result_json.resize(RESULT_TEXT_BYTES + 1, b'a');
    result_json.push(b'"');
    let end_fired = Arc::clone(&fired);
    let end = tokio::spawn(async move {
        in_end_path(EndPathWork::MayBeLong, || {
            let mut ends = 0_u32;
            while ends < MOST_ENDS && !end_fired.load(Ordering::Acquire) {
                let end = result_end(
                    "app.tasks.work",
                    RawTaskResult::Ok(ResultBlocks::from_vec(result_json.clone())),
                );
                assert!(matches!(end, RunEnd::Result(_)), "{end:?}");
                ends += 1;
            }
            end_fired.load(Ordering::Acquire)
        })
    });
    let fired_during_the_end = end.await.expect("the end path ends");
    deadline.await.expect("the timer task ends");
    assert!(
        fired_during_the_end,
        "the timer of {OTHER_RUN_DEADLINE:?} did not fire while the end ran {MOST_ENDS} times"
    );
}

/// On a current-thread runtime `block_in_place` panics, so the end path
/// runs in place and gives its value.
#[tokio::test]
async fn the_end_path_runs_in_place_on_a_current_thread_runtime() {
    assert_eq!(in_end_path(EndPathWork::MayBeLong, || 41 + 1), 42);
}

/// The end path of a test run runs in place, also on a multi-thread
/// runtime: the test may poll the body in a `LocalSet`, where
/// `block_in_place` panics.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_end_path_of_a_test_run_runs_in_place_in_a_local_set() {
    let facts = TestRunFacts::new(
        test_run().task_id,
        AttemptNumber::SMALLEST,
        MaxRetries::SMALLEST,
    );
    let body = with_test_run_scope(facts, async {
        in_end_path(EndPathWork::MayBeLong, || 41 + 1)
    });
    let value = tokio::task::LocalSet::new().run_until(body).await;
    assert_eq!(value, 42);
    assert_eq!(
        entry_counts::on(tokio::runtime::Handle::current().id()),
        0,
        "the end path of a test run left the runtime worker"
    );
}

/// Outside any runtime the end path runs in place.
#[test]
fn the_end_path_runs_in_place_outside_a_runtime() {
    assert_eq!(in_end_path(EndPathWork::MayBeLong, || 41 + 1), 42);
}

/// A task that returns `text` as its output.
struct ReturnsText {
    text: Vec<u8>,
}

impl AsyncTaskFn for ReturnsText {
    fn execute(
        &self,
        _args: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async { RawTaskResult::Ok(ResultBlocks::from_vec(self.text.clone())) })
    }
}

/// Runs one attempt of a task that returns `text` on a shared async seat, up to the result that the
/// seat reports. Gives how many threads of the runtime the seat handed over for it.
async fn threads_handed_over_for(text: Vec<u8>) -> u64 {
    let (task_id, begun_at) = begun_attempt();
    let (context, mut child) = context_with(async_task(ReturnsText { text }));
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
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, async_work(LONG_TIMEOUT_MICROS)),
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

    assert_eq!(end, TaskServeEnd::Stopped);
    match ended {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, run);
            assert!(matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))));
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
    entry_counts::on(tokio::runtime::Handle::current().id())
}

/// The JSON text of a string whose text is `bytes` long, with its quotes.
fn string_text_of(bytes: usize) -> Vec<u8> {
    let mut text = vec![b'a'; bytes];
    text[0] = b'"';
    text[bytes - 1] = b'"';
    text
}

/// The seat of a shared async run ends a short result on its own thread: no thread of the runtime
/// is handed over for it, up to the bound of a short end path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_seat_ends_a_short_result_on_its_own_thread() {
    assert_eq!(threads_handed_over_for(b"1".to_vec()).await, 0);
    assert_eq!(
        threads_handed_over_for(string_text_of(SHORT_END_PATH_BYTES)).await,
        0
    );
}

/// The seat of a shared async run ends a result above the bound of a short end path under
/// `block_in_place`, one time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_seat_hands_its_thread_over_for_a_long_result() {
    assert_eq!(
        threads_handed_over_for(string_text_of(SHORT_END_PATH_BYTES + 1)).await,
        1
    );
}

/// The kind of the end of each result. A text that its writer has judged is not read again, so its
/// end is short for each length.
#[test]
fn the_end_of_a_result_is_short_when_it_reads_few_bytes() {
    let above = SHORT_END_PATH_BYTES + 1;
    let judged = perennial_core_model::core::codec::JsonText::parse(
        std::str::from_utf8(&string_text_of(above)).expect("ASCII"),
    )
    .expect("a JSON string");
    let error_with_data = |data| TaskError {
        data: Some(data),
        ..TaskError::built_in(OperationalCode::UnhandledException, "a cause")
    };
    let unread = |text| RawTaskResult::Ok(ResultBlocks::from_vec(text));

    for (result, expected) in [
        (unread(string_text_of(above - 1)), EndPathWork::Short),
        (unread(string_text_of(above)), EndPathWork::MayBeLong),
        (
            RawTaskResult::Ok(ResultBlocks::of_text(judged.clone())),
            EndPathWork::Short,
        ),
        (
            RawTaskResult::Err(TaskError::built_in(
                OperationalCode::UnhandledException,
                "a cause",
            )),
            EndPathWork::Short,
        ),
        (
            RawTaskResult::Err(error_with_data(judged)),
            EndPathWork::MayBeLong,
        ),
        (RawTaskResult::StopRequested, EndPathWork::Short),
    ] {
        assert_eq!(end_work_of(&result), expected, "{result:?}");
    }
}

/// An end path inside an end path does not time the poll again at the end
/// of the inner one: the poll is still out of sight while the outer end
/// path runs on, longer than the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_end_path_does_not_time_the_poll_while_the_outer_one_runs() {
    let (watch, _run, scope) = timed_run();
    let sampler = watch.clone();
    let body = scope.spawn_body("app.tasks.nested_end_path", async move {
        in_end_path(EndPathWork::MayBeLong, || {
            in_end_path(EndPathWork::MayBeLong, || ());
            std::thread::sleep(HOLD);
            sampler.blocked_reports_after(TEST_BLOCK_LIMIT).len()
        })
    });
    let reports_in_outer_end_path = body.await.expect("the body ends");
    assert_eq!(reports_in_outer_end_path, 0);
    assert!(watch.blocked_reports_after(TEST_BLOCK_LIMIT).is_empty());
}

/// A body that panics in its end path leaves no poll marked as in
/// progress: the poll start reads "no poll in progress" after the unwind.
#[test]
fn a_body_that_panics_in_its_end_path_leaves_no_poll_in_progress() {
    let epoch = std::time::Instant::now();
    let started = Arc::new(AtomicU64::new(0));
    let mut watched = Box::pin(Watched::new(
        async { in_end_path(EndPathWork::MayBeLong, || panic!("the end path panics")) },
        Arc::clone(&started),
        epoch,
    ));
    let mut context = Context::from_waker(Waker::noop());
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _polled: Poll<()> = watched.as_mut().poll(&mut context);
    }));
    assert!(unwound.is_err(), "the end path did not panic");
    assert_eq!(started.load(Ordering::Acquire), 0);
}
