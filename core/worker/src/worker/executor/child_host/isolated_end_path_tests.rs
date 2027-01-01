//! The end path of an isolated run in a Rust child on the test database:
//! the latch tells the parent before the encode starts (`isolated_end_path`
//! with the count 0), the progress of the end path follows as counts that
//! grow, an operator cancel stops the end path, the stop of a timeout does
//! not, and a latch that lost to a stop sends no frame.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::sync::mpsc;

use super::cancel_tests::{
    async_task, begun_attempt, blocking_task, context_with, returns_one, run_frame,
    until_the_frames_are_handled, ChildFrames,
};
use super::run_work::{end_path_step, enter_end_path, run_cancel_signal, CancelCause};
use super::seats::{serve_isolated, TaskServeEnd};
use crate::worker::executor::protocol::{
    CancelRunCause, CancelTarget, CancelledBody, ChildFrame, IsolatedEndPathFrame, ParentFrame,
    RunEnd, RunLease,
};
use perennial_core_durable::host::running_body::end_path::{EndPathEntry, EndPathStep};
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};

/// How long a body holds its end path: longer than one progress interval.
const END_PATH_HOLD: Duration = Duration::from_millis(1_600);
/// The most steps of a body that waits for a stop, and the time between two.
const STOP_POLLS: u32 = 400;
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(25);
/// The work that a body adds to its end path.
const END_WORK: u64 = 10;

/// An async body that latches, adds work to its end path, holds it for
/// [`END_PATH_HOLD`], and returns.
struct WorksInItsEndPath;

impl AsyncTaskFn for WorksInItsEndPath {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let entry = enter_end_path().expect("a body of a run latches");
            assert_eq!(entry, EndPathEntry::Latched);
            let step = end_path_step(END_WORK).expect("the end path of a run takes work");
            assert_eq!(step, EndPathStep::Continue);
            tokio::time::sleep(END_PATH_HOLD).await;
            returns_one()
        })
    }
}

/// A blocking body that does what [`WorksInItsEndPath`] does.
struct BlockingWorksInItsEndPath;

impl BlockingTaskFn for BlockingWorksInItsEndPath {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        let entry = enter_end_path().expect("a body of a run latches");
        assert_eq!(entry, EndPathEntry::Latched);
        let step = end_path_step(END_WORK).expect("the end path of a run takes work");
        assert_eq!(step, EndPathStep::Continue);
        std::thread::sleep(END_PATH_HOLD);
        returns_one()
    }
}

/// What the thread that is not the body's thread asks of the run.
enum EndPathCall {
    Latch(std::sync::mpsc::SyncSender<EndPathEntry>),
    Work(std::sync::mpsc::SyncSender<EndPathStep>),
    Settle,
}

/// A blocking body in the shape of a TypeScript `SHARED_THREAD` task in an
/// isolated child: the end path is driven by another thread (the JavaScript
/// main thread), which asks the thread of the body to latch and to count
/// work, and the thread of the body answers from inside its run. The other
/// thread settles the run at the end.
struct EndPathAskedFromAnotherThread;

impl BlockingTaskFn for EndPathAskedFromAnotherThread {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        let (calls, received) = std::sync::mpsc::sync_channel(1);
        let asker = std::thread::spawn(move || {
            let (latch_reply, latched) = std::sync::mpsc::sync_channel(1);
            calls.send(EndPathCall::Latch(latch_reply)).expect("asked");
            assert_eq!(latched.recv().expect("answered"), EndPathEntry::Latched);
            let (work_reply, stepped) = std::sync::mpsc::sync_channel(1);
            calls.send(EndPathCall::Work(work_reply)).expect("asked");
            assert_eq!(stepped.recv().expect("answered"), EndPathStep::Continue);
            std::thread::sleep(END_PATH_HOLD);
            calls.send(EndPathCall::Settle).expect("asked");
        });
        loop {
            match received.recv().expect("the asker settles the run") {
                EndPathCall::Latch(reply) => reply
                    .send(enter_end_path().expect("the thread of the body is in its run"))
                    .expect("the asker reads"),
                EndPathCall::Work(reply) => reply
                    .send(end_path_step(END_WORK).expect("the thread of the body is in its run"))
                    .expect("the asker reads"),
                EndPathCall::Settle => break,
            }
        }
        asker.join().expect("the asker ends");
        returns_one()
    }
}

/// An async body that latches, then works one unit at a time until a stop
/// ends its end path, and returns.
struct WorksUntilStopped;

impl AsyncTaskFn for WorksUntilStopped {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let entry = enter_end_path().expect("a body of a run latches");
            assert_eq!(entry, EndPathEntry::Latched);
            for _ in 0..STOP_POLLS {
                match end_path_step(1).expect("the end path of a run takes work") {
                    EndPathStep::Continue => tokio::time::sleep(STOP_POLL_INTERVAL).await,
                    EndPathStep::Stopped { .. } => return returns_one(),
                }
            }
            panic!("no stop reached the end path");
        })
    }
}

/// An async body that waits for the cancel signal of its run, then asks for
/// its latch: the stop came first.
struct LatchesAfterTheStop;

impl AsyncTaskFn for LatchesAfterTheStop {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            run_cancel_signal()
                .expect("a body reads the signal of its run")
                .cancelled()
                .await;
            let entry = enter_end_path().expect("a body of a run latches");
            assert_eq!(
                entry,
                EndPathEntry::AlreadyStopped {
                    cause: CancelCause::Operator
                }
            );
            returns_one()
        })
    }
}

fn run_of(task_id: uuid::Uuid, generation: chrono::DateTime<chrono::Utc>) -> ParentFrame {
    ParentFrame::Run {
        run: run_frame(task_id, generation),
        run_lease: RunLease::NotEnforced,
    }
}

fn latch_frame(frame: ChildFrame, task_id: uuid::Uuid) -> IsolatedEndPathFrame {
    match frame {
        ChildFrame::IsolatedEndPath(end_path) => {
            assert_eq!(end_path.task_id, task_id);
            end_path
        }
        other => panic!("expected isolated_end_path, got {other:?}"),
    }
}

/// The frames of a run whose body works in its end path: the latch with the
/// count 0 first, a later frame with the count that grew, then the result.
async fn assert_latch_then_progress_then_result(
    mut child: ChildFrames,
    task_id: uuid::Uuid,
) -> ChildFrames {
    let latch = latch_frame(child.next().await, task_id);
    assert_eq!(latch.work.get(), 0);
    let progress = latch_frame(child.next().await, task_id);
    assert_eq!(progress.work.get(), END_WORK);
    match child.next().await {
        ChildFrame::Result(result) => {
            assert_eq!(result.task_id, task_id);
            assert!(matches!(result.end, RunEnd::Result(_)), "{:?}", result.end);
        }
        other => panic!("expected the result, got {other:?}"),
    }
    child
}

/// An async body that latches: the child sends the latch frame at once, a
/// progress frame once the end path has worked for an interval, and the
/// result after both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_body_that_latches_reports_its_end_path_before_its_result() {
    let (task_id, begun_at) = begun_attempt();
    let (context, child) = context_with(async_task(WorksInItsEndPath));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let _child = assert_latch_then_progress_then_result(child, task_id).await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
    };
    let (end, ()) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
}

/// A blocking body latches on its thread and reports the same frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_body_that_latches_reports_its_end_path_before_its_result() {
    let (task_id, begun_at) = begun_attempt();
    let (context, child) = context_with(blocking_task(BlockingWorksInItsEndPath));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let _child = assert_latch_then_progress_then_result(child, task_id).await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
    };
    let (end, ()) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
}

/// The latch is asked from another thread and answered on the thread of the
/// body (the way a TypeScript `SHARED_THREAD` task runs in an isolated
/// child): the frames are the same, the latch first, the result last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_latch_asked_from_another_thread_reports_its_end_path_before_its_result() {
    let (task_id, begun_at) = begun_attempt();
    let (context, child) = context_with(blocking_task(EndPathAskedFromAnotherThread));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let _child = assert_latch_then_progress_then_result(child, task_id).await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
    };
    let (end, ()) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
}

/// An operator cancel in the end path: the end path reads the stop at its
/// next step, and the run ends with `run_cancelled`, not with its result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_cancel_in_the_end_path_ends_the_run_cancelled() {
    let (task_id, begun_at) = begun_attempt();
    let (context, mut child) = context_with(async_task(WorksUntilStopped));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let latch = latch_frame(child.next().await, task_id);
        assert_eq!(latch.work.get(), 0);
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Isolated { task_id },
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let mut frame = child.next().await;
        while matches!(frame, ChildFrame::IsolatedEndPath(_)) {
            frame = child.next().await;
        }
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        frame
    };
    let (end, frame) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    match frame {
        ChildFrame::RunCancelled(cancelled) => {
            assert_eq!(cancelled.task_id, task_id);
            assert_eq!(cancelled.body, CancelledBody::Ran);
        }
        other => panic!("expected run_cancelled, got {other:?}"),
    }
}

/// The body returned before its timeout, and the stop of the timeout comes in
/// its end path: the deadline does not apply after the return, so the run ends
/// with its result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stop_of_a_timeout_in_the_end_path_keeps_the_result() {
    let (task_id, begun_at) = begun_attempt();
    let latch_read = std::sync::Arc::new(tokio::sync::Notify::new());
    let (context, mut child) = context_with(async_task(LatchesThenReturnsAnError {
        latch_read: std::sync::Arc::clone(&latch_read),
    }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let _latch = latch_frame(child.next().await, task_id);
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Isolated { task_id },
                cause: CancelRunCause::Timeout,
            })
            .await
            .expect("the serve loop reads");
        let probe = CancelTarget::Isolated {
            task_id: uuid::Uuid::new_v4(),
        };
        until_the_frames_are_handled(&parent, probe).await;
        latch_read.notify_one();
        let frame = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        frame
    };
    let (end, frame) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert!(
        matches!(&frame, ChildFrame::Result(result) if result.task_id == task_id),
        "{frame:?}"
    );
}

/// A stop that comes before the latch: the latch answers `AlreadyStopped`,
/// the child sends no `isolated_end_path`, and the first frame is
/// `run_cancelled`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_latch_that_lost_to_a_stop_sends_no_frame() {
    let (task_id, begun_at) = begun_attempt();
    let (context, mut child) = context_with(async_task(LatchesAfterTheStop));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        tokio::time::sleep(Duration::from_millis(500)).await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Isolated { task_id },
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let frame = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        frame
    };
    let (end, frame) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert!(matches!(frame, ChildFrame::RunCancelled(_)), "{frame:?}");
}

/// An async body that latches, waits until the test has read the latch frame
/// (`latch_read`), and then returns an error result. The writer of the child
/// drops a latch entry that it has not written when a later frame of the run
/// is queued, so a body that returns at once does not promise the latch
/// frame: this body holds its result until the frame is read.
struct LatchesThenReturnsAnError {
    latch_read: std::sync::Arc<tokio::sync::Notify>,
}

impl AsyncTaskFn for LatchesThenReturnsAnError {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let entry = enter_end_path().expect("a body of a run latches");
            assert_eq!(entry, EndPathEntry::Latched);
            self.latch_read.notified().await;
            RawTaskResult::Err(
                perennial_core_model::core::task::TaskError::custom(
                    "PAYMENT_REFUSED",
                    "the card was refused",
                )
                .expect("a custom error"),
            )
        })
    }
}

/// An error result latches too: the latch frame with the count 0 goes out
/// before the result frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_result_sends_the_latch_frame_before_its_result() {
    let (task_id, begun_at) = begun_attempt();
    let latch_read = std::sync::Arc::new(tokio::sync::Notify::new());
    let (context, mut child) = context_with(async_task(LatchesThenReturnsAnError {
        latch_read: std::sync::Arc::clone(&latch_read),
    }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(run_of(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let latch = latch_frame(child.next().await, task_id);
        latch_read.notify_one();
        let result = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (latch, result)
    };
    let (end, (latch, result)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(latch.work.get(), 0);
    match result {
        ChildFrame::Result(result) => assert_eq!(result.task_id, task_id),
        other => panic!("expected the result after the latch, got {other:?}"),
    }
}
