//! A run that reaches a shared seat which does not run its body: a blocking body
//! on an async seat, and an async body on a thread seat. The child fails the one
//! attempt with `WORKER_RESOLUTION_ERROR`, runs no body, and serves on.

use std::future::Future;
use std::pin::Pin;
use std::time::Instant;

use tokio::sync::mpsc;

use super::cancel_tests::{
    async_task, async_work, begun_attempt, blocking_task, context_with, dispatch, shared_run_frame,
    thread_work, ChildFrames, LONG_TIMEOUT_MICROS,
};
use super::run::HostContext;
use super::seats::{
    seat_threads_for_test, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
};
use crate::worker::executor::protocol::{
    ChildFrame, ParentFrame, RunEnd, RunLease, RunRef, SeatEnd, SharedWork,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};

/// The seats of the child of these tests.
const SEATS: usize = 2;

/// A body that no seat of these tests may run.
struct NeverRuns;

impl AsyncTaskFn for NeverRuns {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        panic!("a thread seat ran an async body");
    }
}

impl BlockingTaskFn for NeverRuns {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        panic!("an async seat ran a blocking body");
    }
}

/// The frame that ends one run of `work` on a shared seat of the child of
/// `context_and_child`, which serves on until its stop.
async fn end_frame_of(
    context_and_child: (HostContext, ChildFrames),
    work: SharedWork,
) -> ChildFrame {
    let (context, mut child) = context_and_child;
    let (task_id, begun_at) = begun_attempt();
    let run = RunRef {
        dispatch: dispatch(3),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(4);
    let serve = async {
        match &work {
            SharedWork::ThreadTask { .. } => {
                serve_shared_thread(context, &mut frames, SEATS, seat_threads_for_test(SEATS)).await
            }
            SharedWork::AsyncTask { .. } | SharedWork::Refusal(_) => {
                let watch = PollWatch::without_thread(Instant::now());
                serve_shared_async(context, watch, &mut frames, SEATS).await
            }
        }
    };
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work.clone()),
                run_lease: RunLease::NotEnforced,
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
    frame
}

/// Asserts that `frame` ends the attempt of its run with the resolution error
/// that names `seat`, and that the child serves on.
fn assert_ends_the_attempt(frame: ChildFrame, seat: &str) {
    let ChildFrame::SharedResult(result) = frame else {
        panic!("expected the end of the run, got {frame:?}");
    };
    assert_eq!(result.child, ChildAfterFrame::ServesOn);
    match result.end {
        SeatEnd::Finished(RunEnd::Result(envelope)) => {
            let text = envelope.to_envelope_text();
            assert!(text.contains("WORKER_RESOLUTION_ERROR"), "{text}");
            assert!(text.contains(seat), "{text}");
        }
        other => panic!("expected the end of one attempt, got {other:?}"),
    }
}

/// A blocking body on a shared async seat.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_body_on_an_async_seat_fails_its_attempt_and_the_child_serves_on() {
    let child = context_with(blocking_task(NeverRuns));
    let frame = end_frame_of(child, async_work(LONG_TIMEOUT_MICROS)).await;
    assert_ends_the_attempt(frame, "shared async seat");
}

/// An async body on a shared thread seat.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_body_on_a_thread_seat_fails_its_attempt_and_the_child_serves_on() {
    let child = context_with(async_task(NeverRuns));
    let frame = end_frame_of(child, thread_work(LONG_TIMEOUT_MICROS)).await;
    assert_ends_the_attempt(frame, "shared thread seat");
}
