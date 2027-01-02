//! A seat of a shared child that panics outside the body of its occupant ends
//! the child. The occupant would have no end, and its seat would never be free:
//! the worker would wait for the last bound of the occupant, and then kill the
//! child with every neighbour.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::body_scope::{BodyOutcome, BodyRun, BodyRunKey, BodyScope, BodySpans};
use super::cancel_tests::{
    async_task, async_work, begun_attempt, blocking_task, context_with, dispatch, returns_one,
    shared_run_frame, thread_work, LONG_TIMEOUT_MICROS,
};
use super::seats::{
    seat_threads_for_test, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
};
use super::stuck_hold_tests::{begun_wake_up, until_reported, wake_up_context, wake_up_frame};
use crate::worker::executor::protocol::{BodyInProcess, ChildFrame, ParentFrame, RunLease, RunRef};
use perennial_core_durable::host::running_body::wake_up_host::BodyHosting;
use perennial_core_durable::host::{AppCode, AppCodeParts, WorkflowCode};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};
use perennial_core_store::test_support::LogCapture;

/// The seats of the child of a test.
const SEATS: usize = 2;
/// The parent frames that wait for its serve loop.
const FRAME_BOUND: usize = 4;
/// The longest wait for the end of a child that ends itself: far less than the
/// time limit of the occupant.
const END_WAIT: Duration = Duration::from_secs(10);
/// The panic of [`PanicsAtClose`].
const CLOSE_PANIC: &str = "the client cannot close its span";

/// A body that returns at once.
struct ReturnsAtOnce;

impl AsyncTaskFn for ReturnsAtOnce {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async { returns_one() })
    }
}

impl BlockingTaskFn for ReturnsAtOnce {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        returns_one()
    }
}

/// The spans of a client that panics when a body ended: the seat calls it, outside
/// the body.
struct PanicsAtClose;

impl BodySpans for PanicsAtClose {
    fn open(&self, _run: &BodyRun<'_>) -> tracing::Span {
        tracing::Span::none()
    }

    fn close(&self, _run: BodyRunKey, _span: &tracing::Span, _end: &BodyOutcome<'_>) {
        panic!("{CLOSE_PANIC}");
    }
}

/// The kind of the seats of a child.
#[derive(Debug, Clone, Copy)]
enum Seats {
    Async,
    Thread,
}

/// Serves one run whose seat panics after its body returned: the child ends
/// itself, and its last line names the task and the panic.
async fn assert_a_seat_panic_ends_the_child(seats: Seats) {
    let capture = LogCapture::new();
    let _capturing = capture.set_default();
    let (task_id, begun_at) = begun_attempt();
    let (task, work) = match seats {
        Seats::Async => (async_task(ReturnsAtOnce), async_work(LONG_TIMEOUT_MICROS)),
        Seats::Thread => (
            blocking_task(ReturnsAtOnce),
            thread_work(LONG_TIMEOUT_MICROS),
        ),
    };
    let (mut context, _child) = context_with(task);
    context.body_scope = BodyScope::Spans(Arc::new(PanicsAtClose));
    let run = RunRef {
        dispatch: dispatch(1),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(FRAME_BOUND);
    parent
        .send(ParentFrame::SharedRun {
            run: shared_run_frame(run, begun_at, work),
            run_lease: RunLease::NotEnforced,
        })
        .await
        .expect("the channel takes a frame");
    let serve = async {
        match seats {
            Seats::Async => {
                let watch = PollWatch::without_thread(Instant::now());
                serve_shared_async(context, watch, &mut frames, SEATS).await
            }
            Seats::Thread => {
                let threads = seat_threads_for_test(SEATS);
                serve_shared_thread(context, &mut frames, SEATS, threads).await
            }
        }
    };

    let end = tokio::time::timeout(END_WAIT, serve)
        .await
        .expect("a child whose seat panicked ends itself");

    assert_eq!(
        end,
        TaskServeEnd::CoreStopped(BodyInProcess::OneBegan),
        "{seats:?}"
    );
    let line = format!(
        "The seat of task {task_id} panicked outside the body of the task ({CLOSE_PANIC}); the \
         child ends itself with exit code 80"
    );
    let lines = capture.lines_starting(tracing::Level::ERROR, &line);
    assert_eq!(lines.len(), 1, "{seats:?}: {:?}", capture.events());
    drop(parent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_seat_that_panics_outside_the_body_of_its_run_ends_the_child() {
    assert_a_seat_panic_ends_the_child(Seats::Async).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_seat_that_panics_outside_the_body_of_its_run_ends_the_child() {
    assert_a_seat_panic_ends_the_child(Seats::Thread).await;
}

/// The code of an app with no workflow.
fn code_with_no_workflow() -> AppCode {
    AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows: WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// A child that was started after a deploy can miss the version of a wake-up that
/// its worker claimed before it. It says so and serves on: the worker gives the
/// wake-up back, and nobody is blamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_without_the_code_of_a_wake_up_reports_it_and_serves_on() {
    let (harness, begun) = Box::pin(begun_wake_up()).await;
    let (context, mut child) =
        wake_up_context(&harness, code_with_no_workflow(), BodyHosting::RuntimeTasks);
    let (parent, mut frames) = mpsc::channel(FRAME_BOUND);
    let watch = PollWatch::without_thread(Instant::now());
    let serve = Box::pin(serve_shared_async(context, watch, &mut frames, SEATS));
    let frame = ParentFrame::SharedRunWakeUp {
        dispatch: dispatch(1),
        wake_up: wake_up_frame(&begun),
        run_lease: RunLease::NotEnforced,
    };
    let script = async move {
        parent.send(frame).await.expect("the serve loop reads");
        until_reported(&mut child, |frame| {
            matches!(frame, ChildFrame::WakeUpCodeMissing(missing)
                if missing.dispatch == Some(dispatch(1)))
        })
        .await;
        assert!(!parent.is_closed(), "the child serves on");
    };

    let (end, ()) = tokio::time::timeout(END_WAIT, async { tokio::join!(serve, script) })
        .await
        .expect("the child reports the missing code and ends when its parent is gone");

    assert_eq!(end, TaskServeEnd::ParentGone);
    harness.teardown().await;
}
