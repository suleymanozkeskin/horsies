//! Work that does not stop counts for the run lease of its child until the
//! process ends: the work that an isolated run left, the work that a cancelled
//! isolated run left, and the body of a wake-up that holds its thread past its
//! time limit and its cancel grace, in an isolated child and on a seat of a
//! shared child. The worker kills such a child; a worker that is stopped cannot,
//! and then the lease is the only end of the body.
//!
//! Each test ends the serve loop by the end of its parent frames and then reads
//! the count that the lease watch reads.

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
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::mpsc;
use uuid::Uuid;

use super::cancel_tests::{
    async_task, begun_attempt, context_with, dispatch, returns_one, run_frame_with_grace,
    ChildFrames,
};
use super::host::child_broker_config;
use super::run::HostContext;
use super::run_work::{current_run, run_cancel_signal, HostWork};
use super::seats::{seat_threads_for_test, serve_isolated, serve_shared_thread, TaskServeEnd};
use super::wake_up_seat::{open_wake_up_database, StepConnections};
use crate::worker::executor::protocol::{
    CancelRunCause, CancelTarget, CancelledLoop, ChildConnection, ChildFrame, ChildPool,
    NoticeForwarding, ParentFrame, PoolMaxSize, PoolMinSize, RunLease, WakeUpFrame,
};
use perennial_core_db::db::{Growth, KeptOpen};
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_durable::host::running_body::wake_up_host::BodyHosting;
use perennial_core_durable::host::{
    AppCode, AppCodeParts, DurableBodyFuture, DurableContextHandle, WorkflowCode, WorkflowCodeKey,
};
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::{WorkflowForm, TEST_DURABLE_SEGMENT_STEPS};
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, RawTaskResult};
use perennial_core_model::core::task::retry::MIN_CANCEL_GRACE_MICROS;
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::events::RunTrace;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_operations::client_calls::attempt::AttemptAppFacts;
use perennial_core_operations::operations::wire::operation::BuildFacts;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The parent frames that wait for a serve loop.
const FRAME_BOUND: usize = 16;
/// The most child frames that a test reads before the report it waits for.
const MAX_CHILD_FRAMES: usize = 8;
/// The seats of the shared child of a test.
const SEATS: usize = 2;
/// The durable function whose body holds its thread.
const FLOW: &str = "dur.holds_its_thread";
/// The time limit of its wake-up: longer than its time slice, which is the
/// smallest one of a worker, by half a second.
const TIME_LIMIT_MICROS: u64 = 1_500_000;
const TIME_SLICE_MICROS: u64 = 1_000_000;
/// The crash limit of its wake-up; nothing of these tests reads it.
const CRASH_LIMIT: i16 = 3;

/// When the body of [`LeavesWork`] returns.
#[derive(Debug, Clone, Copy)]
enum Returns {
    AtOnce,
    AtTheCancel,
}

/// An async body that gives its test a piece of host-held work, which only the
/// test ends, and returns while the work is alive.
struct LeavesWork {
    returns: Returns,
    left: mpsc::UnboundedSender<HostWork>,
}

impl AsyncTaskFn for LeavesWork {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let work = current_run()
                .expect("an async body takes the handle of its run")
                .register_host_work("host.thread")
                .expect("an open run takes host-held work");
            self.left
                .send(work)
                .expect("the test reads the work of the body");
            match self.returns {
                Returns::AtOnce => {}
                Returns::AtTheCancel => {
                    run_cancel_signal()
                        .expect("a body reads the signal of its run")
                        .cancelled()
                        .await;
                }
            }
            returns_one()
        })
    }
}

/// Reads frames of `child` until `is_report` takes one.
pub(super) async fn until_reported(child: &mut ChildFrames, is_report: fn(&ChildFrame) -> bool) {
    for _ in 0..MAX_CHILD_FRAMES {
        let frame = child.next().await;
        if is_report(&frame) {
            return;
        }
    }
    panic!("the child sent {MAX_CHILD_FRAMES} frames and not the report of the test");
}

/// The run frame of the isolated run `task_id`, with the smallest grace for the
/// work that its body leaves.
fn isolated_run(task_id: Uuid, begun_at: chrono::DateTime<chrono::Utc>) -> ParentFrame {
    ParentFrame::Run {
        run: run_frame_with_grace(task_id, begun_at, MIN_CANCEL_GRACE_MICROS),
        run_lease: RunLease::NotEnforced,
    }
}

/// Runs a body that leaves work and returns as `returns` says, waits for the
/// report that `is_report` takes, and gives the runs that the child holds once
/// its serve loop went on after the run.
async fn held_after_an_isolated_run(returns: Returns, is_report: fn(&ChildFrame) -> bool) -> usize {
    let (task_id, begun_at) = begun_attempt();
    let (left, mut works) = mpsc::unbounded_channel();
    let (context, mut child) = context_with(async_task(LeavesWork { returns, left }));
    let held = context.held_runs.clone();
    let (parent, mut frames) = mpsc::channel(FRAME_BOUND);
    let serve = Box::pin(serve_isolated(context, &mut frames));
    let script = async move {
        parent
            .send(isolated_run(task_id, begun_at))
            .await
            .expect("the serve loop reads");
        let work = works.recv().await.expect("the body gives its work");
        match returns {
            Returns::AtOnce => {}
            Returns::AtTheCancel => parent
                .send(ParentFrame::CancelRun {
                    target: CancelTarget::Isolated { task_id },
                    cause: CancelRunCause::Operator,
                })
                .await
                .expect("the serve loop reads"),
        }
        until_reported(&mut child, is_report).await;
        work
    };
    let (end, work) = tokio::join!(serve, script);
    assert_eq!(end, TaskServeEnd::ParentGone);
    let held_after = held.count();
    work.end();
    held_after
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_whose_left_work_does_not_stop_is_held_until_the_process_ends() {
    let held = held_after_an_isolated_run(Returns::AtOnce, |frame| {
        matches!(frame, ChildFrame::LeftWorkStuck(_))
    })
    .await;
    assert_eq!(held, 1, "the work of the run is alive");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_isolated_run_whose_work_does_not_stop_is_held_until_the_process_ends() {
    let held = held_after_an_isolated_run(Returns::AtTheCancel, |frame| {
        matches!(
            frame,
            ChildFrame::RunCancelled(cancelled)
                if matches!(cancelled.task_loop, CancelledLoop::WorkLeft(_))
        )
    })
    .await;
    assert_eq!(held, 1, "the work of the run is alive");
}

/// Keeps the thread of the body of [`FLOW`] held until it drops.
struct Release {
    _held: std::sync::mpsc::Sender<()>,
}

/// The child that runs the wake-up of a test.
#[derive(Debug, Clone, Copy)]
enum WakeUpChild {
    Isolated,
    SharedThread,
}

/// The code of [`FLOW`] for a child of `kind`: its body holds its thread, with
/// no way to stop it from outside, until the returned value drops.
fn code_that_holds_its_thread(kind: WakeUpChild) -> (AppCode, Release) {
    let (sender, receiver) = std::sync::mpsc::channel::<()>();
    let receiver = Arc::new(Mutex::new(receiver));
    let body = move |_context: DurableContextHandle| -> DurableBodyFuture {
        let receiver = Arc::clone(&receiver);
        Box::pin(async move {
            let hold = || {
                receiver
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .recv()
            };
            let _sender_gone = match kind {
                // The body is a task of the runtime: the timers of the host run
                // on, on another thread.
                WakeUpChild::Isolated => tokio::task::block_in_place(hold),
                WakeUpChild::SharedThread => hold(),
            };
            Ok(DurableBodyResult::Completed(b"{}".to_vec()))
        })
    };
    let mut workflows = WorkflowCode::new();
    let key = WorkflowCodeKey {
        name: RegisteredName::new(FLOW.to_owned()).expect("a short name"),
        version: WorkflowVersionNumber::new(1).expect("1 is a version"),
    };
    workflows
        .register_durable(key, Arc::new(body))
        .expect("the durable function registers");
    let code = AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps: BTreeMap::new(),
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    });
    (code, Release { _held: sender })
}

/// A database with one begun wake-up of [`FLOW`].
pub(super) async fn begun_wake_up() -> (GraphTestHarness, BegunWakeUp) {
    let flow = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(FLOW)
    };
    let harness = GraphTestHarness::new(HarnessConfig::default().with_workflow(flow)).await;
    let _run = harness.start_graph(FLOW, 1, b"{}").await;
    let begun = harness.begin_next_wake_up_of(FLOW).await;
    (harness, begun)
}

/// The frame that sends `begun` to a child, with the short times of these
/// tests.
pub(super) fn wake_up_frame(begun: &BegunWakeUp) -> WakeUpFrame {
    WakeUpFrame {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        workflow_version_id: begun.workflow_version_id,
        pending_version_id: begun.pending_version_id,
        workflow_name: FLOW.to_owned(),
        workflow_version: 1,
        form: begun.form,
        max_steps_per_segment: Some(TEST_DURABLE_SEGMENT_STEPS),
        run_state: begun.run_state,
        wake_up_placement: begun.wake_up_placement,
        wake_up_crash_count: begun.wake_up_crash_count,
        wake_up_suspect_count: begun.wake_up_suspect_count,
        deadline: begun.deadline,
        end_window_ends_at: begun.end_window_ends_at,
        had_older_running_defect: begun.had_older_running_defect,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        began_at: begun.began_at,
        wake_up_time_limit_micros: TIME_LIMIT_MICROS,
        wake_up_time_slice_micros: TIME_SLICE_MICROS,
        wake_up_linger_micros: 0,
        cancel_grace_micros: MIN_CANCEL_GRACE_MICROS,
        wake_up_crash_limit: CRASH_LIMIT,
        trace: RunTrace::NoCarrier,
        run_trace_id: begun.run_trace_id,
        run_span_id: begun.run_span_id,
        wake_up_span_id: begun.wake_up_span_id,
    }
}

/// The context of a child that runs `code` on the database of `harness`, with
/// its wake-up bodies in `body_hosting`, and the frames that it writes.
pub(super) fn wake_up_context(
    harness: &GraphTestHarness,
    code: AppCode,
    body_hosting: BodyHosting,
) -> (HostContext, ChildFrames) {
    let pool = ChildPool {
        min_size: PoolMinSize::new(0).expect("a pool that keeps nothing open"),
        max_size: PoolMaxSize::new(2).expect("a pool of two connections"),
        check: false,
    };
    let config = child_broker_config(harness.db.url(), &ChildConnection::default(), pool);
    let wake_ups = open_wake_up_database(
        &config,
        KeptOpen::NoConnections,
        Growth::AtOnce,
        false,
        NoticeForwarding::NotForwarded,
        StepConnections::NoneOfTheirOwn,
        AttemptAppFacts::of_worker(BuildFacts::of_test()),
    )
    .expect("the settings of the child pool are good");
    let (left, _no_task_runs) = mpsc::unbounded_channel();
    let (context, child) = context_with(async_task(LeavesWork {
        returns: Returns::AtOnce,
        left,
    }));
    let context = HostContext {
        code: Arc::new(code),
        wake_ups,
        body_hosting,
        ..context
    };
    (context, child)
}

/// Runs a wake-up whose body holds its thread in a child of `kind`, waits for
/// `wake_up_stuck`, and gives the runs that the child holds once its serve loop
/// went on after it.
async fn held_after_a_stuck_wake_up(kind: WakeUpChild) -> usize {
    let (harness, begun) = Box::pin(begun_wake_up()).await;
    let (code, release) = code_that_holds_its_thread(kind);
    let threads = seat_threads_for_test(SEATS);
    let body_hosting = match kind {
        WakeUpChild::Isolated => BodyHosting::RuntimeTasks,
        WakeUpChild::SharedThread => BodyHosting::SeatThreads(threads.clone()),
    };
    let (context, mut child) = wake_up_context(&harness, code, body_hosting);
    let held = context.held_runs.clone();
    let wake_up = wake_up_frame(&begun);
    let run_lease = RunLease::NotEnforced;
    let (parent, mut frames) = mpsc::channel(FRAME_BOUND);
    let frame = match kind {
        WakeUpChild::Isolated => ParentFrame::RunWakeUp { wake_up, run_lease },
        WakeUpChild::SharedThread => ParentFrame::SharedRunWakeUp {
            dispatch: dispatch(1),
            wake_up,
            run_lease,
        },
    };
    let serve = async {
        match kind {
            WakeUpChild::Isolated => Box::pin(serve_isolated(context, &mut frames)).await,
            WakeUpChild::SharedThread => {
                Box::pin(serve_shared_thread(context, &mut frames, SEATS, threads)).await
            }
        }
    };
    let script = async move {
        parent.send(frame).await.expect("the serve loop reads");
        until_reported(&mut child, |frame| {
            matches!(frame, ChildFrame::WakeUpStuck(_))
        })
        .await;
    };
    let (end, ()) = tokio::join!(serve, script);
    assert_eq!(end, TaskServeEnd::ParentGone, "{kind:?}");
    let held_after = held.count();
    harness.teardown().await;
    drop(release);
    held_after
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stuck_wake_up_of_an_isolated_child_is_held_until_the_process_ends() {
    let held = held_after_a_stuck_wake_up(WakeUpChild::Isolated).await;
    assert_eq!(held, 1, "the body of the wake-up still runs");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stuck_wake_up_on_a_shared_seat_is_held_until_the_process_ends() {
    let held = held_after_a_stuck_wake_up(WakeUpChild::SharedThread).await;
    assert_eq!(held, 1, "the body of the wake-up still runs");
}
