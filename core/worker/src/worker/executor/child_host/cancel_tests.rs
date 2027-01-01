//! The operator cancel of a run in a Rust child on the test database: each
//! serve loop takes `cancel_run`, gives the cancel to the body (the async
//! signal, or the cancel state on the thread of a blocking body), and
//! reports the end of the run as cancelled. The cancel statement is not run
//! here: the parent sends `cancel_run` only after it committed, and these
//! tests check the child's side alone.
//!
//! The stop of host-held work: a body registers work through the handle of
//! its run, as a host registers the promise of a body, and keeps it outside
//! its future. The cancel rounds ask that work to stop and keep it; the run
//! reports it as left or stuck, and keeps its seat until the host ends it.
//!
//! The stopped host core: each serve loop reads the host's core before the
//! body of a run and after it. A stopped core starts no body, or keeps the
//! body's result; the frame says `ends_itself`, and the serve loop ends with
//! `CoreStopped`. A running core serves on.

use std::future::Future;
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::host::{ChildHostFacts, ChildLogSetup};
use super::host_core::{HostCoreState, HostCoreStop, HostCoreWatch};
use super::link::read_frame;
use super::run::HostContext;
use super::run_work::{
    current_run, run_cancel_signal, run_cancel_state, CancelCause, HostStopState, HostWork,
    RunCancelState, WorkStopCause,
};
use super::seats::{
    run_isolated, seat_threads_for_test, serve_isolated, serve_shared_async, serve_shared_thread,
    BodyStart, PollWatch, RunAfter, RunGate, TaskServeEnd,
};
use crate::worker::executor::child_host::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    decode_child_frame, BodyInProcess, CancelGraceMicros, CancelRunCause, CancelTarget,
    CancelledBody, CancelledLoop, ChildFrame, FrameReader, IsolatedWork, LeftWorkEnd, NoLeftWork,
    ParentFrame, RunEnd, RunFrame, RunRef, SeatEnd, SharedRunFrame, SharedWork, TaskInputText,
    TaskTimeoutMicros,
};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::core::task::fn_trait::{
    AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask, TaskMetadata,
};
use perennial_core_model::core::task::ResultBlocks;
use perennial_core_model::events::{AttemptNumber, AttemptStart, QueueName, RunTrace};
use perennial_core_model::process_exit::ProcessExit;

/// Test worker id for Protocol v11 begun-attempt fixtures.
pub(super) const WORKER_ID: i32 = 1;

/// Fresh zero-DB begun-attempt fixture (`task_id`, `begun_at`).
pub(super) fn begun_attempt() -> (Uuid, DateTime<Utc>) {
    (Uuid::new_v4(), Utc::now())
}

/// The task of the row that `seed_claimed` writes.
pub(super) const TASK_NAME: &str = "app.tasks.start";
/// The longest wait for one child frame.
const FRAME_WAIT: Duration = Duration::from_secs(20);
/// The polls of a wait for a body to start, and the time between two.
const START_POLLS: u32 = 400;
const START_POLL_INTERVAL: Duration = Duration::from_millis(25);
/// The polls of a blocking body that reads its cancel state, and the time
/// between two: about 10 s.
const STATE_POLLS: u32 = 400;
const STATE_POLL_INTERVAL: Duration = Duration::from_millis(25);
/// The deadline of a run that must not reach it.
pub(super) const LONG_TIMEOUT_MICROS: u64 = 600_000_000;
/// The deadline of a run that reaches it: the smallest stored timeout.
pub(super) const SHORT_TIMEOUT_MICROS: u64 = 1_000_000;
/// The smallest cancel grace.
const SHORT_GRACE_MICROS: u64 = 100_000;
/// The time a test waits for a frame that must not come.
pub(super) const FRAME_READ_PAUSE: Duration = Duration::from_millis(300);
/// The polls of a wait for the serve loop to read every frame sent to it,
/// and the time between two: about 10 s.
const READ_POLLS: u32 = 400;
const READ_POLL_INTERVAL: Duration = Duration::from_millis(25);
/// The dispatch of a cancel that names no run of these tests.
const PROBE_DISPATCH: u64 = 99;
/// The name of the host-held work that the test bodies register.
const HOST_WORK_NAME: &str = "host.promise";
/// The time after which a host ends its work in the tests where it ends.
const HOST_WORK_END_DELAY: Duration = Duration::from_millis(200);
/// A cancel grace far longer than [`HOST_WORK_END_DELAY`].
pub(super) const LONG_GRACE_MICROS: u64 = 2_000_000;

/// What the bodies of one test saw: how many started, and the cancel state
/// each read when it ended.
#[derive(Clone, Default)]
struct BodyLog {
    started: Arc<AtomicU32>,
    states: Arc<Mutex<Vec<RunCancelState>>>,
}

impl BodyLog {
    fn note_start(&self) {
        let _earlier = self.started.fetch_add(1, Ordering::AcqRel);
    }

    fn note_state(&self, state: RunCancelState) {
        self.states
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(state);
    }

    fn starts(&self) -> u32 {
        self.started.load(Ordering::Acquire)
    }

    fn states(&self) -> Vec<RunCancelState> {
        self.states
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Return once a body started.
    async fn until_started(&self) {
        for _ in 0..START_POLLS {
            match self.starts() {
                0 => tokio::time::sleep(START_POLL_INTERVAL).await,
                _ => return,
            }
        }
        panic!("no body started");
    }
}

pub(super) fn returns_one() -> RawTaskResult {
    RawTaskResult::Ok(ResultBlocks::from_vec(b"1".to_vec()))
}

/// An async body that waits for the cancel signal of its run, notes its
/// cancel state, and returns a value: the value is dropped.
struct WaitsForCancel {
    log: BodyLog,
}

impl AsyncTaskFn for WaitsForCancel {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.log.note_start();
            let signal = run_cancel_signal().expect("a body reads the signal of its run");
            signal.cancelled().await;
            self.log.note_state(run_cancel_state());
            returns_one()
        })
    }
}

/// An async body that ignores the cancel and sleeps far past every bound of
/// these tests.
struct IgnoresCancel {
    log: BodyLog,
}

impl AsyncTaskFn for IgnoresCancel {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.log.note_start();
            tokio::time::sleep(Duration::from_secs(600)).await;
            returns_one()
        })
    }
}

/// A blocking body that reads its cancel state until a cancel is requested,
/// at most [`STATE_POLLS`] times, notes the state, and returns a value.
struct PollsCancelState {
    log: BodyLog,
}

impl BlockingTaskFn for PollsCancelState {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        self.log.note_start();
        let mut state = run_cancel_state();
        for _ in 0..STATE_POLLS {
            match state {
                RunCancelState::Requested { .. } => break,
                RunCancelState::NotRequested | RunCancelState::NotInARun => {
                    std::thread::sleep(STATE_POLL_INTERVAL);
                    state = run_cancel_state();
                }
            }
        }
        self.log.note_state(state);
        returns_one()
    }
}

/// The host-held work of a test body, kept outside the body's future, as a
/// host keeps it in its run table.
#[derive(Clone, Default)]
struct HostSlot {
    work: Arc<Mutex<Option<HostWork>>>,
}

impl HostSlot {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<HostWork>> {
        self.work.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn put(&self, work: HostWork) {
        let _earlier = self.lock().replace(work);
    }

    fn stop_state(&self) -> HostStopState {
        match &*self.lock() {
            Some(work) => work.stop_state(),
            None => panic!("the body registered no host-held work"),
        }
    }

    fn stop_rounds(&self) -> u32 {
        match &*self.lock() {
            Some(work) => work.stop_rounds(),
            None => panic!("the body registered no host-held work"),
        }
    }

    /// End the host-held work, as a host does when its work settles.
    fn end(&self) {
        let work = self.lock().take();
        match work {
            Some(work) => work.end(),
            None => panic!("the body registered no host-held work"),
        }
    }
}

/// Host-held work of the run of the calling async body.
fn register_host_work() -> HostWork {
    current_run()
        .expect("an async body takes the handle of its run")
        .register_host_work(HOST_WORK_NAME)
        .expect("an open run takes host-held work")
}

/// An async body that registers host-held work, keeps it in `slot`, and
/// ignores the cancel past every bound of these tests.
struct HoldsHostWork {
    log: BodyLog,
    slot: HostSlot,
}

impl AsyncTaskFn for HoldsHostWork {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.slot.put(register_host_work());
            self.log.note_start();
            tokio::time::sleep(Duration::from_secs(600)).await;
            returns_one()
        })
    }
}

/// An async body that registers host-held work, keeps it in `slot`, and
/// returns: the work is left.
struct LeavesHostWork {
    log: BodyLog,
    slot: HostSlot,
}

impl AsyncTaskFn for LeavesHostWork {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.slot.put(register_host_work());
            self.log.note_start();
            returns_one()
        })
    }
}

/// When the body of [`HostEndsItsWork`] returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyReturn {
    /// At once: the work is left, and the host ends it later.
    BeforeTheWorkEnds,
    /// Once the host ended the work.
    AfterTheWorkEnded,
}

/// An async body that registers host-held work and hands it to a plain OS
/// thread, which ends it after [`HOST_WORK_END_DELAY`].
struct HostEndsItsWork {
    log: BodyLog,
    returns: BodyReturn,
}

impl AsyncTaskFn for HostEndsItsWork {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let work = register_host_work();
            let (ended, ended_seen) = tokio::sync::oneshot::channel();
            let _host = std::thread::spawn(move || {
                std::thread::sleep(HOST_WORK_END_DELAY);
                work.end();
                let _receiver_gone = ended.send(());
            });
            self.log.note_start();
            match self.returns {
                BodyReturn::BeforeTheWorkEnds => {}
                BodyReturn::AfterTheWorkEnded => ended_seen
                    .await
                    .expect("the host thread ends the work and reports it"),
            }
            returns_one()
        })
    }
}

/// The longest that the host of [`HostEndsWhenAsked`] waits to be asked to
/// stop its work before it ends the work itself: a test that never asks
/// leaves no thread running.
const HOST_ASKED_BOUND: Duration = Duration::from_secs(20);
/// The time between two reads of the stop state by that host.
const HOST_ASKED_POLL: Duration = Duration::from_millis(10);

/// An async body that returns at once with host-held work left. The host
/// ends that work when a round asks it to stop.
struct HostEndsWhenAsked {
    log: BodyLog,
}

impl AsyncTaskFn for HostEndsWhenAsked {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let work = register_host_work();
            let _host = std::thread::spawn(move || {
                let until = Instant::now() + HOST_ASKED_BOUND;
                while Instant::now() < until {
                    match work.stop_state() {
                        HostStopState::Requested { .. } => break,
                        _ => std::thread::sleep(HOST_ASKED_POLL),
                    }
                }
                work.end();
            });
            self.log.note_start();
            returns_one()
        })
    }
}

/// An async body that waits until its test releases it, ignoring any
/// cancel, and then returns a value.
struct ReturnsWhenReleased {
    log: BodyLog,
    release: Arc<tokio::sync::Notify>,
}

impl AsyncTaskFn for ReturnsWhenReleased {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.log.note_start();
            self.release.notified().await;
            returns_one()
        })
    }
}

/// The names of the work that a report names.
fn names_of(names: &[perennial_core_model::core::reported_work::LeftoverName]) -> Vec<&str> {
    names.iter().map(|name| name.as_str()).collect()
}

pub(super) fn async_task(task: impl AsyncTaskFn) -> RegisteredTask {
    RegisteredTask::Async {
        task: Arc::new(task),
        metadata: TaskMetadata::default(),
    }
}

pub(super) fn blocking_task(task: impl BlockingTaskFn) -> RegisteredTask {
    RegisteredTask::Blocking {
        task: Arc::new(task),
        metadata: TaskMetadata::default(),
    }
}

/// Read and drop bytes until the stream ends or fails. It parses no frame:
/// the reader of the loop may hold the first part of a frame, and a parse
/// from the middle of a frame would stop the drain early.
fn drain_until_end_of_stream(socket: &UnixStream) {
    let mut stream = socket;
    let _discarded = std::io::copy(&mut stream, &mut std::io::sink());
}

/// The child frames that the serve loop writes, read on a thread of their
/// own.
pub(super) struct ChildFrames {
    frames: mpsc::Receiver<ChildFrame>,
}

impl ChildFrames {
    fn start(socket: UnixStream) -> Self {
        let (sender, frames) = mpsc::channel(64);
        std::thread::spawn(move || {
            let mut reader = FrameReader::new();
            let mut stream = &socket;
            while let Ok(raw) = read_frame(&mut stream, &mut reader) {
                let frame = decode_child_frame(&raw.meta, raw.body)
                    .expect("the child writes frames that decode");
                if sender.blocking_send(frame).is_err() {
                    // The receiver is gone (a panicking test): keep the
                    // socket open, so the core's writer sees no closed peer.
                    drain_until_end_of_stream(&socket);
                    return;
                }
            }
        });
        Self { frames }
    }

    pub(super) async fn next(&mut self) -> ChildFrame {
        tokio::time::timeout(FRAME_WAIT, self.frames.recv())
            .await
            .expect("a child frame within the wait")
            .expect("the frame reader runs")
    }

    /// No frame comes within `wait`.
    pub(super) async fn none_within(&mut self, wait: Duration) {
        if let Ok(Some(frame)) = tokio::time::timeout(wait, self.frames.recv()).await {
            panic!("no frame was due, got {frame:?}");
        }
    }
}

/// A zero-DB child context with the task `task` of [`TASK_NAME`], and the
/// frames that it writes.
pub(super) fn context_with(task: RegisteredTask) -> (HostContext, ChildFrames) {
    context_with_core(task, HostCoreWatch::NoHostCore)
}

/// [`context_with`] with the host core `host_core`.
fn context_with_core(task: RegisteredTask, host_core: HostCoreWatch) -> (HostContext, ChildFrames) {
    let mut registry = TaskRegistry::new();
    registry
        .register(TASK_NAME, task)
        .expect("one task registers");
    let (ours, theirs) = UnixStream::pair().expect("a socket pair");
    let writer =
        FrameWriter::start(ours, 16, ProcessExit::Standard).expect("the frame writer starts");
    let context = HostContext {
        code: Arc::new(perennial_core_durable::host::AppCode::of_tasks(registry)),
        host: Arc::new(ChildHostFacts {
            hostname: "cancel-host".to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: super::LeaseEndLog::TracingEvent,
            body_scope: super::BodyScopeSource::Scope(super::BodyScope::NoScope),
            handler_child: super::HandlerChildApp::without_handlers(),
            event_loop: super::EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core,
            served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
        }),
        body_scope: super::BodyScope::NoScope,
        relay: super::relay::ChildRelay::new(writer.clone()),
        writer,
        held_runs: super::run_lease::HeldRuns::default(),
        wake_ups: super::wake_up_seat::WakeUpDatabase::NoDatabase,
        body_hosting:
            perennial_core_durable::host::running_body::wake_up_host::BodyHosting::RuntimeTasks,
        claimed_by: super::run::ClaimHolder::Worker,
    };
    (context, ChildFrames::start(theirs))
}

pub(super) fn run_frame(task_id: Uuid, begun_at: DateTime<Utc>) -> RunFrame {
    run_frame_with_grace(
        task_id,
        begun_at,
        perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
    )
}

pub(super) fn run_frame_with_grace(
    task_id: Uuid,
    begun_at: DateTime<Utc>,
    grace_micros: u64,
) -> RunFrame {
    RunFrame {
        task_id,
        task_name: TASK_NAME.to_owned(),
        queue_name: QueueName::cut("default"),
        attempt: AttemptNumber::SMALLEST,
        max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
        worker_id: WORKER_ID,
        claim_generation: 1,
        begun_at,
        retention_class_id: 1,
        tree_root: uuid::Uuid::from_u128(0x7007),
        operation_chain_root: uuid::Uuid::from_u128(0x7007),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        origin: 1,
        workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
        work: IsolatedWork::Run {
            cancel_grace_micros: CancelGraceMicros::new(grace_micros).expect("a cancel grace"),
        },
        trace: RunTrace::NoCarrier,
        input: TaskInputText::new("{}".to_owned()),
    }
}

pub(super) fn dispatch(number: u64) -> DispatchNumber {
    DispatchNumber::new(number).expect("a dispatch number")
}

pub(super) fn shared_run_frame(
    run: RunRef,
    begun_at: DateTime<Utc>,
    work: SharedWork,
) -> SharedRunFrame {
    SharedRunFrame {
        dispatch: run.dispatch,
        task_id: run.task_id,
        task_name: TASK_NAME.to_owned(),
        queue_name: QueueName::cut("default"),
        attempt: AttemptNumber::SMALLEST,
        max_retries: perennial_core_model::events::MaxRetries::SMALLEST,
        worker_id: WORKER_ID,
        claim_generation: 1,
        begun_at,
        retention_class_id: 1,
        tree_root: uuid::Uuid::from_u128(0x7007),
        operation_chain_root: uuid::Uuid::from_u128(0x7007),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        origin: 1,
        workflow: crate::worker::executor::protocol::RunWorkflow::NotInWorkflow,
        work,
        trace: RunTrace::NoCarrier,
        input: TaskInputText::new("{}".to_owned()),
    }
}

pub(super) fn async_work(timeout_micros: u64) -> SharedWork {
    async_work_with_grace(timeout_micros, SHORT_GRACE_MICROS)
}

pub(super) fn async_work_with_grace(timeout_micros: u64, grace_micros: u64) -> SharedWork {
    SharedWork::AsyncTask {
        timeout_micros: TaskTimeoutMicros::new(timeout_micros).expect("a task timeout"),
        cancel_grace_micros: CancelGraceMicros::new(grace_micros).expect("a cancel grace"),
    }
}

pub(super) fn thread_work(timeout_micros: u64) -> SharedWork {
    SharedWork::ThreadTask {
        timeout_micros: TaskTimeoutMicros::new(timeout_micros).expect("a task timeout"),
    }
}

fn operator() -> RunCancelState {
    RunCancelState::Requested {
        cause: CancelCause::Operator,
    }
}

/// A cancel of a shared run that no test runs.
pub(super) fn shared_probe() -> CancelTarget {
    CancelTarget::Shared(RunRef {
        dispatch: dispatch(PROBE_DISPATCH),
        task_id: Uuid::new_v4(),
    })
}

/// Return once the serve loop handled every frame sent before this call.
/// A serve loop handles its frames one at a time, in order, and reads a
/// frame only after it handled the one before. `probe` is a cancel that
/// names no run, which the serve loop ignores; it is sent last, so the
/// channel is empty again only after every earlier frame was handled.
pub(super) async fn until_the_frames_are_handled(
    parent: &mpsc::Sender<ParentFrame>,
    probe: CancelTarget,
) {
    parent
        .send(ParentFrame::CancelRun {
            target: probe,
            cause: CancelRunCause::Operator,
        })
        .await
        .expect("the serve loop reads");
    for _ in 0..READ_POLLS {
        match parent.capacity() == parent.max_capacity() {
            true => return,
            false => tokio::time::sleep(READ_POLL_INTERVAL).await,
        }
    }
    panic!("the serve loop did not read the frames sent to it");
}

/// An isolated async body gets the operator cancel as its signal; what it
/// returns is dropped, and `run_cancelled` replaces the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_async_body_gets_the_cancel_and_the_run_ends_cancelled() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log: log.clone() }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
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
    match frame {
        ChildFrame::RunCancelled(cancelled) => {
            assert_eq!(cancelled.task_id, task_id);
            assert_eq!(cancelled.body, CancelledBody::Ran);
            assert_eq!(
                cancelled.task_loop,
                CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop)
            );
        }
        other => panic!("expected run_cancelled, got {other:?}"),
    }
    assert_eq!(log.states(), vec![operator()]);
}

/// An isolated async body gets the stop of a lost claim as its signal with
/// the cause `ClaimLost`; what it returns is dropped, `run_cancelled`
/// replaces the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_async_body_gets_the_stop_of_a_lost_claim_with_its_cause() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log: log.clone() }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Isolated { task_id },
                cause: CancelRunCause::ClaimLost,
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
    match frame {
        ChildFrame::RunCancelled(cancelled) => {
            assert_eq!(cancelled.task_id, task_id);
            assert_eq!(cancelled.body, CancelledBody::Ran);
        }
        other => panic!("expected run_cancelled, got {other:?}"),
    }
    assert_eq!(
        log.states(),
        vec![RunCancelState::Requested {
            cause: CancelCause::ClaimLost,
        }]
    );
}

/// Runs `task` on an isolated child, sends the run a stop for `cause` once the
/// body started, and gives the frame that the child answers.
async fn answer_to_a_stop(
    task: RegisteredTask,
    log: &BodyLog,
    cause: CancelRunCause,
) -> ChildFrame {
    let (task_id, begun_at) = begun_attempt();
    let (context, mut child) = context_with(task);
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        let run = ParentFrame::Run {
            run: run_frame(task_id, begun_at),
            run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
        };
        parent.send(run).await.expect("the serve loop reads");
        log.until_started().await;
        let stop = ParentFrame::CancelRun {
            target: CancelTarget::Isolated { task_id },
            cause,
        };
        parent.send(stop).await.expect("the serve loop reads");
        let frame = child.next().await;
        let at_the_end = parent.send(ParentFrame::Stop).await;
        at_the_end.expect("the serve loop reads");
        frame
    };
    let (end, frame) = tokio::join!(serve, script);
    assert_eq!(end, TaskServeEnd::Stopped);
    frame
}

/// The stop of a timeout reaches the async and the blocking body of an isolated
/// run as its signal with the cause `Deadline`. What the body returns is
/// dropped: `run_cancelled` replaces the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_body_gets_the_stop_of_its_timeout_and_the_run_ends_stopped() {
    let (on_the_loop, on_a_thread) = (BodyLog::default(), BodyLog::default());
    let waits = WaitsForCancel {
        log: on_the_loop.clone(),
    };
    let polls = PollsCancelState {
        log: on_a_thread.clone(),
    };
    for (task, log) in [
        (async_task(waits), on_the_loop),
        (blocking_task(polls), on_a_thread),
    ] {
        let frame = answer_to_a_stop(task, &log, CancelRunCause::Timeout).await;

        assert!(
            matches!(
                &frame,
                ChildFrame::RunCancelled(stopped)
                    if stopped.body == CancelledBody::Ran
                        && stopped.task_loop == CancelledLoop::NoLeftWork(NoLeftWork::NoTaskLoop)
            ),
            "{frame:?}"
        );
        assert_eq!(
            log.states(),
            vec![RunCancelState::Requested {
                cause: CancelCause::Deadline,
            }]
        );
    }
}

/// An isolated blocking body reads the operator cancel in its cancel state
/// on its thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_blocking_body_reads_the_operator_cancel_on_its_thread() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(blocking_task(PollsCancelState { log: log.clone() }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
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
    assert!(
        matches!(
            &frame,
            ChildFrame::RunCancelled(cancelled) if cancelled.body == CancelledBody::Ran
        ),
        "{frame:?}"
    );
    assert_eq!(log.states(), vec![operator()]);
}

/// A cancel already fired before an isolated body starts keeps the body from
/// starting: `run_cancelled` with body `not_started`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_cancel_before_the_body_keeps_the_body_from_starting() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log: log.clone() }));
    let run = run_frame(task_id, begun_at);
    let scope =
        super::run_work::RunScope::isolated(run.task_attempt(), context.writer.clone(), task_id);
    let _fired = scope.fire_cancel(CancelCause::Operator);
    let after = run_isolated(&context, run, &scope).await;
    let frame = child.next().await;

    assert_eq!(after, RunAfter::ServesOn);
    match frame {
        ChildFrame::RunCancelled(cancelled) => {
            assert_eq!(cancelled.body, CancelledBody::NotStarted);
        }
        other => panic!("expected run_cancelled, got {other:?}"),
    }
    assert_eq!(log.starts(), 0);
}

/// A cancel that names another task is ignored: the run ends with its
/// result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_cancel_of_another_task_is_ignored() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(blocking_task(PollsCancelState { log: log.clone() }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Isolated {
                    task_id: Uuid::new_v4(),
                },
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
    match frame {
        ChildFrame::Result(result) => {
            assert!(matches!(result.end, RunEnd::Result(_)), "{result:?}");
        }
        other => panic!("expected the result of the run, got {other:?}"),
    }
    assert_eq!(log.states(), vec![RunCancelState::NotRequested]);
}

/// An isolated child with no run in flight ignores a cancel, and a cancel
/// for a shared run is a bad parent frame for it.
#[tokio::test]
async fn an_isolated_child_ignores_a_late_cancel_and_refuses_a_shared_target() {
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Isolated {
                    task_id: Uuid::new_v4(),
                },
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        child.none_within(FRAME_READ_PAUSE).await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(RunRef {
                    dispatch: dispatch(1),
                    task_id: Uuid::new_v4(),
                }),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
    };
    let (end, ()) = tokio::join!(serve, script);
    assert!(matches!(end, TaskServeEnd::BadParentFrame(_)), "{end:?}");
}

/// A shared async body gets the operator cancel: `cancel_fired`, then the
/// end cancelled with its start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_body_gets_the_cancel_and_reports_cancel_fired_first() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log: log.clone() }));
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
        let work = async_work(LONG_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let fired = child.next().await;
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (fired, ended)
    };
    let (end, (fired, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(fired, ChildFrame::CancelFired(run));
    match ended {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, run);
            assert_eq!(result.end, SeatEnd::Cancelled(CancelledBody::Ran));
            assert!(matches!(result.started_at, AttemptStart::Reported { .. }));
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
    assert_eq!(log.states(), vec![operator()]);
}

/// A shared async body that ignores the cancel is dropped after the cancel
/// grace: `cancel_fired`, `second_cancel`, then the end cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_body_that_ignores_the_cancel_is_dropped_after_the_grace() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(IgnoresCancel { log: log.clone() }));
    let run = RunRef {
        dispatch: dispatch(2),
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
        let work = async_work(LONG_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let reported = vec![child.next().await, child.next().await, child.next().await];
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        reported
    };
    let (end, reported) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(reported[0], ChildFrame::CancelFired(run));
    assert_eq!(reported[1], ChildFrame::SecondCancel(run));
    match &reported[2] {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.end, SeatEnd::Cancelled(CancelledBody::Ran));
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// The deadline of a shared async run fires first: a later cancel is
/// ignored, and the run ends timed out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_cancel_after_the_deadline_is_ignored() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(IgnoresCancel { log: log.clone() }));
    let run = RunRef {
        dispatch: dispatch(3),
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
        let work = async_work(SHORT_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let deadline = child.next().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let reported = vec![deadline, child.next().await, child.next().await];
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        reported
    };
    let (end, reported) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(reported[0], ChildFrame::DeadlineFired(run));
    assert_eq!(reported[1], ChildFrame::SecondCancel(run));
    match &reported[2] {
        ChildFrame::SharedResult(result) => assert_eq!(result.end, SeatEnd::TimedOut),
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// A cancel for a dispatch that the shared child does not run is ignored.
#[tokio::test]
async fn a_shared_cancel_of_an_unknown_run_is_ignored() {
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_shared_async(
        context,
        PollWatch::without_thread(Instant::now()),
        &mut frames,
        2,
    );
    let script = async {
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(RunRef {
                    dispatch: dispatch(9),
                    task_id: Uuid::new_v4(),
                }),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        child.none_within(FRAME_READ_PAUSE).await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
    };
    let (end, ()) = tokio::join!(serve, script);
    assert_eq!(end, TaskServeEnd::Stopped);
}

/// A shared thread body reads the operator cancel in its cancel state; the
/// thread runs on, and its return ends the run cancelled after
/// `cancel_fired`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_body_reads_the_cancel_and_ends_cancelled() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(blocking_task(PollsCancelState { log: log.clone() }));
    let run = RunRef {
        dispatch: dispatch(4),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_shared_thread(context, &mut frames, 2, seat_threads_for_test(2));
    let script = async {
        let work = thread_work(LONG_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let fired = child.next().await;
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (fired, ended)
    };
    let (end, (fired, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(fired, ChildFrame::CancelFired(run));
    match ended {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.end, SeatEnd::Cancelled(CancelledBody::Ran));
            assert!(matches!(result.started_at, AttemptStart::Reported { .. }));
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
    assert_eq!(log.states(), vec![operator()]);
}

/// The deadline of a shared thread run sets the deadline cause in the cancel
/// state of its body; the run ends timed out, and a later cancel is ignored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_deadline_sets_the_deadline_cause_and_a_later_cancel_is_ignored() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(blocking_task(PollsCancelState { log: log.clone() }));
    let run = RunRef {
        dispatch: dispatch(5),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_shared_thread(context, &mut frames, 2, seat_threads_for_test(2));
    let script = async {
        let work = thread_work(SHORT_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let deadline = child.next().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (deadline, ended)
    };
    let (end, (deadline, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(deadline, ChildFrame::DeadlineFired(run));
    match ended {
        ChildFrame::SharedResult(result) => assert_eq!(result.end, SeatEnd::TimedOut),
        other => panic!("expected the end of the run, got {other:?}"),
    }
    assert_eq!(
        log.states(),
        vec![RunCancelState::Requested {
            cause: CancelCause::Deadline
        }]
    );
}

/// A cancel arriving before the thread seat gate opens prevents the body from
/// starting.
#[test]
fn a_shared_thread_cancel_before_the_body_keeps_the_body_from_starting() {
    let gate = RunGate::new();
    let _cancel = gate.cancel(CancelRunCause::WorkflowEnding);
    assert_eq!(gate.begin_body(), BodyStart::CancelledBeforeBody);
}

/// A cancel already fired before a shared async body starts sends
/// `cancel_fired`, ends `Cancelled(NotStarted)`, and never starts the body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_cancel_before_the_body_keeps_the_body_from_starting() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log: log.clone() }));
    let run_ref = RunRef {
        dispatch: dispatch(6),
        task_id,
    };
    let work = async_work(LONG_TIMEOUT_MICROS);
    let frame = shared_run_frame(run_ref, begun_at, work);
    let facts = super::seats::facts_of(&frame);
    let signal = super::run_work::RunCancelSignal::new();
    let _fired = signal.fire(CancelCause::Operator);
    let watch = PollWatch::without_thread(Instant::now());

    let (end, _started, after) = super::seats::async_seat_run(
        &context,
        &watch,
        frame,
        &facts,
        super::seats::AsyncSeatWork::Task {
            timeout: TaskTimeoutMicros::new(LONG_TIMEOUT_MICROS).expect("timeout"),
            grace: CancelGraceMicros::new(SHORT_GRACE_MICROS).expect("grace"),
        },
        signal,
    )
    .await;

    assert_eq!(after, RunAfter::ServesOn);
    assert_eq!(child.next().await, ChildFrame::CancelFired(run_ref));
    assert_eq!(end, SeatEnd::Cancelled(CancelledBody::NotStarted));
    assert_eq!(log.starts(), 0);
}

/// How far another task of the runtime moves the clock in
/// [`ReturnsBeforeALateSeat`]: past the deadline of the run.
const PAST_THE_DEADLINE: Duration = Duration::from_micros(2 * SHORT_TIMEOUT_MICROS);
/// How many runs return before a late seat: a seat that picks the return or the
/// deadline at random does not take the return each time.
const LATE_SEAT_RUNS: u64 = 64;

/// An async body that returns at once. The runtime is busy: before it polls the
/// seat of the run again, another task takes the time past the deadline.
struct ReturnsBeforeALateSeat;

impl AsyncTaskFn for ReturnsBeforeALateSeat {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let _other_task = tokio::spawn(tokio::time::advance(PAST_THE_DEADLINE));
            returns_one()
        })
    }
}

/// The end of the run `number` on a seat of a shared async child, whose deadline
/// is the smallest one.
async fn end_of_a_seat_run(context: HostContext, number: u64) -> SeatEnd {
    let (task_id, begun_at) = begun_attempt();
    let run = RunRef {
        dispatch: dispatch(number),
        task_id,
    };
    let frame = shared_run_frame(run, begun_at, async_work(SHORT_TIMEOUT_MICROS));
    let facts = super::seats::facts_of(&frame);
    let (end, _started, _after) = super::seats::async_seat_run(
        &context,
        &PollWatch::without_thread(Instant::now()),
        frame,
        &facts,
        super::seats::AsyncSeatWork::Task {
            timeout: TaskTimeoutMicros::new(SHORT_TIMEOUT_MICROS).expect("timeout"),
            grace: CancelGraceMicros::new(SHORT_GRACE_MICROS).expect("grace"),
        },
        super::run_work::RunCancelSignal::new(),
    )
    .await;
    end
}

/// A body that returned before its deadline has its result, also when its seat
/// is polled only after the deadline.
///
/// The runtime has one thread and reads its timers after each task that it
/// polls. So it polls the body, then the task that moves the clock past the
/// deadline, and then the seat: the return and the deadline are both there.
#[test]
fn a_body_that_returned_in_time_has_its_result_when_its_seat_is_polled_after_the_deadline() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .event_interval(1)
        .build()
        .expect("a runtime starts");
    runtime.block_on(async {
        let (context, _child) = context_with(async_task(ReturnsBeforeALateSeat));
        for number in 1..=LATE_SEAT_RUNS {
            let end = tokio::spawn(end_of_a_seat_run(context.clone(), number))
                .await
                .expect("the seat does not panic");
            assert!(matches!(end, SeatEnd::Finished(_)), "run {number}: {end:?}");
        }
    });
}

/// Host-held work past the grace after the deadline: `second_cancel`, each
/// round asks the work to stop with the deadline cause, `run_stuck` names
/// the work, and the run keeps its seat until the host ends the work; the
/// run then ends timed out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_run_keeps_its_seat_until_the_host_ends_its_work() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let slot = HostSlot::default();
    let task = async_task(HoldsHostWork {
        log: log.clone(),
        slot: slot.clone(),
    });
    let (context, mut child) = context_with(task);
    let run = RunRef {
        dispatch: dispatch(7),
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
        let work = async_work(SHORT_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        let reported = vec![child.next().await, child.next().await, child.next().await];
        child.none_within(FRAME_READ_PAUSE).await;
        let stop = (slot.stop_state(), slot.stop_rounds());
        slot.end();
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (reported, stop, ended)
    };
    let (end, (reported, stop, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(reported[0], ChildFrame::DeadlineFired(run));
    assert_eq!(reported[1], ChildFrame::SecondCancel(run));
    match &reported[2] {
        ChildFrame::RunStuck(stuck) => {
            assert_eq!(stuck.run, run);
            assert_eq!(stuck.work.tasks(), 1);
            assert_eq!(names_of(stuck.work.names()), [HOST_WORK_NAME]);
        }
        other => panic!("expected run_stuck, got {other:?}"),
    }
    let deadline = WorkStopCause::RunCancelled {
        cause: CancelCause::Deadline,
    };
    assert_eq!(
        stop,
        (HostStopState::Requested { cause: deadline }, 3),
        "each of the three rounds asks the work to stop"
    );
    match ended {
        ChildFrame::SharedResult(result) => assert_eq!(result.end, SeatEnd::TimedOut),
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// Host-held work that a shared async body left and that does not end:
/// `leftover_cancel`, the rounds ask it to stop with the left-work cause,
/// `leftover_stuck` names it, and the run keeps its seat until the host
/// ends it; the run then ends with what the body returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_run_stops_left_host_work_with_the_left_work_cause() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let slot = HostSlot::default();
    let task = async_task(LeavesHostWork {
        log: log.clone(),
        slot: slot.clone(),
    });
    let (context, mut child) = context_with(task);
    let run = RunRef {
        dispatch: dispatch(8),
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
        let work = async_work(LONG_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        let reported = vec![child.next().await, child.next().await];
        child.none_within(FRAME_READ_PAUSE).await;
        let stop = slot.stop_state();
        slot.end();
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (reported, stop, ended)
    };
    let (end, (reported, stop, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert!(
        matches!(&reported[0], ChildFrame::LeftoverCancel(cancel) if cancel.run == run),
        "{:?}",
        reported[0]
    );
    match &reported[1] {
        ChildFrame::LeftoverStuck(stuck) => {
            assert_eq!(stuck.run, run);
            assert_eq!(names_of(stuck.work.names()), [HOST_WORK_NAME]);
        }
        other => panic!("expected leftover_stuck, got {other:?}"),
    }
    assert_eq!(
        stop,
        HostStopState::Requested {
            cause: WorkStopCause::LeftWork
        }
    );
    match ended {
        ChildFrame::SharedResult(result) => {
            assert!(
                matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))),
                "{result:?}"
            );
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// Host-held work that a shared async body left and that the host ends
/// within the cancel grace: no left-work report, the end that the body
/// returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_run_whose_host_work_ends_in_the_grace_reports_no_left_work() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let task = async_task(HostEndsItsWork {
        log: log.clone(),
        returns: BodyReturn::BeforeTheWorkEnds,
    });
    let (context, mut child) = context_with(task);
    let run = RunRef {
        dispatch: dispatch(9),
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
        let work = async_work_with_grace(LONG_TIMEOUT_MICROS, LONG_GRACE_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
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
            assert!(
                matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))),
                "{result:?}"
            );
        }
        other => panic!("expected the end of the run and no left-work report, got {other:?}"),
    }
    assert_eq!(log.starts(), 1);
}

/// An isolated body whose host-held work ends before the body returns: no
/// left-work report, the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_whose_host_work_ended_reports_its_result() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let task = async_task(HostEndsItsWork {
        log: log.clone(),
        returns: BodyReturn::AfterTheWorkEnded,
    });
    let (context, mut child) = context_with(task);
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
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
        ChildFrame::Result(result) => {
            assert_eq!(result.task_id, task_id);
            assert!(matches!(result.end, RunEnd::Result(_)), "{result:?}");
        }
        other => panic!("expected the result and no left-work report, got {other:?}"),
    }
    assert_eq!(log.starts(), 1);
}

/// Host-held work that an isolated body left and that does not end:
/// `body_returned` names it, the rounds ask it to stop with the left-work
/// cause, and `left_work_stuck` names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_reports_left_host_work_that_does_not_end_as_stuck() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let slot = HostSlot::default();
    let task = async_task(LeavesHostWork {
        log: log.clone(),
        slot: slot.clone(),
    });
    let (context, mut child) = context_with(task);
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let reported = vec![child.next().await, child.next().await];
        let stop = slot.stop_state();
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (reported, stop)
    };
    let (end, (reported, stop)) = tokio::join!(serve, script);
    slot.end();

    assert_eq!(end, TaskServeEnd::Stopped);
    match &reported[0] {
        ChildFrame::BodyReturned(returned) => {
            assert_eq!(returned.task_id, task_id);
            assert_eq!(names_of(returned.left.names()), [HOST_WORK_NAME]);
        }
        other => panic!("expected body_returned, got {other:?}"),
    }
    match &reported[1] {
        ChildFrame::LeftWorkStuck(stuck) => {
            assert_eq!(stuck.task_id, task_id);
            assert_eq!(names_of(stuck.still.names()), [HOST_WORK_NAME]);
        }
        other => panic!("expected left_work_stuck, got {other:?}"),
    }
    assert_eq!(
        stop,
        HostStopState::Requested {
            cause: WorkStopCause::LeftWork
        }
    );
}

/// A run that left no work reports its result before half the leftover
/// grace has passed: the child does not wait for work that is not there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_that_leaves_no_work_reports_its_result_before_half_the_grace() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let switch = CoreSwitch::running();
    let task = async_task(StopsTheCore {
        log: log.clone(),
        switch,
        stop: CoreStop::Never,
    });
    let (context, mut child) = context_with(task);
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let ended = tokio::time::timeout(
            Duration::from_micros(perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS)
                / 2,
            child.next(),
        )
        .await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        ended
    };
    let (end, ended) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    match ended {
        Ok(ChildFrame::Result(result)) => assert_eq!(result.task_id, task_id),
        other => panic!("expected the result within half the grace, got {other:?}"),
    }
}

/// Host-held work that an isolated body left and that the host ends within
/// the leftover grace: `body_returned` names it, then `left_work_ended` with
/// the end `in_grace`, and the child serves on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_whose_left_host_work_ends_within_the_grace_reports_it_ended_in_grace() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let task = async_task(HostEndsItsWork {
        log: log.clone(),
        returns: BodyReturn::BeforeTheWorkEnds,
    });
    let (context, mut child) = context_with(task);
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let reported = vec![child.next().await, child.next().await];
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        reported
    };
    let (end, reported) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    match &reported[0] {
        ChildFrame::BodyReturned(returned) => {
            assert_eq!(returned.task_id, task_id);
            assert_eq!(names_of(returned.left.names()), [HOST_WORK_NAME]);
        }
        other => panic!("expected body_returned, got {other:?}"),
    }
    match &reported[1] {
        ChildFrame::LeftWorkEnded(ended) => {
            assert_eq!(ended.task_id, task_id);
            assert_eq!(ended.end, LeftWorkEnd::InGrace);
        }
        other => panic!("expected left_work_ended, got {other:?}"),
    }
}

/// An async body that leaves host-held work running for `delay`, ending it
/// cleanly without waiting for a cancel.
struct HostEndsAfter {
    delay: Duration,
}

impl AsyncTaskFn for HostEndsAfter {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let delay = self.delay;
        Box::pin(async move {
            let work = register_host_work();
            let _host = std::thread::spawn(move || {
                std::thread::sleep(delay);
                work.end();
            });
            returns_one()
        })
    }
}

/// An isolated run honors its declared `cancel_grace_micros` for left work:
/// work finishing at 1.4 s (without reacting to cancels) ends `in_grace`
/// under a 2.5 s grace (failing under the old fixed 1 s
/// `ISOLATED_LEFTOVER_GRACE`) and is reported `left_work_stuck` under a
/// 0.1 s grace (after 0.1 s + 0.3 s cancel rounds).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_waits_its_declared_cancel_grace_for_left_host_work() {
    for (grace_micros, expect_in_grace) in [(2_500_000, true), (100_000, false)] {
        let (task_id, begun_at) = begun_attempt();
        let (context, mut child) = context_with(async_task(HostEndsAfter {
            delay: Duration::from_millis(1_400),
        }));
        let (parent, mut frames) = mpsc::channel(16);
        let serve = serve_isolated(context, &mut frames);
        let script = async {
            parent
                .send(ParentFrame::Run {
                    run: run_frame_with_grace(task_id, begun_at, grace_micros),
                    run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
                })
                .await
                .expect("the serve loop reads");
            let reported = vec![child.next().await, child.next().await];
            parent
                .send(ParentFrame::Stop)
                .await
                .expect("the serve loop reads");
            reported
        };
        let (end, reported) = tokio::join!(serve, script);

        assert_eq!(end, TaskServeEnd::Stopped);
        assert!(
            matches!(&reported[0], ChildFrame::BodyReturned(returned) if returned.task_id == task_id),
            "grace={grace_micros}: {:?}",
            reported[0]
        );
        match (expect_in_grace, &reported[1]) {
            (true, ChildFrame::LeftWorkEnded(ended)) => {
                assert_eq!(ended.task_id, task_id);
                assert_eq!(ended.end, LeftWorkEnd::InGrace, "grace={grace_micros}");
            }
            (false, ChildFrame::LeftWorkStuck(stuck)) => {
                assert_eq!(stuck.task_id, task_id);
                assert_eq!(names_of(stuck.still.names()), [HOST_WORK_NAME]);
            }
            (_, other) => panic!("grace={grace_micros}: unexpected frame {other:?}"),
        }
    }
}

/// Host-held work that an isolated body left, that outlives the leftover
/// grace, and that the host ends when a round asks it to stop:
/// `body_returned`, then `left_work_ended` with the end `cancelled`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_run_whose_left_host_work_outlives_the_grace_reports_it_ended_cancelled() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(HostEndsWhenAsked { log: log.clone() }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let reported = vec![child.next().await, child.next().await];
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        reported
    };
    let (end, reported) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert!(
        matches!(&reported[0], ChildFrame::BodyReturned(returned) if returned.task_id == task_id),
        "{:?}",
        reported[0]
    );
    match &reported[1] {
        ChildFrame::LeftWorkEnded(ended) => {
            assert_eq!(ended.task_id, task_id);
            assert_eq!(ended.end, LeftWorkEnd::Cancelled);
        }
        other => panic!("expected left_work_ended, got {other:?}"),
    }
}

/// A claim that was lost before the body starts keeps the body from
/// starting: `run_cancelled` with the body `not_started`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_lost_claim_before_the_body_keeps_the_body_from_starting() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let (context, mut child) = context_with(async_task(WaitsForCancel { log: log.clone() }));
    let run = run_frame(task_id, begun_at);
    let scope =
        super::run_work::RunScope::isolated(run.task_attempt(), context.writer.clone(), task_id);
    let _fired = scope.fire_cancel(CancelCause::ClaimLost);
    let after = run_isolated(&context, run, &scope).await;
    let frame = child.next().await;

    assert_eq!(after, RunAfter::ServesOn);
    match frame {
        ChildFrame::RunCancelled(cancelled) => {
            assert_eq!(cancelled.task_id, task_id);
            assert_eq!(cancelled.body, CancelledBody::NotStarted);
        }
        other => panic!("expected run_cancelled, got {other:?}"),
    }
    assert_eq!(log.starts(), 0);
}

/// An events frame is for the handler child. A task child that reads one
/// ends its serve as a bad parent frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_events_frame_ends_the_serve_of_an_isolated_task_child_as_a_bad_parent_frame() {
    let notice = perennial_core_model::events::FeedNotice {
        event: perennial_core_model::events::FeedEventNotice::TaskRun {
            event: perennial_core_model::events::TaskRunNotice::Ended {
                run: Uuid::from_u128(7),
                end: perennial_core_model::catalog::RunEndKind::Completed,
                cause: perennial_core_model::events::TaskEndCauseNotice::NoCause,
            },
        },
    };
    let wire = crate::worker::executor::protocol::WireEvent::of(&notice.into())
        .expect("a feed event has a wire form");
    let log = BodyLog::default();
    let (context, _child) = context_with(async_task(WaitsForCancel { log }));
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Events(
                crate::worker::executor::protocol::EventsFrame {
                    events: crate::worker::executor::protocol::EventBatch::new(&[wire])
                        .expect("one event is a batch"),
                },
            ))
            .await
            .expect("the serve loop reads");
    };
    let (end, ()) = tokio::join!(serve, script);
    assert!(matches!(end, TaskServeEnd::BadParentFrame(_)), "{end:?}");
}

/// A shared async child ignores a cancel of a dispatch that it does not run,
/// a cancel of its dispatch with another task id, and a cancel after the run
/// ended: the end of the run is what the body returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_cancel_that_names_no_run_of_the_child_is_ignored() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let release = Arc::new(tokio::sync::Notify::new());
    let task = async_task(ReturnsWhenReleased {
        log: log.clone(),
        release: Arc::clone(&release),
    });
    let (context, mut child) = context_with(task);
    let run = RunRef {
        dispatch: dispatch(7),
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
        log.until_started().await;
        for target in [
            RunRef {
                dispatch: dispatch(PROBE_DISPATCH),
                task_id,
            },
            RunRef {
                dispatch: run.dispatch,
                task_id: Uuid::new_v4(),
            },
        ] {
            parent
                .send(ParentFrame::CancelRun {
                    target: CancelTarget::Shared(target),
                    cause: CancelRunCause::Operator,
                })
                .await
                .expect("the serve loop reads");
        }
        until_the_frames_are_handled(&parent, shared_probe()).await;
        child.none_within(FRAME_READ_PAUSE).await;
        release.notify_one();
        let ended = child.next().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        until_the_frames_are_handled(&parent, shared_probe()).await;
        child.none_within(FRAME_READ_PAUSE).await;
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
            assert!(
                matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))),
                "{result:?}"
            );
        }
        other => panic!("expected the result of the run, got {other:?}"),
    }
    assert_eq!(log.starts(), 1);
}

// ---------------------------------------------------------------------------
// The stopped host core
// ---------------------------------------------------------------------------

/// The subject and the cause of the panic of the host core in these tests.
const STOP_SUBJECT: &str = "thread host-core-test";
const STOP_CAUSE: &str = "planned panic of the host core";

/// The state of the host core of a test, which a body can stop.
#[derive(Clone)]
struct CoreSwitch {
    state: Arc<Mutex<HostCoreState>>,
}

impl CoreSwitch {
    fn running() -> Self {
        Self {
            state: Arc::new(Mutex::new(HostCoreState::Running)),
        }
    }

    fn stopped() -> Self {
        let switch = Self::running();
        switch.stop();
        switch
    }

    fn stop(&self) {
        *self.state.lock().unwrap_or_else(PoisonError::into_inner) =
            HostCoreState::Stopped(HostCoreStop {
                subject: STOP_SUBJECT.to_owned(),
                cause: STOP_CAUSE.to_owned(),
            });
    }

    fn watch(&self) -> HostCoreWatch {
        let state = Arc::clone(&self.state);
        HostCoreWatch::Host(Arc::new(move || {
            state.lock().unwrap_or_else(PoisonError::into_inner).clone()
        }))
    }
}

/// When the host core of a test stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoreStop {
    /// Before the run frame comes.
    BeforeTheStart,
    /// While the body runs, before it returns.
    DuringTheBody,
    /// Never: the core runs.
    Never,
}

/// A body that stops the host core when its test says so, then returns a
/// value.
struct StopsTheCore {
    log: BodyLog,
    switch: CoreSwitch,
    stop: CoreStop,
}

impl StopsTheCore {
    fn run(&self) -> RawTaskResult {
        self.log.note_start();
        match self.stop {
            CoreStop::DuringTheBody => self.switch.stop(),
            CoreStop::BeforeTheStart | CoreStop::Never => {}
        }
        returns_one()
    }
}

impl AsyncTaskFn for StopsTheCore {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move { self.run() })
    }
}

impl BlockingTaskFn for StopsTheCore {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        self.run()
    }
}

/// Which serve loop a test of the host core drives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServedKind {
    Isolated,
    SharedAsync,
    SharedThread,
}

/// What the end frame of a run reports, whatever the child kind.
#[derive(Debug)]
struct ReportedEnd {
    end: RunEnd,
    started: AttemptStart,
    child: ChildAfterFrame,
}

fn reported_end(frame: ChildFrame) -> ReportedEnd {
    match frame {
        ChildFrame::Result(result) => ReportedEnd {
            end: result.end,
            started: result.started_at,
            child: result.child,
        },
        ChildFrame::SharedResult(result) => match result.end {
            SeatEnd::Finished(end) => ReportedEnd {
                end,
                started: result.started_at,
                child: result.child,
            },
            other => panic!("expected a finished shared run, got {other:?}"),
        },
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// Serve one begun run in a child of `kind` whose host core stops as `stop`
/// says; give the end of the serve, the reported end of the run, and the
/// task id.
async fn serve_with_core(
    kind: ServedKind,
    stop: CoreStop,
    log: &BodyLog,
) -> (TaskServeEnd, ReportedEnd, Uuid) {
    let (task_id, begun_at) = begun_attempt();
    let switch = match stop {
        CoreStop::BeforeTheStart => CoreSwitch::stopped(),
        CoreStop::DuringTheBody | CoreStop::Never => CoreSwitch::running(),
    };
    let body = StopsTheCore {
        log: log.clone(),
        switch: switch.clone(),
        stop,
    };
    let run = RunRef {
        dispatch: dispatch(11),
        task_id,
    };
    let (task, frame) = match kind {
        ServedKind::Isolated => (
            async_task(body),
            ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            },
        ),
        ServedKind::SharedAsync => (
            async_task(body),
            ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, async_work(LONG_TIMEOUT_MICROS)),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            },
        ),
        ServedKind::SharedThread => (
            blocking_task(body),
            ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, thread_work(LONG_TIMEOUT_MICROS)),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            },
        ),
    };
    let (context, mut child) = context_with_core(task, switch.watch());
    let (parent, mut frames) = mpsc::channel(16);
    let serve = async {
        match kind {
            ServedKind::Isolated => serve_isolated(context, &mut frames).await,
            ServedKind::SharedAsync => {
                let watch = PollWatch::without_thread(Instant::now());
                serve_shared_async(context, watch, &mut frames, 2).await
            }
            ServedKind::SharedThread => {
                serve_shared_thread(context, &mut frames, 2, seat_threads_for_test(2)).await
            }
        }
    };
    let script = async {
        parent.send(frame).await.expect("the serve loop reads");
        let ended = child.next().await;
        match stop {
            CoreStop::Never => parent
                .send(ParentFrame::Stop)
                .await
                .expect("the serve loop reads"),
            CoreStop::BeforeTheStart | CoreStop::DuringTheBody => {}
        }
        ended
    };
    let (end, ended) = tokio::join!(serve, script);
    (end, reported_end(ended), task_id)
}

/// A stopped host core refuses the body: no body runs, worker failure with
/// `ends_itself`, and the serve ends.
async fn a_stopped_host_core_refuses_the_start(kind: ServedKind) {
    let log = BodyLog::default();
    let (end, reported, _task_id) = serve_with_core(kind, CoreStop::BeforeTheStart, &log).await;

    // Another test of this process can have begun a body.
    assert!(
        matches!(end, TaskServeEnd::CoreStopped(_)),
        "{kind:?}: {end:?}"
    );
    assert!(
        matches!(reported.end, RunEnd::WorkerFailure(_)),
        "{kind:?}: {reported:?}"
    );
    assert!(
        matches!(reported.started, AttemptStart::Reported { .. }),
        "{kind:?}"
    );
    assert_eq!(reported.child, ChildAfterFrame::EndsItself, "{kind:?}");
    assert_eq!(log.starts(), 0, "{kind:?}");
}

/// A host core that stops during the body keeps the body's result and ends
/// the child after the frame.
async fn a_host_core_stopped_in_the_body_keeps_the_result(kind: ServedKind) {
    let log = BodyLog::default();
    let (end, reported, _task_id) = serve_with_core(kind, CoreStop::DuringTheBody, &log).await;

    assert_eq!(
        end,
        TaskServeEnd::CoreStopped(BodyInProcess::OneBegan),
        "{kind:?}"
    );
    assert!(
        matches!(reported.end, RunEnd::Result(_)),
        "{kind:?}: {reported:?}"
    );
    assert!(
        matches!(reported.started, AttemptStart::Reported { .. }),
        "{kind:?}"
    );
    assert_eq!(reported.child, ChildAfterFrame::EndsItself, "{kind:?}");
    assert_eq!(log.starts(), 1, "{kind:?}");
}

/// A running host core serves on: `serves_on`, and the stop frame ends the
/// serve.
async fn a_running_host_core_serves_on(kind: ServedKind) {
    let log = BodyLog::default();
    let (end, reported, _task_id) = serve_with_core(kind, CoreStop::Never, &log).await;

    assert_eq!(end, TaskServeEnd::Stopped, "{kind:?}");
    assert!(
        matches!(reported.end, RunEnd::Result(_)),
        "{kind:?}: {reported:?}"
    );
    assert_eq!(reported.child, ChildAfterFrame::ServesOn, "{kind:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_with_a_stopped_host_core_refuses_the_start() {
    a_stopped_host_core_refuses_the_start(ServedKind::Isolated).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_child_with_a_stopped_host_core_refuses_the_start() {
    a_stopped_host_core_refuses_the_start(ServedKind::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_child_with_a_stopped_host_core_refuses_the_start() {
    a_stopped_host_core_refuses_the_start(ServedKind::SharedThread).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_ends_after_the_body_when_its_host_core_stopped() {
    a_host_core_stopped_in_the_body_keeps_the_result(ServedKind::Isolated).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_child_ends_after_the_body_when_its_host_core_stopped() {
    a_host_core_stopped_in_the_body_keeps_the_result(ServedKind::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_child_ends_after_the_body_when_its_host_core_stopped() {
    a_host_core_stopped_in_the_body_keeps_the_result(ServedKind::SharedThread).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_with_a_running_host_core_serves_on() {
    a_running_host_core_serves_on(ServedKind::Isolated).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_child_with_a_running_host_core_serves_on() {
    a_running_host_core_serves_on(ServedKind::SharedAsync).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_child_with_a_running_host_core_serves_on() {
    a_running_host_core_serves_on(ServedKind::SharedThread).await;
}

/// An async body that hands host-held work to a plain OS thread, which ends
/// it after [`HOST_WORK_END_DELAY`], stops the host core, and returns: the
/// work is left.
struct LeavesWorkAndStopsTheCore {
    log: BodyLog,
    switch: CoreSwitch,
}

impl AsyncTaskFn for LeavesWorkAndStopsTheCore {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let work = register_host_work();
            let _host = std::thread::spawn(move || {
                std::thread::sleep(HOST_WORK_END_DELAY);
                work.end();
            });
            self.log.note_start();
            self.switch.stop();
            returns_one()
        })
    }
}

/// An isolated body that left work and stopped the host core: the work
/// ends in the grace, `left_work_ended` goes out, and the serve ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_ends_after_its_left_work_when_its_host_core_stopped() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let switch = CoreSwitch::running();
    let task = async_task(LeavesWorkAndStopsTheCore {
        log: log.clone(),
        switch: switch.clone(),
    });
    let (context, mut child) = context_with_core(task, switch.watch());
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_isolated(context, &mut frames);
    let script = async {
        parent
            .send(ParentFrame::Run {
                run: run_frame(task_id, begun_at),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        (child.next().await, child.next().await)
    };
    let (end, (returned, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::CoreStopped(BodyInProcess::OneBegan));
    match returned {
        ChildFrame::BodyReturned(frame) => assert_eq!(frame.task_id, task_id),
        other => panic!("expected body_returned, got {other:?}"),
    }
    match ended {
        ChildFrame::LeftWorkEnded(frame) => assert_eq!(frame.end, LeftWorkEnd::InGrace),
        other => panic!("expected left_work_ended, got {other:?}"),
    }
    assert_eq!(log.starts(), 1);
}

/// A blocking body that reads no cancel state and returns only when the test
/// lets it.
struct HangsUntilReleased {
    log: BodyLog,
    released: Arc<std::sync::atomic::AtomicBool>,
}

impl BlockingTaskFn for HangsUntilReleased {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        self.log.note_start();
        while !self.released.load(Ordering::Acquire) {
            std::thread::sleep(STATE_POLL_INTERVAL);
        }
        returns_one()
    }
}

/// A shared thread body gets the operator cancel and does not return. Then its
/// deadline passes. The child reports the deadline after `cancel_fired`, as
/// the stop report rules of the parent expect of a thread run (`CancelReported`
/// and `deadline_fired` give `CancelDeadlineReported`): only that report tells
/// the parent that the run has no time left. When the body returns after that,
/// the run still ends cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_body_that_does_not_return_after_a_cancel_reports_its_deadline() {
    let (task_id, begun_at) = begun_attempt();
    let log = BodyLog::default();
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let body = HangsUntilReleased {
        log: log.clone(),
        released: Arc::clone(&released),
    };
    let (context, mut child) = context_with(blocking_task(body));
    let run = RunRef {
        dispatch: dispatch(6),
        task_id,
    };
    let (parent, mut frames) = mpsc::channel(16);
    let serve = serve_shared_thread(context, &mut frames, 2, seat_threads_for_test(2));
    let script = async {
        let work = thread_work(SHORT_TIMEOUT_MICROS);
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        log.until_started().await;
        parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: CancelRunCause::Operator,
            })
            .await
            .expect("the serve loop reads");
        let fired = child.next().await;
        // Five times the timeout of the run: its deadline is long past.
        let past_the_deadline = Duration::from_micros(SHORT_TIMEOUT_MICROS * 5);
        let after_the_deadline = tokio::time::timeout(past_the_deadline, child.frames.recv()).await;
        released.store(true, Ordering::Release);
        let ended = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (fired, after_the_deadline, ended)
    };
    let (end, (fired, after_the_deadline, ended)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped);
    assert_eq!(fired, ChildFrame::CancelFired(run));
    match after_the_deadline {
        Ok(Some(frame)) => assert_eq!(frame, ChildFrame::DeadlineFired(run)),
        Ok(None) => panic!("the frame reader ended"),
        Err(_elapsed) => panic!(
            "the body hung for five times its timeout after cancel_fired, and the child sent \
             no frame: the parent learns of no deadline"
        ),
    }
    match ended {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.end, SeatEnd::Cancelled(CancelledBody::Ran));
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
}
