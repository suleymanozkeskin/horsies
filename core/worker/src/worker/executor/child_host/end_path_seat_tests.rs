//! The end path of a run on a seat of a shared Rust child, on the test
//! database: the latch at the return of the body, the stop rule, and the
//! progress frames. The bodies of these tests call the latch and the work
//! step as the end path of a client does; the cancel tests of the child host
//! hold the other seat paths.
//!
//! The test database comes from `PERENNIAL_TEST_DATABASE_URL`, with the prefix
//! `PERENNIAL_TEST_DATABASE_PREFIX` = `perennial_test_childend_`.
//!
//! A test never waits for a time to pass: the body holds at a point until
//! the test, which reads the frames of the child in order, lets it go. The
//! frames that the child writes in between are the evidence.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use tokio::sync::{mpsc, Notify};
use uuid::Uuid;

use super::body_scope::{BodyOutcome, BodyRun, BodyRunKey, BodyScope, BodySpans};
use super::cancel_tests::{
    async_task, async_work_with_grace, begun_attempt, blocking_task, context_with, dispatch,
    shared_probe, shared_run_frame, thread_work, until_the_frames_are_handled, ChildFrames,
    FRAME_READ_PAUSE, LONG_GRACE_MICROS, SHORT_TIMEOUT_MICROS,
};
use super::deadline_hold;
use super::run_work::{
    end_path_latch, end_path_step, enter_end_path, run_cancel_signal, CancelCause,
};
use super::seats::{
    seat_threads_for_test, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
};
use crate::worker::executor::protocol::{
    CancelRunCause, CancelTarget, CancelledBody, ChildFrame, ParentFrame, RunEnd, RunLease, RunRef,
    SeatEnd,
};
use perennial_core_durable::host::running_body::end_path::{EndPathEntry, EndPathStep};
use perennial_core_model::core::task::fn_trait::{
    AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask,
};
use perennial_core_model::core::task::ResultBlocks;

/// What the body of a test did at its end path.
#[derive(Clone, Default)]
struct EndPathLog {
    entries: Arc<Mutex<Vec<EndPathEntry>>>,
    steps: Arc<Mutex<Vec<EndPathStep>>>,
    /// How often the body "encoded": it counts one for each latch that
    /// answered `Latched`.
    encodes: Arc<AtomicU32>,
    /// Notified when the body started, and when its latch answered `Latched`.
    /// A notice that comes before the wait is kept.
    started: Arc<Notify>,
    entered: Arc<Notify>,
}

impl EndPathLog {
    /// Enter the end path as a client does, and note the answer.
    fn enter(&self) -> EndPathEntry {
        self.note(enter_end_path().expect("a body enters the end path of its run"))
    }

    /// Note the answer of the latch, and count an encode when it is
    /// `Latched`.
    fn note(&self, entry: EndPathEntry) -> EndPathEntry {
        match entry {
            EndPathEntry::Latched => {
                let _earlier = self.encodes.fetch_add(1, Ordering::AcqRel);
                self.entered.notify_one();
            }
            EndPathEntry::AlreadyStopped { .. } => {}
        }
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(entry);
        entry
    }

    /// One block of work: add one, and note the answer.
    fn step(&self) -> EndPathStep {
        let step = end_path_step(1).expect("a body steps in its run");
        self.note_step(step);
        step
    }

    fn note_step(&self, step: EndPathStep) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(step);
    }

    fn entries(&self) -> Vec<EndPathEntry> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn steps(&self) -> Vec<EndPathStep> {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn encodes(&self) -> u32 {
        self.encodes.load(Ordering::Acquire)
    }
}

fn returns_one() -> RawTaskResult {
    RawTaskResult::Ok(ResultBlocks::from_vec(b"1".to_vec()))
}

/// The release points of an async body: the test sends one unit to let the
/// body go on.
type AsyncRelease = Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<()>>>;

fn async_release() -> (mpsc::UnboundedSender<()>, AsyncRelease) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (sender, Arc::new(tokio::sync::Mutex::new(receiver)))
}

async fn released(release: &AsyncRelease) {
    release
        .lock()
        .await
        .recv()
        .await
        .expect("the test lets the body go on");
}

/// The release points of a blocking body.
type ThreadRelease = Arc<Mutex<std_mpsc::Receiver<()>>>;

fn thread_release() -> (std_mpsc::Sender<()>, ThreadRelease) {
    let (sender, receiver) = std_mpsc::channel();
    (sender, Arc::new(Mutex::new(receiver)))
}

fn thread_released(release: &ThreadRelease) {
    release
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .recv()
        .expect("the test lets the body go on");
}

/// An async body that waits before it enters the end path, until the test
/// lets it go; it counts an encode when the latch answers `Latched`.
struct HoldsBeforeTheLatch {
    log: EndPathLog,
    release: AsyncRelease,
}

impl AsyncTaskFn for HoldsBeforeTheLatch {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.log.started.notify_one();
            released(&self.release).await;
            let _entry = self.log.enter();
            returns_one()
        })
    }
}

/// An async body that enters the end path at once, adds one unit of work,
/// adds another after the first release, and returns after the second.
struct WorksInItsEndPath {
    log: EndPathLog,
    grow: AsyncRelease,
    release: AsyncRelease,
}

impl AsyncTaskFn for WorksInItsEndPath {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let _entry = self.log.enter();
            let _first = self.log.step();
            released(&self.grow).await;
            let _second = self.log.step();
            released(&self.release).await;
            returns_one()
        })
    }
}

/// An async body that enters the end path, waits for the stop of its run,
/// and takes one more block of work: the block finds the stop.
struct SeesTheStopInItsEndPath {
    log: EndPathLog,
}

impl AsyncTaskFn for SeesTheStopInItsEndPath {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let _entry = self.log.enter();
            let signal = run_cancel_signal().expect("a body reads the signal of its run");
            signal.cancelled().await;
            let _step = self.log.step();
            returns_one()
        })
    }
}

/// A blocking body that waits before it enters the end path.
struct ThreadHoldsBeforeTheLatch {
    log: EndPathLog,
    release: ThreadRelease,
}

impl BlockingTaskFn for ThreadHoldsBeforeTheLatch {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        self.log.started.notify_one();
        thread_released(&self.release);
        let _entry = self.log.enter();
        returns_one()
    }
}

/// A blocking body with the script of [`WorksInItsEndPath`].
struct ThreadWorksInItsEndPath {
    log: EndPathLog,
    grow: ThreadRelease,
    release: ThreadRelease,
}

impl ThreadWorksInItsEndPath {
    fn work_until_released(&self) -> RawTaskResult {
        let _first = self.log.step();
        thread_released(&self.grow);
        let _second = self.log.step();
        thread_released(&self.release);
        returns_one()
    }
}

impl BlockingTaskFn for ThreadWorksInItsEndPath {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        let _entry = self.log.enter();
        self.work_until_released()
    }
}

/// A blocking body of a host that runs it on a thread of its own: the latch
/// is asked there, while the thread of the seat waits. Then the script of
/// [`WorksInItsEndPath`].
struct ReturnsOnAThreadOfItsHost(ThreadWorksInItsEndPath);

impl BlockingTaskFn for ReturnsOnAThreadOfItsHost {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        let Self(script) = self;
        let latch = end_path_latch().expect("the thread of the seat is in its run");
        let (entry, step) = std::thread::spawn(move || (latch.enter(), latch.step(1)))
            .join()
            .expect("the thread of the host ends");
        let _entry = script.log.note(entry);
        script.log.note_step(step);
        script.work_until_released()
    }
}

/// The pause between two blocks of work of a body that waits for its stop: it
/// keeps the log of its steps small.
const STEP_PAUSE: std::time::Duration = std::time::Duration::from_millis(1);

/// A blocking body that enters the end path, takes blocks of work until one
/// finds the stop of its run, and then waits for the test: its end path has
/// stopped, and the seat thread sends nothing before the body returns.
struct ThreadSeesTheStopInItsEndPath {
    log: EndPathLog,
    release: ThreadRelease,
}

impl BlockingTaskFn for ThreadSeesTheStopInItsEndPath {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        let _entry = self.log.enter();
        while let EndPathStep::Continue = self.log.step() {
            std::thread::sleep(STEP_PAUSE);
        }
        thread_released(&self.release);
        returns_one()
    }
}

/// What a script of a test sees of its seat: the parent's sender, the frames
/// of the child, and the run.
struct SeatScript {
    parent: mpsc::Sender<ParentFrame>,
    child: ChildFrames,
    run: RunRef,
}

impl SeatScript {
    async fn cancel(&self, cause: CancelRunCause) {
        self.parent
            .send(ParentFrame::CancelRun {
                target: CancelTarget::Shared(self.run),
                cause,
            })
            .await
            .expect("the serve loop reads");
    }
}

/// Which serve loop a test drives.
enum SeatKind {
    Async { grace_micros: u64 },
    Thread,
}

/// Serve one run of `task` on a seat, run `script` against it, then stop the
/// child. The database row is removed at the end.
async fn with_seat<T, F, Fut>(
    task: RegisteredTask,
    kind: SeatKind,
    timeout_micros: u64,
    script: F,
) -> T
where
    F: FnOnce(SeatScript) -> Fut,
    Fut: Future<Output = T>,
{
    with_seat_in_scope(task, kind, timeout_micros, BodyScope::NoScope, script).await
}

/// [`with_seat`] with `scope` as the body scope of the child.
async fn with_seat_in_scope<T, F, Fut>(
    task: RegisteredTask,
    kind: SeatKind,
    timeout_micros: u64,
    scope: BodyScope,
    script: F,
) -> T
where
    F: FnOnce(SeatScript) -> Fut,
    Fut: Future<Output = T>,
{
    with_seat_prepared(
        task,
        kind,
        timeout_micros,
        scope,
        |_task_id| (),
        |seat, ()| script(seat),
    )
    .await
}

/// [`with_seat_in_scope`] with `prepare`, which runs with the task id of the
/// run before the run is sent, and whose value goes to `script`. The value
/// drops after the run ends.
async fn with_seat_prepared<T, P, G, F, Fut>(
    task: RegisteredTask,
    kind: SeatKind,
    timeout_micros: u64,
    scope: BodyScope,
    prepare: G,
    script: F,
) -> T
where
    G: FnOnce(Uuid) -> P,
    F: FnOnce(SeatScript, P) -> Fut,
    Fut: Future<Output = T>,
{
    let (task_id, begun_at) = begun_attempt();
    let (mut context, child) = context_with(task);
    context.body_scope = scope;
    let run = RunRef {
        dispatch: dispatch(1),
        task_id,
    };
    let work = match &kind {
        SeatKind::Async { grace_micros } => async_work_with_grace(timeout_micros, *grace_micros),
        SeatKind::Thread => thread_work(timeout_micros),
    };
    let prepared = prepare(task_id);
    let (parent, mut frames) = mpsc::channel(16);
    let script_parent = parent.clone();
    let driver = async move {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(run, begun_at, work),
                run_lease: RunLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let value = script(
            SeatScript {
                parent: script_parent,
                child,
                run,
            },
            prepared,
        )
        .await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        value
    };
    let (end, value) = match kind {
        SeatKind::Async { .. } => {
            let serve = serve_shared_async(
                context,
                PollWatch::without_thread(Instant::now()),
                &mut frames,
                2,
            );
            tokio::join!(serve, driver)
        }
        SeatKind::Thread => {
            let serve = serve_shared_thread(context, &mut frames, 2, seat_threads_for_test(2));
            tokio::join!(serve, driver)
        }
    };
    assert_eq!(end, TaskServeEnd::Stopped);
    value
}

/// The counts of an `end_progress` frame; any other frame fails the test.
fn work_of(frame: ChildFrame, run: RunRef) -> u64 {
    match frame {
        ChildFrame::EndProgress(progress) => {
            assert_eq!(progress.run, run);
            progress.work.get()
        }
        other => panic!("expected a progress frame, got {other:?}"),
    }
}

/// The result of the run, which `frame` must be.
fn finished_with_a_result(frame: ChildFrame, run: RunRef) {
    match frame {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, run);
            assert!(
                matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))),
                "the end of the run is its result, got {:?}",
                result.end
            );
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// The end of the run, which `frame` must be, with `end`.
fn ended_with(frame: ChildFrame, run: RunRef, end: &SeatEnd) {
    match frame {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, run);
            assert_eq!(&result.end, end);
        }
        other => panic!("expected the end of the run, got {other:?}"),
    }
}

/// Latch, async: the deadline passes while the end path runs, and the result
/// is kept: the frames are two progress frames and the result, with no
/// `deadline_fired`. The second progress frame comes two intervals after the
/// latch, after the one-second deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_after_the_return_of_an_async_body_keeps_the_result() {
    let log = EndPathLog::default();
    let (grow, grow_receiver) = async_release();
    let (release, release_receiver) = async_release();
    let task = async_task(WorksInItsEndPath {
        log: log.clone(),
        grow: grow_receiver,
        release: release_receiver,
    });
    let kind = SeatKind::Async {
        grace_micros: LONG_GRACE_MICROS,
    };
    with_seat(task, kind, SHORT_TIMEOUT_MICROS, |mut seat| async move {
        let first = work_of(seat.child.next().await, seat.run);
        grow.send(()).expect("the body waits for the release");
        let second = work_of(seat.child.next().await, seat.run);
        release.send(()).expect("the body waits for the release");
        finished_with_a_result(seat.child.next().await, seat.run);
        assert!(first >= 1 && second > first, "{first} then {second}");
    })
    .await;
    assert_eq!(log.entries(), vec![EndPathEntry::Latched]);
}

/// Latch, thread gate: the same for a thread run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_after_the_return_of_a_thread_body_keeps_the_result() {
    let _log = a_thread_run_keeps_its_result_past_the_deadline(blocking_task).await;
}

/// Latch, thread gate, asked from a thread of the host.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_after_the_return_of_a_body_on_a_thread_of_its_host_keeps_the_result() {
    let log = a_thread_run_keeps_its_result_past_the_deadline(|script| {
        blocking_task(ReturnsOnAThreadOfItsHost(script))
    })
    .await;
    assert_eq!(
        log.steps(),
        vec![EndPathStep::Continue; 3],
        "one step on the thread of the host, two on the thread of the seat"
    );
}

async fn a_thread_run_keeps_its_result_past_the_deadline(
    task_of: impl FnOnce(ThreadWorksInItsEndPath) -> RegisteredTask,
) -> EndPathLog {
    let log = EndPathLog::default();
    let (grow, grow_receiver) = thread_release();
    let (release, release_receiver) = thread_release();
    let task = task_of(ThreadWorksInItsEndPath {
        log: log.clone(),
        grow: grow_receiver,
        release: release_receiver,
    });
    with_seat(
        task,
        SeatKind::Thread,
        SHORT_TIMEOUT_MICROS,
        |mut seat| async move {
            let first = work_of(seat.child.next().await, seat.run);
            grow.send(()).expect("the body waits for the release");
            let second = work_of(seat.child.next().await, seat.run);
            release.send(()).expect("the body waits for the release");
            finished_with_a_result(seat.child.next().await, seat.run);
            assert!(first >= 1 && second > first, "{first} then {second}");
        },
    )
    .await;
    assert_eq!(log.entries(), vec![EndPathEntry::Latched]);
    log
}

/// Latch lost, async, deadline: the deadline fires while the body is held
/// just before its latch. The latch answers `AlreadyStopped` with the
/// deadline: no encode, no progress frame; `deadline_fired`, then the end
/// timed out, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_body_that_the_deadline_beat_to_the_latch_does_not_encode() {
    let log = EndPathLog::default();
    let (release, release_receiver) = async_release();
    let task = async_task(HoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    let kind = SeatKind::Async {
        grace_micros: LONG_GRACE_MICROS,
    };
    with_seat(task, kind, SHORT_TIMEOUT_MICROS, |mut seat| async move {
        assert_eq!(seat.child.next().await, ChildFrame::DeadlineFired(seat.run));
        release.send(()).expect("the body waits for the release");
        ended_with(seat.child.next().await, seat.run, &SeatEnd::TimedOut);
    })
    .await;
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::Deadline
        }]
    );
    assert_eq!(log.encodes(), 0);
}

/// Latch lost, async, operator cancel: `AlreadyStopped` with the operator
/// cause; `cancel_fired`, then the end cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_body_that_an_operator_cancel_beat_to_the_latch_does_not_encode() {
    let log = EndPathLog::default();
    let (release, release_receiver) = async_release();
    let task = async_task(HoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    let kind = SeatKind::Async {
        grace_micros: LONG_GRACE_MICROS,
    };
    let started = Arc::clone(&log.started);
    with_seat(task, kind, 600_000_000, |mut seat| async move {
        started.notified().await;
        seat.cancel(CancelRunCause::Operator).await;
        assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
        release.send(()).expect("the body waits for the release");
        ended_with(
            seat.child.next().await,
            seat.run,
            &SeatEnd::Cancelled(CancelledBody::Ran),
        );
    })
    .await;
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::Operator
        }]
    );
    assert_eq!(log.encodes(), 0);
}

/// Latch lost, async, lost claim: `AlreadyStopped` with the lost-claim cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_async_body_that_a_lost_claim_beat_to_the_latch_does_not_encode() {
    let log = EndPathLog::default();
    let (release, release_receiver) = async_release();
    let task = async_task(HoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    let kind = SeatKind::Async {
        grace_micros: LONG_GRACE_MICROS,
    };
    let started = Arc::clone(&log.started);
    with_seat(task, kind, 600_000_000, |mut seat| async move {
        started.notified().await;
        seat.cancel(CancelRunCause::ClaimLost).await;
        assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
        release.send(()).expect("the body waits for the release");
        ended_with(
            seat.child.next().await,
            seat.run,
            &SeatEnd::Cancelled(CancelledBody::Ran),
        );
    })
    .await;
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::ClaimLost
        }]
    );
    assert_eq!(log.encodes(), 0);
}

/// Latch lost, thread, deadline: the gate answers `AlreadyStopped` with the
/// deadline; no encode, no progress frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_body_that_the_deadline_beat_to_the_latch_does_not_encode() {
    let log = EndPathLog::default();
    let (release, release_receiver) = thread_release();
    let task = blocking_task(ThreadHoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    with_seat(
        task,
        SeatKind::Thread,
        SHORT_TIMEOUT_MICROS,
        |mut seat| async move {
            assert_eq!(seat.child.next().await, ChildFrame::DeadlineFired(seat.run));
            release.send(()).expect("the body waits for the release");
            ended_with(seat.child.next().await, seat.run, &SeatEnd::TimedOut);
        },
    )
    .await;
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::Deadline
        }]
    );
    assert_eq!(log.encodes(), 0);
}

/// Latch lost, thread, deadline, with `deadline_fired` not queued yet: the
/// deadline task won the gate and waits at a hold, installed before the run
/// starts, before its frame. The body returns and its latch answers
/// `AlreadyStopped`. The end of the run waits for the deadline task, so the
/// span of the body stays open while the hold is held, and `deadline_fired`
/// is the first frame once it is released; the end follows it. A seat thread
/// that does not wait closes the span at once, in memory, with no database
/// round trip before: the test fails on that close, whatever time the
/// database write after it takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_run_whose_deadline_frame_is_not_queued_yet_ends_after_that_frame() {
    let log = EndPathLog::default();
    let (release, release_receiver) = thread_release();
    let task = blocking_task(ThreadHoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    let spans = Arc::new(RecordedSpanEnds::default());
    let scope = BodyScope::Spans(Arc::<RecordedSpanEnds>::clone(&spans));
    let script_spans = Arc::clone(&spans);
    with_seat_prepared(
        task,
        SeatKind::Thread,
        SHORT_TIMEOUT_MICROS,
        scope,
        deadline_hold::install,
        |mut seat, hold| async move {
            hold.reached().await;
            release.send(()).expect("the body waits for the release");
            let closed =
                tokio::time::timeout(FRAME_READ_PAUSE, script_spans.closed.notified()).await;
            assert!(
                closed.is_err(),
                "the span of the body closed ({:?}) while the deadline frame was not queued",
                script_spans.ends()
            );
            hold.release();
            assert_eq!(seat.child.next().await, ChildFrame::DeadlineFired(seat.run));
            ended_with(seat.child.next().await, seat.run, &SeatEnd::TimedOut);
        },
    )
    .await;
    assert_eq!(spans.ends().len(), 1);
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::Deadline
        }]
    );
}

/// Latch lost, thread, operator cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_body_that_an_operator_cancel_beat_to_the_latch_does_not_encode() {
    let log = EndPathLog::default();
    let (release, release_receiver) = thread_release();
    let task = blocking_task(ThreadHoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    let started = Arc::clone(&log.started);
    with_seat(task, SeatKind::Thread, 600_000_000, |mut seat| async move {
        started.notified().await;
        seat.cancel(CancelRunCause::Operator).await;
        assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
        release.send(()).expect("the body waits for the release");
        ended_with(
            seat.child.next().await,
            seat.run,
            &SeatEnd::Cancelled(CancelledBody::Ran),
        );
    })
    .await;
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::Operator
        }]
    );
    assert_eq!(log.encodes(), 0);
}

/// Latch lost, thread, lost claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_body_that_a_lost_claim_beat_to_the_latch_does_not_encode() {
    let log = EndPathLog::default();
    let (release, release_receiver) = thread_release();
    let task = blocking_task(ThreadHoldsBeforeTheLatch {
        log: log.clone(),
        release: release_receiver,
    });
    let started = Arc::clone(&log.started);
    with_seat(task, SeatKind::Thread, 600_000_000, |mut seat| async move {
        started.notified().await;
        seat.cancel(CancelRunCause::ClaimLost).await;
        assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
        release.send(()).expect("the body waits for the release");
        ended_with(
            seat.child.next().await,
            seat.run,
            &SeatEnd::Cancelled(CancelledBody::Ran),
        );
    })
    .await;
    assert_eq!(
        log.entries(),
        vec![EndPathEntry::AlreadyStopped {
            cause: CancelCause::ClaimLost
        }]
    );
    assert_eq!(log.encodes(), 0);
}

/// An operator cancel during an async end path: `cancel_fired` goes out at
/// once, the next block of work finds the stop, and the end is cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_cancel_in_an_async_end_path_reports_at_once_and_stops_the_next_block() {
    let log = EndPathLog::default();
    let task = async_task(SeesTheStopInItsEndPath { log: log.clone() });
    let kind = SeatKind::Async {
        grace_micros: LONG_GRACE_MICROS,
    };
    let entered = Arc::clone(&log.entered);
    with_seat(task, kind, 600_000_000, |mut seat| async move {
        entered.notified().await;
        seat.cancel(CancelRunCause::Operator).await;
        assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
        ended_with(
            seat.child.next().await,
            seat.run,
            &SeatEnd::Cancelled(CancelledBody::Ran),
        );
    })
    .await;
    assert_eq!(log.entries(), vec![EndPathEntry::Latched]);
    assert_eq!(
        log.steps(),
        vec![EndPathStep::Stopped {
            cause: CancelCause::Operator
        }]
    );
}

/// A lost claim during a thread end path: nothing goes out while the end
/// path runs; once the end path stopped, `cancel_fired` goes out, then the
/// cancelled end. The parent reads the cause of the end from its own
/// `cancel_run`; the body reads it from its block of work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_claim_in_a_thread_end_path_reports_after_the_end_path_stopped() {
    let log = EndPathLog::default();
    let (release, release_receiver) = thread_release();
    let task = blocking_task(ThreadSeesTheStopInItsEndPath {
        log: log.clone(),
        release: release_receiver,
    });
    let entered = Arc::clone(&log.entered);
    with_seat(task, SeatKind::Thread, 600_000_000, |mut seat| async move {
        entered.notified().await;
        seat.cancel(CancelRunCause::ClaimLost).await;
        until_the_frames_are_handled(&seat.parent, shared_probe()).await;
        seat.child.none_within(FRAME_READ_PAUSE).await;
        release.send(()).expect("the body waits for the release");
        assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
        ended_with(
            seat.child.next().await,
            seat.run,
            &SeatEnd::Cancelled(CancelledBody::Ran),
        );
    })
    .await;
    assert_eq!(log.entries(), vec![EndPathEntry::Latched]);
    assert_eq!(
        log.steps().last(),
        Some(&EndPathStep::Stopped {
            cause: CancelCause::ClaimLost
        })
    );
}

/// Records how each body ended: the outcome that the host gives to the close
/// of the span of the run.
#[derive(Default)]
struct RecordedSpanEnds {
    ends: Mutex<Vec<String>>,
    /// Notified at each close. A notice that comes before the wait is kept.
    closed: Notify,
}

impl RecordedSpanEnds {
    fn ends(&self) -> Vec<String> {
        self.ends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl BodySpans for RecordedSpanEnds {
    fn open(&self, _run: &BodyRun<'_>) -> tracing::Span {
        tracing::Span::none()
    }

    fn close(&self, _run: BodyRunKey, _span: &tracing::Span, end: &BodyOutcome<'_>) {
        self.ends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("{end:?}"));
        self.closed.notify_one();
    }
}

/// A lost claim during a thread end path: the end of the attempt is the lost
/// claim. The span of the body closes with `ClaimLost`, once, and the frames
/// are `cancel_fired`, then the cancelled end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_claim_in_a_thread_end_path_ends_the_attempt_with_claim_lost() {
    let log = EndPathLog::default();
    let (release, release_receiver) = thread_release();
    let task = blocking_task(ThreadSeesTheStopInItsEndPath {
        log: log.clone(),
        release: release_receiver,
    });
    let spans = Arc::new(RecordedSpanEnds::default());
    let scope = BodyScope::Spans(Arc::<RecordedSpanEnds>::clone(&spans));
    let entered = Arc::clone(&log.entered);
    with_seat_in_scope(
        task,
        SeatKind::Thread,
        600_000_000,
        scope,
        |mut seat| async move {
            entered.notified().await;
            seat.cancel(CancelRunCause::ClaimLost).await;
            until_the_frames_are_handled(&seat.parent, shared_probe()).await;
            release.send(()).expect("the body waits for the release");
            assert_eq!(seat.child.next().await, ChildFrame::CancelFired(seat.run));
            ended_with(
                seat.child.next().await,
                seat.run,
                &SeatEnd::Cancelled(CancelledBody::Ran),
            );
        },
    )
    .await;
    assert_eq!(spans.ends(), vec!["ClaimLost".to_owned()]);
}
