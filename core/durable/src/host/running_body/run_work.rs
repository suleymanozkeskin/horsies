//! The work of one run in a Rust child: its async body and the work the
//! body starts with [`spawn_in_run`] (Python: the asyncio tasks that carry
//! the run's mark, `core/worker/run_mark.py`).
//!
//! Work that a body starts with plain `tokio::spawn` is not tracked. Work
//! started with [`spawn_in_run`] belongs to the run: the child counts it as
//! work the run left when its body returns, waits for it, cancels it in
//! rounds, and reports what did not stop, as a Python child does with the
//! tasks of its loop. Work that it starts in turn belongs to the same run.
//!
//! In a shared async child each poll of the body and of each piece of work
//! is timed under its run ([`RunPolls`]), so the poll watch reports a poll
//! that holds a runtime thread with that run as the culprit (Python: the
//! loop watchdog names the run of the mark that the blocking code carries).
//! The poll in which a body's result is encoded is not timed ([`in_end_path`]):
//! the encode is Perennial's work, not task code.
//!
//! Each run has one cancel signal ([`run_cancel_signal`]) and its cause
//! ([`run_cancel_state`]). It fires at most once, with the first cause:
//!
//! - [`CancelCause::Operator`] in every child kind, when the parent sends
//!   `cancel_run` for the run with the cause `operator`: an operator
//!   cancelled the task with the policy `INCLUDE_RUNNING`. The run ends
//!   cancelled when its body ended or its child is gone.
//! - [`CancelCause::ClaimLost`] in every child kind, when the parent sends
//!   `cancel_run` for the run with the cause `claim_lost`: recovery or
//!   another claim took the task, and the writes of the run are refused.
//! - [`CancelCause::Deadline`] in every child kind at the run's deadline. The
//!   parent holds the deadline of an isolated run: it sends `cancel_run` with
//!   the cause `timeout`, and kills the child of a run that did not end within
//!   the cancel grace of the task.
//!
//! In a shared async child the body and its work then have the run's cancel
//! grace to end before the child drops them (Python: the cancel of the task,
//! then the second cancel after the grace).
//!
//! Each run has one set of attempt facts ([`run_task_attempt`]): the task id,
//! the attempt number and the retry budget of its run frame. Its fencing
//! token ([`run_fencing_token`]) is the task id and the attempt number. The async body and the work it
//! starts with [`spawn_in_run`] read the token and the signal from the run;
//! a blocking body reads them from its thread, which [`in_blocking_run`]
//! marks while the body runs.
//!
//! The code of a wake-up (its durable body and the calls of its context, or
//! its graph builder) has a scope of the same kind (`wake_up_body_scope.rs`).
//! The work of that code belongs to its wake-up, as the work of a task body
//! belongs to its run. That code is no attempt: [`run_task_attempt`] and
//! [`run_fencing_token`] refuse in it, and no stop fires its cancel signal.
//!
//! A host program that runs task code outside the Rust runtime (for example
//! a JavaScript event loop) takes the handle of the run in the async body
//! ([`current_run`]) and keeps it. Any thread may use the handle to register
//! host-held work ([`RunHandle::register_host_work`]): a piece of work that
//! the host runs and that the child cannot drop. It counts toward
//! [`MAX_RUN_WORK`] and is in the left-work and stuck reports like work of
//! [`spawn_in_run`]. A cancel round does not remove it: the round asks the
//! host to stop it ([`HostWork::stop_requested`], with a [`WorkStopCause`]),
//! and the piece stays in the run until the host ends it ([`HostWork::end`],
//! or a drop of the [`HostWork`]). A piece that is alive after the rounds is
//! stuck, and the run keeps its seat until the piece ends or the parent
//! kills the child, as for a Python task that survives its cancels. The
//! poll watch does not time host-held work: its code runs on the host's own
//! loop.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::num::{NonZeroU32, NonZeroU64};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::body_time::{BodyTimeLimit, HostWait, HostWaits, LimitStep, SeatStart};
use super::end_path::{
    BlockingLatch, EndPathEntry, EndPathRefused, EndPathStep, EndWork, END_WORK_BOUND,
};
use super::host_seat::HostSeatReport;
use super::latch_watcher::LatchWatcher;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::reported_work::{
    BlockedWhere, LeftoverName, LoopHoldsTasks, StuckWork, MAX_LEFTOVER_TASK_NAMES,
};
use perennial_core_model::core::task::fencing::{
    AttemptPlace, FencingToken, FencingTokenRefused, TaskAttempt, TaskAttemptRefused,
};
use perennial_core_model::own_frame::EntryFuture;

/// The most pieces of work one run holds alive at once.
pub const MAX_RUN_WORK: usize = 10_000;

/// The rounds of aborts after the first one, for work that must stop
/// (Python `EXTRA_CANCEL_ROUNDS`).
pub const EXTRA_CANCEL_ROUNDS: u32 = 2;
/// The time between two rounds, and from the last round to the stuck check
/// (Python `CANCEL_ROUND_INTERVAL_S`). Three intervals make the
/// protocol's `STUCK_REPORT_DELAY`.
pub const CANCEL_ROUND_INTERVAL: Duration = Duration::from_millis(100);

tokio::task_local! {
    static RUN_SCOPE: RunScope;
}

/// Whether the calling thread runs a blocking body, and the fencing token and
/// the cancel signal of its run.
#[derive(Clone)]
enum BlockingRun {
    NoRun,
    Run {
        attempt: TaskAttempt,
        cancel: RunCancelSignal,
        latch: BlockingLatch,
    },
}

thread_local! {
    /// Set while this thread runs the body of a blocking task.
    static BLOCKING_RUN: RefCell<BlockingRun> = const { RefCell::new(BlockingRun::NoRun) };
}

/// Run `body` with `token` as the fencing token and `cancel` as the cancel
/// signal of the calling thread, and `latch` as the latch of its end path.
/// The earlier value of the thread comes back when `body` ends, also when it
/// panics. No borrow of the thread value is held while `body` runs.
pub fn in_blocking_run<R>(
    attempt: TaskAttempt,
    cancel: RunCancelSignal,
    latch: BlockingLatch,
    body: impl FnOnce() -> R,
) -> R {
    struct Restore(Option<BlockingRun>);
    impl Drop for Restore {
        fn drop(&mut self) {
            if let Some(earlier) = self.0.take() {
                let _ended_run = BLOCKING_RUN.with(|run| run.replace(earlier));
            }
        }
    }
    let earlier = BLOCKING_RUN.with(|run| {
        run.replace(BlockingRun::Run {
            attempt,
            cancel,
            latch,
        })
    });
    let _restore = Restore(Some(earlier));
    body()
}

/// The run of the blocking body on the calling thread. Pure read.
fn blocking_run() -> BlockingRun {
    BLOCKING_RUN.with(|run| run.borrow().clone())
}

/// The fencing token of the current run, read by its async body, by work
/// that the body started with [`spawn_in_run`], or on the thread of its
/// blocking body. Every read in one run gives the same token. Pure read.
///
/// Work started with plain `tokio::spawn`, `spawn_blocking` from an async
/// body, and a thread that a blocking body starts have no run: read the
/// token in the body and pass it on.
///
/// Errors: [`FencingTokenRefused::NotInARun`], also in the code of a wake-up,
/// which is no attempt.
pub fn run_fencing_token() -> Result<FencingToken, FencingTokenRefused> {
    match run_task_attempt() {
        Ok(attempt) => Ok(attempt.fencing_token()),
        Err(TaskAttemptRefused::NotInARun) => Err(FencingTokenRefused::NotInARun),
    }
}

/// The attempt facts of the current run (task id, attempt number, retry
/// budget), read where [`run_fencing_token`] reads the token: by the async
/// body, by work that the body started with [`spawn_in_run`], or on the
/// thread of a blocking body. Every read in one run gives the same facts.
/// Pure read.
///
/// Errors: [`TaskAttemptRefused::NotInARun`], also in the code of a wake-up,
/// which is no attempt.
pub fn run_task_attempt() -> Result<TaskAttempt, TaskAttemptRefused> {
    match RUN_SCOPE.try_with(RunScope::attempt_facts) {
        Ok(facts) => facts,
        Err(_outside_async_run) => blocking_run_attempt(),
    }
}

/// The attempt facts of the blocking body that runs on the calling thread.
fn blocking_run_attempt() -> Result<TaskAttempt, TaskAttemptRefused> {
    match blocking_run() {
        BlockingRun::Run { attempt, .. } => Ok(attempt),
        BlockingRun::NoRun => Err(TaskAttemptRefused::NotInARun),
    }
}

/// One attempt of an inline step, on the seat of its wake-up
/// ([`WakeUpBodyScope::attempt`](super::wake_up_body_scope::WakeUpBodyScope::attempt)). Its body and
/// the work that the body starts belong to the attempt, as they belong to the
/// run of a task.
///
/// The attempt is over when nothing of it is alive. The drop of a body does
/// not end all of it: the body of a host program runs on the loop of the host,
/// and a blocking body on its thread. Both are host-held work
/// ([`RunHandle::register_host_work`]), alive until the host ends it.
pub struct InlineAttemptScope {
    scope: RunScope,
}

impl InlineAttemptScope {
    /// The scope of the attempt with the facts `attempt`: it holds no work,
    /// and its cancel signal has not fired.
    pub fn new(attempt: TaskAttempt) -> Self {
        Self {
            scope: RunScope::new(attempt),
        }
    }

    /// Runs `body` as the body of the attempt: it reads the attempt facts
    /// ([`run_task_attempt`]) and the cancel signal ([`run_cancel_signal`]).
    ///
    /// - A body that ended by itself: the work that it left runs on. That work
    ///   has the cancel grace of the task, and the end of the wake-up waits for
    ///   it.
    /// - A body that was stopped (the signal of the attempt fired, or this
    ///   future is dropped): the attempt takes no new work, and the first cancel
    ///   round asks the work alive to stop. The body itself is dropped after
    ///   that round, so a host that cancels its code at the drop counts one
    ///   cancel, not two.
    pub async fn run_body<F: Future>(&self, body: F) -> F::Output {
        let output = self.scope.run_code(body).await;
        match self.scope.cancel_state() {
            SignalState::Fired { cause: _ } => self.scope.stop_work(),
            SignalState::NotFired | SignalState::EndPath => {}
        }
        output
    }

    /// Fires the cancel signal of the attempt with `cause`, so its body and its
    /// work see the stop request. Gives what the fire did, as for a run: a
    /// signal that fired already keeps its first cause, and a deadline does not
    /// reach a body that returned ([`Fire::EndPath`]).
    pub fn fire(&self, cause: CancelCause) -> Fire {
        self.scope.fire_cancel(cause)
    }

    /// Completes when the body, which began at `begun_at`, had its whole `timeout`
    /// ([`BodyTimeLimit`]). The worker has no clock of an inline step, so the
    /// moves of the limit are told to nobody.
    pub(crate) async fn timeout_of_the_body(&self, timeout: Duration, begun_at: Instant) {
        let mut limit = BodyTimeLimit::new(self.scope.cancel_signal(), timeout, begun_at);
        loop {
            match limit.next().await {
                LimitStep::Passed => return,
                LimitStep::Moves { left: _ } => {}
            }
        }
    }

    /// Waits until nothing of the attempt is alive, whose body was stopped. Work
    /// that is alive `grace` later is asked again in the other cancel rounds of
    /// a run.
    ///
    /// The wait has no bound of its own. The wake-up of the attempt has one:
    /// its host reports a wake-up that does not stop as stuck, and the worker
    /// kills the child.
    pub async fn all_ended(&self, grace: Duration) {
        match self.scope.later_rounds_at(Instant::now() + grace).await {
            RoundsEnd::Ended => {}
            RoundsEnd::Stuck => self.scope.wait_all_ended().await,
        }
    }

    /// The scope of the attempt, for the wake-up that waits for its work.
    pub(crate) fn run_scope(&self) -> RunScope {
        self.scope.clone()
    }
}

/// Stops the work of a scope when it is dropped ([`RunScope::stop_work`]).
struct StopsWorkAtDrop<'a>(&'a RunScope);

impl Drop for StopsWorkAtDrop<'_> {
    fn drop(&mut self) {
        self.0.stop_work();
    }
}

/// Run `body` on the calling thread with the attempt facts `attempt` and
/// cancel signal `cancel` of a blocking inline step body, so its reads of
/// `run_task_attempt()`, `run_cancel_signal()` and the fencing token see the
/// real facts of the step attempt.
pub fn with_blocking_inline_step_scope<R>(
    attempt: TaskAttempt,
    cancel: RunCancelSignal,
    body: impl FnOnce() -> R,
) -> R {
    in_blocking_run(attempt, cancel, BlockingLatch::Signal, body)
}

/// Why [`spawn_in_run`] started no work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunSpawnRefused {
    /// The caller is not the async body of a run in a Rust child, nor work
    /// that such a body started with `spawn_in_run`.
    #[error("spawn_in_run was called outside the async body of a task run in a child")]
    NotInARun,
    /// The run has ended; its left work is being stopped.
    #[error("the run has ended; it takes no new work")]
    RunEnded,
    /// The run holds [`MAX_RUN_WORK`] pieces of work alive already.
    #[error("the run holds {bound} pieces of work alive already")]
    TooMuchWork { bound: usize },
}

/// Why a run took no new piece of work: the refusals that
/// [`spawn_in_run`] and [`RunHandle::register_host_work`] share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkRefused {
    RunEnded,
    TooMuchWork { bound: usize },
}

impl From<WorkRefused> for RunSpawnRefused {
    fn from(refused: WorkRefused) -> Self {
        match refused {
            WorkRefused::RunEnded => Self::RunEnded,
            WorkRefused::TooMuchWork { bound } => Self::TooMuchWork { bound },
        }
    }
}

/// Start `future` as work of the current run, named `name` in reports. It
/// is counted as work the run left when its body returns, and it is
/// aborted with the run. The returned handle gives its output.
///
/// Errors: [`RunSpawnRefused`]; nothing was started then.
pub fn spawn_in_run<F>(name: &str, future: F) -> Result<JoinHandle<F::Output>, RunSpawnRefused>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match current_run() {
        Ok(run) => run.spawn(name, future),
        Err(RunHandleRefused::NotInAnAsyncRun) => Err(RunSpawnRefused::NotInARun),
    }
}

/// Why [`run_cancel_signal`] gave no signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunSignalRefused {
    /// The caller is not the body of a run in a Rust child (its async body,
    /// or the thread of its blocking body), nor work that an async body
    /// started with `spawn_in_run`.
    #[error("run_cancel_signal was called outside the body of a task run in a child")]
    NotInARun,
}

/// The cancel signal of the current run, read by its async body, by work
/// that the body started with [`spawn_in_run`], or on the thread of its
/// blocking body. Every read in one run gives the same signal.
///
/// Errors: [`RunSignalRefused::NotInARun`].
pub fn run_cancel_signal() -> Result<RunCancelSignal, RunSignalRefused> {
    RUN_SCOPE.try_with(|scope| scope.cancel.clone()).or_else(
        |_outside_async_run| match blocking_run() {
            BlockingRun::Run { cancel, .. } => Ok(cancel),
            BlockingRun::NoRun => Err(RunSignalRefused::NotInARun),
        },
    )
}

/// Why the cancel of a run was requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelCause {
    /// The deadline of the run (`timeout_micros`): a `SHARED_ASYNC` run, whose
    /// end is then `TASK_TIMEOUT`, a `SHARED_THREAD` run, whose thread runs
    /// on, or an `ISOLATED` run, whose end is then `TASK_TIMEOUT` and whose
    /// child is killed when it did not end within the cancel grace.
    Deadline,
    /// An operator cancelled the task with the policy `INCLUDE_RUNNING`.
    /// The task is `CANCELLED` already; what the body returns is dropped.
    Operator,
    /// The parent workflow run is ending and stopped its running step task.
    WorkflowEnding,
    /// Workflow code stopped its running step tasks.
    WorkflowStopSteps,
    /// Another run cancelled this task run.
    RunCancel,
    /// The claim of the run is lost: recovery or another claim took the
    /// task while the run held it. What the body returns is dropped, and
    /// the writes of the run are refused. An `ISOLATED` run is killed after
    /// its `cancel_grace_micros` when it declares one, else at once.
    ClaimLost,
    /// The wake-up reached its `wake_up_time_limit`.
    WakeUpTimeLimit,
    /// The worker is draining: cooperative task code may finish cleanly
    /// before `shutdown_wait_limit`; a result returned before the drain
    /// deadline is still recorded.
    WorkerDraining,
}

/// The body returned: ask whether the end path of the current run may run.
/// The answer is one atomic step against the deadline and against a stop:
///
/// - [`EndPathEntry::Latched`]: the body returned first. The deadline does
///   not apply from now on; a stop of the parent (an operator cancel, a
///   lost claim) still does, and ends the end path at its next block
///   ([`end_path_step`]).
/// - [`EndPathEntry::AlreadyStopped`]: the deadline or a stop came first,
///   and its frame is queued already. The end path must not run: no encode.
///   The run takes the path of that stop, and what the body returned is
///   dropped.
///
/// Reads the run of the async body, of the work it started with
/// [`spawn_in_run`], or of the thread of a blocking body. Effects: for a
/// shared thread run, the first latched call starts the progress reports
/// of the end path. A second call of the same run answers `Latched` again.
///
/// Errors: [`EndPathRefused::NotInARun`]; nothing changed then.
pub fn enter_end_path() -> Result<EndPathEntry, EndPathRefused> {
    end_path_latch().map(|latch| latch.enter())
}

/// The latch of the end path of one run ([`enter_end_path`]), for a host
/// whose body returns outside the place where the core knows the run: on the
/// loop of the host's runtime, or, for a blocking body, on a thread of that
/// runtime while the thread of the run waits for the answer. The host takes
/// it where the body starts ([`end_path_latch`]) and asks it from any
/// thread.
#[derive(Clone)]
pub struct EndPathLatch {
    cancel: RunCancelSignal,
    latch: BlockingLatch,
}

impl EndPathLatch {
    /// The answer of [`enter_end_path`] for the run of this latch.
    pub fn enter(&self) -> EndPathEntry {
        self.latch.enter(&self.cancel)
    }

    /// The answer of [`end_path_step`] for the run of this latch: adds
    /// `work` to the count of that run, then reads its stop.
    pub fn step(&self, work: u64) -> EndPathStep {
        self.cancel.end_path_step(work)
    }
}

/// The latch of the current run, read as [`enter_end_path`] reads the run.
/// Pure read.
///
/// Errors: [`EndPathRefused::NotInARun`].
pub fn end_path_latch() -> Result<EndPathLatch, EndPathRefused> {
    let of_async_run = RUN_SCOPE.try_with(|scope| EndPathLatch {
        cancel: scope.cancel_signal(),
        latch: BlockingLatch::Signal,
    });
    match of_async_run {
        Ok(latch) => Ok(latch),
        Err(_outside_async_run) => match blocking_run() {
            BlockingRun::Run { cancel, latch, .. } => Ok(EndPathLatch { cancel, latch }),
            BlockingRun::NoRun => Err(EndPathRefused::NotInARun),
        },
    }
}

/// One block of end-path work is done: add `work` to the count of the
/// current run, then read its stop. `work` counts the bytes and the values
/// that the block handled; the run's count is at most
/// `END_WORK_BOUND` of the worker protocol and a larger sum stays at the bound. A step
/// that answers [`EndPathStep::Stopped`] ends the end path: the caller
/// writes no more and drops what it built.
///
/// Reads the run as [`enter_end_path`] does. Effects: the count of the run.
///
/// Errors: [`EndPathRefused::NotInARun`]; nothing was added then.
pub fn end_path_step(work: u64) -> Result<EndPathStep, EndPathRefused> {
    match RUN_SCOPE.try_with(|scope| scope.end_path_step(work)) {
        Ok(step) => Ok(step),
        Err(_outside_async_run) => match blocking_run() {
            BlockingRun::Run { cancel, .. } => Ok(cancel.end_path_step(work)),
            BlockingRun::NoRun => Err(EndPathRefused::NotInARun),
        },
    }
}

/// The cancel state of the current run, as task code reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunCancelState {
    /// The run runs, and no cancel was requested.
    NotRequested,
    /// A cancel was requested; `cause` is the first one.
    Requested { cause: CancelCause },
    /// The caller is not in a run: a direct call of the function in a test,
    /// work started with plain `tokio::spawn` or `spawn_blocking`, or a
    /// thread that a blocking body starts.
    NotInARun,
}

/// The cancel state of the current run, read by its async body, by work
/// that the body started with [`spawn_in_run`], or on the thread of its
/// blocking body. Pure read.
pub fn run_cancel_state() -> RunCancelState {
    match run_cancel_signal() {
        Ok(signal) => match signal.state() {
            SignalState::NotFired | SignalState::EndPath => RunCancelState::NotRequested,
            SignalState::Fired { cause } => RunCancelState::Requested { cause },
        },
        Err(RunSignalRefused::NotInARun) => RunCancelState::NotInARun,
    }
}

/// A stop request that reached the current run, as task code reads it
/// (v9 `attempt.stop_request()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunStopRequest {
    /// The run runs, and no stop reached it.
    NotRequested,
    /// A stop reached the run: `cause` is the first one, and `requested_at`
    /// is the time at which it reached the run.
    Requested {
        cause: CancelCause,
        requested_at: DateTime<Utc>,
    },
    /// The caller is not in a run, as [`RunCancelState::NotInARun`].
    NotInARun,
}

/// A stop that reached a run: the answer of
/// [`RunCancelSignal::wait_stop_request`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RequestedStop {
    pub cause: CancelCause,
    /// The time at which the stop reached the run.
    pub requested_at: DateTime<Utc>,
}

/// The stop request of the current run, read by its async body, by work that
/// the body started with [`spawn_in_run`], or on the thread of its blocking
/// body. Pure read.
pub fn run_stop_request() -> RunStopRequest {
    match run_cancel_signal() {
        Ok(signal) => signal.stop_request(),
        Err(RunSignalRefused::NotInARun) => RunStopRequest::NotInARun,
    }
}

/// The stored state of a signal that has not fired.
const SIGNAL_NOT_FIRED: u64 = 0;
/// The bits of the state word that hold the state.
const STATE_BITS: u32 = 8;
/// The mask of the state in the state word.
const STATE_MASK: u64 = 0xFF;
/// The stored state of a signal fired at the deadline.
const SIGNAL_DEADLINE: u64 = 1;
/// The stored state of a signal fired at an operator cancel.
const SIGNAL_OPERATOR: u64 = 2;
/// The stored state of a signal fired at the loss of the claim.
const SIGNAL_CLAIM_LOST: u64 = 3;
/// The stored state of a signal of a run whose body returned before any
/// stop: its end path runs. The signal has not fired.
const SIGNAL_END_PATH: u64 = 4;
/// The stored state of a signal fired at the wake-up time limit.
const SIGNAL_WAKE_UP_TIME_LIMIT: u64 = 5;
/// The stored state of a signal fired when the worker begins draining.
const SIGNAL_WORKER_DRAINING: u64 = 6;
/// The stored state of a signal fired because the workflow run is ending.
const SIGNAL_WORKFLOW_ENDING: u64 = 7;
/// The stored state of a signal fired because workflow code stopped steps.
const SIGNAL_WORKFLOW_STOP_STEPS: u64 = 8;
/// The stored state of a signal fired because another run cancelled the task.
const SIGNAL_RUN_CANCEL: u64 = 9;

/// Whether a cancel signal fired, and for which cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalState {
    NotFired,
    /// The body returned before any stop and the end path runs
    /// ([`RunCancelSignal::enter_end_path`]). The signal has not fired: the
    /// deadline no longer applies, and a stop still fires it.
    EndPath,
    Fired {
        cause: CancelCause,
    },
}

/// What one fire of a signal did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fire {
    /// This fire fired the signal, with its cause.
    Won,
    /// The signal had fired already; its cause stays the first one.
    AlreadyFired,
    /// A deadline reached a run whose end path runs: the deadline does not
    /// apply after the return, so nothing fired.
    EndPath,
}

/// No word about a seat of the host came: the body waits for none.
const HOST_SEAT_NOT_STARTED: u8 = 0;
/// The body waits for the start of its seat of the host.
const HOST_SEAT_STARTING: u8 = 1;
/// The seat that the body waited for is ready.
const HOST_SEAT_READY: u8 = 2;

/// The state that every copy of one run's cancel signal shares.
struct CancelShared {
    /// One word that holds the state and, once a stop fired the signal, the
    /// time of that stop: the low [`STATE_BITS`] bits are [`SIGNAL_NOT_FIRED`],
    /// [`SIGNAL_END_PATH`], [`SIGNAL_DEADLINE`], [`SIGNAL_OPERATOR`],
    /// [`SIGNAL_CLAIM_LOST`], [`SIGNAL_WAKE_UP_TIME_LIMIT`] or
    /// [`SIGNAL_WORKER_DRAINING`]; the bits above are the whole microseconds since
    /// the Unix epoch at which the stop reached the run (0 while no stop
    /// fired). One word, so the state and its time change in one step.
    state: AtomicU64,
    /// Woken when the signal fires, and when `host_seat` changes.
    woken: Notify,
    /// The times in which the body waited for its host.
    host_waits: HostWaits,
    /// How the start of the seat of the host stands that the body waits for:
    /// [`HOST_SEAT_NOT_STARTED`], [`HOST_SEAT_STARTING`] or [`HOST_SEAT_READY`].
    /// Only the inline step of a wake-up reads it.
    host_seat: AtomicU8,
    /// Woken once, when the run enters its end path.
    end_path_entered: Notify,
    /// The work of the end path of the run so far; at most
    /// [`END_WORK_BOUND`].
    end_work: AtomicU64,
    /// Who is told of the latch of the run: an isolated run tells its
    /// watcher; a shared run tells nobody.
    latch_report: LatchReport,
}

/// Whether the latch of a run is reported.
enum LatchReport {
    NotReported,
    /// The latch tells `watcher` that the body of task `task_id` returned.
    Isolated {
        watcher: Box<dyn LatchWatcher>,
        task_id: uuid::Uuid,
    },
}

/// The cancel signal of one run. It fires at most once, with the first
/// cause: at an operator cancel and at the run's deadline in every child kind
/// (see the module docs). A shared async or an isolated run cancelled at its
/// deadline ends as a timeout whatever its body returns; a run cancelled by an
/// operator ends cancelled.
/// In a shared async child the body and its work are dropped when they are
/// alive after the run's cancel grace; host-held work gets a stop request
/// in place of the drop ([`HostWork::stop_requested`]).
#[derive(Clone)]
pub struct RunCancelSignal {
    shared: Arc<CancelShared>,
}

/// The state that a stored signal value stands for.
fn signal_state_of(word: u64) -> SignalState {
    match word & STATE_MASK {
        SIGNAL_NOT_FIRED => SignalState::NotFired,
        SIGNAL_END_PATH => SignalState::EndPath,
        SIGNAL_DEADLINE => SignalState::Fired {
            cause: CancelCause::Deadline,
        },
        SIGNAL_OPERATOR => SignalState::Fired {
            cause: CancelCause::Operator,
        },
        SIGNAL_WORKFLOW_ENDING => SignalState::Fired {
            cause: CancelCause::WorkflowEnding,
        },
        SIGNAL_WORKFLOW_STOP_STEPS => SignalState::Fired {
            cause: CancelCause::WorkflowStopSteps,
        },
        SIGNAL_RUN_CANCEL => SignalState::Fired {
            cause: CancelCause::RunCancel,
        },
        SIGNAL_CLAIM_LOST => SignalState::Fired {
            cause: CancelCause::ClaimLost,
        },
        SIGNAL_WAKE_UP_TIME_LIMIT => SignalState::Fired {
            cause: CancelCause::WakeUpTimeLimit,
        },
        SIGNAL_WORKER_DRAINING => SignalState::Fired {
            cause: CancelCause::WorkerDraining,
        },
        other => unreachable!("a cancel signal holds the unknown state {other}"),
    }
}

/// The stop request that a stored signal value stands for. A cancel can
/// replace the notice of a worker drain, and the return of the body can clear
/// it, while another thread of the body reads: the cause and its time come
/// from the one word, so they belong together.
fn stop_request_of(word: u64) -> RunStopRequest {
    match signal_state_of(word) {
        SignalState::NotFired | SignalState::EndPath => RunStopRequest::NotRequested,
        SignalState::Fired { cause } => {
            let micros = i64::try_from(word >> STATE_BITS).unwrap_or_else(|outside| {
                unreachable!("the stop time of a fired signal fits an i64: {outside}")
            });
            RunStopRequest::Requested {
                cause,
                requested_at: DateTime::<Utc>::from_timestamp_micros(micros).unwrap_or_else(|| {
                    unreachable!("the stop time {micros} of a fired signal is a time")
                }),
            }
        }
    }
}

impl Default for RunCancelSignal {
    fn default() -> RunCancelSignal {
        RunCancelSignal::new()
    }
}

impl RunCancelSignal {
    /// A signal that has not fired, for one run.
    pub fn new() -> Self {
        Self::with_latch_report(LatchReport::NotReported)
    }

    /// A signal that has not fired, for the run of task `task_id` of an
    /// isolated child: its latch tells `watcher` at once that the body
    /// returned.
    pub(crate) fn reporting_latch(watcher: impl LatchWatcher, task_id: uuid::Uuid) -> Self {
        Self::with_latch_report(LatchReport::Isolated {
            watcher: Box::new(watcher),
            task_id,
        })
    }

    fn with_latch_report(latch_report: LatchReport) -> Self {
        Self {
            shared: Arc::new(CancelShared {
                state: AtomicU64::new(SIGNAL_NOT_FIRED),
                woken: Notify::new(),
                host_waits: HostWaits::default(),
                host_seat: AtomicU8::new(HOST_SEAT_NOT_STARTED),
                end_path_entered: Notify::new(),
                end_work: AtomicU64::new(0),
                latch_report,
            }),
        }
    }

    /// Tell the watcher that the run latched, when the run is an isolated
    /// one. The watcher never waits.
    fn report_latch(&self) {
        match &self.shared.latch_report {
            LatchReport::NotReported => {}
            LatchReport::Isolated { watcher, task_id } => {
                watcher.body_returned(*task_id, self.end_work());
            }
        }
    }

    /// Whether the signal fired, for any cause. A run in its end path has
    /// not fired it.
    pub fn is_cancelled(&self) -> bool {
        !matches!(
            self.shared.state.load(Ordering::Acquire) & STATE_MASK,
            SIGNAL_NOT_FIRED | SIGNAL_END_PATH
        )
    }

    /// Whether the signal fired, and its cause. Pure read.
    pub fn state(&self) -> SignalState {
        signal_state_of(self.shared.state.load(Ordering::Acquire))
    }

    /// The time at which the stop that fired the signal reached the run, or
    /// none while the signal has not fired. Pure read.
    pub fn requested_at(&self) -> Option<DateTime<Utc>> {
        match self.stop_request() {
            RunStopRequest::Requested {
                cause: _,
                requested_at,
            } => Some(requested_at),
            RunStopRequest::NotRequested | RunStopRequest::NotInARun => None,
        }
    }

    /// The stop request that fired this signal: its cause and the time at
    /// which it reached the run, from one read of the state word. Pure read.
    pub fn stop_request(&self) -> RunStopRequest {
        stop_request_of(self.shared.state.load(Ordering::Acquire))
    }

    /// The first cause of the signal, once it fires; at once when it fired
    /// already.
    pub async fn fired_cause(&self) -> CancelCause {
        loop {
            let woken = self.shared.woken.notified();
            tokio::pin!(woken);
            // Registered before the read, so a fire between the read and
            // the wait still wakes it.
            woken.as_mut().enable();
            match self.state() {
                SignalState::Fired { cause } => return cause,
                SignalState::NotFired | SignalState::EndPath => woken.await,
            }
        }
    }

    /// The first cancelling cause of the signal (any cause other than advisory
    /// [`CancelCause::WorkerDraining`]). A draining worker notifies the body
    /// without forcing cancellation so the body may finish cleanly before the
    /// drain deadline.
    pub async fn cancelling_cause(&self) -> CancelCause {
        loop {
            let woken = self.shared.woken.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            match self.state() {
                SignalState::Fired {
                    cause: CancelCause::WorkerDraining,
                }
                | SignalState::NotFired
                | SignalState::EndPath => woken.await,
                SignalState::Fired { cause } => return cause,
            }
        }
    }

    /// Keeps how the start of the seat of the host stands that the body waits
    /// for, for its time limit ([`BodyTimeLimit`]).
    pub fn note_host_seat(&self, report: HostSeatReport) {
        let state = match report {
            HostSeatReport::Starting => HOST_SEAT_STARTING,
            HostSeatReport::Ready => HOST_SEAT_READY,
        };
        self.shared.host_seat.store(state, Ordering::Release);
        self.shared.woken.notify_waiters();
    }

    /// The body waits for its host from now on, until the value is dropped: its
    /// time limit does not count this time ([`BodyTimeLimit`]).
    pub fn waits_for_its_host(&self) -> HostWait {
        HostWait::begin(self.clone())
    }

    pub(super) fn host_waits(&self) -> &HostWaits {
        &self.shared.host_waits
    }

    pub(super) fn woken(&self) -> &Notify {
        &self.shared.woken
    }

    /// How the start of the seat of the host stands ([`Self::note_host_seat`]).
    pub(super) fn seat_start(&self) -> SeatStart {
        match self.shared.host_seat.load(Ordering::Acquire) {
            HOST_SEAT_NOT_STARTED => SeatStart::NoWord,
            HOST_SEAT_STARTING => SeatStart::Starting,
            HOST_SEAT_READY => SeatStart::Ready,
            other => unreachable!("no word about a seat stores {other}"),
        }
    }

    /// Complete when the signal fires; at once when it fired already.
    pub async fn cancelled(&self) {
        loop {
            let woken = self.shared.woken.notified();
            tokio::pin!(woken);
            // Registered before the check, so a fire between the check and
            // the wait still wakes it.
            woken.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            woken.await;
        }
    }

    /// The stop request of the run, once one reached it; at once when one
    /// reached it before. A run that no stop reaches never ends this wait,
    /// also after its body returned: the caller drops the future.
    pub fn wait_stop_request(&self) -> EntryFuture<'_, RequestedStop> {
        Box::pin(self.first_stop_request())
    }

    /// The body of [`Self::wait_stop_request`].
    async fn first_stop_request(&self) -> RequestedStop {
        loop {
            let woken = self.shared.woken.notified();
            tokio::pin!(woken);
            // Registered before the read, so a fire between the read and
            // the wait still wakes it.
            woken.as_mut().enable();
            match self.stop_request() {
                RunStopRequest::Requested {
                    cause,
                    requested_at,
                } => {
                    return RequestedStop {
                        cause,
                        requested_at,
                    }
                }
                RunStopRequest::NotRequested | RunStopRequest::NotInARun => woken.await,
            }
        }
    }

    /// Fire the signal with `cause` and wake every waiter. A later fire
    /// changes nothing: the first cause stays. A deadline does not fire the
    /// signal of a run in its end path ([`Fire::EndPath`]); a stop does.
    pub fn fire(&self, cause: CancelCause) -> Fire {
        self.fire_at(cause, Utc::now())
    }

    /// As [`RunCancelSignal::fire`], for a stop that reached the run at `at`.
    /// A fire that wins keeps `at` as [`RunCancelSignal::requested_at`].
    pub(crate) fn fire_at(&self, cause: CancelCause, at: DateTime<Utc>) -> Fire {
        let micros = u64::try_from(at.timestamp_micros()).unwrap_or_else(|outside| {
            unreachable!("a stop does not reach a run before the Unix epoch: {outside}")
        });
        assert!(
            micros >> (u64::BITS - STATE_BITS) == 0,
            "the time of a stop fits the bits above the state"
        );
        let stored = (micros << STATE_BITS)
            | match cause {
                CancelCause::Deadline => SIGNAL_DEADLINE,
                CancelCause::Operator => SIGNAL_OPERATOR,
                CancelCause::WorkflowEnding => SIGNAL_WORKFLOW_ENDING,
                CancelCause::WorkflowStopSteps => SIGNAL_WORKFLOW_STOP_STEPS,
                CancelCause::RunCancel => SIGNAL_RUN_CANCEL,
                CancelCause::ClaimLost => SIGNAL_CLAIM_LOST,
                CancelCause::WakeUpTimeLimit => SIGNAL_WAKE_UP_TIME_LIMIT,
                CancelCause::WorkerDraining => SIGNAL_WORKER_DRAINING,
            };
        let changed = self
            .shared
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |word| {
                match (cause, word & STATE_MASK) {
                    (_, SIGNAL_NOT_FIRED) => Some(stored),
                    // Cancelling stops supersede the end path and an advisory worker drain.
                    (
                        CancelCause::Operator
                        | CancelCause::WorkflowEnding
                        | CancelCause::WorkflowStopSteps
                        | CancelCause::RunCancel
                        | CancelCause::ClaimLost
                        | CancelCause::WakeUpTimeLimit,
                        SIGNAL_END_PATH | SIGNAL_WORKER_DRAINING,
                    ) => Some(stored),
                    // A deadline supersedes an advisory worker drain, but not the end path.
                    (CancelCause::Deadline, SIGNAL_WORKER_DRAINING) => Some(stored),
                    // A deadline or worker drain in the end path, or a signal fired already.
                    (_, _) => None,
                }
            });
        match (changed, cause) {
            (Ok(_), _) => {
                self.shared.woken.notify_waiters();
                self.shared.end_path_entered.notify_waiters();
                Fire::Won
            }
            (Err(SIGNAL_END_PATH), CancelCause::Deadline | CancelCause::WorkerDraining) => {
                Fire::EndPath
            }
            (Err(_), _) => Fire::AlreadyFired,
        }
    }

    /// The body returned: the latch of a run whose signal is its latch (an
    /// async run, an isolated run, a test run). The signal moves from not
    /// fired (or advisory worker drain) to the end path in one step. A signal
    /// that fired with a cancelling cause answers with its cause: the end path
    /// does not run. A second call answers [`EndPathEntry::Latched`] again.
    pub fn enter_end_path(&self) -> EndPathEntry {
        let changed = self
            .shared
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |word| {
                match word & STATE_MASK {
                    SIGNAL_NOT_FIRED | SIGNAL_WORKER_DRAINING => Some(SIGNAL_END_PATH),
                    _ => None,
                }
            });
        match changed {
            Ok(_) => {
                self.report_latch();
                self.shared.end_path_entered.notify_waiters();
                EndPathEntry::Latched
            }
            Err(actual) => match signal_state_of(actual) {
                SignalState::NotFired | SignalState::EndPath => EndPathEntry::Latched,
                SignalState::Fired { cause } => EndPathEntry::AlreadyStopped { cause },
            },
        }
    }

    /// Complete when the run is in its end path or its signal fired; at
    /// once when either holds already.
    pub async fn end_path_entered_or_fired(&self) {
        loop {
            let woken = self.shared.end_path_entered.notified();
            tokio::pin!(woken);
            // Registered before the read, so an entry between the read and
            // the wait still wakes it.
            woken.as_mut().enable();
            match self.state() {
                SignalState::EndPath | SignalState::Fired { .. } => return,
                SignalState::NotFired => woken.await,
            }
        }
    }

    /// Add `work` to the end-path work of the run, saturating at
    /// [`END_WORK_BOUND`], then read the run's stop. The work bound makes a
    /// count that does not grow impossible to exceed; a count at the bound
    /// stays there. The advice of a draining worker
    /// ([`CancelCause::WorkerDraining`]) stops no end path: what the body
    /// returned is kept.
    pub fn end_path_step(&self, work: u64) -> EndPathStep {
        let _before =
            self.shared
                .end_work
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    Some(count.saturating_add(work).min(END_WORK_BOUND))
                });
        match self.state() {
            SignalState::NotFired
            | SignalState::EndPath
            | SignalState::Fired {
                cause: CancelCause::WorkerDraining,
            } => EndPathStep::Continue,
            SignalState::Fired { cause } => EndPathStep::Stopped { cause },
        }
    }

    /// The end-path work of the run so far. Pure read.
    pub fn end_work(&self) -> EndWork {
        let count = self.shared.end_work.load(Ordering::Acquire);
        // The count is kept at or under the bound by `end_path_step`.
        EndWork::new(count).unwrap_or_else(|| {
            unreachable!("the end-path work {count} is over the bound {END_WORK_BOUND}")
        })
    }
}

impl fmt::Debug for RunCancelSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunCancelSignal")
            .field("state", &self.state())
            .finish()
    }
}

/// Milliseconds from `epoch` to now, saturated.
pub fn millis_since(epoch: std::time::Instant) -> u64 {
    u64::try_from(epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// One timed future of a run: the body, or one piece of work.
struct TimedPoll {
    /// The task name for the body, the name given to [`spawn_in_run`] for
    /// work.
    location: BlockedWhere,
    /// 0 when no poll is in progress; else the start of the poll in
    /// milliseconds after the epoch, plus 1.
    started: Arc<AtomicU64>,
}

/// What a read of a run's polls found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollsNow {
    /// No future of the run is in a poll.
    NoPollInProgress,
    /// The poll in progress that started first.
    Longest {
        blocked_ms: u64,
        location: BlockedWhere,
    },
}

/// The poll starts of one run of a shared async child: one per future of
/// the run (its body and each piece of work), because the pieces poll on
/// different runtime threads at once. A future leaves the set when it ends.
#[derive(Clone)]
pub struct RunPolls {
    epoch: std::time::Instant,
    starts: Arc<Mutex<BTreeMap<u64, TimedPoll>>>,
}

impl RunPolls {
    /// The polls of a new run, timed from `epoch` (the poll watch's).
    pub fn new(epoch: std::time::Instant) -> Self {
        Self {
            epoch,
            starts: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<u64, TimedPoll>> {
        // A poisoned lock means a panic while it was held; the map is a
        // valid value.
        self.starts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The poll start of the future `id` of the run, named `name` in a
    /// report.
    pub fn start_of(&self, id: u64, name: &str) -> Arc<AtomicU64> {
        let started = Arc::new(AtomicU64::new(0));
        let _replaced = self.lock().insert(
            id,
            TimedPoll {
                location: BlockedWhere::cut(name),
                started: Arc::clone(&started),
            },
        );
        started
    }

    fn forget(&self, id: u64) {
        let _removed = self.lock().remove(&id);
    }

    /// The poll in progress that started first, read at `now` (milliseconds
    /// after the epoch, plus 1, as the starts are stored).
    pub fn longest_poll(&self, now: u64) -> PollsNow {
        let starts = self.lock();
        let mut longest = PollsNow::NoPollInProgress;
        for timed in starts.values() {
            let started = timed.started.load(Ordering::Acquire);
            if started == 0 {
                continue;
            }
            let blocked_ms = now.saturating_sub(started);
            let longer = match &longest {
                PollsNow::NoPollInProgress => true,
                PollsNow::Longest {
                    blocked_ms: so_far, ..
                } => blocked_ms > *so_far,
            };
            if longer {
                longest = PollsNow::Longest {
                    blocked_ms,
                    location: timed.location.clone(),
                };
            }
        }
        longest
    }
}

/// One future of a run, each poll timed in its poll start.
pub struct Watched<F> {
    inner: Pin<Box<F>>,
    poll_started: Arc<AtomicU64>,
    epoch: std::time::Instant,
}

impl<F> Watched<F> {
    pub fn new(inner: F, poll_started: Arc<AtomicU64>, epoch: std::time::Instant) -> Self {
        Self {
            inner: Box::pin(inner),
            poll_started,
            epoch,
        }
    }
}

impl<F: Future> Future for Watched<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let started = poll_start_value(self.epoch);
        self.poll_started.store(started, Ordering::Release);
        let _current = CurrentPollScope::enter(CurrentPoll {
            started: Arc::clone(&self.poll_started),
            epoch: self.epoch,
        });
        // The poll start is cleared when `_current` drops, also when the
        // body panics in this poll.
        self.inner.as_mut().poll(cx)
    }
}

/// The stored poll start of "no poll in progress".
const NO_POLL_IN_PROGRESS: u64 = 0;

/// The poll start that is stored for a poll that starts now: milliseconds
/// after `epoch`, plus 1, because [`NO_POLL_IN_PROGRESS`] is 0.
fn poll_start_value(epoch: std::time::Instant) -> u64 {
    millis_since(epoch).saturating_add(1)
}

/// The timed poll that the calling thread is in: the poll start of the
/// future and the epoch that it is counted from.
#[derive(Clone)]
struct CurrentPoll {
    started: Arc<AtomicU64>,
    epoch: std::time::Instant,
}

thread_local! {
    /// Set while this thread polls a timed future of a run ([`Watched`]).
    static CURRENT_POLL: RefCell<Option<CurrentPoll>> = const { RefCell::new(None) };
}

/// The timed poll of the calling thread for the length of one [`Watched`]
/// poll. When the poll ends, also when it panics, the poll is marked as not
/// in progress and the earlier value comes back.
struct CurrentPollScope {
    earlier: Option<CurrentPoll>,
    started: Arc<AtomicU64>,
}

impl CurrentPollScope {
    fn enter(current: CurrentPoll) -> Self {
        let started = Arc::clone(&current.started);
        let earlier = CURRENT_POLL.with(|slot| slot.replace(Some(current)));
        Self { earlier, started }
    }
}

impl Drop for CurrentPollScope {
    fn drop(&mut self) {
        self.started.store(NO_POLL_IN_PROGRESS, Ordering::Release);
        let earlier = self.earlier.take();
        let _outcome = CURRENT_POLL.try_with(|slot| {
            let _ended_poll = slot.replace(earlier);
        });
    }
}

/// The poll of the calling thread, out of the poll watch's sight while the
/// guard lives; the rest of the poll is timed from the drop on. The guard
/// takes the poll out of the thread-local slot, so a guard that is made
/// while another guard lives marks nothing, and only the outermost drop
/// times the poll again. Nothing is marked when the thread is in no timed
/// poll (an isolated run, a test, a thread that is not polling a body, an
/// end path inside an end path).
struct EndPathMark {
    marked: Option<CurrentPoll>,
}

impl EndPathMark {
    fn enter() -> Self {
        let marked = CURRENT_POLL.with(|slot| slot.borrow_mut().take());
        match &marked {
            Some(poll) => poll.started.store(NO_POLL_IN_PROGRESS, Ordering::Release),
            None => {}
        }
        Self { marked }
    }
}

impl Drop for EndPathMark {
    fn drop(&mut self) {
        match self.marked.take() {
            Some(poll) => {
                poll.started
                    .store(poll_start_value(poll.epoch), Ordering::Release);
                let _outcome = CURRENT_POLL.try_with(|slot| {
                    let _taken = slot.replace(Some(poll));
                });
            }
            None => {}
        }
    }
}

/// The entries of [`in_end_path`] that took the `block_in_place` arm, per
/// runtime. Each test runtime has its own id, so tests that run in parallel
/// in one process do not share a count.
#[cfg(any(test, feature = "test-support"))]
pub mod entry_counts {
    #![cfg_attr(
        not(test),
        allow(
            clippy::unwrap_used,
            clippy::wildcard_enum_match_arm,
            clippy::large_futures,
            clippy::large_stack_frames,
            unused_macros,
            reason = "test helpers, open to the tests of another crate"
        )
    )]

    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex, PoisonError};
    use tokio::runtime::Id;

    static ENTRIES: LazyLock<Mutex<HashMap<Id, u64>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) fn record(runtime: Id) {
        let mut entries = ENTRIES.lock().unwrap_or_else(PoisonError::into_inner);
        *entries.entry(runtime).or_insert(0) += 1;
    }

    /// How many end paths handed over the worker on `runtime`.
    pub fn on(runtime: Id) -> u64 {
        let entries = ENTRIES.lock().unwrap_or_else(PoisonError::into_inner);
        entries.get(&runtime).copied().unwrap_or(0)
    }
}

/// The most bytes that a [`EndPathWork::Short`] end path reads or writes: 64 KiB. The check of a
/// text of this size takes 0.03 to 0.05 ms, as much processor time as one hand-over of a thread
/// (0.04 ms; release build, AMD EPYC Milan). Engine tuning: a larger value lets the other runs of
/// a thread wait longer for one end path, and a smaller one hands more threads over. No result
/// changes, because the work is the same on each thread.
pub const SHORT_END_PATH_BYTES: usize = 1 << 16;

/// How long the work of an end path holds its thread, as far as its caller knows.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathWork {
    /// It reads or writes at most [`SHORT_END_PATH_BYTES`] bytes.
    Short,
    /// It reads or writes more, or nobody knows how much.
    MayBeLong,
}

impl EndPathWork {
    /// The kind of a work that reads or writes `bytes` bytes. Pure.
    pub const fn on_bytes(bytes: usize) -> Self {
        if bytes <= SHORT_END_PATH_BYTES {
            Self::Short
        } else {
            Self::MayBeLong
        }
    }
}

/// Run `work`, the end path of a body that returned: its encode, or the
/// envelope of its result. The end path is Perennial's own work, not task
/// code, so the poll that the calling thread is in is not timed for its
/// length: the poll watch reports no `loop_blocked` for it, and the poll is
/// timed again from the end of `work`.
///
/// `length` decides the thread:
///
/// - [`EndPathWork::Short`]: `work` runs in place. A hand-over of the thread
///   would cost more than the other runs wait for it.
/// - [`EndPathWork::MayBeLong`]: on a multi-thread runtime the thread leaves
///   the runtime's workers with `tokio::task::block_in_place`: the other
///   tasks of the worker, the timers and the deadlines of the other runs move
///   to another thread and do not wait for `work`.
///
/// On a current-thread runtime, on a runtime of any other flavor, and
/// outside a runtime, `work` runs in place (`block_in_place` panics there).
/// A child always runs on a multi-thread runtime; a test that polls a body
/// on a current-thread runtime takes the other arm. The body of a test run
/// ([`with_test_run_scope`]) encodes in place on each runtime: the test polls
/// it, and it may do that in a `LocalSet`, where `block_in_place` panics too.
///
/// Not done: no deadline, cancel or stop is checked here, and `work` is not
/// bounded. Pure apart from `work`.
#[doc(hidden)]
pub fn in_end_path<R>(length: EndPathWork, work: impl FnOnce() -> R) -> R {
    let _mark = EndPathMark::enter();
    if length == EndPathWork::Short || in_a_test_run() {
        return work();
    }
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::MultiThread => {
                #[cfg(any(test, feature = "test-support"))]
                entry_counts::record(handle.id());
                tokio::task::block_in_place(work)
            }
            tokio::runtime::RuntimeFlavor::CurrentThread => work(),
            // `RuntimeFlavor` is non-exhaustive: a flavor that tokio adds is not
            // known to allow `block_in_place`.
            _ => work(),
        },
        Err(_no_runtime) => work(),
    }
}

/// Whether the calling thread runs the body of a test run
/// ([`with_test_run_scope`], [`with_test_blocking_run_scope`]). Pure read.
fn in_a_test_run() -> bool {
    match run_task_attempt().map(|attempt| attempt.place()) {
        Ok(AttemptPlace::TestRun(_)) => true,
        Ok(AttemptPlace::Claimed(_)) | Err(TaskAttemptRefused::NotInARun) => false,
    }
}

/// Whether the polls of a run are timed.
#[derive(Clone)]
enum PollTiming {
    /// An isolated child: the parent holds the deadline; no poll watch.
    Untimed,
    /// A shared async child: the poll watch reads these polls.
    Timed(RunPolls),
}

/// Whether the code of a scope runs, and whether the scope takes new work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopeState {
    Open,
    /// The code of an inline attempt or of a wake-up ended by itself at `at`:
    /// the work that it left has its cancel grace from then on, and can start
    /// new work.
    CodeEnded {
        at: Instant,
    },
    /// The scope takes no new work.
    Closed,
}

/// How the cancel grace of left work ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GraceEnd {
    /// The work ended in it, and the scope is closed.
    WorkEnded,
    /// It passed, and work is alive.
    Passed,
    /// The wake-up of the work was stopped.
    CutByAStop,
}

/// How a piece of work can be aborted. The handle comes right after the
/// spawn; an abort before it is kept and done when the handle comes.
/// Host-held work has no handle: an abort round asks the host to stop it.
enum AbortSlot {
    Pending,
    AbortWhenAttached,
    Attached(AbortHandle),
    HostHeld(Arc<HostStop>),
}

struct AliveWork {
    name: LeftoverName,
    abort: AbortSlot,
}

struct ScopeWork {
    state: ScopeState,
    next_id: u64,
    alive: BTreeMap<u64, AliveWork>,
}

struct ScopeShared {
    work: Mutex<ScopeWork>,
    /// Woken each time a piece of work ends.
    ended: Notify,
}

impl ScopeShared {
    fn lock(&self) -> MutexGuard<'_, ScopeWork> {
        // A poisoned lock means a panic while it was held; the map is a
        // valid value.
        self.work.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Removes its work from the run, and its poll start from the timed polls,
/// when the work's future ends or is dropped: at its end, at an abort, or at
/// a panic (a poll that panics leaves its start set; the removal drops it).
struct WorkEnded {
    shared: Arc<ScopeShared>,
    timing: PollTiming,
    id: u64,
}

impl Drop for WorkEnded {
    fn drop(&mut self) {
        match &self.timing {
            PollTiming::Untimed => {}
            PollTiming::Timed(polls) => polls.forget(self.id),
        }
        let _removed = self.shared.lock().alive.remove(&self.id);
        self.shared.ended.notify_waiters();
    }
}

/// What of a run is alive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Alive {
    Nothing,
    Work {
        count: NonZeroU64,
        names: Vec<LeftoverName>,
    },
}

/// The work alive in `work`, and the names of the first ones. Pure.
fn alive_in(work: &ScopeWork) -> Alive {
    let Some(count) = u64::try_from(work.alive.len())
        .ok()
        .and_then(NonZeroU64::new)
    else {
        return Alive::Nothing;
    };
    let names = work
        .alive
        .values()
        .take(MAX_LEFTOVER_TASK_NAMES)
        .map(|alive| alive.name.clone())
        .collect();
    Alive::Work { count, names }
}

/// The report of the work a run left after its body returned.
pub fn left_report(count: NonZeroU64, names: Vec<LeftoverName>) -> LoopHoldsTasks {
    LoopHoldsTasks::new(count, names).expect("the names are the first min(count, 10) alive")
}

/// The report of work that did not stop after its cancel rounds.
pub fn stuck_report(count: NonZeroU64, names: Vec<LeftoverName>) -> StuckWork {
    StuckWork::new(count.get(), 0, names).expect("the names are the first min(count, 10) alive")
}

/// Whether a wait saw every piece of work end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkWait {
    Done,
    StillAlive,
}

/// How the cancel rounds ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundsEnd {
    Ended,
    Stuck,
}

/// When the work that code of a wake-up left is asked to stop.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LeftWorkTime {
    /// The cancel grace of that work.
    pub grace: Duration,
    /// The grace of the work of code that ended by itself ends at this time at the
    /// latest: the rounds after it are over at the time limit of the wake-up.
    pub(crate) grace_ends_by: Instant,
    /// The later rounds of stopped work come at this time at the latest: they are
    /// over before the host of the wake-up gives up.
    pub(crate) later_rounds_by: Instant,
}

/// Whose code runs in a scope.
#[derive(Debug, Clone)]
enum Occupant {
    /// One attempt of a task or of an inline step, with its facts.
    Attempt(TaskAttempt),
    /// The code of one wake-up of this workflow run: its durable body and the
    /// calls of its context, or its graph builder.
    WakeUp { workflow_run_id: uuid::Uuid },
}

/// The work of one run or of one wake-up, its cancel signal, and whose code it
/// is.
#[derive(Clone)]
pub struct RunScope {
    shared: Arc<ScopeShared>,
    timing: PollTiming,
    cancel: RunCancelSignal,
    occupant: Occupant,
}

impl RunScope {
    /// A run of the attempt `attempt` with a new cancel signal, whose polls
    /// are not timed (an isolated child).
    pub fn new(attempt: TaskAttempt) -> Self {
        Self::with_timing(
            PollTiming::Untimed,
            Occupant::Attempt(attempt),
            RunCancelSignal::new(),
        )
    }

    /// The code of a wake-up of the workflow run `workflow_run_id`. The polls
    /// of that code are timed where its engine runs, not here.
    pub fn of_wake_up(workflow_run_id: uuid::Uuid) -> Self {
        Self::with_timing(
            PollTiming::Untimed,
            Occupant::WakeUp { workflow_run_id },
            RunCancelSignal::new(),
        )
    }

    /// A run of the attempt `attempt` in an isolated child, with a new cancel
    /// signal whose latch is told to `watcher`.
    pub fn isolated(attempt: TaskAttempt, watcher: impl LatchWatcher, task_id: uuid::Uuid) -> Self {
        Self::with_timing(
            PollTiming::Untimed,
            Occupant::Attempt(attempt),
            RunCancelSignal::reporting_latch(watcher, task_id),
        )
    }

    /// A run of the attempt `attempt` with the cancel signal `cancel`,
    /// whose body and work are timed in `polls` (a shared async child). The
    /// seat makes the signal before the start write, so a `cancel_run` that
    /// comes before the body starts reaches it.
    pub fn timed(polls: RunPolls, attempt: TaskAttempt, cancel: RunCancelSignal) -> Self {
        Self::with_timing(PollTiming::Timed(polls), Occupant::Attempt(attempt), cancel)
    }

    fn with_timing(timing: PollTiming, occupant: Occupant, cancel: RunCancelSignal) -> Self {
        Self {
            shared: Arc::new(ScopeShared {
                work: Mutex::new(ScopeWork {
                    state: ScopeState::Open,
                    next_id: 0,
                    alive: BTreeMap::new(),
                }),
                ended: Notify::new(),
            }),
            timing,
            cancel,
            occupant,
        }
    }

    /// Runs `code` as the code of this scope: it reads the handle, the signal
    /// and the facts of the scope. The work that `code` leaves runs on after its
    /// end ([`Self::end_left_work`]).
    ///
    /// A drop of this future before that end stops the work
    /// ([`Self::stop_work`]). `code` is dropped after it, so a host that cancels
    /// its code at the drop counts one cancel, not two.
    pub(crate) async fn run_code<F: Future>(&self, code: F) -> F::Output {
        let running = self.within(code);
        tokio::pin!(running);
        let stops_work = StopsWorkAtDrop(self);
        let output = running.await;
        // The code ended by itself: its work goes on.
        std::mem::forget(stops_work);
        self.note_code_ended();
        output
    }

    /// Notes that the code of the scope ended by itself now.
    fn note_code_ended(&self) {
        let mut work = self.shared.lock();
        match work.state {
            ScopeState::Open => work.state = ScopeState::CodeEnded { at: Instant::now() },
            ScopeState::CodeEnded { at: _ } | ScopeState::Closed => {}
        }
    }

    /// The code of the scope was stopped: the scope takes no new work, and the
    /// first cancel round asks the work alive to stop.
    pub(crate) fn stop_work(&self) {
        self.close();
        self.abort_alive();
    }

    /// Ends the work that the code of this scope left. It gives an end when
    /// nothing of that work is alive, or when the work did not stop after its
    /// cancel rounds.
    ///
    /// - The code ended by itself: its work has its cancel grace from that end.
    ///   Then the scope closes and the rounds come, as after a queued run.
    ///   `stop`, the stop of the wake-up, ends the grace at once.
    /// - The code was stopped: the first round came with the stop
    ///   ([`Self::stop_work`]), and the other ones come after the grace.
    ///
    /// `time` holds the grace, and the latest times of both.
    pub(crate) async fn end_left_work(
        &self,
        time: LeftWorkTime,
        stop: &CancellationToken,
    ) -> RoundsEnd {
        let state = self.shared.lock().state;
        match state {
            ScopeState::CodeEnded { at } => {
                let grace_ends_at = (at + time.grace).min(time.grace_ends_by);
                match self.grace_until(grace_ends_at, stop).await {
                    GraceEnd::WorkEnded => return RoundsEnd::Ended,
                    GraceEnd::Passed => {
                        self.close();
                        return self.end_in_rounds().await;
                    }
                    GraceEnd::CutByAStop => self.stop_work(),
                }
            }
            ScopeState::Open | ScopeState::Closed => {}
        }
        let rounds_at = (Instant::now() + time.grace).min(time.later_rounds_by);
        self.later_rounds_at(rounds_at).await
    }

    /// The cancel grace of the work that ended code left: it ends with that
    /// work, at `until`, or with `stop`.
    async fn grace_until(&self, until: Instant, stop: &CancellationToken) -> GraceEnd {
        tokio::select! {
            biased;
            waited = self.close_when_idle_by(until) => match waited {
                WorkWait::Done => GraceEnd::WorkEnded,
                WorkWait::StillAlive => GraceEnd::Passed,
            },
            () = stop.cancelled() => GraceEnd::CutByAStop,
        }
    }

    /// Waits until no work of the scope is alive, at most until `until`, and
    /// closes the scope then. `Done`: the scope is closed with nothing alive.
    async fn close_when_idle_by(&self, until: Instant) -> WorkWait {
        loop {
            match self.wait_done_by(until).await {
                WorkWait::StillAlive => return WorkWait::StillAlive,
                WorkWait::Done => match self.close_when_idle() {
                    Alive::Nothing => return WorkWait::Done,
                    // A piece came between the last end and the close.
                    Alive::Work { .. } => {}
                },
            }
        }
    }

    /// The cancel rounds after the first one, which came: work that is alive at
    /// the time `at` is asked again ([`Self::end_in_rounds`]).
    async fn later_rounds_at(&self, at: Instant) -> RoundsEnd {
        match self.wait_done_by(at).await {
            WorkWait::Done => RoundsEnd::Ended,
            WorkWait::StillAlive => self.end_in_rounds().await,
        }
    }

    /// `part`, as a part of the code of this scope. The end of the part changes
    /// nothing in the scope.
    pub fn within<F: Future>(&self, part: F) -> impl Future<Output = F::Output> {
        RUN_SCOPE.scope(self.clone(), part)
    }

    /// Runs `part` on the calling thread as a part of the code of this scope.
    pub(crate) fn within_now<R>(&self, part: impl FnOnce() -> R) -> R {
        RUN_SCOPE.sync_scope(self.clone(), part)
    }

    /// The attempt facts, as the code of the scope reads them.
    ///
    /// Errors: [`TaskAttemptRefused::NotInARun`] for the code of a wake-up.
    fn attempt_facts(&self) -> Result<TaskAttempt, TaskAttemptRefused> {
        match &self.occupant {
            Occupant::Attempt(attempt) => Ok(attempt.clone()),
            Occupant::WakeUp { workflow_run_id: _ } => Err(TaskAttemptRefused::NotInARun),
        }
    }

    /// The attempt facts of the run, for the seat that runs it.
    ///
    /// # Panics
    ///
    /// For the code of a wake-up: it is no attempt, and no seat runs it as one.
    pub fn task_attempt(&self) -> TaskAttempt {
        match &self.occupant {
            Occupant::Attempt(attempt) => attempt.clone(),
            Occupant::WakeUp { workflow_run_id } => panic!(
                "a seat asked for the attempt facts of a wake-up of workflow run \
                 {workflow_run_id}, which is no attempt"
            ),
        }
    }

    /// The cancel signal of the run, for the thread of a blocking body.
    pub fn cancel_signal(&self) -> RunCancelSignal {
        self.cancel.clone()
    }

    /// Whether the run's cancel signal fired, and its cause. Pure read.
    pub fn cancel_state(&self) -> SignalState {
        self.cancel.state()
    }

    /// Fire the run's cancel signal with `cause`: its body and its work see
    /// it. A later fire keeps the first cause. A deadline does not fire the
    /// signal of a run in its end path.
    pub fn fire_cancel(&self, cause: CancelCause) -> Fire {
        self.cancel.fire(cause)
    }

    /// The latch of the end path ([`enter_end_path`]) for this run.
    fn enter_end_path(&self) -> EndPathEntry {
        self.cancel.enter_end_path()
    }

    /// One block of end-path work ([`end_path_step`]) for this run.
    fn end_path_step(&self, work: u64) -> EndPathStep {
        self.cancel.end_path_step(work)
    }

    fn register(&self, name: &str) -> Result<u64, RunSpawnRefused> {
        self.register_slot(name, AbortSlot::Pending)
            .map_err(RunSpawnRefused::from)
    }

    /// Enter a piece of work named `name` into the run, with `abort` as
    /// the way a cancel round reaches it.
    ///
    /// Errors: [`WorkRefused`]; nothing was entered then.
    fn register_slot(&self, name: &str, abort: AbortSlot) -> Result<u64, WorkRefused> {
        let mut work = self.shared.lock();
        match (work.state, work.alive.len() >= MAX_RUN_WORK) {
            (ScopeState::Closed, _) => return Err(WorkRefused::RunEnded),
            (ScopeState::Open | ScopeState::CodeEnded { at: _ }, true) => {
                return Err(WorkRefused::TooMuchWork {
                    bound: MAX_RUN_WORK,
                })
            }
            (ScopeState::Open | ScopeState::CodeEnded { at: _ }, false) => {}
        }
        let id = work.next_id;
        work.next_id = work.next_id.saturating_add(1);
        work.alive.insert(
            id,
            AliveWork {
                name: LeftoverName::cut(name),
                abort,
            },
        );
        Ok(id)
    }

    fn attach(&self, id: u64, handle: AbortHandle) {
        let mut work = self.shared.lock();
        let Some(alive) = work.alive.get_mut(&id) else {
            // The work ended before its handle came.
            return;
        };
        match alive.abort {
            AbortSlot::Pending => alive.abort = AbortSlot::Attached(handle),
            AbortSlot::AbortWhenAttached => {
                handle.abort();
                alive.abort = AbortSlot::Attached(handle);
            }
            AbortSlot::Attached(_) => unreachable!("work {id} got its abort handle twice"),
            AbortSlot::HostHeld(_) => {
                unreachable!("host-held work {id} got an abort handle; only spawned work has one")
            }
        }
    }

    /// Spawn registered work inside this run, so the work it starts in turn
    /// belongs to the run too. In a timed run each poll of the work is timed
    /// under `name`.
    fn spawn_registered<F>(&self, id: u64, name: &str, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let ended = WorkEnded {
            shared: Arc::clone(&self.shared),
            timing: self.timing.clone(),
            id,
        };
        let handle = match &self.timing {
            PollTiming::Untimed => tokio::spawn(RUN_SCOPE.scope(self.clone(), async move {
                let _ended = ended;
                future.await
            })),
            PollTiming::Timed(polls) => {
                let watched = Watched::new(future, polls.start_of(id, name), polls.epoch);
                tokio::spawn(RUN_SCOPE.scope(self.clone(), async move {
                    let _ended = ended;
                    watched.await
                }))
            }
        };
        self.attach(id, handle.abort_handle());
        handle
    }

    /// Spawn the body of a run inside it. A new run takes its body.
    pub fn spawn_body<F>(&self, task_name: &str, body: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let id = self
            .register(task_name)
            .expect("a new run is open and holds no work");
        self.spawn_registered(id, task_name, body)
    }

    /// Refuse every later spawn of the run.
    pub fn close(&self) {
        self.shared.lock().state = ScopeState::Closed;
    }

    /// The work of the run that is alive, and the names of the first ones.
    pub fn alive(&self) -> Alive {
        alive_in(&self.shared.lock())
    }

    /// Close the run when no work of it is alive, under one lock with the
    /// read: no host-held work can register between the read and the close,
    /// so a late `register_host_work` gives `RunEnded`. With work alive the
    /// run stays open, and the work is returned. A host registers from any
    /// thread, so an end of a run reads and closes through this step, not
    /// through [`Self::alive`] and then [`Self::close`].
    pub fn close_when_idle(&self) -> Alive {
        let mut work = self.shared.lock();
        let alive = alive_in(&work);
        match alive {
            Alive::Nothing => work.state = ScopeState::Closed,
            Alive::Work { .. } => {}
        }
        alive
    }

    /// Wait until no work of the run is alive, at most `bound`, then close
    /// the run with [`Self::close_when_idle`]. `Done`: the run is closed with
    /// nothing alive. `StillAlive`: work was alive at the bound, or a piece
    /// registered after the last end and before the close; the run is open.
    pub async fn wait_idle_then_close(&self, bound: Duration) -> WorkWait {
        match self.wait_done(bound).await {
            WorkWait::StillAlive => WorkWait::StillAlive,
            WorkWait::Done => match self.close_when_idle() {
                Alive::Nothing => WorkWait::Done,
                Alive::Work { .. } => WorkWait::StillAlive,
            },
        }
    }

    /// Why a cancel round of this run asks its work to stop, read from the
    /// run's cancel signal: the rounds of a run whose signal fired stop its
    /// work for the signal's cause; the rounds of a run whose signal did not
    /// fire stop the work that its body left. Pure read.
    fn stop_cause(&self) -> WorkStopCause {
        match self.cancel.state() {
            SignalState::NotFired | SignalState::EndPath => WorkStopCause::LeftWork,
            SignalState::Fired { cause } => WorkStopCause::RunCancelled { cause },
        }
    }

    /// Abort every piece of work alive. Host-held work is not removed: the
    /// round asks the host to stop it.
    fn abort_alive(&self) {
        let cause = self.stop_cause();
        let mut work = self.shared.lock();
        for alive in work.alive.values_mut() {
            match alive.abort {
                AbortSlot::Pending => alive.abort = AbortSlot::AbortWhenAttached,
                AbortSlot::AbortWhenAttached => {}
                AbortSlot::Attached(ref handle) => handle.abort(),
                AbortSlot::HostHeld(ref stop) => stop.ask(cause),
            }
        }
    }

    /// Wait until no work of the run is alive, at most `bound`.
    pub(crate) async fn wait_done(&self, bound: Duration) -> WorkWait {
        self.wait_done_by(Instant::now() + bound).await
    }

    /// Wait until no work of the run is alive, at most until `until`.
    #[compiled_once]
    async fn wait_done_by(&self, until: Instant) -> WorkWait {
        loop {
            let ended = self.shared.ended.notified();
            tokio::pin!(ended);
            // Registered before the check, so an end between the check and
            // the wait still wakes it.
            ended.as_mut().enable();
            if self.shared.lock().alive.is_empty() {
                return WorkWait::Done;
            }
            if tokio::time::timeout_at(until, ended).await.is_err() {
                return WorkWait::StillAlive;
            }
        }
    }

    /// Wait until no work of the run is alive, with no bound: the parent
    /// kills a child whose runs are all stuck.
    pub async fn wait_all_ended(&self) {
        loop {
            let ended = self.shared.ended.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if self.shared.lock().alive.is_empty() {
                return;
            }
            ended.await;
        }
    }

    /// Abort the work alive, and again in [`EXTRA_CANCEL_ROUNDS`] more
    /// rounds [`CANCEL_ROUND_INTERVAL`] apart; work alive one interval
    /// after the last round is stuck. Each round asks host-held work to
    /// stop, with the cause of [`Self::stop_cause`].
    pub async fn end_in_rounds(&self) -> RoundsEnd {
        self.abort_alive();
        for _ in 0..EXTRA_CANCEL_ROUNDS {
            if self.wait_done(CANCEL_ROUND_INTERVAL).await == WorkWait::Done {
                return RoundsEnd::Ended;
            }
            self.abort_alive();
        }
        match self.wait_done(CANCEL_ROUND_INTERVAL).await {
            WorkWait::Done => RoundsEnd::Ended,
            WorkWait::StillAlive => RoundsEnd::Stuck,
        }
    }
}

// ---------------------------------------------------------------------------
// Run handle and host-held work
// ---------------------------------------------------------------------------

/// Why [`current_run`] gave no handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunHandleRefused {
    /// The caller is not the async body of a run, nor work that such a body
    /// started with `spawn_in_run`. The thread of a blocking body gets this
    /// refusal too: a blocking run has no work set.
    #[error("current_run was called outside the async body of a task run")]
    NotInAnAsyncRun,
}

/// Why [`RunHandle::register_host_work`] registered nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HostWorkRefused {
    /// The run has ended: its left work is being stopped, or the run is
    /// over. Nothing was registered.
    #[error("the run has ended; it takes no new work")]
    RunEnded,
    /// The run holds [`MAX_RUN_WORK`] pieces of work alive already, host-held
    /// work and the work of `spawn_in_run` together. Nothing was registered.
    #[error("the run holds {bound} pieces of work alive already")]
    TooMuchWork { bound: usize },
}

impl From<WorkRefused> for HostWorkRefused {
    fn from(refused: WorkRefused) -> Self {
        match refused {
            WorkRefused::RunEnded => Self::RunEnded,
            WorkRefused::TooMuchWork { bound } => Self::TooMuchWork { bound },
        }
    }
}

/// Why a cancel round asks the work of a run to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkStopCause {
    /// The run's cancel signal fired with `cause`: in a shared async child,
    /// something of the run was alive after the cancel grace; in an isolated
    /// child, the body ended after an operator cancel.
    RunCancelled { cause: CancelCause },
    /// The body returned before any cancel, and work that it left was alive
    /// after the cancel grace of the run. The code of a wake-up that was stopped
    /// (a suspend, a failure that ended the wake-up) has no grace: its work is
    /// asked at once.
    LeftWork,
}

/// Whether a cancel round asked a piece of host-held work to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HostStopState {
    NotRequested,
    /// A round asked it to stop; `cause` is the cause of the first round,
    /// which a later round does not change.
    Requested {
        cause: WorkStopCause,
    },
}

/// The stop request of one piece of host-held work, as the rounds wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopRecord {
    NotRequested,
    Requested {
        cause: WorkStopCause,
        rounds: NonZeroU32,
    },
}

/// The stop request that a piece of host-held work shares with the rounds
/// of its run.
struct HostStop {
    record: Mutex<StopRecord>,
    /// Woken at each round that asks the piece to stop.
    woken: Notify,
}

impl HostStop {
    fn new() -> Self {
        Self {
            record: Mutex::new(StopRecord::NotRequested),
            woken: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, StopRecord> {
        // A poisoned lock means a panic while it was held; the record is a
        // valid value.
        self.record.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One round asks the piece to stop: the first round sets `cause`, a
    /// later round keeps the first cause and counts itself. Wakes every
    /// waiter.
    fn ask(&self, cause: WorkStopCause) {
        {
            let mut record = self.lock();
            *record = match *record {
                StopRecord::NotRequested => StopRecord::Requested {
                    cause,
                    rounds: NonZeroU32::MIN,
                },
                StopRecord::Requested {
                    cause: first,
                    rounds,
                } => StopRecord::Requested {
                    cause: first,
                    rounds: rounds.saturating_add(1),
                },
            };
        }
        self.woken.notify_waiters();
    }

    /// The stop request as task code reads it. Pure read.
    fn state(&self) -> HostStopState {
        match *self.lock() {
            StopRecord::NotRequested => HostStopState::NotRequested,
            StopRecord::Requested { cause, .. } => HostStopState::Requested { cause },
        }
    }

    /// The rounds that asked the piece to stop. Pure read.
    fn rounds(&self) -> u32 {
        match *self.lock() {
            StopRecord::NotRequested => 0,
            StopRecord::Requested { rounds, .. } => rounds.get(),
        }
    }
}

/// The handle of one async run, for code outside the run's tokio task. A
/// host program takes it in the async body ([`current_run`]), keeps it, and
/// registers the work that it runs outside the Rust runtime through it from
/// any thread. It stays valid after the run ended; each method then answers
/// `RunEnded`.
///
/// The code of a wake-up (a durable body, a step body that a call of its
/// context runs, a graph builder) takes such a handle too: the work belongs to
/// the wake-up, whose end is written when nothing of it is alive.
///
/// The handle gives no cancel signal. A host whose work must see the
/// deadline or an operator cancel when they fire reads
/// [`run_cancel_signal`] in the async body too and keeps it next to the
/// handle: the stop request of host-held work
/// ([`HostWork::stop_requested`]) comes only at the cancel rounds, after the
/// cancel grace, and at the stop of left work. The first cancel round of an
/// inline step attempt that is stopped comes when its body ended or is dropped:
/// after the cancel grace at the timeout of the attempt, and at once at a stop
/// of its wake-up. The work of a body that ended by itself has the cancel grace
/// first, in an inline step and in a wake-up too.
#[derive(Clone)]
pub struct RunHandle {
    scope: RunScope,
}

impl fmt::Debug for RunHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunHandle")
            .field("occupant", &self.scope.occupant)
            .finish_non_exhaustive()
    }
}

/// The handle of the current run, taken by its async body or by work that
/// the body started with [`spawn_in_run`], or of the current wake-up, taken by
/// its code. Pure read.
///
/// Errors: [`RunHandleRefused::NotInAnAsyncRun`] outside such code, and on
/// the thread of a blocking body.
pub fn current_run() -> Result<RunHandle, RunHandleRefused> {
    RUN_SCOPE
        .try_with(|scope| RunHandle {
            scope: scope.clone(),
        })
        .map_err(|_outside_async_run| RunHandleRefused::NotInAnAsyncRun)
}

impl RunHandle {
    /// Start `future` as work of the run, named `name` in reports, from any
    /// task of the process: as [`spawn_in_run`], which takes the run of its
    /// caller.
    ///
    /// Errors: [`RunSpawnRefused::RunEnded`] and
    /// [`RunSpawnRefused::TooMuchWork`]; nothing was started then.
    pub fn spawn<F>(&self, name: &str, future: F) -> Result<JoinHandle<F::Output>, RunSpawnRefused>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let id = self.scope.register(name)?;
        Ok(self.scope.spawn_registered(id, name, future))
    }

    /// The latch of the end path of the run ([`enter_end_path`]), for a host
    /// that runs the end path outside the Rust runtime.
    pub fn enter_end_path(&self) -> EndPathEntry {
        self.scope.enter_end_path()
    }

    /// One block of end-path work of the run ([`end_path_step`]), for a host
    /// that runs the end path outside the Rust runtime.
    pub fn end_path_step(&self, work: u64) -> EndPathStep {
        self.scope.end_path_step(work)
    }

    /// Register a piece of work that the host runs outside the Rust runtime,
    /// named `name` in reports. It is alive in the run until the host ends
    /// it ([`HostWork::end`], or a drop of the returned value). A cancel
    /// round asks it to stop and does not remove it. Effects: one entry in
    /// the run's work set. It does not start anything.
    ///
    /// Errors: [`HostWorkRefused`]; nothing was registered then.
    pub fn register_host_work(&self, name: &str) -> Result<HostWork, HostWorkRefused> {
        let stop = Arc::new(HostStop::new());
        let id = self
            .scope
            .register_slot(name, AbortSlot::HostHeld(Arc::clone(&stop)))?;
        Ok(HostWork {
            ended: WorkEnded {
                shared: Arc::clone(&self.scope.shared),
                timing: self.scope.timing.clone(),
                id,
            },
            stop,
        })
    }
}

/// One piece of host-held work of a run. The piece leaves the run when the
/// host ends it ([`Self::end`]) or drops this value, so a host that loses
/// it cannot hold the run's seat. Keep it where the host keeps its own work
/// (for example its run table), not in the Rust future of the body: the
/// rounds drop that future, and the drop would end the piece while the
/// host's work runs on.
pub struct HostWork {
    ended: WorkEnded,
    stop: Arc<HostStop>,
}

impl fmt::Debug for HostWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostWork")
            .field("id", &self.ended.id)
            .field("stop", &self.stop.state())
            .finish()
    }
}

impl HostWork {
    /// Whether a cancel round asked the run's work to stop, and why. Pure
    /// read.
    pub fn stop_state(&self) -> HostStopState {
        self.stop.state()
    }

    /// Complete when a cancel round asks the run's work to stop; at once
    /// when a round asked already. The cause is the first round's.
    pub async fn stop_requested(&self) -> WorkStopCause {
        loop {
            let woken = self.stop.woken.notified();
            tokio::pin!(woken);
            // Registered before the check, so a round between the check and
            // the wait still wakes it.
            woken.as_mut().enable();
            match self.stop.state() {
                HostStopState::Requested { cause } => return cause,
                HostStopState::NotRequested => woken.await,
            }
        }
    }

    /// Complete when more than `rounds_seen` cancel rounds have asked the
    /// piece to stop; at once when that is so already. The value is the
    /// number of rounds that have asked so far. A host that asks its work
    /// to stop at each round (a cancel that the work may swallow) calls it
    /// again with the value it got, until the work ends. Pass 0 before the
    /// first round. Cancel safe.
    pub async fn stop_round_after(&self, rounds_seen: u32) -> u32 {
        loop {
            let woken = self.stop.woken.notified();
            tokio::pin!(woken);
            // Registered before the read, so a round between the read and
            // the wait still wakes it.
            woken.as_mut().enable();
            let rounds = self.stop.rounds();
            if rounds > rounds_seen {
                return rounds;
            }
            woken.await;
        }
    }

    /// The rounds that asked the piece to stop. Pure read.
    #[cfg(any(test, feature = "test-support"))]
    pub fn stop_rounds(&self) -> u32 {
        self.stop.rounds()
    }

    /// The piece ends: it leaves the run, and every wait for the run's work
    /// wakes.
    pub fn end(self) {
        let Self { ended, stop: _ } = self;
        drop(ended);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::events::{AttemptNumber, MaxRetries};

    /// The token of a run of attempt 1 of a new task.
    fn test_token() -> TaskAttempt {
        let task_id = uuid::Uuid::new_v4();
        TaskAttempt::new(
            task_id,
            task_id,
            AttemptNumber::SMALLEST,
            MaxRetries::SMALLEST,
        )
    }

    #[tokio::test]
    async fn a_spawn_outside_a_run_is_refused() {
        assert!(matches!(
            spawn_in_run("orphan", async {}),
            Err(RunSpawnRefused::NotInARun)
        ));
    }

    /// Python `test_run_mark.py`: work the body starts, and the work that
    /// work starts, carries the run; it is left work when the body returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_a_body_starts_belongs_to_its_run_and_ends_in_rounds() {
        let scope = RunScope::new(test_token());
        #[expect(
            clippy::async_yields_async,
            reason = "the body returns the handle of the work it started; that work is left work"
        )]
        let body = scope.spawn_body("app.tasks.body", async {
            spawn_in_run("outer", async {
                spawn_in_run("inner", tokio::time::sleep(Duration::from_secs(60)))
                    .expect("work of a run may start work");
                tokio::time::sleep(Duration::from_secs(60)).await;
            })
            .expect("a body may start work")
        });
        let _outer = body.await.expect("the body ends");
        // The inner spawn runs when the outer work is first polled.
        let _ = scope.wait_done(Duration::from_millis(200)).await;
        match scope.alive() {
            Alive::Work { count, names } => {
                assert_eq!(count.get(), 2);
                let names: Vec<&str> = names.iter().map(LeftoverName::as_str).collect();
                assert_eq!(names, ["outer", "inner"]);
            }
            Alive::Nothing => panic!("the work the body started is alive"),
        }
        scope.close();
        assert_eq!(scope.end_in_rounds().await, RoundsEnd::Ended);
        assert_eq!(scope.alive(), Alive::Nothing);
        assert_eq!(
            scope.wait_done(Duration::from_millis(10)).await,
            WorkWait::Done
        );
    }

    #[tokio::test]
    async fn a_signal_read_outside_a_run_is_refused() {
        assert!(matches!(
            run_cancel_signal(),
            Err(RunSignalRefused::NotInARun)
        ));
    }

    /// #657: the cancel signal of a run reaches its body and the work the
    /// body started; a run that ends within its grace leaves nothing alive.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_cancel_signal_reaches_the_body_and_its_work() {
        let scope = RunScope::new(test_token());
        let body = scope.spawn_body("app.tasks.body", async {
            let signal = run_cancel_signal().expect("a body reads the signal of its run");
            let work = spawn_in_run("watcher", async {
                let signal = run_cancel_signal().expect("work of a run reads its signal");
                signal.cancelled().await;
                signal.is_cancelled()
            })
            .expect("a body may start work");
            let before = signal.is_cancelled();
            signal.cancelled().await;
            let seen_by_work = work.await.expect("the work ends");
            (before, signal.is_cancelled(), seen_by_work)
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(matches!(scope.alive(), Alive::Work { .. }));
        assert_eq!(scope.fire_cancel(CancelCause::Deadline), Fire::Won);
        assert_eq!(body.await.expect("the body ends"), (false, true, true));
        assert_eq!(
            scope.wait_done(Duration::from_secs(1)).await,
            WorkWait::Done
        );
    }

    /// #657: a signal that fired before the read completes at once, and a
    /// second fire changes nothing: the first cause stays.
    #[tokio::test]
    async fn a_fired_signal_completes_at_once() {
        let scope = RunScope::new(test_token());
        assert_eq!(scope.fire_cancel(CancelCause::Operator), Fire::Won);
        assert_eq!(scope.fire_cancel(CancelCause::Deadline), Fire::AlreadyFired);
        let body = scope.spawn_body("app.tasks.body", async {
            let signal = run_cancel_signal().expect("a body reads the signal of its run");
            signal.cancelled().await;
            (signal.is_cancelled(), run_cancel_state())
        });
        assert_eq!(
            body.await.expect("the body ends"),
            (
                true,
                RunCancelState::Requested {
                    cause: CancelCause::Operator
                }
            )
        );
        assert_eq!(
            scope.cancel_state(),
            SignalState::Fired {
                cause: CancelCause::Operator
            }
        );
    }

    /// The cancel state of a run that runs and has no cancel is
    /// `NotRequested`; outside a run it is `NotInARun`.
    #[tokio::test]
    async fn the_cancel_state_names_a_run_with_no_cancel_and_no_run() {
        assert_eq!(run_cancel_state(), RunCancelState::NotInARun);
        let scope = RunScope::new(test_token());
        let body = scope.spawn_body("app.tasks.body", async { run_cancel_state() });
        assert_eq!(
            body.await.expect("the body ends"),
            RunCancelState::NotRequested
        );
    }

    /// The deadline that comes after an operator cancel keeps the operator
    /// as the cause, and work of the run reads the same cause.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_cause_stays_for_the_body_and_its_work() {
        let scope = RunScope::new(test_token());
        let body = scope.spawn_body("app.tasks.body", async {
            let signal = run_cancel_signal().expect("a body reads the signal of its run");
            let work = spawn_in_run("watcher", async {
                run_cancel_signal()
                    .expect("work of a run reads its signal")
                    .cancelled()
                    .await;
                run_cancel_state()
            })
            .expect("a body may start work");
            signal.cancelled().await;
            (run_cancel_state(), work.await.expect("the work ends"))
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(scope.fire_cancel(CancelCause::Operator), Fire::Won);
        assert_eq!(scope.fire_cancel(CancelCause::Deadline), Fire::AlreadyFired);
        let operator = RunCancelState::Requested {
            cause: CancelCause::Operator,
        };
        assert_eq!(body.await.expect("the body ends"), (operator, operator));
    }

    /// #657: a body that does not end within the grace after the signal is
    /// dropped by the cancel rounds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_body_that_ignores_the_signal_is_dropped_after_the_grace() {
        let scope = RunScope::new(test_token());
        let _body = scope.spawn_body(
            "app.tasks.body",
            tokio::time::sleep(Duration::from_secs(60)),
        );
        assert_eq!(scope.fire_cancel(CancelCause::Deadline), Fire::Won);
        assert_eq!(
            scope.wait_done(Duration::from_millis(100)).await,
            WorkWait::StillAlive
        );
        scope.close();
        assert_eq!(scope.end_in_rounds().await, RoundsEnd::Ended);
        assert_eq!(scope.alive(), Alive::Nothing);
    }

    #[tokio::test]
    async fn a_closed_run_takes_no_new_work() {
        let scope = RunScope::new(test_token());
        scope.close();
        assert_eq!(scope.register("late"), Err(RunSpawnRefused::RunEnded));
    }

    #[tokio::test]
    async fn a_run_holds_a_bounded_amount_of_work() {
        let scope = RunScope::new(test_token());
        for _ in 0..MAX_RUN_WORK {
            scope.register("work").expect("under the bound");
        }
        assert_eq!(
            scope.register("one more"),
            Err(RunSpawnRefused::TooMuchWork {
                bound: MAX_RUN_WORK
            })
        );
    }

    /// Work that holds a runtime thread in one poll cannot be aborted: it
    /// is stuck after the rounds, and the run waits for its end.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_that_holds_its_thread_is_stuck_after_the_rounds() {
        let scope = RunScope::new(test_token());
        let started = Instant::now();
        #[expect(
            clippy::async_yields_async,
            reason = "the body returns the handle of the work it started; that work is left work"
        )]
        let body = scope.spawn_body("app.tasks.body", async {
            spawn_in_run("holds", async {
                std::thread::sleep(Duration::from_secs(2));
            })
            .expect("a body may start work")
        });
        let _held = body.await.expect("the body ends");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(scope.end_in_rounds().await, RoundsEnd::Stuck);
        match scope.alive() {
            Alive::Work { count, names } => {
                let stuck = stuck_report(count, names);
                assert_eq!(stuck.tasks(), 1);
                assert_eq!(stuck.executor_items(), 0);
            }
            Alive::Nothing => panic!("the held work is alive"),
        }
        scope.wait_all_ended().await;
        assert!(started.elapsed() >= Duration::from_secs(2));
    }

    /// #875: in a timed run, a piece of work started with `spawn_in_run`
    /// has its own poll start under the run, named by the work, while it
    /// holds a runtime thread; it leaves the polls when it ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_of_a_timed_run_is_timed_under_the_run_until_it_ends() {
        let polls = RunPolls::new(std::time::Instant::now());
        let scope = RunScope::timed(polls.clone(), test_token(), RunCancelSignal::new());
        #[expect(
            clippy::async_yields_async,
            reason = "the body returns the handle of the work it started; that work is left work"
        )]
        let body = scope.spawn_body("app.tasks.body", async {
            spawn_in_run("holds", async {
                std::thread::sleep(Duration::from_millis(400));
            })
            .expect("a body may start work")
        });
        let _held = body.await.expect("the body ends");
        tokio::time::sleep(Duration::from_millis(150)).await;

        let now = millis_since(polls.epoch).saturating_add(1);
        match polls.longest_poll(now) {
            PollsNow::Longest {
                blocked_ms,
                location,
            } => {
                assert_eq!(location.as_str(), "holds");
                assert!(blocked_ms >= 100, "the poll started {blocked_ms} ms ago");
            }
            PollsNow::NoPollInProgress => panic!("the work holds its thread in one poll"),
        }

        assert_eq!(
            scope.wait_done(Duration::from_secs(2)).await,
            WorkWait::Done
        );
        let now = millis_since(polls.epoch).saturating_add(1);
        assert_eq!(polls.longest_poll(now), PollsNow::NoPollInProgress);
        assert!(
            polls.lock().is_empty(),
            "each future left the polls at its end"
        );
    }

    /// An untimed run (an isolated child) keeps no poll starts.
    #[tokio::test]
    async fn an_untimed_run_times_nothing() {
        let scope = RunScope::new(test_token());
        assert!(matches!(scope.timing, PollTiming::Untimed));
        let body = scope.spawn_body("app.tasks.body", async { 1 });
        assert_eq!(body.await.expect("the body ends"), 1);
    }

    #[test]
    fn a_report_names_the_first_ten_pieces_of_work() {
        let names: Vec<LeftoverName> = (0..10)
            .map(|n| LeftoverName::cut(&format!("w{n}")))
            .collect();
        let left = left_report(NonZeroU64::new(25).unwrap(), names.clone());
        assert_eq!(left.count().get(), 25);
        assert_eq!(left.names().len(), 10);
        assert_eq!(
            stuck_report(NonZeroU64::new(25).unwrap(), names).tasks(),
            25
        );
    }

    #[tokio::test]
    async fn a_token_read_outside_a_run_is_refused() {
        assert_eq!(run_fencing_token(), Err(FencingTokenRefused::NotInARun));
    }

    /// Two reads in one run give the token of the run, and so does work
    /// that the body started with `spawn_in_run`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_body_and_its_work_read_the_token_of_the_run() {
        let task_id = uuid::Uuid::new_v4();
        let attempt = TaskAttempt::new(
            task_id,
            task_id,
            AttemptNumber::try_from(2).expect("2 is an attempt"),
            MaxRetries::try_from(3).expect("3 is a retry budget"),
        );
        let token = attempt.fencing_token();
        let scope = RunScope::new(attempt);
        let body = scope.spawn_body("app.tasks.body", async {
            let first = run_fencing_token();
            let second = run_fencing_token();
            let work = spawn_in_run("reader", async { run_fencing_token() })
                .expect("a body may start work");
            let from_work = work.await.expect("the work ends");
            (first, second, from_work)
        });
        let (first, second, from_work) = body.await.expect("the body ends");
        assert_eq!(first, Ok(token));
        assert_eq!(second, Ok(token));
        assert_eq!(from_work, Ok(token));
        assert_eq!(scope.task_attempt().fencing_token(), token);
    }

    /// The body and its work read the attempt facts of the run: the attempt
    /// number and the retry budget of its frame.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_body_and_its_work_read_the_attempt_facts_of_the_run() {
        let task_id = uuid::Uuid::new_v4();
        let attempt = TaskAttempt::new(
            task_id,
            task_id,
            AttemptNumber::try_from(2).expect("2 is an attempt"),
            MaxRetries::try_from(3).expect("3 is a retry budget"),
        );
        let scope = RunScope::new(attempt.clone());
        let body = scope.spawn_body("app.tasks.body", async {
            let from_body = run_task_attempt();
            let work = spawn_in_run("reader", async { run_task_attempt() })
                .expect("a body may start work");
            (from_body, work.await.expect("the work ends"))
        });
        let (from_body, from_work) = body.await.expect("the body ends");
        assert_eq!(from_body, Ok(attempt.clone()));
        assert_eq!(from_work, Ok(attempt.clone()));
        assert_eq!(attempt.attempt().get(), 2);
        assert_eq!(attempt.retries_left().get(), 2);
    }

    #[tokio::test]
    async fn the_attempt_facts_read_outside_a_run_are_refused() {
        assert_eq!(run_task_attempt(), Err(TaskAttemptRefused::NotInARun));
    }

    /// Work that the body starts with plain `tokio::spawn` is not in the run,
    /// so it reads no token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_started_with_plain_tokio_spawn_reads_no_token() {
        let scope = RunScope::new(test_token());
        let body = scope.spawn_body("app.tasks.body", async {
            tokio::spawn(async { run_fencing_token() })
                .await
                .expect("the work ends")
        });
        assert_eq!(
            body.await.expect("the body ends"),
            Err(FencingTokenRefused::NotInARun)
        );
    }

    /// Two runs at once read their own tokens.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_runs_at_once_read_their_own_tokens() {
        let first = RunScope::new(test_token());
        let second = RunScope::new(test_token());
        let first_body = first.spawn_body("app.tasks.first", async { run_fencing_token() });
        let second_body = second.spawn_body("app.tasks.second", async { run_fencing_token() });
        assert_eq!(
            first_body.await.expect("the body ends"),
            Ok(first.task_attempt().fencing_token())
        );
        assert_eq!(
            second_body.await.expect("the body ends"),
            Ok(second.task_attempt().fencing_token())
        );
        assert_ne!(
            first.task_attempt().fencing_token(),
            second.task_attempt().fencing_token()
        );
    }

    /// The thread of a blocking body has the token while the body runs; the
    /// token goes with the end of the body, also with a panic, and never
    /// reaches a thread that the body starts.
    #[test]
    fn a_blocking_body_has_the_token_on_its_thread_while_it_runs() {
        let attempt = test_token();
        let token = attempt.fencing_token();
        let signal = RunCancelSignal::new();
        assert_eq!(run_fencing_token(), Err(FencingTokenRefused::NotInARun));
        let inside = in_blocking_run(
            attempt.clone(),
            signal.clone(),
            BlockingLatch::Signal,
            || (run_fencing_token(), run_fencing_token()),
        );
        assert_eq!(inside, (Ok(token), Ok(token)));
        assert_eq!(run_fencing_token(), Err(FencingTokenRefused::NotInARun));
        let other_thread = in_blocking_run(
            attempt.clone(),
            signal.clone(),
            BlockingLatch::Signal,
            || {
                std::thread::spawn(run_fencing_token)
                    .join()
                    .expect("the thread ends")
            },
        );
        assert_eq!(other_thread, Err(FencingTokenRefused::NotInARun));
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            in_blocking_run(attempt, signal.clone(), BlockingLatch::Signal, || {
                panic!("body panic")
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(run_fencing_token(), Err(FencingTokenRefused::NotInARun));
    }

    /// A blocking body reads the cancel state of its run on its thread: it
    /// sees an operator cancel that fires while it runs, and a thread that
    /// it starts is not in the run.
    #[test]
    fn a_blocking_body_reads_an_operator_cancel_on_its_thread() {
        let signal = RunCancelSignal::new();
        assert_eq!(run_cancel_state(), RunCancelState::NotInARun);
        let (before, after, other_thread) =
            in_blocking_run(test_token(), signal.clone(), BlockingLatch::Signal, || {
                let before = run_cancel_state();
                assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
                let after = run_cancel_state();
                let other_thread = std::thread::spawn(run_cancel_state)
                    .join()
                    .expect("the thread ends");
                (before, after, other_thread)
            });
        assert_eq!(before, RunCancelState::NotRequested);
        assert_eq!(
            after,
            RunCancelState::Requested {
                cause: CancelCause::Operator
            }
        );
        assert_eq!(other_thread, RunCancelState::NotInARun);
        assert!(run_cancel_signal().is_err());
        assert_eq!(run_cancel_state(), RunCancelState::NotInARun);
    }

    /// A wait that starts before the stop ends with the cause and the time
    /// of that stop.
    #[tokio::test]
    async fn a_wait_for_a_stop_request_ends_when_the_stop_reaches_the_run() {
        let signal = RunCancelSignal::new();
        let waiting = {
            let signal = signal.clone();
            tokio::spawn(async move { signal.wait_stop_request().await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        let at = DateTime::<Utc>::from_timestamp_micros(1_700_000_000_000_001).expect("a time");
        assert_eq!(signal.fire_at(CancelCause::Operator, at), Fire::Won);
        let stop = tokio::time::timeout(Duration::from_secs(20), waiting)
            .await
            .expect("the wait ends within the bound")
            .expect("the waiting task ends");
        assert_eq!(
            stop,
            RequestedStop {
                cause: CancelCause::Operator,
                requested_at: at,
            }
        );
    }

    /// A wait after the stop ends at its first poll. A cancel that replaced
    /// the notice of a worker drain is the stop that the next wait gives.
    #[tokio::test]
    async fn a_wait_after_the_stop_gives_the_stop_in_force_at_once() {
        let signal = RunCancelSignal::new();
        assert_eq!(signal.fire(CancelCause::WorkerDraining), Fire::Won);
        let drain = futures::FutureExt::now_or_never(signal.wait_stop_request());
        assert_eq!(
            drain.map(|stop| stop.cause),
            Some(CancelCause::WorkerDraining)
        );
        assert_eq!(signal.fire(CancelCause::Operator), Fire::Won);
        let cancel = futures::FutureExt::now_or_never(signal.wait_stop_request());
        assert_eq!(cancel.map(|stop| stop.cause), Some(CancelCause::Operator));
    }

    /// The return of the body is no stop: a wait goes on after it.
    #[tokio::test(start_paused = true)]
    async fn a_wait_for_a_stop_request_does_not_end_at_the_return_of_the_body() {
        let signal = RunCancelSignal::new();
        assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
        let waited = tokio::time::timeout(Duration::from_secs(60), signal.wait_stop_request());
        assert!(waited.await.is_err());
    }

    /// The handle of a run and its host-held work cross threads.
    #[test]
    fn a_run_handle_and_host_work_cross_threads() {
        fn crosses_threads<T: Send + Sync>() {}
        crosses_threads::<RunHandle>();
        crosses_threads::<HostWork>();
    }

    /// Outside an async run, and on the thread of a blocking body, no run
    /// handle is given.
    #[test]
    fn a_run_handle_outside_an_async_run_is_refused() {
        assert!(matches!(
            current_run(),
            Err(RunHandleRefused::NotInAnAsyncRun)
        ));
        let on_blocking_thread = in_blocking_run(
            test_token(),
            RunCancelSignal::new(),
            BlockingLatch::Signal,
            current_run,
        );
        assert!(matches!(
            on_blocking_thread,
            Err(RunHandleRefused::NotInAnAsyncRun)
        ));
    }

    /// A handle that the body took registers host-held work from a plain OS
    /// thread; the piece is alive in the run, with no stop request, until
    /// the host ends it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_handle_taken_in_the_body_registers_host_work_from_a_plain_thread() {
        let scope = RunScope::new(test_token());
        let body = scope.spawn_body("app.tasks.body", async {
            current_run().expect("an async body takes the handle of its run")
        });
        let handle = body.await.expect("the body ends");
        let work = std::thread::spawn(move || handle.register_host_work("host.promise"))
            .join()
            .expect("the thread ends")
            .expect("an open run takes host-held work");
        match scope.alive() {
            Alive::Work { count, names } => {
                assert_eq!(count.get(), 1);
                let names: Vec<&str> = names.iter().map(LeftoverName::as_str).collect();
                assert_eq!(names, ["host.promise"]);
            }
            Alive::Nothing => panic!("the host-held work is alive"),
        }
        assert_eq!(work.stop_state(), HostStopState::NotRequested);
        work.end();
        assert_eq!(scope.alive(), Alive::Nothing);
    }

    /// The 10,001st piece of one run is refused; nothing is registered.
    #[tokio::test]
    async fn the_host_work_past_the_bound_is_refused() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let held: Vec<HostWork> = (0..MAX_RUN_WORK)
            .map(|_| handle.register_host_work("piece").expect("under the bound"))
            .collect();
        assert_eq!(
            handle.register_host_work("one more").err(),
            Some(HostWorkRefused::TooMuchWork { bound: 10_000 })
        );
        assert_eq!(held.len(), MAX_RUN_WORK);
    }

    /// After the run closed, host-held work is refused.
    #[tokio::test]
    async fn a_closed_run_takes_no_host_work() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        scope.close();
        assert_eq!(
            handle.register_host_work("late").err(),
            Some(HostWorkRefused::RunEnded)
        );
    }

    /// A drop of the host-held work ends the piece and wakes a wait for the
    /// run's work.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_host_work_ends_the_piece_and_wakes_the_waiters() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let work = handle
            .register_host_work("host.promise")
            .expect("an open run takes host-held work");
        let waiting = scope.clone();
        let waiter = tokio::spawn(async move { waiting.wait_all_ended().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "the piece is alive");
        drop(work);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("the waiter wakes at the drop")
            .expect("the waiter ends");
        assert_eq!(scope.alive(), Alive::Nothing);
    }

    /// The cancel signal alone asks host-held work nothing; the first round
    /// completes a wait for the stop request with the signal's cause.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_round_asks_host_work_to_stop_with_the_signal_cause() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let work = handle
            .register_host_work("host.promise")
            .expect("an open run takes host-held work");
        assert_eq!(scope.fire_cancel(CancelCause::Deadline), Fire::Won);
        assert_eq!(work.stop_state(), HostStopState::NotRequested);
        scope.close();
        let (cause, rounds_end) = tokio::join!(work.stop_requested(), scope.end_in_rounds());
        assert_eq!(
            cause,
            WorkStopCause::RunCancelled {
                cause: CancelCause::Deadline
            }
        );
        assert_eq!(rounds_end, RoundsEnd::Stuck);
        work.end();
        assert_eq!(scope.alive(), Alive::Nothing);
    }

    /// Each round asks host-held work to stop and none removes it: it is
    /// stuck after the rounds, named in the stuck report, and the run waits
    /// until the host ends it. The rounds of a run whose signal did not fire
    /// stop left work.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_rounds_keep_host_work_until_the_host_ends_it() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let work = handle
            .register_host_work("host.promise")
            .expect("an open run takes host-held work");
        scope.close();
        assert_eq!(scope.end_in_rounds().await, RoundsEnd::Stuck);
        assert_eq!(work.stop_requested().await, WorkStopCause::LeftWork);
        assert_eq!(
            work.stop_state(),
            HostStopState::Requested {
                cause: WorkStopCause::LeftWork
            }
        );
        assert_eq!(work.stop_rounds(), 1 + EXTRA_CANCEL_ROUNDS);
        match scope.alive() {
            Alive::Work { count, names } => {
                let stuck = stuck_report(count, names);
                assert_eq!(stuck.tasks(), 1);
                assert_eq!(stuck.names()[0].as_str(), "host.promise");
            }
            Alive::Nothing => panic!("the rounds keep host-held work"),
        }
        let waiting = scope.clone();
        let waiter = tokio::spawn(async move { waiting.wait_all_ended().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "the run waits for the host");
        work.end();
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("the waiter wakes at the end")
            .expect("the waiter ends");
    }

    /// A host that asks its work to stop at each round (`stop_round_after`)
    /// sees every round: the three rounds of a run, one after the other, and
    /// a call with the count seen waits for the next round.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn host_work_sees_each_round_in_order() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let work = handle
            .register_host_work("host.promise")
            .expect("an open run takes host-held work");
        scope.close();
        let seen = async {
            let mut counts = Vec::new();
            let mut rounds_seen = 0;
            while rounds_seen < 1 + EXTRA_CANCEL_ROUNDS {
                rounds_seen = work.stop_round_after(rounds_seen).await;
                counts.push(rounds_seen);
            }
            counts
        };
        let (counts, rounds_end) = tokio::join!(seen, scope.end_in_rounds());
        assert_eq!(counts, [1, 2, 3]);
        assert_eq!(rounds_end, RoundsEnd::Stuck);
        assert!(
            tokio::time::timeout(Duration::from_millis(250), work.stop_round_after(3))
                .await
                .is_err(),
            "no fourth round comes"
        );
        work.end();
    }

    /// A run with nothing alive closes at the idle close: a later
    /// registration of host-held work is `RunEnded`.
    #[tokio::test]
    async fn an_idle_run_closes_and_takes_no_later_host_work() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        assert_eq!(scope.close_when_idle(), Alive::Nothing);
        assert_eq!(
            handle.register_host_work("late").err(),
            Some(HostWorkRefused::RunEnded)
        );
    }

    /// A run with work alive stays open at the idle close, and the close
    /// names that work.
    #[tokio::test]
    async fn a_run_with_work_alive_stays_open_at_the_idle_close() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let first = handle
            .register_host_work("host.promise")
            .expect("an open run takes host-held work");
        match scope.close_when_idle() {
            Alive::Work { count, names } => {
                assert_eq!(count.get(), 1);
                assert_eq!(names[0].as_str(), "host.promise");
            }
            Alive::Nothing => panic!("the host-held work is alive"),
        }
        let second = handle
            .register_host_work("host.later")
            .expect("a run with work alive stays open");
        first.end();
        second.end();
    }

    /// The wait for an idle run closes it when the work ended within the
    /// bound, and keeps it open when the work is alive at the bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_wait_for_an_idle_run_closes_it_only_when_nothing_is_alive() {
        let scope = RunScope::new(test_token());
        let handle = RunHandle {
            scope: scope.clone(),
        };
        let work = handle
            .register_host_work("host.promise")
            .expect("an open run takes host-held work");
        assert_eq!(
            scope.wait_idle_then_close(Duration::from_millis(100)).await,
            WorkWait::StillAlive
        );
        let more = handle
            .register_host_work("host.more")
            .expect("the run stays open while work is alive");
        let ender = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            work.end();
            more.end();
        });
        assert_eq!(
            scope.wait_idle_then_close(Duration::from_secs(2)).await,
            WorkWait::Done
        );
        ender.join().expect("the host thread ends");
        assert_eq!(
            handle.register_host_work("late").err(),
            Some(HostWorkRefused::RunEnded)
        );
    }

    /// The signal that a blocking body reads is the signal of its run: a fire
    /// from another thread reaches it.
    #[test]
    fn a_blocking_body_sees_a_fire_from_another_thread() {
        let signal = RunCancelSignal::new();
        let firer = signal.clone();
        let seen = in_blocking_run(test_token(), signal, BlockingLatch::Signal, move || {
            let fired = std::thread::spawn(move || firer.fire(CancelCause::Deadline))
                .join()
                .expect("the thread ends");
            assert_eq!(fired, Fire::Won);
            let read = run_cancel_signal().expect("a blocking body reads its signal");
            (read.is_cancelled(), run_cancel_state())
        });
        assert_eq!(
            seen,
            (
                true,
                RunCancelState::Requested {
                    cause: CancelCause::Deadline
                }
            )
        );
    }

    /// A host takes the latch where its blocking body starts, and asks it
    /// from the thread on which the body returned.
    #[test]
    fn the_latch_of_a_blocking_run_answers_on_another_thread() {
        let signal = RunCancelSignal::new();
        let enter_elsewhere = || {
            let latch = end_path_latch().expect("the thread of the body is in its run");
            std::thread::spawn(move || latch.enter())
                .join()
                .expect("the thread ends")
        };
        let entry = in_blocking_run(
            test_token(),
            signal.clone(),
            BlockingLatch::Signal,
            enter_elsewhere,
        );
        assert_eq!(entry, EndPathEntry::Latched);
        assert_eq!(signal.fire(CancelCause::Deadline), Fire::EndPath);

        let stopped = RunCancelSignal::new();
        assert_eq!(stopped.fire(CancelCause::Deadline), Fire::Won);
        let entry = in_blocking_run(
            test_token(),
            stopped,
            BlockingLatch::Signal,
            enter_elsewhere,
        );
        assert_eq!(
            entry,
            EndPathEntry::AlreadyStopped {
                cause: CancelCause::Deadline
            }
        );
    }

    #[test]
    fn outside_a_run_there_is_no_latch() {
        assert_eq!(end_path_latch().err(), Some(EndPathRefused::NotInARun));
    }

    #[test]
    fn the_refusals_of_spawn_and_cancel_signal_say_a_child() {
        assert_eq!(
            RunSpawnRefused::NotInARun.to_string(),
            "spawn_in_run was called outside the async body of a task run in a child"
        );
        assert_eq!(
            RunSignalRefused::NotInARun.to_string(),
            "run_cancel_signal was called outside the body of a task run in a child"
        );
    }

    #[tokio::test]
    async fn wake_up_time_limit_and_worker_draining_stop_causes_follow_their_signal_rules() {
        // WakeUpTimeLimit cancels a running body and supersedes an end path.
        let wake_signal = RunCancelSignal::new();
        assert_eq!(wake_signal.enter_end_path(), EndPathEntry::Latched);
        assert_eq!(wake_signal.fire(CancelCause::WakeUpTimeLimit), Fire::Won);
        assert_eq!(
            wake_signal.state(),
            SignalState::Fired {
                cause: CancelCause::WakeUpTimeLimit
            }
        );

        // WorkerDraining notifies a body without blocking enter_end_path, and
        // a later Operator cancel or ClaimLost supersedes it.
        let drain_signal = RunCancelSignal::new();
        assert_eq!(drain_signal.fire(CancelCause::WorkerDraining), Fire::Won);
        assert!(drain_signal.is_cancelled());
        assert_eq!(
            drain_signal.state(),
            SignalState::Fired {
                cause: CancelCause::WorkerDraining
            }
        );
        // Body finishes cleanly and latches its end path despite WorkerDraining.
        assert_eq!(drain_signal.enter_end_path(), EndPathEntry::Latched);
        // A late WorkerDraining in EndPath does not abort it.
        assert_eq!(
            drain_signal.fire(CancelCause::WorkerDraining),
            Fire::EndPath
        );

        // Operator cancel supersedes WorkerDraining.
        let upgraded = RunCancelSignal::new();
        assert_eq!(upgraded.fire(CancelCause::WorkerDraining), Fire::Won);
        assert_eq!(upgraded.fire(CancelCause::Operator), Fire::Won);
        assert_eq!(upgraded.cancelling_cause().await, CancelCause::Operator);

        // The body of an inline step attempt reads the signal of its attempt.
        let inline = InlineAttemptScope::new(test_token());
        let _fired: Fire = inline.fire(CancelCause::WakeUpTimeLimit);
        let seen = inline.run_body(async { run_cancel_state() }).await;
        assert_eq!(
            seen,
            RunCancelState::Requested {
                cause: CancelCause::WakeUpTimeLimit
            }
        );
    }
}

#[cfg(test)]
mod inline_attempt_tests {
    use super::*;
    use perennial_core_model::events::{AttemptNumber, MaxRetries};

    fn attempt_scope() -> InlineAttemptScope {
        let task_id = uuid::Uuid::new_v4();
        InlineAttemptScope::new(TaskAttempt::new(
            task_id,
            task_id,
            AttemptNumber::SMALLEST,
            MaxRetries::SMALLEST,
        ))
    }

    fn host_code() -> HostWork {
        current_run()
            .expect("the body runs in its attempt")
            .register_host_work("host code")
            .expect("the attempt takes work")
    }

    /// The host code of a body, which its host cancels when the body is
    /// dropped. It notes how many cancel rounds asked the code to stop before.
    struct CancelledAtDrop {
        code: HostWork,
        rounds_before: Arc<Mutex<Option<u32>>>,
    }

    impl Drop for CancelledAtDrop {
        fn drop(&mut self) {
            *self.rounds_before.lock().expect("the note") = Some(self.code.stop_rounds());
        }
    }

    #[tokio::test]
    async fn the_first_cancel_round_of_a_dropped_body_comes_before_its_drop() {
        let attempt = attempt_scope();
        let rounds_before = Arc::new(Mutex::new(None));
        let note = Arc::clone(&rounds_before);
        let body = attempt.run_body(async move {
            let _code = CancelledAtDrop {
                code: host_code(),
                rounds_before: note,
            };
            std::future::pending::<()>().await;
        });
        tokio::select! {
            biased;
            () = body => unreachable!("the body never ends"),
            () = tokio::task::yield_now() => {}
        }
        assert_eq!(*rounds_before.lock().expect("the note"), Some(1));
    }

    /// Runs a body that starts host code and returns after a stop of its
    /// attempt.
    async fn host_code_of_a_stopped_body(attempt: &InlineAttemptScope) -> HostWork {
        attempt
            .run_body(async {
                let _fired: Fire = attempt.fire(CancelCause::Deadline);
                host_code()
            })
            .await
    }

    /// The work of a body that ended by itself runs on, and nothing asks it to
    /// stop at that end.
    #[tokio::test]
    async fn the_work_of_a_body_that_ended_by_itself_is_not_asked_at_its_end() {
        let attempt = attempt_scope();
        let (run, code) = attempt
            .run_body(async {
                let run = current_run().expect("the body runs in its attempt");
                (run, host_code())
            })
            .await;
        assert_eq!(code.stop_rounds(), 0);
        assert!(run.register_host_work("next part").is_ok());
    }

    #[tokio::test]
    async fn an_attempt_whose_body_was_stopped_takes_no_new_work() {
        let attempt = attempt_scope();
        let run = attempt
            .run_body(async {
                let _fired: Fire = attempt.fire(CancelCause::Deadline);
                current_run().expect("the body runs in its attempt")
            })
            .await;
        assert_eq!(
            run.register_host_work("late").err(),
            Some(HostWorkRefused::RunEnded)
        );
        // Nothing is alive: the attempt is over at once.
        tokio::select! {
            biased;
            () = attempt.all_ended(Duration::from_secs(5)) => {}
            () = std::future::ready(()) => panic!("the attempt waits for nothing"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopped_attempt_is_over_after_its_host_code_which_is_asked_again_after_the_grace() {
        const GRACE: Duration = Duration::from_secs(5);
        const AFTER_THE_ROUNDS: Duration = Duration::from_secs(60);
        let attempt = attempt_scope();
        let code = host_code_of_a_stopped_body(&attempt).await;
        assert_eq!(code.stop_rounds(), 1, "the stop asks once");
        let ended_at = Instant::now();
        let host = tokio::spawn(async move {
            let _rounds = code.stop_round_after(1).await;
            let asked_again = ended_at.elapsed();
            tokio::time::sleep(AFTER_THE_ROUNDS).await;
            code.end();
            asked_again
        });

        attempt.all_ended(GRACE).await;

        let over = ended_at.elapsed();
        let asked_again = host.await.expect("the host code ends");
        assert!(asked_again >= GRACE, "asked again after {asked_again:?}");
        assert!(
            over >= asked_again + AFTER_THE_ROUNDS,
            "the attempt is over after {over:?}, while its host code ran"
        );
    }
}

/// A run with no worker and no database, for the unit tests of what a body
/// reads.
#[cfg(any(test, feature = "test-support"))]
pub mod test_run {
    #![cfg_attr(
        not(test),
        allow(
            clippy::unwrap_used,
            clippy::wildcard_enum_match_arm,
            clippy::large_futures,
            clippy::large_stack_frames,
            unused_macros,
            reason = "test helpers, open to the tests of another crate"
        )
    )]

    use super::*;
    use perennial_core_model::core::task::fencing::{AttemptPlace, TestRunPlace};
    use perennial_core_model::core::task::AttemptLineage;
    use perennial_core_model::events::{AttemptNumber, MaxRetries};

    /// The cancel state that a test run starts with. A test run is in a run, so
    /// it has no `NotInARun` state.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub(crate) enum TestRunCancel {
        /// The run runs, and no cancel was requested.
        NotRequested,
        /// A cancel was requested, with `cause`.
        Requested { cause: CancelCause },
    }

    /// The facts that a test run installs: the attempt facts and the cancel
    /// state that a body reads in place of a worker's run.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct TestRunFacts {
        task_id: uuid::Uuid,
        operation_chain_root: uuid::Uuid,
        lineage: AttemptLineage,
        attempt: AttemptNumber,
        max_retries: MaxRetries,
        cancel: TestRunCancel,
    }

    impl TestRunFacts {
        /// The facts of attempt `attempt` of task `task_id`, whose retry budget
        /// is `max_retries`, with no cancel requested. The run is a plain send
        /// and the first of its operation chain: its operation key is `task_id`.
        pub fn new(task_id: uuid::Uuid, attempt: AttemptNumber, max_retries: MaxRetries) -> Self {
            Self {
                task_id,
                operation_chain_root: task_id,
                lineage: AttemptLineage::of_plain_send(),
                attempt,
                max_retries,
                cancel: TestRunCancel::NotRequested,
            }
        }

        /// These facts for a run whose operation chain starts at the task run
        /// `operation_chain_root` and whose lineage (rerun epoch, origin and
        /// root origin) is `lineage`.
        pub(crate) fn in_lineage(
            self,
            operation_chain_root: uuid::Uuid,
            lineage: AttemptLineage,
        ) -> Self {
            Self {
                operation_chain_root,
                lineage,
                ..self
            }
        }

        /// These facts with the cancel state `cancel`.
        pub(crate) fn with_cancel(self, cancel: TestRunCancel) -> Self {
            Self { cancel, ..self }
        }

        fn scope(self) -> RunScope {
            let cancel = self.cancel;
            let scope = RunScope::new(
                TaskAttempt::new(
                    self.task_id,
                    self.operation_chain_root,
                    self.attempt,
                    self.max_retries,
                )
                .with_lineage(self.lineage)
                .placed(AttemptPlace::TestRun(TestRunPlace::NoDatabase)),
            );
            fire_requested_cancel(cancel, &scope.cancel_signal());
            scope
        }
    }

    fn fire_requested_cancel(cancel: TestRunCancel, signal: &RunCancelSignal) {
        match cancel {
            TestRunCancel::NotRequested => {}
            TestRunCancel::Requested { cause } => {
                let _fired: Fire = signal.fire(cause);
            }
        }
    }

    /// Run `future` as the async body of a run with the facts `facts`: while it
    /// runs, [`run_task_attempt`], [`run_fencing_token`], [`run_cancel_signal`],
    /// [`run_cancel_state`] and [`spawn_in_run`] read them, as in a worker
    /// child. When `future` ends, the run closes and the work that `future`
    /// started with [`spawn_in_run`] is aborted; the facts are gone after that.
    ///
    /// For a unit test of a task body. It sends nothing to a database and
    /// starts no child.
    pub async fn with_test_run_scope<F: Future>(facts: TestRunFacts, future: F) -> F::Output {
        let scope = facts.scope();
        let output = RUN_SCOPE.scope(scope.clone(), future).await;
        scope.close();
        scope.abort_alive();
        output
    }
}

#[cfg(test)]
mod stop_request_tests {
    use chrono::{Duration as TimeSpan, TimeZone};

    use super::test_run::{with_test_run_scope, TestRunCancel, TestRunFacts};
    use super::*;
    use perennial_core_model::events::{AttemptNumber, MaxRetries};

    fn test_facts() -> TestRunFacts {
        TestRunFacts::new(
            uuid::Uuid::from_u128(11),
            AttemptNumber::try_from(1).expect("an attempt number"),
            MaxRetries::try_from(0).expect("a retry budget"),
        )
    }

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0)
            .single()
            .expect("a time")
    }

    #[tokio::test]
    async fn a_run_that_no_stop_reached_has_no_stop_request() {
        with_test_run_scope(test_facts(), async {
            assert_eq!(run_stop_request(), RunStopRequest::NotRequested);
        })
        .await;
    }

    #[tokio::test]
    async fn the_first_stop_keeps_its_cause_and_the_time_at_which_it_reached_the_run() {
        with_test_run_scope(test_facts(), async {
            let signal = run_cancel_signal().expect("a run");
            assert_eq!(signal.fire_at(CancelCause::Operator, at()), Fire::Won);
            let later = at() + TimeSpan::hours(1);
            assert_eq!(
                signal.fire_at(CancelCause::ClaimLost, later),
                Fire::AlreadyFired
            );
            assert_eq!(
                run_stop_request(),
                RunStopRequest::Requested {
                    cause: CancelCause::Operator,
                    requested_at: at(),
                }
            );
            assert_eq!(signal.requested_at(), Some(at()));
        })
        .await;
    }

    /// How often a reader and a latch meet in the test below.
    const LATCHES_BESIDE_A_READER: u32 = 2_000;

    /// A helper thread of a body reads the stop request of its draining worker
    /// while the body returns and its end path takes the place of the drain. Each
    /// read gives the whole request, or none.
    #[test]
    fn a_stop_request_that_is_read_while_the_end_path_latches_is_answered() {
        for latch in 0..LATCHES_BESIDE_A_READER {
            let signal = RunCancelSignal::new();
            assert_eq!(signal.fire_at(CancelCause::WorkerDraining, at()), Fire::Won);
            let drain = RunStopRequest::Requested {
                cause: CancelCause::WorkerDraining,
                requested_at: at(),
            };
            let reads = std::sync::atomic::AtomicBool::new(false);
            std::thread::scope(|scope| {
                let reader =
                    scope.spawn(|| loop {
                        match signal.stop_request() {
                            RunStopRequest::NotRequested => return,
                            request @ (RunStopRequest::Requested { .. }
                            | RunStopRequest::NotInARun) => assert_eq!(request, drain),
                        }
                        reads.store(true, Ordering::Release);
                    });
                while !reads.load(Ordering::Acquire) && !reader.is_finished() {
                    std::hint::spin_loop();
                }
                assert_eq!(signal.enter_end_path(), EndPathEntry::Latched);
                assert!(
                    reader.join().is_ok(),
                    "latch {latch}: the read has an answer"
                );
            });
        }
    }

    /// A reader takes the state word one time, so no reader gets the cause of
    /// the drain with the time of the cancel that replaced it.
    #[tokio::test]
    async fn a_cancel_that_replaces_the_notice_of_a_drain_gives_its_own_cause_and_time() {
        with_test_run_scope(test_facts(), async {
            let signal = run_cancel_signal().expect("a run");
            let word = || signal.shared.state.load(Ordering::Acquire);
            let request = |cause, requested_at| RunStopRequest::Requested {
                cause,
                requested_at,
            };
            assert_eq!(signal.fire_at(CancelCause::WorkerDraining, at()), Fire::Won);
            let of_the_drain = word();
            let later = at() + TimeSpan::hours(1);
            assert_eq!(signal.fire_at(CancelCause::Operator, later), Fire::Won);
            let of_the_cancel = word();
            assert_eq!(
                [of_the_drain, of_the_cancel].map(stop_request_of),
                [
                    request(CancelCause::WorkerDraining, at()),
                    request(CancelCause::Operator, later),
                ]
            );
            assert_eq!(signal.stop_request(), stop_request_of(of_the_cancel));
        })
        .await;
    }

    #[tokio::test]
    async fn a_test_run_with_a_requested_cancel_gives_the_time_of_its_install() {
        let facts = test_facts().with_cancel(TestRunCancel::Requested {
            cause: CancelCause::Deadline,
        });
        let before = Utc::now();
        with_test_run_scope(facts, async move {
            let RunStopRequest::Requested {
                cause,
                requested_at,
            } = run_stop_request()
            else {
                panic!("the stop of the facts reached the run");
            };
            assert_eq!(cause, CancelCause::Deadline);
            assert!(requested_at >= before && requested_at <= Utc::now());
        })
        .await;
    }

    #[test]
    fn outside_a_run_there_is_no_stop_request_to_read() {
        assert_eq!(run_stop_request(), RunStopRequest::NotInARun);
    }

    #[tokio::test]
    async fn a_deadline_in_the_end_path_fires_no_stop_and_keeps_no_time() {
        with_test_run_scope(test_facts(), async {
            let signal = run_cancel_signal().expect("a run");
            assert_eq!(enter_end_path(), Ok(EndPathEntry::Latched));
            assert_eq!(signal.fire_at(CancelCause::Deadline, at()), Fire::EndPath);
            assert_eq!(signal.requested_at(), None);
            assert_eq!(run_stop_request(), RunStopRequest::NotRequested);
        })
        .await;
    }

    /// The body of a host returns on the loop of the host, outside the run.
    #[tokio::test]
    async fn the_latch_of_an_async_run_answers_on_another_thread() {
        with_test_run_scope(test_facts(), async {
            let signal = run_cancel_signal().expect("a run");
            let latch = end_path_latch().expect("a run");
            let entry = std::thread::spawn(move || latch.enter())
                .join()
                .expect("the thread ends");
            assert_eq!(entry, EndPathEntry::Latched);
            assert_eq!(signal.fire_at(CancelCause::Deadline, at()), Fire::EndPath);
        })
        .await;
    }
}

#[cfg(test)]
mod lineage_tests {
    use super::test_run::{with_test_run_scope, TestRunFacts};
    use super::*;
    use perennial_core_model::core::task::{AttemptLineage, AttemptOrigin, RerunEpoch};
    use perennial_core_model::events::{AttemptNumber, MaxRetries};
    use perennial_core_model::refusal::{RunId, TaskRunId};

    fn attempt_number() -> AttemptNumber {
        AttemptNumber::try_from(1).expect("an attempt number")
    }

    fn no_retries() -> MaxRetries {
        MaxRetries::try_from(0).expect("a retry budget")
    }

    #[tokio::test]
    async fn a_test_run_that_is_a_plain_send_reads_a_send_by_a_caller_that_starts_its_own_chain() {
        let task = uuid::Uuid::from_u128(11);
        let facts = TestRunFacts::new(task, attempt_number(), no_retries());
        let seen =
            with_test_run_scope(facts, async { run_task_attempt().expect("in a run") }).await;
        assert_eq!(seen.origin(), &AttemptOrigin::SentByCaller);
        assert_eq!(seen.root_origin(), &AttemptOrigin::SentByCaller);
        assert_eq!(seen.rerun_epoch(), RerunEpoch::NotARerun);
        assert_eq!(seen.fencing_token().operation_chain_root(), task);
    }

    #[tokio::test]
    async fn a_test_run_of_a_rerun_reads_its_source_as_its_origin_and_the_chain_of_its_first_run() {
        let first = uuid::Uuid::from_u128(1);
        let second = uuid::Uuid::from_u128(2);
        let third = uuid::Uuid::from_u128(3);
        let epoch = RerunEpoch::of_stored(Some(2)).expect("an epoch");
        let lineage = AttemptLineage::new(
            epoch,
            AttemptOrigin::RerunOf {
                source: RunId::Task(TaskRunId::new(second)),
            },
            AttemptOrigin::SentByCaller,
        );
        let facts =
            TestRunFacts::new(third, attempt_number(), no_retries()).in_lineage(first, lineage);
        let seen =
            with_test_run_scope(facts, async { run_task_attempt().expect("in a run") }).await;
        assert_eq!(
            seen.origin(),
            &AttemptOrigin::RerunOf {
                source: RunId::Task(TaskRunId::new(second))
            }
        );
        assert_eq!(seen.root_origin(), &AttemptOrigin::SentByCaller);
        assert_eq!(seen.rerun_epoch(), epoch);
        assert_eq!(seen.fencing_token().operation_chain_root(), first);
        assert_eq!(seen.fencing_token().value(), (2 << 16) | 1);
    }
}
