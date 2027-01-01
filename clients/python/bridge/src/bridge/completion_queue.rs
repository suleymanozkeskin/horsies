//! The async form of a core call: one completion queue per event loop, woken
//! through one file descriptor.
//!
//! - A call creates an asyncio future on the running loop and spawns the
//!   operation on the core runtime.
//! - The finished operation pushes its outcome into the loop's queue and
//!   writes one wake byte, only when no wake is pending. Core threads never
//!   take the GIL.
//! - The loop watches the read end with `loop.add_reader`. Its callback runs
//!   on the loop thread, which holds the GIL, and sets every finished future
//!   in one pass.
//! - A cancelled future is removed at once by its done callback. A cancelled
//!   read is dropped on the runtime; a cancelled write runs on to its end and
//!   its outcome is discarded with a DEBUG record. A cancelled service run
//!   ([`call_service_async`]) is asked to stop and runs on to its boundary;
//!   its outcome is discarded the same way.
//! - The queue also brings other work of a core thread to the loop, such as the
//!   start of a body ([`LoopArrivals`]). The loop drops its reader callback when it
//!   closes. That closes the queue: work that waits, and later work, is refused, and
//!   the futures with no answer go.
//!
//! The queues live in a `weakref.WeakKeyDictionary` keyed by the loop. A
//! queue and its wake socket pair go when the loop is collected. A pending future
//! holds its loop, so a loop with one is collected only after it closed.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::IntoPyObjectExt;
use tokio::sync::oneshot;

use perennial_core::operations::wire::run::{CallHolder, FullCallQueue};
use perennial_core::refusal::CoreComponent;

use super::service_run::StopSignal;
use super::{guard, guarded_into_result, CallKind};
use crate::defect::catch_defect;
use crate::logging::RecordLevel;
use crate::loop_turns::{turns_of_answers, LoopStep, LoopTurns, TurnUse};
use crate::process_core::{running_core, Core};

/// Most core calls that one event loop may have in flight, counted from the
/// submit to the drain of the outcome. A program can start app calls in any
/// number, so an app call past the bound gets its refusal and does not start
/// ([`call_async_unless_full`]). It bounds the outcomes waiting in the queue
/// too, with the few calls that always start: a close, a service run, a call on
/// an open transaction, a step of a workflow body, a progress write, a web request. A connection,
/// the step limit of a segment or the program itself bounds each of them.
pub const MAX_CALLS_IN_FLIGHT_PER_LOOP: usize = 65_536;

/// The full queue of one event loop, whose bound is `limit`.
pub fn full_loop(limit: usize) -> FullCallQueue {
    FullCallQueue {
        holder: CallHolder::EventLoop,
        limit,
    }
}

/// Most outcomes one wake hands to their futures. When a wake takes this
/// many, it wakes the loop again for the rest.
pub const MAX_DRAIN_BATCH: usize = 4_096;

/// Bytes read from the wake socket per wake. One byte is written per pending
/// wake, so a few bytes clear it.
const WAKE_READ_BYTES: usize = 64;

type CallId = u64;

/// Turns an outcome into its Python value on the loop thread.
type Completion = Box<dyn FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send>;

/// When the answer of a call reaches its future, on a loop whose answers take
/// turns ([`turns_of_answers`]). On any other loop each answer comes at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AnswerTurn {
    /// In a turn in which no other body is set going.
    OneEach,
    /// In the turn that finds it ([`call_async_at_once`]), and the end of a service
    /// run.
    AtOnce,
}

/// One finished operation.
struct Finished {
    id: CallId,
    turn: AnswerTurn,
    subject: &'static str,
    completion: Completion,
}

/// Work that a thread of the core brings to a loop. One of the two calls comes.
pub(crate) trait LoopArrival: Send {
    /// On the thread of `event_loop`. An error goes to the exception handler of the
    /// loop.
    fn arrive(self: Box<Self>, event_loop: &Bound<'_, PyAny>) -> PyResult<()>;

    /// The loop is closed.
    fn refused(self: Box<Self>);
}

/// What waits in a queue for the thread of the loop.
enum Arrival {
    Finished(Finished),
    Work(Box<dyn LoopArrival>),
}

/// The arrivals of a loop, in their order.
enum Inbox {
    Open(VecDeque<Arrival>),
    /// The loop dropped its reader callback, so nobody reads any more.
    Closed,
}

/// The side of a queue that core tasks hold.
struct WakeChannel {
    inbox: Mutex<Inbox>,
    wake_pending: AtomicBool,
    wake_writer: UnixStream,
    in_flight: AtomicUsize,
}

impl WakeChannel {
    /// An empty queue that wakes its loop through `wake_writer`.
    fn with(wake_writer: UnixStream) -> Self {
        Self {
            inbox: Mutex::new(Inbox::Open(VecDeque::new())),
            wake_pending: AtomicBool::new(false),
            wake_writer,
            in_flight: AtomicUsize::new(0),
        }
    }

    /// Queue `arrival` and wake the loop. A closed queue gives it back.
    fn push(&self, arrival: Arrival) -> Result<(), Arrival> {
        match &mut *self.lock_inbox() {
            Inbox::Open(waiting) => waiting.push_back(arrival),
            Inbox::Closed => return Err(arrival),
        }
        self.wake();
        Ok(())
    }

    /// Queue the outcome of a call. After the loop is gone nobody waits for it.
    fn push_finished(&self, finished: Finished) {
        let _nobody_waits = self.push(Arrival::Finished(finished));
    }

    fn lock_inbox(&self) -> MutexGuard<'_, Inbox> {
        // Each change is one step, so a panic under the lock left a valid inbox.
        self.inbox.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The first arrivals, at most [`MAX_DRAIN_BATCH`].
    fn take_batch(&self) -> Vec<Arrival> {
        match &mut *self.lock_inbox() {
            Inbox::Open(waiting) => {
                let taken = waiting.len().min(MAX_DRAIN_BATCH);
                waiting.drain(..taken).collect()
            }
            Inbox::Closed => Vec::new(),
        }
    }

    /// From now on the queue takes nothing. What waits is refused, after the lock is
    /// free: a refusal can wake a thread of the core that brings more.
    fn close(&self) {
        let left = std::mem::replace(&mut *self.lock_inbox(), Inbox::Closed);
        match left {
            Inbox::Closed => {}
            Inbox::Open(waiting) => {
                for arrival in waiting {
                    match arrival {
                        Arrival::Work(work) => work.refused(),
                        Arrival::Finished(_nobody_waits) => {}
                    }
                }
            }
        }
    }

    /// Write one wake byte unless a wake is pending.
    fn wake(&self) {
        if self.wake_pending.swap(true, Ordering::AcqRel) {
            return;
        }
        write_wake_byte(&self.wake_writer);
    }

    /// Count one more call in flight, also past the bound.
    fn count(&self) {
        let _previous = self.in_flight.fetch_add(1, Ordering::AcqRel);
    }

    /// Count one more call in flight, or give the bound that is reached.
    fn reserve(&self) -> Result<(), usize> {
        self.in_flight
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                match count < MAX_CALLS_IN_FLIGHT_PER_LOOP {
                    true => Some(count + 1),
                    false => None,
                }
            })
            .map(|_previous| ())
            .map_err(|_at_bound| MAX_CALLS_IN_FLIGHT_PER_LOOP)
    }

    /// Count one call less in flight.
    fn release(&self) {
        let _previous = self
            .in_flight
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                count.checked_sub(1)
            });
    }
}

/// Writes the byte that wakes the loop. A signal can interrupt the write, and the
/// flag of the wake is set already, so no later arrival would write a byte:
/// `write_all` writes again after each interrupt.
fn write_wake_byte(mut wake_writer: impl Write) {
    match wake_writer.write_all(&[1]) {
        Ok(()) => {}
        // A full socket already holds unread wake bytes.
        Err(error) if error.kind() == ErrorKind::WouldBlock => {}
        // The read end is closed: the loop is gone.
        Err(_closed) => {}
    }
}

/// How a cancel of the awaiting future reaches the operation.
enum CancelRoute {
    /// A read: the signal drops the operation on the runtime.
    DropOperation(oneshot::Sender<()>),
    /// A write: the operation runs on; only the future goes.
    Detach,
    /// A service run: the signal asks the run to stop; the run goes on to
    /// its boundary, and only the future goes.
    RequestStop(StopSignal),
}

/// What a cancel of the awaiting future does, chosen by the call form.
enum CancelPlan {
    DropOperation,
    Detach,
    RequestStop(StopSignal),
}

impl CancelPlan {
    /// The plan of a call of `kind`. Pure.
    fn of(kind: CallKind) -> Self {
        match kind {
            CallKind::Read => Self::DropOperation,
            CallKind::Write => Self::Detach,
        }
    }
}

/// A future that waits for an operation of this loop.
struct PendingCall {
    future: Py<PyAny>,
    cancel: CancelRoute,
}

/// The completion queue of one event loop. Only the loop thread and
/// submitting threads, both attached, touch the pending map.
struct LoopQueue {
    channel: Arc<WakeChannel>,
    wake_reader: UnixStream,
    pending: Mutex<HashMap<CallId, PendingCall>>,
    next_id: AtomicU64,
    /// The turns that the answers take; `None` when no worker watches the loop.
    turns: Option<LoopTurns>,
}

/// The answer of one call, which waits for its turn.
struct AnswerStep {
    queue: Arc<LoopQueue>,
    finished: Mutex<Option<Finished>>,
}

impl LoopStep for AnswerStep {
    fn run(&self, py: Python<'_>) -> TurnUse {
        let finished = self
            .finished
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match finished.map(|finished| self.queue.hand_over(py, finished)) {
            None => TurnUse::NotTaken,
            Some(Ok(used)) => used,
            Some(Err(error)) => {
                error.write_unraisable(py, None);
                TurnUse::NotTaken
            }
        }
    }
}

impl LoopQueue {
    /// Create the queue of `event_loop` and register its wake descriptor.
    fn open(py: Python<'_>, event_loop: &Bound<'_, PyAny>) -> PyResult<Arc<Self>> {
        let (wake_reader, wake_writer) = UnixStream::pair()?;
        wake_reader.set_nonblocking(true)?;
        wake_writer.set_nonblocking(true)?;
        let queue = Arc::new(Self {
            channel: Arc::new(WakeChannel::with(wake_writer)),
            wake_reader,
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            turns: turns_of_answers(event_loop)?,
        });
        let wake = Py::new(
            py,
            LoopWake {
                queue: Arc::clone(&queue),
            },
        )?;
        let _registered =
            event_loop.call_method1("add_reader", (queue.wake_reader.as_raw_fd(), wake))?;
        Ok(queue)
    }

    fn insert_pending(&self, id: CallId, call: PendingCall) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let _no_previous_call = pending.insert(id, call);
    }

    fn take_pending(&self, id: CallId) -> Option<PendingCall> {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        pending.remove(&id)
    }

    /// Drops the future of each call that has no answer. The loop is closed, so nobody
    /// awaits them, and each one holds the loop: the loop, this queue and its two
    /// sockets would stay in the memory. A read ends with its future, and every other
    /// operation runs on, as after a cancel of a write.
    fn drop_pending(&self) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let left = std::mem::take(&mut *pending);
        // The drop of a future can run Python code.
        drop(pending);
        drop(left);
    }

    /// Clear the wake, then take up to [`MAX_DRAIN_BATCH`] arrivals.
    fn take_arrivals(&self) -> Vec<Arrival> {
        self.take_arrivals_with(|| {})
    }

    /// [`Self::take_arrivals`], with `between_steps` called after step 1 and
    /// after step 2, where a push of a core thread can land:
    ///
    /// 1. Read the wake bytes.
    /// 2. Clear the wake flag. The swap acquires, so the arrival of every
    ///    push that set the flag before the clear is visible to step 3.
    /// 3. Take the arrivals.
    ///
    /// A push between 1 and 2 finds the flag set and writes no byte; step 3
    /// takes its arrival. A push after 2 finds the flag clear and writes a
    /// byte that step 1 did not read, so the loop wakes again. With the clear
    /// before the read, a push between them writes a byte that the read
    /// takes: the flag stays set with no byte in the socket, no later push
    /// writes one, and the loop never drains again.
    fn take_arrivals_with(&self, mut between_steps: impl FnMut()) -> Vec<Arrival> {
        let mut bytes = [0_u8; WAKE_READ_BYTES];
        // Nothing to read is not a failure: no wake byte is left.
        let _wake_bytes_cleared = (&self.wake_reader).read(&mut bytes);
        between_steps();
        let _wake_was_pending = self.channel.wake_pending.swap(false, Ordering::AcqRel);
        between_steps();
        self.channel.take_batch()
    }

    /// Set every finished future of this loop, or give each its turn
    /// ([`AnswerTurn`]), and do the other work that arrived. Runs on the loop
    /// thread. A failure of one arrival does not stop the others; the first one is
    /// raised into the loop's exception handler.
    ///
    /// Errors: that first failure, or no loop runs on this thread; then each arrival
    /// and the wake byte stay for the next call.
    fn drain(self: &Arc<Self>, py: Python<'_>) -> PyResult<()> {
        let event_loop = running_loop(py)?;
        let batch = self.take_arrivals();
        if batch.len() == MAX_DRAIN_BATCH {
            self.channel.wake();
        }
        let mut first_failure: Option<PyErr> = None;
        for arrival in batch {
            let given = match arrival {
                Arrival::Finished(finished) => self.give(&event_loop, finished),
                Arrival::Work(work) => work.arrive(&event_loop),
            };
            first_failure = first_failure.or(given.err());
        }
        match first_failure {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }

    /// Set the future of one finished call, or give it its turn.
    fn give(self: &Arc<Self>, event_loop: &Bound<'_, PyAny>, finished: Finished) -> PyResult<()> {
        match (&self.turns, finished.turn) {
            (Some(turns), AnswerTurn::OneEach) => turns.add(
                event_loop,
                Box::new(AnswerStep {
                    queue: Arc::clone(self),
                    finished: Mutex::new(Some(finished)),
                }),
            ),
            (Some(_), AnswerTurn::AtOnce) | (None, _) => {
                self.hand_over(event_loop.py(), finished).map(|_used| ())
            }
        }
    }

    /// Set the future of one finished call. The call is in flight until now, so
    /// the bound of the loop counts an answer that waits for its turn.
    fn hand_over(&self, py: Python<'_>, finished: Finished) -> PyResult<TurnUse> {
        self.channel.release();
        match self.take_pending(finished.id) {
            Some(call) => deliver(py, &call.future, finished.completion),
            None => {
                log_discarded(finished.subject);
                Ok(TurnUse::NotTaken)
            }
        }
    }
}

/// Set the result or the exception of a future that is not done.
///
/// A panic of the conversion of the outcome (a defect that the conversion
/// raises) is caught and set as the exception of the future, a
/// `PerennialDefect` with its subject and cause: it never unwinds through the
/// reader callback, which would leave the awaited future pending forever.
fn deliver(py: Python<'_>, future: &Py<PyAny>, completion: Completion) -> PyResult<TurnUse> {
    let future = future.bind(py);
    match future.call_method0("done")?.is_truthy()? {
        true => Ok(TurnUse::NotTaken),
        false => {
            let converted = catch_defect(py, CoreComponent::Dispatch, || completion(py));
            let _set = match converted {
                Ok(value) => future.call_method1("set_result", (value,))?,
                Err(error) => future.call_method1("set_exception", (error.into_value(py),))?,
            };
            Ok(TurnUse::Taken)
        }
    }
}

/// Record the end of an operation whose awaiting future was cancelled.
fn log_discarded(subject: &'static str) {
    if let Some(core) = running_core() {
        core.log().push_bridge_record(
            RecordLevel::Debug,
            format_args!(
                "{subject} ended after its awaiting future was cancelled; \
                 the outcome was discarded"
            ),
        );
    }
}

/// The value kept for a loop in the queue dictionary.
#[pyclass(module = "perennial._core", name = "_LoopQueue", frozen)]
struct LoopQueueHandle {
    queue: Arc<LoopQueue>,
}

/// The reader callback of a loop's wake descriptor.
#[pyclass(module = "perennial._core", name = "_LoopWake", frozen)]
struct LoopWake {
    queue: Arc<LoopQueue>,
}

#[pymethods]
impl LoopWake {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        self.queue.drain(py)
    }
}

/// The loop holds its reader callback until it closes.
impl Drop for LoopWake {
    fn drop(&mut self) {
        self.queue.channel.close();
        self.queue.drop_pending();
    }
}

/// The done callback of one call's future: on a cancel, it removes the
/// future and, for a read, drops the operation.
#[pyclass(module = "perennial._core", name = "_CallDone", frozen)]
struct CallDone {
    queue: Arc<LoopQueue>,
    id: CallId,
}

#[pymethods]
impl CallDone {
    fn __call__(&self, future: &Bound<'_, PyAny>) -> PyResult<()> {
        match future.call_method0("cancelled")?.is_truthy()? {
            false => Ok(()),
            true => {
                match self.queue.take_pending(self.id) {
                    Some(PendingCall {
                        cancel: CancelRoute::DropOperation(signal),
                        ..
                    }) => {
                        let _operation_already_ended = signal.send(());
                    }
                    Some(PendingCall {
                        cancel: CancelRoute::RequestStop(stop),
                        ..
                    }) => stop.request(),
                    // A write runs on; only its future goes. No entry: the
                    // outcome was already handed over.
                    Some(PendingCall {
                        cancel: CancelRoute::Detach,
                        ..
                    })
                    | None => {}
                }
                Ok(())
            }
        }
    }
}

static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static LOOP_QUEUES: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// The running loop of this thread. Raises `RuntimeError` when no loop runs.
fn running_loop(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    GET_RUNNING_LOOP
        .import(py, "asyncio", "get_running_loop")?
        .call0()
}

/// The running loop of this thread and its queue. Raises `RuntimeError`
/// when no loop runs, as `asyncio.get_running_loop` does.
fn running_loop_queue(py: Python<'_>) -> PyResult<(Bound<'_, PyAny>, Arc<LoopQueue>)> {
    let event_loop = running_loop(py)?;
    let queue = queue_of(&event_loop)?;
    Ok((event_loop, queue))
}

/// The queue of `event_loop`, which it gets at the first call. On the thread of
/// `event_loop`, or before it runs.
///
/// Errors: the system has no socket pair to give, or the loop takes no reader.
fn queue_of(event_loop: &Bound<'_, PyAny>) -> PyResult<Arc<LoopQueue>> {
    let py = event_loop.py();
    let queues = LOOP_QUEUES
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py
                .import("weakref")?
                .getattr("WeakKeyDictionary")?
                .call0()?
                .unbind())
        })?
        .bind(py);
    let found = queues.call_method1("get", (event_loop,))?;
    match found.is_none() {
        false => {
            let handle = found.cast::<LoopQueueHandle>()?;
            Ok(Arc::clone(&handle.get().queue))
        }
        true => {
            let queue = LoopQueue::open(py, event_loop)?;
            queues.set_item(
                event_loop,
                LoopQueueHandle {
                    queue: Arc::clone(&queue),
                },
            )?;
            Ok(queue)
        }
    }
}

/// The way of a thread of the core to one loop. It needs no interpreter.
#[derive(Clone)]
pub(crate) struct LoopArrivals {
    channel: Arc<WakeChannel>,
    /// The address of the loop. It names that loop while the queue is open: the loop
    /// holds the reader callback, whose drop closes the queue.
    loop_address: usize,
}

impl LoopArrivals {
    /// Errors: as [`queue_of`]. On the thread of `event_loop`, or before it runs.
    pub(crate) fn of(event_loop: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self {
            channel: Arc::clone(&queue_of(event_loop)?.channel),
            loop_address: event_loop.as_ptr() as usize,
        })
    }

    /// Whether this is the way to `event_loop`. Pure read.
    pub(crate) fn lead_to(&self, event_loop: &Bound<'_, PyAny>) -> bool {
        self.loop_address == event_loop.as_ptr() as usize
            && matches!(*self.channel.lock_inbox(), Inbox::Open(_))
    }

    /// Brings `work` to the thread of the loop. A closed loop refuses it.
    pub(crate) fn bring(&self, work: Box<dyn LoopArrival>) {
        match self.channel.push(Arrival::Work(work)) {
            Ok(()) | Err(Arrival::Finished(_)) => {}
            Err(Arrival::Work(work)) => work.refused(),
        }
    }
}

/// Start `op` on the core runtime and return an asyncio future of its
/// outcome, bound to the running loop of this thread.
///
/// Failure exits at the call: `RuntimeError` (no running loop), and errors of
/// the loop methods. Failure exits of
/// the future: `PanicException`, `CoreStopped`, and the error of the outcome
/// conversion.
pub fn call_async<'py, T, F>(
    py: Python<'py>,
    core: &'static Core,
    subject: &'static str,
    kind: CallKind,
    op: F,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    submit(
        py,
        core,
        subject,
        CancelPlan::of(kind),
        AnswerTurn::OneEach,
        op,
    )
}

/// [`call_async`] of the operation that `start` makes from `input`, for a call
/// that a program can start in any number. On a loop that has the most calls in
/// flight, `refuse` makes the answer from `input` and the bound: nothing starts,
/// and the future that comes back has the answer already. A call for which
/// `refuse` has no answer starts past the bound.
///
/// Failure exits: those of [`call_async`], and a defect of `refuse`.
pub fn call_async_unless_full<'py, I, T, F>(
    py: Python<'py>,
    core: &'static Core,
    subject: &'static str,
    (kind, input): (CallKind, I),
    refuse: impl FnOnce(&I, usize) -> Option<T>,
    start: impl FnOnce(I) -> F,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let running = running_loop_queue(py)?;
    if let Err(limit) = running.1.channel.reserve() {
        let answer = catch_defect(py, CoreComponent::ClientHandle, || {
            refuse(&input, limit)
                .map(|refusal| refusal.into_py_any(py))
                .transpose()
        })?;
        match answer {
            Some(answer) => {
                let future = running.0.call_method0("create_future")?;
                let _none = future.call_method1("set_result", (answer,))?;
                return Ok(future);
            }
            None => running.1.channel.count(),
        }
    }
    submit_counted(
        core,
        subject,
        CancelPlan::of(kind),
        AnswerTurn::OneEach,
        running,
        start(input),
    )
}

/// [`call_async`] for a call whose answer never waits for a turn of the loop:
///
/// - A stop request must reach its body also while many answers wait.
/// - A call on an open transaction: a wait would hold the transaction and its
///   connection. The connections bound how many such answers come together.
pub fn call_async_at_once<'py, T, F>(
    py: Python<'py>,
    core: &'static Core,
    subject: &'static str,
    kind: CallKind,
    op: F,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    submit(
        py,
        core,
        subject,
        CancelPlan::of(kind),
        AnswerTurn::AtOnce,
        op,
    )
}

/// Start the service run `run` on the core runtime and return an asyncio
/// future of its end, bound to the running loop of this thread. A cancel of
/// the future calls `stop`; the run goes on to its boundary. There is no
/// total bound.
///
/// Failure exits: those of [`call_async`].
pub fn call_service_async<'py, T, F>(
    py: Python<'py>,
    core: &'static Core,
    subject: &'static str,
    stop: StopSignal,
    run: F,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    submit(
        py,
        core,
        subject,
        CancelPlan::RequestStop(stop),
        AnswerTurn::AtOnce,
        run,
    )
}

/// A new future of `event_loop` with its call id, whose end `queue` hears of.
fn registered_future<'py>(
    event_loop: &Bound<'py, PyAny>,
    queue: &Arc<LoopQueue>,
) -> PyResult<(CallId, Bound<'py, PyAny>)> {
    let future = event_loop.call_method0("create_future")?;
    let id = queue.next_id.fetch_add(1, Ordering::Relaxed);
    let done = CallDone {
        queue: Arc::clone(queue),
        id,
    };
    let _registered = future.call_method1("add_done_callback", (done,))?;
    Ok((id, future))
}

/// The body of [`call_async`], [`call_async_at_once`] and [`call_service_async`].
fn submit<'py, T, F>(
    py: Python<'py>,
    core: &'static Core,
    subject: &'static str,
    plan: CancelPlan,
    turn: AnswerTurn,
    op: F,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let running = running_loop_queue(py)?;
    running.1.channel.count();
    submit_counted(core, subject, plan, turn, running, op)
}

/// Starts `op`, which the queue of `running` counts already. An error gives the
/// count back.
fn submit_counted<'py, T, F>(
    core: &'static Core,
    subject: &'static str,
    plan: CancelPlan,
    turn: AnswerTurn,
    (event_loop, queue): (Bound<'py, PyAny>, Arc<LoopQueue>),
    op: F,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let (id, future) =
        registered_future(&event_loop, &queue).inspect_err(|_error| queue.channel.release())?;
    let (cancel, cancel_signal) = match plan {
        CancelPlan::DropOperation => {
            let (signal, signalled) = oneshot::channel();
            (CancelRoute::DropOperation(signal), Some(signalled))
        }
        CancelPlan::Detach => (CancelRoute::Detach, None),
        CancelPlan::RequestStop(stop) => (CancelRoute::RequestStop(stop), None),
    };
    queue.insert_pending(
        id,
        PendingCall {
            future: future.clone().unbind(),
            cancel,
        },
    );
    let channel = Arc::clone(&queue.channel);
    let _detached = core.runtime_handle().spawn(async move {
        let guarded = guard(core, subject, Box::pin(op));
        let outcome = match cancel_signal {
            None => Some(guarded.await),
            Some(signalled) => tokio::select! {
                biased;
                outcome = guarded => Some(outcome),
                _cancelled_or_queue_gone = signalled => None,
            },
        };
        match outcome {
            Some(outcome) => channel.push_finished(Finished {
                id,
                turn,
                subject,
                completion: Box::new(move |py: Python<'_>| -> PyResult<Py<PyAny>> {
                    guarded_into_result(py, subject, outcome)?.into_py_any(py)
                }),
            }),
            None => channel.release(),
        }
    });
    Ok(future)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A queue with its wake socket pair and its channel, and no event loop:
    /// the tests drain it by hand.
    fn queue_without_loop() -> LoopQueue {
        let (wake_reader, wake_writer) = UnixStream::pair().expect("a socket pair opens");
        wake_reader
            .set_nonblocking(true)
            .expect("the read end turns nonblocking");
        wake_writer
            .set_nonblocking(true)
            .expect("the write end turns nonblocking");
        LoopQueue {
            channel: Arc::new(WakeChannel::with(wake_writer)),
            wake_reader,
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            turns: None,
        }
    }

    /// An outcome of call `id`. The tests never hand it to a future.
    fn finished(id: CallId) -> Finished {
        Finished {
            id,
            turn: AnswerTurn::OneEach,
            subject: "completion queue test",
            completion: Box::new(|py: Python<'_>| -> PyResult<Py<PyAny>> { Ok(py.None()) }),
        }
    }

    fn ids(batch: &[Arrival]) -> Vec<CallId> {
        let id = |arrival: &Arrival| match arrival {
            Arrival::Finished(finished) => finished.id,
            Arrival::Work(_) => panic!("these tests bring no work"),
        };
        batch.iter().map(id).collect()
    }

    /// Whether the wake socket holds a byte, as the loop's reader sees it.
    /// Reads the byte.
    fn loop_is_woken(queue: &LoopQueue) -> bool {
        let mut byte = [0_u8; 1];
        matches!((&queue.wake_reader).read(&mut byte), Ok(1))
    }

    /// Push call 1, then drain while call 2 is pushed after drain step
    /// `gap` (0: after the first step, 1: after the second). The ids that
    /// the drain took.
    fn drain_with_a_push_after_step(queue: &LoopQueue, gap: usize) -> Vec<CallId> {
        queue.channel.push_finished(finished(1));
        let mut step = 0;
        let batch = queue.take_arrivals_with(|| {
            if step == gap {
                queue.channel.push_finished(finished(2));
            }
            step += 1;
        });
        ids(&batch)
    }

    #[test]
    fn a_push_that_lands_inside_a_drain_leaves_the_next_push_a_wake() {
        for gap in 0..2 {
            let queue = queue_without_loop();
            assert_eq!(
                drain_with_a_push_after_step(&queue, gap),
                vec![1, 2],
                "after step {gap}: the drain takes both outcomes"
            );
            queue.channel.push_finished(finished(3));
            assert!(
                loop_is_woken(&queue),
                "after step {gap}: the push after the drain left no wake byte"
            );
            assert_eq!(ids(&queue.take_arrivals()), vec![3], "after step {gap}");
        }
    }

    /// This thread runs no loop, so nothing could do the work of an arrival. It
    /// stays, and its wake byte too.
    #[test]
    fn a_drain_with_no_running_loop_leaves_each_arrival() {
        Python::initialize();
        let queue = Arc::new(queue_without_loop());
        queue.channel.push_finished(finished(1));
        let drained = Python::attach(|py| queue.drain(py).map_err(|error| error.to_string()));
        assert!(
            matches!(&drained, Err(text) if text.contains("no running event loop")),
            "{drained:?}"
        );
        assert!(loop_is_woken(&queue));
        assert_eq!(ids(&queue.take_arrivals()), [1]);
    }

    #[test]
    fn pushes_before_a_drain_write_one_wake_byte() {
        let queue = queue_without_loop();
        queue.channel.push_finished(finished(1));
        queue.channel.push_finished(finished(2));
        assert!(loop_is_woken(&queue));
        assert!(
            !loop_is_woken(&queue),
            "the second push found the wake pending"
        );
        assert_eq!(ids(&queue.take_arrivals()), vec![1, 2]);
        queue.channel.push_finished(finished(3));
        assert!(loop_is_woken(&queue), "the drain cleared the wake");
    }

    /// A socket whose first write a signal interrupts.
    #[derive(Default)]
    struct InterruptedOnce {
        interrupts: usize,
        written: Vec<u8>,
    }

    impl Write for InterruptedOnce {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.interrupts == 0 {
                self.interrupts += 1;
                return Err(ErrorKind::Interrupted.into());
            }
            self.written.write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_signal_that_interrupts_the_wake_loses_no_wake_byte() {
        let mut wake_writer = InterruptedOnce::default();
        write_wake_byte(&mut wake_writer);
        assert_eq!(wake_writer.written, [1]);
    }

    /// A read whose operation goes on, with a future that nobody awaits. `signal` tells
    /// the operation that its future ended.
    #[pyclass(frozen)]
    struct ReadInFlight {
        signal: Mutex<Option<oneshot::Sender<()>>>,
    }

    #[pymethods]
    impl ReadInFlight {
        /// Begins the read on the running loop.
        fn begin(&self, py: Python<'_>) -> PyResult<()> {
            let (event_loop, queue) = running_loop_queue(py)?;
            let (id, future) = registered_future(&event_loop, &queue)?;
            let signal = self.signal.lock().expect("no panic under the lock").take();
            queue.insert_pending(
                id,
                PendingCall {
                    future: future.unbind(),
                    cancel: CancelRoute::DropOperation(signal.expect("it begins one time")),
                },
            );
            Ok(())
        }
    }

    /// The future of a call in flight holds the loop, and the queue of the loop holds
    /// the future.
    #[test]
    fn a_closed_loop_with_a_call_in_flight_leaves_the_memory() {
        Python::initialize();
        let (signal, mut future_ended) = oneshot::channel();
        let read = ReadInFlight {
            signal: Mutex::new(Some(signal)),
        };
        let is_gone = Python::attach(|py| -> PyResult<bool> {
            let names = pyo3::types::PyDict::new(py);
            names.set_item("read", Py::new(py, read)?)?;
            py.run(
                c"
import asyncio, gc, weakref

async def main():
    read.begin()

loop = asyncio.new_event_loop()
loop.run_until_complete(main())
seen = weakref.ref(loop)
loop.close()
del loop
gc.collect()
",
                Some(&names),
                None,
            )?;
            py.eval(c"seen() is None", Some(&names), None)?.extract()
        });
        assert!(matches!(is_gone, Ok(true)), "{is_gone:?}");
        let end = future_ended.try_recv();
        assert_eq!(end, Err(oneshot::error::TryRecvError::Closed));
    }

    /// The calls of a test on the queue of the running loop. Each one is answered
    /// as soon as it is made, so the answers come together.
    #[pyclass(frozen)]
    struct AnsweredCalls;

    #[pymethods]
    impl AnsweredCalls {
        /// The future of a call; with `at_once` its answer never waits for a turn.
        #[staticmethod]
        fn call(py: Python<'_>, at_once: bool) -> PyResult<Py<PyAny>> {
            let (event_loop, queue) = running_loop_queue(py)?;
            let future = event_loop.call_method0("create_future")?.unbind();
            let id = queue.next_id.fetch_add(1, Ordering::Relaxed);
            let _in_flight = queue.channel.reserve();
            queue.insert_pending(
                id,
                PendingCall {
                    future: future.clone_ref(py),
                    cancel: CancelRoute::Detach,
                },
            );
            let turn = match at_once {
                true => AnswerTurn::AtOnce,
                false => AnswerTurn::OneEach,
            };
            queue.channel.push_finished(Finished {
                turn,
                ..finished(id)
            });
            Ok(future)
        }

        /// The worker watches the running loop.
        #[staticmethod]
        fn serve(py: Python<'_>) -> PyResult<()> {
            crate::loop_turns::give_turns_to_answers(&running_loop(py)?)
        }

        /// The calls of the running loop that the queue still counts.
        #[staticmethod]
        fn in_flight(py: Python<'_>) -> PyResult<usize> {
            let (_event_loop, queue) = running_loop_queue(py)?;
            Ok(queue.channel.in_flight.load(Ordering::Acquire))
        }
    }

    /// `body(name, future)` awaits an answer and notes its name in `seen`, and in
    /// `together` how many bodies went on in that turn.
    const BODIES: &str = "
import asyncio

seen, together = [], []

async def body(name, future):
    await future
    seen.append(name)
    loop = asyncio.get_running_loop()
    if not together or together[-1][1]:
        together.append([0, False])
        turn = together[-1]
        loop.call_soon(lambda: turn.__setitem__(1, True))
    together[-1][0] += 1
";

    fn run(code: &str) {
        Python::initialize();
        Python::attach(|py| -> PyResult<()> {
            let names = pyo3::types::PyDict::new(py);
            names.set_item("calls", py.get_type::<AnsweredCalls>())?;
            let code = std::ffi::CString::new(format!("{BODIES}{code}"))?;
            py.run(&code, Some(&names), None)
        })
        .expect("each assertion of the code holds");
    }

    #[test]
    fn answers_that_come_together_get_one_turn_each_on_a_served_loop() {
        run("
async def main():
    calls.serve()
    await asyncio.gather(*(body(number, calls.call(False)) for number in range(50)))
    assert seen == list(range(50)), seen
    assert [count for count, _ in together] == [1] * 50, together
    assert calls.in_flight() == 0

asyncio.run(main())
");
    }

    #[test]
    fn answers_on_a_loop_that_no_worker_watches_come_together() {
        run("
async def main():
    await asyncio.gather(*(body(number, calls.call(False)) for number in range(50)))
    assert [count for count, _ in together] == [50], together

asyncio.run(main())
");
    }

    #[test]
    fn a_stop_request_does_not_wait_behind_the_answers() {
        run("
async def main():
    calls.serve()
    bodies = [body(number, calls.call(False)) for number in range(50)]
    await asyncio.gather(*bodies, body('stop', calls.call(True)))
    assert seen.index('stop') < 3, seen
    assert [name for name in seen if name != 'stop'] == list(range(50)), seen

asyncio.run(main())
");
    }

    #[test]
    fn a_cancelled_call_takes_no_turn() {
        run("
async def main():
    calls.serve()
    futures = [calls.call(False) for _ in range(6)]
    bodies = [asyncio.create_task(body(number, future)) for number, future in enumerate(futures)]
    for number in (1, 2, 4):
        futures[number].cancel()
    ends = await asyncio.gather(*bodies, return_exceptions=True)
    assert seen == [0, 3, 5], seen
    assert [count for count, _ in together] == [1, 1, 1], together
    assert [type(end).__name__ for end in ends if end is not None] == ['CancelledError'] * 3, ends
    assert calls.in_flight() == 0

asyncio.run(main())
");
    }
}
