//! The work of an async body on the event loop: the asyncio task of the body
//! itself, the tasks that it leaves behind, and its calls in the default
//! executor of the loop. The body is an attempt of a task, or a durable body in
//! its wake-up; the wake-up is then the run of this text.
//!
//! An async attempt, and a wake-up, end only when the coroutine and all the
//! work that it started have ended. The core child host owns that rule: it waits
//! for the work of the run, then asks it to stop in cancel rounds, and reports
//! what stays alive. Work that runs on the host's event loop is known to the
//! core only when the host registers it as host-held work of the run
//! (`RunHandle::register_host_work`). This module does that registration for
//! Python.
//!
//! - The body is one piece of host-held work from before its start
//!   ([`RunTasks::hold_body`]). The core drops the Rust future of a body that
//!   it stops, and that future is not the coroutine: the piece keeps the seat
//!   of the run until the coroutine ended ([`RunTasks::stop_body`]).
//! - The context of the body carries the mark of its run (the
//!   [`LoopOccupant`](crate::loop_occupant::LoopOccupant)): every task that
//!   the body creates, and every task that such a task creates, copies it.
//! - When the body's coroutine ends, [`RunTasks::adopt_alive`] registers one
//!   piece of host-held work for each task that is alive and carries the
//!   mark, before the body's answer reaches the core. The core then sees the
//!   left work when the body returns.
//! - A registered task that ends registers the tasks that it started first,
//!   then ends its own piece. The run's work set is never empty between a
//!   task and the tasks that it started.
//! - Each cancel round of the core asks every piece to stop: the watcher of
//!   the piece cancels its task on the loop thread, once per round. A task
//!   may swallow a cancel; the next round cancels it again.
//! - A run that the core stops takes no new piece. A task that such a body,
//!   or a left task, leaves then stays under the piece of the task that
//!   ended: it is cancelled at once and at each later round, and that piece
//!   ends with the last task under it.
//! - A call that the body, or a task that it started, makes in the default
//!   executor of the loop is one piece until the call ended
//!   ([`RunTasks::hold_call`]). A thread cannot be cancelled: a call that
//!   goes on after the cancel rounds keeps the seat of its run.
//!
//! What is tracked: the body, the asyncio tasks (made with `create_task`,
//! `ensure_future`, a task group, `gather` or `asyncio.Task(...)`) that exist
//! when the body's coroutine ends, tasks that those tasks start, and the
//! calls in the default executor. What is not tracked: a thread or an
//! executor of the body's own, and a task that a timer callback creates after
//! the last tracked task ended.
//!
//! A task that the core refuses as work, with no piece to stay under (the run
//! ended before, or it holds the most work that a run may hold), is cancelled
//! at once: the run cannot wait for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use horsies_core::host::{
    current_run, EndPathEntry, EndPathStep, HostStopState, HostWork, HostWorkRefused, RunHandle,
};
use pyo3::prelude::*;
use tokio::sync::oneshot;

use crate::loop_occupant::loop_occupant;

/// A piece of host-held work of a run. It ends when the last holder drops it:
/// the watcher of its task, and the watchers of the tasks that stay under it.
pub(crate) type Piece = Arc<HostWork>;

/// The work of one async run on the host's loop: its handle in the core, and
/// the tasks registered so far.
pub(crate) struct RunTasks {
    handle: RunHandle,
    /// The piece of the body, once it is held ([`RunTasks::hold_body`]).
    body: OnceLock<Weak<HostWork>>,
    runtime: tokio::runtime::Handle,
    /// Set when `HeldStepsTaskFactory` observed the body's own task creation on
    /// this loop. When true and `child_tasks == 0`, no child task was spawned
    /// through the loop task factory.
    factory_active: AtomicBool,
    /// Number of child tasks observed by `HeldStepsTaskFactory` for this run.
    child_tasks: AtomicUsize,
    /// The piece of each task that is registered and not ended, by the
    /// identity of the task. A registered task is held by its watcher, so its
    /// identity is not reused while it is in this map.
    registered: Mutex<HashMap<usize, Weak<HostWork>>>,
}

impl RunTasks {
    /// The tracker of the run, or of the wake-up, that the calling code is the
    /// async body of, or `None` outside a scope of the core (a test runtime).
    /// Call it inside the body's future, on a tokio runtime.
    pub(crate) fn of_current_run() -> Option<Arc<Self>> {
        let handle = current_run().ok()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        Some(Arc::new(Self {
            handle,
            body: OnceLock::new(),
            runtime,
            factory_active: AtomicBool::new(false),
            child_tasks: AtomicUsize::new(0),
            registered: Mutex::new(HashMap::new()),
        }))
    }

    /// Record that `HeldStepsTaskFactory` saw a task created for this run.
    /// The first call is the body's own task created by `PyCoroStart`; every
    /// subsequent call is a child task spawned by the body or its descendants.
    pub(crate) fn note_task_created(&self) {
        if self.factory_active.swap(true, Ordering::AcqRel) {
            self.child_tasks.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Enter the body of the run into its work, named `name` in the reports,
    /// before the loop starts it. The body is alive in the run until the
    /// returned piece is dropped.
    ///
    /// Errors: the refusal of the core; nothing is entered, and the body must
    /// not start.
    pub(crate) fn hold_body(&self, name: &str) -> Result<Piece, HostWorkRefused> {
        let piece = Arc::new(self.handle.register_host_work(name)?);
        let _one_body = self.body.set(Arc::downgrade(&piece));
        Ok(piece)
    }

    /// The latch of the end path of the run ([`RunHandle::enter_end_path`]).
    pub(crate) fn enter_end_path(&self) -> EndPathEntry {
        self.handle.enter_end_path()
    }

    /// Count a block of the end path of the run ([`RunHandle::end_path_step`]).
    pub(crate) fn end_path_step(&self, work: u64) -> EndPathStep {
        self.handle.end_path_step(work)
    }

    /// Hold `call`, the `concurrent.futures.Future` of a call that the run
    /// made in the default executor of its loop, as work of the run named
    /// `name`, until the call ended. A run that takes no new piece (the core
    /// stops it, or it holds the most work that a run may hold) holds the call
    /// under a piece that is alive. Effects: one done callback, with a piece;
    /// none when no work of the run is alive.
    pub(crate) fn hold_call(&self, call: &Bound<'_, PyAny>, name: &str) -> PyResult<()> {
        let held = match self.handle.register_host_work(name) {
            Ok(work) => Some(Arc::new(work)),
            Err(HostWorkRefused::RunEnded | HostWorkRefused::TooMuchWork { .. }) => {
                self.any_alive_piece()
            }
        };
        let Some(piece) = held else {
            return Ok(());
        };
        let ended = CallEnded {
            piece: Mutex::new(Some(piece)),
        };
        let _registered =
            call.call_method1(pyo3::intern!(call.py(), "add_done_callback"), (ended,))?;
        Ok(())
    }

    /// A piece of the run that is alive: the one of the body, else the one of
    /// a task that the body left. Pure read.
    fn any_alive_piece(&self) -> Option<Piece> {
        self.body
            .get()
            .and_then(Weak::upgrade)
            .or_else(|| self.lock_registered().values().find_map(Weak::upgrade))
    }

    /// Stop the body of the run, whose Rust future is gone: cancel its
    /// asyncio task `task` on `event_loop` now and at each later cancel round
    /// of the run, and hold `piece` until `ended` says that the task ended.
    /// Effects: one watcher on the runtime of the run.
    pub(crate) fn stop_body<T: Send + 'static>(
        &self,
        piece: Piece,
        task: Py<PyAny>,
        event_loop: Py<PyAny>,
        ended: oneshot::Receiver<T>,
    ) {
        let rounds_seen = rounds_asked(&piece);
        cancel_on_loop(&task, &event_loop);
        let watcher = watch_piece(piece, rounds_seen, ended, task, event_loop);
        let _detached = self.runtime.spawn(watcher);
    }

    /// Register every task of `event_loop` that is alive, carries the mark of
    /// this run and is not registered yet. `under` is the piece of the task
    /// that ended: a task that the run takes no more stays under it. Call it
    /// on the loop's thread. Effects: one done callback and one watcher for
    /// each such task, with a piece of its own or under `under`; a task with
    /// neither is cancelled.
    pub(crate) fn adopt_alive(
        self: &Arc<Self>,
        py: Python<'_>,
        event_loop: &Bound<'_, PyAny>,
        under: &Weak<HostWork>,
    ) -> PyResult<()> {
        if self.factory_active.load(Ordering::Acquire)
            && self.child_tasks.load(Ordering::Acquire) == 0
        {
            return Ok(());
        }
        let alive = py
            .import("asyncio")?
            .call_method1(pyo3::intern!(py, "all_tasks"), (event_loop,))?;
        for task in alive.try_iter()? {
            let task = task?;
            let context = task.call_method0(pyo3::intern!(py, "get_context"))?;
            let occupant = loop_occupant(py, Some(&context))?;
            if occupant.is_some_and(|occupant| occupant.get().is_of_run(self)) {
                self.adopt(&task, event_loop, under)?;
            }
        }
        Ok(())
    }

    fn adopt(
        self: &Arc<Self>,
        task: &Bound<'_, PyAny>,
        event_loop: &Bound<'_, PyAny>,
        under: &Weak<HostWork>,
    ) -> PyResult<()> {
        let key = task.as_ptr() as usize;
        match self.lock_registered().entry(key) {
            Entry::Occupied(_) => return Ok(()),
            Entry::Vacant(place) => {
                let _no_piece_yet = place.insert(Weak::new());
            }
        }
        let own = self.handle.register_host_work(&piece_name(task));
        let (piece, rounds_seen) = match (own, under.upgrade()) {
            (Ok(work), _) => (Arc::new(work), 0),
            (Err(HostWorkRefused::RunEnded), Some(held)) => {
                task.call_method0(pyo3::intern!(task.py(), "cancel"))?;
                let rounds_seen = rounds_asked(&held);
                (held, rounds_seen)
            }
            (Err(HostWorkRefused::RunEnded), None)
            | (Err(HostWorkRefused::TooMuchWork { .. }), _) => {
                self.lock_registered().remove(&key);
                task.call_method0(pyo3::intern!(task.py(), "cancel"))?;
                return Ok(());
            }
        };
        let _no_piece = self.lock_registered().insert(key, Arc::downgrade(&piece));
        let (ended_tx, ended_rx) = oneshot::channel();
        let done = PieceDone {
            tracker: Arc::clone(self),
            key,
            piece: Arc::downgrade(&piece),
            ended: Mutex::new(Some(ended_tx)),
        };
        if let Err(error) =
            task.call_method1(pyo3::intern!(task.py(), "add_done_callback"), (done,))
        {
            self.lock_registered().remove(&key);
            return Err(error);
        }
        let watcher = watch_piece(
            piece,
            rounds_seen,
            ended_rx,
            task.clone().unbind(),
            event_loop.clone().unbind(),
        );
        let _detached = self.runtime.spawn(watcher);
        Ok(())
    }

    fn lock_registered(&self) -> MutexGuard<'_, HashMap<usize, Weak<HostWork>>> {
        // Each entry is written in one step; a panic while the map was locked left a valid map.
        self.registered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The name of a task in the core's left-work reports: its coroutine's
/// qualified name, or the task's own name when the coroutine has none.
fn piece_name(task: &Bound<'_, PyAny>) -> String {
    let coroutine_name = task
        .call_method0(pyo3::intern!(task.py(), "get_coro"))
        .and_then(|coroutine| coroutine.getattr(pyo3::intern!(task.py(), "__qualname__")))
        .and_then(|name| name.extract::<String>());
    match coroutine_name {
        Ok(name) => name,
        Err(_no_coroutine_name) => task
            .call_method0(pyo3::intern!(task.py(), "get_name"))
            .and_then(|name| name.extract::<String>())
            .unwrap_or_else(|_unnamed| "asyncio task".to_owned()),
    }
}

/// The done callback of a registered task: it registers the tasks that the
/// ended task left, then lets the watcher end the task's piece.
#[pyclass(module = "horsies._core", name = "_PieceDone", frozen)]
struct PieceDone {
    tracker: Arc<RunTasks>,
    key: usize,
    /// The piece of the task; its watcher holds it.
    piece: Weak<HostWork>,
    ended: Mutex<Option<oneshot::Sender<()>>>,
}

#[pymethods]
impl PieceDone {
    fn __call__(&self, py: Python<'_>, task: &Bound<'_, PyAny>) {
        match task
            .call_method0(pyo3::intern!(py, "get_loop"))
            .and_then(|event_loop| self.tracker.adopt_alive(py, &event_loop, &self.piece))
        {
            Ok(()) => {}
            Err(error) => error.write_unraisable(py, Some(task)),
        }
        self.tracker.lock_registered().remove(&self.key);
        let sender = self
            .ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(sender) = sender {
            // A watcher that is gone has ended its piece already.
            let _watcher_gone = sender.send(());
        }
    }
}

/// The done callback of a call in the default executor: it ends the piece of
/// the call. `concurrent.futures` runs it on the thread of the call.
#[pyclass(module = "horsies._core", name = "_CallEnded", frozen)]
struct CallEnded {
    piece: Mutex<Option<Piece>>,
}

#[pymethods]
impl CallEnded {
    fn __call__(&self, _call: &Bound<'_, PyAny>) {
        let ended = self
            .piece
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(ended);
    }
}

/// The cancel rounds that `piece` counts as seen for a task that is cancelled
/// now: the first round when one asked already. Pure read.
fn rounds_asked(piece: &HostWork) -> u32 {
    match piece.stop_state() {
        HostStopState::NotRequested => 0,
        HostStopState::Requested { .. } => 1,
    }
}

/// Holds one piece of host-held work until its task ends, and cancels the
/// task at each cancel round of the core after `rounds_seen`. A sender that
/// is dropped without a send (the loop never ran the done callback) ends the
/// hold as well. The piece ends with the last holder.
async fn watch_piece<T>(
    piece: Piece,
    mut rounds_seen: u32,
    mut ended: oneshot::Receiver<T>,
    task: Py<PyAny>,
    event_loop: Py<PyAny>,
) {
    loop {
        tokio::select! {
            _task_ended = &mut ended => break,
            rounds = piece.stop_round_after(rounds_seen) => {
                rounds_seen = rounds;
                cancel_on_loop(&task, &event_loop);
            }
        }
    }
    drop(piece);
}

/// Cancel `task` on its loop's thread. A loop that is closed has no task to
/// cancel: the error goes to the unraisable hook.
pub(crate) fn cancel_on_loop(task: &Py<PyAny>, event_loop: &Py<PyAny>) {
    let _interpreter_alive = Python::try_attach(|py| {
        let scheduled = task
            .bind(py)
            .getattr(pyo3::intern!(py, "cancel"))
            .and_then(|cancel| {
                event_loop
                    .bind(py)
                    .call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (cancel,))
            });
        if let Err(error) = scheduled {
            error.write_unraisable(py, Some(task.bind(py)));
        }
    });
}
