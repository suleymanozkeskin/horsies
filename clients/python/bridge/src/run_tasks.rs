//! The asyncio tasks that an async task body leaves behind.
//!
//! An async attempt ends only when its coroutine and every asyncio task that
//! it started have ended (the left work of the attempt). The core child host
//! owns that rule: it waits for the work of the run, then asks it to stop in
//! cancel rounds, and reports what stays alive. Work that runs on the host's
//! event loop is known to the core only when the host registers it as
//! host-held work of the run (`RunHandle::register_host_work`). This module
//! does that registration for Python.
//!
//! - A run marks the context of its body (`contextvars`): every task that the
//!   body creates, and every task that such a task creates, copies the mark.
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
//!
//! What is tracked: asyncio tasks (made with `create_task`, `ensure_future`,
//! a task group, `gather` or `asyncio.Task(...)`) that exist when the body's
//! coroutine ends, and tasks that those tasks start. What is not tracked: a
//! task that the body is still running at its deadline, work in a thread or
//! in the default executor, and a task that a timer callback creates after
//! the last tracked task ended.
//!
//! A task that the core refuses as work (the run ended, or it holds the most
//! work that a run may hold) is cancelled at once: the run cannot wait for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use horsies_core::host::{current_run, HostWork, HostWorkRefused, RunHandle};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use tokio::sync::oneshot;

/// The context variable that marks the context of a run's body. Its value is
/// the token of the run ([`RunTasks::token`]); one variable serves every run.
static RUN_MARK: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn run_mark(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    Ok(RUN_MARK
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py
                .import("contextvars")?
                .getattr("ContextVar")?
                .call1(("horsies_run_tasks",))?
                .unbind())
        })?
        .bind(py))
}

/// The left work of one async run: its handle in the core, the token that its
/// tasks carry, and the tasks registered so far.
pub(crate) struct RunTasks {
    handle: RunHandle,
    runtime: tokio::runtime::Handle,
    /// A fresh `object()` of the run: a task belongs to the run when the mark
    /// in its context is this very object.
    token: Py<PyAny>,
    /// The identities of the tasks registered and not ended. A registered
    /// task is held by its watcher, so its identity is not reused while it is
    /// in this set.
    registered: Mutex<HashSet<usize>>,
}

impl RunTasks {
    /// The tracker of the run that the calling code is the async body of, or
    /// `None` outside such a run (a test runtime) or when the interpreter is
    /// shutting down. Call it inside the body's future, on a tokio runtime.
    pub(crate) fn of_current_run() -> Option<Arc<Self>> {
        let handle = current_run().ok()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        Python::try_attach(|py| {
            let token = py
                .import("builtins")
                .and_then(|builtins| builtins.getattr("object"))
                .and_then(|object| object.call0())
                .ok()?
                .unbind();
            Some(Arc::new(Self {
                handle,
                runtime,
                token,
                registered: Mutex::new(HashSet::new()),
            }))
        })
        .flatten()
    }

    /// Mark `context` (a `contextvars.Context` that has not run yet) as the
    /// context of this run's body. Effects: one variable set in `context`.
    pub(crate) fn mark_context(&self, py: Python<'_>, context: &Bound<'_, PyAny>) -> PyResult<()> {
        let setter = run_mark(py)?.getattr("set")?;
        context.call_method1("run", (setter, self.token.bind(py)))?;
        Ok(())
    }

    /// Register every task of `event_loop` that is alive, carries the mark of
    /// this run and is not registered yet. Call it on the loop's thread.
    /// Effects: one piece of host-held work, one done callback and one
    /// watcher for each such task; a task that the core refuses is cancelled.
    pub(crate) fn adopt_alive(
        self: &Arc<Self>,
        py: Python<'_>,
        event_loop: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let mark = run_mark(py)?;
        let alive = py
            .import("asyncio")?
            .call_method1("all_tasks", (event_loop,))?;
        for task in alive.try_iter()? {
            let task = task?;
            let held = task
                .call_method0("get_context")?
                .call_method1("get", (mark,))?;
            if held.is(self.token.bind(py)) {
                self.adopt(&task, event_loop)?;
            }
        }
        Ok(())
    }

    fn adopt(
        self: &Arc<Self>,
        task: &Bound<'_, PyAny>,
        event_loop: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let key = task.as_ptr() as usize;
        if !self.lock_registered().insert(key) {
            return Ok(());
        }
        let work = match self.handle.register_host_work(&piece_name(task)) {
            Ok(work) => work,
            Err(HostWorkRefused::RunEnded | HostWorkRefused::TooMuchWork { .. }) => {
                self.lock_registered().remove(&key);
                task.call_method0("cancel")?;
                return Ok(());
            }
        };
        let (ended_tx, ended_rx) = oneshot::channel();
        let done = PieceDone {
            tracker: Arc::clone(self),
            key,
            ended: Mutex::new(Some(ended_tx)),
        };
        if let Err(error) = task.call_method1("add_done_callback", (done,)) {
            self.lock_registered().remove(&key);
            return Err(error);
        }
        let watcher = watch_piece(
            work,
            ended_rx,
            task.clone().unbind(),
            event_loop.clone().unbind(),
        );
        let _detached = self.runtime.spawn(watcher);
        Ok(())
    }

    fn lock_registered(&self) -> std::sync::MutexGuard<'_, HashSet<usize>> {
        // The set holds plain keys; a panic while it was locked left a valid set.
        self.registered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The name of a task in the core's left-work reports: its coroutine's
/// qualified name, or the task's own name when the coroutine has none.
fn piece_name(task: &Bound<'_, PyAny>) -> String {
    let coroutine_name = task
        .call_method0("get_coro")
        .and_then(|coroutine| coroutine.getattr("__qualname__"))
        .and_then(|name| name.extract::<String>());
    match coroutine_name {
        Ok(name) => name,
        Err(_no_coroutine_name) => task
            .call_method0("get_name")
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
    ended: Mutex<Option<oneshot::Sender<()>>>,
}

#[pymethods]
impl PieceDone {
    fn __call__(&self, py: Python<'_>, task: &Bound<'_, PyAny>) {
        match task
            .call_method0("get_loop")
            .and_then(|event_loop| self.tracker.adopt_alive(py, &event_loop))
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

/// Holds one piece of host-held work until its task ends, and cancels the
/// task at each cancel round of the core. A sender that is dropped without a
/// send (the loop never ran the done callback) ends the piece as well.
async fn watch_piece(
    work: HostWork,
    mut ended: oneshot::Receiver<()>,
    task: Py<PyAny>,
    event_loop: Py<PyAny>,
) {
    let mut rounds_seen = 0;
    loop {
        tokio::select! {
            _task_ended = &mut ended => break,
            rounds = work.stop_round_after(rounds_seen) => {
                rounds_seen = rounds;
                cancel_on_loop(&task, &event_loop);
            }
        }
    }
    work.end();
}

/// Cancel `task` on its loop's thread. A loop that is closed has no task to
/// cancel: the error goes to the unraisable hook.
fn cancel_on_loop(task: &Py<PyAny>, event_loop: &Py<PyAny>) {
    let _interpreter_alive = Python::try_attach(|py| {
        let scheduled = task.bind(py).getattr("cancel").and_then(|cancel| {
            event_loop
                .bind(py)
                .call_method1("call_soon_threadsafe", (cancel,))
        });
        if let Err(error) = scheduled {
            error.write_unraisable(py, Some(task.bind(py)));
        }
    });
}
