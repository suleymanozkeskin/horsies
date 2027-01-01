//! Whose code runs on the event loop of a child: the run of a task, or the
//! wake-up of a workflow run.
//!
//! The bridge marks the context (`contextvars`) of each coroutine that it
//! starts for one of them with its [`LoopOccupant`]. An asyncio task copies
//! the context of the code that creates it, so each task that the coroutine
//! starts, and each task that such a task starts, carries the mark. It has
//! three readers:
//!
//! - The task factory of the loop of a child
//!   (`perennial/core/worker/child_loop.py`): each step of a marked task holds
//!   the loop for the occupant, as each step of the first coroutine does
//!   ([`LoopOccupant::steps_of`]). So the core names the occupant that blocks
//!   the loop.
//! - The default executor of that loop: a call that the occupant makes there is
//!   work of its run or of its wake-up ([`LoopOccupant::hold_call`]).
//! - [`RunTasks::adopt_alive`]: the asyncio tasks that a body left are the
//!   live tasks that carry the mark of its run.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cell::Cell;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use perennial_core::frame_protocol::note_a_body_began;
use perennial_core::host::{HostLoop, HostWait};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyString, PyTuple, PyType};
use uuid::Uuid;

use crate::run_tasks::RunTasks;

/// The context variable that marks a context with its [`LoopOccupant`]. One
/// variable serves every occupant.
static OCCUPANT_OF_CONTEXT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn occupant_of_context(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    Ok(OCCUPANT_OF_CONTEXT
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py
                .import("contextvars")?
                .getattr(pyo3::intern!(py, "ContextVar"))?
                .call1(("perennial_loop_occupant",))?
                .unbind())
        })?
        .bind(py))
}

/// Mark `context` (a `contextvars.Context` that has not run yet) as the one of
/// `occupant`. Effects: one variable set in `context`.
pub(crate) fn mark_context(
    context: &Bound<'_, PyAny>,
    occupant: &Bound<'_, LoopOccupant>,
) -> PyResult<()> {
    let setter = occupant_of_context(context.py())?.getattr(pyo3::intern!(context.py(), "set"))?;
    context.call_method1(pyo3::intern!(context.py(), "run"), (setter, occupant))?;
    Ok(())
}

/// The occupant whose code runs in `context`, or in the current context
/// without one. `None` for code of no occupant: the child itself, its start
/// hook, or a body outside a child. Pure read.
#[pyfunction]
#[pyo3(signature = (context=None))]
pub fn loop_occupant<'py>(
    py: Python<'py>,
    context: Option<&Bound<'py, PyAny>>,
) -> PyResult<Option<Bound<'py, LoopOccupant>>> {
    let variable = occupant_of_context(py)?;
    let found = match context {
        Some(context) => context.call_method1(pyo3::intern!(py, "get"), (variable,))?,
        None => variable.call_method1(pyo3::intern!(py, "get"), (py.None(),))?,
    };
    match found.is_none() {
        true => Ok(None),
        false => Ok(Some(found.cast_into::<LoopOccupant>()?)),
    }
}

/// Whether the core watches the `asyncio` event loop of the host.
#[derive(Clone, Default)]
pub(crate) enum LoopWatch {
    /// The core watches the loop: each step of a coroutine marks its occupant
    /// as the holder of the loop.
    Watched(Arc<HostLoop>),
    /// No watch (a test runtime).
    #[default]
    NotWatched,
}

/// Whom the core names when a step of a coroutine blocks the loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoopHolder {
    /// The run of the task with this id.
    Run(Uuid),
    /// The wake-up of the workflow run with this id: its durable body, and the
    /// inline steps and database steps that run inside the wake-up.
    WakeUp(Uuid),
}

impl LoopHolder {
    fn hold(self, host_loop: &HostLoop) {
        match self {
            Self::Run(task_run_id) => host_loop.hold(task_run_id),
            Self::WakeUp(workflow_run_id) => host_loop.hold_wake_up(workflow_run_id),
        }
    }
}

/// Whose code a context of the loop runs. The bridge makes one for each
/// coroutine that it starts for a run or a wake-up.
#[pyclass(module = "perennial._core", name = "LoopOccupant", frozen)]
pub struct LoopOccupant {
    holder: LoopHolder,
    watch: LoopWatch,
    /// The work of the code on the loop. No work for code outside a scope of
    /// the core.
    run: Weak<RunTasks>,
}

impl LoopOccupant {
    /// The code that holds the loop as `holder`, and whose work on the loop is
    /// `run`: the body of an async task, or the durable body or a database step
    /// of a wake-up.
    pub(crate) fn new(holder: LoopHolder, watch: LoopWatch, run: Option<&Arc<RunTasks>>) -> Self {
        Self {
            holder,
            watch,
            run: run.map_or_else(Weak::new, Arc::downgrade),
        }
    }

    /// [`Self::steps_of`] for the coroutine of a body: `host_wait`, the wait of
    /// its run for its host, ends at the first step. On a loop that the core does
    /// not watch it ends now.
    pub(crate) fn steps_of_body<'py>(
        &self,
        coroutine: Bound<'py, PyAny>,
        host_wait: Option<HostWait>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let LoopWatch::Watched(host_loop) = &self.watch else {
            // No held step sees the begin on a loop that the core does not watch:
            // the body begins with its task, and its wait ends now.
            if host_wait.is_some() {
                note_a_body_began();
            }
            return Ok(coroutine);
        };
        if coroutine.is_instance_of::<HeldCoroutine>() {
            return Ok(coroutine);
        }
        let py = coroutine.py();
        let held = HeldCoroutine {
            coroutine: coroutine.unbind(),
            host_loop: Arc::clone(host_loop),
            holder: self.holder,
            host_wait: Mutex::new(host_wait),
        };
        Ok(Bound::new(py, held)?.into_any())
    }

    /// Whether the marked code belongs to `run`. Pure.
    pub(crate) fn is_of_run(&self, run: &Arc<RunTasks>) -> bool {
        std::ptr::eq(self.run.as_ptr(), Arc::as_ptr(run))
    }
}

#[pymethods]
impl LoopOccupant {
    /// `coroutine` as the loop must drive it for the occupant: each step of it
    /// holds the loop for the occupant. A coroutine that does so already, and
    /// every coroutine on a loop that the core does not watch, is given back
    /// as it is.
    pub(crate) fn steps_of<'py>(
        &self,
        coroutine: Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.steps_of_body(coroutine, None)
    }

    /// Hold `call`, the `concurrent.futures.Future` of a call that the
    /// occupant made in the default executor of the loop, as work of its run
    /// named `name` until the call ended ([`RunTasks::hold_call`]). Holds
    /// nothing when nothing of that work is alive any more, and for code
    /// outside a scope of the core.
    fn hold_call(&self, call: &Bound<'_, PyAny>, name: &str) -> PyResult<()> {
        match self.run.upgrade() {
            Some(run) => run.hold_call(call, name),
            None => Ok(()),
        }
    }
}

/// What one step of a held coroutine does with the inner coroutine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepKind {
    /// `send` (and `__next__`): the coroutine runs to its next wait.
    Send,
    /// `throw` or `close`: the coroutine raises at its wait, or at its start
    /// when it has not run.
    ThrowOrClose,
}

thread_local! {
    /// The holder of the innermost [`HeldCoroutine`] step that this thread
    /// runs now. A step can start another one: a task factory that starts a
    /// task at once runs its first step inside the step of the creator.
    static HOLDER_OF_THE_STEP: Cell<Option<LoopHolder>> = const { Cell::new(None) };
}

/// A coroutine whose every step holds the host loop for one occupant. The loop
/// of the host runs the steps of all its coroutines on one thread; the core
/// names the holder of the loop when the loop does not turn.
///
/// It takes the place of the coroutine in everything that `asyncio` or a
/// library does with one. The loop drives it with `send`, `throw` and `close`;
/// `await` and `yield from` drive it through `__await__`, `__iter__` and
/// `__next__`, as a task factory does that awaits the coroutine inside one of
/// its own. Every other member is the member of the coroutine.
#[pyclass(module = "perennial._core", name = "_HeldCoroutine", frozen, weakref)]
struct HeldCoroutine {
    coroutine: Py<PyAny>,
    host_loop: Arc<HostLoop>,
    holder: LoopHolder,
    /// The wait of the run for its host, when the coroutine is a body; until its
    /// first step.
    host_wait: Mutex<Option<HostWait>>,
}

impl HeldCoroutine {
    /// One step of the inner coroutine, held for the occupant. After the step,
    /// also when it raises, the loop is held by the step around it, if any.
    fn hold_step<'py, F>(&self, step: StepKind, run: F) -> PyResult<Bound<'py, PyAny>>
    where
        F: FnOnce() -> PyResult<Bound<'py, PyAny>>,
    {
        // The first step ends the wait of the body for its host. A first send
        // begins the body; a first throw or close (a task cancelled before its
        // first step) runs no line of it.
        let host_wait = self
            .host_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match (host_wait.is_some(), step) {
            (true, StepKind::Send) => note_a_body_began(),
            (true, StepKind::ThrowOrClose) | (false, _) => {}
        }
        drop(host_wait);
        let around = HOLDER_OF_THE_STEP.replace(Some(self.holder));
        self.holder.hold(&self.host_loop);
        let stepped = run();
        HOLDER_OF_THE_STEP.set(around);
        match around {
            Some(holder) => holder.hold(&self.host_loop),
            None => self.host_loop.release(),
        }
        stepped
    }

    /// One step with one argument: the method `name` of the inner coroutine,
    /// with `arg`, held as [`Self::hold_step`] holds it.
    fn call_one_arg<'py>(
        &self,
        py: Python<'py>,
        name: &Bound<'py, PyString>,
        arg: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.hold_step(StepKind::Send, || {
            // The receiver and the argument on the stack: no tuple and no bound method.
            let arguments = [self.coroutine.as_ptr(), arg.as_ptr()];
            // SAFETY: the thread holds the GIL (`py`), and each pointer is a strong
            // reference that lives for the whole call, which can run any Python code:
            // `self.coroutine` is held by this object, which its caller holds; `name`
            // by the interned-string cache of `pyo3::intern!`; `arg` by the caller of
            // this function. `arguments` has the 2 pointers that `nargsf` names.
            let raw = unsafe {
                pyo3::ffi::PyObject_VectorcallMethod(
                    name.as_ptr(),
                    arguments.as_ptr(),
                    2,
                    std::ptr::null_mut(),
                )
            };
            // SAFETY: `raw` is a new reference, or null with a Python exception set:
            // the contract of `PyObject_VectorcallMethod`.
            unsafe { Bound::from_owned_ptr_or_err(py, raw) }
        })
    }
}

#[pymethods]
impl HeldCoroutine {
    #[pyo3(signature = (value, /))]
    fn send<'py>(&self, py: Python<'py>, value: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        self.call_one_arg(py, pyo3::intern!(py, "send"), value)
    }

    #[pyo3(signature = (*arguments))]
    fn throw<'py>(
        &self,
        py: Python<'py>,
        arguments: Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.hold_step(StepKind::ThrowOrClose, || {
            self.coroutine
                .bind(py)
                .call_method1(pyo3::intern!(py, "throw"), arguments)
        })
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.hold_step(StepKind::ThrowOrClose, || {
            let arguments = [self.coroutine.as_ptr()];
            // SAFETY: the thread holds the GIL (`py`), and each pointer is a strong
            // reference that lives for the whole call: `self.coroutine` is held by this
            // object, which its caller holds; the name by the interned-string cache of
            // `pyo3::intern!`. `arguments` has the 1 pointer that `nargsf` names.
            let raw = unsafe {
                pyo3::ffi::PyObject_VectorcallMethod(
                    pyo3::intern!(py, "close").as_ptr(),
                    arguments.as_ptr(),
                    1,
                    std::ptr::null_mut(),
                )
            };
            // SAFETY: `raw` is a new reference, or null with a Python exception set:
            // the contract of `PyObject_VectorcallMethod`.
            unsafe { Bound::from_owned_ptr_or_err(py, raw) }
        })
    }

    fn __await__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// `send(None)`: `await` and the loop take the next step with it when they
    /// send no value.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.call_one_arg(py, pyo3::intern!(py, "send"), py.None().bind(py))
    }

    /// The class of the coroutine, for `inspect.iscoroutine`.
    #[getter]
    fn __class__<'py>(&self, py: Python<'py>) -> Bound<'py, PyType> {
        self.coroutine.bind(py).get_type()
    }

    #[getter]
    fn __name__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.coroutine
            .bind(py)
            .getattr(pyo3::intern!(py, "__name__"))
    }

    #[getter]
    fn __qualname__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.coroutine
            .bind(py)
            .getattr(pyo3::intern!(py, "__qualname__"))
    }

    /// The other members of the inner coroutine, such as `cr_frame` and
    /// `cr_running`: libraries read the state of a task from them, and tools
    /// read its stack.
    fn __getattr__<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
        self.coroutine.bind(py).getattr(name)
    }

    /// A write goes to the inner coroutine: a library can give it another
    /// `__name__` and `__qualname__`.
    fn __setattr__(&self, py: Python<'_>, name: &str, value: Bound<'_, PyAny>) -> PyResult<()> {
        self.coroutine.bind(py).setattr(name, value)
    }

    fn __repr__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyString>> {
        self.coroutine.bind(py).repr()
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.coroutine)
    }
}

#[cfg(test)]
mod tests;
