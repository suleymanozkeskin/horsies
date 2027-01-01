//! The asyncio tasks that the bridge knows, each with the mark of the code that
//! made it.
//!
//! The end of a body looks for the asyncio tasks that the body left: the live ones
//! with the mark of its run. To ask each live task of the loop costs more with each
//! seat of the child. So the task factory of the loop of a child
//! (`perennial/core/worker/child_loop.py`) tells the bridge each task that it makes,
//! and the end of a body reads them here.
//!
//! A task that `asyncio.Task(...)` makes passes no task factory. So
//! [`KnownTasks::live_tasks`] first makes sure that the bridge knows every task:
//!
//! - asyncio of Python 3.13 keeps its tasks in two sets. One has a weak reference to
//!   each task that waited once. The other has the tasks that run their first step
//!   now, inside the call that makes them. The bridge knows every task when the
//!   second set is empty and the first is as large as the registry: each entry of
//!   the registry is also one of that set.
//! - When the sizes differ, the bridge asks asyncio for its tasks, and knows them
//!   from then on.
//! - An asyncio without these sets, as from Python 3.14 on, is asked each time. A
//!   task that the bridge knows then costs one lookup.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PySet, PyWeakrefReference};

use crate::loop_occupant::{loop_occupant, LoopOccupant};

/// A task in the memory of the process.
struct KnownTask {
    /// Whose code made the task, from the mark in its context. `None` for code of
    /// no run and no wake-up.
    occupant: Option<Py<LoopOccupant>>,
    /// A weak reference to the task. Its callback is a [`ForgetTask`].
    reference: Py<PyWeakrefReference>,
}

/// The two sets in which asyncio of Python 3.13 keeps the tasks of all loops.
struct SetsOfAsyncio {
    /// `asyncio.tasks._scheduled_tasks.data`: a weak reference to each task that
    /// waited once, until the task leaves the memory.
    waited: Py<PySet>,
    /// `asyncio.tasks._eager_tasks`: the tasks that run their first step now.
    in_their_first_step: Py<PySet>,
}

impl SetsOfAsyncio {
    /// `None` for an asyncio that does not keep its tasks so.
    fn of(asyncio: &Bound<'_, PyAny>) -> Option<Self> {
        let read = || -> PyResult<Self> {
            let tasks = asyncio.getattr("tasks")?;
            let waited = tasks.getattr("_scheduled_tasks")?.getattr("data")?;
            let in_their_first_step = tasks.getattr("_eager_tasks")?;
            Ok(Self {
                waited: waited.cast_into::<PySet>()?.unbind(),
                in_their_first_step: in_their_first_step.cast_into::<PySet>()?.unbind(),
            })
        };
        // From Python 3.14 on, the first set has only the tasks of other libraries.
        match asyncio.py().version_info() < (3, 14) {
            true => read().ok(),
            false => None,
        }
    }
}

struct Known {
    /// By the address of the task. An entry goes before the memory of its task is
    /// free, so an address never names another task.
    tasks: HashMap<usize, KnownTask>,
    /// `None`: asyncio does not keep its tasks in these sets.
    sets: Option<Arc<SetsOfAsyncio>>,
}

/// The registry of the tasks.
pub(crate) struct KnownTasks {
    /// The module `asyncio`.
    asyncio: Py<PyAny>,
    /// `asyncio.Task`: the type of the tasks that asyncio itself makes.
    task_type: Py<PyAny>,
    /// Locked only for reads and writes that run no Python code: a callback of a
    /// weak reference takes the lock too.
    known: Mutex<Known>,
}

impl KnownTasks {
    /// The registry of this process. The sets of asyncio are those of the process too.
    pub(crate) fn of_process(py: Python<'_>) -> PyResult<&'static Arc<Self>> {
        static OF_PROCESS: PyOnceLock<Arc<KnownTasks>> = PyOnceLock::new();
        OF_PROCESS.get_or_try_init(py, || Self::of(py.import("asyncio")?.as_any()))
    }

    fn of(asyncio: &Bound<'_, PyAny>) -> PyResult<Arc<Self>> {
        Ok(Arc::new(Self {
            asyncio: asyncio.clone().unbind(),
            task_type: asyncio.getattr("Task")?.unbind(),
            known: Mutex::new(Known {
                tasks: HashMap::new(),
                sets: SetsOfAsyncio::of(asyncio).map(Arc::new),
            }),
        }))
    }

    /// The live tasks of `event_loop` with a mark that `is_wanted` names. On the
    /// thread of `event_loop`.
    ///
    /// Errors: asyncio did not give its tasks, or a task raised in one of its methods.
    pub(crate) fn live_tasks<'py>(
        self: &Arc<Self>,
        event_loop: &Bound<'py, PyAny>,
        is_wanted: impl Fn(&LoopOccupant) -> bool,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        let py = event_loop.py();
        if !self.knows_every_task(py) {
            self.ask_asyncio(event_loop)?;
        }
        let wanted: Vec<Py<PyWeakrefReference>> = self
            .lock()
            .tasks
            .values()
            .filter(|task| {
                let occupant = task.occupant.as_ref();
                occupant.is_some_and(|occupant| is_wanted(occupant.get()))
            })
            .map(|task| task.reference.clone_ref(py))
            .collect();
        let mut live = Vec::new();
        for reference in wanted {
            let Some(task) = reference.bind(py).upgrade() else {
                continue;
            };
            let has_ended = task.call_method0(pyo3::intern!(py, "done"))?.is_truthy()?;
            let its_loop = task.call_method0(pyo3::intern!(py, "get_loop"))?;
            if !has_ended && its_loop.is(event_loop) {
                live.push(task);
            }
        }
        Ok(live)
    }

    /// Whether each task of asyncio is in the registry. An empty registry proves
    /// nothing about the sets.
    fn knows_every_task(&self, py: Python<'_>) -> bool {
        let known = self.lock();
        known.sets.as_ref().is_some_and(|sets| {
            !known.tasks.is_empty()
                && known.tasks.len() == sets.waited.bind(py).len()
                && sets.in_their_first_step.bind(py).is_empty()
        })
    }

    /// Knows each live task of `event_loop`, and each task in the sets of asyncio.
    fn ask_asyncio(self: &Arc<Self>, event_loop: &Bound<'_, PyAny>) -> PyResult<()> {
        let py = event_loop.py();
        let live = self
            .asyncio
            .bind(py)
            .call_method1(pyo3::intern!(py, "all_tasks"), (event_loop,))?;
        for task in live.try_iter()? {
            self.know(&task?)?;
        }
        let Some(sets) = self.sets() else {
            return Ok(());
        };
        // The set also has the ended tasks that are still in the memory, and the
        // tasks of other loops: with them the sizes are equal again. A copy, because
        // a task that leaves the memory meanwhile changes the set.
        let references = sets
            .waited
            .bind(py)
            .call_method0(pyo3::intern!(py, "copy"))?;
        for reference in references.try_iter()? {
            let task = reference?.call0()?;
            if !task.is_none() {
                self.know(&task)?;
            }
        }
        Ok(())
    }

    /// Enters `task`, which is one of asyncio, with the mark in its context. A task
    /// that is known, or that ended in its first step, changes nothing.
    fn know(self: &Arc<Self>, task: &Bound<'_, PyAny>) -> PyResult<()> {
        let py = task.py();
        let address = task.as_ptr() as usize;
        if self.lock().tasks.contains_key(&address) {
            return Ok(());
        }
        let forget = ForgetTask {
            known: Arc::downgrade(self),
            address,
        };
        let reference = PyWeakrefReference::new_with(task, Bound::new(py, forget)?)?;
        let is_in_the_set = match self.sets() {
            Some(sets) => sets.waited.bind(py).contains(&reference)?,
            None => false,
        };
        if !is_in_the_set {
            if task.call_method0(pyo3::intern!(py, "done"))?.is_truthy()? {
                return Ok(());
            }
            // A live task that is not there: the sets do not tell about each task.
            let _unused = self.lock().sets.take();
        }
        let occupant = match task.getattr_opt(pyo3::intern!(py, "get_context"))? {
            Some(get_context) => loop_occupant(py, Some(&get_context.call0()?))?,
            // A task of a library that has no context has no mark.
            None => None,
        };
        let entry = KnownTask {
            occupant: occupant.map(Bound::unbind),
            reference: reference.unbind(),
        };
        let _no_entry_before = self.lock().tasks.insert(address, entry);
        Ok(())
    }

    fn sets(&self) -> Option<Arc<SetsOfAsyncio>> {
        self.lock().sets.clone()
    }

    fn lock(&self) -> MutexGuard<'_, Known> {
        // Each write is one step, so a panic while it was locked left it valid.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The callback of the weak reference to a known task, for the time when the task
/// leaves the memory. Python calls the newest callback of an object first: the
/// registry forgets the task before the set of asyncio does.
#[pyclass(module = "perennial._core", name = "_ForgetTask", frozen)]
struct ForgetTask {
    known: Weak<KnownTasks>,
    address: usize,
}

#[pymethods]
impl ForgetTask {
    fn __call__(&self, _reference: &Bound<'_, PyAny>) {
        if let Some(known) = self.known.upgrade() {
            let _forgotten = known.lock().tasks.remove(&self.address);
        }
    }
}

/// Tells the bridge `task`, which a task factory made. Only a task of asyncio's own
/// type: the bridge asks asyncio for a task of another type. An error goes to the
/// unraisable hook, and the bridge finds the task as one that no factory made.
#[pyfunction]
pub fn know_asyncio_task(task: &Bound<'_, PyAny>) {
    let py = task.py();
    let told = KnownTasks::of_process(py).and_then(|known| {
        match task.is_instance(known.task_type.bind(py))? {
            true => known.know(task),
            false => Ok(()),
        }
    });
    if let Err(error) = told {
        error.write_unraisable(py, Some(task));
    }
}

#[cfg(test)]
mod tests;
