//! The turns of the event loop, for the code of the bodies that the core sets
//! going.
//!
//! The core can start many bodies, and answer the calls of many bodies, while
//! the loop is busy: a child has up to 1,000 seats. asyncio runs in one turn
//! everything that is ready at its begin, so all of these bodies would step in
//! one turn and hold the loop together for the sum of their times. Timers,
//! cancels and other answers wait, and after 5 s the worker counts the loop as
//! blocked and kills the child with every run in it. So each start of a body,
//! and each answer to a call of a body, waits here for a turn of its own.
//!
//! - A step that finds no other step in its turn runs at once: a body that
//!   comes alone waits for nothing.
//! - The callback of the next turn ([`NextTurn`]) holds the steps that wait.
//!   When the loop closes, it drops its callbacks, and the steps go with them:
//!   the wait of each start ends.
//! - The answers take turns only on a loop that the worker watches
//!   ([`give_turns_to_answers`]). An app beside it gets them as they come.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;

/// What a step did with its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnUse {
    /// It set a body going, which steps in the next turn.
    Taken,
    /// It set nothing going: the call had ended before, or the step failed and
    /// answered.
    NotTaken,
}

/// Sets one body going on the loop thread. It answers its own failures.
pub trait LoopStep: Send {
    fn run(&self, py: Python<'_>) -> TurnUse;
}

/// The steps that wait for a turn of `event_loop`, in the order in which they
/// came. The core bounds them: each one is the start of an open attempt or
/// wake-up of the child, or a call in flight of its loop.
struct Waiting {
    event_loop: Py<PyAny>,
    steps: Mutex<VecDeque<Box<dyn LoopStep>>>,
}

impl Waiting {
    fn push(&self, step: Box<dyn LoopStep>) {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(step);
    }

    fn first(&self) -> Option<Box<dyn LoopStep>> {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
    }
}

/// The turns of one event loop. Only the loop thread adds to it.
#[derive(Clone, Default)]
pub struct LoopTurns {
    /// The steps that wait while a turn is taken. Empty when the turn is free.
    taken: Arc<Mutex<Weak<Waiting>>>,
}

impl LoopTurns {
    /// Runs `step` now, or in a later turn of `event_loop` behind the steps
    /// that wait. On the thread of `event_loop`.
    ///
    /// Errors: the loop took no callback for its next turn. `step` ran, and the
    /// turn is free again.
    pub fn add(&self, event_loop: &Bound<'_, PyAny>, step: Box<dyn LoopStep>) -> PyResult<()> {
        let py = event_loop.py();
        if let Some(waiting) = self.taken_now() {
            waiting.push(step);
            return Ok(());
        }
        match step.run(py) {
            TurnUse::NotTaken => Ok(()),
            TurnUse::Taken => self.take_turn(event_loop).map(|_waiting| ()),
        }
    }

    /// Gives a later turn of `event_loop`, behind the steps that wait now: for work
    /// in pieces, which holds the loop again and again. A step that comes later
    /// waits behind it, so both the steps and the work go on. On the thread of
    /// `event_loop`.
    ///
    /// Errors: the loop took no callback for its next turn.
    pub fn later(&self, event_loop: &Bound<'_, PyAny>) -> PyResult<LoopTurnWait> {
        let came = Arc::new(AtomicBool::new(false));
        let step = Box::new(LaterTurn {
            came: Arc::clone(&came),
        });
        match self.taken_now() {
            Some(waiting) => waiting.push(step),
            None => self.take_turn(event_loop)?.push(step),
        }
        Ok(LoopTurnWait { came })
    }

    /// The steps that wait while a turn is taken; `None` when the
    /// turn is free.
    fn taken_now(&self) -> Option<Arc<Waiting>> {
        self.taken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .upgrade()
    }

    /// Takes the turn that is free, and gives the empty list of steps behind it.
    fn take_turn(&self, event_loop: &Bound<'_, PyAny>) -> PyResult<Arc<Waiting>> {
        let waiting = Arc::new(Waiting {
            event_loop: event_loop.clone().unbind(),
            steps: Mutex::new(VecDeque::new()),
        });
        *self.taken.lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(&waiting);
        let next = NextTurn {
            waiting: Mutex::new(Some(Arc::clone(&waiting))),
        };
        let _handle = event_loop.call_method1("call_soon", (next,))?;
        Ok(waiting)
    }
}

/// The turn of a piece of work, which comes later.
#[pyclass(module = "perennial._core", name = "LoopTurnWait", frozen)]
pub struct LoopTurnWait {
    came: Arc<AtomicBool>,
}

#[pymethods]
impl LoopTurnWait {
    /// Whether the turn came.
    #[getter]
    fn came(&self) -> bool {
        self.came.load(Ordering::Relaxed)
    }
}

struct LaterTurn {
    came: Arc<AtomicBool>,
}

impl LoopStep for LaterTurn {
    fn run(&self, _py: Python<'_>) -> TurnUse {
        self.came.store(true, Ordering::Relaxed);
        TurnUse::Taken
    }
}

/// The callback of the turn after a step: it runs the next step that waits, or
/// frees the turn.
#[pyclass(module = "perennial._core", name = "_NextLoopTurn", frozen)]
struct NextTurn {
    /// `None` after the turn is free: a handle that the loop still keeps holds no
    /// turn.
    waiting: Mutex<Option<Arc<Waiting>>>,
}

#[pymethods]
impl NextTurn {
    fn __call__(slf: &Bound<'_, Self>) -> PyResult<()> {
        let py = slf.py();
        let Some(waiting) = slf.get().take() else {
            return Ok(());
        };
        while let Some(step) = waiting.first() {
            match step.run(py) {
                TurnUse::NotTaken => {}
                TurnUse::Taken => {
                    let event_loop = waiting.event_loop.clone_ref(py);
                    slf.get().keep(waiting);
                    let _handle = event_loop.bind(py).call_method1("call_soon", (slf,))?;
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

impl NextTurn {
    fn take(&self) -> Option<Arc<Waiting>> {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    fn keep(&self, waiting: Arc<Waiting>) {
        *self.waiting.lock().unwrap_or_else(PoisonError::into_inner) = Some(waiting);
    }
}

/// The turns of one event loop, beside that loop.
#[pyclass(module = "perennial._core", name = "_LoopTurns", frozen)]
struct TurnsOfALoop {
    turns: LoopTurns,
    /// Whether a child serves the loop, so that the answers to calls take turns too.
    /// Set before the first call on the loop.
    served: AtomicBool,
}

/// The [`TurnsOfALoop`] of each loop, in a `weakref.WeakKeyDictionary`: two loops
/// never share turns, also when one app uses both.
static LOOPS: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn turns_beside<'py>(event_loop: &Bound<'py, PyAny>) -> PyResult<Bound<'py, TurnsOfALoop>> {
    let py = event_loop.py();
    let loops = LOOPS
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py
                .import("weakref")?
                .getattr("WeakKeyDictionary")?
                .call0()?
                .unbind())
        })?
        .bind(py);
    let found = loops.call_method1("get", (event_loop,))?;
    if !found.is_none() {
        return Ok(found.cast_into::<TurnsOfALoop>()?);
    }
    let new = TurnsOfALoop {
        turns: LoopTurns::default(),
        served: AtomicBool::new(false),
    };
    Ok(loops
        .call_method1("setdefault", (event_loop, new))?
        .cast_into::<TurnsOfALoop>()?)
}

/// The turns of `event_loop`.
///
/// Errors: `event_loop` takes no weak reference.
pub fn turns_of(event_loop: &Bound<'_, PyAny>) -> PyResult<LoopTurns> {
    Ok(turns_beside(event_loop)?.get().turns.clone())
}

/// From now on each answer to a call on `event_loop` takes a turn. Before the first
/// call on that loop.
///
/// Errors: as [`turns_of`].
pub fn give_turns_to_answers(event_loop: &Bound<'_, PyAny>) -> PyResult<()> {
    turns_beside(event_loop)?
        .get()
        .served
        .store(true, Ordering::Relaxed);
    Ok(())
}

/// The turns that the answers on `event_loop` take; `None` when no child serves the
/// loop.
///
/// Errors: as [`turns_of`].
pub fn turns_of_answers(event_loop: &Bound<'_, PyAny>) -> PyResult<Option<LoopTurns>> {
    let beside = turns_beside(event_loop)?;
    let beside = beside.get();
    Ok(match beside.served.load(Ordering::Relaxed) {
        true => Some(beside.turns.clone()),
        false => None,
    })
}

/// A later turn of the running loop, behind the bodies that wait to begin or to go
/// on ([`LoopTurns::later`]); `None` on a loop that no child serves. Raises
/// `RuntimeError` when no loop runs.
#[pyfunction]
pub fn later_loop_turn(py: Python<'_>) -> PyResult<Option<LoopTurnWait>> {
    static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let event_loop = GET_RUNNING_LOOP
        .import(py, "asyncio", "get_running_loop")?
        .call0()?;
    match turns_of_answers(&event_loop)? {
        None => Ok(None),
        Some(turns) => turns.later(&event_loop).map(Some),
    }
}

#[cfg(test)]
mod tests;
