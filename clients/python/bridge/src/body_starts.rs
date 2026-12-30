//! One start of a body for each turn of the event loop.
//!
//! The core can start many bodies while the loop is busy: a child has up to
//! 1,000 seats. asyncio runs in one turn everything that is ready at its begin,
//! so all of these bodies would take their first step in one turn and hold the
//! loop together for the sum of their times. Timers, cancels and answers wait,
//! and after 5 s the worker counts the loop as blocked and kills the child with
//! every run in it. So a start waits here for a turn of its own.
//!
//! - A start that finds no other start in its turn runs at once: a body that
//!   comes alone waits for nothing.
//! - The callback of the next turn ([`NextTurn`]) holds the starts that wait.
//!   When the loop closes, it drops its callbacks, and the starts go with them:
//!   the wait of each one ends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use pyo3::prelude::*;

/// What a start did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartEnd {
    /// It made the task of its body, which takes its first step in the next turn.
    Started,
    /// It made no task: the core had ended the call before, or the start failed
    /// and answered.
    NotStarted,
}

/// Starts one body on the loop thread. It answers its own failures.
pub trait BodyStart: Send {
    fn start(&self, py: Python<'_>) -> StartEnd;
}

/// The starts that wait for a turn of `event_loop`, in the order of their calls.
/// The core bounds them: each one is an open attempt or wake-up of the child.
struct Waiting {
    event_loop: Py<PyAny>,
    starts: Mutex<VecDeque<Box<dyn BodyStart>>>,
}

impl Waiting {
    fn first(&self) -> Option<Box<dyn BodyStart>> {
        self.starts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
    }
}

/// The starts of bodies on one event loop. Only the loop thread adds to it.
#[derive(Clone, Default)]
pub struct BodyStarts {
    /// The starts that wait while a turn is taken. Empty when the turn is free.
    taken: Arc<Mutex<Weak<Waiting>>>,
}

impl BodyStarts {
    /// Runs `start` now, or in a later turn of `event_loop` behind the starts
    /// that wait. On the thread of `event_loop`.
    ///
    /// Errors: the loop took no callback for its next turn. `start` ran, and the
    /// turn is free again.
    pub fn add(&self, event_loop: &Bound<'_, PyAny>, start: Box<dyn BodyStart>) -> PyResult<()> {
        let py = event_loop.py();
        let taken = self
            .taken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .upgrade()
            .filter(|waiting| waiting.event_loop.bind(py).is(event_loop));
        if let Some(waiting) = taken {
            waiting
                .starts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_back(start);
            return Ok(());
        }
        match start.start(py) {
            StartEnd::NotStarted => Ok(()),
            StartEnd::Started => self.take_turn(event_loop),
        }
    }

    fn take_turn(&self, event_loop: &Bound<'_, PyAny>) -> PyResult<()> {
        let waiting = Arc::new(Waiting {
            event_loop: event_loop.clone().unbind(),
            starts: Mutex::new(VecDeque::new()),
        });
        *self.taken.lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(&waiting);
        let next = NextTurn {
            waiting: Mutex::new(Some(waiting)),
        };
        let _handle = event_loop.call_method1("call_soon", (next,))?;
        Ok(())
    }
}

/// The callback of the turn after a start: it runs the next start that waits, or
/// frees the turn.
#[pyclass(module = "perennial._core", name = "_NextBodyStart", frozen)]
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
        while let Some(start) = waiting.first() {
            match start.start(py) {
                StartEnd::NotStarted => {}
                StartEnd::Started => {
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

#[cfg(test)]
mod tests;
