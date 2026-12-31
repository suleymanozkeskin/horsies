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
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;

use crate::attempt::CoreAttempt;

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

/// While bodies wait for a turn, one piece of the work on returned values runs in
/// this time. Engine tuning: a piece holds the loop for about 5 ms, so all of this
/// work together takes about a quarter of a busy loop. A smaller value ends large
/// values sooner and makes the bodies wait longer. The results are the same. It has a
/// limit: many large values together take long on a loop that is full all the time.
/// 64 values of 100 ms take 26 s there, and a wake-up counts that wait.
const PIECE_EACH: Duration = Duration::from_millis(20);

/// How often the work that waits for its turn counts as progress. Engine tuning,
/// below the second in which the core reports the progress of an end path
/// (`END_PROGRESS_INTERVAL`): a smaller value only makes more calls.
const PROGRESS_EACH: Duration = Duration::from_millis(250);

/// Work in pieces that waits for its next turn.
struct WaitingPiece {
    /// The asyncio future that the work awaits.
    turn: Py<PyAny>,
    /// The attempt whose body returned; `None` for work that shows no progress.
    returned: Option<Py<CoreAttempt>>,
}

/// The work in pieces of one loop: at most one entry for each body that returned.
struct Pieces {
    waiting: VecDeque<WaitingPiece>,
    last_at: Option<Instant>,
    progress_shown_at: Instant,
}

impl Pieces {
    fn is_due(&self, now: Instant) -> bool {
        self.last_at
            .is_none_or(|last| now.saturating_duration_since(last) >= PIECE_EACH)
    }

    /// The attempts that must show progress now.
    fn progress_due(&mut self, py: Python<'_>, now: Instant) -> Vec<Py<CoreAttempt>> {
        if now.saturating_duration_since(self.progress_shown_at) < PROGRESS_EACH {
            return Vec::new();
        }
        self.progress_shown_at = now;
        self.waiting
            .iter()
            .filter_map(|piece| piece.returned.as_ref().map(|run| run.clone_ref(py)))
            .collect()
    }
}

/// The steps that wait for a turn of `event_loop`, in the order in which they
/// came. The core bounds them: each one is the start of an open attempt or
/// wake-up of the child, or a call in flight of its loop.
struct Waiting {
    event_loop: Py<PyAny>,
    steps: Mutex<VecDeque<Box<dyn LoopStep>>>,
    pieces: Mutex<Pieces>,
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

    fn pieces(&self) -> MutexGuard<'_, Pieces> {
        self.pieces.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Gives the next turn: to the work in pieces when it is due, else to the first
    /// body that waits, else to the work in pieces.
    ///
    /// Errors: the future of a piece took no result.
    fn run_next(&self, py: Python<'_>) -> PyResult<TurnUse> {
        let now = Instant::now();
        let (is_due, progress) = {
            let mut pieces = self.pieces();
            (pieces.is_due(now), pieces.progress_due(py, now))
        };
        for attempt in progress {
            attempt.get().end_path_step();
        }
        if is_due && self.run_piece(py, now)? == TurnUse::Taken {
            return Ok(TurnUse::Taken);
        }
        while let Some(step) = self.first() {
            match step.run(py) {
                TurnUse::Taken => return Ok(TurnUse::Taken),
                TurnUse::NotTaken => {}
            }
        }
        self.run_piece(py, now)
    }

    /// Gives the turn to the work that waits longest and was not cancelled.
    fn run_piece(&self, py: Python<'_>, now: Instant) -> PyResult<TurnUse> {
        loop {
            let Some(piece) = self.pieces().waiting.pop_front() else {
                return Ok(TurnUse::NotTaken);
            };
            let turn = piece.turn.bind(py);
            if turn.call_method0("done")?.is_truthy()? {
                continue;
            }
            self.pieces().last_at = Some(now);
            let _none = turn.call_method1("set_result", (py.None(),))?;
            return Ok(TurnUse::Taken);
        }
    }
}

/// The turns of one event loop. Only the loop thread adds to it.
#[derive(Clone, Default)]
pub struct LoopTurns {
    /// The steps that wait while a turn is taken. Empty when the turn is free. The
    /// callback of the next turn holds the list, so a loop that closes drops it with
    /// the steps and the futures in it.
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

    /// Gives an asyncio future of a later turn of `event_loop`, for work in pieces,
    /// which holds the loop again and again. A piece goes after the bodies that wait,
    /// but the work ends also when bodies come without end: one piece has its turn in
    /// each [`PIECE_EACH`]. The work that waits is served in its order. Until its turn
    /// comes, the work counts as progress of `returned`: the loop goes on. On the
    /// thread of `event_loop`.
    ///
    /// Errors: the loop gave no future, or took no callback for its next turn.
    pub fn later<'py>(
        &self,
        event_loop: &Bound<'py, PyAny>,
        returned: Option<Py<CoreAttempt>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let turn = event_loop.call_method0("create_future")?;
        let waiting = match self.taken_now() {
            Some(waiting) => waiting,
            None => self.take_turn(event_loop)?,
        };
        let mut pieces = waiting.pieces();
        if pieces.waiting.is_empty() {
            pieces.progress_shown_at = Instant::now();
        }
        pieces.waiting.push_back(WaitingPiece {
            turn: turn.clone().unbind(),
            returned,
        });
        drop(pieces);
        Ok(turn)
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
            pieces: Mutex::new(Pieces {
                waiting: VecDeque::new(),
                last_at: None,
                progress_shown_at: Instant::now(),
            }),
        });
        *self.taken.lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(&waiting);
        let next = NextTurn {
            waiting: Mutex::new(Some(Arc::clone(&waiting))),
        };
        let _handle = event_loop.call_method1("call_soon", (next,))?;
        Ok(waiting)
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
        match waiting.run_next(py)? {
            TurnUse::NotTaken => Ok(()),
            TurnUse::Taken => {
                let event_loop = waiting.event_loop.clone_ref(py);
                slf.get().keep(waiting);
                let _handle = event_loop.bind(py).call_method1("call_soon", (slf,))?;
                Ok(())
            }
        }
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

/// A future of a later turn of the running loop ([`LoopTurns::later`]); `None` on a
/// loop that no child serves. Raises `RuntimeError` when no loop runs.
#[pyfunction]
pub fn later_loop_turn<'py>(
    py: Python<'py>,
    returned: Option<Py<CoreAttempt>>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    static GET_RUNNING_LOOP: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let event_loop = GET_RUNNING_LOOP
        .import(py, "asyncio", "get_running_loop")?
        .call0()?;
    match turns_of_answers(&event_loop)? {
        None => Ok(None),
        Some(turns) => turns.later(&event_loop, returned).map(Some),
    }
}

#[cfg(test)]
mod tests;
