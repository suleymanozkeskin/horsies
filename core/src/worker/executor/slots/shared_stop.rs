//! The named cause of a kill of a shared child by the worker, and the
//! deadline state of each of its runs at the kill. Pure.
//!
//! The worker kills a shared child for these causes ([`ChildKill`]):
//!
//! - a blocked loop: the child reported that its loop has not turned for
//!   the block limit, so no run of it can move;
//! - the backstop of a run: the first or the stuck backstop of this run came
//!   due, and the child had reported neither the due step of the stop of the
//!   run nor its end;
//! - no named cause: the drain deadline of a stopping worker, a closed runner
//!   heartbeat registry.
//!
//! The end of each run at such a kill, once the exit is seen, is decided
//! once for every occupant of the exit by the one child exit path
//! ([`super::child_exit`], the probation classification of the worker): the
//! named culprit of a blocked loop is blamed, its neighbours end
//! `NEIGHBOUR_BLOCKED_LOOP` (or `TASK_TIMEOUT` past their own deadline), and
//! [`DeadlineState`] gives whether a run's own deadline had passed. A run
//! whose body returned before its deadline, and whose left work the child
//! reported, ends with what it returned at every end of its child whose
//! exit was seen; the slot decides that before the exit is settled.

use uuid::Uuid;

use crate::worker::executor::protocol::{BlockedWhere, RunRef};

/// What held a blocked event loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopHolder {
    /// This run, still in flight, held it.
    Run(RunRef),
    /// The body of the wake-up of this workflow run, still in flight, held
    /// it.
    WakeUp { workflow_run_id: Uuid },
    /// Code of no run in flight held it.
    Unknown,
}

/// The named cause of a kill that the worker sent to a shared child. It
/// changes from `NoNamedKill` to one cause, and a blocked loop that the child
/// reports after a backstop kill replaces `OwnBackstop`: the report names the
/// holder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildKill {
    /// No kill with a named cause was sent to the child.
    NoNamedKill,
    /// The backstop of `run` killed the child.
    OwnBackstop { run: RunRef },
    /// The loop of the child did not turn for `blocked_micros`; `location` is
    /// the source line it ran.
    BlockedLoop {
        holder: LoopHolder,
        blocked_micros: u64,
        location: BlockedWhere,
    },
}

/// Whether the deadline of a run had passed at the kill, and whether the
/// run is the named culprit of the stuck stop of its child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadlineState {
    Pending,
    Passed,
    /// The deadline passed, and the run is the named culprit: a run that an
    /// async child reported stuck, or the run whose deadline closed a
    /// thread child.
    Culprit,
}
