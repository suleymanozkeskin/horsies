//! The one record of the kill of a shared child by the worker, with its
//! cause and its time ([`KillSent`]), and the deadline state of each run of
//! the child at the kill. Pure.
//!
//! The worker kills a shared child for the causes of [`KillReason`]. Two of
//! them say what stopped the child:
//!
//! - a blocked loop: the child reported that its loop has not turned for
//!   the block limit, so no run of it can move, and what held the loop;
//! - the backstop of a run: the first or the stuck backstop of this run came
//!   due, and the child had reported neither the due step of the stop of the
//!   run nor its end.
//!
//! The end of each run at a kill, once the exit is seen, is decided
//! once for every occupant of the exit by the one child exit path
//! ([`super::child_exit`], the probation classification of the worker): the
//! named culprit of a blocked loop is blamed, its neighbours end
//! `NEIGHBOUR_BLOCKED_LOOP` (or `TASK_TIMEOUT` past their own deadline), and
//! [`DeadlineState`] gives whether a run's own deadline had passed. A run
//! whose body returned before its deadline, and whose left work the child
//! reported, ends with what it returned at every end of its child whose
//! exit was seen; the slot decides that before the exit is settled.

use tokio::time::Instant;
use uuid::Uuid;

use super::seat_runs::CloseReason;
use crate::worker::executor::protocol::RunRef;
use perennial_core_model::core::reported_work::BlockedWhere;

/// What held a blocked event loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopHolder {
    /// This run held it. It can have ended before the report was read.
    Run(RunRef),
    /// The body of the wake-up of this workflow run held it. The wake-up can
    /// have ended before the report was read.
    WakeUp { workflow_run_id: Uuid },
    /// Code of no run in flight held it.
    Unknown,
}

/// A blocked event loop of a shared child, as the child reported it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedLoop {
    pub holder: LoopHolder,
    /// How long the loop had not turned at the report.
    pub blocked_micros: u64,
    /// The source line that the loop ran.
    pub location: BlockedWhere,
}

/// Why the worker killed a shared child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KillReason {
    /// The event loop of the child did not turn.
    BlockedLoop(BlockedLoop),
    /// The backstop of this run found the child frozen.
    Backstop {
        run: RunRef,
    },
    DrainDeadline,
    /// No run in the closing child had time left: only stuck runs remain.
    /// The child had closed for this reason.
    PastDeadlines(CloseReason),
    /// The child drained for the `max_drain_time` of its pool.
    MaxDrainTime,
    RegistryClosed,
    SendFailed,
    /// The slot hit a defect.
    SlotDefect,
}

/// The one record of the kill of a shared child by the worker. A child is
/// killed once, and the first cause stays, with one exception: a blocked
/// loop that the child reports after a backstop kill replaces
/// [`KillReason::Backstop`], because the report names what held the loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KillSent {
    NotSent,
    /// The worker killed the child for `reason`. The spawner had answered
    /// the kill at `at`: the wait for the exit of the child starts there.
    Sent {
        reason: KillReason,
        at: Instant,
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
