//! The event type of the handler wire. One type carries every event of the
//! feed family: a handler of the worker gets the event that a transaction of
//! this worker committed, in the same typed family that a feed read gives.
//! Pure: no I/O.

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::feed_values::FeedEventNotice;
use super::values::{SlotDownCause, SlotIndex};
use crate::core::task::Execution;
use crate::telemetry::labels::ReplaceReason;
use crate::worker::executor::protocol::ProcessId;

/// One feed event that a transaction of this worker committed, on its way to
/// the handlers of the app.
///
/// The worker commits task ends, incidents, schedule fires, reaper ends and
/// relay applies in its parent process, and the graph and durable wake-ups in
/// its child processes; each of them reaches the handlers. A transaction of an
/// external client process (a send, a start, a signal, an operator command)
/// is not written by the worker, and it reaches the feed read only.
#[derive(Debug, Clone, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub struct FeedNotice {
    /// The feed event.
    pub event: FeedEventNotice,
}

// The four events below are the child slot events of the 0.8 lifecycle. The
// telemetry points of the child slots still build them. They stay in the
// union until those points stop building them (their metric records remain);
// then they leave the contract with their value types.

/// A child of a slot sent its ready frame.
#[derive(Debug, Clone, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub struct ChildStarted {
    /// When the ready frame reached the worker (wall clock of the worker).
    pub at: DateTime<Utc>,
    /// The execution class of the child: the class of its slot.
    pub child_execution: Execution,
    pub slot: SlotIndex,
    pub child_pid: ProcessId,
    /// From the start of the boot to the ready frame (monotonic clock of the
    /// worker).
    pub boot_duration: Duration,
}

/// A slot replaced its child.
#[derive(Debug, Clone, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub struct ChildReplaced {
    /// When the worker ended the old child (wall clock of the worker).
    pub at: DateTime<Utc>,
    pub child_execution: Execution,
    pub slot: SlotIndex,
    /// The process id of the old child.
    pub child_pid: ProcessId,
    pub reason: ReplaceReason,
}

/// A slot is down after a boot failure that can clear.
#[derive(Debug, Clone, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub struct SlotDown {
    /// When the boot failed (wall clock of the worker).
    pub at: DateTime<Utc>,
    pub child_execution: Execution,
    pub slot: SlotIndex,
    pub cause: SlotDownCause,
}

/// A slot that was down serves again.
#[derive(Debug, Clone, PartialEq, Eq, horsies_core_derive::EventSchema)]
pub struct SlotRecovered {
    /// When the slot's new child sent its ready frame (wall clock of the
    /// worker).
    pub at: DateTime<Utc>,
    pub child_execution: Execution,
    pub slot: SlotIndex,
}
