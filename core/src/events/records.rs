//! The event type of the handler wire. One type carries every event of the
//! feed family: a handler of the worker gets the event that a transaction of
//! this worker committed, in the same typed family that a feed read gives.
//! Pure: no I/O.

use super::feed_values::FeedEventNotice;

/// One feed event that a transaction of this worker committed, on its way to
/// the handlers of the app.
///
/// The worker commits task ends, incidents, schedule fires, reaper ends and
/// relay applies in its parent process, and the graph and durable wake-ups in
/// its child processes; each of them reaches the handlers. A transaction of an
/// external client process (a send, a start, a signal, an operator command)
/// is not written by the worker, and it reaches the feed read only.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub struct FeedNotice {
    /// The feed event.
    pub event: FeedEventNotice,
}
