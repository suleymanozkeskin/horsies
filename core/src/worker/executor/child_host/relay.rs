//! The child side of the attempt relay: the calls of a task body leave the
//! child in `attempt_call` frames, and the replies of the worker parent come
//! back to the call that waits. A call that does not fit one frame is not sent:
//! its body gets the refusal of the call ([`RelayOutcome::DoesNotFitAFrame`]).
//!
//! A task child opens no database connection. Each run gets one
//! [`AttemptHandle`] whose transport is the link of its occupant
//! ([`ChildRelay::attempt_of`]). The calls of one occupant wait for a reply at
//! most [`ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT`] at a time: a further call
//! waits in the child, and nothing about it reaches the parent.
//!
//! The parent runs each call that it got to its end, also when the body
//! dropped the call, and it counts the call until it replies. So a dropped
//! call whose frame was queued keeps its place until its reply comes. A call
//! that the body dropped before its frame was queued gives its place back at
//! once.
//!
//! The control thread of the child gives each `attempt_reply` frame to
//! [`ChildRelay::deliver`], so a busy serve loop never delays a reply. The
//! reply of a dropped call has no reader; it gives the place of the call back.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

use super::frame_writer::FrameWriter;
use crate::worker::executor::protocol::{
    AttemptCallFrame, AttemptCallId, AttemptOccupant, AttemptReply, AttemptReplyFrame,
    CallNotFramed, ChildFrame, ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT,
};
use perennial_core_model::wire::read::{ShapeCause, ShapeRefused};
use perennial_core_operations::client_calls::attempt::{
    AttemptHandle, RelayCalls, RelayFuture, RelayLink, RelayOutcome,
};
use perennial_core_operations::operations::wire::frame_bounds::ATTEMPT_CALL_BODY_MAXIMUM;
use perennial_core_operations::operations::wire::run::raise_shape;
use perennial_core_operations::operations::wire::WireCall;

/// What the control thread does with an `attempt_reply` frame.
#[derive(Clone)]
pub(super) enum ReplyIntake {
    /// A task child: the reply goes to the call that waits.
    To(ChildRelay),
    /// The handler child makes no relayed call, so a reply is a bad frame.
    NotServed,
}

impl ReplyIntake {
    /// Tells the calls that wait that the link ended.
    pub(super) fn end_link(&self) {
        match self {
            Self::To(relay) => relay.end(),
            Self::NotServed => {}
        }
    }
}

/// A call that the parent has not answered.
struct PendingCall {
    /// Gives the reply to the call. The receiver is gone when the body
    /// dropped the call.
    reply: oneshot::Sender<AttemptReply>,
    /// The place of the call among the calls in flight of its occupant.
    place: OwnedSemaphorePermit,
}

/// The calls that the parent has not answered, by their number.
type Pending = HashMap<AttemptCallId, PendingCall>;

struct RelayState {
    pending: Pending,
    next: AttemptCallId,
    /// Whether the link ended: no call is taken, and none waits.
    ended: bool,
}

struct RelayShared {
    writer: FrameWriter,
    /// The most bytes of the metadata and the values of one call together.
    call_bound: usize,
    state: Mutex<RelayState>,
}

impl RelayShared {
    fn lock(&self) -> MutexGuard<'_, RelayState> {
        // A poisoned lock means a panic while the table was held; the table
        // is still a valid value.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The relay of one child: its writer and the calls that wait.
#[derive(Clone)]
pub(super) struct ChildRelay {
    shared: Arc<RelayShared>,
}

impl ChildRelay {
    /// The relay of a child that sends its call frames through `writer`.
    pub(super) fn new(writer: FrameWriter) -> Self {
        Self::with_call_bound(writer, ATTEMPT_CALL_BODY_MAXIMUM)
    }

    /// [`Self::new`] for calls of at most `call_bound` bytes: a test needs no
    /// call of a gigabyte.
    pub(super) fn with_call_bound(writer: FrameWriter, call_bound: usize) -> Self {
        Self {
            shared: Arc::new(RelayShared {
                writer,
                call_bound,
                state: Mutex::new(RelayState {
                    pending: HashMap::new(),
                    next: AttemptCallId::FIRST,
                    ended: false,
                }),
            }),
        }
    }

    /// The attempt of the occupant `occupant`: its calls travel over the
    /// relay of this child.
    pub(super) fn attempt_of(&self, occupant: AttemptOccupant) -> AttemptHandle {
        let calls = OccupantCalls {
            relay: self.clone(),
            occupant,
            in_flight: Arc::new(Semaphore::new(ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT)),
        };
        AttemptHandle::relayed(RelayLink::new(Arc::new(calls)))
    }

    /// Gives the place of the call that `frame` answers back, and the reply
    /// to the call. The reply of a call that the body dropped has no reader.
    /// A reply for a call that is not in the table (its attempt is gone) is
    /// dropped.
    pub(super) fn deliver(&self, frame: AttemptReplyFrame) {
        let call_id = frame.call_id;
        let answered = self.shared.lock().pending.remove(&call_id);
        match answered {
            Some(PendingCall { reply, place }) => {
                drop(place);
                if reply.send(frame.into_reply()).is_err() {
                    tracing::debug!(call_id = call_id.get(), "a relay reply found no reader");
                }
            }
            None => {
                tracing::debug!(
                    call_id = call_id.get(),
                    "a relay reply came for a call that no longer waits; it is dropped"
                );
            }
        }
    }

    /// Ends the link: each call that waits, and each call that comes later,
    /// ends with [`RelayOutcome::LinkEnded`]. The control thread calls it when
    /// the parent is gone, just before the process ends.
    pub(super) fn end(&self) {
        let mut state = self.shared.lock();
        state.ended = true;
        state.pending.clear();
    }

    /// The number of calls that the parent has not answered.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn waiting(&self) -> usize {
        self.shared.lock().pending.len()
    }

    /// Registers a new call that holds `place`: its number and the receiver
    /// of its reply. `None`: the link ended.
    fn register(
        &self,
        place: OwnedSemaphorePermit,
    ) -> Option<(AttemptCallId, oneshot::Receiver<AttemptReply>, PendingEntry)> {
        let (reply, receiver) = oneshot::channel();
        let mut state = self.shared.lock();
        if state.ended {
            return None;
        }
        let id = state.next;
        state.next = id.next();
        state.pending.insert(id, PendingCall { reply, place });
        drop(state);
        let entry = PendingEntry {
            relay: self.clone(),
            id,
            frame: CallFrameState::NotQueued,
        };
        Some((id, receiver, entry))
    }
}

/// Whether the parent will hear of a call.
#[derive(Clone, Copy)]
enum CallFrameState {
    NotQueued,
    Queued,
}

/// The entry of a call in the table, held by the future of the call.
struct PendingEntry {
    relay: ChildRelay,
    id: AttemptCallId,
    frame: CallFrameState,
}

impl Drop for PendingEntry {
    fn drop(&mut self) {
        match self.frame {
            // The parent never hears of the call, so no reply removes it.
            CallFrameState::NotQueued => {
                let _removed = self.relay.shared.lock().pending.remove(&self.id);
            }
            // The parent counts the call until it replies: the reply removes
            // the entry (`ChildRelay::deliver`).
            CallFrameState::Queued => {}
        }
    }
}

/// The calls of one occupant.
struct OccupantCalls {
    relay: ChildRelay,
    occupant: AttemptOccupant,
    in_flight: Arc<Semaphore>,
}

impl OccupantCalls {
    /// One call: waits for its place, sends its frame, waits for its reply. A
    /// call that does not fit a frame sends nothing. The wait for the reply ends
    /// with the reply, which the parent gives to each call, or with the link.
    async fn call_inner(&self, call: WireCall) -> RelayOutcome {
        let Ok(place) = Arc::clone(&self.in_flight).acquire_owned().await else {
            return RelayOutcome::LinkEnded;
        };
        let Some((id, receiver, mut entry)) = self.relay.register(place) else {
            return RelayOutcome::LinkEnded;
        };
        let bound = self.relay.shared.call_bound;
        let frame = match AttemptCallFrame::within(id, self.occupant, &call, bound) {
            Ok(frame) => frame,
            Err(CallNotFramed::BodyOverBound { .. }) => {
                return RelayOutcome::DoesNotFitAFrame(call);
            }
            Err(CallNotFramed::Metadata(refused)) => raise_shape(
                None,
                &ShapeRefused {
                    path: format!("meta ({refused})"),
                    cause: ShapeCause::NotJson,
                },
            ),
        };
        self.relay
            .shared
            .writer
            .send(ChildFrame::AttemptCall(frame))
            .await;
        entry.frame = CallFrameState::Queued;
        match receiver.await {
            Ok(AttemptReply::Reply(reply)) => RelayOutcome::Reply(reply),
            Ok(AttemptReply::ParentDefect) => RelayOutcome::ParentDefect,
            Err(_link_ended) => RelayOutcome::LinkEnded,
        }
    }
}

impl Drop for OccupantCalls {
    /// The attempt is gone, so it makes no further call and nobody waits for a
    /// reply: the calls that the body dropped leave the table here, and their
    /// replies find no entry ([`ChildRelay::deliver`]).
    fn drop(&mut self) {
        self.relay
            .shared
            .lock()
            .pending
            .retain(|_id, call| !Arc::ptr_eq(call.place.semaphore(), &self.in_flight));
    }
}

impl RelayCalls for OccupantCalls {
    fn call(&self, call: WireCall) -> RelayFuture<'_> {
        Box::pin(self.call_inner(call))
    }
}
