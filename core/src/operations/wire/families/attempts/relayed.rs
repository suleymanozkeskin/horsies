//! The typed form of the attempt calls over the relay: the wire call of an
//! operation value that is its own request, and the reader of its reply.
//!
//! A body in a task child holds the operation value (`WriteOutput`,
//! `PublishFromAttempt`, `ReadPublishedFromAttempt`). The child writes the
//! value as its request ([`wire_call_of`](crate::operations::wire::run::wire_call_of)),
//! the parent runs the call, and the child reads the answer or the refusal
//! from the reply with the readers of this module.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::operations::attempts::PublishedRead;
use crate::operations::wire::operation::WireOperation;
use crate::operations::wire::refusal_read::read_refusal;
use crate::operations::wire::run::wire_call_of;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::{NoWaitOperation, RelayAnswerReader, RelayedCall};
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, Refusal,
};
use perennial_core_model::wire::read::{ReadWire, Reader, ValueArea};

/// The relayed call of the operation `operation`, which is its own request:
/// its wire call, and `read` for the reply.
pub(crate) fn relayed_call_of<O>(
    operation: &O,
    read: RelayAnswerReader<O::Answer>,
) -> RelayedCall<O::Answer>
where
    O: WireOperation<Request = O> + NoWaitOperation,
{
    RelayedCall {
        call: wire_call_of::<O>(operation),
        read,
    }
}

/// The answer that an attempt call gave, or the refusal that it met.
///
/// The answer `A` reads from the member `answer` of the reply and its value
/// bytes, with the reader of its own type: the type that the answer writer of
/// the operation writes. A reply that is not the reply of an attempt call is
/// the defect `RelayedReplyUnreadable`, raised.
pub fn read_reply<A: ReadWire>(reply: WireReply) -> Result<A, Refusal> {
    match reply {
        WireReply::Answered { meta, values } => {
            let document: Value = serde_json::from_slice(&meta).unwrap_or_else(|_| unreadable());
            let Some(answer) = document.get("answer") else {
                unreadable()
            };
            let reader = Reader::root(answer, ValueArea::new(&values));
            A::read(&reader).map_err(|_| unreadable())
        }
        WireReply::Refused { meta } => {
            let record: Value = serde_json::from_slice(&meta).unwrap_or_else(|_| unreadable());
            match read_refusal(&record) {
                Ok(refusal) => Err(refusal),
                Err(_) => unreadable(),
            }
        }
    }
}

/// Raises the defect of a reply that the child cannot read.
fn unreadable() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::ChildHost),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::RelayedReplyUnreadable,
        },
    }
    .raise()
}

/// The answer of a call that answers nothing but its success.
pub(crate) fn read_nothing(reply: WireReply) -> Result<(), Refusal> {
    read_reply::<()>(reply)
}

/// The answer of `attempt.read_published`.
pub(crate) fn read_published_value(reply: WireReply) -> Result<PublishedRead, Refusal> {
    read_reply::<PublishedRead>(reply)
}
