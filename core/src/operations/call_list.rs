//! The list of the operations that an app and an attempt call: every operation of
//! the wire but the ones that need the code of the app
//! (`client::app_code`). The full list is
//! [`OPERATION_SCHEMAS`](crate::operations::list::OPERATION_SCHEMAS).
//!
//! A family file states its operations once (`wire_family!`). The name that a wire
//! call carries finds its family here.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::operations::wire::families::{
    attempts, caller, commands, feed_ops, outbox, reads, repeat, sends,
};
use crate::operations::wire::operation::WireAnswer;
use crate::operations::wire::run::WireRequest;
use crate::operations::wire::schema::OperationSchema;
use crate::refusal::Refusal;

/// An operation of the client, by its family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClientOperation {
    Sends(sends::Name),
    Reads(reads::Name),
    Commands(commands::Name),
    FeedOps(feed_ops::Name),
    Outbox(outbox::Name),
    Repeat(repeat::Name),
}

/// The client operation of the wire name `text`. The attempt operations are
/// not in it: they run as the attempt of a relay frame, never as a call of the
/// app (`families::attempts::run_attempt_wire`).
pub(crate) fn client_operation_of(text: &str) -> Option<ClientOperation> {
    sends::Name::of_text(text)
        .map(ClientOperation::Sends)
        .or_else(|| reads::Name::of_text(text).map(ClientOperation::Reads))
        .or_else(|| commands::Name::of_text(text).map(ClientOperation::Commands))
        .or_else(|| feed_ops::Name::of_text(text).map(ClientOperation::FeedOps))
        .or_else(|| outbox::Name::of_text(text).map(ClientOperation::Outbox))
        .or_else(|| repeat::Name::of_text(text).map(ClientOperation::Repeat))
}

impl ClientOperation {
    /// Runs the operation for the call.
    pub(crate) async fn run(self, request: WireRequest<'_>) -> Result<WireAnswer, Refusal> {
        match self {
            Self::Sends(name) => sends::run(name, request).await,
            Self::Reads(name) => reads::run(name, request).await,
            Self::Commands(name) => commands::run(name, request).await,
            Self::FeedOps(name) => feed_ops::run(name, request).await,
            Self::Outbox(name) => outbox::run(name, request).await,
            Self::Repeat(name) => repeat::run(name, request).await,
        }
    }

    /// The refusal of a call of the operation with the request `args` whose
    /// values `values` are together too large
    /// ([`refuse_large_values`](crate::operations::wire::run::refuse_large_values)).
    pub(crate) fn refuse_large_values(self, args: &Value, values: &[u8]) -> Refusal {
        match self {
            Self::Sends(name) => sends::refuse_large_values(name, args, values),
            Self::Reads(name) => reads::refuse_large_values(name, args, values),
            Self::Commands(name) => commands::refuse_large_values(name, args, values),
            Self::FeedOps(name) => feed_ops::refuse_large_values(name, args, values),
            Self::Outbox(name) => outbox::refuse_large_values(name, args, values),
            Self::Repeat(name) => repeat::refuse_large_values(name, args, values),
        }
    }
}

/// The caller transaction operation of the wire name `text`.
pub(crate) fn caller_operation_of(text: &str) -> Option<caller::Name> {
    caller::Name::of_text(text)
}

/// The schemas of each family of this list.
pub(crate) const CALL_SCHEMAS: [&[OperationSchema]; 8] = [
    sends::SCHEMAS,
    caller::SCHEMAS,
    reads::SCHEMAS,
    commands::SCHEMAS,
    feed_ops::SCHEMAS,
    outbox::SCHEMAS,
    attempts::SCHEMAS,
    repeat::SCHEMAS,
];
