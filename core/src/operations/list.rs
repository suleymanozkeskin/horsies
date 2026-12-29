//! The one list of every operation on the wire.
//!
//! A family file states its operations once (`wire_family!`). This module
//! joins the families: the name that a wire call carries finds its family, and
//! the schemas of every family are one constant,
//! [`OPERATION_SCHEMAS`].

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
    attempts, caller, commands, feed_ops, reads, repeat, sends,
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
            Self::Repeat(name) => repeat::refuse_large_values(name, args, values),
        }
    }
}

/// The caller transaction operation of the wire name `text`.
pub(crate) fn caller_operation_of(text: &str) -> Option<caller::Name> {
    caller::Name::of_text(text)
}

/// The schema of each family, in the order of the list.
const FAMILY_SCHEMAS: [&[OperationSchema]; 7] = [
    sends::SCHEMAS,
    caller::SCHEMAS,
    reads::SCHEMAS,
    commands::SCHEMAS,
    feed_ops::SCHEMAS,
    attempts::SCHEMAS,
    repeat::SCHEMAS,
];

/// How many operations the families hold.
const OPERATION_COUNT: usize = {
    let mut total = 0;
    let mut family = 0;
    while family < FAMILY_SCHEMAS.len() {
        total += FAMILY_SCHEMAS[family].len();
        family += 1;
    }
    total
};

/// The placeholder that fills the array while the families are copied in.
const EMPTY_SCHEMA: OperationSchema = OperationSchema {
    name: "",
    rust_type: "",
    call: crate::operations::CallName::Send,
    entry: crate::operations::wire::schema::WireEntry::Client,
    reached_from: crate::operations::wire::operation::ReachedFrom::AppOnly,
    kind: crate::operations::wire::operation::WireCallKind::Read,
    request: crate::operations::wire::shape::WireType::Bool,
    answer: crate::operations::wire::shape::WireType::Bool,
    refusals: &[],
};

const JOINED_SCHEMAS: [OperationSchema; OPERATION_COUNT] = {
    let mut joined = [EMPTY_SCHEMA; OPERATION_COUNT];
    let mut at = 0;
    let mut family = 0;
    while family < FAMILY_SCHEMAS.len() {
        let mut index = 0;
        while index < FAMILY_SCHEMAS[family].len() {
            joined[at] = FAMILY_SCHEMAS[family][index];
            at += 1;
            index += 1;
        }
        family += 1;
    }
    joined
};

/// The schema of every operation of the wire: the client operations, the
/// caller transaction operations and `Repeat`.
pub const OPERATION_SCHEMAS: &[OperationSchema] = &JOINED_SCHEMAS;
