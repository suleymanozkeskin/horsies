//! The list of the operations that an app and an attempt call. It holds the schema of
//! each one but the two that need the code of the app: of those it holds the name
//! ([`AppCodeName`]). The full list of schemas is
//! `operations::list::OPERATION_SCHEMAS`.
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
use crate::operations::wire::operation::{WireAnswer, WireCallKind};
use crate::operations::wire::run::{UnsentCause, WireRequest};
use crate::operations::wire::schema::{OperationSchema, WireEntry};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::refusal::Refusal;

/// An operation of the client, by its family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientOperation {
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
    #[compiled_once]
    pub async fn run(self, request: WireRequest<'_>) -> Result<WireAnswer, Refusal> {
        match self {
            Self::Sends(name) => sends::run(name, request).await,
            Self::Reads(name) => reads::run(name, request).await,
            Self::Commands(name) => commands::run(name, request).await,
            Self::FeedOps(name) => feed_ops::run(name, request).await,
            Self::Outbox(name) => outbox::run(name, request).await,
            Self::Repeat(name) => repeat::run(name, request).await,
        }
    }

    /// The refusal of a call of the operation with the request `args` and the
    /// values `values` that does not run because of `cause`
    /// ([`refuse_without_run`](crate::operations::wire::run::refuse_without_run)).
    pub fn refuse_without_run(self, args: &Value, values: &[u8], cause: UnsentCause) -> Refusal {
        match self {
            Self::Sends(name) => sends::refuse_without_run(name, args, values, cause),
            Self::Reads(name) => reads::refuse_without_run(name, args, values, cause),
            Self::Commands(name) => commands::refuse_without_run(name, args, values, cause),
            Self::FeedOps(name) => feed_ops::refuse_without_run(name, args, values, cause),
            Self::Outbox(name) => outbox::refuse_without_run(name, args, values, cause),
            Self::Repeat(name) => repeat::refuse_without_run(name, args, values, cause),
        }
    }
}

/// The caller transaction operation of the wire name `text`.
pub fn caller_operation_of(text: &str) -> Option<caller::Name> {
    caller::Name::of_text(text)
}

/// An operation that needs the code of the app. This layer reads its name; the client
/// of the app runs it (`client::app_code`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppCodeName {
    ReplayTest,
    CheckLive,
}

impl AppCodeName {
    pub const ALL: [Self; 2] = [Self::ReplayTest, Self::CheckLive];

    /// The wire name: the `op` member of the metadata.
    pub const fn text(self) -> &'static str {
        match self {
            Self::ReplayTest => "replay_test",
            Self::CheckLive => "check_live",
        }
    }

    /// Whether the operation changes database state.
    pub const fn kind(self) -> WireCallKind {
        match self {
            Self::ReplayTest | Self::CheckLive => WireCallKind::Read,
        }
    }

    fn of_text(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|name| name.text() == text)
    }
}

/// An operation that the app calls from its own pools.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppOperation {
    /// It needs the settings of the client only.
    Call(ClientOperation),
    /// It needs the code of the app.
    AppCode(AppCodeName),
}

/// The operation of the wire name `text` that the app calls, and whether it changes
/// database state.
pub(crate) fn app_operation_of(text: &str) -> Option<(AppOperation, WireCallKind)> {
    if let Some(name) = AppCodeName::of_text(text) {
        return Some((AppOperation::AppCode(name), name.kind()));
    }
    let operation = client_operation_of(text)?;
    let schema = CALL_SCHEMAS
        .into_iter()
        .flatten()
        .find(|schema| schema.entry == WireEntry::Client && schema.name == text);
    match schema {
        Some(schema) => Some((AppOperation::Call(operation), schema.kind)),
        None => unreachable!("every operation that the client list names has a schema"),
    }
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
