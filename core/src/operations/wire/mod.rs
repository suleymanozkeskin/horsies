//! The wire form of the operations: JSON metadata plus raw value bytes, as the
//! frame protocol does. A user value is never escaped again, and raw bytes
//! never pass a JSON parser.
//!
//! - [`WireCall`], [`WireReply`]: what crosses the binding.
//! - [`ClientCore::run_wire`](crate::client::ClientCore::run_wire) and
//!   `run_caller_wire`: the one path from a call to a typed operation.
//! - [`WIRE_META_MAXIMUM`]: the most bytes of the metadata of a legal call.
//! - [`OPERATION_SCHEMAS`](crate::operations::list::OPERATION_SCHEMAS): the
//!   published schema that the codegen of the Python and TypeScript clients
//!   reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod family;
pub mod operation;
pub mod read;
pub mod record;
pub mod refusal_record;
pub mod run;
pub mod scalars;
pub mod schema;
pub(crate) mod shared;
pub mod shape;
pub mod write;
#[cfg(test)]
pub(crate) mod test_support;

pub mod context;
pub mod families;

pub use operation::{BuildContext, ReachedFrom, WireAnswer, WireCallerOperation, WireOperation};
pub use read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueArea};
pub use schema::{OperationSchema, WireEntry};
pub use shape::{ValueSlot, WireField, WireShape, WireType};
pub use write::{WireOut, WriteWire};

/// The most bytes of the metadata of a legal call. See the test
/// `wire_meta_maximum_is_the_widest_legal_call` for the derivation: the
/// widest legal call of the operation list, with every text escaped at its
/// worst.
pub const WIRE_META_MAXIMUM: usize = 8 * 1024 * 1024;

/// One call in its wire form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireCall {
    /// JSON: `{"op": "<operation name>", "args": {...}}`, at most
    /// [`WIRE_META_MAXIMUM`] bytes.
    pub meta: Vec<u8>,
    /// The value slots of the call, one after the other. The metadata names
    /// each slot by its offset and length; the schema fixes its kind.
    pub values: Vec<u8>,
}

/// The reply of one call in its wire form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireReply {
    /// The call succeeded: `{"answer": ...}` and the value bytes of the
    /// answer.
    Answered { meta: Vec<u8>, values: Vec<u8> },
    /// The call was refused: the refusal record.
    Refused { meta: Vec<u8> },
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) mod v9_unions;
