//! The wire form of the operations: JSON metadata plus raw value bytes, as the
//! frame protocol does. A user value is never escaped again, and raw bytes
//! never pass a JSON parser.
//!
//! - [`WireCall`], [`WireReply`]: what crosses the binding.
//! - [`ClientCore::run_wire`](crate::client::ClientCore::run_wire) and
//!   `run_caller_wire`: the one path from a call to a typed operation.
//! - [`WIRE_META_MAXIMUM`]: the most bytes of the metadata of a legal call.
//! - [`OPERATION_SCHEMAS`](crate::client::operation_list::OPERATION_SCHEMAS): the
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
pub mod match_key;
pub mod operation;
pub use perennial_core_model::wire::read;
pub use perennial_core_model::wire::record;
pub mod refusal_read;
pub mod refusal_record;
pub mod run;
pub use perennial_core_model::wire::scalars;
pub mod schema;
pub use perennial_core_model::wire::shape;
pub(crate) mod shared;
#[cfg(test)]
pub(crate) mod test_support;
pub use perennial_core_model::wire::write;

pub use crate::durable::wire_context as context;
pub use perennial_core_model::wire::code;
pub mod families;
pub(crate) mod frame_bounds;

use crate::operations::call_list::CALL_SCHEMAS;
pub use families::attempts::relayed::read_reply;
pub use operation::{
    BuildContext, ReachedFrom, WireAnswer, WireCallKind, WireCallerOperation, WireOperation,
};
pub use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueArea};
pub use perennial_core_model::wire::shape::{ValueSlot, WireField, WireShape, WireType};
pub use perennial_core_model::wire::write::{WireOut, WriteWire};
pub use run::AppCall;
pub use schema::{OperationSchema, WireEntry};

/// The most bytes of the metadata of a legal call of the operation list.
///
/// It is the widest call of [`OPERATION_SCHEMAS`](crate::client::operation_list::OPERATION_SCHEMAS):
/// the maximum over the operations of
/// `{"op":"<name>","args":<request>}` = 17 bytes of frame + the bytes of the
/// name + the bytes of the request at its widest, with every text escaped at
/// its worst (6 bytes for each text byte) and every list at its count bound.
/// The test `wire_meta_maximum_is_the_widest_legal_call_of_the_operation_list`
/// states the operation and the sum of the current widest call.
pub const WIRE_META_MAXIMUM: usize = widest_meta_bytes(&CALL_SCHEMAS);

/// The most bytes of the metadata of one call of the families `families`. Pure.
pub(crate) const fn widest_meta_bytes(families: &[&[OperationSchema]]) -> usize {
    let mut widest = 0;
    let mut family = 0;
    while family < families.len() {
        let mut index = 0;
        while index < families[family].len() {
            let bytes = families[family][index].max_meta_bytes();
            if bytes > widest {
                widest = bytes;
            }
            index += 1;
        }
        family += 1;
    }
    widest
}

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

pub(crate) mod forms;
#[cfg(test)]
mod scalar_bound_tests;
#[cfg(test)]
mod tests;
