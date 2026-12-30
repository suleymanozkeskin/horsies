//! The wire form of the durable context calls: the byte form of
//! [`ContextCall`](crate::host::ContextCall),
//! [`ContextAnswer`](crate::host::ContextAnswer) and
//! [`ContextReply`](crate::host::ContextReply), so that a Python or
//! TypeScript durable body drives the core through the same path as the typed
//! methods of [`DurableContextHandle`](crate::host::DurableContextHandle).
//!
//! - A call is `{"call": "<name>", ...members}` in the metadata, with its value
//!   slots in the value area. A user value is a `UserJson` slot; a text that is
//!   not user data and raw bytes are raw slots, never parsed as JSON.
//! - `DurableContextHandle::dispatch_wire_bytes` reads the call into the typed
//!   call, runs it through `dispatch_wire` and writes its reply: an answer as
//!   `{"answer": ...}`, any other reply as its record (`{"reply": ...}`).
//! - The synchronous reads are not calls of the set:
//!   `DurableContextHandle::segment_steps_left_wire` and
//!   `DurableContextHandle::new_segment_wire`.
//! - [`CONTEXT_CALL_SCHEMAS`]: the published schema of every call;
//!   [`CONTEXT_WIRE_META_MAXIMUM`] derives from it.
//!
//! Each member mirrors the field of its core type, with the field's name. A
//! bound that the engine checks (a sleep above zero, the counts of
//! `stop_steps` and of a wait, the end hooks of a step) stays with the engine,
//! so a wire call over it answers what the typed method answers.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

#[macro_use]
mod macros;

pub mod answers;
pub mod calls;
pub mod dispatch;
pub mod failures;
pub mod members;
pub mod request_members;
pub mod requests;
mod resolve;
pub mod scalars;
pub mod wait_answers;

#[cfg(test)]
mod message_text_tests;
#[cfg(test)]
mod tests;

pub use calls::{
    read_context_call, CallUnread, ContextCallSchema, WireContextCall, CALL_TAG,
    CONTEXT_CALL_SCHEMAS, CONTEXT_CALL_SHAPE,
};
pub use dispatch::{NewSegmentCall, NEW_SEGMENT_SCHEMA, SEGMENT_STEPS_LEFT_SCHEMA};
pub use failures::{BodyErrorWire, BodyResultWire, UnansweredReply};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use resolve::{prepare_answer, PreparedAnswer};

use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;

/// The most bytes of the metadata of a legal context call: the widest call of
/// [`CONTEXT_CALL_SHAPE`], with every text escaped at its worst and every list
/// at its bound. A metadata above it is a shape failure.
pub const CONTEXT_WIRE_META_MAXIMUM: usize = CONTEXT_CALL_SHAPE.max_json_bytes();

/// The most bytes of one raw slot of a context call that has no tighter bound
/// of its own (the SQL and a parameter of a statement, a run-limit key text,
/// the stored options of a task): the hard maximum of one value of the
/// protocol.
pub const CONTEXT_SLOT_BYTES_MAXIMUM: usize = STORED_VALUE_MAXIMUM;

/// The most parameters of one statement of a database step. Reason: the
/// PostgreSQL protocol counts the parameters of a statement in 16 bits.
pub const STEP_STATEMENT_PARAMS_MAXIMUM: usize = 65_535;

/// The most columns of one row that a statement answers. Reason: PostgreSQL
/// holds at most 1,664 columns in a result (`MaxTupleAttributeNumber`).
pub const STEP_ROW_COLUMNS_MAXIMUM: usize = 1_664;

/// The bytes of a SQLSTATE: five characters.
pub const SQLSTATE_TEXT_BYTES: usize = 5;

/// The most bytes of a PostgreSQL name (`NAMEDATALEN - 1`): a type name, a
/// transaction control word.
pub const POSTGRES_NAME_BYTES_MAXIMUM: usize = 63;
