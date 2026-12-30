//! The published schema of the operations of the wire: what the Python and
//! TypeScript codegen reads to make the host encoders and decoders.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use crate::operations::wire::operation::{
    ReachedFrom, WireCallKind, WireCallerOperation, WireOperation,
};
use crate::operations::{CallName, CallerOperation, CoreOperation};
use perennial_core_model::refusal::RefusalCode;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ValueArea};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};

/// Which entry of the client runs an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireEntry {
    /// `run_wire`: a call of the app on its own pools.
    Client,
    /// `run_caller_wire`: a call inside the caller's transaction.
    CallerTransaction,
}

/// The schema of one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationSchema {
    /// The `op` member of the metadata.
    pub name: &'static str,
    /// The name of the Rust type of the operation.
    pub rust_type: &'static str,
    /// The v9 call that the operation serves.
    pub call: CallName,
    /// The entry that runs it.
    pub entry: WireEntry,
    /// Who may run it.
    pub reached_from: ReachedFrom,
    /// Whether it changes database state.
    pub kind: WireCallKind,
    /// The members of `args`.
    pub request: WireType,
    /// The `answer` member of an answered call.
    pub answer: WireType,
    /// The refusal codes that the call may answer: its v9 union.
    pub refusals: &'static [RefusalCode],
}

impl OperationSchema {
    /// The schema of the client operation `O`.
    pub const fn of_client<O: WireOperation>(rust_type: &'static str) -> Self
    where
        O::Request: WireShape,
        O::Answer: WireShape,
    {
        Self {
            name: O::NAME,
            rust_type,
            call: O::CALL,
            entry: WireEntry::Client,
            reached_from: O::REACHED_FROM,
            kind: O::KIND,
            request: <O::Request as WireShape>::SHAPE,
            answer: <O::Answer as WireShape>::SHAPE,
            refusals: <O as CoreOperation>::REFUSALS,
        }
    }

    /// The schema of the caller transaction operation `O`.
    pub const fn of_caller<O: WireCallerOperation>(rust_type: &'static str) -> Self
    where
        O::Request: WireShape,
        O::Answer: WireShape,
    {
        Self {
            name: O::NAME,
            rust_type,
            call: O::CALL,
            entry: WireEntry::CallerTransaction,
            reached_from: ReachedFrom::AppOnly,
            // A call in the caller's transaction writes to the caller's database.
            kind: WireCallKind::Write,
            request: <O::Request as WireShape>::SHAPE,
            answer: <O::Answer as WireShape>::SHAPE,
            refusals: <O as CallerOperation>::REFUSALS,
        }
    }

    /// The most bytes of the metadata of a call of this operation:
    /// `{"op":"<name>","args":<request>}`, with every text escaped at its
    /// worst. Pure.
    pub const fn max_meta_bytes(&self) -> usize {
        // {"op":"","args":}
        const FRAME_BYTES: usize = 17;
        FRAME_BYTES + self.name.len() + self.request.max_json_bytes()
    }
}

/// Reads a request or an answer from its wire form and writes it again: the
/// pair of a reader and a writer that are inverse give the same members and the
/// same value bytes back.
pub type Rewrite = fn(&Value, &[u8]) -> Result<(Value, Vec<u8>), ReadFailure>;

/// The rewrite of the type `R`, a request or an answer.
///
/// Errors: the failure of the read of `wire` with the value bytes `values`.
pub fn rewrite<R: ReadWire + WriteWire>(
    wire: &Value,
    values: &[u8],
) -> Result<(Value, Vec<u8>), ReadFailure> {
    let value = R::read(&Reader::root(wire, ValueArea::new(values)))?;
    let mut out = WireOut::new();
    let written = value.write(&mut out);
    Ok((written, out.into_values()))
}
