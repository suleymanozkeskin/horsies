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

use crate::operations::wire::operation::{
    ReachedFrom, WireCallerOperation, WireOperation,
};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::{CallName, CallerOperation, CoreOperation};
use crate::refusal::RefusalCode;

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
