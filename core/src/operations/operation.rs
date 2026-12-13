//! The contract of one call of the public API as a typed value.
//!
//! Each call is a request type that implements [`CoreOperation`]. The shared
//! steps of every call (the test faults, the apply, the error map and the
//! check of the allowed refusals) are one function,
//! [`dispatch`](crate::operations::dispatch). A request type does the work of
//! its call in [`CoreOperation::apply`] and nothing else.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;

use crate::client::Connected;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::{CallMode, CallName, LostReplyRepair};
use crate::refusal::{Failure, Refusal, RefusalCode, SubjectTarget};

/// The seal of the operation traits: only the core implements them.
pub(crate) mod sealed {
    /// A type that the core made into an operation.
    pub trait Sealed {}
}

/// The future of an operation: its answer, or the failure that ended it.
pub type OperationFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Failure>> + Send + 'a>>;

/// One call of the public API as a typed value. Sealed: only the core
/// implements it.
pub trait CoreOperation: sealed::Sealed + Send + Sized + 'static {
    /// The call name: the subject of a refusal, the key of a lost reply and
    /// of a crash point.
    const CALL: CallName;

    /// The refusal codes that this operation can answer: its v9 union. A
    /// refusal outside it is a defect that `dispatch` raises.
    const REFUSALS: &'static [RefusalCode];

    /// The success answer.
    type Answer: Send + 'static;

    /// The run or the registered name that a refusal names.
    fn target(&self) -> SubjectTarget;

    /// How a lost reply of this value is repaired.
    fn lost_reply(&self) -> LostReplyRepair;

    /// Runs the operation. It checks no guard, applies no test fault and
    /// builds no subject: `dispatch` does.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer>;
}

/// An operation that waits for nothing: the operations of `attempt.app` and
/// the attempt writes. Only these run through an
/// [`AttemptHandle`](crate::client::AttemptHandle).
pub trait NoWaitOperation: CoreOperation {
    /// How this value reaches the worker parent when the attempt that runs it
    /// is in a task child. It only describes the value: it sends nothing.
    fn relay_form(&self) -> RelayForm<Self::Answer>;
}

/// How a no-wait operation value travels over the attempt relay.
pub enum RelayForm<A> {
    /// The value is its own request: `call` is its wire form, and `read`
    /// reads its answer, or its refusal, from the reply of the parent.
    OwnRequest {
        call: WireCall,
        read: RelayAnswerReader<A>,
    },
    /// The value was built from a request that it no longer holds (a send, a
    /// start, a command, a read that the core reads no answer of over the
    /// relay). Its request travels in its wire form
    /// ([`AttemptHandle::run_wire`](crate::client::AttemptHandle::run_wire)):
    /// the value itself cannot.
    BuiltFromRequest,
}

/// Reads the answer of a relayed call from the reply of the worker parent.
///
/// Errors: the refusal of the call. An answer that does not read is a
/// defect, raised.
pub type RelayAnswerReader<A> = fn(WireReply) -> Result<A, Refusal>;
