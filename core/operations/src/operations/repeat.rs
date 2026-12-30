//! The operation `Repeat`: repairs a lost reply (v9 `app.repeat`).
//!
//! A call that creates runs or sends a signal keeps its request in
//! the `OutcomeUnknown` text form when its reply is lost. `Repeat` reads that
//! text back into the operation value of the first call and runs it with
//! [`CallCopy::Repeat`]: the call finds its first copy by the pre-assigned ids
//! (sends, starts, reruns) or by the request id and its digest (signals), and
//! answers what the first copy answered. It never applies a request twice. A
//! command, a schedule create and a schedule fire have no such text: the same
//! call again repairs them.
//!
//! The answers of a repeat: the stored first answer ([`RepeatAnswer`]), or the
//! refusals of the repeat union: `RepeatRefusedFirstCallNotCommitted` (no
//! record exists and the id window closed), `OutcomeUnknowable` (the record is
//! older than the sweep mark), `OutcomeUnknown` (the repeat's own reply was
//! lost, or a fault of the database stopped it before it could look for the
//! first call: the same text repairs it again), and the refusals of the first
//! call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod call;

pub use call::{FirstCall, LostCallUnreadable, RepeatAnswer, RepeatedAnswer, RepeatedCall};

use crate::operations::operation::EarlierCall;
use crate::operations::{
    CallMode, CallName, CoreOperation, LostCallRecord, LostReplyRepair, NoWaitOperation,
    OperationFuture,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{RefusalCode, RunId, SubjectTarget};
use perennial_core_store::broker::connected::Connected;

/// The repair of a lost call (v9 `repeat`).
#[derive(Debug, Clone)]
pub struct Repeat {
    call: RepeatedCall,
}

impl Repeat {
    /// Reads the text of a lost call into the repeat of its first call.
    ///
    /// The text is the `OutcomeUnknown` text form, and its payload starts with
    /// the subtag of its call.
    ///
    /// Errors: [`LostCallUnreadable`] for a text that is no `OutcomeUnknown`
    /// text form of a repeatable call, or whose request cannot be built again.
    /// The client library takes the text from the refusal `OutcomeUnknown`, so
    /// an unreadable text is a defect of the client library, not a refusal of
    /// the call.
    pub fn of_text(text: &str) -> Result<Self, LostCallUnreadable> {
        RepeatedCall::of_text(text).map(|call| Self { call })
    }

    /// The call that this repeat runs again.
    pub fn call(&self) -> &RepeatedCall {
        &self.call
    }

    /// The runs that the lost call may have created: none for a signal.
    /// A client reads them from the text of a lost call, before it
    /// repeats the call.
    pub fn new_runs(&self) -> Vec<RunId> {
        self.call.new_runs()
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for Repeat {}

impl NoWaitOperation for Repeat {}

impl CoreOperation for Repeat {
    const CALL: CallName = CallName::Repeat;
    const REFUSALS: &'static [RefusalCode] = call::REPEAT_REFUSALS;
    type Answer = RepeatAnswer;

    fn target(&self) -> SubjectTarget {
        self.call.target()
    }

    /// The text of the repeated call repairs a lost reply of the repeat too.
    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(self.call.lost_call())
    }

    fn earlier_call(&self) -> EarlierCall {
        EarlierCall::LostItsReply(self.call.lost_call())
    }

    fn is_write(&self) -> bool {
        true
    }

    /// Runs the first call again as a repeat. The copy of `mode` is ignored:
    /// a repeat is always the repeat copy.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, RepeatAnswer> {
        Box::pin(async move { self.call.apply_ref(on, mode.origin).await })
    }

    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, RepeatAnswer> {
        self.call.apply_ref(on, mode.origin)
    }
}

/// The lost call record of a repeat, for a caller that holds only the repeat.
impl From<&Repeat> for LostCallRecord {
    fn from(repeat: &Repeat) -> Self {
        repeat.call.lost_call()
    }
}
