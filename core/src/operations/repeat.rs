//! The operation `Repeat`: repairs a lost reply (v9 `app.repeat`).
//!
//! A call that creates runs, sends a signal or commands keeps its request in
//! the `OutcomeUnknown` text form when its reply is lost. `Repeat` reads that
//! text back into the operation value of the first call and runs it with
//! [`CallCopy::Repeat`]: the call finds its first copy by the pre-assigned ids
//! (sends, starts, reruns), by the request id and its digest (signals) or by
//! the operator command id (commands), and answers what the first copy
//! answered. It never applies a request twice.
//!
//! The answers of a repeat: the stored first answer ([`RepeatAnswer`]), or the
//! refusals of the repeat union: `RepeatRefusedFirstCallNotCommitted` (no
//! record exists and the id window closed), `OutcomeUnknowable` (the record is
//! older than the sweep mark), `OutcomeUnknown` (the repeat's own reply was
//! lost: the same text repairs it again), and the refusals of the first call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod call;

pub use call::{RepeatAnswer, RepeatedCall};

use crate::client::Connected;
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::{
    sealed, CallCopy, CallMode, CallName, CoreOperation, LostCallRecord, LostReplyRepair,
    OperationFuture,
};
use crate::refusal::{Refusal, RefusalCode, SubjectTarget};

/// The repair of a lost call (v9 `repeat`).
#[derive(Debug, Clone)]
pub struct Repeat {
    call: RepeatedCall,
}

impl Repeat {
    /// Reads the text of a lost call into the repeat of its first call.
    ///
    /// The text is the `OutcomeUnknown` text form. A payload that starts with
    /// `{` is a command; any other payload starts with the subtag of its call.
    ///
    /// Errors: `InvalidCall` (`TEXT_FORM_MALFORMED` and its siblings, field
    /// `lost`) for a text that is no `OutcomeUnknown` text form of a repeatable
    /// call, or whose request cannot be built again.
    pub fn of_text(text: &str) -> Result<Self, Refusal> {
        let call = RepeatedCall::of_text(text).map_err(|failure| {
            refusal_at_prepare(
                CallName::Repeat,
                SubjectTarget::NoTarget,
                failure,
                Self::REFUSALS,
            )
        })?;
        Ok(Self { call })
    }

    /// The call that this repeat runs again.
    pub fn call(&self) -> &RepeatedCall {
        &self.call
    }
}

impl sealed::Sealed for Repeat {}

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

    /// Runs the first call again as a repeat. The copy of `mode` is ignored:
    /// a repeat is always the repeat copy.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, RepeatAnswer> {
        let repeat_mode = CallMode {
            origin: mode.origin,
            copy: CallCopy::Repeat,
        };
        Box::pin(async move { self.call.apply(on, repeat_mode).await })
    }
}

/// The lost call record of a repeat, for a caller that holds only the repeat.
impl From<&Repeat> for LostCallRecord {
    fn from(repeat: &Repeat) -> Self {
        repeat.call.lost_call()
    }
}
