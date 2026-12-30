//! One call of the app without the type of its operation.
//!
//! The retry loop ([`repair`](crate::operations::repair)) needs little of an operation: a few
//! constants, what a refusal names, and one try. It never looks into the answer. So it takes
//! `&mut dyn AppCall` and is compiled once, and not one time for each operation.
//! [`CallOf`] is the part that each operation has: it keeps the operation and its answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client::Connected;
use crate::operations::operation::{EarlierCall, OutsideWait, Tried, WaitTry};
use crate::operations::{
    CallCopy, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::{RefusalCode, SubjectTarget};

/// What a call answers when its last try failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnFailure {
    /// The refusal of the try.
    Refuses,
    /// Success: the call is a progress write
    /// ([`CoreOperation::PROGRESS_WRITE_ANSWER`]), and its failure is only recorded.
    IsNotKept,
}

/// The constants of an operation that the shared steps read.
#[derive(Debug)]
pub(crate) struct CallFacts {
    /// [`CoreOperation::CALL`].
    pub(crate) call: CallName,
    /// [`CoreOperation::REFUSALS`].
    pub(crate) refusals: &'static [RefusalCode],
    /// [`CoreOperation::SAME_CALL_AGAIN_RUNS`].
    pub(crate) same_call_again_runs: CallCopy,
    pub(crate) on_failure: OnFailure,
}

/// What one try of a call does.
#[derive(Debug)]
pub(crate) enum TryOf {
    /// The work of the call.
    Work,
    /// One try of an outside wait.
    Wait(WaitTry),
}

/// One call of the app. It keeps its operation, and the answer of the last try that gave one.
pub(crate) trait AppCall: Send {
    fn facts(&self) -> &'static CallFacts;

    /// [`CoreOperation::target`].
    fn target(&self) -> SubjectTarget;

    /// [`CoreOperation::lost_reply`].
    fn lost_reply(&self) -> LostReplyRepair;

    /// [`CoreOperation::earlier_call`].
    fn earlier_call(&self) -> EarlierCall;

    /// [`CoreOperation::outside_wait`].
    fn outside_wait(&self) -> OutsideWait;

    /// Runs the operation once. [`Tried::Answered`]: the call keeps the answer of this try in
    /// the place of any earlier one. After every other end it keeps what it had.
    fn run_try<'a>(
        &'a mut self,
        on: &'a Connected,
        mode: CallMode,
        what: TryOf,
    ) -> OperationFuture<'a, Tried<()>>;

    /// Drops the answer of a try whose reply is lost for the caller.
    fn drop_answer(&mut self);
}

/// The call of the operation `O`.
pub(crate) struct CallOf<O: CoreOperation> {
    operation: O,
    answer: Option<O::Answer>,
}

impl<O: CoreOperation> CallOf<O> {
    pub(crate) fn new(operation: O) -> Self {
        Self {
            operation,
            answer: None,
        }
    }

    /// The answer of a call that ended well: the one of its last try, or, for a progress write
    /// that was not kept, the answer that its operation states.
    ///
    /// A call of any other operation that ended well with no answer is a defect of the shared
    /// steps, and it panics.
    pub(crate) fn into_answer(self) -> O::Answer {
        self.answer
            .or_else(|| O::PROGRESS_WRITE_ANSWER.map(|answer| answer()))
            .expect("a call that ended well keeps the answer of its last try")
    }
}

impl<O: CoreOperation> AppCall for CallOf<O> {
    fn facts(&self) -> &'static CallFacts {
        const {
            &CallFacts {
                call: O::CALL,
                refusals: O::REFUSALS,
                same_call_again_runs: O::SAME_CALL_AGAIN_RUNS,
                on_failure: match O::PROGRESS_WRITE_ANSWER {
                    None => OnFailure::Refuses,
                    Some(_) => OnFailure::IsNotKept,
                },
            }
        }
    }

    fn target(&self) -> SubjectTarget {
        self.operation.target()
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.operation.lost_reply()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.operation.earlier_call()
    }

    fn outside_wait(&self) -> OutsideWait {
        self.operation.outside_wait()
    }

    fn run_try<'a>(
        &'a mut self,
        on: &'a Connected,
        mode: CallMode,
        what: TryOf,
    ) -> OperationFuture<'a, Tried<()>> {
        let Self { operation, answer } = self;
        match what {
            TryOf::Work => operation.apply_into(on, mode, answer),
            TryOf::Wait(wait_try) => {
                let waited = operation.apply_try_of_wait_ref(on, mode, wait_try);
                Box::pin(async move { Ok(Tried::Answered(waited.await?).keep_in(answer)) })
            }
        }
    }

    fn drop_answer(&mut self) {
        self.answer = None;
    }
}
