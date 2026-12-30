//! One call of the app without the type of its operation.
//!
//! The steps of a call (the connect, the build and the retry loop of
//! [`repair`](crate::operations::repair)) need little of an operation: a few constants, what a
//! refusal names, one build and one try. They never look into the answer. So they take
//! `&mut dyn AppCall` and are compiled once, and not one time for each operation.
//! [`CallOf`] is the part that each operation has: it keeps the source of the operation, the
//! operation and its answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::calls::app_call::{BuildOfCall, BuiltOperation, OperationSource};
use crate::client_calls::calls::ClientCalls;
use crate::operations::operation::{EarlierCall, OutsideWait, Tried, WaitTry};
use crate::operations::wire::operation::DefaultsFrom;
use crate::operations::{
    CallCopy, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_model::refusal::{RefusalCode, SubjectTarget};
use perennial_core_store::broker::connected::Connected;

/// What a call answers when its last try failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnFailure {
    /// The refusal of the try.
    Refuses,
    /// Success: the call is a progress write
    /// ([`CoreOperation::PROGRESS_WRITE_ANSWER`]), and its failure is only recorded.
    IsNotKept,
}

impl OnFailure {
    /// The success of a progress write that was not kept, as
    /// [`settle`](crate::operations::dispatch::settle) takes it. The answer itself comes from
    /// [`CallOf::into_answer`].
    pub(crate) fn progress(self) -> Option<fn()> {
        match self {
            OnFailure::Refuses => None,
            OnFailure::IsNotKept => Some(|| ()),
        }
    }
}

/// What a call answers on a database that was never installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnNeverInstalled {
    /// The refusal of the connect.
    Refuses,
    /// The answer that its operation states ([`CoreOperation::ANSWER_ON_NEVER_INSTALLED`]).
    Answers,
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
    pub(crate) on_never_installed: OnNeverInstalled,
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
///
/// The methods from [`AppCall::is_write`] on ask the operation, so they come after a build that
/// ended well; before it they panic.
pub(crate) trait AppCall: Send {
    fn facts(&self) -> &'static CallFacts;

    /// [`OperationSource::target`].
    fn target_of_request(&self) -> SubjectTarget;

    /// [`OperationSource::earlier_call`].
    fn earlier_call_of_request(&self) -> EarlierCall;

    /// Builds the operation, as [`OperationSource::build_into`] says. It drops the operation of
    /// an earlier build first.
    fn build<'a>(
        &'a mut self,
        core: &'a ClientCalls,
        connected: &'a Connected,
        defaults: DefaultsFrom,
    ) -> BuildOfCall<'a>;

    /// Takes the answer of a call on a database that was never installed. A call that has none
    /// ([`OnNeverInstalled::Refuses`]) keeps no answer.
    fn answer_as_never_installed(&mut self);

    /// [`CoreOperation::is_write`].
    fn is_write(&self) -> bool;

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

    /// Runs the operation once and gives it up for that: a call that tries again takes
    /// [`AppCall::run_try`], which keeps the operation. After it no step may ask the operation.
    fn run_once<'a>(
        &'a mut self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, Tried<()>>;

    /// Drops the answer of a try whose reply is lost for the caller.
    fn drop_answer(&mut self);
}

/// The operation type of the source `S`.
type OperationOf<S> = <S as OperationSource>::Operation;

/// The answer of the operation that the source `S` gives.
pub(crate) type AnswerOf<S> = <OperationOf<S> as CoreOperation>::Answer;

/// The call of the operation that the source `S` gives.
pub(crate) struct CallOf<S: OperationSource> {
    source: S,
    /// Empty before the first build that ended well.
    operation: Option<S::Operation>,
    answer: Option<AnswerOf<S>>,
}

impl<S: OperationSource> CallOf<S> {
    pub(crate) fn new(source: S) -> Self {
        Self {
            source,
            operation: None,
            answer: None,
        }
    }

    fn operation(&self) -> &S::Operation {
        self.operation
            .as_ref()
            .expect("a call builds its operation before a step asks for it")
    }

    /// The answer of a call that ended well: the one of its last try, or, for a progress write
    /// that was not kept, the answer that its operation states.
    ///
    /// A call of any other operation that ended well with no answer is a defect of the shared
    /// steps, and it panics.
    pub(crate) fn into_answer(self) -> AnswerOf<S> {
        self.answer
            .or_else(|| OperationOf::<S>::PROGRESS_WRITE_ANSWER.map(|answer| answer()))
            .expect("a call that ended well keeps the answer of its last try")
    }
}

impl<O: CoreOperation> CallOf<BuiltOperation<O>> {
    /// The call of `operation`, as it is after its build.
    pub(crate) fn built(operation: O) -> Self {
        Self {
            source: BuiltOperation::given(),
            operation: Some(operation),
            answer: None,
        }
    }
}

impl<S: OperationSource> AppCall for CallOf<S> {
    fn facts(&self) -> &'static CallFacts {
        const {
            &CallFacts {
                call: OperationOf::<S>::CALL,
                refusals: OperationOf::<S>::REFUSALS,
                same_call_again_runs: OperationOf::<S>::SAME_CALL_AGAIN_RUNS,
                on_failure: match OperationOf::<S>::PROGRESS_WRITE_ANSWER {
                    None => OnFailure::Refuses,
                    Some(_) => OnFailure::IsNotKept,
                },
                on_never_installed: match OperationOf::<S>::ANSWER_ON_NEVER_INSTALLED {
                    None => OnNeverInstalled::Refuses,
                    Some(_) => OnNeverInstalled::Answers,
                },
            }
        }
    }

    fn target_of_request(&self) -> SubjectTarget {
        self.source.target()
    }

    fn earlier_call_of_request(&self) -> EarlierCall {
        self.source.earlier_call()
    }

    fn build<'a>(
        &'a mut self,
        core: &'a ClientCalls,
        connected: &'a Connected,
        defaults: DefaultsFrom,
    ) -> BuildOfCall<'a> {
        self.operation = None;
        self.source
            .build_into(core, connected, defaults, &mut self.operation)
    }

    fn answer_as_never_installed(&mut self) {
        self.answer = OperationOf::<S>::ANSWER_ON_NEVER_INSTALLED.map(|answer| answer());
    }

    fn is_write(&self) -> bool {
        self.operation().is_write()
    }

    fn target(&self) -> SubjectTarget {
        self.operation().target()
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.operation().lost_reply()
    }

    fn earlier_call(&self) -> EarlierCall {
        self.operation().earlier_call()
    }

    fn outside_wait(&self) -> OutsideWait {
        self.operation().outside_wait()
    }

    fn run_try<'a>(
        &'a mut self,
        on: &'a Connected,
        mode: CallMode,
        what: TryOf,
    ) -> OperationFuture<'a, Tried<()>> {
        let Self {
            operation, answer, ..
        } = self;
        let operation = operation
            .as_ref()
            .expect("a call builds its operation before its first try");
        match what {
            TryOf::Work => operation.apply_into(on, mode, answer),
            TryOf::Wait(wait_try) => {
                let waited = operation.apply_try_of_wait_ref(on, mode, wait_try);
                Box::pin(async move { Ok(Tried::Answered(waited.await?).keep_in(answer)) })
            }
        }
    }

    fn run_once<'a>(
        &'a mut self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, Tried<()>> {
        self.operation
            .take()
            .expect("a call builds its operation before its one try")
            .apply_once_into(on, mode, &mut self.answer)
    }

    fn drop_answer(&mut self) {
        self.answer = None;
    }
}
