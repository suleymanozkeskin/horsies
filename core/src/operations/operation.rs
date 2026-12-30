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
use std::time::Duration;

use crate::broker::good_reads::GoodReads;
use crate::client::Connected;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::{CallCopy, CallMode, CallName, LostCallRecord, LostReplyRepair};
use crate::refusal::{Failure, Refusal, RefusalCode, SubjectTarget};

/// The seal of the operation traits: only the core implements them.
pub(crate) mod sealed {
    /// A type that the core made into an operation.
    pub trait Sealed {}
}

/// Whether the request of a call names an earlier call that may have written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EarlierCall {
    /// The request names no earlier call.
    NoneNamed,
    /// The request repeats a call whose reply was lost: that call may have
    /// committed. The record answers a repeat that learns nothing about it.
    LostItsReply(LostCallRecord),
}

/// Whether a call waits outside a run for a fact that comes later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutsideWait {
    /// The call works and answers.
    NotAWait,
    /// The call waits at most this long, from the start of the call.
    AtMost(Duration),
}

/// One try of an outside wait. The call has one bound and one note of its good
/// reads; each try gets what is left of the bound.
#[derive(Debug, Clone)]
pub struct WaitTry {
    /// The longest wait of this try. Zero reads once.
    pub left: Duration,
    /// Where the try notes each read that answered.
    pub good_reads: GoodReads,
}

impl WaitTry {
    /// The one try of a wait of `length` that nobody tries again.
    pub fn alone(length: Duration) -> Self {
        Self {
            left: length,
            good_reads: GoodReads::default(),
        }
    }
}

/// The future of an operation: its answer, or the failure that ended it.
pub type OperationFuture<'a, A> = Pin<Box<dyn Future<Output = Result<A, Failure>> + Send + 'a>>;

/// What one try of an operation gave to a call that can build its operation again
/// ([`CoreOperation::apply_once_into`]).
#[derive(Debug)]
pub enum Tried<A> {
    /// The answer of the call.
    Answered(A),
    /// The try wrote nothing, and this value must not run again. Its maker filled the
    /// options that the call left out from what the process remembers of the registry,
    /// and the registry gives other options now. No copy of the value is written or can
    /// be. The call builds its operation again, with a read of the registry, and runs
    /// that value as a new first copy with its own lost call record.
    BuildAgain,
}

impl<A> Tried<A> {
    /// Moves the answer into `place`, and tells how the try ended. A try that asks for a new
    /// build leaves `place` as it is.
    pub fn keep_in(self, place: &mut Option<A>) -> Tried<()> {
        match self {
            Tried::Answered(answer) => {
                *place = Some(answer);
                Tried::Answered(())
            }
            Tried::BuildAgain => Tried::BuildAgain,
        }
    }
}

/// One call of the public API as a typed value. Sealed: only the core
/// implements it.
pub trait CoreOperation: sealed::Sealed + Clone + Send + Sync + Sized + 'static {
    /// The call name: the subject of a refusal, the key of a lost reply and
    /// of a crash point.
    const CALL: CallName;

    /// The refusal codes that this operation can answer: its v9 union. A
    /// refusal outside it is a defect that `dispatch` raises.
    const REFUSALS: &'static [RefusalCode];

    /// The success answer.
    type Answer: Send + 'static;

    /// The answer of a progress write that failed or lost its reply: `Some`
    /// for a call whose only job is to report progress (`attempt.output.write`,
    /// `attempt.publish`), `None` for every other call.
    ///
    /// `dispatch` records the failure of such a call (a log record with the
    /// subject and the cause) and answers this value: the failure of a
    /// progress write never ends a run and gives the caller no outcome. A
    /// refusal of class `InvalidCall` (a defect of the code) and a defect are
    /// not recorded: they come back as they are.
    const PROGRESS_WRITE_ANSWER: Option<fn() -> Self::Answer> = None;

    /// The answer of a call on a database that was never installed (no schema
    /// `perennial`, or an empty one): `Some` for a call whose answer is the same
    /// as on an installed database with no row to read (`ops.replay_test`),
    /// `None` for every other call, which is refused with
    /// `DATABASE_SCHEMA_OBJECT_MISSING`.
    const ANSWER_ON_NEVER_INSTALLED: Option<fn() -> Self::Answer> = None;

    /// The copy that the in-call repair runs after a lost reply that the same
    /// call repairs (`RetryCondition::SameCallAgain`): the first copy for a
    /// call that finds the lost copy by its key in every state of the run.
    /// The repeat copy for a call whose key can name another run, or an ended
    /// one, by then: the repeat finds the lost copy by the ids of the call.
    const SAME_CALL_AGAIN_RUNS: CallCopy = CallCopy::First;

    /// The run or the registered name that a refusal names.
    fn target(&self) -> SubjectTarget;

    /// How a lost reply of this value is repaired.
    fn lost_reply(&self) -> LostReplyRepair;

    /// The earlier call that this value names. While it is unsettled, a fault
    /// of the database is no answer of the call: the caller would read that
    /// nothing was written.
    fn earlier_call(&self) -> EarlierCall {
        EarlierCall::NoneNamed
    }

    /// Whether a client close must wait for this call (`true` for writes,
    /// `false` for read-only calls). Operations with a [`LostReplyRepair::Repeat`]
    /// record override this to return `true` without cloning their record.
    fn is_write(&self) -> bool {
        !matches!(self.lost_reply(), LostReplyRepair::ReadOnly)
    }

    /// Runs the operation. It checks no guard, applies no test fault and
    /// builds no subject: `dispatch` does.
    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer>;

    /// Borrows `self` to run one try without cloning payloads across retries.
    /// Payload-bearing operations override this; the default clones and delegates
    /// to [`CoreOperation::apply`].
    fn apply_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, Self::Answer> {
        self.clone().apply(on, mode)
    }

    /// Runs the operation as [`CoreOperation::apply`] does, for a call that can
    /// build its operation again from its request.
    ///
    /// One call is made with one set of options: every copy of it writes these
    /// or nothing, and its lost call record names them. So a value that was
    /// made with options that the process remembers of the registry takes no
    /// other options when the registry gives other ones. It writes nothing and
    /// answers [`Tried::BuildAgain`], and the call builds a new value. Only such
    /// a value gives that answer; the default never does.
    ///
    /// The answer goes into `answer`, so the future does not name its type. A try that gives
    /// no answer leaves `answer` as it is.
    fn apply_once_into<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<Self::Answer>,
    ) -> OperationFuture<'a, Tried<()>> {
        let applied = self.apply(on, mode);
        Box::pin(async move { Ok(Tried::Answered(applied.await?).keep_in(answer)) })
    }

    /// Borrowed counterpart of [`CoreOperation::apply_once_into`].
    fn apply_into<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
        answer: &'a mut Option<Self::Answer>,
    ) -> OperationFuture<'a, Tried<()>> {
        let applied = self.apply_ref(on, mode);
        Box::pin(async move { Ok(Tried::Answered(applied.await?).keep_in(answer)) })
    }

    /// Whether this value is an outside wait, with its bound.
    fn outside_wait(&self) -> OutsideWait {
        OutsideWait::NotAWait
    }

    /// Runs one try of an outside wait as `wait_try` says. A call that is no
    /// wait ([`OutsideWait::NotAWait`]) runs as [`CoreOperation::apply`] does.
    fn apply_try_of_wait<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
        _wait_try: WaitTry,
    ) -> OperationFuture<'a, Self::Answer> {
        self.apply(on, mode)
    }

    /// Borrowed counterpart of [`CoreOperation::apply_try_of_wait`].
    fn apply_try_of_wait_ref<'a>(
        &'a self,
        on: &'a Connected,
        mode: CallMode,
        wait_try: WaitTry,
    ) -> OperationFuture<'a, Self::Answer> {
        self.clone().apply_try_of_wait(on, mode, wait_try)
    }
}

/// An operation that waits for nothing: the operations of `attempt.app` and
/// the attempt writes. Only these run through an
/// [`AttemptHandle`](crate::client::AttemptHandle).
pub trait NoWaitOperation: CoreOperation {}

/// An operation that only an attempt has (`attempt.output.write`,
/// `attempt.publish`, `attempt.read_published`). Its value is its own
/// request: on an attempt of a task child, the value crosses the relay as
/// that request. Sealed: only the core implements it.
pub trait AttemptOwnOperation: NoWaitOperation {
    /// How this value reaches the worker parent when the attempt that runs it
    /// is in a task child. It only describes the value: it sends nothing.
    fn relayed_call(&self) -> RelayedCall<Self::Answer>;
}

/// A call of an attempt over the relay: its wire form, and the reader of its
/// reply.
pub struct RelayedCall<A> {
    /// The wire form of the request.
    pub call: WireCall,
    /// Reads the answer, or the refusal, from the reply of the parent.
    pub read: RelayAnswerReader<A>,
}

/// Reads the answer of a relayed call from the reply of the worker parent.
///
/// Errors: the refusal of the call. An answer that does not read is a
/// defect, raised.
pub type RelayAnswerReader<A> = fn(WireReply) -> Result<A, Refusal>;
