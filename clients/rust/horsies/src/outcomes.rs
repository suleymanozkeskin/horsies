//! Outcomes: the answers on the `Ok` side and the failed facts on the `Err` side, one exact set per call.
//!
//! - An answer is on `Ok`. A call with more than one answer gives a `#[must_use]` answer enum: [`KeyedSent`],
//!   [`WaitAnswer`], [`ReplyWaitAnswer`], [`PublishedAnswer`], [`ScheduleCreateAnswer`], [`ReplayAnswer`],
//!   [`CommandApplied`], ... So `Err(_)` merges failures only, and `?` never passes an answer on.
//! - A write has three facts: it happened (`Ok`), it did not happen (`Not…(reason)`), it may have happened
//!   (`Maybe…`). They are the variants of one `Err` enum per verb, generic over the reason set `N` and the reason of
//!   the maybe `M`, so a call fixes its exact set (`SendError<R>` for `send`, `SendError<R, RepeatSendReason,
//!   MaybeReason>` for a repeat, `SendError<R, HeldNewRunReason, OutcomeUnknowable>` for the apply of a held send).
//! - An outcome enum is not a [`Reason`]: no shared base joins an answer and a failure.
//! - Every outcome is a `Result`, and `Result` is `#[must_use]`: with `unused_must_use = "deny"` an outcome that the
//!   code never looks at fails the build.
//!
//! The answer enums of a call with more than one answer are named `<Call>Answer` (v10 decision), except the keyed
//! answers `KeyedSent`, `KeyedStarted`, `KeyedRerun` (decided names), `CommandApplied` and `CallAnswer` (v9 names) and
//! `SignaledOrStarted` (the fact of its verb).

use std::fmt;
use std::marker::PhantomData;

use crate::definitions::HorsiesError;
use crate::code_sets::*;
use crate::reasons::*;
use crate::runs::{
    DurableRunRef, EncodedError, EncodedValue, GraphRunRef, OutputChunk, RunEndKind, RunRef, Seen,
    TaskRunRef, TaskRunStateCode, Timestamp, WorkflowRunId, WorkflowRunStateCode,
};
use crate::sealed::Sealed;

/// `Display` and `Error` of a failure enum: the variant name, then the text of its reason (`NotSent: SEND_...: detail`).
/// `$reason` is an expression over the payload that gives a value with `Display`.
macro_rules! failure_display {
    ($name:ident < $($param:ident),* > { $($variant:ident($payload:ident) => $reason:expr),+ $(,)? } where $($bound:tt)*) => {
        impl<$($param),*> fmt::Display for $name<$($param),*> where $($bound)* {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $(Self::$variant($payload) => write!(f, "{}: {}", stringify!($variant), $reason),)+
                }
            }
        }
        impl<$($param),*> std::error::Error for $name<$($param),*> where $($bound)* {}
    };
}

// ---------------------------------------------------------------------------------------------------------------------
// send, send_keyed, start, start_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// A send committed. `already_sent`: the key named a run of an earlier, equal send; this call wrote nothing.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Sent<R> {
    pub run: R,
    pub already_sent: bool,
}

/// A start committed. `already_started`: the key named a run of an earlier, equal start; this call wrote nothing.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Started<R> {
    pub run: R,
    pub already_started: bool,
}

/// (keyed calls only) The key names a run made from another request; `run` is that run. An answer, not a reason.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyConflict<R> {
    pub run: R,
}

/// The answer of `send_keyed`: the send happened, or the key names a run of another request.
#[derive(Debug, Clone)]
#[must_use = "a keyed send answers Sent or KeyConflict"]
pub enum KeyedSent<R> {
    Sent(Sent<R>),
    KeyConflict(KeyConflict<R>),
}

/// The answer of `start_keyed`: the start happened, or the key names a run of another request.
#[derive(Debug, Clone)]
#[must_use = "a keyed start answers Started or KeyConflict"]
pub enum KeyedStarted<R> {
    Started(Started<R>),
    KeyConflict(KeyConflict<R>),
}

/// A send may have committed: its reply was lost and `give_up_after` ran out. `run`: the run that it has if it
/// exists. `reason` is [`LostReply`] (its `retry()`: `SameCallAgain` with a key, `OnlyAsRepeat` without); a
/// `repeat` gives [`MaybeReason`]; the apply of a held call gives [`OutcomeUnknowable`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeSent<R, M = LostReply> {
    pub run: R,
    pub reason: M,
}

/// A start may have committed. The same as [`MaybeSent`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeStarted<R, M = LostReply> {
    pub run: R,
    pub reason: M,
}

/// The other facts of a send: `NotSent` (nothing was sent; `N` is the call's reason set) or `MaybeSent`.
#[derive(Debug, Clone)]
pub enum SendError<R, N = SendReason, M = LostReply> {
    NotSent(N),
    MaybeSent(MaybeSent<R, M>),
}

/// The other facts of a start: `NotStarted` or `MaybeStarted`.
#[derive(Debug, Clone)]
pub enum StartError<R, N = StartReason, M = LostReply> {
    NotStarted(N),
    MaybeStarted(MaybeStarted<R, M>),
}

failure_display!(SendError<R, N, M> { NotSent(reason) => reason, MaybeSent(maybe) => &maybe.reason } where R: fmt::Debug, N: Reason, M: Reason);
failure_display!(StartError<R, N, M> { NotStarted(reason) => reason, MaybeStarted(maybe) => &maybe.reason } where R: fmt::Debug, N: Reason, M: Reason);

// ---------------------------------------------------------------------------------------------------------------------
// Batches: an unkeyed batch and a keyed batch are two calls, so a keyed item never reaches `send_batch`.
// ---------------------------------------------------------------------------------------------------------------------

/// Every item of a send batch committed in one transaction: one answer per item, in input order.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchSent<R> {
    pub answers: Vec<Sent<R>>,
}

/// Every item of a start batch committed in one transaction: one answer per item, in input order.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchStarted<R> {
    pub answers: Vec<Started<R>>,
}

/// A send batch may have committed. `runs`: the runs that it has if it committed, in input order. A batch has its
/// own maybe, so `repeat` tells it from a single send by type.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeBatchSent<R, M = LostReply> {
    pub runs: Vec<R>,
    pub reason: M,
}

/// A start batch may have committed. The same as [`MaybeBatchSent`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeBatchStarted<R, M = LostReply> {
    pub runs: Vec<R>,
    pub reason: M,
}

/// The other facts of a send batch. A key conflict of one item is the reason `BatchItemKeyConflict`: the batch
/// wrote nothing.
#[derive(Debug, Clone)]
pub enum BatchSendError<R, N = BatchSendReason, M = LostReply> {
    NotSent(N),
    MaybeBatchSent(MaybeBatchSent<R, M>),
}

/// The other facts of a start batch.
#[derive(Debug, Clone)]
pub enum BatchStartError<R, N = BatchStartReason, M = LostReply> {
    NotStarted(N),
    MaybeBatchStarted(MaybeBatchStarted<R, M>),
}

failure_display!(BatchSendError<R, N, M> { NotSent(reason) => reason, MaybeBatchSent(maybe) => &maybe.reason } where R: fmt::Debug, N: Reason, M: Reason);
failure_display!(BatchStartError<R, N, M> { NotStarted(reason) => reason, MaybeBatchStarted(maybe) => &maybe.reason } where R: fmt::Debug, N: Reason, M: Reason);

// ---------------------------------------------------------------------------------------------------------------------
// signal, signal_or_start
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignalDelivery {
    /// A waiting step of the run took the signal.
    Delivered,
    /// The run keeps the signal in its buffer until a wait takes it.
    Buffered,
    /// The run holds a signal with this dedup key and payload; this call wrote nothing.
    Duplicate,
}

/// A signal committed. `R` is the reply type (`Infallible`: no reply; `wait_reply` takes only a reply type that
/// crosses the wire). `buffered`: the count of buffered signals of this name when `delivery` is `Buffered`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Signaled<R> {
    pub run: WorkflowRunId,
    pub delivery: SignalDelivery,
    pub buffered: Option<u32>,
    pub(crate) sent: horsies_core::operations::reads::SentSignalRef,
    pub(crate) receiver_retention: horsies_core::operations::wire::families::sends::values::RetentionWire,
    pub(crate) reply: PhantomData<fn() -> R>,
}

impl<R> Signaled<R> {
    pub(crate) fn of_core(
        sent: horsies_core::operations::reads::SentSignalRef,
        delivery: SignalDelivery,
        buffered: Option<u32>,
        receiver_retention: horsies_core::operations::wire::families::sends::values::RetentionWire,
    ) -> Signaled<R> {
        Signaled {
            run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(sent.receiver.workflow_run_id)),
            delivery,
            buffered,
            sent,
            receiver_retention,
            reply: PhantomData,
        }
    }
}

/// A signal may have committed. `reason.retry()`: `SameCallAgain` with a dedup key, `OnlyAsRepeat` without.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeSignaled<R, M = LostReply> {
    pub run: WorkflowRunId,
    pub reason: M,
    pub(crate) reply: PhantomData<fn() -> R>,
}

/// The other facts of `signal`: `NotSignaled` (an ended run gives `RunAlreadyEnded`) or `MaybeSignaled`.
#[derive(Debug, Clone)]
pub enum SignalError<R, N = SignalReason, M = LostReply> {
    NotSignaled(N),
    MaybeSignaled(MaybeSignaled<R, M>),
}

failure_display!(SignalError<R, N, M> { NotSignaled(reason) => reason, MaybeSignaled(maybe) => &maybe.reason } where N: Reason, M: Reason, R: fmt::Debug);

/// The key named an open run; the signal went to it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignaledOpenRun<W, R> {
    pub run: W,
    pub sent: Signaled<R>,
}

/// No open run had the key; a new run started with the key and the signal.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StartedWithSignal<W, R> {
    pub run: W,
    pub sent: Signaled<R>,
}

/// The answer of `signal_or_start` (always keyed): two facts of the write, and the key conflict.
#[derive(Debug, Clone)]
#[must_use = "signal_or_start answers SignaledOpenRun, StartedWithSignal or KeyConflict"]
pub enum SignaledOrStarted<W, R> {
    SignaledOpenRun(SignaledOpenRun<W, R>),
    StartedWithSignal(StartedWithSignal<W, R>),
    KeyConflict(KeyConflict<W>),
}

/// `signal_or_start` may have committed. `run`: the run that a start would make. The key makes the same call again
/// safe.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeSignaledOrStarted<W, R, M = LostReply<RepairBySameCall>> {
    pub run: W,
    pub reason: M,
    pub(crate) reply: PhantomData<fn() -> R>,
}

/// The other facts of `signal_or_start`.
#[derive(Debug, Clone)]
pub enum SignalOrStartError<W, R, N = SignalOrStartReason, M = LostReply<RepairBySameCall>> {
    NotSignaledOrStarted(N),
    MaybeSignaledOrStarted(MaybeSignaledOrStarted<W, R, M>),
}

failure_display!(SignalOrStartError<W, R, N, M> { NotSignaledOrStarted(reason) => reason, MaybeSignaledOrStarted(maybe) => &maybe.reason } where W: fmt::Debug, R: fmt::Debug, N: Reason, M: Reason);

// ---------------------------------------------------------------------------------------------------------------------
// rerun, rerun_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// A rerun committed: `run` is the new run. `already_rerun`: the key named an earlier, equal rerun.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Rerun<R> {
    pub run: R,
    pub already_rerun: bool,
}

/// The answer of `rerun_keyed`: the rerun happened, or the key names a run of another request.
#[derive(Debug, Clone)]
#[must_use = "a keyed rerun answers Rerun or KeyConflict"]
pub enum KeyedRerun<R> {
    Rerun(Rerun<R>),
    KeyConflict(KeyConflict<R>),
}

/// A rerun may have committed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeRerun<R, M = LostReply> {
    pub run: R,
    pub reason: M,
}

/// The other facts of a rerun. `N`: `TaskRerunReason` or `WorkflowRerunReason` (the run kind of the source).
#[derive(Debug, Clone)]
pub enum RerunError<R, N, M = LostReply> {
    NotRerun(N),
    MaybeRerun(MaybeRerun<R, M>),
}

failure_display!(RerunError<R, N, M> { NotRerun(reason) => reason, MaybeRerun(maybe) => &maybe.reason } where R: fmt::Debug, N: Reason, M: Reason);

// ---------------------------------------------------------------------------------------------------------------------
// repeat and the stored text of a lost call
// ---------------------------------------------------------------------------------------------------------------------

/// A `Maybe…` that `app.repeat(maybe)` takes: the maybe of a write whose reply was lost ([`LostReply`]). The repair
/// answers with the names of its call: a repeat of a `MaybeSent` answers `Sent`, `NotSent` or `MaybeSent`.
///
/// `repeat` is the repair of a write with no key (`OnlyAsRepeat`). A write with a key (`SameCallAgain`: a key, a
/// dedup key, a schedule name, a command) is repaired by the same call again.
pub trait Repeatable: Sealed + crate::run_ops::RepeatOps<<Self as Repeatable>::Outcome> {
    type Outcome;
}

impl<R, M> Sealed for MaybeSent<R, M> {}
impl<R: RunRef> Repeatable for MaybeSent<R, LostReply> {
    type Outcome = Result<Sent<R>, SendError<R, RepeatSendReason, MaybeReason>>;
}
impl<R, M> Sealed for MaybeBatchSent<R, M> {}
impl<R: RunRef> Repeatable for MaybeBatchSent<R, LostReply> {
    type Outcome = Result<BatchSent<R>, BatchSendError<R, RepeatBatchSendReason, MaybeReason>>;
}
impl<R, M> Sealed for MaybeStarted<R, M> {}
impl<R: RunRef> Repeatable for MaybeStarted<R, LostReply> {
    type Outcome = Result<Started<R>, StartError<R, RepeatStartReason, MaybeReason>>;
}
impl<R, M> Sealed for MaybeBatchStarted<R, M> {}
impl<R: RunRef> Repeatable for MaybeBatchStarted<R, LostReply> {
    type Outcome = Result<BatchStarted<R>, BatchStartError<R, RepeatBatchStartReason, MaybeReason>>;
}
impl<R, M> Sealed for MaybeSignaled<R, M> {}
impl<R: Send + 'static> Repeatable for MaybeSignaled<R, LostReply> {
    type Outcome = Result<Signaled<R>, SignalError<R, RepeatSignalReason, MaybeReason>>;
}
impl<R, M> Sealed for MaybeRerun<R, M> {}
impl<R: RunRef> Repeatable for MaybeRerun<R, LostReply> {
    type Outcome = Result<Rerun<R>, RerunError<R, R::RepeatRerunReason, MaybeReason>>;
}

macro_rules! lost_text {
    ($($name:ident < $($param:ident),* >),* $(,)?) => {$(
        impl<$($param),*> $name<$($param),*, LostReply> {
            /// The text to store for a later `repeat`. It holds the request's input: store it as private data.
            pub fn to_text(&self) -> String {
                match self.reason.lost_text() {
                    Some(text) => text.to_owned(),
                    None => crate::link::defect(
                        "to_text".to_owned(),
                        "a lost call that repeat can repair always carries the text of the core".to_owned(),
                    ),
                }
            }
        }
    )*};
}

lost_text!(MaybeSent<R>, MaybeBatchSent<R>, MaybeStarted<R>, MaybeBatchStarted<R>, MaybeSignaled<R>, MaybeRerun<R>);

impl<W, R> MaybeSignaledOrStarted<W, R, LostReply<RepairBySameCall>> {
    /// The text of the lost call, for a log line. The key makes the same call again the repair.
    pub fn to_text(&self) -> String {
        self.reason.to_string()
    }
}

/// A task run ref whose values stay encoded.
pub type EncodedTaskRunRef = TaskRunRef<EncodedValue, EncodedValue, EncodedError>;
/// A durable-function run ref whose values stay encoded.
pub type EncodedDurableRunRef = DurableRunRef<EncodedValue, EncodedValue, EncodedError>;
/// A graph run ref whose values stay encoded.
pub type EncodedGraphRunRef = GraphRunRef<EncodedValue, EncodedValue>;

/// A stored lost call read back by [`parse_lost_call`], with its values encoded: one variant per repeatable write.
#[derive(Debug, Clone)]
pub enum LostCall {
    Send(MaybeSent<EncodedTaskRunRef>),
    SendBatch(MaybeBatchSent<EncodedTaskRunRef>),
    StartDurable(MaybeStarted<EncodedDurableRunRef>),
    StartGraph(MaybeStarted<EncodedGraphRunRef>),
    StartBatchDurable(MaybeBatchStarted<EncodedDurableRunRef>),
    StartBatchGraph(MaybeBatchStarted<EncodedGraphRunRef>),
    Signal(MaybeSignaled<EncodedValue>),
    RerunTask(MaybeRerun<EncodedTaskRunRef>),
    RerunDurable(MaybeRerun<EncodedDurableRunRef>),
    RerunGraph(MaybeRerun<EncodedGraphRunRef>),
}

/// Reads the stored text of any lost call that `repeat` takes (`maybe.to_text()`), its values encoded. A send or a
/// start of a known definition reads typed with `Task::parse_lost_send` or `DurableFunction::parse_lost_start`.
pub fn parse_lost_call(text: &str) -> Result<LostCall, InvalidCall<ParseInvalid>> {
    crate::lost_parse::parse_lost_encoded(text)
}

// ---------------------------------------------------------------------------------------------------------------------
// In a caller transaction: the commit of the caller decides, so there is no `Maybe…`
// ---------------------------------------------------------------------------------------------------------------------

/// A send written in the caller's transaction. The run exists if and only if that transaction commits.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SentOnCommit<R> {
    pub run: R,
}

/// A send batch written in the caller's transaction: the runs of every item, in input order.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchSentOnCommit<R> {
    pub runs: Vec<R>,
}

/// A rerun written in the caller's transaction. The run exists if and only if that transaction commits.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RerunOnCommit<R> {
    pub run: R,
}

/// A held call: a call that horsies applies after the caller's commit. Each held verb has its own deferred-call
/// type, and `app.call_answer(&call)` gives that verb's answers only: `Answer` when the apply happened, `Failure`
/// (the not and maybe facts of the apply) when it did not. `to_string()` gives the text to store;
/// [`DeferredCall::parse`] reads it back. Sealed: only horsies makes a held call.
// v10 decision (lead 2026-12-16, step 1 (2)): one deferred-call type per held verb; `parse` gives their closed union.
pub trait HeldCall: held_call_seal::Sealed + fmt::Display {
    /// The answer of the apply.
    type Answer;
    /// The not and maybe facts of the apply.
    type Failure;
}

mod held_call_seal {
    pub trait Sealed {}
}

/// A deferred-call type: the stored id, `Display` (the text to store) and the seal. Its `HeldCall` impl is written
/// below it.
macro_rules! deferred_call {
    ($name:ident<$($param:ident),+>) => {
        #[derive(Debug, Clone)]
        pub struct $name<$($param),+> {
            id: String,
            types: PhantomData<fn() -> ($($param,)+)>,
        }

        impl<$($param),+> fmt::Display for $name<$($param),+> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.id)
            }
        }

        impl<$($param),+> held_call_seal::Sealed for $name<$($param),+> {}

        impl<$($param),+> $name<$($param),+> {
            /// The held call of the text that the core gave for it.
            pub(crate) fn of_text(id: String) -> Self {
                Self { id, types: PhantomData }
            }
        }
    };
}

deferred_call!(DeferredSend<R>);
deferred_call!(DeferredSendKeyed<R>);
deferred_call!(DeferredSendBatch<R>);
deferred_call!(DeferredSendBatchKeyed<R>);
deferred_call!(DeferredStart<R>);
deferred_call!(DeferredStartKeyed<R>);
deferred_call!(DeferredStartBatch<R>);
deferred_call!(DeferredStartBatchKeyed<R>);
deferred_call!(DeferredSignal<R>);
deferred_call!(DeferredSignalOrStart<W, R>);
deferred_call!(DeferredRerun<R>);
deferred_call!(DeferredRerunKeyed<R>);

/// A held send with no key (a send in an outbox transaction).
impl<R> HeldCall for DeferredSend<R> {
    type Answer = Sent<R>;
    type Failure = SendError<R, HeldNewRunReason, OutcomeUnknowable>;
}

/// A held keyed send.
impl<R> HeldCall for DeferredSendKeyed<R> {
    type Answer = KeyedSent<R>;
    type Failure = SendError<R, HeldNewRunReason, OutcomeUnknowable>;
}

/// A held send batch with no keys (in an outbox transaction).
impl<R> HeldCall for DeferredSendBatch<R> {
    type Answer = BatchSent<R>;
    type Failure = BatchSendError<R, HeldBatchReason, OutcomeUnknowable>;
}

/// A held keyed send batch.
impl<R> HeldCall for DeferredSendBatchKeyed<R> {
    type Answer = BatchSent<R>;
    type Failure = BatchSendError<R, HeldKeyedBatchReason, OutcomeUnknowable>;
}

/// A held start with no key.
impl<R> HeldCall for DeferredStart<R> {
    type Answer = Started<R>;
    type Failure = StartError<R, HeldNewRunReason, OutcomeUnknowable>;
}

/// A held keyed start.
impl<R> HeldCall for DeferredStartKeyed<R> {
    type Answer = KeyedStarted<R>;
    type Failure = StartError<R, HeldNewRunReason, OutcomeUnknowable>;
}

/// A held start batch with no keys.
impl<R> HeldCall for DeferredStartBatch<R> {
    type Answer = BatchStarted<R>;
    type Failure = BatchStartError<R, HeldBatchReason, OutcomeUnknowable>;
}

/// A held keyed start batch.
impl<R> HeldCall for DeferredStartBatchKeyed<R> {
    type Answer = BatchStarted<R>;
    type Failure = BatchStartError<R, HeldKeyedBatchReason, OutcomeUnknowable>;
}

/// A held signal. `R`: the reply type of the signal.
impl<R> HeldCall for DeferredSignal<R> {
    type Answer = Signaled<R>;
    type Failure = SignalError<R, HeldSignalReason, OutcomeUnknowable>;
}

/// A held `signal_or_start`. `W`: the run ref of the workflow; `R`: the reply type of the signal.
impl<W, R> HeldCall for DeferredSignalOrStart<W, R> {
    type Answer = SignaledOrStarted<W, R>;
    type Failure = SignalOrStartError<W, R, HeldSignalOrStartReason, OutcomeUnknowable>;
}

/// A held rerun with no key (in an outbox transaction).
impl<R> HeldCall for DeferredRerun<R> {
    type Answer = Rerun<R>;
    type Failure = RerunError<R, HeldRerunReason, OutcomeUnknowable>;
}

/// A held keyed rerun.
impl<R> HeldCall for DeferredRerunKeyed<R> {
    type Answer = KeyedRerun<R>;
    type Failure = RerunError<R, HeldRerunReason, OutcomeUnknowable>;
}

/// A workflow run ref of either form, with its values left encoded: the answer of `app.workflow_run(&id)`, and the
/// run of a parsed held start.
#[derive(Debug, Clone)]
pub enum EncodedWorkflowRunRef {
    DurableFunction(EncodedDurableRunRef),
    Graph(EncodedGraphRunRef),
}

impl EncodedWorkflowRunRef {
    /// The id of the run, whatever its form.
    pub fn id(&self) -> &WorkflowRunId {
        match self {
            EncodedWorkflowRunRef::DurableFunction(run) => run.id(),
            EncodedWorkflowRunRef::Graph(run) => run.id(),
        }
    }
}

/// A stored held call read back by [`DeferredCall::parse`], with its values encoded: one variant per held verb (a
/// rerun by the kind of its source run). `app.call_answer(&call)` on the inner value gives that verb's answers.
#[derive(Debug, Clone)]
pub enum DeferredCall {
    Send(DeferredSend<EncodedTaskRunRef>),
    SendKeyed(DeferredSendKeyed<EncodedTaskRunRef>),
    SendBatch(DeferredSendBatch<EncodedTaskRunRef>),
    SendBatchKeyed(DeferredSendBatchKeyed<EncodedTaskRunRef>),
    Start(DeferredStart<EncodedWorkflowRunRef>),
    StartKeyed(DeferredStartKeyed<EncodedWorkflowRunRef>),
    StartBatch(DeferredStartBatch<EncodedWorkflowRunRef>),
    StartBatchKeyed(DeferredStartBatchKeyed<EncodedWorkflowRunRef>),
    Signal(DeferredSignal<EncodedValue>),
    SignalOrStart(DeferredSignalOrStart<EncodedWorkflowRunRef, EncodedValue>),
    RerunTask(DeferredRerun<EncodedTaskRunRef>),
    RerunWorkflow(DeferredRerun<EncodedWorkflowRunRef>),
    RerunKeyedTask(DeferredRerunKeyed<EncodedTaskRunRef>),
    RerunKeyedWorkflow(DeferredRerunKeyed<EncodedWorkflowRunRef>),
}

impl DeferredCall {
    /// Reads a stored held call; its values stay encoded. Refuses `TextFormMalformed`, `TextOfAnotherKind`,
    /// `TextFromNewerFormat`, `CallOfAnotherDatabase`.
    pub fn parse(text: &str) -> Result<DeferredCall, InvalidCall<ParseDeferredInvalid>> {
        if let Err(error) = horsies_core::operations::caller::DeferredCallRecord::parse(text) {
            return match crate::link::invalid_text(&error).narrow::<ParseDeferredInvalid>() {
                Ok(narrow) => Err(narrow),
                Err(other) => crate::link::defect(
                    "parse".to_owned(),
                    format!("the core refused a held call text with the code {:?}, which parse does not list", other.code),
                ),
            };
        }
        // WAITS FOR CORE (the verb of a held call text): the stored text names the kind of the command but not
        // whether the call was keyed or unkeyed, so the closed union of held verbs cannot be chosen from it.
        crate::link::defect(
            "parse".to_owned(),
            "a valid held call text names no keyed or unkeyed verb yet (waits for the core)".to_owned(),
        )
    }
}

/// A held send: horsies applies it after the commit. `run` is its pre-assigned run; `call` reads the apply.
/// `D`: `DeferredSend<R>`, or `DeferredSendKeyed<R>` for a keyed send.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SendHeld<R, D = DeferredSend<R>> {
    pub run: R,
    pub call: D,
}

/// A held start: horsies applies it after the commit. `D`: `DeferredStart<R>`, or `DeferredStartKeyed<R>` for a
/// keyed start.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StartHeld<R, D = DeferredStart<R>> {
    pub run: R,
    pub call: D,
}

/// A held send batch: the pre-assigned runs of every item, in input order. `D`: `DeferredSendBatch<R>`, or
/// `DeferredSendBatchKeyed<R>` for a keyed batch.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SendBatchHeld<R, D = DeferredSendBatch<R>> {
    pub runs: Vec<R>,
    pub call: D,
}

/// A held start batch. `D`: `DeferredStartBatch<R>`, or `DeferredStartBatchKeyed<R>` for a keyed batch.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StartBatchHeld<R, D = DeferredStartBatch<R>> {
    pub runs: Vec<R>,
    pub call: D,
}

/// A held signal: horsies applies it after the commit and finds its run then (a signal to a run that the same
/// transaction starts is delivered after the commit).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalHeld<R> {
    pub call: DeferredSignal<R>,
}

/// A held `signal_or_start`. `run`: the pre-assigned run of a start.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalOrStartHeld<W, R> {
    pub run: W,
    pub call: DeferredSignalOrStart<W, R>,
}

/// A held rerun. `D`: `DeferredRerun<R>`, or `DeferredRerunKeyed<R>` for a keyed rerun.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RerunHeld<R, D = DeferredRerun<R>> {
    pub run: R,
    pub call: D,
}

/// The answer of `call_answer`: the held call's own answer (`Answered`: horsies applied the call, and `A` is the answer
/// of its verb), or where the call is.
// v10 decision: the variant is `Answered`, not `Applied`, so it does not reuse the name of a command's answer.
#[derive(Debug, Clone)]
#[must_use = "a call answer says whether the held call was applied"]
pub enum CallAnswer<A> {
    Answered(A),
    /// No record of the call yet, and its id window is open: the caller's transaction may still be open.
    CallNotCommittedYet,
    /// The caller's transaction committed, and horsies has not applied the call yet.
    CallNotYetApplied,
    /// The caller's transaction rolled back. The call never applies.
    CallNotCommitted,
}

/// The other facts of `call_answer`: the facts of the apply (`F`: its not and maybe facts), or the answer could not
/// be read.
#[derive(Debug, Clone)]
pub enum CallAnswerError<F> {
    Apply(F),
    NotRead(CallAnswerReadReason),
}

failure_display!(CallAnswerError<F> { Apply(facts) => format!("{facts:?}"), NotRead(reason) => reason } where F: fmt::Debug);

// ---------------------------------------------------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------------------------------------------------

/// A command changed the state of its target at `applied_at`, or the target was already in the state that the
/// command asks for (nothing was written).
#[derive(Debug, Clone)]
#[must_use = "a command answers Applied or AlreadyInTargetState"]
pub enum CommandApplied {
    Applied { applied_at: Timestamp },
    AlreadyInTargetState,
}

/// The answer of `request_end`: the end request is recorded, or an earlier one stays with its window. A run still
/// open at `window_ends_at` ends cancelled.
#[derive(Debug, Clone)]
#[must_use = "request_end answers EndRequestRecorded or EarlierEndRequestKept"]
pub enum EndRequestAnswer {
    EndRequestRecorded { window_ends_at: Timestamp },
    EarlierEndRequestKept { window_ends_at: Timestamp },
}

/// `move_to_version` recorded the move; the run's next wake-up replays on `version`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct VersionMoveRecorded {
    pub version: u16,
}

/// `set_max_open` committed. `holders_above`: holders over the new bound (they keep their places until they end).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaxOpenChanged {
    pub max_open: u32,
    pub holders_above: u32,
}

/// A command may have been applied. A command is safe to make again: `reason.retry()` is `SameCallAgain`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeApplied {
    pub reason: LostReply<RepairBySameCall>,
}

/// The other facts of a command. `N` is the reason set of that command.
#[derive(Debug, Clone)]
pub enum CommandError<N> {
    NotApplied(N),
    MaybeApplied(MaybeApplied),
}

failure_display!(CommandError<N> { NotApplied(reason) => reason, MaybeApplied(maybe) => &maybe.reason } where N: Reason);

// ---------------------------------------------------------------------------------------------------------------------
// Steps, waits, node outcomes
// ---------------------------------------------------------------------------------------------------------------------

/// The step or the run ended with no output and with no declared error. `N` is the reason set of its kind.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NotCompleted<N> {
    pub reason: N,
}

/// How a step did not give its value: a declared error of the task, or `NotCompleted`. `N` is the reason set of
/// `NotCompleted`: [`StepEndReason`] for a task step, [`NodeEndReason`] for a graph node, [`DurableChildEndReason`] or
/// [`GraphChildEndReason`] for a child, the run end reasons of a waited run ([`TaskRunEndReason`], ...).
#[derive(Debug, Clone)]
pub enum StepError<E, N = StepEndReason> {
    Failed(E),
    NotCompleted(NotCompleted<N>),
}

/// The outcome of a step (`ctx.run_step`). "Completed" is `Ok(value)`.
pub type StepOutcome<T, E> = Result<T, StepError<E>>;

/// The outcome of a graph node as a later node gets it: the names of a step outcome, and the reasons of a node
/// (`NodeSkipped`). A node that runs a child graph has `N` = `GraphNodeEndReason`.
pub type NodeOutcome<T, E, N = NodeEndReason> = Result<T, StepError<E, N>>;

/// A `NotCompleted` writes and reads as the end object of the core's outcome JSON (`kind`, `code`, ...). A code that
/// the reason set `N` does not list is refused when it is read.
impl<N: crate::error_codec::EndReasonWire> serde::Serialize for NotCompleted<N> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_end(&self.reason, serializer)
    }
}
impl<'de, N: crate::error_codec::EndReasonWire> serde::Deserialize<'de> for NotCompleted<N> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::error_codec::deserialize_end::<N, D>(deserializer).map(|reason| NotCompleted { reason })
    }
}
/// A `StepError` writes and reads as the failed half of the core's outcome JSON: a declared error (`kind: "err"` with
/// the code of `E`), or an end object. An outcome that completed is refused when it is read.
impl<E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire> serde::Serialize for StepError<E, N> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_step_error(self, serializer)
    }
}
impl<'de, E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire> serde::Deserialize<'de> for StepError<E, N> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        match crate::error_codec::deserialize_step_outcome::<serde::de::IgnoredAny, E, N, D>(deserializer)? {
            Ok(_) => Err(D::Error::custom("an outcome that completed is no step error")),
            Err(error) => Ok(error),
        }
    }
}

failure_display!(StepError<E, N> { Failed(error) => error.code(), NotCompleted(not_completed) => &not_completed.reason } where E: HorsiesError + fmt::Debug, N: Reason);

/// `max_wait` passed and the run is still open. `state` is its state then.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StillOpen<S> {
    pub state: S,
}

/// The answer of `wait`: the run completed with its value, or it is still open.
#[derive(Debug, Clone)]
#[must_use = "a wait answers Completed or StillOpen"]
pub enum WaitAnswer<T, S> {
    Completed(T),
    StillOpen(StillOpen<S>),
}

/// The other facts of `wait`: the run failed with a declared error (`E`), it ended with no output (`N`: the reasons
/// of its kind), or the run could not be read.
#[derive(Debug, Clone)]
pub enum WaitError<E, N> {
    Failed(E),
    NotCompleted(NotCompleted<N>),
    NotRead(WaitReadReason),
}

failure_display!(WaitError<E, N> { Failed(error) => error.code(), NotCompleted(not_completed) => &not_completed.reason, NotRead(reason) => reason } where E: HorsiesError + fmt::Debug, N: Reason);

/// The answer of `wait_change` and `wait_change_after`: the state that the reader saw, or no newer state within
/// `max_wait` (`state`: the run's state then).
#[derive(Debug, Clone)]
#[must_use = "a state wait answers Seen or NoChangeYet"]
pub enum StateWaitAnswer<V> {
    Seen(Seen<V>),
    NoChangeYet { state: WorkflowRunStateCode },
}

/// The answer of `wait_published` and `wait_published_after`: the value that the reader saw, or no newer value
/// within `max_wait` or a run that ended with none (`state` says which; one answer, as the owner kept on
/// 2026-12-11).
#[derive(Debug, Clone)]
#[must_use = "a published wait answers Seen or NoNewValueYet"]
pub enum PublishedWaitAnswer<V, S> {
    Seen(Seen<V>),
    NoNewValueYet { state: S },
}

/// The answer of `wait_output`: new chunks of attempt `attempt` after the position asked (at most 1,000 chunks or
/// 4 MiB per read; `end_marker`: the output reached its bound at this chunk), no more output because the task run
/// ended and every chunk after the position was read, or no new chunk within `max_wait`.
#[derive(Debug, Clone)]
#[must_use = "an output wait answers OutputRead, OutputDone or NoOutputYet"]
pub enum OutputWaitAnswer {
    OutputRead { attempt: u32, chunks: Vec<OutputChunk>, end_marker: Option<u32> },
    OutputDone { end: RunEndKind },
    NoOutputYet { state: TaskRunStateCode },
}

// ---------------------------------------------------------------------------------------------------------------------
// wait_reply
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReplyNotComingCause {
    /// The run ended and never took the signal.
    SignalNotConsumed,
    /// The run took the signal and ended with no reply.
    ConsumedWithNoReply,
}

impl fmt::Display for ReplyNotComingCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// No reply can come: the run ended. An answer, not a failure.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplyNotComing {
    pub cause: ReplyNotComingCause,
    pub receiver_end: RunEndKind,
}

/// The answer of `wait_reply`: the reply, no reply can come, or the run is still open and has not replied.
#[derive(Debug, Clone)]
#[must_use = "a reply wait answers Replied, ReplyNotComing or StillOpen"]
pub enum ReplyWaitAnswer<R> {
    Replied(R),
    ReplyNotComing(ReplyNotComing),
    StillOpen(StillOpen<WorkflowRunStateCode>),
}

// ---------------------------------------------------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------------------------------------------------

/// The answer of a published-value read: the latest value, or none yet. "Not published yet" is a fact, not a failure.
#[derive(Debug, Clone)]
#[must_use = "a published read answers Published or NotPublishedYet"]
pub enum PublishedAnswer<V> {
    Published(V),
    NotPublishedYet,
}

/// The run that an idempotency key names now: open, or ended.
#[derive(Debug, Clone)]
pub enum KeyedRun<R> {
    Open(KeyedRunOpen<R>),
    Ended(KeyedRunEnded<R>),
}

impl<R> fmt::Display for KeyedRun<R> {
    /// The text form: `OPEN` or `ENDED <end>` (`ENDED COMPLETED`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        unimplemented!("API v10 design crate")
    }
}

impl<R> KeyedRun<R> {
    /// The run that the key names, open or ended.
    pub fn run(&self) -> &R {
        match self {
            Self::Open(keyed) => &keyed.run,
            Self::Ended(keyed) => &keyed.run,
        }
    }
}

/// The run that an idempotency key names, not ended.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyedRunOpen<R> {
    pub run: R,
}

/// The run that an idempotency key names, ended with `end`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyedRunEnded<R> {
    pub run: R,
    pub end: RunEndKind,
}

/// The answer of `run_for_key`: the run that the key names, or no run holds the key (never used, or past its keep
/// window).
#[derive(Debug, Clone)]
#[must_use = "a key read answers Found or NoRunForKey"]
pub enum RunForKeyAnswer<R> {
    Found(KeyedRun<R>),
    NoRunForKey,
}

/// The answer of `end_hooks` and `step_end_hooks`: the runs that the end hooks started, or none yet because the
/// subject has not ended.
#[derive(Debug, Clone)]
#[must_use = "an end hooks read answers Found or SubjectNotEnded"]
pub enum EndHooksAnswer {
    Found(Vec<RunId>),
    SubjectNotEnded,
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules
// ---------------------------------------------------------------------------------------------------------------------

/// The schedule that a create made: its name and its first fire time.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleCreated {
    pub name: String,
    pub first_fire_at: Timestamp,
}

/// The answer of `schedules().create`: the data schedule was created, or a schedule of this name exists (the name
/// acts as the key of the call).
#[derive(Debug, Clone)]
#[must_use = "a schedule create answers Created or ScheduleNameTaken"]
pub enum ScheduleCreateAnswer {
    Created { schedule: ScheduleCreated },
    ScheduleNameTaken,
}

/// A create may have committed. The name acts as a key: `reason.retry()` is `SameCallAgain`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeCreated {
    pub reason: LostReply<RepairBySameCall>,
}

/// The other facts of `schedules().create`.
#[derive(Debug, Clone)]
pub enum ScheduleCreateError {
    NotCreated(ScheduleCreateReason),
    MaybeCreated(MaybeCreated),
}

failure_display!(ScheduleCreateError<> { NotCreated(reason) => reason, MaybeCreated(maybe) => &maybe.reason } where);

/// The answer of `schedules().fire`: the fire time made a run, or it had fired already (`run` is its run).
#[derive(Debug, Clone)]
#[must_use = "a fire answers Fired or AlreadyFired"]
pub enum FireAnswer {
    Fired { fire_time: Timestamp, run: RunId, skipped_before: u32 },
    AlreadyFired { fire_time: Timestamp, run: RunId },
}

/// A fire may have committed. The schedule name and the fire time make the same call again safe.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeFired {
    pub reason: LostReply<RepairBySameCall>,
}

/// The other facts of `schedules().fire`.
#[derive(Debug, Clone)]
pub enum FireError {
    NotFired(ScheduleFireReason),
    MaybeFired(MaybeFired),
}

failure_display!(FireError<> { NotFired(reason) => reason, MaybeFired(maybe) => &maybe.reason } where);

// ---------------------------------------------------------------------------------------------------------------------
// The feed
// ---------------------------------------------------------------------------------------------------------------------

/// The answer of `feed().register`: the reader is registered at `position`, or a reader had this name already (its
/// position stays).
#[derive(Debug, Clone)]
#[must_use = "a register answers ReaderRegistered or ReaderAlreadyRegistered"]
pub enum RegisterAnswer {
    ReaderRegistered { position: crate::runs::FeedPosition },
    ReaderAlreadyRegistered { position: crate::runs::FeedPosition },
}

/// A register may have committed. The same call again is safe.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeRegistered {
    pub reason: LostReply<RepairBySameCall>,
}

/// The other facts of `feed().register`.
#[derive(Debug, Clone)]
pub enum RegisterError {
    NotRegistered(FeedRegisterReason),
    MaybeRegistered(MaybeRegistered),
}

failure_display!(RegisterError<> { NotRegistered(reason) => reason, MaybeRegistered(maybe) => &maybe.reason } where);

/// The answer of `feed().unregister`: the reader was removed, or no reader had this name.
#[derive(Debug, Clone)]
#[must_use = "an unregister answers ReaderRemoved or ReaderAlreadyAbsent"]
pub enum UnregisterAnswer {
    ReaderRemoved,
    ReaderAlreadyAbsent,
}

/// A remove may have committed. The same call again is safe.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeRemoved {
    pub reason: LostReply<RepairBySameCall>,
}

/// The other facts of `feed().unregister`.
#[derive(Debug, Clone)]
pub enum UnregisterError {
    NotRemoved(FeedUnregisterReason),
    MaybeRemoved(MaybeRemoved),
}

failure_display!(UnregisterError<> { NotRemoved(reason) => reason, MaybeRemoved(maybe) => &maybe.reason } where);

/// `feed().read` acknowledges `after`; its reply was lost, so the acknowledgment may have happened and no events
/// came back. The same call again is safe.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaybeRead {
    pub reason: LostReply<RepairBySameCall>,
}

/// The other facts of `feed().read`.
#[derive(Debug, Clone)]
pub enum FeedReadError {
    NotRead(FeedReadReason),
    MaybeRead(MaybeRead),
}

failure_display!(FeedReadError<> { NotRead(reason) => reason, MaybeRead(maybe) => &maybe.reason } where);

// ---------------------------------------------------------------------------------------------------------------------
// The replay test, the live check and the worker
// ---------------------------------------------------------------------------------------------------------------------

/// Open runs of one version that this build would quarantine at the same first difference.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayQuarantineGroup {
    pub workflow_name: String,
    pub workflow_version: u16,
    pub first_difference: String,
    /// A sample of the run ids (at most 100); `total` counts all of them.
    pub runs: Vec<WorkflowRunId>,
    pub total: u32,
}

/// Why an open run could not be replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReplayCouldNotTestReason {
    /// This build has no code for the run's workflow version.
    NoBodyInThisBuild,
    /// Reading the run's recorded steps failed.
    ReadFailed,
    /// The run ended while the replay ran.
    RunEndedDuringTest,
    /// A call of the body was refused during the replay.
    BodyCallRefused,
    /// A recorded step of the run could not be decoded.
    RecordUnreadable,
}

/// The step at which a replay stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReplayStopStep {
    /// The replay stopped before it reached any step.
    NoStepReached,
    /// The replay stopped at this 1-based step.
    Step(u32),
}

/// Open runs of one version that stopped at the same step for the same reason.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayCouldNotTestGroup {
    pub workflow_name: String,
    pub workflow_version: u16,
    pub step: ReplayStopStep,
    pub reason: ReplayCouldNotTestReason,
    /// A sample of the run ids (at most 100); `total` counts all of them.
    pub runs: Vec<WorkflowRunId>,
    pub total: u32,
}

/// What a replay test did: `tested` open runs replayed; `not_tested` were above `max_runs`; `could_not_test` lists
/// runs that could not be replayed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayReport {
    pub tested: u32,
    pub not_tested: u32,
    pub could_not_test: Vec<ReplayCouldNotTestGroup>,
}

/// The answer of `ops().replay_test`. If this build would quarantine a run, the answer is `ReplayFoundProblems`,
/// also when other runs could not be tested.
#[derive(Debug, Clone)]
#[must_use = "a replay test answers ReplayClean, ReplayFoundProblems or ReplayIncomplete"]
pub enum ReplayAnswer {
    /// Every open run replays on this build with no problem.
    ReplayClean { report: ReplayReport },
    /// This build would quarantine open runs (`groups` is not empty).
    ReplayFoundProblems { groups: Vec<ReplayQuarantineGroup> },
    /// No problem found, but some runs were not tested (`report.could_not_test` or `report.not_tested`).
    ReplayIncomplete { report: ReplayReport },
}

/// The answer of `ops().check_live`: no problem, or the problems and findings of this build against the live
/// database (`problems` is not empty).
#[derive(Debug, Clone)]
#[must_use = "a live check answers LiveCheckPassed or LiveCheckFoundProblems"]
pub enum LiveCheckAnswer {
    LiveCheckPassed,
    LiveCheckFoundProblems { problems: Vec<crate::client::ConfigProblem> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerStopCause {
    StopSignal,
    DrainRequest,
}

impl fmt::Display for WorkerStopCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// The worker stopped on a stop signal or a drain request.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkerStopped {
    pub cause: WorkerStopCause,
    pub stopped_at: Timestamp,
}

/// The name of every outcome of the model, for a log line or a metric label. `text()` gives the stable text
/// (`"NOT_SENT"`).
// v10 decision (lead 2026-12-16 (11)): `OutcomeKind` is exported in all three clients. The Rust outcome types do not
// carry it: a `match` on the outcome enums names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutcomeKind {
    Ok,
    Err,
    Sent,
    NotSent,
    MaybeSent,
    KeyConflict,
    BatchSent,
    MaybeBatchSent,
    Started,
    NotStarted,
    MaybeStarted,
    BatchStarted,
    MaybeBatchStarted,
    Signaled,
    NotSignaled,
    MaybeSignaled,
    SignaledOpenRun,
    StartedWithSignal,
    NotSignaledOrStarted,
    MaybeSignaledOrStarted,
    Rerun,
    NotRerun,
    MaybeRerun,
    SentOnCommit,
    BatchSentOnCommit,
    RerunOnCommit,
    SendHeld,
    StartHeld,
    SendBatchHeld,
    StartBatchHeld,
    SignalHeld,
    SignalOrStartHeld,
    RerunHeld,
    CallNotCommittedYet,
    CallNotYetApplied,
    CallNotCommitted,
    Applied,
    AlreadyInTargetState,
    NotApplied,
    MaybeApplied,
    EndRequestRecorded,
    EarlierEndRequestKept,
    VersionMoveRecorded,
    MaxOpenChanged,
    Created,
    ScheduleNameTaken,
    NotCreated,
    MaybeCreated,
    Fired,
    AlreadyFired,
    NotFired,
    MaybeFired,
    ReaderRegistered,
    ReaderAlreadyRegistered,
    NotRegistered,
    MaybeRegistered,
    ReaderRemoved,
    ReaderAlreadyAbsent,
    NotRemoved,
    MaybeRemoved,
    FeedWindow,
    FeedEmpty,
    MaybeRead,
    Completed,
    NotCompleted,
    StillOpen,
    NotRead,
    Replied,
    ReplyNotComing,
    Found,
    Published,
    NotPublishedYet,
    NoRunForKey,
    SubjectNotEnded,
    Seen,
    NoChangeYet,
    NoNewValueYet,
    OutputRead,
    OutputDone,
    NoOutputYet,
    RunEndedValueTooLarge,
    ReplayClean,
    ReplayFoundProblems,
    ReplayIncomplete,
    NotTested,
    LiveCheckPassed,
    LiveCheckFoundProblems,
    NotChecked,
    TimeReached,
    SignalReceived,
    EndRequested,
    StopRequested,
    NoStopRequest,
    First,
    Second,
    Third,
    Fourth,
    Fifth,
    Sixth,
    Seventh,
    Eighth,
    Committed,
    RolledBack,
    NotCommitted,
    MaybeCommitted,
}

impl OutcomeKind {
    pub fn text(self) -> &'static str {
        unimplemented!("API v10 design crate")
    }
}
