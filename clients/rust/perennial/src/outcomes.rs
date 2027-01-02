//! Outcomes: the flat outcome enums of the writes that can end in a Maybe, the answers and the failed facts of the
//! calls with a certain answer.
//!
//! - A write that can end in a Maybe gives ONE flat `#[must_use]` outcome enum per verb ([`SendOutcome`],
//!   [`KeyedSendOutcome`], [`BatchSendOutcome`], [`StartOutcome`], ..., [`CommandOutcome`], [`FeedReadOutcome`]). Its
//!   variants are the facts of the model, side by side: it happened (`Sent`), it did not happen (`NotSent(reason)`),
//!   it may have happened (`MaybeSent(maybe)`), and the other answers of the verb (`KeyConflict`). A call gives no
//!   `Result`, so `?` cannot pass a Maybe on, `is_ok()` cannot say "worked" after a lost reply, and a `match` must
//!   name `MaybeSent`.
//! - A flat enum is generic over the reason set `N` of its `Not…` fact and the reason `M` of its Maybe, so a call fixes
//!   its exact set (`SendOutcome<R>` for `send`, `SendOutcome<R, RepeatSendReason, MaybeReason>` for a repeat,
//!   `SendOutcome<R, HeldNewRunReason, OutcomeUnknowable>` for the apply of a held send).
//! - No outcome enum is `#[non_exhaustive]`: a `_ =>` arm would join `NotSent` and `MaybeSent` again.
//! - A call with a certain answer keeps `Result<Answer, Reason>`: reads, waits, caller transactions, durable steps,
//!   `create`, `check`. An answer enum of such a call (`WaitAnswer`, `PublishedReadAnswer`, `ReplayAnswer`, ...) is
//!   `#[must_use]` and is on `Ok`. The recorded calls of a durable body are certain: they keep [`KeyedSent`],
//!   [`SignaledOrStarted`], [`CommandApplied`], ... on `Ok`.
//! - `std::error::Error` is only on types of a certain failure (a reason set, a reason, [`StepError`], [`WaitError`]).
//!   A Maybe type ([`MaybeSent`], [`LostReply`], [`OutcomeUnknowable`], ...) and an outcome enum are not errors.
//! - An outcome enum is not a [`Reason`]: no shared base joins an answer and a failure.
//! - Every outcome is `#[must_use]` (a `Result` or an outcome enum): with `unused_must_use = "deny"` an outcome that
//!   the code never looks at fails the build.

use std::fmt;
use std::marker::PhantomData;

use crate::code_sets::*;
use crate::definitions::PerennialError;
use crate::reasons::*;
use crate::runs::{
    DurableRunRef, EncodedError, EncodedValue, GraphRunRef, OutputChunk, OutputPosition,
    RunEndKind, RunRef, Seen, TaskRunRef, TaskRunStateCode, Timestamp, WorkflowRef, WorkflowRunId,
    WorkflowRunStateCode,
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

/// A send committed: this call made `run`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Sent<R> {
    pub run: R,
}

/// (keyed calls only) An earlier, equal send made `run`. This call wrote nothing, and its options had no effect.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AlreadySent<R> {
    pub run: R,
}

/// A start committed: this call made `run`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Started<R> {
    pub run: R,
}

/// (keyed calls only) An earlier, equal start made `run`. This call wrote nothing, and its options had no effect.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AlreadyStarted<R> {
    pub run: R,
}

/// (keyed calls only) The key names a run made from another request; `run` is that run. An answer, not a reason.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct KeyConflict<R> {
    pub run: R,
}

/// The answer of `ctx.send_keyed` in a durable body (a recorded call, certain): the send happened, or the key names a
/// run of another request. `app.send_keyed` gives [`KeyedSendOutcome`].
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed send answers Sent, AlreadySent or KeyConflict"]
pub enum KeyedSent<R> {
    Sent(Sent<R>),
    AlreadySent(AlreadySent<R>),
    KeyConflict(KeyConflict<R>),
}

/// The answer of `ctx.start_keyed` in a durable body (a recorded call, certain): the start happened, or the key names a
/// run of another request. `app.start_keyed` gives [`KeyedStartOutcome`].
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed start answers Started, AlreadyStarted or KeyConflict"]
pub enum KeyedStarted<R> {
    Started(Started<R>),
    AlreadyStarted(AlreadyStarted<R>),
    KeyConflict(KeyConflict<R>),
}

/// A send may have committed: its reply was lost and `give_up_after` ran out. `run`: the run that it has if it
/// exists. `reason` is [`LostReply`] (its `retry()`: `OnlyAsRepeat`); a
/// `repeat` gives [`MaybeReason`]; the apply of a held call gives [`OutcomeUnknowable`]. Not an error: it has no
/// `std::error::Error`, and no task body returns it: a later attempt would send again.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeSent<R, M = LostReply> {
    pub run: R,
    pub reason: M,
}

/// A start may have committed. The same as [`MaybeSent`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeStarted<R, M = LostReply> {
    pub run: R,
    pub reason: M,
}

/// A send with a key may have committed: [`MaybeSent`] of `send_keyed`. The same call again is safe (`retry()`:
/// `SameCallAgain`), and `repeat` takes it too. The key can name the run of an earlier, equal call: that run then has
/// another id than `run`. A task body can return it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeKeyedSent<R, M = LostReply<RepairBySameCall>> {
    pub run: R,
    pub reason: M,
}

/// A start with a key may have committed. The same as [`MaybeKeyedSent`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeKeyedStarted<R, M = LostReply<RepairBySameCall>> {
    pub run: R,
    pub reason: M,
}

/// The outcome of `send` (and, with another `N` and `M`, of a repeat and of the apply of a held send): the send
/// happened, nothing was sent (`N` is the call's reason set), or the send may have happened.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a send answers Sent, NotSent or MaybeSent"]
pub enum SendOutcome<R, N = SendReason, M = LostReply> {
    Sent(Sent<R>),
    NotSent(N),
    MaybeSent(MaybeSent<R, M>),
}

/// The outcome of `send_keyed`: the send happened, the key names a run of another request, nothing was sent, or the
/// send may have happened (the key makes the same call again safe).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed send answers Sent, AlreadySent, KeyConflict, NotSent or MaybeKeyedSent"]
pub enum KeyedSendOutcome<R, N = KeyedSendReason, M = LostReply<RepairBySameCall>> {
    Sent(Sent<R>),
    AlreadySent(AlreadySent<R>),
    KeyConflict(KeyConflict<R>),
    NotSent(N),
    MaybeKeyedSent(MaybeKeyedSent<R, M>),
}

/// The outcome of `start`: the start happened, nothing was started, or the start may have happened.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a start answers Started, NotStarted or MaybeStarted"]
pub enum StartOutcome<R, N = StartReason, M = LostReply> {
    Started(Started<R>),
    NotStarted(N),
    MaybeStarted(MaybeStarted<R, M>),
}

/// The outcome of `start_keyed`: the start happened, the key names a run of another request, nothing was started, or
/// the start may have happened (the key makes the same call again safe).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed start answers Started, AlreadyStarted, KeyConflict, NotStarted or MaybeKeyedStarted"]
pub enum KeyedStartOutcome<R, N = KeyedStartReason, M = LostReply<RepairBySameCall>> {
    Started(Started<R>),
    AlreadyStarted(AlreadyStarted<R>),
    KeyConflict(KeyConflict<R>),
    NotStarted(N),
    MaybeKeyedStarted(MaybeKeyedStarted<R, M>),
}

// ---------------------------------------------------------------------------------------------------------------------
// Batches: an unkeyed batch and a keyed batch are two calls, so a keyed item never reaches `send_batch`.
// ---------------------------------------------------------------------------------------------------------------------

/// Every item of a send batch committed in one transaction: one answer per item, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BatchSent<R> {
    pub answers: Vec<Sent<R>>,
}

/// Every item of the keyed batch has its run: one answer per item, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct KeyedBatchSent<R> {
    pub answers: Vec<KeyedBatchItemSent<R>>,
}

/// The answer of one item of a keyed batch: this call made its run, or an earlier, equal send did.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyedBatchItemSent<R> {
    Sent(Sent<R>),
    AlreadySent(AlreadySent<R>),
}

impl<R> KeyedBatchItemSent<R> {
    /// The run of the item, whichever call made it.
    pub fn run(&self) -> &R {
        match self {
            Self::Sent(made) => &made.run,
            Self::AlreadySent(existing) => &existing.run,
        }
    }
}

/// Every item of a start batch committed in one transaction: one answer per item, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BatchStarted<R> {
    pub answers: Vec<Started<R>>,
}

/// Every item of the keyed batch has its run: one answer per item, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct KeyedBatchStarted<R> {
    pub answers: Vec<KeyedBatchItemStarted<R>>,
}

/// The answer of one item of a keyed batch: this call made its run, or an earlier, equal start did.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyedBatchItemStarted<R> {
    Started(Started<R>),
    AlreadyStarted(AlreadyStarted<R>),
}

impl<R> KeyedBatchItemStarted<R> {
    /// The run of the item, whichever call made it.
    pub fn run(&self) -> &R {
        match self {
            Self::Started(made) => &made.run,
            Self::AlreadyStarted(existing) => &existing.run,
        }
    }
}

/// A send batch may have committed. `runs`: the runs that it has if it committed, in input order. A batch has its
/// own maybe, so `repeat` tells it from a single send by type.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeBatchSent<R, M = LostReply> {
    pub runs: Vec<R>,
    pub reason: M,
}

/// A start batch may have committed. The same as [`MaybeBatchSent`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeBatchStarted<R, M = LostReply> {
    pub runs: Vec<R>,
    pub reason: M,
}

/// A send batch whose items have keys may have committed. `runs`: the runs that its items have if no key names an
/// earlier run, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeKeyedBatchSent<R, M = LostReply<RepairBySameCall>> {
    pub runs: Vec<R>,
    pub reason: M,
}

/// A start batch whose items have keys may have committed. The same as [`MaybeKeyedBatchSent`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeKeyedBatchStarted<R, M = LostReply<RepairBySameCall>> {
    pub runs: Vec<R>,
    pub reason: M,
}

/// The outcome of `send_batch`, and of its repeat and its held call (`N` and `M` follow the call): every item
/// committed, nothing was sent, or the batch may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a batch send answers BatchSent, NotSent or MaybeBatchSent"]
pub enum BatchSendOutcome<R, N = BatchSendReason, M = LostReply> {
    BatchSent(BatchSent<R>),
    NotSent(N),
    MaybeBatchSent(MaybeBatchSent<R, M>),
}

/// The outcome of `send_batch_keyed`. A key conflict of one item is the reason `BatchItemKeyConflict`: the batch
/// wrote nothing.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed batch send answers KeyedBatchSent, NotSent or MaybeKeyedBatchSent"]
pub enum KeyedBatchSendOutcome<R, N = KeyedBatchSendReason, M = LostReply<RepairBySameCall>> {
    KeyedBatchSent(KeyedBatchSent<R>),
    NotSent(N),
    MaybeKeyedBatchSent(MaybeKeyedBatchSent<R, M>),
}

/// The outcome of `start_batch`, and of its repeat and its held call.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a batch start answers BatchStarted, NotStarted or MaybeBatchStarted"]
pub enum BatchStartOutcome<R, N = BatchStartReason, M = LostReply> {
    BatchStarted(BatchStarted<R>),
    NotStarted(N),
    MaybeBatchStarted(MaybeBatchStarted<R, M>),
}

/// The outcome of `start_batch_keyed`.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed batch start answers KeyedBatchStarted, NotStarted or MaybeKeyedBatchStarted"]
pub enum KeyedBatchStartOutcome<R, N = KeyedBatchStartReason, M = LostReply<RepairBySameCall>> {
    KeyedBatchStarted(KeyedBatchStarted<R>),
    NotStarted(N),
    MaybeKeyedBatchStarted(MaybeKeyedBatchStarted<R, M>),
}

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
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Signaled<R> {
    pub run_id: WorkflowRunId,
    pub delivery: SignalDelivery,
    pub buffered: Option<u32>,
    pub(crate) sent: perennial_core::operations::reads::SentSignalRef,
    pub(crate) receiver_retention:
        perennial_core::operations::wire::families::sends::values::LocationRetentionWire,
    pub(crate) reply: PhantomData<fn() -> R>,
}

impl<R> Signaled<R> {
    /// The outcome of a signal that the core accepted. The core counts the waiting signals of the name for each
    /// accepted signal; the outcome has the count only when the signal itself waits in the buffer.
    pub(crate) fn of_core(
        sent: perennial_core::operations::reads::SentSignalRef,
        delivery: SignalDelivery,
        waiting_in_buffer: Option<u32>,
        receiver_retention: perennial_core::operations::wire::families::sends::values::LocationRetentionWire,
    ) -> Signaled<R> {
        Signaled {
            run_id: WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
                sent.receiver.workflow_run_id,
            )),
            delivery,
            buffered: match delivery {
                SignalDelivery::Buffered => waiting_in_buffer,
                SignalDelivery::Delivered | SignalDelivery::Duplicate => None,
            },
            sent,
            receiver_retention,
            reply: PhantomData,
        }
    }
}

/// A signal with no dedup key may have committed: only `repeat` repairs it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeSignaled<R, M = LostReply> {
    pub run_id: WorkflowRunId,
    pub reason: M,
    pub(crate) reply: PhantomData<fn() -> R>,
}

/// A signal with a dedup key may have committed. The same call again is safe, and `repeat` takes it too.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeKeyedSignaled<R, M = LostReply<RepairBySameCall>> {
    pub run_id: WorkflowRunId,
    pub reason: M,
    pub(crate) reply: PhantomData<fn() -> R>,
}

/// The outcome of `signal`: the signal committed, it was not written (an ended run gives `RunAlreadyEnded`), or it may
/// have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a signal answers Signaled, NotSignaled or MaybeSignaled"]
pub enum SignalOutcome<R, N = SignalReason, M = LostReply> {
    Signaled(Signaled<R>),
    NotSignaled(N),
    MaybeSignaled(MaybeSignaled<R, M>),
}

/// The outcome of `signal` with a dedup key (`SignalCall::dedup_key`): the same as [`SignalOutcome`], and the same call
/// again is safe after a lost reply.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a signal with a dedup key answers Signaled, NotSignaled or MaybeKeyedSignaled"]
pub enum KeyedSignalOutcome<R, N = SignalReason, M = LostReply<RepairBySameCall>> {
    Signaled(Signaled<R>),
    NotSignaled(N),
    MaybeKeyedSignaled(MaybeKeyedSignaled<R, M>),
}

/// The key named an open run; the signal went to it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SignaledOpenRun<W, R> {
    pub run: W,
    pub sent: Signaled<R>,
}

/// No open run had the key; a new run started with the key and the signal.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StartedWithSignal<W, R> {
    pub run: W,
    pub sent: Signaled<R>,
}

/// The answer of `ctx.signal_or_start` in a durable body (a recorded call, certain): two facts of the write.
/// `app.signal_or_start` gives [`SignalOrStartOutcome`].
#[derive(Debug, Clone, PartialEq)]
#[must_use = "signal_or_start answers SignaledOpenRun or StartedWithSignal"]
pub enum SignaledOrStarted<W, R> {
    SignaledOpenRun(SignaledOpenRun<W, R>),
    StartedWithSignal(StartedWithSignal<W, R>),
}

/// `signal_or_start` may have committed. `run`: the run that a start would make. `reason.retry()`: `SameCallAgain` with a
/// dedup key: the same call again is safe while the key names the run, and a signal that was written answers
/// `SignalDelivery::Duplicate`.
/// `OnlyAsRepeat` without one: `repeat` repairs it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeSignaledOrStarted<W, R, M = LostReply> {
    pub run: W,
    pub reason: M,
    pub(crate) reply: PhantomData<fn() -> R>,
}

/// The outcome of `signal_or_start`: two facts of the write, nothing done, or the call may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "signal_or_start answers SignaledOpenRun, StartedWithSignal, NotSignaledOrStarted or MaybeSignaledOrStarted"]
pub enum SignalOrStartOutcome<W, R, N = SignalOrStartReason, M = LostReply> {
    SignaledOpenRun(SignaledOpenRun<W, R>),
    StartedWithSignal(StartedWithSignal<W, R>),
    NotSignaledOrStarted(N),
    MaybeSignaledOrStarted(MaybeSignaledOrStarted<W, R, M>),
}

// ---------------------------------------------------------------------------------------------------------------------
// rerun, rerun_keyed
// ---------------------------------------------------------------------------------------------------------------------

/// A rerun committed: `run` is the new run, which this call made.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Rerun<R> {
    pub run: R,
}

/// (keyed calls only) An earlier, equal rerun made `run`. This call wrote nothing, and its options had no effect.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AlreadyRerun<R> {
    pub run: R,
}

/// A rerun may have committed.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeRerun<R, M = LostReply> {
    pub run: R,
    pub reason: M,
}

/// A rerun with a key may have committed. The same as [`MaybeKeyedSent`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeKeyedRerun<R, M = LostReply<RepairBySameCall>> {
    pub run: R,
    pub reason: M,
}

/// The outcome of `rerun`: the rerun happened, no rerun was made (`N`: `TaskRerunReason` or `WorkflowRerunReason`, the
/// run kind of the source), or the rerun may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a rerun answers Rerun, NotRerun or MaybeRerun"]
pub enum RerunOutcome<R, N, M = LostReply> {
    Rerun(Rerun<R>),
    NotRerun(N),
    MaybeRerun(MaybeRerun<R, M>),
}

/// The outcome of `rerun_keyed`: the rerun happened, the key names a run of another request, no rerun was made, or the
/// rerun may have committed (the key makes the same call again safe).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a keyed rerun answers Rerun, AlreadyRerun, KeyConflict, NotRerun or MaybeKeyedRerun"]
pub enum KeyedRerunOutcome<R, N, M = LostReply<RepairBySameCall>> {
    Rerun(Rerun<R>),
    AlreadyRerun(AlreadyRerun<R>),
    KeyConflict(KeyConflict<R>),
    NotRerun(N),
    MaybeKeyedRerun(MaybeKeyedRerun<R, M>),
}

// ---------------------------------------------------------------------------------------------------------------------
// repeat and the stored text of a lost call
// ---------------------------------------------------------------------------------------------------------------------

/// A `Maybe…` that `app.repeat(maybe)` takes: the maybe of a write whose reply was lost ([`LostReply`]). The repair
/// answers with the flat outcome of its call: a repeat of a `MaybeSent` answers `SendOutcome::{Sent, NotSent,
/// MaybeSent}`.
///
/// `repeat` is the only repair of a send, a batch send, a start, a batch start, a signal, a `signal_or_start` and a rerun with no key
/// (`OnlyAsRepeat`). A write with a key (`SameCallAgain`) is repaired by `repeat` or by the same call again. A
/// `signal_or_start` whose signal has a dedup key is repaired only by the same call again. The repeat of a keyed write can
/// also answer `AlreadySent`, `AlreadyStarted` or `AlreadyRerun` and `KeyConflict`. `MaybeApplied`, `MaybeScheduleCreated`,
/// and `MaybeFired` are not `Repeatable`.
pub trait Repeatable: Sealed + crate::run_ops::RepeatOps<<Self as Repeatable>::Outcome> {
    type Outcome;
}

/// A [`Repeatable`] that `attempt.app().repeat(maybe)` takes: the maybe of a write that a body can make. A rerun is no
/// call of `attempt.app()`, so a [`MaybeRerun`] or a [`MaybeKeyedRerun`] is not one.
pub trait NoWaitRepeatable:
    Repeatable + crate::run_ops::RepeatOps<<Self as NoWaitRepeatable>::NoWaitOutcome>
{
    /// The outcome of the repair: `AttemptLostClaim` is one more reason of a write.
    type NoWaitOutcome;
}

impl<R, M> Sealed for MaybeSent<R, M> {}
impl<R: RunRef> Repeatable for MaybeSent<R, LostReply> {
    type Outcome = SendOutcome<R, RepeatSendReason, MaybeReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeSent<R, LostReply> {
    type NoWaitOutcome = SendOutcome<R, NoWaitRepeatSendReason, MaybeReason>;
}
impl<R, M> Sealed for MaybeBatchSent<R, M> {}
impl<R: RunRef> Repeatable for MaybeBatchSent<R, LostReply> {
    type Outcome = BatchSendOutcome<R, RepeatBatchSendReason, MaybeReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeBatchSent<R, LostReply> {
    type NoWaitOutcome = BatchSendOutcome<R, NoWaitRepeatBatchSendReason, MaybeReason>;
}
impl<R, M> Sealed for MaybeStarted<R, M> {}
impl<R: RunRef> Repeatable for MaybeStarted<R, LostReply> {
    type Outcome = StartOutcome<R, RepeatStartReason, MaybeReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeStarted<R, LostReply> {
    type NoWaitOutcome = StartOutcome<R, NoWaitRepeatStartReason, MaybeReason>;
}
impl<R, M> Sealed for MaybeBatchStarted<R, M> {}
impl<R: RunRef> Repeatable for MaybeBatchStarted<R, LostReply> {
    type Outcome = BatchStartOutcome<R, RepeatBatchStartReason, MaybeReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeBatchStarted<R, LostReply> {
    type NoWaitOutcome = BatchStartOutcome<R, NoWaitRepeatBatchStartReason, MaybeReason>;
}
impl<R, M> Sealed for MaybeSignaled<R, M> {}
impl<R: Send + 'static> Repeatable for MaybeSignaled<R, LostReply> {
    type Outcome = SignalOutcome<R, RepeatSignalReason, MaybeReason>;
}
impl<R: Send + 'static> NoWaitRepeatable for MaybeSignaled<R, LostReply> {
    type NoWaitOutcome = SignalOutcome<R, NoWaitRepeatSignalReason, MaybeReason>;
}
impl<W, R, M> Sealed for MaybeSignaledOrStarted<W, R, M> {}
impl<W: WorkflowRef, R: Send + 'static> Repeatable for MaybeSignaledOrStarted<W, R, LostReply> {
    type Outcome = SignalOrStartOutcome<W, R, RepeatSignalOrStartReason, MaybeReason>;
}
impl<W: WorkflowRef, R: Send + 'static> NoWaitRepeatable
    for MaybeSignaledOrStarted<W, R, LostReply>
{
    type NoWaitOutcome = SignalOrStartOutcome<W, R, NoWaitRepeatSignalOrStartReason, MaybeReason>;
}
impl<R, M> Sealed for MaybeRerun<R, M> {}
impl<R: RunRef> Repeatable for MaybeRerun<R, LostReply> {
    type Outcome = RerunOutcome<R, R::RepeatRerunReason, MaybeReason>;
}

impl<R, M> Sealed for MaybeKeyedSent<R, M> {}
impl<R: RunRef> Repeatable for MaybeKeyedSent<R, LostReply<RepairBySameCall>> {
    type Outcome = KeyedSendOutcome<R, RepeatKeyedSendReason, MaybeKeyedReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeKeyedSent<R, LostReply<RepairBySameCall>> {
    type NoWaitOutcome = KeyedSendOutcome<R, NoWaitRepeatKeyedSendReason, MaybeKeyedReason>;
}
impl<R, M> Sealed for MaybeKeyedBatchSent<R, M> {}
impl<R: RunRef> Repeatable for MaybeKeyedBatchSent<R, LostReply<RepairBySameCall>> {
    type Outcome = KeyedBatchSendOutcome<R, RepeatKeyedBatchSendReason, MaybeKeyedReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeKeyedBatchSent<R, LostReply<RepairBySameCall>> {
    type NoWaitOutcome =
        KeyedBatchSendOutcome<R, NoWaitRepeatKeyedBatchSendReason, MaybeKeyedReason>;
}
impl<R, M> Sealed for MaybeKeyedStarted<R, M> {}
impl<R: RunRef> Repeatable for MaybeKeyedStarted<R, LostReply<RepairBySameCall>> {
    type Outcome = KeyedStartOutcome<R, RepeatKeyedStartReason, MaybeKeyedReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeKeyedStarted<R, LostReply<RepairBySameCall>> {
    type NoWaitOutcome = KeyedStartOutcome<R, NoWaitRepeatKeyedStartReason, MaybeKeyedReason>;
}
impl<R, M> Sealed for MaybeKeyedBatchStarted<R, M> {}
impl<R: RunRef> Repeatable for MaybeKeyedBatchStarted<R, LostReply<RepairBySameCall>> {
    type Outcome = KeyedBatchStartOutcome<R, RepeatKeyedBatchStartReason, MaybeKeyedReason>;
}
impl<R: RunRef> NoWaitRepeatable for MaybeKeyedBatchStarted<R, LostReply<RepairBySameCall>> {
    type NoWaitOutcome =
        KeyedBatchStartOutcome<R, NoWaitRepeatKeyedBatchStartReason, MaybeKeyedReason>;
}
impl<R, M> Sealed for MaybeKeyedSignaled<R, M> {}
impl<R: Send + 'static> Repeatable for MaybeKeyedSignaled<R, LostReply<RepairBySameCall>> {
    type Outcome = KeyedSignalOutcome<R, RepeatSignalReason, MaybeKeyedReason>;
}
impl<R: Send + 'static> NoWaitRepeatable for MaybeKeyedSignaled<R, LostReply<RepairBySameCall>> {
    type NoWaitOutcome = KeyedSignalOutcome<R, NoWaitRepeatSignalReason, MaybeKeyedReason>;
}
impl<R, M> Sealed for MaybeKeyedRerun<R, M> {}
impl<R: RunRef> Repeatable for MaybeKeyedRerun<R, LostReply<RepairBySameCall>> {
    type Outcome = KeyedRerunOutcome<R, R::RepeatKeyedRerunReason, MaybeKeyedReason>;
}

macro_rules! lost_text {
    ($repair:ident: $($name:ident < $($param:ident),* >),* $(,)?) => {$(
        impl<$($param),*> $name<$($param),*, LostReply<$repair>> {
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

lost_text!(
    RepairByRepeat:
    MaybeSent<R>,
    MaybeBatchSent<R>,
    MaybeStarted<R>,
    MaybeBatchStarted<R>,
    MaybeSignaled<R>,
    MaybeSignaledOrStarted<W, R>,
    MaybeRerun<R>
);
lost_text!(
    RepairBySameCall:
    MaybeKeyedSent<R>,
    MaybeKeyedBatchSent<R>,
    MaybeKeyedStarted<R>,
    MaybeKeyedBatchStarted<R>,
    MaybeKeyedSignaled<R>,
    MaybeKeyedRerun<R>
);

/// A task run ref whose values stay encoded.
pub type EncodedTaskRunRef = TaskRunRef<EncodedValue, EncodedValue, EncodedError>;
/// A durable-function run ref whose values stay encoded.
pub type EncodedDurableRunRef = DurableRunRef<EncodedValue, EncodedValue, EncodedError>;
/// A graph run ref whose values stay encoded.
pub type EncodedGraphRunRef = GraphRunRef<EncodedValue, EncodedValue>;

/// A stored lost call read back by `text.parse::<LostCall>()`, with its values encoded: one variant per repeatable write.
#[derive(Debug, Clone, PartialEq)]
pub enum LostCall {
    Send(MaybeSent<EncodedTaskRunRef>),
    SendBatch(MaybeBatchSent<EncodedTaskRunRef>),
    StartDurable(MaybeStarted<EncodedDurableRunRef>),
    StartGraph(MaybeStarted<EncodedGraphRunRef>),
    StartBatchDurable(MaybeBatchStarted<EncodedDurableRunRef>),
    StartBatchGraph(MaybeBatchStarted<EncodedGraphRunRef>),
    Signal(MaybeSignaled<EncodedValue>),
    SignalOrStartDurable(MaybeSignaledOrStarted<EncodedDurableRunRef, EncodedValue>),
    SignalOrStartGraph(MaybeSignaledOrStarted<EncodedGraphRunRef, EncodedValue>),
    RerunTask(MaybeRerun<EncodedTaskRunRef>),
    RerunDurable(MaybeRerun<EncodedDurableRunRef>),
    RerunGraph(MaybeRerun<EncodedGraphRunRef>),
    KeyedSend(MaybeKeyedSent<EncodedTaskRunRef>),
    KeyedSendBatch(MaybeKeyedBatchSent<EncodedTaskRunRef>),
    KeyedStartDurable(MaybeKeyedStarted<EncodedDurableRunRef>),
    KeyedStartGraph(MaybeKeyedStarted<EncodedGraphRunRef>),
    KeyedStartBatchDurable(MaybeKeyedBatchStarted<EncodedDurableRunRef>),
    KeyedStartBatchGraph(MaybeKeyedBatchStarted<EncodedGraphRunRef>),
    KeyedSignal(MaybeKeyedSignaled<EncodedValue>),
    KeyedRerunTask(MaybeKeyedRerun<EncodedTaskRunRef>),
    KeyedRerunDurable(MaybeKeyedRerun<EncodedDurableRunRef>),
    KeyedRerunGraph(MaybeKeyedRerun<EncodedGraphRunRef>),
}

impl std::str::FromStr for LostCall {
    type Err = InvalidCall<ParseInvalid>;
    /// Reads the stored text of any lost call that `repeat` takes (`maybe.to_text()`), its values encoded. A send or a
    /// start of a known definition reads typed with `Task::parse_lost_send` or `DurableFunction::parse_lost_start`, and
    /// one with a key with `Task::parse_lost_keyed_send` or `DurableFunction::parse_lost_keyed_start`.
    fn from_str(text: &str) -> Result<LostCall, InvalidCall<ParseInvalid>> {
        crate::lost_parse::parse_lost_encoded(text)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// In a caller transaction: the commit of the caller decides, so there is no `Maybe…`
// ---------------------------------------------------------------------------------------------------------------------

/// A send written in the caller's transaction. The run exists if and only if that transaction commits.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SentOnCommit<R> {
    pub run: R,
}

/// A send batch written in the caller's transaction: the runs of every item, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BatchSentOnCommit<R> {
    pub runs: Vec<R>,
}

/// A start written in the caller's transaction. The run exists if and only if that transaction commits.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StartedOnCommit<R> {
    pub run: R,
}

/// A start batch written in the caller's transaction: the runs of every item, in input order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BatchStartedOnCommit<R> {
    pub runs: Vec<R>,
}

/// A rerun written in the caller's transaction. The run exists if and only if that transaction commits.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RerunOnCommit<R> {
    pub run: R,
}

/// A held call: a call that Perennial applies after the caller's commit. Each held verb has its own held-call
/// type, and `app.held_answer(&call)` gives that verb's flat outcome of the apply (`ApplyOutcome`): the apply
/// happened, nothing was written (its `Not…` reasons), or no call can tell (`Maybe…` with [`OutcomeUnknowable`]).
/// `to_string()` gives the text to store; `text.parse::<AnyHeldCall>()` reads it back. Sealed: only Perennial makes a held
/// call.
// One held-call type per held verb; `parse` gives their closed union.
// One associated type, the flat outcome of the apply, replaces
// `Answer` and `Failure`.
pub trait HeldCall: held_call_seal::Sealed<Applied = Self::ApplyOutcome> + fmt::Display {
    /// The flat outcome of the apply.
    type ApplyOutcome;
}

mod held_call_seal {
    use std::future::Future;
    use std::pin::Pin;

    pub trait Sealed {
        /// The flat outcome of the apply of this verb.
        type Applied;
        /// Reads what the core stored for the apply as the outcome of this verb.
        fn decode_apply<'a>(
            &'a self,
            runner: &'a crate::link::CallRunner,
            applied: crate::held_apply::AppliedOrRefused,
        ) -> Pin<Box<dyn Future<Output = Self::Applied> + Send + 'a>>;
    }
}

/// A held-call type of a verb that makes runs: the stored text, the first run of the call as the template of the
/// runs of its answer (none for a call read back by `text.parse::<AnyHeldCall>()`), `Display` (the text to store) and the
/// seal. Its `HeldCall` impl is written below it.
macro_rules! held_call {
    ($name:ident<$($param:ident),+>, $run:ident) => {
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name<$($param),+> {
            text: String,
            template: Option<$run>,
            types: PhantomData<fn() -> ($($param,)+)>,
        }

        impl<$($param),+> fmt::Display for $name<$($param),+> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.text)
            }
        }

        impl<$($param),+> $name<$($param),+> {
            /// The id of the held call. A [`FeedEvent::HeldCallRefused`](crate::FeedEvent::HeldCallRefused) of the call
            /// has the same id.
            pub fn id(&self) -> uuid::Uuid {
                id_of_held_text(&self.text)
            }

            /// The held call of the text that the core gave for it. `template`: the first run of the call.
            pub(crate) fn of_text(text: String, template: Option<$run>) -> Self {
                Self { text, template, types: PhantomData }
            }
        }
    };
}

/// A held-call type of a held signal: it makes no run, so it holds no template.
macro_rules! held_signal {
    ($name:ident<$($param:ident),+>) => {
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name<$($param),+> {
            text: String,
            types: PhantomData<fn() -> ($($param,)+)>,
        }

        impl<$($param),+> fmt::Display for $name<$($param),+> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.text)
            }
        }

        impl<$($param),+> $name<$($param),+> {
            /// The id of the held call. A [`FeedEvent::HeldCallRefused`](crate::FeedEvent::HeldCallRefused) of the call
            /// has the same id.
            pub fn id(&self) -> uuid::Uuid {
                id_of_held_text(&self.text)
            }

            /// The held call of the text that the core gave for it.
            pub(crate) fn of_text(text: String) -> Self {
                Self { text, types: PhantomData }
            }
        }
    };
}

held_call!(HeldSend<R>, R);
held_call!(HeldKeyedSend<R>, R);
held_call!(HeldBatchSend<R>, R);
held_call!(HeldKeyedBatchSend<R>, R);
held_call!(HeldStart<R>, R);
held_call!(HeldKeyedStart<R>, R);
held_call!(HeldBatchStart<R>, R);
held_call!(HeldKeyedBatchStart<R>, R);
held_signal!(HeldSignal<R>);
held_call!(HeldSignalOrStart<W, R>, W);
held_call!(HeldRerun<R>, R);
held_call!(HeldKeyedRerun<R>, R);

/// The record of a held call, from the text that the core gave for it. `subject`: the call that reads it.
fn core_record_of_text(
    subject: &str,
    text: &str,
) -> perennial_core::operations::caller::DeferredCallRecord {
    match perennial_core::operations::caller::DeferredCallRecord::parse(text) {
        Ok(record) => record,
        Err(error) => crate::link::defect(
            subject.to_owned(),
            format!("the text of a held call that the core gave does not read: {error}"),
        ),
    }
}

/// The id that the text of a held call holds.
fn id_of_held_text(text: &str) -> uuid::Uuid {
    core_record_of_text("held_call.id", text).command_id
}

/// The parts of one decode of a held call: its pre-assigned runs, from its stored text.
fn held_record_of_text(text: &str) -> crate::held_apply::HeldRecord {
    crate::held_apply::held_record_of(&core_record_of_text("held_answer", text))
}

/// Implements `Sealed` of a held-call type that makes runs: `$decode` is the method of `Decode` that reads the apply
/// of the verb. The `HeldCall` impl of each type is written out below its invocation.
macro_rules! held_run_call {
    ($name:ident<$run:ident>, $outcome:ty, $decode:ident) => {
        impl<$run: crate::held_apply::HeldRun> held_call_seal::Sealed for $name<$run> {
            type Applied = $outcome;
            fn decode_apply<'a>(
                &'a self,
                _runner: &'a crate::link::CallRunner,
                applied: crate::held_apply::AppliedOrRefused,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = $outcome> + Send + 'a>> {
                Box::pin(async move {
                    let record = held_record_of_text(&self.text);
                    crate::held_apply::Decode {
                        template: self.template.as_ref(),
                        definition: &record.definition,
                        pre_assigned: &record.pre_assigned,
                    }
                    .$decode(applied)
                    .await
                })
            }
        }
    };
}

held_run_call!(HeldSend<R>, SendOutcome<R, HeldNewRunReason, OutcomeUnknowable>, send);
/// A held send with no key (a send in an outbox transaction).
impl<R: crate::held_apply::HeldRun> HeldCall for HeldSend<R> {
    type ApplyOutcome = SendOutcome<R, HeldNewRunReason, OutcomeUnknowable>;
}

held_run_call!(HeldKeyedSend<R>, KeyedSendOutcome<R, HeldNewRunReason, OutcomeUnknowable>, send_keyed);
/// A held keyed send.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldKeyedSend<R> {
    type ApplyOutcome = KeyedSendOutcome<R, HeldNewRunReason, OutcomeUnknowable>;
}

held_run_call!(HeldBatchSend<R>, BatchSendOutcome<R, HeldBatchReason, OutcomeUnknowable>, send_batch);
/// A held send batch with no keys (in an outbox transaction).
impl<R: crate::held_apply::HeldRun> HeldCall for HeldBatchSend<R> {
    type ApplyOutcome = BatchSendOutcome<R, HeldBatchReason, OutcomeUnknowable>;
}

held_run_call!(HeldKeyedBatchSend<R>, KeyedBatchSendOutcome<R, HeldKeyedBatchReason, OutcomeUnknowable>, send_batch_keyed);
/// A held keyed send batch.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldKeyedBatchSend<R> {
    type ApplyOutcome = KeyedBatchSendOutcome<R, HeldKeyedBatchReason, OutcomeUnknowable>;
}

held_run_call!(HeldStart<R>, StartOutcome<R, HeldNewRunReason, OutcomeUnknowable>, start);
/// A held start with no key.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldStart<R> {
    type ApplyOutcome = StartOutcome<R, HeldNewRunReason, OutcomeUnknowable>;
}

held_run_call!(HeldKeyedStart<R>, KeyedStartOutcome<R, HeldNewRunReason, OutcomeUnknowable>, start_keyed);
/// A held keyed start.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldKeyedStart<R> {
    type ApplyOutcome = KeyedStartOutcome<R, HeldNewRunReason, OutcomeUnknowable>;
}

held_run_call!(HeldBatchStart<R>, BatchStartOutcome<R, HeldBatchReason, OutcomeUnknowable>, start_batch);
/// A held start batch with no keys.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldBatchStart<R> {
    type ApplyOutcome = BatchStartOutcome<R, HeldBatchReason, OutcomeUnknowable>;
}

held_run_call!(HeldKeyedBatchStart<R>, KeyedBatchStartOutcome<R, HeldKeyedBatchReason, OutcomeUnknowable>, start_batch_keyed);
/// A held keyed start batch.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldKeyedBatchStart<R> {
    type ApplyOutcome = KeyedBatchStartOutcome<R, HeldKeyedBatchReason, OutcomeUnknowable>;
}

held_run_call!(HeldRerun<R>, RerunOutcome<R, HeldRerunReason, OutcomeUnknowable>, rerun);
/// A held rerun with no key (in an outbox transaction).
impl<R: crate::held_apply::HeldRun> HeldCall for HeldRerun<R> {
    type ApplyOutcome = RerunOutcome<R, HeldRerunReason, OutcomeUnknowable>;
}

held_run_call!(HeldKeyedRerun<R>, KeyedRerunOutcome<R, HeldKeyedRerunReason, OutcomeUnknowable>, rerun_keyed);
/// A held keyed rerun.
impl<R: crate::held_apply::HeldRun> HeldCall for HeldKeyedRerun<R> {
    type ApplyOutcome = KeyedRerunOutcome<R, HeldKeyedRerunReason, OutcomeUnknowable>;
}

/// A held signal. `R`: the reply type of the signal.
impl<R: Send + 'static> held_call_seal::Sealed for HeldSignal<R> {
    type Applied = SignalOutcome<R, HeldSignalReason, OutcomeUnknowable>;
    fn decode_apply<'a>(
        &'a self,
        _runner: &'a crate::link::CallRunner,
        applied: crate::held_apply::AppliedOrRefused,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Self::Applied> + Send + 'a>> {
        Box::pin(async move {
            let record = held_record_of_text(&self.text);
            crate::held_apply::signal(applied, &record.pre_assigned)
        })
    }
}
impl<R: Send + 'static> HeldCall for HeldSignal<R> {
    type ApplyOutcome = SignalOutcome<R, HeldSignalReason, OutcomeUnknowable>;
}

/// A held `signal_or_start`. `W`: the run ref of the workflow; `R`: the reply type of the signal.
impl<W: crate::held_apply::HeldRun, R: Send + 'static> held_call_seal::Sealed
    for HeldSignalOrStart<W, R>
{
    type Applied = SignalOrStartOutcome<W, R, HeldSignalOrStartReason, OutcomeUnknowable>;
    fn decode_apply<'a>(
        &'a self,
        _runner: &'a crate::link::CallRunner,
        applied: crate::held_apply::AppliedOrRefused,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Self::Applied> + Send + 'a>> {
        Box::pin(async move {
            let record = held_record_of_text(&self.text);
            crate::held_apply::Decode {
                template: self.template.as_ref(),
                definition: &record.definition,
                pre_assigned: &record.pre_assigned,
            }
            .signal_or_start::<R>(applied)
            .await
        })
    }
}
impl<W: crate::held_apply::HeldRun, R: Send + 'static> HeldCall for HeldSignalOrStart<W, R> {
    type ApplyOutcome = SignalOrStartOutcome<W, R, HeldSignalOrStartReason, OutcomeUnknowable>;
}

/// A workflow run ref of either form, with its values left encoded: the answer of `app.workflow_run(&id)`, and the
/// run of a parsed held start.
#[derive(Debug, Clone, PartialEq)]
pub enum EncodedWorkflowRunRef {
    DurableFunction(EncodedDurableRunRef),
    Graph(EncodedGraphRunRef),
}

/// A run ref of any kind, with its values left encoded: a task run, a durable-function run or a graph run. The
/// variant says which kind the run has. A field of an input or an output can have this type: the JSON form of a
/// workflow run ref names its form.
#[derive(Debug, Clone, PartialEq)]
pub enum AnyRunRef {
    Task(EncodedTaskRunRef),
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

/// A stored held call read back by `text.parse::<AnyHeldCall>()`, with its values encoded: one variant per held verb (a
/// rerun by the kind of its source run). `app.held_answer(&call)` on the inner value gives that verb's answers.
#[derive(Debug, Clone, PartialEq)]
pub enum AnyHeldCall {
    Send(HeldSend<EncodedTaskRunRef>),
    SendKeyed(HeldKeyedSend<EncodedTaskRunRef>),
    SendBatch(HeldBatchSend<EncodedTaskRunRef>),
    SendBatchKeyed(HeldKeyedBatchSend<EncodedTaskRunRef>),
    Start(HeldStart<EncodedWorkflowRunRef>),
    StartKeyed(HeldKeyedStart<EncodedWorkflowRunRef>),
    StartBatch(HeldBatchStart<EncodedWorkflowRunRef>),
    StartBatchKeyed(HeldKeyedBatchStart<EncodedWorkflowRunRef>),
    Signal(HeldSignal<EncodedValue>),
    SignalOrStart(HeldSignalOrStart<EncodedWorkflowRunRef, EncodedValue>),
    RerunTask(HeldRerun<EncodedTaskRunRef>),
    RerunWorkflow(HeldRerun<EncodedWorkflowRunRef>),
    RerunKeyedTask(HeldKeyedRerun<EncodedTaskRunRef>),
    RerunKeyedWorkflow(HeldKeyedRerun<EncodedWorkflowRunRef>),
}

impl AnyHeldCall {
    /// The id of the held call. A [`FeedEvent::HeldCallRefused`](crate::FeedEvent::HeldCallRefused) of the call has
    /// the same id.
    pub fn id(&self) -> uuid::Uuid {
        match self {
            AnyHeldCall::Send(call) => call.id(),
            AnyHeldCall::SendKeyed(call) => call.id(),
            AnyHeldCall::SendBatch(call) => call.id(),
            AnyHeldCall::SendBatchKeyed(call) => call.id(),
            AnyHeldCall::Start(call) => call.id(),
            AnyHeldCall::StartKeyed(call) => call.id(),
            AnyHeldCall::StartBatch(call) => call.id(),
            AnyHeldCall::StartBatchKeyed(call) => call.id(),
            AnyHeldCall::Signal(call) => call.id(),
            AnyHeldCall::SignalOrStart(call) => call.id(),
            AnyHeldCall::RerunTask(call) => call.id(),
            AnyHeldCall::RerunWorkflow(call) => call.id(),
            AnyHeldCall::RerunKeyedTask(call) => call.id(),
            AnyHeldCall::RerunKeyedWorkflow(call) => call.id(),
        }
    }
}

impl std::str::FromStr for AnyHeldCall {
    type Err = InvalidCall<ParseHeldCallInvalid>;
    /// Reads a stored held call; its values stay encoded. Refuses `TextFormMalformed`, `TextOfAnotherKind`,
    /// `TextFromNewerFormat`, `CallOfAnotherDatabase`.
    fn from_str(text: &str) -> Result<AnyHeldCall, InvalidCall<ParseHeldCallInvalid>> {
        use crate::held_apply::HeldVerb;
        let record = perennial_core::operations::caller::DeferredCallRecord::parse(text)
            .map_err(|error| crate::link::invalid_parse_text::<ParseHeldCallInvalid>(&error))?;
        let held = text.to_owned();
        Ok(match crate::held_apply::held_record_of(&record).verb {
            HeldVerb::TaskSend => AnyHeldCall::Send(HeldSend::of_text(held, None)),
            HeldVerb::TaskSendKeyed => AnyHeldCall::SendKeyed(HeldKeyedSend::of_text(held, None)),
            HeldVerb::TaskSendBatch => AnyHeldCall::SendBatch(HeldBatchSend::of_text(held, None)),
            HeldVerb::TaskSendBatchKeyed => {
                AnyHeldCall::SendBatchKeyed(HeldKeyedBatchSend::of_text(held, None))
            }
            HeldVerb::TaskRerun => AnyHeldCall::RerunTask(HeldRerun::of_text(held, None)),
            HeldVerb::TaskRerunKeyed => {
                AnyHeldCall::RerunKeyedTask(HeldKeyedRerun::of_text(held, None))
            }
            HeldVerb::WorkflowStart => AnyHeldCall::Start(HeldStart::of_text(held, None)),
            HeldVerb::WorkflowStartKeyed => {
                AnyHeldCall::StartKeyed(HeldKeyedStart::of_text(held, None))
            }
            HeldVerb::WorkflowStartBatch => {
                AnyHeldCall::StartBatch(HeldBatchStart::of_text(held, None))
            }
            HeldVerb::WorkflowStartBatchKeyed => {
                AnyHeldCall::StartBatchKeyed(HeldKeyedBatchStart::of_text(held, None))
            }
            HeldVerb::WorkflowRerun => AnyHeldCall::RerunWorkflow(HeldRerun::of_text(held, None)),
            HeldVerb::WorkflowRerunKeyed => {
                AnyHeldCall::RerunKeyedWorkflow(HeldKeyedRerun::of_text(held, None))
            }
            HeldVerb::Signal => AnyHeldCall::Signal(HeldSignal::of_text(held)),
            HeldVerb::SignalOrStart => {
                AnyHeldCall::SignalOrStart(HeldSignalOrStart::of_text(held, None))
            }
        })
    }
}

/// A held send: Perennial applies it after the commit. `run` is its pre-assigned run; `call` reads the apply.
/// `D`: `HeldSend<R>`, or `HeldKeyedSend<R>` for a keyed send.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SendHeld<R, D = HeldSend<R>> {
    pub run: R,
    pub call: D,
}

/// A held start: Perennial applies it after the commit. `D`: `HeldStart<R>`, or `HeldKeyedStart<R>` for a
/// keyed start.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StartHeld<R, D = HeldStart<R>> {
    pub run: R,
    pub call: D,
}

/// A held send batch: the pre-assigned runs of every item, in input order. `D`: `HeldBatchSend<R>`, or
/// `HeldKeyedBatchSend<R>` for a keyed batch.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SendBatchHeld<R, D = HeldBatchSend<R>> {
    pub runs: Vec<R>,
    pub call: D,
}

/// A held start batch. `D`: `HeldBatchStart<R>`, or `HeldKeyedBatchStart<R>` for a keyed batch.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StartBatchHeld<R, D = HeldBatchStart<R>> {
    pub runs: Vec<R>,
    pub call: D,
}

/// A held signal: Perennial applies it after the commit and finds its run then (a signal to a run that the same
/// transaction starts is delivered after the commit).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SignalHeld<R> {
    pub call: HeldSignal<R>,
}

/// A held `signal_or_start`. `run`: the pre-assigned run of a start.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SignalOrStartHeld<W, R> {
    pub run: W,
    pub call: HeldSignalOrStart<W, R>,
}

/// A held rerun. `D`: `HeldRerun<R>`, or `HeldKeyedRerun<R>` for a keyed rerun.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RerunHeld<R, D = HeldRerun<R>> {
    pub run: R,
    pub call: D,
}

/// The answer of `held_answer`: the outcome of the apply of the held call (`Resolved`: Perennial applied the call, and `O`
/// is the flat outcome of its verb, with `Not…` facts and the `Maybe…` of [`OutcomeUnknowable`]), or where the call is.
// The variant is `Resolved`: the apply reached an outcome, which can be a `Not…` or a `Maybe…` fact, so
// it is not named after a success (it was `Answered` while a failure sat in `CallAnswerError`).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a held answer says whether the held call was applied"]
pub enum HeldAnswer<O> {
    Resolved(O),
    /// No record of the call yet, and its id window is open: the caller's transaction may still be open.
    CallNotCommittedYet,
    /// The caller's transaction committed, and Perennial has not applied the call yet.
    CallNotYetApplied,
    /// The caller's transaction rolled back, or a failover lost it before it
    /// reached the new primary. The call never applies.
    CallNotCommitted,
}

// ---------------------------------------------------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------------------------------------------------

/// A command changed the state of its target at `applied_at`, or the target was already in the state that the
/// command asks for (nothing was written). The answer of a recorded command in a durable body (certain);
/// `app.cancel` and the other commands give [`CommandOutcome`].
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a command answers Applied or AlreadyInTargetState"]
pub enum CommandApplied {
    Applied { applied_at: Timestamp },
    AlreadyInTargetState,
}

/// The answer of `ctx.request_end` in a durable body (certain): the end request is recorded, or an earlier one stays
/// with its window. A run still open at `window_ends_at` ends cancelled. `app.request_end` gives
/// [`RequestEndOutcome`].
#[derive(Debug, Clone, PartialEq)]
#[must_use = "request_end answers EndRequestRecorded or EarlierEndRequestKept"]
pub enum EndRequestAnswer {
    EndRequestRecorded { window_ends_at: Timestamp },
    EarlierEndRequestKept { window_ends_at: Timestamp },
}

/// `move_to_version` recorded the move; the run's next wake-up replays on `version`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct VersionMoveRecorded {
    pub version: u16,
}

/// `set_max_open` committed. `holders_above`: holders over the new bound (they keep their places until they end).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaxOpenChanged {
    pub max_open: u32,
    pub holders_above: u32,
}

/// A command may have been applied (`reason.retry()` is `SameCallReadsTheState`). `app.repeat` does not take it. A command
/// sets a state, so the same command again is safe: after an applied first command it finds the state set and answers
/// so (`AlreadyInTargetState`, or the refusal of that state: `RunAlreadyEnded` after a cancel or a fail ended the run,
/// `CommandNotAllowedInState` while a failed run ends, `NotQuarantined` after an unblock, `ScheduleWasRemoved` after a
/// remove; `EarlierEndRequestKept` for `request_end`; the same `VersionMoveRecorded` or `MaxOpenChanged`; `Applied`
/// again for a schedule change, which writes the same values); after a first command that wrote nothing it applies
/// now.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeApplied {
    pub reason: LostReply<RepairByReadingTheState>,
}

/// The outcome of a command (`cancel`, `pause`, `resume`, `unblock`, `fail`, a queue, schedule or worker command).
/// `N` is the reason set of that command. After `MaybeApplied` the same command again is safe (see `MaybeApplied`).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a command answers Applied, AlreadyInTargetState, NotApplied or MaybeApplied"]
pub enum CommandOutcome<N> {
    Applied { applied_at: Timestamp },
    AlreadyInTargetState,
    NotApplied(N),
    MaybeApplied(MaybeApplied),
}

/// The outcome of `schedules().change` and `schedules().remove`. `N` is the reason set of the call. A change writes also
/// the values that the schedule holds already, so there is no answer for a schedule that is in its state already. After
/// `MaybeApplied` the same call again is safe (see `MaybeApplied`).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "change and remove answer Applied, NotApplied or MaybeApplied"]
pub enum ScheduleChangeOutcome<N> {
    Applied { applied_at: Timestamp },
    NotApplied(N),
    MaybeApplied(MaybeApplied),
}

/// The outcome of `request_end`: the end request is recorded, an earlier one stays with its window, the command was
/// refused, or it may have been applied.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "request_end answers EndRequestRecorded, EarlierEndRequestKept, NotApplied or MaybeApplied"]
pub enum RequestEndOutcome<N> {
    EndRequestRecorded { window_ends_at: Timestamp },
    EarlierEndRequestKept { window_ends_at: Timestamp },
    NotApplied(N),
    MaybeApplied(MaybeApplied),
}

/// The outcome of `move_to_version`.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "move_to_version answers VersionMoveRecorded, NotApplied or MaybeApplied"]
pub enum VersionMoveOutcome<N> {
    VersionMoveRecorded(VersionMoveRecorded),
    NotApplied(N),
    MaybeApplied(MaybeApplied),
}

/// The outcome of `limits().set_max_open`.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "set_max_open answers MaxOpenChanged, NotApplied or MaybeApplied"]
pub enum LimitSetMaxOpenOutcome {
    MaxOpenChanged(MaxOpenChanged),
    NotApplied(LimitSetMaxOpenReason),
    MaybeApplied(MaybeApplied),
}

// ---------------------------------------------------------------------------------------------------------------------
// Steps, waits, node outcomes
// ---------------------------------------------------------------------------------------------------------------------

/// The step or the run ended with no output and with no declared error. `N` is the reason set of its kind.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct NotCompleted<N> {
    pub reason: N,
}

/// How a step did not give its value: a declared error of the task, or `NotCompleted`. `N` is the reason set of
/// `NotCompleted`: [`StepEndReason`] for a task step, [`NodeEndReason`] for a graph node, [`DurableChildEndReason`] or
/// [`GraphChildEndReason`] for a child, the run end reasons of a waited run ([`TaskRunEndReason`], ...).
#[derive(Debug, Clone, PartialEq)]
pub enum StepError<E, N = StepEndReason> {
    Failed(E),
    NotCompleted(NotCompleted<N>),
}

/// The outcome of a step (`ctx.run_step`). "Completed" is `Ok(value)`.
pub type StepOutcome<T, E> = Result<T, StepError<E>>;

/// A graph node that had not ended when a task read its outcome (a member of an any-of join that the join left
/// unended); the task runs without waiting for it. `node` is the id of the node.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeNotEnded {
    pub node: String,
}

/// The outcome of a graph node as a later node gets it: a value, a declared error `E`, a step or run that did not
/// complete (`NotCompleted`, with the reasons of its kind, `NodeSkipped` among them), or a node that had not ended
/// (`NodeNotEnded`). A node that runs a child graph has `N` = `GraphNodeEndReason`.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a node outcome is Completed, Failed, NotCompleted or NodeNotEnded"]
pub enum NodeOutcome<T, E, N = NodeEndReason> {
    Completed(T),
    Failed(E),
    NotCompleted(NotCompleted<N>),
    NodeNotEnded(NodeNotEnded),
}

impl<T, E, N> From<Result<T, StepError<E, N>>> for NodeOutcome<T, E, N> {
    fn from(outcome: Result<T, StepError<E, N>>) -> Self {
        match outcome {
            Ok(value) => NodeOutcome::Completed(value),
            Err(StepError::Failed(error)) => NodeOutcome::Failed(error),
            Err(StepError::NotCompleted(not_completed)) => NodeOutcome::NotCompleted(not_completed),
        }
    }
}

/// A `NotCompleted` writes and reads as the end object of the core's outcome JSON (`kind`, `code`, ...). A code that
/// the reason set `N` does not list is refused when it is read.
impl<N: crate::error_codec::EndReasonWire> serde::Serialize for NotCompleted<N> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_end(&self.reason, serializer)
    }
}
impl<'de, N: crate::error_codec::EndReasonWire> serde::Deserialize<'de> for NotCompleted<N> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::error_codec::deserialize_end::<N, D>(deserializer)
            .map(|reason| NotCompleted { reason })
    }
}
/// A `StepError` writes and reads as the failed half of the core's outcome JSON: a declared error (`kind: "err"` with
/// the code of `E`), or an end object. An outcome that completed is refused when it is read.
impl<E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire> serde::Serialize
    for StepError<E, N>
{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_step_error(self, serializer)
    }
}
impl<'de, E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire> serde::Deserialize<'de>
    for StepError<E, N>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        match crate::error_codec::deserialize_step_outcome::<serde::de::IgnoredAny, E, N, D>(
            deserializer,
        )? {
            Ok(_) => Err(D::Error::custom(
                "an outcome that completed is no step error",
            )),
            Err(error) => Ok(error),
        }
    }
}

failure_display!(StepError<E, N> { Failed(error) => error.code(), NotCompleted(not_completed) => &not_completed.reason } where E: PerennialError + fmt::Debug, N: Reason);

/// `max_wait` passed and the run is still open. `state` is its state then.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StillOpen<S> {
    pub state: S,
}

/// The answer of `wait`: the run completed with its value, or it is still open.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a wait answers Completed or StillOpen"]
pub enum WaitAnswer<T, S> {
    Completed(T),
    StillOpen(StillOpen<S>),
}

/// The other facts of `wait`: the run failed with a declared error (`E`), it ended with no output (`N`: the reasons
/// of its kind), or the run could not be read.
#[derive(Debug, Clone, PartialEq)]
pub enum WaitError<E, N> {
    Failed(E),
    NotCompleted(NotCompleted<N>),
    NotRead(WaitReadReason),
}

failure_display!(WaitError<E, N> { Failed(error) => error.code(), NotCompleted(not_completed) => &not_completed.reason, NotRead(reason) => reason } where E: PerennialError + fmt::Debug, N: Reason);

/// The answer of `wait_change` and `wait_change_after`: the state that the reader saw, or no newer state within
/// `max_wait` (`state`: the run's state then).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a state wait answers Seen or NoChangeYet"]
pub enum ChangeWaitAnswer<V> {
    Seen(Seen<V>),
    NoChangeYet { state: WorkflowRunStateCode },
}

/// The answer of `wait_published` and `wait_published_after`: the value that the reader saw, no more values because
/// the run ended and published none after the token, or no newer value of an open run within `max_wait` (`state`:
/// the run's state then).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a published wait answers Seen, NoMoreValues or NoNewValueYet"]
pub enum PublishedWaitAnswer<V, S> {
    Seen(Seen<V>),
    NoMoreValues { end: RunEndKind },
    NoNewValueYet { state: S },
}

/// The answer of `wait_output`: new chunks of attempt `attempt` after the position asked (at most 1,000 chunks or
/// 4 MiB per read), the place where the output of the attempt was cut, no more output because the task run
/// ended and every chunk after the position was read, or no new chunk within `max_wait`.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "an output wait answers OutputRead, OutputCut, OutputDone or NoOutputYet"]
pub enum OutputWaitAnswer {
    OutputRead {
        attempt: u32,
        chunks: Vec<OutputChunk>,
    },
    /// The output of the attempt of `position` reached the output limit of its task, and every stored chunk was read.
    /// Nothing more of this attempt comes. A read after `position` waits for the next attempt or the end of the run.
    OutputCut {
        position: OutputPosition,
    },
    OutputDone {
        end: RunEndKind,
    },
    NoOutputYet {
        state: TaskRunStateCode,
    },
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
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReplyNotComing {
    pub cause: ReplyNotComingCause,
    pub receiver_end: RunEndKind,
}

/// The answer of `wait_reply`: the reply, no reply can come, or the run is still open and has not replied.
#[derive(Debug, Clone, PartialEq)]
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
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a published read answers Published or NotPublishedYet"]
pub enum PublishedReadAnswer<V> {
    Published(V),
    NotPublishedYet,
}

/// The run that an idempotency key names now: open, or ended.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyedRun<R> {
    Open(KeyedRunOpen<R>),
    Ended(KeyedRunEnded<R>),
}

impl<R> fmt::Display for KeyedRun<R> {
    /// The text form: `OPEN` or `ENDED <end>` (`ENDED COMPLETED`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyedRun::Open(_) => f.write_str("OPEN"),
            KeyedRun::Ended(ended) => write!(
                f,
                "ENDED {}",
                crate::runs::screaming(&format!("{:?}", ended.end))
            ),
        }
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
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct KeyedRunOpen<R> {
    pub run: R,
}

/// The run that an idempotency key names, ended with `end`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct KeyedRunEnded<R> {
    pub run: R,
    pub end: RunEndKind,
}

/// The answer of `run_for_key`: the run that the key names, or no run holds the key (never used, or past its keep
/// window).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a key read answers Found or NoRunForKey"]
pub enum RunForKeyAnswer<R> {
    Found(KeyedRun<R>),
    NoRunForKey,
}

/// The answer of `end_hooks` and `step_end_hooks`: the runs that the end hooks started, or none yet because the
/// subject has not ended.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "an end hooks read answers Found or SubjectNotEnded"]
pub enum EndHooksReadAnswer {
    Found(Vec<RunId>),
    SubjectNotEnded,
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules
// ---------------------------------------------------------------------------------------------------------------------

/// A create may have committed (`reason.retry()` is `SameCallReadsTheState`). `app.repeat` does not take it. The same call
/// again is safe: it answers `ScheduleAlreadyCreated` when the first create committed, and `ScheduleCreated` when it did
/// not.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeScheduleCreated {
    pub reason: LostReply<RepairByReadingTheState>,
}

/// The outcome of `schedules().create`: the data schedule was created, it exists already with this definition, another
/// schedule has this name (a name names one schedule), nothing was created, or the create may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a schedule create answers ScheduleCreated, ScheduleAlreadyCreated, ScheduleNameTaken, ScheduleNotCreated or MaybeScheduleCreated"]
pub enum ScheduleCreateOutcome {
    /// The data schedule `name` was created; `first_fire_at` is its first fire time.
    ScheduleCreated {
        name: String,
        first_fire_at: Timestamp,
    },
    /// A data schedule with this name and this definition exists; nothing was written. `next_fire_at` is its next fire
    /// time, and `None` while the schedule is paused.
    ScheduleAlreadyCreated {
        name: String,
        next_fire_at: Option<Timestamp>,
    },
    /// A schedule with this name exists and has another definition, or the code owns it; nothing was written.
    ScheduleNameTaken,
    ScheduleNotCreated(ScheduleCreateReason),
    MaybeScheduleCreated(MaybeScheduleCreated),
}

/// A fire may have committed (`reason.retry()` is `SameCallReadsTheState`). `app.repeat` does not take it. The same call again
/// is safe: the schedule name and the fire time fix the id of the run, so it answers `AlreadyFired` with that run when
/// the first fire committed, and `Fired` when it did not. After a change of the input or the target of the schedule, a
/// fired time answers `NotFired` (`FireTimeTakenByAnotherRun`) with that run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeFired {
    pub reason: LostReply<RepairByReadingTheState>,
}

/// The outcome of `schedules().fire`: the fire time made a run, it had fired already (`run` is its run), nothing was
/// fired, or the fire may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a fire answers Fired, AlreadyFired, NotFired or MaybeFired"]
pub enum ScheduleFireOutcome {
    Fired {
        fire_time: Timestamp,
        run: AnyRunRef,
        skipped_before: u32,
    },
    AlreadyFired {
        fire_time: Timestamp,
        run: AnyRunRef,
    },
    NotFired(ScheduleFireReason),
    MaybeFired(MaybeFired),
}

// ---------------------------------------------------------------------------------------------------------------------
// The feed
// ---------------------------------------------------------------------------------------------------------------------

/// A register may have committed. The same call again is safe.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeReaderRegistered {
    pub reason: LostReply<RepairBySameCall>,
}

/// The outcome of `feed().register`: the reader is registered at `position`, a reader had this name already (its
/// position stays), nothing was registered, or the register may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a register answers ReaderRegistered, ReaderAlreadyRegistered, ReaderNotRegistered or MaybeReaderRegistered"]
pub enum FeedRegisterOutcome {
    ReaderRegistered { position: crate::runs::FeedPosition },
    ReaderAlreadyRegistered { position: crate::runs::FeedPosition },
    ReaderNotRegistered(FeedRegisterReason),
    MaybeReaderRegistered(MaybeReaderRegistered),
}

/// A remove may have committed. The same call again is safe.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeReaderRemoved {
    pub reason: LostReply<RepairBySameCall>,
}

/// The outcome of `feed().unregister`: the reader was removed, no reader had this name, nothing was removed, or the
/// remove may have committed.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "an unregister answers ReaderRemoved, ReaderAlreadyAbsent, ReaderNotRemoved or MaybeReaderRemoved"]
pub enum FeedUnregisterOutcome {
    ReaderRemoved,
    ReaderAlreadyAbsent,
    ReaderNotRemoved(FeedUnregisterReason),
    MaybeReaderRemoved(MaybeReaderRemoved),
}

/// `feed().acknowledge_and_read` acknowledges `acknowledge_to`; its reply was lost, so the acknowledgment may have happened and no events
/// came back. The same call again is safe.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MaybeAcknowledged {
    pub reason: LostReply<RepairBySameCall>,
}

/// The outcome of `feed().acknowledge_and_read`: events after the reader's position, in feed order (at most 1,000), no event within
/// `max_wait`, the read was refused, or the reply was lost. A reader that saves the position of an event and crashes
/// passes it as `acknowledge_to` and goes on at the next event.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a feed read answers FeedWindow, FeedEmpty, NotRead or MaybeAcknowledged"]
pub enum FeedReadOutcome {
    FeedWindow {
        events: Vec<crate::runs::EventAtPosition<crate::runs::FeedEvent>>,
        last_position: crate::runs::FeedPosition,
    },
    FeedEmpty {
        position: crate::runs::FeedPosition,
    },
    NotRead(FeedReadReason),
    MaybeAcknowledged(MaybeAcknowledged),
}

// ---------------------------------------------------------------------------------------------------------------------
// The replay test, the live check and the worker
// ---------------------------------------------------------------------------------------------------------------------

/// Open runs of one version that this build would quarantine at the same first difference.
#[derive(Debug, Clone, PartialEq)]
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
    /// The body called `new_segment` and the call was refused during the replay (open steps remain, or the carried value is too large or does not encode).
    BodyNewSegmentRefused,
    /// The body returned a declared workflow failure during the replay.
    BodyWorkflowFailed,
    /// The body called a context method with an argument that the call refuses.
    BodyCallInvalid,
    /// The body made a recorded call that the next wake-up makes again.
    BodyCallDeferred,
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
#[derive(Debug, Clone, PartialEq)]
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
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReplayReport {
    pub tested: u32,
    pub not_tested: u32,
    pub could_not_test: Vec<ReplayCouldNotTestGroup>,
}

/// The answer of `ops().replay_test`. If this build would quarantine a run, the answer is `ReplayFoundProblems`,
/// also when other runs could not be tested.
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a replay test answers ReplayClean, ReplayFoundProblems or ReplayIncomplete"]
pub enum ReplayAnswer {
    /// Every open run replays on this build with no problem.
    ReplayClean { report: ReplayReport },
    /// This build would quarantine open runs (`groups` is not empty). `report` holds the counts of the test.
    ReplayFoundProblems {
        groups: Vec<ReplayQuarantineGroup>,
        report: ReplayReport,
    },
    /// No problem found, but some runs were not tested (`report.could_not_test` or `report.not_tested`).
    ReplayIncomplete { report: ReplayReport },
}

/// The answer of `ops().check_live`: no problem, or the problems and findings of this build against the live
/// database (`problems` is not empty).
#[derive(Debug, Clone, PartialEq)]
#[must_use = "a live check answers LiveCheckPassed or LiveCheckReport"]
pub enum LiveCheckAnswer {
    LiveCheckPassed {
        /// The installation id line of the database.
        installation: String,
        /// The samples of stored values that the check could not fill in its time. They are no finding.
        short_samples: Vec<ShortSample>,
    },
    LiveCheckReport {
        /// What blocks a start.
        problems: Vec<crate::client::ConfigProblem>,
        /// What does not block a start. One of the two lists has an entry.
        findings: Vec<crate::client::ConfigProblem>,
        /// The installation id line of the database.
        installation: String,
        /// The samples of stored values that the check could not fill in its time. They are no finding.
        short_samples: Vec<ShortSample>,
    },
}

/// A sample of stored values that the live check could not fill: it stopped the read of the table at its time bound,
/// before the oldest row. It judged the newest values only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShortSample {
    /// Whose values the sample holds: a task, a workflow version, a step, or the value codec.
    pub values_of: String,
    /// The values that the check judged.
    pub judged: usize,
    /// The values that a full sample holds.
    pub wanted: usize,
    /// The rows of the table that the check read, from the newest one on.
    pub rows_read: u64,
}

/// The answer of `ops().install_outbox`: the call created the outbox table and its queue index, or the table and
/// index were already those of this build. A refusal is `OutboxNotInstalled`.
#[derive(Debug, Clone)]
#[must_use = "install_outbox answers OutboxInstalled, OutboxAlreadyCurrent or OutboxNotInstalled"]
pub enum OutboxInstallOutcome {
    OutboxInstalled,
    OutboxAlreadyCurrent,
    OutboxNotInstalled(OutboxInstallReason),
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
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkerStopped {
    pub cause: WorkerStopCause,
    pub stopped_at: Timestamp,
}

/// What the close of a client found. A close that comes while another client of the same connections closes waits for
/// the end of that close and gives the same outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseOutcome {
    /// The client made no call that needs the database, so there was no connection to close.
    NeverConnected,
    /// The client was closed before, through this client or another client that shares its connections.
    AlreadyClosed,
    /// The connections are closed. Every call in flight that writes ended before.
    Closed,
    /// The connections are closed, and `unfinished` calls that write did not end within 5 seconds. Nobody knows
    /// whether they committed: read the state of their runs before you make them again. The client logs this as a
    /// warning.
    ClosedWithWritesUnfinished { unfinished: usize },
}

/// The name of every outcome of every call, for a log line or a metric label. `text()` gives the stable text
/// (`"NOT_SENT"`).
// `OutcomeKind` is exported in all three clients. The Rust outcome types do not
// carry it: a `match` on the outcome enums names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutcomeKind {
    Ok,
    Err,
    Sent,
    NotSent,
    MaybeSent,
    MaybeKeyedSent,
    KeyConflict,
    BatchSent,
    MaybeBatchSent,
    MaybeKeyedBatchSent,
    Started,
    NotStarted,
    MaybeStarted,
    MaybeKeyedStarted,
    BatchStarted,
    MaybeBatchStarted,
    MaybeKeyedBatchStarted,
    Signaled,
    NotSignaled,
    MaybeSignaled,
    MaybeKeyedSignaled,
    SignaledOpenRun,
    StartedWithSignal,
    NotSignaledOrStarted,
    MaybeSignaledOrStarted,
    Rerun,
    NotRerun,
    MaybeRerun,
    MaybeKeyedRerun,
    SentOnCommit,
    BatchSentOnCommit,
    StartedOnCommit,
    BatchStartedOnCommit,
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
    ScheduleCreated,
    ScheduleAlreadyCreated,
    ScheduleNameTaken,
    ScheduleNotCreated,
    MaybeScheduleCreated,
    Fired,
    AlreadyFired,
    AlreadySent,
    AlreadyStarted,
    AlreadyRerun,
    KeyedBatchSent,
    KeyedBatchStarted,
    NotFired,
    MaybeFired,
    ReaderRegistered,
    ReaderAlreadyRegistered,
    ReaderNotRegistered,
    MaybeReaderRegistered,
    ReaderRemoved,
    ReaderAlreadyAbsent,
    ReaderNotRemoved,
    MaybeReaderRemoved,
    FeedWindow,
    FeedEmpty,
    MaybeAcknowledged,
    Completed,
    NotCompleted,
    StillOpen,
    NodeNotEnded,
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
    NoMoreValues,
    NoNewValueYet,
    OutputRead,
    OutputCut,
    OutputDone,
    NoOutputYet,
    RunEndedValueTooLarge,
    ReplayClean,
    ReplayFoundProblems,
    ReplayIncomplete,
    NotTested,
    LiveCheckPassed,
    LiveCheckReport,
    NotChecked,
    OutboxInstalled,
    OutboxAlreadyCurrent,
    OutboxNotInstalled,
    TimeReached,
    SignalReceived,
    EndRequested,
    StopRequested,
    NoStopRequest,
    First,
    FirstOfList,
    Committed,
    RolledBack,
    NotCommitted,
    MaybeCommitted,
}

impl OutcomeKind {
    /// The stable text of the outcome (`NotSent` gives `"NOT_SENT"`).
    pub fn text(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Err => "ERR",
            Self::Sent => "SENT",
            Self::NotSent => "NOT_SENT",
            Self::MaybeSent => "MAYBE_SENT",
            Self::MaybeKeyedSent => "MAYBE_KEYED_SENT",
            Self::KeyConflict => "KEY_CONFLICT",
            Self::BatchSent => "BATCH_SENT",
            Self::MaybeBatchSent => "MAYBE_BATCH_SENT",
            Self::MaybeKeyedBatchSent => "MAYBE_KEYED_BATCH_SENT",
            Self::Started => "STARTED",
            Self::NotStarted => "NOT_STARTED",
            Self::MaybeStarted => "MAYBE_STARTED",
            Self::MaybeKeyedStarted => "MAYBE_KEYED_STARTED",
            Self::BatchStarted => "BATCH_STARTED",
            Self::MaybeBatchStarted => "MAYBE_BATCH_STARTED",
            Self::MaybeKeyedBatchStarted => "MAYBE_KEYED_BATCH_STARTED",
            Self::Signaled => "SIGNALED",
            Self::NotSignaled => "NOT_SIGNALED",
            Self::MaybeSignaled => "MAYBE_SIGNALED",
            Self::MaybeKeyedSignaled => "MAYBE_KEYED_SIGNALED",
            Self::SignaledOpenRun => "SIGNALED_OPEN_RUN",
            Self::StartedWithSignal => "STARTED_WITH_SIGNAL",
            Self::NotSignaledOrStarted => "NOT_SIGNALED_OR_STARTED",
            Self::MaybeSignaledOrStarted => "MAYBE_SIGNALED_OR_STARTED",
            Self::Rerun => "RERUN",
            Self::NotRerun => "NOT_RERUN",
            Self::MaybeRerun => "MAYBE_RERUN",
            Self::MaybeKeyedRerun => "MAYBE_KEYED_RERUN",
            Self::SentOnCommit => "SENT_ON_COMMIT",
            Self::BatchSentOnCommit => "BATCH_SENT_ON_COMMIT",
            Self::StartedOnCommit => "STARTED_ON_COMMIT",
            Self::BatchStartedOnCommit => "BATCH_STARTED_ON_COMMIT",
            Self::RerunOnCommit => "RERUN_ON_COMMIT",
            Self::SendHeld => "SEND_HELD",
            Self::StartHeld => "START_HELD",
            Self::SendBatchHeld => "SEND_BATCH_HELD",
            Self::StartBatchHeld => "START_BATCH_HELD",
            Self::SignalHeld => "SIGNAL_HELD",
            Self::SignalOrStartHeld => "SIGNAL_OR_START_HELD",
            Self::RerunHeld => "RERUN_HELD",
            Self::CallNotCommittedYet => "CALL_NOT_COMMITTED_YET",
            Self::CallNotYetApplied => "CALL_NOT_YET_APPLIED",
            Self::CallNotCommitted => "CALL_NOT_COMMITTED",
            Self::Applied => "APPLIED",
            Self::AlreadyInTargetState => "ALREADY_IN_TARGET_STATE",
            Self::NotApplied => "NOT_APPLIED",
            Self::MaybeApplied => "MAYBE_APPLIED",
            Self::EndRequestRecorded => "END_REQUEST_RECORDED",
            Self::EarlierEndRequestKept => "EARLIER_END_REQUEST_KEPT",
            Self::VersionMoveRecorded => "VERSION_MOVE_RECORDED",
            Self::MaxOpenChanged => "MAX_OPEN_CHANGED",
            Self::ScheduleCreated => "SCHEDULE_CREATED",
            Self::ScheduleAlreadyCreated => "SCHEDULE_ALREADY_CREATED",
            Self::ScheduleNameTaken => "SCHEDULE_NAME_TAKEN",
            Self::ScheduleNotCreated => "SCHEDULE_NOT_CREATED",
            Self::MaybeScheduleCreated => "MAYBE_SCHEDULE_CREATED",
            Self::Fired => "FIRED",
            Self::AlreadyFired => "ALREADY_FIRED",
            Self::AlreadySent => "ALREADY_SENT",
            Self::AlreadyStarted => "ALREADY_STARTED",
            Self::AlreadyRerun => "ALREADY_RERUN",
            Self::KeyedBatchSent => "KEYED_BATCH_SENT",
            Self::KeyedBatchStarted => "KEYED_BATCH_STARTED",
            Self::NotFired => "NOT_FIRED",
            Self::MaybeFired => "MAYBE_FIRED",
            Self::ReaderRegistered => "READER_REGISTERED",
            Self::ReaderAlreadyRegistered => "READER_ALREADY_REGISTERED",
            Self::ReaderNotRegistered => "READER_NOT_REGISTERED",
            Self::MaybeReaderRegistered => "MAYBE_READER_REGISTERED",
            Self::ReaderRemoved => "READER_REMOVED",
            Self::ReaderAlreadyAbsent => "READER_ALREADY_ABSENT",
            Self::ReaderNotRemoved => "READER_NOT_REMOVED",
            Self::MaybeReaderRemoved => "MAYBE_READER_REMOVED",
            Self::FeedWindow => "FEED_WINDOW",
            Self::FeedEmpty => "FEED_EMPTY",
            Self::MaybeAcknowledged => "MAYBE_ACKNOWLEDGED",
            Self::Completed => "COMPLETED",
            Self::NotCompleted => "NOT_COMPLETED",
            Self::StillOpen => "STILL_OPEN",
            Self::NodeNotEnded => "NODE_NOT_ENDED",
            Self::NotRead => "NOT_READ",
            Self::Replied => "REPLIED",
            Self::ReplyNotComing => "REPLY_NOT_COMING",
            Self::Found => "FOUND",
            Self::Published => "PUBLISHED",
            Self::NotPublishedYet => "NOT_PUBLISHED_YET",
            Self::NoRunForKey => "NO_RUN_FOR_KEY",
            Self::SubjectNotEnded => "SUBJECT_NOT_ENDED",
            Self::Seen => "SEEN",
            Self::NoChangeYet => "NO_CHANGE_YET",
            Self::NoMoreValues => "NO_MORE_VALUES",
            Self::NoNewValueYet => "NO_NEW_VALUE_YET",
            Self::OutputRead => "OUTPUT_READ",
            Self::OutputCut => "OUTPUT_CUT",
            Self::OutputDone => "OUTPUT_DONE",
            Self::NoOutputYet => "NO_OUTPUT_YET",
            Self::RunEndedValueTooLarge => "RUN_ENDED_VALUE_TOO_LARGE",
            Self::ReplayClean => "REPLAY_CLEAN",
            Self::ReplayFoundProblems => "REPLAY_FOUND_PROBLEMS",
            Self::ReplayIncomplete => "REPLAY_INCOMPLETE",
            Self::NotTested => "NOT_TESTED",
            Self::LiveCheckPassed => "LIVE_CHECK_PASSED",
            Self::LiveCheckReport => "LIVE_CHECK_REPORT",
            Self::NotChecked => "NOT_CHECKED",
            Self::OutboxInstalled => "OUTBOX_INSTALLED",
            Self::OutboxAlreadyCurrent => "OUTBOX_ALREADY_CURRENT",
            Self::OutboxNotInstalled => "OUTBOX_NOT_INSTALLED",
            Self::TimeReached => "TIME_REACHED",
            Self::SignalReceived => "SIGNAL_RECEIVED",
            Self::EndRequested => "END_REQUESTED",
            Self::StopRequested => "STOP_REQUESTED",
            Self::NoStopRequest => "NO_STOP_REQUEST",
            Self::First => "FIRST",
            Self::FirstOfList => "FIRST_OF_LIST",
            Self::Committed => "COMMITTED",
            Self::RolledBack => "ROLLED_BACK",
            Self::NotCommitted => "NOT_COMMITTED",
            Self::MaybeCommitted => "MAYBE_COMMITTED",
        }
    }
}

#[cfg(test)]
mod outcome_kind_tests {
    use super::*;

    #[test]
    fn a_node_that_had_not_ended_has_the_outcome_kind_node_not_ended() {
        assert_eq!(OutcomeKind::NodeNotEnded.text(), "NODE_NOT_ENDED");
    }
}

#[cfg(test)]
mod end_request_code_tests {
    use crate::code_sets::{CommandRequestEndDeploy, ReasonCode};

    /// An end request stores a payload, so the value codec, the stored value limit and the cluster settings can refuse
    /// it: each code is a reason of `NotApplied`, and no defect.
    #[test]
    fn an_end_request_answers_each_refusal_of_its_stored_payload() {
        for code in [
            ReasonCode::ValueCodecRefused,
            ReasonCode::ValueOverRegisteredLimit,
            ReasonCode::ClusterSettingsNotRegistered,
        ] {
            assert!(CommandRequestEndDeploy::try_from(code).is_ok(), "{code:?}");
        }
    }
}

#[cfg(test)]
mod replay_found_problems_tests {
    use super::*;

    #[test]
    fn replay_found_problems_keeps_the_report_of_the_test() {
        let answer = ReplayAnswer::ReplayFoundProblems {
            groups: vec![ReplayQuarantineGroup {
                workflow_name: "order".to_owned(),
                workflow_version: 1,
                first_difference: "FIRST_DIFFERENCE".to_owned(),
                runs: Vec::new(),
                total: 1,
            }],
            report: ReplayReport {
                tested: 4,
                not_tested: 2,
                could_not_test: Vec::new(),
            },
        };
        match answer {
            ReplayAnswer::ReplayFoundProblems { report, .. } => {
                assert_eq!((report.tested, report.not_tested), (4, 2));
            }
            _ => panic!("ReplayFoundProblems lost its report"),
        }
    }
}

#[cfg(test)]
mod maybe_reason_tests {
    use super::*;

    fn applied_reason(m: &MaybeApplied) -> &LostReply<RepairByReadingTheState> {
        &m.reason
    }

    fn created_reason(m: &MaybeScheduleCreated) -> &LostReply<RepairByReadingTheState> {
        &m.reason
    }

    fn fired_reason(m: &MaybeFired) -> &LostReply<RepairByReadingTheState> {
        &m.reason
    }

    #[test]
    fn a_maybe_of_a_command_a_create_and_a_fire_is_repaired_by_the_call_that_reads_the_state() {
        let _probes = (
            applied_reason as fn(&MaybeApplied) -> &LostReply<RepairByReadingTheState>,
            created_reason as fn(&MaybeScheduleCreated) -> &LostReply<RepairByReadingTheState>,
            fired_reason as fn(&MaybeFired) -> &LostReply<RepairByReadingTheState>,
        );
    }
}
