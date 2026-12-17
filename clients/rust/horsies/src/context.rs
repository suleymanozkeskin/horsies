//! What code sees inside a worker: a task attempt and its no-wait app, the durable context, the stop of a durable
//! body, wait members and the answers of the waits, and end hook inputs. The blocking forms are in
//! [`crate::blocking`].

use std::fmt;
use std::marker::PhantomData;
use std::time::Duration;

use crate::definitions::{
    DatabaseStepCall, DurableFunction, EndHook, HorsiesError, InlineStepCall, NoError, Once, Patch, PublishedValue,
    SignalCall, StartCall, TaskCall, TimeBound, Value,
};
use crate::outcomes::{
    OutcomeKind,
    BatchSendError, BatchSent, BatchStartError, BatchStarted, CommandApplied, CommandError, EndRequestAnswer,
    KeyedSent, KeyedStarted, NotCompleted, PublishedAnswer, Repeatable, ReplyNotComing, SendError, Sent, SignalError,
    SignalOrStartError, Signaled, SignaledOrStarted, StartError, Started, StepError, StepOutcome, VersionMoveRecorded,
};
use crate::code_sets::*;
use crate::reasons::*;
use crate::runs::{
    ChangeToken, ChildOutcome, DurableRunRef, GraphRunRef, Origin, QuarantineId, RunEndKind, RunOutcome, RunRef, RunningSteps,
    Seen, StepEndKind, StopRequested, TaskRunId, TaskRunRef, Timestamp, WorkerId, WorkflowRef, WorkflowRunId,
    WorkflowRunState,
};
use crate::sealed::Sealed;

// ---------------------------------------------------------------------------------------------------------------------
// Task attempts
// ---------------------------------------------------------------------------------------------------------------------

/// The live output of one attempt: an ordered history of byte chunks (at most 65,536 bytes per chunk). Chunk
/// numbers start again at 1 in every attempt. A write gives no outcome: horsies records a failed write (a lost claim,
/// the output bound, an inline step), and the attempt goes on.
#[derive(Debug)]
pub struct OutputWriter {
    attempt: u32,
}

impl OutputWriter {
    pub async fn write(&self, chunk: &[u8]) {
        unimplemented!("API v10 design crate")
    }
}

/// The calls of a task body that send, start, read or command other work. It has no wait: a body must not hold its
/// seat while another run needs one. `state` and `published` are one-shot reads. The outcomes are the ones of the
/// client; a command adds `CommandOnOwnRun`.
#[derive(Debug)]
pub struct NoWaitApp {
    attempt: u32,
}

impl NoWaitApp {
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<TaskRunRef<In, T, E>>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<KeyedSent<TaskRunRef<In, T, E>>, SendError<TaskRunRef<In, T, E>, KeyedSendReason, LostReply<RepairBySameCall>>> {
        unimplemented!("API v10 design crate")
    }
    /// 1 to 1,000 unkeyed sends in one transaction.
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSent<TaskRunRef<In, T, E>>, BatchSendError<TaskRunRef<In, T, E>>> {
        unimplemented!("API v10 design crate")
    }
    /// 1 to 1,000 keyed sends in one transaction.
    pub async fn send_batch_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<BatchSent<TaskRunRef<In, T, E>>, BatchSendError<TaskRunRef<In, T, E>, KeyedBatchSendReason, LostReply<RepairBySameCall>>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn start<S: StartCall>(&self, call: S) -> Result<Started<S::Run>, StartError<S::Run>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> Result<KeyedStarted<S::Run>, StartError<S::Run, KeyedStartReason, LostReply<RepairBySameCall>>> {
        unimplemented!("API v10 design crate")
    }
    /// 1 to 1,000 unkeyed starts of one workflow in one transaction.
    pub async fn start_batch<S: StartCall>(
        &self,
        calls: Vec<S>,
    ) -> Result<BatchStarted<S::Run>, BatchStartError<S::Run>> {
        unimplemented!("API v10 design crate")
    }
    /// 1 to 1,000 keyed starts of one workflow in one transaction.
    pub async fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> Result<BatchStarted<S::Run>, BatchStartError<S::Run, KeyedBatchStartReason, LostReply<RepairBySameCall>>> {
        unimplemented!("API v10 design crate")
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: LostReplyRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<Signaled<R>, SignalError<R, SignalReason, LostReply<K>>> {
        unimplemented!("API v10 design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: LostReplyRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignaledOrStarted<S::Run, R>, SignalOrStartError<S::Run, R>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadReason> {
        unimplemented!("API v10 design crate")
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub async fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<crate::outcomes::EncodedWorkflowRunRef, WorkflowRunReadReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedAnswer<V>, PublishedReadReason> {
        unimplemented!("API v10 design crate")
    }
    /// Repairs a lost reply: finds the first call, or makes the same request now with the same run id.
    pub async fn repeat<M: Repeatable>(&self, maybe: M) -> M::Outcome {
        unimplemented!("API v10 design crate")
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<R::NoWaitCancelReason>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<NoWaitWorkflowCommandReason>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<NoWaitWorkflowCommandReason>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<NoWaitUnblockReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<NoWaitWorkflowCommandReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestAnswer, CommandError<NoWaitRequestEndReason>> {
        unimplemented!("API v10 design crate")
    }
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, CommandError<NoWaitVersionMoveReason>> {
        unimplemented!("API v10 design crate")
    }
}

/// One attempt of a task run, as its `async fn` body sees it.
#[derive(Debug)]
pub struct Attempt {
    output: OutputWriter,
    app: NoWaitApp,
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    /// The same text in every attempt of this task run: the idempotency key of an outside system that compares keys
    /// for equality.
    pub fn operation_key(&self) -> &str {
        unimplemented!("API v10 design crate")
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        unimplemented!("API v10 design crate")
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run(&self) -> &TaskRunId {
        unimplemented!("API v10 design crate")
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        unimplemented!("API v10 design crate")
    }
    pub fn worker(&self) -> &WorkerId {
        unimplemented!("API v10 design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API v10 design crate")
    }
    /// The top-level origin of this run's lineage (through steps, children, reruns and end hooks).
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API v10 design crate")
    }
    /// The stop request that reached the attempt, or none.
    pub fn stop_request(&self) -> StopRequestAnswer {
        unimplemented!("API v10 design crate")
    }
    /// Publishes the latest value of a declared name. No outcome: horsies records a failed publish, and the attempt
    /// goes on.
    pub async fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        unimplemented!("API v10 design crate")
    }
    /// The latest value that this task run published under this name (an earlier attempt, or this one).
    pub async fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<PublishedAnswer<V>, AttemptReadReason> {
        unimplemented!("API v10 design crate")
    }
}

/// The answer of `attempt.stop_request()`.
#[derive(Debug, Clone)]
#[must_use = "a stop request answer says whether a stop request came"]
pub enum StopRequestAnswer {
    StopRequested(StopRequested),
    NoStopRequest,
}

// ---------------------------------------------------------------------------------------------------------------------
// Wait members and the answers of the waits
// ---------------------------------------------------------------------------------------------------------------------

/// A member of a wait (`wait_first`, a graph signal wait). `A` is what the wait answers when this member comes first.
#[derive(Debug)]
pub struct WaitMember<A> {
    pub(crate) kind: WaitMemberKind,
    answer: PhantomData<fn() -> A>,
}

/// What a [`WaitMember`] waits for. A wait on a run's change (end, state, published value, reply) has its own variants.
#[derive(Debug, Clone)]
pub(crate) enum WaitMemberKind {
    /// The next signal of this name, with this match key or with none.
    Signal { name: &'static str, match_key: Option<String> },
    /// The end request of the run.
    EndRequest,
}

impl<P, R> WaitMember<SignalReceived<P, R>> {
    /// A member that waits for the signal `name` (with `match_key`, or with none).
    pub(crate) fn of_signal(name: &'static str, match_key: Option<String>) -> WaitMember<SignalReceived<P, R>> {
        WaitMember { kind: WaitMemberKind::Signal { name, match_key }, answer: PhantomData }
    }
}

impl WaitMember<EndRequested> {
    /// A member that waits for the end request of the run.
    pub(crate) fn of_end_request() -> WaitMember<EndRequested> {
        WaitMember { kind: WaitMemberKind::EndRequest, answer: PhantomData }
    }
}

/// A step or a child run that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
#[derive(Debug)]
pub struct Pending<A> {
    step: u32,
    answer: PhantomData<fn() -> A>,
}

impl<A> Clone for Pending<A> {
    fn clone(&self) -> Self {
        Pending { step: self.step, answer: PhantomData }
    }
}

/// A member of `wait_first`: a [`WaitMember`] or a [`Pending`]. Sealed: a program cannot add a member kind.
pub trait AnyWaitMember: Sealed {
    type Answer;
}

impl<A> Sealed for WaitMember<A> {}
impl<A> AnyWaitMember for WaitMember<A> {
    type Answer = A;
}
impl<A> Sealed for Pending<A> {}
impl<A> AnyWaitMember for Pending<A> {
    type Answer = A;
}

/// A signal that a wait took. Reply with `ctx.reply(&received, value)`; a second reply is a defect (a panic).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalReceived<P, R> {
    pub payload: P,
    pub match_key: Option<String>,
    pub sent_at: Timestamp,
    reply: PhantomData<fn() -> R>,
}

/// A wait took the run's end request. If the run has not ended at `window_ends_at`, it ends cancelled.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EndRequested {
    pub requested_at: Timestamp,
    pub window_ends_at: Timestamp,
    pub reason: String,
}

impl EndRequested {
    /// The stop of a body that accepts the end request: the run ends cancelled (`EndRequestAcceptedByCode`).
    pub fn end_run_cancelled<E>(&self) -> RunStop<E> {
        unimplemented!("API v10 design crate")
    }
}

/// The `until` bound of a wait came first.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TimeReached {
    pub reached_at: Timestamp,
}

/// `ChangeOf::end` saw the run end with a value over the recorded value maximum; read its outcome outside the run
/// with `wait`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunEndedValueTooLarge {
    pub end: RunEndKind,
}

/// The answer of `ChangeOf::end`: how the run ended (`Ok(value)` is completed; `StepError` holds a declared error
/// or `NotCompleted`), or that its value is too large to record.
#[must_use = "a run end answers Ended or RunEndedValueTooLarge"]
pub enum RunEndAnswer<R: RunRef> {
    Ended(RunOutcome<R>),
    RunEndedValueTooLarge(RunEndedValueTooLarge),
}

impl<R: RunRef> fmt::Debug for RunEndAnswer<R>
where
    R::Output: fmt::Debug,
    R::Error: fmt::Debug,
    R::EndReason: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ended(outcome) => f.debug_tuple("Ended").field(outcome).finish(),
            Self::RunEndedValueTooLarge(too_large) => f.debug_tuple("RunEndedValueTooLarge").field(too_large).finish(),
        }
    }
}

/// The answer of `ChangeOf::reply`: the reply, or no reply can come.
#[derive(Debug, Clone)]
#[must_use = "a reply answers Replied or ReplyNotComing"]
pub enum ReplyAnswer<R> {
    Replied(R),
    ReplyNotComing(ReplyNotComing),
}

/// Waits of a durable function on another run: its end, its state, a published value, a reply.
#[derive(Debug, Clone, Copy)]
pub struct ChangeOf;

impl ChangeOf {
    /// Waits for `run` to end.
    pub fn end<R: RunRef>(run: &R) -> WaitMember<Result<RunEndAnswer<R>, R::ChangeOfEndReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Answers a workflow run's state at once, with its change token. A task run has no state wait: wait for its end
    /// or a published value.
    pub fn state<W: WorkflowRef>(run: &W) -> WaitMember<Result<Seen<WorkflowRunState>, RecordedReadReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Waits for a workflow run's next state change after `after`.
    pub fn state_after<W: WorkflowRef>(
        run: &W,
        after: ChangeToken,
    ) -> WaitMember<Result<Seen<WorkflowRunState>, ChangeOfStateAfterReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Answers the latest published value at once if one exists, else waits for the first one.
    pub fn published<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
    ) -> WaitMember<Result<Seen<V>, ChangeOfPublishedReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Waits for the next published value after `after`.
    pub fn published_after<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> WaitMember<Result<Seen<V>, ChangeOfPublishedAfterReason>> {
        unimplemented!("API v10 design crate")
    }
    /// Waits for the reply to a signal whose reply type crosses the wire.
    pub fn reply<R: Value>(signaled: &Signaled<R>) -> WaitMember<Result<ReplyAnswer<R>, ChangeOfReplyReason>> {
        unimplemented!("API v10 design crate")
    }
}

/// The members of a `wait_first`, `wait_all_until` or `wait_all_or_signal`: a tuple of 1 to 8 members.
pub trait WaitFirstMembers: Sealed {
    type Answer;
    type AllAnswers;
}

/// The members of `wait_all` and `stop_steps`: a tuple of 1 to 8 [`Pending`]s; `wait_all` answers their ends in
/// order.
pub trait WaitAllMembers: Sealed {
    type Answers;
}

/// The answer of a `wait_first` of 1 member: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf1<A> {
    First(A),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 2 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf2<A, B> {
    First(A),
    Second(B),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 3 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf3<A, B, C> {
    First(A),
    Second(B),
    Third(C),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 4 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf4<A, B, C, D> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 5 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf5<A, B, C, D, E> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 6 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf6<A, B, C, D, E, F> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 7 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf7<A, B, C, D, E, F, G> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    Seventh(G),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first` of 8 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf8<A, B, C, D, E, F, G, H> {
    First(A),
    Second(B),
    Third(C),
    Fourth(D),
    Fifth(E),
    Sixth(F),
    Seventh(G),
    Eighth(H),
    TimeReached(TimeReached),
}

// v10 decision (lead 2026-12-16, (4)): Rust has no anonymous named sums, so the answer of a `wait_first` is `FirstOfN`
// with one variant per member in order, written out per arity.
macro_rules! first_of {
    ($name:ident { $($param:ident),+ }) => {
        impl<$($param: AnyWaitMember),+> Sealed for ($($param,)+) {}
        impl<$($param: AnyWaitMember),+> WaitFirstMembers for ($($param,)+) {
            type Answer = $name<$($param::Answer),+>;
            type AllAnswers = ($($param::Answer,)+);
        }
        impl<$($param),+> WaitAllMembers for ($(Pending<$param>,)+) {
            type Answers = ($($param,)+);
        }
    };
}

first_of!(FirstOf1 { A });
first_of!(FirstOf2 { A, B });
first_of!(FirstOf3 { A, B, C });
first_of!(FirstOf4 { A, B, C, D });
first_of!(FirstOf5 { A, B, C, D, E });
first_of!(FirstOf6 { A, B, C, D, E, F });
first_of!(FirstOf7 { A, B, C, D, E, F, G });
first_of!(FirstOf8 { A, B, C, D, E, F, G, H });

// ---------------------------------------------------------------------------------------------------------------------
// The stop of a durable body
// ---------------------------------------------------------------------------------------------------------------------

/// The cancelled end that an end request asked for. Only `EndRequested::end_run_cancelled` makes it.
#[derive(Debug, Clone)]
pub struct EndRunCancelled {
    requested_at: Timestamp,
}

/// The roll-over of a long-lived run into a fresh record with the same run id. Only `new_segment` makes it.
#[derive(Debug, Clone)]
pub struct NewSegment {
    segment: u32,
}

/// A step or a child run that did not complete, as the stop of a body names it.
#[derive(Debug, Clone)]
pub enum StepNotCompleted {
    /// A task step (queued, inline or database step).
    Step(NotCompleted<StepEndReason>),
    /// A child durable function.
    DurableChild(NotCompleted<DurableChildEndReason>),
    /// A child graph.
    GraphChild(NotCompleted<GraphChildEndReason>),
}

macro_rules! call_failure {
    ($($variant:ident($reason:ty)),* $(,)?) => {
        /// The failed outcome of a `ctx` call that a body returns (`?` on the call). The run ends failed with the
        /// built-in code `FailedOutcomeReturned`, and this reason is its cause.
        #[derive(Debug, Clone)]
        pub enum CallFailure {
            $($variant($reason),)*
        }
        impl Reason for CallFailure {
            fn code(&self) -> ReasonCode { match self { $(Self::$variant(reason) => reason.code(),)* } }
            fn retry(&self) -> RetryCondition { match self { $(Self::$variant(reason) => reason.retry(),)* } }
            fn subject(&self) -> &ReasonSubject { match self { $(Self::$variant(reason) => reason.subject(),)* } }
            fn detail(&self) -> &str { match self { $(Self::$variant(reason) => reason.detail(),)* } }
        }
        impl fmt::Display for CallFailure {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}: {}", self.code(), self.detail())
            }
        }
        $(
            impl<E> From<$reason> for RunStop<E> {
                fn from(reason: $reason) -> RunStop<E> {
                    RunStop::CallFailed(CallFailure::$variant(reason))
                }
            }
        )*
    };
}

// v10 decision: a durable body can return the failed outcome of a `ctx` call (`?`), as Python and TypeScript bodies
// can; the run ends failed with `FailedOutcomeReturned` and the reason as its cause.
call_failure!(
    NewRun(RecordedNewRunReason),
    KeyedNewRun(RecordedKeyedNewRunReason),
    Signal(RecordedSignalReason),
    SignalOrStart(RecordedSignalOrStartReason),
    Read(RecordedReadReason),
    ValueRead(RecordedValueReadReason),
    TaskCancel(RecordedTaskCancelReason),
    WorkflowCommand(RecordedWorkflowCommandReason),
    RequestEnd(RecordedRequestEndReason),
    Unblock(RecordedUnblockReason),
    VersionMove(RecordedVersionMoveReason),
    ChangeOfTaskEnd(ChangeOfTaskEndReason),
    ChangeOfWorkflowEnd(ChangeOfWorkflowEndReason),
    ChangeOfStateAfter(ChangeOfStateAfterReason),
    ChangeOfPublished(ChangeOfPublishedReason),
    ChangeOfPublishedAfter(ChangeOfPublishedAfterReason),
    ChangeOfReply(ChangeOfReplyReason),
    Record(InvalidCall<RecordedValueInvalid>),
    NewSegment(NewSegmentWithOpenSteps),
);

/// Why a task body gives no output. The body returns `Result<T, AttemptStop<E>>`: a declared error becomes a stop
/// with `.into()` or `?`, and so does the failed outcome (`Not…` or `Maybe…`) of an `attempt.app()` call or of an
/// attempt read. The retry policy then decides: a declared error by its code, a returned call failure by
/// `BuiltInCode::FailedOutcomeReturned`. A body that saw a stop request ends cleanly with `Stopped`.
// v10 decision (lead 2026-12-16 (7)): a task body may return the failed outcome of one of its calls, a `Maybe…` too,
// as Python and TypeScript bodies can.
#[derive(Debug, Clone)]
pub enum AttemptStop<E> {
    /// The attempt fails with a declared error.
    Failed(E),
    /// The attempt fails with the failed outcome of a call (`FailedOutcomeReturned`).
    CallFailed(AttemptCallFailure),
    /// The body ends cleanly after the stop request that `attempt.stop_request()` gave it. The end follows the cause
    /// of the request: a cancel cause (`TaskRunCancel`, `TaskRunCancelByRun`, `WorkflowRunEnding`,
    /// `StoppedByWorkflowCode`) ends the run `Cancelled` with that cancel cause; `WorkerDraining` releases the attempt
    /// (no failure, no retry; the run waits for the next claim); `TimeoutPassed`, `WakeUpTimeLimit` and `ClaimLost`
    /// keep the end that horsies writes for them.
    Stopped(StopRequested),
}

/// `Err(requested.into())`: the clean end after a stop request (only horsies makes a `StopRequested`).
impl<E> From<StopRequested> for AttemptStop<E> {
    fn from(requested: StopRequested) -> AttemptStop<E> {
        AttemptStop::Stopped(requested)
    }
}

/// The failed outcome of an `attempt.app()` call or an attempt read, as a task body returns it. Only a conversion
/// from a failed outcome makes one.
#[derive(Debug, Clone)]
pub enum AttemptCallFailure {
    /// A `Not…` outcome: the call wrote nothing (or read nothing).
    Not { outcome: OutcomeKind, reason: ReasonFacts },
    /// A `Maybe…` outcome: the write may have committed; `runs` are the runs that may exist.
    Maybe { outcome: OutcomeKind, runs: Vec<RunId>, reason: ReasonFacts },
}

/// The facts of the reason of a returned call failure, copied from its typed reason.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReasonFacts {
    pub code: ReasonCode,
    pub retry: RetryCondition,
    pub subject: ReasonSubject,
    pub detail: String,
}

impl<E: HorsiesError> From<E> for AttemptStop<E> {
    fn from(error: E) -> AttemptStop<E> {
        AttemptStop::Failed(error)
    }
}

macro_rules! attempt_call_failure_from {
    ($($failure:ident<$($param:ident),*>),* $(,)?) => {
        $(
            impl<E, $($param),*> From<$failure<$($param),*>> for AttemptStop<E> {
                fn from(failure: $failure<$($param),*>) -> AttemptStop<E> {
                    unimplemented!("API v10 design crate")
                }
            }
        )*
    };
}

attempt_call_failure_from!(
    SendError<R, N, M>,
    BatchSendError<R, N, M>,
    StartError<R, N, M>,
    BatchStartError<R, N, M>,
    SignalError<R, N, M>,
    SignalOrStartError<W, R, N, M>,
    CommandError<N>,
);

macro_rules! attempt_read_failure_from {
    ($($reason:ident),* $(,)?) => {
        $(
            impl<E> From<$reason> for AttemptStop<E> {
                fn from(reason: $reason) -> AttemptStop<E> {
                    unimplemented!("API v10 design crate")
                }
            }
        )*
    };
}

attempt_read_failure_from!(ReadReason, PublishedReadReason, AttemptReadReason, WorkflowRunReadReason);

/// Why a durable body stops with no output. The body returns `Result<T, RunStop<E>>`: a declared error becomes a stop
/// with `.into()`, and so do a step that did not complete (`failure.into()`) and the failed outcome of a `ctx` call.
/// `?` passes on a step with no declared error (`StepError<NoError>`); for a step with a declared error `?` does not
/// compile, so a declared error that a task adds later fails the build on that line.
#[derive(Debug, Clone)]
pub enum RunStop<E> {
    /// The run fails with a declared error.
    Failed(E),
    /// The run fails because a step or a child did not complete; the cause names the step.
    StepNotCompleted(StepNotCompleted),
    /// The run fails with the failed outcome of a `ctx` call (`FailedOutcomeReturned`).
    CallFailed(CallFailure),
    /// The body accepted the end request: the run ends cancelled.
    CancelledByEndRequest(EndRunCancelled),
    /// The body rolls over into a new segment.
    NewSegment(NewSegment),
}

impl<E: HorsiesError> From<E> for RunStop<E> {
    fn from(error: E) -> RunStop<E> {
        RunStop::Failed(error)
    }
}

macro_rules! step_stop_from {
    ($($reason:ident => $variant:ident),* $(,)?) => {$(
        impl<E> From<NotCompleted<$reason>> for RunStop<E> {
            fn from(failure: NotCompleted<$reason>) -> RunStop<E> {
                RunStop::StepNotCompleted(StepNotCompleted::$variant(failure))
            }
        }
        /// `?` on a step or a child with no declared error. A step with a declared error has no conversion.
        impl<E> From<StepError<NoError, $reason>> for RunStop<E> {
            fn from(failure: StepError<NoError, $reason>) -> RunStop<E> {
                match failure {
                    StepError::Failed(never) => match never {},
                    StepError::NotCompleted(failure) => RunStop::StepNotCompleted(StepNotCompleted::$variant(failure)),
                }
            }
        }
    )*};
}

step_stop_from!(StepEndReason => Step, DurableChildEndReason => DurableChild, GraphChildEndReason => GraphChild);

impl<E> From<NewSegment> for RunStop<E> {
    fn from(segment: NewSegment) -> RunStop<E> {
        RunStop::NewSegment(segment)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Durable functions
// ---------------------------------------------------------------------------------------------------------------------

/// What a child run does when its parent ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildAtParentEnd {
    Cancel,
    KeepRunning,
}

/// The input of a step end hook of a child step of `S`.
pub type ChildStepEndHookInput<S> = StepEndHookInput<
    <<S as StartCall>::Run as RunRef>::Input,
    <<S as StartCall>::Run as RunRef>::Output,
    <<S as StartCall>::Run as RunRef>::Error,
    <<S as StartCall>::Run as RunRef>::ChildEndReason,
>;

/// The context of an `async fn` durable body. Every call is recorded; a replay gives the recorded answer. The body
/// must not read the clock, randomness, files, the network or the database directly (`#[horsies::workflow]` scans).
#[derive(Debug)]
pub struct WorkflowContext {
    run: u32,
}

impl WorkflowContext {
    /// Runs a task as a queued step (its call carries the deadline and the priority) and waits for its end.
    pub async fn run_step<In: Value, T: Value, E: HorsiesError>(&self, call: TaskCall<In, T, E>) -> StepOutcome<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub async fn run_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// Starts a queued step and does not wait; wait on the [`Pending`].
    pub async fn start_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Pending<StepOutcome<T, E>> {
        unimplemented!("API v10 design crate")
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub async fn start_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<StepOutcome<T, E>> {
        unimplemented!("API v10 design crate")
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (an isolated or limited task is a check
    /// problem). Its call (`Task::inline_call`) has no deadline and no priority.
    pub async fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub async fn run_inline_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// Reads and writes tables in the horsies database and records the step in one transaction, exactly once.
    pub async fn run_database_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub async fn run_database_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// Runs a child workflow (cancelled if this run ends) and waits for its end. A graph child can end
    /// `EndJoinNotMet`.
    pub async fn run_child<S: StartCall>(&self, call: S) -> ChildOutcome<S::Run> {
        unimplemented!("API v10 design crate")
    }
    /// As `run_child`, with 1 to 8 end hooks.
    pub async fn run_child_with_end_hooks<S: StartCall>(
        &self,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildOutcome<S::Run> {
        unimplemented!("API v10 design crate")
    }
    /// Starts a child workflow and does not wait; `when_parent_ends` says whether it is cancelled or keeps running
    /// when this run ends.
    pub async fn start_child<S: StartCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
    ) -> Pending<ChildOutcome<S::Run>> {
        unimplemented!("API v10 design crate")
    }
    /// As `start_child`, with 1 to 8 end hooks.
    pub async fn start_child_with_end_hooks<S: StartCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> Pending<ChildOutcome<S::Run>> {
        unimplemented!("API v10 design crate")
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded, so no lost reply: one
    /// failed fact, `Err(reason)`.
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn start<S: StartCall>(&self, call: S) -> Result<Started<S::Run>, RecordedNewRunReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: LostReplyRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<Signaled<R>, RecordedSignalReason> {
        unimplemented!("API v10 design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction. Recorded.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: LostReplyRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignaledOrStarted<S::Run, R>, RecordedSignalOrStartReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, RecordedReadReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedAnswer<V>, RecordedValueReadReason> {
        unimplemented!("API v10 design crate")
    }
    /// Publishes the latest value of a declared name. No outcome: horsies records a failed publish (above the
    /// protocol maximum; above `Cluster::stored_value_limit_bytes`), and the run goes on.
    pub async fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        unimplemented!("API v10 design crate")
    }
    /// Sends the reply to a received signal. A second reply to one signal is a defect (a panic with
    /// `HorsiesDefect`).
    pub async fn reply<P, R: Value>(&self, received: &SignalReceived<P, R>, value: R) {
        unimplemented!("API v10 design crate")
    }
    /// Waits for the first member that comes, or for `until` (a `Duration` from now, or an instant). A wait never
    /// stops work: the other members stay as they are.
    pub async fn wait_first<M: WaitFirstMembers>(&self, members: M, until: impl TimeBound) -> M::Answer {
        unimplemented!("API v10 design crate")
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub async fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        unimplemented!("API v10 design crate")
    }
    /// Waits for every member (1 to 8), or stops at `until`. Never stops the other work.
    pub async fn wait_all_until<M: WaitFirstMembers>(&self, members: M, until: impl TimeBound) -> FirstOf1<M::AllAnswers> {
        unimplemented!("API v10 design crate")
    }
    /// Waits for every member (1 to 8), or stops early when `early` (such as `EndRequest::arrival()`) comes or `until`
    /// passes.
    pub async fn wait_all_or_signal<M: WaitFirstMembers, S>(
        &self,
        members: M,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<M::AllAnswers, S> {
        unimplemented!("API v10 design crate")
    }
    /// Waits for every pending member of one type (1 to 10,000).
    pub async fn wait_all_list<A>(&self, pending: Vec<Pending<A>>) -> Vec<A> {
        unimplemented!("API v10 design crate")
    }
    /// As `wait_all_list`, bounded by `until`.
    pub async fn wait_all_list_until<A>(&self, pending: Vec<Pending<A>>, until: impl TimeBound) -> FirstOf1<Vec<A>> {
        unimplemented!("API v10 design crate")
    }
    /// As `wait_all_list`, stopping early when `early` comes or `until` passes.
    pub async fn wait_all_list_or_signal<A, S>(
        &self,
        pending: Vec<Pending<A>>,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<Vec<A>, S> {
        unimplemented!("API v10 design crate")
    }
    /// Asks the open steps (`StoppedByWorkflowCode`) and child runs (`CancelledByParent`) to stop. An item that ended
    /// keeps its outcome. 1 to 8 members.
    pub async fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        unimplemented!("API v10 design crate")
    }
    /// As `stop_steps`, for a list (1 to 1,000).
    pub async fn stop_steps_list<A>(&self, items: Vec<Pending<A>>) {
        unimplemented!("API v10 design crate")
    }
    /// Durable sleep until `until` (a `Duration` from now, or an instant).
    pub async fn sleep(&self, until: impl TimeBound) {
        unimplemented!("API v10 design crate")
    }
    /// Runs `compute` once and records its value; a replay gives the recorded value. For a local computation that
    /// differs between runs (a random value). `compute` does no I/O and calls no horsies (a step does I/O). Over the
    /// recorded value maximum: `InvalidCall` (`ValueTooLarge`).
    pub async fn record<V: Value>(&self, compute: impl FnOnce() -> V + Send) -> Result<V, InvalidCall<RecordedValueInvalid>> {
        unimplemented!("API v10 design crate")
    }
    /// The recorded current UTC time (the same in every replay).
    pub async fn now(&self) -> Timestamp {
        unimplemented!("API v10 design crate")
    }
    /// A recorded random UUID (the same in every replay).
    pub async fn new_id(&self) -> uuid::Uuid {
        unimplemented!("API v10 design crate")
    }
    /// Records and answers whether `patch` applies to this run (old runs keep the old branch; new runs take the new
    /// one).
    pub async fn patch_applies(&self, patch: Patch) -> bool {
        unimplemented!("API v10 design crate")
    }
    /// The steps left in the current segment before the run must roll over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        unimplemented!("API v10 design crate")
    }
    /// Rolls this run over into a fresh segment of durable function `D` (the same workflow name; this or another
    /// registered version) with `input`. Wait for or stop every open step first, or this gives
    /// `NewSegmentWithOpenSteps`. Return the [`NewSegment`] as the stop of the body (`Err(segment.into())`).
    pub fn new_segment<D: DurableFunction>(&self, input: D::Input) -> Result<NewSegment, NewSegmentWithOpenSteps> {
        unimplemented!("API v10 design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API v10 design crate")
    }
    /// The top-level origin of this run's lineage.
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API v10 design crate")
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, R::RecordedCancelReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API v10 design crate")
    }
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedUnblockReason> {
        unimplemented!("API v10 design crate")
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API v10 design crate")
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestAnswer, RecordedRequestEndReason> {
        unimplemented!("API v10 design crate")
    }
    /// Moves an open durable-function run to `version` (checked by replay).
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedVersionMoveReason> {
        unimplemented!("API v10 design crate")
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// End hook inputs
// ---------------------------------------------------------------------------------------------------------------------

/// The input of a run end hook of a durable function: the run, its input and how it ended.
#[derive(Debug)]
#[non_exhaustive]
pub struct RunEndHookInput<In, T, E> {
    pub run: DurableRunRef<In, T, E>,
    pub input: In,
    pub end: Result<T, StepError<E, DurableRunEndReason>>,
}

/// The input of a run end hook of a graph: the run, its input and how it ended.
#[derive(Debug)]
#[non_exhaustive]
pub struct GraphRunEndHookInput<In, T> {
    pub run: GraphRunRef<In, T>,
    pub input: In,
    pub end: Result<T, StepError<NoError, GraphRunEndReason>>,
}

/// How a step ended, as its step end hook sees it.
#[derive(Debug)]
pub enum StepEnd<T, E, N> {
    /// The step's task run or child run ended.
    Ended(Result<T, StepError<E, N>>),
    /// The parent run ended and released the step's child run, which keeps running.
    ChildReleased { child: WorkflowRunId, released_at: Timestamp },
}

/// The input of a step end hook: the run, the 1-based step number, the step's input, and how the step ended. `N`:
/// the reasons of `NotCompleted` of the step's kind (`DurableChildEndReason`, `GraphChildEndReason` for a child).
#[derive(Debug)]
#[non_exhaustive]
pub struct StepEndHookInput<In, T, E, N = StepEndReason> {
    pub run: WorkflowRunId,
    pub step: u32,
    pub input: In,
    pub end: StepEnd<T, E, N>,
}

impl<In, T, E> RunEndHookInput<In, T, E> {
    /// How the run ended: a declared error and a system failure are `Failed`.
    pub fn end_kind(&self) -> RunEndKind {
        match &self.end {
            Ok(_) => RunEndKind::Completed,
            Err(StepError::Failed(_)) => RunEndKind::Failed,
            Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
                DurableRunEndReason::SystemFailure(_) => RunEndKind::Failed,
                DurableRunEndReason::Cancelled(_) => RunEndKind::Cancelled,
                DurableRunEndReason::DeadlinePassed(_) => RunEndKind::DeadlinePassed,
            },
        }
    }
}

impl<In, T> GraphRunEndHookInput<In, T> {
    /// How the graph run ended: a system failure and an end join that was not met are `Failed`.
    pub fn end_kind(&self) -> RunEndKind {
        match &self.end {
            Ok(_) => RunEndKind::Completed,
            Err(StepError::Failed(never)) => match *never {},
            Err(StepError::NotCompleted(not_completed)) => match &not_completed.reason {
                GraphRunEndReason::SystemFailure(_) | GraphRunEndReason::EndJoinNotMet(_) => RunEndKind::Failed,
                GraphRunEndReason::Cancelled(_) => RunEndKind::Cancelled,
                GraphRunEndReason::DeadlinePassed(_) => RunEndKind::DeadlinePassed,
            },
        }
    }
}

impl<In, T, E, N: crate::error_codec::EndReasonWire> StepEndHookInput<In, T, E, N> {
    /// How the step ended. A step end hook starts after the step ended or was released, so a skipped node is a defect.
    pub fn end_kind(&self) -> StepEndKind {
        use crate::error_codec::EndWire;
        match &self.end {
            StepEnd::ChildReleased { .. } => StepEndKind::ChildReleased,
            StepEnd::Ended(Ok(_)) => StepEndKind::Completed,
            StepEnd::Ended(Err(StepError::Failed(_))) => StepEndKind::Failed,
            StepEnd::Ended(Err(StepError::NotCompleted(not_completed))) => match not_completed.reason.to_wire() {
                EndWire::SystemFailure { .. } | EndWire::EndJoinNotMet { .. } => StepEndKind::Failed,
                EndWire::Cancelled { .. } => StepEndKind::Cancelled,
                EndWire::DeadlinePassed { .. } => StepEndKind::DeadlinePassed,
                EndWire::ChildStepReleased { .. } => StepEndKind::ChildReleased,
                EndWire::NodeSkipped { node } => crate::link::defect(
                    "StepEndHookInput::end_kind".to_owned(),
                    format!("a step end hook got the skipped node `{node}`; a skipped node has no step end"),
                ),
            },
        }
    }
}

impl<In: serde::Serialize, T: serde::Serialize, E: Send + Sync + 'static> serde::Serialize for RunEndHookInput<In, T, E> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_run_end_hook(
            (self.run.id(), self.run.workflow_name(), self.run.workflow_version()),
            &self.input,
            &self.end,
            serializer,
        )
    }
}
impl<'de, In: serde::Deserialize<'de>, T: serde::Deserialize<'de>, E: Send + Sync + 'static> serde::Deserialize<'de>
    for RunEndHookInput<In, T, E>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let parts = crate::error_codec::deserialize_run_end_hook::<In, T, E, DurableRunEndReason, D>(deserializer)?;
        Ok(RunEndHookInput {
            run: DurableRunRef::of_parts(parts.run_id, parts.workflow_name, parts.workflow_version),
            input: parts.input,
            end: parts.end,
        })
    }
}
impl<In: serde::Serialize, T: serde::Serialize> serde::Serialize for GraphRunEndHookInput<In, T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_run_end_hook(
            (self.run.id(), self.run.workflow_name(), self.run.workflow_version()),
            &self.input,
            &self.end,
            serializer,
        )
    }
}
impl<'de, In: serde::Deserialize<'de>, T: serde::Deserialize<'de>> serde::Deserialize<'de>
    for GraphRunEndHookInput<In, T>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let parts = crate::error_codec::deserialize_run_end_hook::<In, T, NoError, GraphRunEndReason, D>(deserializer)?;
        Ok(GraphRunEndHookInput {
            run: GraphRunRef::of_parts(parts.run_id, parts.workflow_name, parts.workflow_version),
            input: parts.input,
            end: parts.end,
        })
    }
}
impl<In: serde::Serialize, T: serde::Serialize, E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire>
    serde::Serialize for StepEndHookInput<In, T, E, N>
{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_step_end_hook(&self.run, self.step, &self.input, &self.end, serializer)
    }
}
impl<'de, In: serde::Deserialize<'de>, T: serde::Deserialize<'de>, E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire>
    serde::Deserialize<'de> for StepEndHookInput<In, T, E, N>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (run, step, input, end) = crate::error_codec::deserialize_step_end_hook::<In, T, E, N, D>(deserializer)?;
        Ok(StepEndHookInput { run, step, input, end })
    }
}


#[cfg(test)]
mod end_kind_tests {
    use super::*;
    use crate::error_codec::{EndReasonWire, EndWire};

    fn at() -> Timestamp {
        "2026-12-17T10:00:00Z".parse().expect("an instant")
    }

    fn run_id() -> WorkflowRunId {
        WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid::Uuid::nil()))
    }

    fn durable_end(end: Result<u32, StepError<NoError, DurableRunEndReason>>) -> RunEndKind {
        RunEndHookInput { run: DurableRunRef::of_parts(run_id(), "flow".to_owned(), 1), input: (), end }.end_kind()
    }

    fn durable_reason(wire: EndWire) -> Result<u32, StepError<NoError, DurableRunEndReason>> {
        Err(StepError::NotCompleted(NotCompleted { reason: DurableRunEndReason::from_wire(wire).expect("a listed reason") }))
    }

    #[test]
    fn a_run_end_hook_input_names_how_the_run_ended() {
        let failure = EndWire::SystemFailure { cause: WorkflowRunEndFailure::ALL[0].into(), detail: String::new(), ended_at: at() };
        let cancel = EndWire::Cancelled { cause: WorkflowRunEndCancel::ALL[0].into(), ended_at: at() };
        let deadline = EndWire::DeadlinePassed { cause: WorkflowRunEndDeadline::ALL[0].into(), ended_at: at() };
        assert_eq!(durable_end(Ok(1)), RunEndKind::Completed);
        assert_eq!(durable_end(durable_reason(failure)), RunEndKind::Failed);
        assert_eq!(durable_end(durable_reason(cancel)), RunEndKind::Cancelled);
        assert_eq!(durable_end(durable_reason(deadline)), RunEndKind::DeadlinePassed);
    }

    #[test]
    fn a_graph_run_that_did_not_meet_its_end_join_ended_failed() {
        let wire = EndWire::EndJoinNotMet { not_completed: vec!["a".to_owned()], total: 1, ended_at: at() };
        let end = Err::<u32, _>(StepError::NotCompleted(NotCompleted { reason: GraphRunEndReason::from_wire(wire).expect("listed") }));
        let input = GraphRunEndHookInput { run: GraphRunRef::of_parts(run_id(), "graph".to_owned(), 1), input: (), end };
        assert_eq!(input.end_kind(), RunEndKind::Failed);
    }

    fn step_end(end: StepEnd<u32, NoError, StepEndReason>) -> StepEndKind {
        StepEndHookInput { run: run_id(), step: 1, input: (), end }.end_kind()
    }

    #[test]
    fn a_step_end_hook_input_names_how_the_step_ended() {
        let cancel = StepEndReason::from_wire(EndWire::Cancelled { cause: StepEndCancel::ALL[0].into(), ended_at: at() }).expect("listed");
        assert_eq!(step_end(StepEnd::Ended(Ok(1))), StepEndKind::Completed);
        assert_eq!(step_end(StepEnd::Ended(Err(StepError::NotCompleted(NotCompleted { reason: cancel })))), StepEndKind::Cancelled);
        let released = StepEnd::ChildReleased { child: run_id(), released_at: at() };
        assert_eq!(step_end(released), StepEndKind::ChildReleased);
    }

    #[test]
    fn a_step_end_hook_input_with_a_declared_error_ended_failed() {
        #[derive(Debug)]
        struct Declined;
        let input = StepEndHookInput::<(), u32, Declined, StepEndReason> {
            run: run_id(),
            step: 1,
            input: (),
            end: StepEnd::Ended(Err(StepError::Failed(Declined))),
        };
        assert_eq!(input.end_kind(), StepEndKind::Failed);
    }
}
