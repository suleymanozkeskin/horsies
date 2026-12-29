//! What code sees inside a worker: a task attempt and its no-wait app, the durable context, the stop of a durable
//! body, wait members and the answers of the waits, and end hook inputs. The blocking forms are in
//! [`crate::blocking`].

use std::fmt;
use std::marker::PhantomData;
use std::time::Duration;

use crate::code_sets::*;
use crate::definitions::{
    ChildCall, DatabaseStepCall, DurableFunction, EndHook, ErrorOfRun, InlineStepCall, NoError,
    Once, Patch, PerennialError, PublishedValue, SignalCall, StartCall, StepCall, TaskCall,
    TimeBound, Value,
};
use crate::outcomes::{
    BatchSendOutcome, BatchStartOutcome, CommandApplied, CommandOutcome, EndRequestAnswer,
    KeyedBatchSendOutcome, KeyedBatchStartOutcome, KeyedSendOutcome, KeyedSent, KeyedStartOutcome,
    KeyedStarted, MaybeKeyedBatchSent, MaybeKeyedBatchStarted, MaybeKeyedSent, MaybeKeyedSignaled,
    MaybeKeyedStarted, MaybeSignaledOrStarted, NoWaitRepeatable, NotCompleted, OutcomeKind,
    PublishedReadAnswer, ReplyNotComing, RequestEndOutcome, SendOutcome, Sent,
    SignalOrStartOutcome, Signaled, SignaledOrStarted, StartOutcome, Started, StepError,
    StepOutcome, VersionMoveOutcome, VersionMoveRecorded,
};
use crate::reasons::*;
use crate::runs::{
    AttemptWorker, ChangeToken, ChildOutcome, DurableRunRef, GraphRunRef, Origin, QuarantineId,
    RunEndKind, RunOutcome, RunRef, RunningSteps, Seen, StepEndKind, StopRequested, TaskRunId,
    TaskRunRef, Timestamp, WorkflowRef, WorkflowRunFacts, WorkflowRunId,
};
use crate::sealed::Sealed;

// ---------------------------------------------------------------------------------------------------------------------
// Task attempts
// ---------------------------------------------------------------------------------------------------------------------

/// The live output of one attempt: an ordered history of byte chunks (at most 65,536 bytes per chunk). Chunk
/// numbers start again at 1 in every attempt. A write gives no outcome: Perennial records a failed write (a lost claim,
/// the output bound, an inline step), and the attempt goes on.
///
/// Writes that run at once are stored one after the other, in the order in which they started. A write that the body
/// drops before it ends may be stored or not.
#[derive(Debug)]
pub struct OutputWriter {
    attempt: u32,
}

impl OutputWriter {
    /// Writes one chunk (1 to 65,536 bytes; a chunk of another size is a defect of the body). A write that fails for
    /// another cause gives no outcome and the attempt goes on: Perennial records the failure and answers success.
    pub async fn write(&self, chunk: &[u8]) {
        unimplemented!("API design crate")
    }
}

/// The calls of a task body that send, start, read or command other work. It has no wait: a body must not hold its
/// seat while another run needs one. `state` and `published` are one-shot reads. The outcomes are the ones of the
/// client with one more reason in each write: a call commits only while the attempt holds its claim, and after that it
/// gives `AttemptLostClaim`, and nothing was written. A command adds `CommandOnOwnRun` too.
#[derive(Debug)]
pub struct NoWaitApp {
    attempt: u32,
}

impl NoWaitApp {
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> SendOutcome<TaskRunRef<In, T, E>, NoWaitSendReason> {
        unimplemented!("API design crate")
    }
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedSendReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed sends in one transaction.
    pub async fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>, NoWaitBatchSendReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 keyed sends in one transaction.
    pub async fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedBatchSendReason> {
        unimplemented!("API design crate")
    }
    pub async fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run, NoWaitStartReason> {
        unimplemented!("API design crate")
    }
    pub async fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> KeyedStartOutcome<S::Run, NoWaitKeyedStartReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed starts of one workflow in one transaction.
    pub async fn start_batch<S: StartCall>(
        &self,
        calls: Vec<S>,
    ) -> BatchStartOutcome<S::Run, NoWaitBatchStartReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 keyed starts of one workflow in one transaction.
    pub async fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run, NoWaitKeyedBatchStartReason> {
        unimplemented!("API design crate")
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, NoWaitSignalReason> {
        unimplemented!("API design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal when the key names no run, in one
    /// transaction. After a lost reply, `repeat` repairs a call whose signal has no dedup key; with one, the same call
    /// again does.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> SignalOrStartOutcome<S::Run, R, NoWaitSignalOrStartReason, LostReply<K>> {
        unimplemented!("API design crate")
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        unimplemented!("API design crate")
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub async fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<crate::outcomes::EncodedWorkflowRunRef, WorkflowRunReadReason> {
        unimplemented!("API design crate")
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        unimplemented!("API design crate")
    }
    /// Repairs a lost reply: finds the first call, or makes the same request now with the same run id.
    pub async fn repeat<M: NoWaitRepeatable>(&self, maybe: M) -> M::NoWaitOutcome {
        unimplemented!("API design crate")
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::NoWaitCancelReason> {
        unimplemented!("API design crate")
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<NoWaitUnblockReason> {
        unimplemented!("API design crate")
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<NoWaitRequestEndReason> {
        unimplemented!("API design crate")
    }
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<NoWaitVersionMoveReason> {
        unimplemented!("API design crate")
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
    /// The same text in every attempt of this task run and in every rerun of it: the idempotency key of an outside
    /// system that compares keys for equality.
    pub fn operation_key(&self) -> &str {
        unimplemented!("API design crate")
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        unimplemented!("API design crate")
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run_id(&self) -> &TaskRunId {
        unimplemented!("API design crate")
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        unimplemented!("API design crate")
    }
    /// The worker that claimed this attempt, or `AttemptWorker::RanOnTestRuntime` when the test runtime ran it.
    pub fn worker(&self) -> &AttemptWorker {
        unimplemented!("API design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The stop request that reached the attempt, or none. The work that the body starts (a spawned task, a thread)
    /// reads the same answer as the body.
    pub fn stop_request(&self) -> StopRequestAnswer {
        unimplemented!("API design crate")
    }
    /// Publishes the latest value of a declared name. No outcome: Perennial records a failed publish, and the attempt
    /// goes on. A value that does not encode, a value over the stored value limit, or a name that Perennial refuses is a
    /// defect of the body.
    pub async fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        unimplemented!("API design crate")
    }
    /// The latest value that this task run published under this name (an earlier attempt, or this one).
    pub async fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, AttemptReadReason> {
        unimplemented!("API design crate")
    }
}

// The blocking attempt has no `spawn` (the work of a thread belongs to no attempt) and no `wait_stop_request` (the wait
// would hold the thread of the body).
impl Attempt {
    /// Waits until a stop request reaches the attempt, and gives it; at once when one reached it before. An attempt that
    /// no stop request reaches never ends this wait, so wait beside the work with `tokio::select!`. The end of the body
    /// follows [`Attempt::stop_request`]: return the request with `Err(requested.into())`.
    pub async fn wait_stop_request(&self) -> StopRequested {
        unimplemented!("API design crate")
    }

    /// Starts `future` as work of this attempt, named `name` in the reports of the attempt, and gives its handle.
    ///
    /// The attempt ends only when its body returned and this work ended. After the return of the body the work has the
    /// cancel grace of the task; then it is dropped at its next `await`. A cancel and a timeout stop it with the body.
    /// Work that does not stop is reported by its name, and the child process is replaced. No later attempt, and no
    /// successor of the run, starts beside it.
    ///
    /// Work of plain `tokio::spawn` belongs to no attempt: Perennial does not wait for it and does not stop it. The test
    /// runtime drops this work when the body returns.
    ///
    /// Refuses: [`SpawnRefused`]; nothing is started then.
    pub fn spawn<F>(
        &self,
        name: &str,
        future: F,
    ) -> Result<tokio::task::JoinHandle<F::Output>, SpawnRefused>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        unimplemented!("API design crate")
    }
}

/// Why [`Attempt::spawn`] started no work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnRefused {
    /// The attempt has ended, and the work that its body left is being stopped.
    AttemptEnded,
    /// The attempt has `bound` pieces of work alive already. Wait for one of them.
    TooMuchWork { bound: usize },
}
impl std::fmt::Display for SpawnRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("API design crate")
    }
}
impl std::error::Error for SpawnRefused {}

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

/// The arrival of a signal or of the end request of the run, as a member of a wait (`Signal::arrival`,
/// `EndRequest::arrival`). `A` is what the wait answers when it comes.
#[derive(Debug)]
pub struct SignalArrival<A> {
    member: u32,
    answer: PhantomData<fn() -> A>,
}

/// The change of another run, as a member of a wait ([`ChangeOf`]). `A` is what the wait answers when it comes.
#[derive(Debug)]
pub struct ChangeMember<A> {
    member: u32,
    answer: PhantomData<fn() -> A>,
}

/// A step that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
#[derive(Debug)]
pub struct Pending<A> {
    step: u32,
    answer: PhantomData<fn() -> A>,
}

impl<A> Clone for Pending<A> {
    fn clone(&self) -> Self {
        Pending {
            step: self.step,
            answer: PhantomData,
        }
    }
}

/// A child workflow run that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
/// `R` is the typed run ref of the child (`DurableRunRef` or `GraphRunRef`).
#[derive(Debug)]
pub struct ChildPending<A, R> {
    step: u32,
    answer: PhantomData<fn() -> A>,
    /// The typed run ref of the child run.
    pub run: R,
}

impl<A, R: Clone> Clone for ChildPending<A, R> {
    fn clone(&self) -> Self {
        ChildPending {
            step: self.step,
            answer: PhantomData,
            run: self.run.clone(),
        }
    }
}

/// A member of `wait` and `wait_first`: a [`SignalArrival`], a [`ChangeMember`], a [`Pending`] step or a
/// [`ChildPending`] child. Sealed: a program cannot add a member kind.
pub trait AnyWaitMember: Sealed {
    type Answer;
}

/// A member of a wait for all members that ends early (`wait_all_until`, `wait_all_or_signal`): a [`Pending`] step, a
/// [`ChildPending`] child or a [`ChangeMember`]. A signal ends such a wait as `early`. Sealed: a program cannot add a
/// member kind.
pub trait BoundedWaitMember: AnyWaitMember {}
impl<A> BoundedWaitMember for Pending<A> {}
impl<A, R> BoundedWaitMember for ChildPending<A, R> {}
impl<A> BoundedWaitMember for ChangeMember<A> {}

impl<A> Sealed for SignalArrival<A> {}
impl<A> AnyWaitMember for SignalArrival<A> {
    type Answer = A;
}
impl<A> Sealed for ChangeMember<A> {}
impl<A> AnyWaitMember for ChangeMember<A> {
    type Answer = A;
}
impl<A> Sealed for Pending<A> {}
impl<A> AnyWaitMember for Pending<A> {
    type Answer = A;
}
impl<A, R> Sealed for ChildPending<A, R> {}
impl<A, R> AnyWaitMember for ChildPending<A, R> {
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
        unimplemented!("API design crate")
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
            Self::RunEndedValueTooLarge(too_large) => f
                .debug_tuple("RunEndedValueTooLarge")
                .field(too_large)
                .finish(),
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
    pub fn end<R: RunRef>(run: &R) -> ChangeMember<Result<RunEndAnswer<R>, R::ChangeOfEndReason>> {
        unimplemented!("API design crate")
    }
    /// Answers a workflow run's state at once, with its change token. A task run has no state wait: wait for its end
    /// or a published value.
    pub fn state<W: WorkflowRef>(
        run: &W,
    ) -> ChangeMember<Result<Seen<WorkflowRunFacts>, RecordedReadReason>> {
        unimplemented!("API design crate")
    }
    /// Waits for a workflow run's next state change after `after`.
    pub fn state_after<W: WorkflowRef>(
        run: &W,
        after: ChangeToken,
    ) -> ChangeMember<Result<Seen<WorkflowRunFacts>, ChangeOfStateAfterReason>> {
        unimplemented!("API design crate")
    }
    /// Answers the latest published value at once if one exists, else waits for the first one.
    pub fn published<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
    ) -> ChangeMember<Result<Seen<V>, ChangeOfPublishedReason>> {
        unimplemented!("API design crate")
    }
    /// Waits for the next published value after `after`.
    pub fn published_after<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> ChangeMember<Result<Seen<V>, ChangeOfPublishedAfterReason>> {
        unimplemented!("API design crate")
    }
    /// Waits for the reply to a signal whose reply type crosses the wire.
    pub fn reply<R: Value>(
        signaled: &Signaled<R>,
    ) -> ChangeMember<Result<ReplyAnswer<R>, ChangeOfReplyReason>> {
        unimplemented!("API design crate")
    }
}

/// The members of a `wait_first!`: a tuple of 2 to 8 members of any kind.
pub trait WaitFirstMembers: Sealed {
    type Answer;
}

/// The members of a `wait_all_until` or `wait_all_or_signal`: a tuple of 1 to 8 [`BoundedWaitMember`]s.
pub trait BoundedWaitMembers: Sealed {
    type Answers;
}

/// The signals that end a `wait_all_or_signal` or `wait_all_list_or_signal` early: one [`SignalArrival`], or a tuple of
/// 2 to 7. `Answer<M>` is the answer of the wait: `First` holds the answers `M` of all members, then one variant for
/// each signal in order ([`FirstOf2`] to [`FirstOf8`]).
pub trait EarlySignals: Sealed {
    type Answer<M>;
}
impl<S> EarlySignals for SignalArrival<S> {
    type Answer<M> = FirstOf2<M, S>;
}

/// One pending member of `wait_all` and `stop_steps`: a [`Pending`] step or a [`ChildPending`] child. Sealed: a
/// program cannot add a pending kind.
pub trait WaitAllMember: AnyWaitMember {}
impl<A> WaitAllMember for Pending<A> {}
impl<A, R> WaitAllMember for ChildPending<A, R> {}

/// The members of `wait_all` and `stop_steps`: a tuple of 1 to 8 [`Pending`] steps or [`ChildPending`] children;
/// `wait_all` answers their ends in order.
pub trait WaitAllMembers: Sealed {
    type Answers;
}

/// The answer of a wait for one thing: the answer of the member (`wait`) or of all members (`wait_all_until`,
/// `wait_all_list_until`), or the `until` bound.
#[derive(Debug)]
#[must_use = "a wait answers its member or the time bound"]
pub enum BoundedWaitAnswer<A> {
    Member(A),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 2 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf2<A, B> {
    First(A),
    Second(B),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 3 members: the member that came first, in member order, or the `until`
/// bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOf3<A, B, C> {
    First(A),
    Second(B),
    Third(C),
    TimeReached(TimeReached),
}

/// The answer of a `wait_first!` of 4 members: the member that came first, in member order, or the `until`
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

/// The answer of a `wait_first!` of 5 members: the member that came first, in member order, or the `until`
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

/// The answer of a `wait_first!` of 6 members: the member that came first, in member order, or the `until`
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

/// The answer of a `wait_first!` of 7 members: the member that came first, in member order, or the `until`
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

/// The answer of a `wait_first!` of 8 members: the member that came first, in member order, or the `until`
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

/// The answer of a `wait_first_list` over a runtime-length list: the member at `index` (0-based) of the list came first with its
/// `answer`, or the `until` bound.
#[derive(Debug)]
#[must_use = "a wait answer says which member came first"]
pub enum FirstOfList<A> {
    First { index: usize, answer: A },
    TimeReached(TimeReached),
}

// The members of `wait_all`, its bounded forms and `stop_steps`: a tuple of 1 to 8.
macro_rules! wait_members {
    ($($param:ident),+) => {
        impl<$($param: AnyWaitMember),+> Sealed for ($($param,)+) {}
        impl<$($param: BoundedWaitMember),+> BoundedWaitMembers for ($($param,)+) {
            type Answers = ($($param::Answer,)+);
        }
        impl<$($param: WaitAllMember),+> WaitAllMembers for ($($param,)+) {
            type Answers = ($($param::Answer,)+);
        }
    };
}

wait_members!(A);
wait_members!(A, B);
wait_members!(A, B, C);
wait_members!(A, B, C, D);
wait_members!(A, B, C, D, E);
wait_members!(A, B, C, D, E, F);
wait_members!(A, B, C, D, E, F, G);
wait_members!(A, B, C, D, E, F, G, H);

// Rust has no anonymous named sums, so the answer of a `wait_first!` is `FirstOfN`
// with one variant per member in order, written out per arity.
macro_rules! first_of {
    ($name:ident { $($param:ident),+ }) => {
        impl<$($param: AnyWaitMember),+> WaitFirstMembers for ($($param,)+) {
            type Answer = $name<$($param::Answer),+>;
        }
    };
}

first_of!(FirstOf2 { A, B });
first_of!(FirstOf3 { A, B, C });
first_of!(FirstOf4 { A, B, C, D });
first_of!(FirstOf5 { A, B, C, D, E });
first_of!(FirstOf6 { A, B, C, D, E, F });
first_of!(FirstOf7 {
    A,
    B,
    C,
    D,
    E,
    F,
    G
});
first_of!(FirstOf8 {
    A,
    B,
    C,
    D,
    E,
    F,
    G,
    H
});

macro_rules! early_signals {
    ($name:ident { $($param:ident),+ }) => {
        impl<$($param),+> EarlySignals for ($(SignalArrival<$param>,)+) {
            type Answer<M> = $name<M, $($param),+>;
        }
    };
}

early_signals!(FirstOf3 { A, B });
early_signals!(FirstOf4 { A, B, C });
early_signals!(FirstOf5 { A, B, C, D });
early_signals!(FirstOf6 { A, B, C, D, E });
early_signals!(FirstOf7 { A, B, C, D, E, F });
early_signals!(FirstOf8 {
    A,
    B,
    C,
    D,
    E,
    F,
    G
});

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
            fn detail(&self) -> Option<&str> { match self { $(Self::$variant(reason) => reason.detail(),)* } }
        }
        impl fmt::Display for CallFailure {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.detail() {
                    Some(detail) => write!(f, "{}: {}", self.code(), detail),
                    None => write!(f, "{}", self.code()),
                }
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

// A durable body can return the failed outcome of a `ctx` call (`?`), as Python and TypeScript bodies
// can; the run ends failed with `FailedOutcomeReturned` and the reason as its cause.
call_failure!(
    NewRun(RecordedNewRunReason),
    KeyedNewRun(RecordedKeyedNewRunReason),
    Signal(RecordedSignalReason),
    SignalOrStart(RecordedSignalOrStartReason),
    Read(RecordedReadReason),
    PublishedRead(RecordedPublishedReadReason),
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
    NewSegment(NewSegmentReason),
);

/// Why a task body gives no output. The body returns `Result<T, AttemptStop<E>>`: a declared error becomes a stop
/// with `.into()` or `?`, and so does the failed outcome (`Not…` or `Maybe…`) of an `attempt.app()` call or of an
/// attempt read. The retry policy then decides: a declared error by its code, a returned call failure by
/// `BuiltInCode::FailedOutcomeReturned`. A body that saw a stop request ends cleanly with `Stopped`.
// A task body may return the failed outcome of one of its calls that its next attempt can safely repeat: a `Not…`
// outcome, or the `Maybe…` of a keyed call. The `Maybe…` of an unkeyed call is not convertible, as in Python and
// TypeScript.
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
    /// keep the end that Perennial writes for them.
    Stopped(StopRequested),
}

/// `Err(requested.into())`: the clean end after a stop request (only Perennial makes a `StopRequested`).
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
    Not {
        outcome: OutcomeKind,
        reason: ReasonFacts,
    },
    /// The `Maybe…` outcome of a keyed call: the write may have committed, and the same call again is safe; `runs` are
    /// the runs that may exist.
    Maybe {
        outcome: OutcomeKind,
        runs: Vec<RunId>,
        reason: ReasonFacts,
    },
}

/// The facts of the reason of a returned call failure, copied from its typed reason.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReasonFacts {
    pub code: ReasonCode,
    pub retry: RetryCondition,
    pub subject: ReasonSubject,
    pub detail: Option<String>,
}

impl<E: PerennialError> From<E> for AttemptStop<E> {
    fn from(error: E) -> AttemptStop<E> {
        AttemptStop::Failed(error)
    }
}

// A task body may return only a failed outcome that its next attempt can safely repeat. There is a conversion into
// `AttemptStop` from the reason set of every `Not…` fact (nothing was written) and from the Maybe of a KEYED call
// (`LostReply<RepairBySameCall>`: the same call again is safe). There is none from the Maybe of an unkeyed call
// (`LostReply<RepairByRepeat>`: a repeat would write twice) and none from an outcome enum, so `?` on a write has
// nothing to convert: `attempt.app().send(call).await?` and `return Err(unkeyed_maybe.into())` do not compile.
macro_rules! attempt_not_failure_from {
    ($($reason:ident),* $(,)?) => {
        $(
            impl<E> From<$reason> for AttemptStop<E> {
                fn from(reason: $reason) -> AttemptStop<E> {
                    unimplemented!("API design crate")
                }
            }
        )*
    };
}

attempt_not_failure_from!(
    NoWaitSendReason,
    NoWaitKeyedSendReason,
    NoWaitBatchSendReason,
    NoWaitKeyedBatchSendReason,
    NoWaitStartReason,
    NoWaitKeyedStartReason,
    NoWaitBatchStartReason,
    NoWaitKeyedBatchStartReason,
    NoWaitSignalReason,
    NoWaitSignalOrStartReason,
    NoWaitTaskCancelReason,
    NoWaitWorkflowCommandReason,
    NoWaitUnblockReason,
    NoWaitRequestEndReason,
    NoWaitVersionMoveReason,
);

/// Why the body of a database step gives no output. The body returns `Result<T, DatabaseStepStop<E>>`: a declared error
/// becomes a stop with `.into()` or `?`, and so does the refusal of a call of its transaction (`tx.now().send(..).await?`). The
/// transaction of the step rolls back. The retry policy then decides: a declared error by its code, a returned call
/// failure by `BuiltInCode::FailedOutcomeReturned`.
#[derive(Debug, Clone)]
pub enum DatabaseStepStop<E> {
    /// The step fails with a declared error.
    Failed(E),
    /// The step fails with the refusal of a call of its transaction (`FailedOutcomeReturned`).
    CallFailed(AttemptCallFailure),
}

impl<E: PerennialError> From<E> for DatabaseStepStop<E> {
    fn from(error: E) -> DatabaseStepStop<E> {
        unimplemented!("API design crate")
    }
}

// A call of a caller transaction has no `Maybe…` outcome: the commit of the step decides. So there is a conversion from
// the reason set of each call.
macro_rules! step_not_failure_from {
    ($($reason:ident),* $(,)?) => {
        $(
            impl<E> From<$reason> for DatabaseStepStop<E> {
                fn from(reason: $reason) -> DatabaseStepStop<E> {
                    unimplemented!("API design crate")
                }
            }
        )*
    };
}

step_not_failure_from!(
    TxSendReason,
    TxKeyedSendReason,
    TxBatchSendReason,
    TxKeyedBatchSendReason,
    TxStartReason,
    TxKeyedStartReason,
    TxBatchStartReason,
    TxSignalReason,
    TxSignalOrStartReason,
    TxTaskRerunReason,
    TxWorkflowRerunReason,
    TxKeyedRerunReason,
);

macro_rules! attempt_keyed_maybe_from {
    ($($maybe:ident<$($param:ident),*>),* $(,)?) => {
        $(
            impl<E, $($param),*> From<$maybe<$($param,)* LostReply<RepairBySameCall>>> for AttemptStop<E> {
                fn from(maybe: $maybe<$($param,)* LostReply<RepairBySameCall>>) -> AttemptStop<E> {
                    unimplemented!("API design crate")
                }
            }
        )*
    };
}

attempt_keyed_maybe_from!(
    MaybeKeyedSent<R>,
    MaybeKeyedBatchSent<R>,
    MaybeKeyedStarted<R>,
    MaybeKeyedBatchStarted<R>,
    MaybeKeyedSignaled<R>,
    MaybeSignaledOrStarted<W, R>,
);

macro_rules! attempt_read_failure_from {
    ($($reason:ident),* $(,)?) => {
        $(
            impl<E> From<$reason> for AttemptStop<E> {
                fn from(reason: $reason) -> AttemptStop<E> {
                    unimplemented!("API design crate")
                }
            }
        )*
    };
}

attempt_read_failure_from!(
    ReadReason,
    PublishedReadReason,
    AttemptReadReason,
    WorkflowRunReadReason
);

/// Why a durable body stops with no output. The body returns `Result<T, RunStop<E>>`: a declared error becomes a stop
/// with `.into()`, and so do a step that did not complete (`failure.into()`) and the failed outcome of a `ctx` call.
/// A body also returns the declared-error outcome of a step or child as `RunStop::ReturnedDeclaredError`, which ends
/// the run with `FailedOutcomeReturned`.
/// `?` passes the failure of a step or a child up unchanged: a declared error ends the run with that error, and a step
/// that did not complete is the cause of the end of the run. It compiles when the step declares the error type of the
/// run, or no error. For another error type `?` does not compile: the author maps the error, and a declared error that a
/// task adds later fails the build on that line.
#[derive(Debug, Clone)]
pub enum RunStop<E> {
    /// The run fails with a declared error.
    Failed(E),
    /// The body returned the declared-error outcome of a step or child (`FailedOutcomeReturned`). The outcome names
    /// the declared error as its cause.
    ReturnedDeclaredError(E),
    /// The run fails because a step or a child did not complete; the cause names the step.
    StepNotCompleted(StepNotCompleted),
    /// The run fails with the failed outcome of a `ctx` call (`FailedOutcomeReturned`).
    CallFailed(CallFailure),
    /// The body accepted the end request: the run ends cancelled.
    CancelledByEndRequest(EndRunCancelled),
    /// The body rolls over into a new segment.
    NewSegment(NewSegment),
}

impl<E: PerennialError> From<E> for RunStop<E> {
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
        /// `?` on a step or a child whose declared error is the error of the run, or that has none. A step with another
        /// declared error has no conversion.
        impl<E, S: ErrorOfRun<E>> From<StepError<S, $reason>> for RunStop<E> {
            fn from(failure: StepError<S, $reason>) -> RunStop<E> {
                match failure {
                    StepError::Failed(error) => RunStop::Failed(error.into_error_of_run()),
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

/// A call of `start_steps_with_end_hooks`: the call, with 0 to 8 hooks that start when its step ends.
pub type CallWithEndHooks<In, T, E> =
    (StepCall<In, T, E>, Vec<EndHook<StepEndHookInput<In, T, E>>>);

/// The input of a step end hook of a child step of `S`.
pub type ChildStepEndHookInput<S> = StepEndHookInput<
    <<S as ChildCall>::Run as RunRef>::Input,
    <<S as ChildCall>::Run as RunRef>::Output,
    <<S as ChildCall>::Run as RunRef>::Error,
    <<S as ChildCall>::Run as RunRef>::ChildEndReason,
>;

/// What a wait does with its members that have not finished when its answer comes, also when `until` passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unfinished {
    /// They go on: a step or a child that the body does not stop runs to its end.
    LetRun,
    /// The open steps and children among them are stopped, as `stop_steps` does. The answer comes when they have ended,
    /// so the body never goes on beside one. At most 1,000 members are steps or children.
    Stop,
}

/// The waits of a durable body with the option [`Unfinished`]: `ctx.unfinished(Unfinished::Stop).wait(member, until)`,
/// and `.wait_first_list(members, until)`.
#[derive(Debug)]
#[must_use = "the option belongs to the wait that comes after it"]
pub struct UnfinishedWait<'c> {
    _context: PhantomData<&'c WorkflowContext>,
}

impl UnfinishedWait<'_> {
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant).
    pub async fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        unimplemented!("API design crate")
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant).
    pub async fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        unimplemented!("API design crate")
    }
}

/// The context of an `async fn` durable body. Every call is recorded; a replay gives the recorded answer. The body
/// must not read the clock, randomness, files, the network or the database directly (`#[perennial::workflow]` scans).
#[derive(Debug)]
pub struct WorkflowContext {
    run: u32,
}

impl WorkflowContext {
    /// Runs a task as a queued step (its call carries the start bound and the priority) and waits for its end.
    pub async fn run_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub async fn run_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// Starts a queued step and does not wait; wait on the [`Pending`].
    pub async fn start_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> Pending<StepOutcome<T, E>> {
        unimplemented!("API design crate")
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub async fn start_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<StepOutcome<T, E>> {
        unimplemented!("API design crate")
    }
    /// Starts one queued step for each of `calls` (1 to 10,000 calls of one task) and does not wait. Gives their
    /// [`Pending`] in the order of the calls, for `wait_all_list`. A call that a full run limit or a passed start bound refuses
    /// is a step that failed; the other calls start.
    pub async fn start_steps<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<StepCall<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        unimplemented!("API design crate")
    }
    /// As `start_steps`, with 0 to 8 end hooks for each call.
    pub async fn start_steps_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<CallWithEndHooks<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        unimplemented!("API design crate")
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (an isolated or limited task is a check
    /// problem). Its call (`Task::inline_call`) has no deadline and no priority.
    pub async fn run_inline_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub async fn run_inline_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// Reads and writes tables of the Perennial database in the step's transaction: once, with the record of the step.
    pub async fn run_database_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub async fn run_database_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// Runs a child workflow (cancelled if this run ends) and waits for its end. A graph child can end
    /// `EndJoinNotMet`.
    pub async fn run_child<S: ChildCall>(&self, call: S) -> ChildOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// As `run_child`, with 1 to 8 end hooks.
    pub async fn run_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts a child workflow and does not wait; `when_parent_ends` says whether it is cancelled or keeps running
    /// when this run ends.
    pub async fn start_child<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run> {
        unimplemented!("API design crate")
    }
    /// As `start_child`, with 1 to 8 end hooks.
    pub async fn start_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run> {
        unimplemented!("API design crate")
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded, so no lost reply: one
    /// failed fact, `Err(reason)`.
    pub async fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub async fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub async fn start<S: StartCall>(
        &self,
        call: S,
    ) -> Result<Started<S::Run>, RecordedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub async fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub async fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<Signaled<R>, RecordedSignalReason> {
        unimplemented!("API design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal when the key names no run, in one
    /// transaction. Recorded. The dedup key is optional here: the record of this run holds the call, so a replay sends
    /// no second signal.
    pub async fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignaledOrStarted<S::Run, R>, RecordedSignalOrStartReason> {
        unimplemented!("API design crate")
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, RecordedReadReason> {
        unimplemented!("API design crate")
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, RecordedPublishedReadReason> {
        unimplemented!("API design crate")
    }
    /// Publishes the latest value of a declared name. No outcome. A value over the registered limit
    /// (`Cluster::stored_value_limit_bytes`) quarantines the run.
    pub async fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        unimplemented!("API design crate")
    }
    /// Sends the reply to a received signal. A second reply to one signal is a defect (a panic with
    /// `PerennialDefect`).
    pub async fn reply<P, R: Value>(&self, received: &SignalReceived<P, R>, value: R) {
        unimplemented!("API design crate")
    }
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant). A member that has not finished goes on:
    /// `ctx.unfinished(Unfinished::Stop).wait(member, until)` stops it.
    pub async fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        unimplemented!("API design crate")
    }
    /// The wait for one member with a choice of what happens to a member that has not finished.
    pub fn unfinished(&self, unfinished: Unfinished) -> UnfinishedWait<'_> {
        unimplemented!("API design crate")
    }
    /// The wait that `wait_first!` writes: `Answer` is `FirstOf2` to `FirstOf8`, by the position of the member.
    #[doc(hidden)]
    pub async fn first_of_named_members<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
        unfinished: Unfinished,
    ) -> M::Answer {
        unimplemented!("API design crate")
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant). The other members go on: `ctx.unfinished(Unfinished::Stop).wait_first_list(members, until)` stops them.
    pub async fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        unimplemented!("API design crate")
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub async fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        unimplemented!("API design crate")
    }
    /// Waits for every member (1 to 8), or stops at `until`. Never stops the other work.
    pub async fn wait_all_until<M: BoundedWaitMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answers> {
        unimplemented!("API design crate")
    }
    /// Waits for every member (1 to 8), or stops early when a signal of `early` (such as `EndRequest::arrival()`) comes
    /// or `until` passes. `early` is one arrival, or a tuple of 2 to 7.
    pub async fn wait_all_or_signal<M: BoundedWaitMembers, E: EarlySignals>(
        &self,
        members: M,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<M::Answers> {
        unimplemented!("API design crate")
    }
    /// Waits for every pending step or child member of one type (1 to 10,000).
    #[must_use = "each member of the list ended with its own outcome"]
    pub async fn wait_all_list<P: WaitAllMember>(&self, pending: Vec<P>) -> Vec<P::Answer> {
        unimplemented!("API design crate")
    }
    /// Waits for every member of a list of one type (1 to 10,000), or stops at `until`.
    pub async fn wait_all_list_until<M: BoundedWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<Vec<M::Answer>> {
        unimplemented!("API design crate")
    }
    /// As `wait_all_list_until`, stopping early when a signal of `early` comes: one arrival, or a tuple of 2 to 7.
    pub async fn wait_all_list_or_signal<M: BoundedWaitMember, E: EarlySignals>(
        &self,
        members: Vec<M>,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<Vec<M::Answer>> {
        unimplemented!("API design crate")
    }
    /// Asks the open steps (`StoppedByWorkflowCode`) and child runs (`CancelledByParent`) to stop. An item that ended
    /// keeps its outcome. 1 to 8 members.
    pub async fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        unimplemented!("API design crate")
    }
    /// As `stop_steps`, for a list (1 to 1,000).
    pub async fn stop_steps_list<P: WaitAllMember>(&self, items: Vec<P>) {
        unimplemented!("API design crate")
    }
    /// Durable sleep until `until` (a `Duration` from now, or an instant).
    pub async fn sleep(&self, until: impl TimeBound) {
        unimplemented!("API design crate")
    }
    /// Runs `compute` once and records its value; a replay gives the recorded value. For a local computation that
    /// differs between runs (a random value). `compute` does no I/O and calls no Perennial (a step does I/O). Over the
    /// recorded value maximum: `InvalidCall` (`ValueTooLarge`).
    pub async fn record<V: Value>(
        &self,
        compute: impl FnOnce() -> V + Send,
    ) -> Result<V, InvalidCall<RecordedValueInvalid>> {
        unimplemented!("API design crate")
    }
    /// The recorded current UTC time (the same in every replay).
    pub async fn now(&self) -> Timestamp {
        unimplemented!("API design crate")
    }
    /// A recorded random UUID (the same in every replay).
    pub async fn new_id(&self) -> uuid::Uuid {
        unimplemented!("API design crate")
    }
    /// Records and answers whether `patch` applies to this run: true in a run that first asks for it after the deploy
    /// that adds the patch, false in a run that passed that first call before the deploy. The first call decides: each
    /// later call gives the same answer, until a new segment.
    pub async fn patch_applies(&self, patch: Patch) -> bool {
        unimplemented!("API design crate")
    }
    /// The steps left in the current segment before the run must roll over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        unimplemented!("API design crate")
    }
    /// Rolls this run over into a fresh segment of durable function `D` (the same workflow name; this or another
    /// registered version) with `input`. Wait for or stop every open step first, or this gives
    /// `NewSegmentWithOpenSteps`. Return the [`NewSegment`] as the stop of the body (`Err(segment.into())`), right
    /// after this call: an input over the stored value limit gives `InvalidCall` (`ValueTooLarge`), but with another
    /// `ctx` call between the two it holds the run (`WorkflowCodeRaised`).
    pub fn new_segment<D: DurableFunction>(
        &self,
        input: D::Input,
    ) -> Result<NewSegment, NewSegmentReason> {
        unimplemented!("API design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, R::RecordedCancelReason> {
        unimplemented!("API design crate")
    }
    pub async fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub async fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub async fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedUnblockReason> {
        unimplemented!("API design crate")
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub async fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub async fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestAnswer, RecordedRequestEndReason> {
        unimplemented!("API design crate")
    }
    /// Moves an open durable-function run to `version` (checked by replay).
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedVersionMoveReason> {
        unimplemented!("API design crate")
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
    /// The parent run ended and left the step's child run, which keeps running.
    ChildKeptRunning {
        child: WorkflowRunId,
        parent_ended_at: Timestamp,
    },
}

/// The input of a step end hook: the run, the 1-based step number, the step's input, and how the step ended. `N`:
/// the reasons of `NotCompleted` of the step's kind (`DurableChildEndReason`, `GraphChildEndReason` for a child).
#[derive(Debug)]
#[non_exhaustive]
pub struct StepEndHookInput<In, T, E, N = StepEndReason> {
    pub run_id: WorkflowRunId,
    pub step: u32,
    pub input: In,
    pub end: StepEnd<T, E, N>,
}

impl<In, T, E> RunEndHookInput<In, T, E> {
    /// A sample for the check input of a graph that a run end hook starts: a run with the input `input` that ended with
    /// `end`. `run` has an id of zeros, the name `sample_of_a_check` and version 1.
    pub fn for_check(
        input: In,
        end: Result<T, StepError<E, DurableRunEndReason>>,
    ) -> RunEndHookInput<In, T, E> {
        unimplemented!("API design crate")
    }
    /// How the run ended: a declared error and a system failure are `Failed`.
    pub fn end_kind(&self) -> RunEndKind {
        unimplemented!("API design crate")
    }
}

impl<In, T> GraphRunEndHookInput<In, T> {
    /// A sample for the check input of a graph that the run end hook of a graph starts, as [`RunEndHookInput::for_check`].
    pub fn for_check(
        input: In,
        end: Result<T, StepError<NoError, GraphRunEndReason>>,
    ) -> GraphRunEndHookInput<In, T> {
        unimplemented!("API design crate")
    }
    /// How the graph run ended: a system failure and an end join that was not met are `Failed`.
    pub fn end_kind(&self) -> RunEndKind {
        unimplemented!("API design crate")
    }
}

impl<In, T, E, N> StepEndHookInput<In, T, E, N> {
    /// A sample for the check input of a graph that a step end hook starts: step 1 of a run with an id of zeros, with the
    /// input `input`, that ended with `end`.
    pub fn for_check(input: In, end: StepEnd<T, E, N>) -> StepEndHookInput<In, T, E, N> {
        unimplemented!("API design crate")
    }
    /// How the step ended. A step end hook starts after the step ended, or after the parent run ended and the child kept running, so a skipped node is a defect.
    pub fn end_kind(&self) -> StepEndKind {
        unimplemented!("API design crate")
    }
}

impl<In: serde::Serialize, T: serde::Serialize, E: serde::Serialize> serde::Serialize
    for RunEndHookInput<In, T, E>
{
}
impl<'de, In: serde::Deserialize<'de>, T: serde::Deserialize<'de>, E: serde::Deserialize<'de>>
    serde::Deserialize<'de> for RunEndHookInput<In, T, E>
{
}
impl<In: serde::Serialize, T: serde::Serialize> serde::Serialize for GraphRunEndHookInput<In, T> {}
impl<'de, In: serde::Deserialize<'de>, T: serde::Deserialize<'de>> serde::Deserialize<'de>
    for GraphRunEndHookInput<In, T>
{
}
impl<In: serde::Serialize, T: serde::Serialize, E: serde::Serialize, N: serde::Serialize>
    serde::Serialize for StepEndHookInput<In, T, E, N>
{
}
impl<
    'de,
    In: serde::Deserialize<'de>,
    T: serde::Deserialize<'de>,
    E: serde::Deserialize<'de>,
    N: serde::Deserialize<'de>,
> serde::Deserialize<'de> for StepEndHookInput<In, T, E, N>
{
}
