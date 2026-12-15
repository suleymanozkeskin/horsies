//! What code sees inside a worker: an attempt and its no-wait app, a workflow context, a graph builder, end hook
//! inputs. The blocking forms are in [`crate::blocking`].

use std::convert::Infallible;
use std::marker::PhantomData;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::app::{
    InfrastructureRefusal, KeyedSendError, NoWaitCommandError, ReadRefusal, RecordedCommandError,
    RepeatError, RequestEndRefusal, RunRef, SendError, SignalError, SignalOrStartError,
    UnblockRefusal, ValueReadError, VersionMoveRefusal,
};
use crate::definitions::{
    DatabaseStepCall, DurableFunction, EndHook, HorsiesError, InlineStepCall, Once, Patch,
    PublishedValue, SignalCall, TaskCall, TimeBound, Value, WorkflowCall,
};
use crate::results::{
    refusal_enum, AttemptLostClaim, CommandNotAllowedInState, DeployError, InlineStepHasNoOutput,
    InvalidCall, KeyConflict, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding,
    NewSegmentWithOpenSteps, OutcomeUnknown, OutcomeUnknownCallAgain, OutputAfterLimit,
    RunDroppedByRetention, RunLimitFull, RunNotFound, RunNotFoundMayStillCommit,
    RunOfAnotherDefinition, SignalAlreadyReplied, SignalBufferFull, SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnded, SignalRefusedWorkflowRunEnding, TokenOfAnotherRun,
    TransientError, ValueErased, WaitTargetRunsInsideWakeUp,
};
use crate::runs::{
    Cancelled, ChangeToken, CommandApplied, DeadlinePassed, EndJoinNotMet, EndRequestRecorded,
    NodeSkipped, Origin, QuarantineId, Repaired, ReplyNotComing, RunEndKind, RunEndedValueTooLarge,
    RunningSteps, Seen, Sent, SignalSent, Started, StepEndKind, StopRequested, SystemFailure,
    TaskRunId, TaskRunRef, VersionMoveRecorded, WorkerId, WorkflowRunId, WorkflowRunRef,
    WorkflowRunState,
};

pub(crate) mod sealed {
    pub trait Sealed {}
}

// ---------------------------------------------------------------------------------------------------------------------
// Task attempts
// ---------------------------------------------------------------------------------------------------------------------

/// The refusals of a write of live output.
#[derive(Debug, Clone)]
pub enum OutputWriteError {
    AttemptLostClaim(AttemptLostClaim),
    OutputAfterLimit(OutputAfterLimit),
    InlineStepHasNoOutput(InlineStepHasNoOutput),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
}

refusal_enum!(OutputWriteError {
    AttemptLostClaim,
    OutputAfterLimit,
    InlineStepHasNoOutput,
    InvalidCall,
    DeployError,
    TransientError,
    OutcomeUnknownCallAgain
});

/// The refusals of a publish from a task attempt.
#[derive(Debug, Clone)]
pub enum AttemptPublishError {
    AttemptLostClaim(AttemptLostClaim),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
}

refusal_enum!(AttemptPublishError {
    AttemptLostClaim,
    InvalidCall,
    DeployError,
    TransientError,
    OutcomeUnknownCallAgain
});

/// The live output of one attempt: an ordered history of byte chunks (at most 65,536 bytes per chunk; no per-attempt
/// chunk or 16 MiB cap). Chunk numbers are 1-based and strictly increasing across attempts of the task run.
#[derive(Debug)]
pub struct OutputWriter {
    handle: crate::link::HeldAttempt,
}

impl OutputWriter {
    pub async fn write(&self, chunk: &[u8]) -> Result<(), OutputWriteError> {
        todo!("the attempt operations need the retention class id of the run (AttemptRun); the attempt scope does not give it")
    }
}

/// The calls of a task body that start, read or command other work. It has no wait: a body must not hold its seat
/// while another run needs one. `state` and `published` are one-shot reads (do not poll them in a tight loop). A lost
/// reply is repaired with `repeat`.
#[derive(Debug)]
pub struct NoWaitApp {
    handle: crate::link::HeldAttempt,
}

impl NoWaitApp {
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<Sent<TaskRunRef<In, T, E>>>> {
        todo!()
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedSendError<Sent<TaskRunRef<In, T, E>>>> {
        todo!()
    }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, SendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        todo!()
    }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedSendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        todo!()
    }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
        todo!()
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction.
    pub async fn signal_or_start<
        In: Value,
        T: Value,
        E: HorsiesError,
        P: Value,
        R: Send + 'static,
    >(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
    > {
        todo!()
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadRefusal> {
        todo!()
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError> {
        todo!()
    }
    pub async fn repeat<S>(&self, lost: OutcomeUnknown<S>) -> Result<Repaired<S>, RepeatError<S>> {
        todo!()
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, R::CancelRefusal>> {
        todo!()
    }
    pub async fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        todo!()
    }
    pub async fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        todo!()
    }
    pub async fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, UnblockRefusal>> {
        todo!()
    }
    /// Ends the workflow run as `Failed` (`FailedByRun`) and cancels open steps; `running_steps` controls running steps.
    pub async fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        todo!()
    }
    /// Requests end of a durable function run (`window`: > 0, no maximum). Graph runs refuse with `GraphRunRefusesEndRequest`.
    pub async fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, NoWaitCommandError<EndRequestRecorded, RequestEndRefusal>> {
        todo!()
    }
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, NoWaitCommandError<VersionMoveRecorded, VersionMoveRefusal>>
    {
        todo!()
    }
}

/// What the host scope or the test runtime tells an attempt about its run.
#[derive(Debug)]
pub(crate) enum ScopeFacts {
    /// The attempt of a body that runs in a worker child: the core gives its fencing token, which names the run and the
    /// number.
    InRun {
        run: TaskRunId,
        number: u32,
        fencing_token: u64,
    },
    /// The attempt of a stand-in body of the test runtime: the runtime tells the run and the number only.
    StandIn { run: TaskRunId, number: u32 },
}

/// One attempt of a task run, as its `async fn` body sees it.
#[derive(Debug)]
pub struct Attempt {
    handle: crate::link::HeldAttempt,
    output: OutputWriter,
    app: NoWaitApp,
    facts: ScopeFacts,
}

impl Attempt {
    /// The attempt of a stand-in body: the handle and the facts that the test runtime gives it.
    pub(crate) fn of_stand_in(
        handle: horsies_core::client::AttemptHandle,
        view: &horsies_core::testing::AttemptView,
    ) -> Attempt {
        let handle = crate::link::HeldAttempt(handle);
        let number = match u32::try_from(view.attempt) {
            Ok(number) => number,
            Err(_) => crate::link::defect(
                "attempt".to_owned(),
                format!("the test runtime gave the attempt number {}", view.attempt),
            ),
        };
        let facts = ScopeFacts::StandIn {
            run: TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(view.task_run_id)),
            number,
        };
        Attempt {
            output: OutputWriter {
                handle: handle.clone(),
            },
            app: NoWaitApp {
                handle: handle.clone(),
            },
            handle,
            facts,
        }
    }

    /// The attempt of the body that runs on this task or thread.
    pub(crate) fn of_current_scope() -> Attempt {
        let handle = match horsies_core::host::current_attempt() {
            Ok(handle) => crate::link::HeldAttempt(handle),
            Err(missing) => crate::link::defect("attempt".to_owned(), missing.to_string()),
        };
        let facts = match horsies_core::host::run_task_attempt() {
            Ok(attempt) => ScopeFacts::InRun {
                run: TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(attempt.task_id())),
                number: attempt.attempt().get(),
                fencing_token: attempt.fencing_token().value(),
            },
            Err(missing) => crate::link::defect("attempt".to_owned(), missing.to_string()),
        };
        Attempt {
            output: OutputWriter {
                handle: handle.clone(),
            },
            app: NoWaitApp {
                handle: handle.clone(),
            },
            handle,
            facts,
        }
    }
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    /// The same text in every attempt of this task run. Give it alone as the idempotency key of an outside system that
    /// compares keys for equality.
    pub fn operation_key(&self) -> &str {
        todo!("the core does not export the operation key of an attempt (TaskAttempt::operation_key, host::run_task_attempt is crate-private)")
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        match &self.facts {
            ScopeFacts::InRun { fencing_token, .. } => *fencing_token,
            ScopeFacts::StandIn { .. } => crate::link::defect(
                "attempt".to_owned(),
                "fencing_token is not given to the stand-in body of a test runtime".to_owned(),
            ),
        }
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run(&self) -> &TaskRunId {
        match &self.facts {
            ScopeFacts::InRun { run, .. } | ScopeFacts::StandIn { run, .. } => run,
        }
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        match &self.facts {
            ScopeFacts::InRun { number, .. } | ScopeFacts::StandIn { number, .. } => *number,
        }
    }
    pub fn worker(&self) -> &WorkerId {
        todo!("the core gives an attempt no worker id: BodyRun holds the worker as text only")
    }
    /// What created this run.
    pub fn origin(&self) -> &Origin {
        todo!("the core gives an attempt no origin: only a read of the run's state holds it")
    }
    /// The top-level origin of this run's lineage (walking through steps, children, reruns, and end hooks).
    pub fn root_origin(&self) -> &Origin {
        todo!("the core gives an attempt no origin lineage")
    }
    /// A stop request that reached the attempt (`None`: none).
    pub fn stop_request(&self) -> Option<StopRequested> {
        todo!("the core's cancel state names the cause and no request time (StopRequested.requested_at)")
    }
    /// Publishes the latest value of a declared name, fenced by the attempt's claim.
    pub async fn publish<V: Value>(
        &self,
        value: PublishedValue<V>,
        current: V,
    ) -> Result<(), AttemptPublishError> {
        todo!("the attempt operations need the retention class id of the run (AttemptRun); the attempt scope does not give it")
    }
    /// The latest value published under this name by this task run (from an earlier attempt or earlier in this attempt).
    pub async fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError<InfrastructureRefusal>> {
        todo!("the attempt operations need the retention class id of the run (AttemptRun); the attempt scope does not give it")
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Wait members
// ---------------------------------------------------------------------------------------------------------------------

/// What a [`WaitMember`] waits for.
#[derive(Debug, Clone)]
pub(crate) enum WaitMemberKind {
    Signal {
        name: &'static str,
        match_key: Option<String>,
    },
    EndRequest,
}

/// A member of a wait (`wait_first`, a graph signal wait). `A` is what the wait answers when this member comes first.
#[derive(Debug)]
pub struct WaitMember<A> {
    pub(crate) kind: WaitMemberKind,
    answer: PhantomData<fn() -> A>,
}

impl<A> WaitMember<A> {
    pub(crate) fn of_signal(name: &'static str, match_key: Option<String>) -> WaitMember<A> {
        WaitMember {
            kind: WaitMemberKind::Signal { name, match_key },
            answer: PhantomData,
        }
    }

    pub(crate) fn of_end_request() -> WaitMember<A> {
        WaitMember {
            kind: WaitMemberKind::EndRequest,
            answer: PhantomData,
        }
    }
}

/// A step or a child run that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
#[derive(Debug)]
#[must_use]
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

/// A member of `wait_first`: a [`WaitMember`] or a [`Pending`].
pub trait AnyWaitMember: sealed::Sealed {
    type Answer;
}

impl<A> sealed::Sealed for WaitMember<A> {}
impl<A> AnyWaitMember for WaitMember<A> {
    type Answer = A;
}
impl<A> sealed::Sealed for Pending<A> {}
impl<A> AnyWaitMember for Pending<A> {
    type Answer = A;
}

/// A signal that a wait took. Reply with `ctx.reply(&received, value)`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalReceived<P, R> {
    pub payload: P,
    pub match_key: Option<String>,
    pub sent_at: DateTime<Utc>,
    reply: PhantomData<fn() -> R>,
}

/// A wait took the run's end request. If the run has not ended at `window_ends_at`, it ends cancelled.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EndRequested {
    pub requested_at: DateTime<Utc>,
    pub window_ends_at: DateTime<Utc>,
    pub reason: String,
}

impl EndRequested {
    pub fn end_run_cancelled<T, E>(&self) -> WorkflowResult<T, E> {
        WorkflowResult::CancelledByEndRequest(EndRunCancelled {
            requested_at: self.requested_at,
        })
    }
}

/// The `until` bound of a wait came first.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TimeReached {
    pub reached_at: DateTime<Utc>,
}

/// The cancelled end that an end request asked for. `EndRequested::end_run_cancelled` wraps it in `WorkflowResult::CancelledByEndRequest`.
#[derive(Debug, Clone)]
pub struct EndRunCancelled {
    requested_at: DateTime<Utc>,
}

/// The roll-over of a long-lived run into a fresh record with the same run id. Only `new_segment` makes it.
#[derive(Debug, Clone)]
pub struct NewSegment {
    segment: u32,
}

/// What a durable function body returns.
#[derive(Debug, Clone)]
pub enum WorkflowResult<T, E> {
    Completed(T),
    Failed(E),
    CancelledByEndRequest(EndRunCancelled),
    NewSegment(NewSegment),
}

/// Why `ChangeOf::end` answered with no end: a recorded value over the maximum, a target that runs inside a wake-up,
/// an erased value, or a refusal of the read.
#[derive(Debug, Clone)]
pub enum ChangeOfEndError {
    RunEndedValueTooLarge(RunEndedValueTooLarge),
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    ValueErased(ValueErased),
    Refused(RecordedReadRefusal),
}

/// Why `ChangeOf::state` (or the target check of `ChangeOf::published`) was refused: the target runs inside a wake-up,
/// or the read was refused.
#[derive(Debug, Clone)]
pub enum ChangeOfStateError {
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    Refused(RecordedReadRefusal),
}

refusal_enum!(ChangeOfStateError {
    WaitTargetRunsInsideWakeUp,
    Refused
});

/// Why `ChangeOf::state_after` or `ChangeOf::published_after` answered with no change: the token belongs to another
/// run, the target runs inside a wake-up, or the read was refused.
#[derive(Debug, Clone)]
pub enum ChangeOfAfterError {
    TokenOfAnotherRun(TokenOfAnotherRun),
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    Refused(RecordedReadRefusal),
}

refusal_enum!(ChangeOfAfterError {
    TokenOfAnotherRun,
    WaitTargetRunsInsideWakeUp,
    Refused
});

/// Why `ChangeOf::reply` answered with no reply: none can come, the receiver was dropped by retention, or the value was erased.
#[derive(Debug, Clone)]
pub enum ChangeOfReplyError {
    ReplyNotComing(ReplyNotComing),
    RunDroppedByRetention(RunDroppedByRetention),
    ValueErased(ValueErased),
}

/// Waits of a durable function on another run: its end, its state, a published value, a reply.
#[derive(Debug, Clone, Copy)]
pub struct ChangeOf;

impl ChangeOf {
    /// Waits for `run` to end. Task runs return `Result<T, StepError<E>>` (no `EndJoinNotMet`); workflow runs return `RunEnd<T, E>`.
    pub fn end<R: RunRef>(run: &R) -> WaitMember<Result<R::End, ChangeOfEndError>> {
        todo!()
    }
    /// Returns a workflow run's current state immediately with its change token. A task run has no state wait: wait for
    /// its end (`ChangeOf::end`) or a published value (`ChangeOf::published`).
    pub fn state<In, T, E>(
        run: &WorkflowRunRef<In, T, E>,
    ) -> WaitMember<Result<Seen<WorkflowRunState>, ChangeOfStateError>> {
        todo!()
    }
    /// Waits for a workflow run's next state change after `after`.
    pub fn state_after<In, T, E>(
        run: &WorkflowRunRef<In, T, E>,
        after: ChangeToken,
    ) -> WaitMember<Result<Seen<WorkflowRunState>, ChangeOfAfterError>> {
        todo!()
    }
    /// Returns the latest published value immediately if one exists, or waits for the first publication.
    pub fn published<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
    ) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfStateError>>> {
        todo!()
    }
    /// Waits for the next published value after `after`.
    pub fn published_after<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfAfterError>>> {
        todo!()
    }
    /// Waits for the reply to a sent signal whose reply type crosses the wire.
    pub fn reply<R: Value>(sent: &SignalSent<R>) -> WaitMember<Result<R, ChangeOfReplyError>> {
        todo!()
    }
}

/// The members of a `wait_first` (or `wait_all_until` / `wait_all_or_signal`) call: a tuple of 1 to 8 members.
pub trait WaitFirstMembers {
    type Answer;
    type AllAnswers;
}

/// The members of `wait_all` and `stop_steps`: a tuple of 1 to 8 [`Pending`]s; `wait_all` answers a tuple of their ends.
pub trait WaitAllMembers {
    type Answers;
}

macro_rules! first_of {
    ($name:ident { $($variant:ident: $param:ident),+ }) => {
        /// The answer of a `wait_first`: the member that came first, or the `until` bound.
        #[derive(Debug)]
        pub enum $name<$($param),+> {
            $($variant($param),)+
            TimeReached(TimeReached),
        }
        impl<$($param: AnyWaitMember),+> WaitFirstMembers for ($($param,)+) {
            type Answer = $name<$($param::Answer),+>;
            type AllAnswers = ($($param::Answer,)+);
        }
        impl<$($param),+> WaitAllMembers for ($(Pending<$param>,)+) {
            type Answers = ($($param,)+);
        }
    };
}

first_of!(FirstOf1 { First: A });
first_of!(FirstOf2 {
    First: A,
    Second: B
});
first_of!(FirstOf3 {
    First: A,
    Second: B,
    Third: C
});
first_of!(FirstOf4 {
    First: A,
    Second: B,
    Third: C,
    Fourth: D
});
first_of!(FirstOf5 {
    First: A,
    Second: B,
    Third: C,
    Fourth: D,
    Fifth: E
});
first_of!(FirstOf6 {
    First: A,
    Second: B,
    Third: C,
    Fourth: D,
    Fifth: E,
    Sixth: F
});
first_of!(FirstOf7 {
    First: A,
    Second: B,
    Third: C,
    Fourth: D,
    Fifth: E,
    Sixth: F,
    Seventh: G
});
first_of!(FirstOf8 {
    First: A,
    Second: B,
    Third: C,
    Fourth: D,
    Fifth: E,
    Sixth: F,
    Seventh: G,
    Eighth: H
});

// ---------------------------------------------------------------------------------------------------------------------
// Durable functions
// ---------------------------------------------------------------------------------------------------------------------

/// How a step (a task run of a durable function) ended when it did not complete. A run end, not a refusal.
#[derive(Debug, Clone)]
pub enum StepError<E> {
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
}

impl<E: std::fmt::Debug> std::fmt::Display for StepError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StepError::Failed(error) => write!(f, "step failed: {error:?}"),
            StepError::SystemFailure(failure) => {
                write!(
                    f,
                    "step system failure ({:?}): {}",
                    failure.code, failure.detail
                )
            }
            StepError::Cancelled(cancelled) => {
                write!(f, "step cancelled ({:?})", cancelled.cause)
            }
            StepError::DeadlinePassed(passed) => {
                write!(
                    f,
                    "step deadline passed ({:?}) at {}",
                    passed.cause, passed.ended_at
                )
            }
        }
    }
}

impl<E: std::fmt::Debug> std::error::Error for StepError<E> {}

/// The refusals of a recorded read of another run by its ref (a deployment cause quarantines the run instead).
#[derive(Debug, Clone)]
pub enum RecordedReadRefusal {
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedReadRefusal {
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    InvalidCall
});

/// The refusals of a recorded send or start with no key.
#[derive(Debug, Clone)]
pub enum RecordedCallError {
    RunLimitFull(RunLimitFull),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedCallError {
    RunLimitFull,
    InvalidCall
});

/// The refusals of a recorded send or start with an idempotency key.
#[derive(Debug, Clone)]
pub enum KeyedRecordedCallError {
    KeyConflict(KeyConflict),
    RunLimitFull(RunLimitFull),
    InvalidCall(InvalidCall),
}

refusal_enum!(KeyedRecordedCallError {
    KeyConflict,
    RunLimitFull,
    InvalidCall
});

/// The refusals of a recorded signal.
#[derive(Debug, Clone)]
pub enum RecordedSignalError {
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    SignalRefusedWorkflowRunEnded(SignalRefusedWorkflowRunEnded),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedSignalError {
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    SignalRefusedWorkflowRunEnding,
    SignalRefusedWorkflowRunEnded,
    SignalBufferFull,
    SignalDedupKeyConflict,
    InvalidCall
});

/// The refusals of a recorded `signal_or_start` (no lost reply, no deployment or transient error).
#[derive(Debug, Clone)]
pub enum RecordedSignalOrStartError {
    KeyConflict(KeyConflict),
    KeyRunEnding(KeyRunEnding),
    KeyRunEndedInsideWindow(KeyRunEndedInsideWindow),
    KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever),
    RunLimitFull(RunLimitFull),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedSignalOrStartError {
    KeyConflict,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    RunLimitFull,
    SignalBufferFull,
    SignalDedupKeyConflict,
    InvalidCall
});

/// What a child run does when its parent ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildAtParentEnd {
    Cancel,
    KeepRunning,
}

/// `signal_or_start` signaled the key's open run or started one with the signal. `started`: it started the run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignaledOrStarted<R, S> {
    pub run: R,
    pub started: bool,
    pub signal: S,
}

/// The context of an `async fn` durable function body. Every call is recorded; a replay gives the recorded answer. The
/// body must not read the clock, randomness, files, the network or the database directly (`horsies check` scans).
#[derive(Debug)]
pub struct WorkflowContext {
    run: u32,
}

impl WorkflowContext {
    /// Runs a task as a queued step (its call carries the deadline and priority) and waits for its end.
    pub async fn run_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        todo!()
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub async fn run_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        todo!()
    }
    /// Starts a queued step without waiting; wait on the returned [`Pending`] handle.
    pub async fn start_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Pending<Result<T, StepError<E>>> {
        todo!()
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub async fn start_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<Result<T, StepError<E>>> {
        todo!()
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (isolated or limited tasks are refused by
    /// `horsies check`). Its call (`Task::inline_call`) has no deadline and no priority.
    pub async fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        todo!()
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub async fn run_inline_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        todo!()
    }
    /// Reads/writes tables sharing the horsies database and records the step in one transaction, exactly once.
    pub async fn run_database_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        todo!()
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub async fn run_database_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        todo!()
    }
    /// Runs a child workflow (cancelled if this parent ends) and waits for its end.
    pub async fn run_child<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> RunEnd<T, E> {
        todo!()
    }
    /// As `run_child`, with 1 to 8 end hooks (hook error type is `ChildError<E>` to cover `EndJoinNotMet`).
    pub async fn run_child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> RunEnd<T, E> {
        todo!()
    }
    /// Starts a child workflow without waiting; `when_parent_ends` sets whether it cancels or keeps running if this parent ends.
    pub async fn start_child<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        when_parent_ends: ChildAtParentEnd,
    ) -> Pending<RunEnd<T, E>> {
        todo!()
    }
    /// As `start_child`, with 1 to 8 end hooks (hook error type is `ChildError<E>`).
    pub async fn start_child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> Pending<RunEnd<T, E>> {
        todo!()
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded.
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedCallError> {
        todo!()
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedRecordedCallError> {
        todo!()
    }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, RecordedCallError> {
        todo!()
    }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedRecordedCallError> {
        todo!()
    }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, RecordedSignalError> {
        todo!()
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction. Recorded.
    pub async fn signal_or_start<
        In: Value,
        T: Value,
        E: HorsiesError,
        P: Value,
        R: Send + 'static,
    >(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        RecordedSignalOrStartError,
    > {
        todo!()
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, RecordedReadRefusal> {
        todo!()
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError<RecordedReadRefusal>> {
        todo!()
    }
    /// Publishes the latest value of a declared name. Over the protocol hard maximum: `ValueTooLarge`; over
    /// `Cluster::stored_value_limit_bytes`: the run is quarantined.
    pub async fn publish<V: Value>(
        &self,
        value: PublishedValue<V>,
        current: V,
    ) -> Result<(), InvalidCall> {
        todo!()
    }
    /// Sends the reply to a received signal; the first reply stays (`SignalAlreadyReplied` on a duplicate).
    pub async fn reply<P, R: Value>(
        &self,
        received: &SignalReceived<P, R>,
        value: R,
    ) -> Result<(), SignalAlreadyReplied> {
        todo!()
    }
    /// Waits for the first member that comes, or for `until` (a `Duration` from now, or a timestamp; no maximum).
    /// A wait never stops work: remaining members stay as they are.
    pub async fn wait_first<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> M::Answer {
        todo!()
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub async fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        todo!()
    }
    /// Waits for every member (1 to 8 `Pending` or `ChangeOf` waits), or stops when `until` passes. Never stops remaining work.
    pub async fn wait_all_until<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> FirstOf1<M::AllAnswers> {
        todo!()
    }
    /// Waits for every member (1 to 8 `Pending` or `ChangeOf` waits), or stops early when `early` (such as `EndRequest::arrival()`) arrives or `until` passes.
    pub async fn wait_all_or_signal<M: WaitFirstMembers, S>(
        &self,
        members: M,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<M::AllAnswers, S> {
        todo!()
    }
    /// Waits for every pending member of one type (1 to 10,000).
    pub async fn wait_all_list<A>(&self, pending: Vec<Pending<A>>) -> Vec<A> {
        todo!()
    }
    /// As `wait_all_list` (1 to 10,000), bounded by `until`. Never stops remaining work.
    pub async fn wait_all_list_until<A>(
        &self,
        pending: Vec<Pending<A>>,
        until: impl TimeBound,
    ) -> FirstOf1<Vec<A>> {
        todo!()
    }
    /// As `wait_all_list` (1 to 10,000), stopping early when `early` arrives or `until` passes. Never stops remaining work.
    pub async fn wait_all_list_or_signal<A, S>(
        &self,
        pending: Vec<Pending<A>>,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<Vec<A>, S> {
        todo!()
    }
    /// Requests cancellation of still-open steps (`StoppedByWorkflowCode`) and child workflows (`CancelledByParent`).
    /// Already-ended items keep their outcome; wait on them if you need each final outcome. 1 to 8 members.
    pub async fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        todo!()
    }
    /// Requests cancellation of a dynamic list of open steps or children (1 to 1,000).
    pub async fn stop_steps_list<A>(&self, items: Vec<Pending<A>>) {
        todo!()
    }
    /// Durable sleep until `until` (a `Duration` from now, or a timestamp; no maximum).
    pub async fn sleep(&self, until: impl TimeBound) {
        todo!()
    }
    /// Runs `compute` once and records its value; a replay returns the recorded value. Use it for non-deterministic
    /// local computation (such as generating a random value). `compute` must not do I/O or call horsies (use a step for
    /// I/O). Refuses `InvalidCall` (`ValueTooLarge`) over the recorded value maximum.
    pub async fn record<V: Value>(
        &self,
        compute: impl FnOnce() -> V + Send,
    ) -> Result<V, InvalidCall> {
        todo!()
    }
    /// Recorded current UTC time (deterministic across replays).
    pub async fn now(&self) -> DateTime<Utc> {
        todo!()
    }
    /// Recorded random UUID (deterministic across replays).
    pub async fn new_id(&self) -> uuid::Uuid {
        todo!()
    }
    /// Records and returns whether `patch` applies to this run (old runs keep the old branch; new runs take the new one).
    pub async fn patch_applies(&self, patch: Patch) -> bool {
        todo!()
    }
    /// Remaining steps in the current segment before rolling over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        todo!()
    }
    /// Rolls this run over into a fresh segment of durable function `D` (same workflow name; same or another registered
    /// version) with `input`. Wait for or stop all open steps and children first, or this refuses `NewSegmentWithOpenSteps`.
    /// Wrap the returned [`NewSegment`] in `WorkflowResult::NewSegment`.
    pub fn new_segment<D: DurableFunction>(
        &self,
        input: D::Input,
    ) -> Result<NewSegment, NewSegmentWithOpenSteps> {
        todo!()
    }
    /// What created this run.
    pub fn origin(&self) -> &Origin {
        todo!()
    }
    /// Top-level origin of this run's lineage (walking through steps, children, reruns, and end hooks).
    pub fn root_origin(&self) -> &Origin {
        todo!()
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<R::CancelRefusal>> {
        todo!()
    }
    pub async fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        todo!()
    }
    pub async fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        todo!()
    }
    pub async fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<UnblockRefusal>> {
        todo!()
    }
    /// Ends the workflow run as `Failed` (`FailedByRun`) and cancels open steps; `running_steps` controls running steps.
    pub async fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        todo!()
    }
    /// Requests end of a durable function run (`window`: > 0, no maximum). Graph runs refuse with `GraphRunRefusesEndRequest`.
    pub async fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, RecordedCommandError<RequestEndRefusal>> {
        todo!()
    }
    /// Moves an open durable function run to `version` (checked by replay); existing refs stay valid for the same run id.
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedCommandError<VersionMoveRefusal>> {
        todo!()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Graphs
// ---------------------------------------------------------------------------------------------------------------------

/// How a graph node ended, as a node input gets it.
#[derive(Debug, Clone)]
pub enum NodeOutcome<T, E> {
    Completed(T),
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    NodeSkipped(NodeSkipped),
}

impl<T: Serialize, E: Send + Sync + 'static> Serialize for NodeOutcome<T, E> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        todo!()
    }
}

impl<'de, T: Deserialize<'de>, E: Send + Sync + 'static> Deserialize<'de> for NodeOutcome<T, E> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        todo!()
    }
}

/// The error side of a child node: the child's declared error, or its graph's end join not met.
#[derive(Debug, Clone)]
pub enum ChildError<E> {
    Failed(E),
    EndJoinNotMet(EndJoinNotMet),
}

/// A node of a graph that is being built.
pub trait Node: sealed::Sealed {
    fn id(&self) -> &str;
}

/// A node that runs a task or a child workflow. A child node's error side is [`ChildError`].
#[derive(Debug)]
pub struct WorkNode<T, E> {
    id: String,
    types: PhantomData<fn() -> (T, E)>,
}

impl<T, E> WorkNode<T, E> {
    /// A stand-in for the node's value, only for a field of another node's input.
    pub fn value(&self) -> T {
        todo!()
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcome<T, E> {
        todo!()
    }
}

/// A node that waits for one signal (no reply) or for `until`. If `until` passes before a matching signal arrives, the
/// node fails (`BuiltInCode::SignalWaitTimedOut`); downstream nodes using `value()` are `NodeSkipped` while `.ended()` joins proceed.
#[derive(Debug)]
pub struct SignalWaitNode<P> {
    id: String,
    payload: PhantomData<fn() -> P>,
}

impl<P> SignalWaitNode<P> {
    /// A stand-in for the signal's payload, only for a field of another node's input (runs only if the signal arrived before `until`).
    pub fn value(&self) -> P {
        todo!()
    }
}

/// A node that waits until a time.
#[derive(Debug)]
pub struct SleepNode {
    id: String,
}

/// A node that holds a join and runs no work. It completes when its join holds.
#[derive(Debug)]
pub struct JoinNode {
    id: String,
}

impl<T, E> sealed::Sealed for WorkNode<T, E> {}
impl<T, E> Node for WorkNode<T, E> {
    fn id(&self) -> &str {
        &self.id
    }
}
impl<P> sealed::Sealed for SignalWaitNode<P> {}
impl<P> Node for SignalWaitNode<P> {
    fn id(&self) -> &str {
        &self.id
    }
}
impl sealed::Sealed for SleepNode {}
impl Node for SleepNode {
    fn id(&self) -> &str {
        &self.id
    }
}
impl sealed::Sealed for JoinNode {}
impl Node for JoinNode {
    fn id(&self) -> &str {
        &self.id
    }
}

/// A join: the rule of `waits_for` and `completes_when`. Made from [`AllOf`], [`AnyOf`] or [`QuorumOf`].
#[derive(Debug)]
pub struct Join {
    members: Vec<String>,
}

/// Holds when every member holds. A member is a node that completed (`completed`) or that ended in any way (`ended`).
#[derive(Debug)]
pub struct AllOf {
    members: Vec<String>,
}

/// Holds when one member holds.
#[derive(Debug)]
pub struct AnyOf {
    members: Vec<String>,
}

macro_rules! join_member_builders {
    ($name:ident) => {
        impl $name {
            pub fn completed(self, node: &impl Node) -> $name {
                todo!()
            }
            pub fn ended(self, node: &impl Node) -> $name {
                todo!()
            }
            pub fn all_completed<T, E>(self, nodes: &[WorkNode<T, E>]) -> $name {
                todo!()
            }
            pub fn all_ended<T, E>(self, nodes: &[WorkNode<T, E>]) -> $name {
                todo!()
            }
            /// A nested join as one member.
            pub fn join(self, join: impl Into<Join>) -> $name {
                todo!()
            }
        }
        impl From<$name> for Join {
            fn from(join: $name) -> Join {
                todo!()
            }
        }
    };
}

macro_rules! join_members {
    ($name:ident) => {
        impl $name {
            pub fn new() -> $name {
                todo!()
            }
        }
        join_member_builders!($name);
    };
}

join_members!(AllOf);
join_members!(AnyOf);

/// Holds when at least `min_completed` members hold (for `ended` or nested `join` members, counts members that hold).
#[derive(Debug)]
pub struct QuorumOf {
    min_completed: usize,
    members: Vec<String>,
}

impl QuorumOf {
    pub fn new(min_completed: usize) -> QuorumOf {
        todo!()
    }
}

join_member_builders!(QuorumOf);

/// A stand-in for the outcomes of `nodes`, in order, only for a field of another node's input.
pub fn outcomes_of<T, E>(nodes: &[WorkNode<T, E>]) -> Vec<NodeOutcome<T, E>> {
    todo!()
}

/// A stand-in for the values of `nodes`, in order (every node must complete), only for a field of another node's input.
pub fn values_of<T, E>(nodes: &[WorkNode<T, E>]) -> Vec<T> {
    todo!()
}

/// The end rule of a graph: its output node and its end join.
#[derive(Debug)]
pub struct GraphEnd<T> {
    output: String,
    value: PhantomData<fn() -> T>,
}

/// Builds the nodes of one graph run from its input (at most 10,000 nodes; node ids unique, 1 to 255 bytes).
#[derive(Debug)]
pub struct GraphBuilder {
    nodes: Vec<String>,
}

impl GraphBuilder {
    pub fn task<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
    ) -> WorkNode<T, E> {
        todo!()
    }
    /// As `task`, with 1 to 8 end hooks that start when the node ends.
    pub fn task_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        todo!()
    }
    /// A node that runs when `waits_for` holds; a node whose join can no longer hold ends `NodeSkipped`.
    pub fn task_after<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, E> {
        todo!()
    }
    /// As `task_after`, with 1 to 8 end hooks.
    pub fn task_after_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        todo!()
    }
    pub fn child<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
    ) -> WorkNode<T, ChildError<E>> {
        todo!()
    }
    /// As `child`, with 1 to 8 end hooks (hook error type is `ChildError<E>`).
    pub fn child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> WorkNode<T, ChildError<E>> {
        todo!()
    }
    pub fn child_after<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, ChildError<E>> {
        todo!()
    }
    /// As `child_after`, with 1 to 8 end hooks (hook error type is `ChildError<E>`).
    pub fn child_after_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> WorkNode<T, ChildError<E>> {
        todo!()
    }
    /// Waits for a signal with no reply (`Signal<P, Infallible>`), or fails `SignalWaitTimedOut` when `until` passes;
    /// downstream `.value()` consumers are `NodeSkipped` on timeout while `.ended()` joins proceed.
    pub fn signal_wait<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: WaitMember<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
    ) -> SignalWaitNode<P> {
        todo!()
    }
    pub fn signal_wait_after<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: WaitMember<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SignalWaitNode<P> {
        todo!()
    }
    /// Waits until `until` (a `Duration` counts from when this node becomes ready; a timestamp is an absolute UTC instant).
    pub fn sleep(&mut self, node_id: impl Into<String>, until: impl TimeBound) -> SleepNode {
        todo!()
    }
    /// As `sleep`, starting when `waits_for` holds (a `Duration` counts from when `waits_for` holds).
    pub fn sleep_after(
        &mut self,
        node_id: impl Into<String>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SleepNode {
        todo!()
    }
    /// Names a reusable join as a node (runs no work; completes when `join` holds).
    pub fn join(&mut self, node_id: impl Into<String>, join: impl Into<Join>) -> JoinNode {
        todo!()
    }
    /// The node's value is published under `value` when the node completes.
    pub fn publish_as<T, E>(&mut self, node: &WorkNode<T, E>, value: PublishedValue<T>) {
        todo!()
    }
    /// The run completes with `output`'s value when `completes_when` holds; else it fails `EndJoinNotMet`.
    pub fn end<T, E>(
        &mut self,
        output: &WorkNode<T, E>,
        completes_when: impl Into<Join>,
    ) -> GraphEnd<T> {
        todo!()
    }
    /// What created this run.
    pub fn origin(&self) -> &Origin {
        todo!()
    }
    /// Top-level origin of this run's lineage.
    pub fn root_origin(&self) -> &Origin {
        todo!()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Run ends and end hook inputs
// ---------------------------------------------------------------------------------------------------------------------

/// How a workflow run ended: a child run's outcome, a run end hook's end, a step read's outcome.
#[derive(Debug, Clone)]
pub enum RunEnd<T, E> {
    Completed(T),
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    EndJoinNotMet(EndJoinNotMet),
}

/// The input of a run end hook: the run, its input and how it ended.
#[derive(Debug)]
#[non_exhaustive]
pub struct RunEndHookInput<In, T, E> {
    pub run: WorkflowRunRef<In, T, E>,
    pub input: In,
    pub end: RunEnd<T, E>,
}

/// The input of a step end hook: the run, the 1-based step number, the step's input, and how the step ended. For child
/// workflow steps, `E` is [`ChildError`] so `StepError::Failed(ChildError::EndJoinNotMet(..))` covers a child graph whose
/// end join was not met.
#[derive(Debug)]
#[non_exhaustive]
pub struct StepEndHookInput<In, T, E> {
    pub run: WorkflowRunId,
    pub step: u32,
    pub input: In,
    pub end: StepEnd<T, E>,
}

/// How a step ended, as its step end hook sees it.
#[derive(Debug)]
pub enum StepEnd<T, E> {
    /// The step's task run or child run ended.
    Ended(Result<T, StepError<E>>),
    /// The parent run ended and released the step's child run, which keeps running.
    ChildReleased {
        child: WorkflowRunId,
        released_at: DateTime<Utc>,
    },
}

impl<In, T, E> RunEndHookInput<In, T, E> {
    pub fn end_kind(&self) -> RunEndKind {
        todo!()
    }
}

impl<In, T, E> StepEndHookInput<In, T, E> {
    pub fn end_kind(&self) -> StepEndKind {
        todo!()
    }
}

macro_rules! hook_input_wire {
    ($name:ident) => {
        impl<In: Serialize, T: Serialize, E: Send + Sync + 'static> Serialize for $name<In, T, E> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                todo!()
            }
        }
        impl<'de, In: Deserialize<'de>, T: Deserialize<'de>, E: Send + Sync + 'static>
            Deserialize<'de> for $name<In, T, E>
        {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                todo!()
            }
        }
    };
}

hook_input_wire!(RunEndHookInput);
hook_input_wire!(StepEndHookInput);
