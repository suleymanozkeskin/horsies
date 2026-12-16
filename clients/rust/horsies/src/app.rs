//! The async client, its configuration, its caller transactions, its sub-surfaces (`schedules`, `queues`, `limits`,
//! `feed`, `ops`) and the refusal enums of its calls.
//!
//! Every call names its target first: `app.wait(&run, ..)`. A refusal enum lists only the refusals of its call, flat;
//! a command groups the refusals of reading its target as `Refused(ReadRefusal)`, and puts its own refusal in
//! `Command(R)` (Rust has no union of enums). A call of the outer client inside a worker child process is a programmer
//! defect (a panic with [`HorsiesDefect`](crate::HorsiesDefect)). The blocking client is [`crate::blocking::Client`].

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::context::{NodeOutcome, RecordedReadRefusal, RunEnd, SignaledOrStarted, StepError};
use crate::definitions::{
    Cap, DefinitionRef, Definitions, HorsiesError, Once, PublishedValue, Retention,
    SchedulePattern, ScheduleTarget, SignalCall, TaskCall, Value, WorkflowCall,
};
use crate::results::*;
use crate::runs::*;

pub(crate) mod sealed {
    use super::{
        BoxedCall, ChangeToken, ChangeWaitError, Client, CommandApplied, NoWaitCommandError, Once,
        OutputWaitError, PublishedValue, ReadRefusal, RecordedCommandError, RecordedReadRefusal,
        Seen, Value, ValueReadError,
    };
    use crate::context::{ChangeOfAfterError, ChangeOfEndError, ChangeOfStateError, WaitMember};
    use std::time::Duration;

    pub trait Sealed {}

    pub trait RunRefAttemptOps {
        type AttemptState;
        type AttemptStateCode: Copy;
        type AttemptEnd;
        type AttemptStepOutcome;
        type AttemptCancelHow;
        type AttemptCancelRefusal;
        type AttemptRerun;
        type AttemptRerunError;
        type AttemptKeyedRerunError;
        type AttemptTransactionRerun;
        type AttemptTransactionRerunError;

        fn rerun_run<'a>(
            &'a self,
            client: &'a Client,
            reason: &'a str,
        ) -> BoxedCall<'a, Result<Self::AttemptRerun, Self::AttemptRerunError>>;

        fn rerun_keyed_run<'a>(
            &'a self,
            client: &'a Client,
            key: Once,
            reason: &'a str,
        ) -> BoxedCall<'a, Result<Self::AttemptRerun, Self::AttemptKeyedRerunError>>;

        fn wait_published_run<'a, V: Value>(
            &'a self,
            client: &'a Client,
            value: PublishedValue<V>,
            max_wait: Duration,
        ) -> BoxedCall<'a, Result<Seen<V>, OutputWaitError<Self::AttemptStateCode>>>;

        fn wait_published_after_run<'a, V: Value>(
            &'a self,
            client: &'a Client,
            value: PublishedValue<V>,
            after: &'a ChangeToken,
            max_wait: Duration,
        ) -> BoxedCall<'a, Result<Seen<V>, ChangeWaitError<Self::AttemptStateCode, ValueReadError>>>;

        fn decode_step_outcome(
            &self,
            run_id: &crate::runs::WorkflowRunId,
            step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
        ) -> Result<Option<Self::AttemptStepOutcome>, crate::results::ValueErased>;

        fn state_in_attempt<'a>(
            &'a self,
            runner: &'a crate::link::CallRunner,
        ) -> BoxedCall<'a, Result<Self::AttemptState, ReadRefusal>>;

        fn published_in_attempt<'a, V: Value>(
            &'a self,
            runner: &'a crate::link::CallRunner,
            value: PublishedValue<V>,
        ) -> BoxedCall<'a, Result<Option<V>, ValueReadError>>;

        fn cancel_in_attempt<'a>(
            &'a self,
            runner: &'a crate::link::CallRunner,
            how: Self::AttemptCancelHow,
            reason: &'a str,
        ) -> BoxedCall<
            'a,
            Result<CommandApplied, NoWaitCommandError<CommandApplied, Self::AttemptCancelRefusal>>,
        >;

        fn published_in_durable<'a, V: Value>(
            &'a self,
            inner: &'a crate::calls_durable::DurableInner,
            value: PublishedValue<V>,
        ) -> BoxedCall<'a, Result<Option<V>, ValueReadError<RecordedReadRefusal>>>;

        fn state_in_durable<'a>(
            &'a self,
            inner: &'a crate::calls_durable::DurableInner,
        ) -> BoxedCall<'a, Result<Self::AttemptState, RecordedReadRefusal>>;

        fn cancel_in_durable<'a>(
            &'a self,
            inner: &'a crate::calls_durable::DurableInner,
            how: Self::AttemptCancelHow,
            reason: &'a str,
        ) -> BoxedCall<'a, Result<CommandApplied, RecordedCommandError<Self::AttemptCancelRefusal>>>;

        fn change_of_end(&self) -> WaitMember<Result<Self::AttemptEnd, ChangeOfEndError>>;

        fn change_of_published<V: Value>(
            &self,
            value: PublishedValue<V>,
        ) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfStateError>>>;

        fn change_of_published_after<V: Value>(
            &self,
            value: PublishedValue<V>,
            after: ChangeToken,
        ) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfAfterError>>>;

        fn caller_rerun<'a, C: super::CallerConnection>(
            &'a self,
            route: &'a mut crate::calls_caller::Route<'_, C>,
            reason: &'a str,
        ) -> BoxedCall<'a, Result<Self::AttemptTransactionRerun, Self::AttemptTransactionRerunError>>;

        fn caller_rerun_keyed<'a, C: super::CallerConnection>(
            &'a self,
            route: &'a mut crate::calls_caller::Route<'_, C>,
            key: Once,
            reason: &'a str,
        ) -> BoxedCall<
            'a,
            Result<super::DeferredCall<Self::AttemptRerun>, super::TransactionCallError>,
        >;

        fn outbox_rerun<'a, C: super::CallerConnection>(
            &'a self,
            route: &'a mut crate::calls_caller::Route<'_, C>,
            app_database: &'a str,
            reason: &'a str,
        ) -> BoxedCall<
            'a,
            Result<super::DeferredCall<Self::AttemptRerun>, super::TransactionCallError>,
        >;

        fn outbox_rerun_keyed<'a, C: super::CallerConnection>(
            &'a self,
            route: &'a mut crate::calls_caller::Route<'_, C>,
            app_database: &'a str,
            key: Once,
            reason: &'a str,
        ) -> BoxedCall<
            'a,
            Result<super::DeferredCall<Self::AttemptRerun>, super::TransactionCallError>,
        >;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Refusal enums of the calls
// ---------------------------------------------------------------------------------------------------------------------

/// The refusals of a read or a wait of one run by its ref.
#[derive(Debug, Clone)]
pub enum ReadRefusal {
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ReadRefusal {
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of a send or a start with no key (`send`, `start`). `S` is the success value.
#[derive(Debug, Clone)]
pub enum SendError<S> {
    RunLimitFull(RunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(SendError<S> { RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError });

/// The refusals of a send or a start with an idempotency key (`send_keyed`, `start_keyed`).
#[derive(Debug, Clone)]
pub enum KeyedSendError<S> {
    KeyConflict(KeyConflict),
    RunLimitFull(RunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(KeyedSendError<S> { KeyConflict, RunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError });

/// The refusals of `send_batch` and `start_batch`: every item is stored, or none is.
#[derive(Debug, Clone)]
pub enum BatchError<S> {
    BatchItemRefused(BatchItemRefused),
    BatchItemRunLimitFull(BatchItemRunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(BatchError<S> { BatchItemRefused, BatchItemRunLimitFull, OutcomeUnknown, InvalidCall, DeployError, TransientError });

/// What `repeat` can meet when it applies a lost request now.
#[derive(Debug, Clone)]
pub enum RepeatRefusal {
    KeyConflict(KeyConflict),
    KeyRunEnding(KeyRunEnding),
    KeyRunEndedInsideWindow(KeyRunEndedInsideWindow),
    KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever),
    RunLimitFull(RunLimitFull),
    BatchItemRefused(BatchItemRefused),
    BatchItemRunLimitFull(BatchItemRunLimitFull),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    SignalRefusedWorkflowRunEnded(SignalRefusedWorkflowRunEnded),
    RunAlreadyEnded(RunAlreadyEnded),
    CommandOnOwnRun(CommandOnOwnRun),
    CancelRefusedTaskRunning(CancelRefusedTaskRunning),
    TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun),
    CommandNotAllowedInState(CommandNotAllowedInState),
    NotQuarantined(NotQuarantined),
    QuarantineNotCurrent(QuarantineNotCurrent),
    GraphRunRefusesEndRequest(GraphRunRefusesEndRequest),
    VersionMoveOfGraphRun(VersionMoveOfGraphRun),
    VersionMoveChangesRunLimit(VersionMoveChangesRunLimit),
    VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal),
    ScheduleNameTaken(ScheduleNameTaken),
    ScheduleOwnedByCode(ScheduleOwnedByCode),
    ScheduleWasRemoved(ScheduleWasRemoved),
    FireTimeTakenByAnotherRun(FireTimeTakenByAnotherRun),
    IdRangeClosed(IdRangeClosed),
    WorkerNotFound(WorkerNotFound),
    WorkerAlreadyDeclaredDead(WorkerAlreadyDeclaredDead),
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RerunSourceIsChild(RerunSourceIsChild),
    Refused(ReadRefusal),
}

refusal_enum!(RepeatRefusal {
    KeyConflict,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    RunLimitFull,
    BatchItemRefused,
    BatchItemRunLimitFull,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
    SignalRefusedWorkflowRunEnded,
    RunAlreadyEnded,
    CommandOnOwnRun,
    CancelRefusedTaskRunning,
    TaskRunIsStepOfWorkflowRun,
    CommandNotAllowedInState,
    NotQuarantined,
    QuarantineNotCurrent,
    GraphRunRefusesEndRequest,
    VersionMoveOfGraphRun,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    ScheduleNameTaken,
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    FireTimeTakenByAnotherRun,
    IdRangeClosed,
    WorkerNotFound,
    WorkerAlreadyDeclaredDead,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    Refused
});

/// The refusals of `repeat`. `Refused` holds a refusal that applying the request now met.
#[derive(Debug, Clone)]
pub enum RepeatError<S> {
    Refused(RepeatRefusal),
    RepeatRefusedFirstCallNotCommitted(RepeatRefusedFirstCallNotCommitted),
    OutcomeUnknowable(OutcomeUnknowable),
    OutcomeUnknown(OutcomeUnknown<S>),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(RepeatError<S> { Refused, RepeatRefusedFirstCallNotCommitted, OutcomeUnknowable, OutcomeUnknown, DeployError, TransientError });

/// The refusals of a signal (`S`: the `SignalSent`).
#[derive(Debug, Clone)]
pub enum SignalError<S> {
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    SignalRefusedWorkflowRunEnded(SignalRefusedWorkflowRunEnded),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    OutcomeUnknown(OutcomeUnknown<S>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(SignalError<S> {
    RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition,
    SignalRefusedWorkflowRunEnding, SignalRefusedWorkflowRunEnded, SignalBufferFull, SignalDedupKeyConflict,
    OutcomeUnknown, InvalidCall, DeployError, TransientError
});

/// The refusals of `signal_or_start` on `Client` and `NoWaitApp`.
#[derive(Debug, Clone)]
pub enum SignalOrStartError<S> {
    KeyConflict(KeyConflict),
    KeyRunEnding(KeyRunEnding),
    KeyRunEndedInsideWindow(KeyRunEndedInsideWindow),
    KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever),
    RunLimitFull(RunLimitFull),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    OutcomeUnknown(OutcomeUnknown<S>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(SignalOrStartError<S> {
    KeyConflict, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, SignalBufferFull,
    SignalDedupKeyConflict,
    OutcomeUnknown, InvalidCall, DeployError, TransientError
});

/// The refusals of an unkeyed rerun of a task run.
#[derive(Debug, Clone)]
pub enum TaskRerunError<S> {
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RunLimitFull(RunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    Refused(ReadRefusal),
}

refusal_enum!(TaskRerunError<S> { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunLimitFull, OutcomeUnknown, Refused });

/// The refusals of a keyed rerun of a task run (`rerun_keyed`).
#[derive(Debug, Clone)]
pub enum KeyedTaskRerunError<S> {
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    KeyConflict(KeyConflict),
    RunLimitFull(RunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    Refused(ReadRefusal),
}

refusal_enum!(KeyedTaskRerunError<S> { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, KeyConflict, RunLimitFull, OutcomeUnknown, Refused });

/// The refusals of an unkeyed rerun of a workflow run.
#[derive(Debug, Clone)]
pub enum WorkflowRerunError<S> {
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RerunSourceIsChild(RerunSourceIsChild),
    RunLimitFull(RunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    Refused(ReadRefusal),
}

refusal_enum!(WorkflowRerunError<S> { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunLimitFull, OutcomeUnknown, Refused });

/// The refusals of a keyed rerun of a workflow run (`rerun_keyed`).
#[derive(Debug, Clone)]
pub enum KeyedWorkflowRerunError<S> {
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RerunSourceIsChild(RerunSourceIsChild),
    KeyConflict(KeyConflict),
    RunLimitFull(RunLimitFull),
    OutcomeUnknown(OutcomeUnknown<S>),
    Refused(ReadRefusal),
}

refusal_enum!(KeyedWorkflowRerunError<S> { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, KeyConflict, RunLimitFull, OutcomeUnknown, Refused });

/// Apply-time domain and validation refusals for a deferred call read through `call_answer`.
#[derive(Debug, Clone)]
pub enum CallApplyRefusal {
    KeyConflict(KeyConflict),
    RunLimitFull(RunLimitFull),
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    SignalRefusedWorkflowRunEnded(SignalRefusedWorkflowRunEnded),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    KeyRunEnding(KeyRunEnding),
    KeyRunEndedInsideWindow(KeyRunEndedInsideWindow),
    KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever),
    BatchItemRefused(BatchItemRefused),
    BatchItemRunLimitFull(BatchItemRunLimitFull),
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RerunSourceIsChild(RerunSourceIsChild),
    IdRangeClosed(IdRangeClosed),
    InvalidCall(InvalidCall),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    ValueErased(ValueErased),
}

refusal_enum!(CallApplyRefusal {
    KeyConflict,
    RunLimitFull,
    RunNotFound,
    RunDroppedByRetention,
    RunOfAnotherDefinition,
    SignalRefusedWorkflowRunEnding,
    SignalRefusedWorkflowRunEnded,
    SignalBufferFull,
    SignalDedupKeyConflict,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    BatchItemRefused,
    BatchItemRunLimitFull,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    IdRangeClosed,
    InvalidCall,
    RunNotFoundMayStillCommit,
    ValueErased
});

/// The refusals of `call_answer`. The states of the call are answers ([`CallAnswer`]).
#[derive(Debug, Clone)]
pub enum CallAnswerError {
    Refused(CallApplyRefusal),
    ApplyRefused(ApplyRefused),
    OutcomeUnknowable(OutcomeUnknowable),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(CallAnswerError {
    Refused,
    ApplyRefused,
    OutcomeUnknowable,
    DeployError,
    TransientError
});

/// The refusals of a read of a stored value (an input, a published value).
#[derive(Debug, Clone)]
pub enum ValueReadError<R = ReadRefusal> {
    ValueErased(ValueErased),
    Refused(R),
}

refusal_enum!(ValueReadError<R: Refusal> { ValueErased, Refused });

/// The refusals of `steps` (listing all steps of a workflow run).
#[derive(Debug, Clone)]
pub enum StepsReadError {
    GraphNotBuiltYet(GraphNotBuiltYet),
    Refused(ReadRefusal),
}

refusal_enum!(StepsReadError {
    GraphNotBuiltYet,
    Refused
});

/// The refusals of `step` (`R = ValueReadError`: a step value can be erased) and of `step_end_hooks`
/// (`R = ReadRefusal`: it reads no value).
#[derive(Debug, Clone)]
pub enum StepReadError<R = ValueReadError> {
    StepNotInGraph(StepNotInGraph),
    StepNotRecordedYet(StepNotRecordedYet),
    GraphNotBuiltYet(GraphNotBuiltYet),
    Refused(R),
}

refusal_enum!(StepReadError<R: Refusal> { StepNotInGraph, StepNotRecordedYet, GraphNotBuiltYet, Refused });

/// The refusals of `wait_reply`.
#[derive(Debug, Clone)]
pub enum ReplyWaitRefusal {
    RunDroppedByRetention(RunDroppedByRetention),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ReplyWaitRefusal {
    RunDroppedByRetention,
    InvalidCall,
    DeployError,
    TransientError
});

/// The command refusals of a task run cancel.
#[derive(Debug, Clone)]
pub enum TaskCancelRefusal {
    CancelRefusedTaskRunning(CancelRefusedTaskRunning),
    TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun),
}

refusal_enum!(TaskCancelRefusal {
    CancelRefusedTaskRunning,
    TaskRunIsStepOfWorkflowRun
});

/// The command refusals of `unblock`.
#[derive(Debug, Clone)]
pub enum UnblockRefusal {
    CommandNotAllowedInState(CommandNotAllowedInState),
    NotQuarantined(NotQuarantined),
    QuarantineNotCurrent(QuarantineNotCurrent),
}

refusal_enum!(UnblockRefusal {
    CommandNotAllowedInState,
    NotQuarantined,
    QuarantineNotCurrent
});

/// The command refusals of `request_end`.
#[derive(Debug, Clone)]
pub enum RequestEndRefusal {
    CommandNotAllowedInState(CommandNotAllowedInState),
    GraphRunRefusesEndRequest(GraphRunRefusesEndRequest),
}

refusal_enum!(RequestEndRefusal {
    CommandNotAllowedInState,
    GraphRunRefusesEndRequest
});

/// The command refusals of `move_to_version`.
#[derive(Debug, Clone)]
pub enum VersionMoveRefusal {
    CommandNotAllowedInState(CommandNotAllowedInState),
    VersionMoveOfGraphRun(VersionMoveOfGraphRun),
    VersionMoveChangesRunLimit(VersionMoveChangesRunLimit),
    VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal),
}

refusal_enum!(VersionMoveRefusal {
    CommandNotAllowedInState,
    VersionMoveOfGraphRun,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal
});

/// The refusals of a run command of the client: the run ended, the command's own refusal `R`, a lost reply, or a read refusal.
#[derive(Debug, Clone)]
pub enum CommandError<A, R> {
    RunAlreadyEnded(RunAlreadyEnded),
    Command(R),
    OutcomeUnknown(OutcomeUnknown<A>),
    Refused(ReadRefusal),
}

refusal_enum!(CommandError<A, R: Refusal> { RunAlreadyEnded, Command, OutcomeUnknown, Refused });

/// The refusals of a run command of a task body's no-wait app (also `CommandOnOwnRun`).
#[derive(Debug, Clone)]
pub enum NoWaitCommandError<A, R> {
    RunAlreadyEnded(RunAlreadyEnded),
    Command(R),
    CommandOnOwnRun(CommandOnOwnRun),
    OutcomeUnknown(OutcomeUnknown<A>),
    Refused(ReadRefusal),
}

refusal_enum!(NoWaitCommandError<A, R: Refusal> { RunAlreadyEnded, Command, CommandOnOwnRun, OutcomeUnknown, Refused });

/// The refusals of a recorded run command of a durable function (recorded, so no lost reply).
#[derive(Debug, Clone)]
pub enum RecordedCommandError<R> {
    RunAlreadyEnded(RunAlreadyEnded),
    Command(R),
    CommandOnOwnRun(CommandOnOwnRun),
    Refused(RecordedReadRefusal),
}

refusal_enum!(RecordedCommandError<R: Refusal> { RunAlreadyEnded, Command, CommandOnOwnRun, Refused });

/// The refusals of a call in a caller's transaction.
/// `TransientError` (retry `Later`): the lazy connect, or a short read on the client's own pool, failed before the
/// caller's statements ran. The caller's own transaction is untouched; the same call can run again in it. The same
/// holds for the three other caller transaction unions below.
#[derive(Debug, Clone)]
pub enum TransactionCallError {
    CallerTransactionFailed(CallerTransactionFailed),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(TransactionCallError {
    CallerTransactionFailed,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of a task run rerun in a caller's transaction.
#[derive(Debug, Clone)]
pub enum TaskTransactionRerunError {
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    CallerTransactionFailed(CallerTransactionFailed),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(TaskTransactionRerunError {
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    CallerTransactionFailed,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of a workflow run rerun in a caller's transaction.
#[derive(Debug, Clone)]
pub enum WorkflowTransactionRerunError {
    RerunRefusedSourceCompleted(RerunRefusedSourceCompleted),
    RerunRefusedSourceNotEnded(RerunRefusedSourceNotEnded),
    RerunSourceIsChild(RerunSourceIsChild),
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    CallerTransactionFailed(CallerTransactionFailed),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(WorkflowTransactionRerunError {
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    CallerTransactionFailed,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of a batch in a caller's transaction (run-limit checks happen at arrival/apply, never inline).
#[derive(Debug, Clone)]
pub enum TransactionBatchError {
    BatchItemRefused(BatchItemRefused),
    CallerTransactionFailed(CallerTransactionFailed),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(TransactionBatchError {
    BatchItemRefused,
    CallerTransactionFailed,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of `schedules().create`.
#[derive(Debug, Clone)]
pub enum ScheduleCreateError {
    ScheduleNameTaken(ScheduleNameTaken),
    OutcomeUnknown(OutcomeUnknown<ScheduleCreated>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ScheduleCreateError {
    ScheduleNameTaken,
    OutcomeUnknown,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of `schedules().change` and `remove`.
#[derive(Debug, Clone)]
pub enum ScheduleChangeError {
    ScheduleOwnedByCode(ScheduleOwnedByCode),
    ScheduleWasRemoved(ScheduleWasRemoved),
    OutcomeUnknown(OutcomeUnknown<CommandApplied>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ScheduleChangeError {
    ScheduleOwnedByCode,
    ScheduleWasRemoved,
    OutcomeUnknown,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of `schedules().pause` and `resume`.
#[derive(Debug, Clone)]
pub enum SchedulePauseError {
    ScheduleWasRemoved(ScheduleWasRemoved),
    OutcomeUnknown(OutcomeUnknown<CommandApplied>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(SchedulePauseError {
    ScheduleWasRemoved,
    OutcomeUnknown,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of `schedules().fire`.
#[derive(Debug, Clone)]
pub enum ScheduleFireError {
    FireTimeTakenByAnotherRun(FireTimeTakenByAnotherRun),
    RunLimitFull(RunLimitFull),
    IdRangeClosed(IdRangeClosed),
    ScheduleWasRemoved(ScheduleWasRemoved),
    OutcomeUnknown(OutcomeUnknown<FiredRun>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ScheduleFireError {
    FireTimeTakenByAnotherRun,
    RunLimitFull,
    IdRangeClosed,
    ScheduleWasRemoved,
    OutcomeUnknown,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of `schedules().state` and `fires`.
#[derive(Debug, Clone)]
pub enum ScheduleReadError {
    ScheduleWasRemoved(ScheduleWasRemoved),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ScheduleReadError {
    ScheduleWasRemoved,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of a command whose only refusals are a lost reply and the three kinds (queue pause and resume, `set_max_open`).
#[derive(Debug, Clone)]
pub enum OperatorCommandError<S> {
    OutcomeUnknown(OutcomeUnknown<S>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(OperatorCommandError<S> { OutcomeUnknown, InvalidCall, DeployError, TransientError });

/// The refusals of a feed reader registration (a lost reply is repaired by the same call).
#[derive(Debug, Clone)]
pub enum FeedError {
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(FeedError {
    OutcomeUnknownCallAgain,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of a feed read.
#[derive(Debug, Clone)]
pub enum FeedReadError {
    FeedGap(FeedGap),
    FeedReaderNotRegistered(FeedReaderNotRegistered),
    FeedPositionAheadOfReader(FeedPositionAheadOfReader),
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(FeedReadError {
    FeedGap,
    FeedReaderNotRegistered,
    FeedPositionAheadOfReader,
    OutcomeUnknownCallAgain,
    InvalidCall,
    DeployError,
    TransientError
});

/// The refusals of `ops().drain_worker`.
#[derive(Debug, Clone)]
pub enum DrainError {
    WorkerNotFound(WorkerNotFound),
    WorkerAlreadyDeclaredDead(WorkerAlreadyDeclaredDead),
    OutcomeUnknown(OutcomeUnknown<CommandApplied>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(DrainError {
    WorkerNotFound,
    WorkerAlreadyDeclaredDead,
    OutcomeUnknown,
    InvalidCall,
    DeployError,
    TransientError
});

/// A refusal of one of the three infrastructure kinds only.
#[derive(Debug, Clone)]
pub enum InfrastructureRefusal {
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(InfrastructureRefusal {
    InvalidCall,
    DeployError,
    TransientError
});

/// A refusal of the deployment or the database (calls with no validated input).
#[derive(Debug, Clone)]
pub enum ServiceRefusal {
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ServiceRefusal {
    DeployError,
    TransientError
});

/// How a wait of a task run did not give its value: a run end, the bound, an erased value, or a refusal.
#[derive(Debug, Clone)]
pub enum TaskWaitError<E> {
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    WaitTimedOut(WaitTimedOut<TaskRunStateCode>),
    ValueErased(ValueErased),
    Refused(ReadRefusal),
}

impl<E: std::fmt::Debug> std::fmt::Display for TaskWaitError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskWaitError::Failed(error) => write!(f, "task failed: {error:?}"),
            TaskWaitError::SystemFailure(failure) => {
                write!(
                    f,
                    "task system failure ({:?}): {}",
                    failure.code, failure.detail
                )
            }
            TaskWaitError::Cancelled(cancelled) => {
                write!(f, "task cancelled ({:?})", cancelled.cause)
            }
            TaskWaitError::DeadlinePassed(passed) => {
                write!(
                    f,
                    "task deadline passed ({:?}) at {}",
                    passed.cause, passed.ended_at
                )
            }
            TaskWaitError::WaitTimedOut(timed_out) => {
                write!(f, "wait timed out in state {:?}", timed_out.state)
            }
            TaskWaitError::ValueErased(erased) => write!(f, "{erased}"),
            TaskWaitError::Refused(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl<E: std::fmt::Debug> std::error::Error for TaskWaitError<E> {}

/// How a wait of a workflow run did not give its value.
#[derive(Debug, Clone)]
pub enum WorkflowWaitError<E> {
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    EndJoinNotMet(EndJoinNotMet),
    WaitTimedOut(WaitTimedOut<WorkflowRunStateCode>),
    ValueErased(ValueErased),
    Refused(ReadRefusal),
}

impl<E: std::fmt::Debug> std::fmt::Display for WorkflowWaitError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorkflowWaitError::Failed(error) => write!(f, "workflow failed: {error:?}"),
            WorkflowWaitError::SystemFailure(failure) => {
                write!(
                    f,
                    "workflow system failure ({:?}): {}",
                    failure.code, failure.detail
                )
            }
            WorkflowWaitError::Cancelled(cancelled) => {
                write!(f, "workflow cancelled ({:?})", cancelled.cause)
            }
            WorkflowWaitError::DeadlinePassed(passed) => {
                write!(
                    f,
                    "workflow deadline passed ({:?}) at {}",
                    passed.cause, passed.ended_at
                )
            }
            WorkflowWaitError::EndJoinNotMet(not_met) => {
                write!(
                    f,
                    "workflow end join not met ({} node(s) not completed)",
                    not_met.total
                )
            }
            WorkflowWaitError::WaitTimedOut(timed_out) => {
                write!(f, "wait timed out in state {:?}", timed_out.state)
            }
            WorkflowWaitError::ValueErased(erased) => write!(f, "{erased}"),
            WorkflowWaitError::Refused(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl<E: std::fmt::Debug> std::error::Error for WorkflowWaitError<E> {}

/// How `wait_change` (no prior token, no stored value) gave no change.
#[derive(Debug, Clone)]
pub enum StateWaitError<S = RunStateCode> {
    WaitTimedOut(WaitTimedOut<S>),
    Refused(ReadRefusal),
}

impl<S: std::fmt::Debug> std::fmt::Display for StateWaitError<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StateWaitError::WaitTimedOut(timed_out) => {
                write!(f, "state wait timed out in state {:?}", timed_out.state)
            }
            StateWaitError::Refused(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl<S: std::fmt::Debug> std::error::Error for StateWaitError<S> {}

/// How `wait_output` or `wait_published` (no prior token) gave no value.
#[derive(Debug, Clone)]
pub enum OutputWaitError<S = TaskRunStateCode> {
    WaitTimedOut(WaitTimedOut<S>),
    ValueErased(ValueErased),
    Refused(ReadRefusal),
}

impl<S: std::fmt::Debug> std::fmt::Display for OutputWaitError<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OutputWaitError::WaitTimedOut(timed_out) => {
                write!(f, "output wait timed out in state {:?}", timed_out.state)
            }
            OutputWaitError::ValueErased(erased) => write!(f, "{erased}"),
            OutputWaitError::Refused(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl<S: std::fmt::Debug> std::error::Error for OutputWaitError<S> {}

/// How `wait_change_after` or `wait_published_after` gave no change (`R`: `ReadRefusal` for state; `ValueReadError` for published).
#[derive(Debug, Clone)]
pub enum ChangeWaitError<S = RunStateCode, R = ReadRefusal> {
    WaitTimedOut(WaitTimedOut<S>),
    TokenOfAnotherRun(TokenOfAnotherRun),
    Refused(R),
}

impl<S: std::fmt::Debug, R: std::fmt::Display + std::fmt::Debug> std::fmt::Display
    for ChangeWaitError<S, R>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ChangeWaitError::WaitTimedOut(timed_out) => {
                write!(f, "change wait timed out in state {:?}", timed_out.state)
            }
            ChangeWaitError::TokenOfAnotherRun(refusal) => write!(f, "{refusal}"),
            ChangeWaitError::Refused(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl<S: std::fmt::Debug, R: std::fmt::Display + std::fmt::Debug> std::error::Error
    for ChangeWaitError<S, R>
{
}

/// How `wait_reply` gave no reply: none can come, the bound, an erased value, or a refusal.
#[derive(Debug, Clone)]
pub enum ReplyWaitError {
    ReplyNotComing(ReplyNotComing),
    WaitTimedOut(WaitTimedOut<WorkflowRunStateCode>),
    ValueErased(ValueErased),
    Refused(ReplyWaitRefusal),
}

impl std::fmt::Display for ReplyWaitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReplyWaitError::ReplyNotComing(not_coming) => {
                write!(f, "reply not coming ({:?})", not_coming.cause)
            }
            ReplyWaitError::WaitTimedOut(timed_out) => {
                write!(f, "reply wait timed out in state {:?}", timed_out.state)
            }
            ReplyWaitError::ValueErased(erased) => write!(f, "{erased}"),
            ReplyWaitError::Refused(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl std::error::Error for ReplyWaitError {}

// ---------------------------------------------------------------------------------------------------------------------
// Run refs as call targets
// ---------------------------------------------------------------------------------------------------------------------

/// A run ref as the target of a call: what each call answers for its run kind. Implemented by [`TaskRunRef`] and
/// [`WorkflowRunRef`] only.
pub trait RunRef:
    sealed::Sealed
    + sealed::RunRefAttemptOps<
        AttemptState = Self::State,
        AttemptStateCode = Self::StateCode,
        AttemptEnd = Self::End,
        AttemptStepOutcome = Self::StepOutcome,
        AttemptCancelHow = Self::CancelHow,
        AttemptCancelRefusal = Self::CancelRefusal,
        AttemptRerun = Self::Rerun,
        AttemptRerunError = Self::RerunError,
        AttemptKeyedRerunError = Self::KeyedRerunError,
        AttemptTransactionRerun = Self::TransactionRerun,
        AttemptTransactionRerunError = Self::TransactionRerunError,
    >
{
    type Input;
    type Value;
    type Error;
    type State;
    type StateCode: Copy;
    type End;
    type StepOutcome;
    type WaitError;
    /// How a cancel treats running work: [`CancelScope`] for a task run, [`RunningSteps`] for a workflow run.
    type CancelHow;
    type CancelRefusal: Refusal;
    /// The answer of a rerun of this run.
    type Rerun;
    /// The refusals of an unkeyed rerun of this run.
    type RerunError: Refusal;
    /// The refusals of a keyed rerun of this run.
    type KeyedRerunError: Refusal;
    /// The answer of an unkeyed rerun in a caller's transaction on the horsies database (inline for both kinds).
    type TransactionRerun;
    /// The refusals of an unkeyed rerun of this run in a caller's transaction on the horsies database.
    type TransactionRerunError: Refusal;
    /// `Client::wait` for this kind of run.
    #[doc(hidden)]
    fn wait_run<'a>(
        &'a self,
        client: &'a Client,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<Self::Value, Self::WaitError>>;
    /// `Client::state` for this kind of run.
    #[doc(hidden)]
    fn state_of_run<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<Self::State, ReadRefusal>>;
    /// `Client::input` for this kind of run.
    #[doc(hidden)]
    fn input_of_run<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<Self::Input, ValueReadError>>;
    /// `Client::published` for this kind of run.
    #[doc(hidden)]
    fn published_of_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError>>;
    /// The id of the run, of either kind.
    #[doc(hidden)]
    fn run_id(&self) -> RunId;
    /// `Client::cancel` for this kind of run.
    #[doc(hidden)]
    fn cancel_run<'a>(
        &'a self,
        client: &'a Client,
        how: Self::CancelHow,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, CommandError<CommandApplied, Self::CancelRefusal>>>;
}

/// A call of a client that has not run yet.
#[doc(hidden)]
pub type BoxedCall<'a, V> = std::pin::Pin<Box<dyn Future<Output = V> + Send + 'a>>;

impl<In, T, E> sealed::Sealed for TaskRunRef<In, T, E> {}
impl<In, T, E> RunRef for TaskRunRef<In, T, E> {
    type Input = In;
    type Value = T;
    type Error = E;
    type State = TaskRunState;
    type StateCode = TaskRunStateCode;
    type End = Result<T, StepError<E>>;
    type StepOutcome = NodeOutcome<T, E>;
    type WaitError = TaskWaitError<E>;
    type CancelHow = CancelScope;
    type CancelRefusal = TaskCancelRefusal;
    type Rerun = Sent<TaskRunRef<In, T, E>>;
    type RerunError = TaskRerunError<Sent<TaskRunRef<In, T, E>>>;
    type KeyedRerunError = KeyedTaskRerunError<Sent<TaskRunRef<In, T, E>>>;
    type TransactionRerun = Sent<TaskRunRef<In, T, E>>;
    type TransactionRerunError = TaskTransactionRerunError;
    fn wait_run<'a>(
        &'a self,
        client: &'a Client,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<T, TaskWaitError<E>>> {
        Box::pin(crate::calls::wait_task(client, self, max_wait))
    }
    fn state_of_run<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<TaskRunState, ReadRefusal>> {
        Box::pin(crate::calls::state_task(client, self))
    }
    fn input_of_run<'a>(&'a self, client: &'a Client) -> BoxedCall<'a, Result<In, ValueReadError>> {
        Box::pin(crate::calls_reads::input_task(client, self))
    }
    fn published_of_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError>> {
        Box::pin(crate::calls_reads::published_task(client, self, value))
    }
    fn run_id(&self) -> RunId {
        RunId::Task(self.id().clone())
    }
    fn cancel_run<'a>(
        &'a self,
        client: &'a Client,
        how: CancelScope,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, CommandError<CommandApplied, TaskCancelRefusal>>>
    {
        Box::pin(crate::calls_commands::cancel_task(
            client, self, how, reason,
        ))
    }
}

impl<In, T, E> sealed::RunRefAttemptOps for TaskRunRef<In, T, E> {
    type AttemptState = TaskRunState;
    type AttemptStateCode = TaskRunStateCode;
    type AttemptEnd = Result<T, StepError<E>>;
    type AttemptStepOutcome = NodeOutcome<T, E>;
    type AttemptCancelHow = CancelScope;
    type AttemptCancelRefusal = TaskCancelRefusal;
    type AttemptRerun = Sent<TaskRunRef<In, T, E>>;
    type AttemptRerunError = TaskRerunError<Sent<TaskRunRef<In, T, E>>>;
    type AttemptKeyedRerunError = KeyedTaskRerunError<Sent<TaskRunRef<In, T, E>>>;
    type AttemptTransactionRerun = Sent<TaskRunRef<In, T, E>>;
    type AttemptTransactionRerunError = TaskTransactionRerunError;

    fn rerun_run<'a>(
        &'a self,
        client: &'a Client,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<Self::AttemptRerun, Self::AttemptRerunError>> {
        Box::pin(crate::calls::rerun_task(client, self, reason))
    }
    fn rerun_keyed_run<'a>(
        &'a self,
        client: &'a Client,
        key: Once,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<Self::AttemptRerun, Self::AttemptKeyedRerunError>> {
        Box::pin(crate::calls::rerun_task_keyed(client, self, key, reason))
    }
    fn wait_published_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<Seen<V>, OutputWaitError<TaskRunStateCode>>> {
        Box::pin(crate::calls_reads::wait_published_task(
            client, self, value, max_wait,
        ))
    }
    fn wait_published_after_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
        after: &'a ChangeToken,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<Seen<V>, ChangeWaitError<TaskRunStateCode, ValueReadError>>> {
        Box::pin(crate::calls_reads::wait_published_task_after(
            client, self, value, after, max_wait,
        ))
    }
    fn decode_step_outcome(
        &self,
        run_id: &WorkflowRunId,
        step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
    ) -> Result<Option<NodeOutcome<T, E>>, ValueErased> {
        crate::calls_reads::decode_task_step_outcome(self.codec(), run_id, step)
    }

    fn state_in_attempt<'a>(
        &'a self,
        runner: &'a crate::link::CallRunner,
    ) -> BoxedCall<'a, Result<TaskRunState, ReadRefusal>> {
        Box::pin(crate::calls::state_task_on(runner, self))
    }
    fn published_in_attempt<'a, V: Value>(
        &'a self,
        runner: &'a crate::link::CallRunner,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError>> {
        Box::pin(crate::calls_reads::published_task_on(runner, self, value))
    }
    fn cancel_in_attempt<'a>(
        &'a self,
        runner: &'a crate::link::CallRunner,
        how: CancelScope,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, NoWaitCommandError<CommandApplied, TaskCancelRefusal>>>
    {
        Box::pin(crate::calls_commands::cancel_task_on(
            runner, self, how, reason,
        ))
    }
    fn published_in_durable<'a, V: Value>(
        &'a self,
        inner: &'a crate::calls_durable::DurableInner,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError<RecordedReadRefusal>>> {
        Box::pin(crate::calls_durable::published_task(inner, self, value))
    }
    fn state_in_durable<'a>(
        &'a self,
        inner: &'a crate::calls_durable::DurableInner,
    ) -> BoxedCall<'a, Result<TaskRunState, RecordedReadRefusal>> {
        Box::pin(crate::calls_durable::state_task(inner, self))
    }
    fn cancel_in_durable<'a>(
        &'a self,
        inner: &'a crate::calls_durable::DurableInner,
        how: CancelScope,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, RecordedCommandError<TaskCancelRefusal>>> {
        Box::pin(crate::calls_durable::cancel_task(inner, self, how, reason))
    }
    fn change_of_end(
        &self,
    ) -> crate::context::WaitMember<Result<Result<T, StepError<E>>, crate::context::ChangeOfEndError>>
    {
        crate::calls_durable::change_of_task_end(self)
    }
    fn change_of_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> crate::context::WaitMember<
        Result<Seen<V>, ValueReadError<crate::context::ChangeOfStateError>>,
    > {
        let id = self.id().to_core().uuid();
        crate::calls_durable::change_of_published(
            crate::context::WaitMemberKind::ChangeTaskPublished {
                id,
                task_name: self.task_name().to_owned(),
                value_name: value.name(),
                after_count: None,
            },
            id,
            false,
        )
    }
    fn change_of_published_after<V: Value>(
        &self,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> crate::context::WaitMember<
        Result<Seen<V>, ValueReadError<crate::context::ChangeOfAfterError>>,
    > {
        crate::calls_durable::change_of_published_after(
            self.id().to_core().uuid(),
            false,
            self.task_name().to_owned(),
            0,
            value.name(),
            &after,
        )
    }
    fn caller_rerun<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<Sent<TaskRunRef<In, T, E>>, TaskTransactionRerunError>> {
        Box::pin(crate::calls_caller::rerun_task_inline(route, self, reason))
    }
    fn caller_rerun_keyed<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        key: Once,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError>> {
        Box::pin(crate::calls_caller::rerun_task_deferred(
            route,
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            self,
            Some(key),
            reason,
        ))
    }
    fn outbox_rerun<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        app_database: &'a str,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError>> {
        Box::pin(crate::calls_caller::rerun_task_deferred(
            route,
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                app_database.to_owned(),
            ),
            self,
            None,
            reason,
        ))
    }
    fn outbox_rerun_keyed<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        app_database: &'a str,
        key: Once,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError>> {
        Box::pin(crate::calls_caller::rerun_task_deferred(
            route,
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                app_database.to_owned(),
            ),
            self,
            Some(key),
            reason,
        ))
    }
}

impl<In, T, E> sealed::Sealed for WorkflowRunRef<In, T, E> {}
impl<In, T, E> RunRef for WorkflowRunRef<In, T, E> {
    type Input = In;
    type Value = T;
    type Error = E;
    type State = WorkflowRunState;
    type StateCode = WorkflowRunStateCode;
    type End = RunEnd<T, E>;
    type StepOutcome = StepOutcome<T, E>;
    type WaitError = WorkflowWaitError<E>;
    type CancelHow = RunningSteps;
    type CancelRefusal = CommandNotAllowedInState;
    type Rerun = Started<WorkflowRunRef<In, T, E>>;
    type RerunError = WorkflowRerunError<Started<WorkflowRunRef<In, T, E>>>;
    type KeyedRerunError = KeyedWorkflowRerunError<Started<WorkflowRunRef<In, T, E>>>;
    type TransactionRerun = Started<WorkflowRunRef<In, T, E>>;
    type TransactionRerunError = WorkflowTransactionRerunError;
    fn wait_run<'a>(
        &'a self,
        client: &'a Client,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<T, WorkflowWaitError<E>>> {
        Box::pin(crate::calls_workflow::wait_workflow(client, self, max_wait))
    }
    fn state_of_run<'a>(
        &'a self,
        client: &'a Client,
    ) -> BoxedCall<'a, Result<WorkflowRunState, ReadRefusal>> {
        Box::pin(crate::calls_workflow::state_workflow(client, self))
    }
    fn input_of_run<'a>(&'a self, client: &'a Client) -> BoxedCall<'a, Result<In, ValueReadError>> {
        Box::pin(crate::calls_reads::input_workflow(client, self))
    }
    fn published_of_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError>> {
        Box::pin(crate::calls_reads::published_workflow(client, self, value))
    }
    fn run_id(&self) -> RunId {
        RunId::Workflow(self.id().clone())
    }
    fn cancel_run<'a>(
        &'a self,
        client: &'a Client,
        how: RunningSteps,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>>>
    {
        Box::pin(crate::calls_commands::cancel_workflow(
            client, self, how, reason,
        ))
    }
}

impl<In, T, E> sealed::RunRefAttemptOps for WorkflowRunRef<In, T, E> {
    type AttemptState = WorkflowRunState;
    type AttemptStateCode = WorkflowRunStateCode;
    type AttemptEnd = RunEnd<T, E>;
    type AttemptStepOutcome = StepOutcome<T, E>;
    type AttemptCancelHow = RunningSteps;
    type AttemptCancelRefusal = CommandNotAllowedInState;
    type AttemptRerun = Started<WorkflowRunRef<In, T, E>>;
    type AttemptRerunError = WorkflowRerunError<Started<WorkflowRunRef<In, T, E>>>;
    type AttemptKeyedRerunError = KeyedWorkflowRerunError<Started<WorkflowRunRef<In, T, E>>>;
    type AttemptTransactionRerun = Started<WorkflowRunRef<In, T, E>>;
    type AttemptTransactionRerunError = WorkflowTransactionRerunError;

    fn rerun_run<'a>(
        &'a self,
        client: &'a Client,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<Self::AttemptRerun, Self::AttemptRerunError>> {
        Box::pin(crate::calls_workflow::rerun_workflow(client, self, reason))
    }
    fn rerun_keyed_run<'a>(
        &'a self,
        client: &'a Client,
        key: Once,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<Self::AttemptRerun, Self::AttemptKeyedRerunError>> {
        Box::pin(crate::calls_workflow::rerun_workflow_keyed(
            client, self, key, reason,
        ))
    }
    fn wait_published_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<Seen<V>, OutputWaitError<WorkflowRunStateCode>>> {
        Box::pin(crate::calls_reads::wait_published_workflow(
            client, self, value, max_wait,
        ))
    }
    fn wait_published_after_run<'a, V: Value>(
        &'a self,
        client: &'a Client,
        value: PublishedValue<V>,
        after: &'a ChangeToken,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<Seen<V>, ChangeWaitError<WorkflowRunStateCode, ValueReadError>>> {
        Box::pin(crate::calls_reads::wait_published_workflow_after(
            client, self, value, after, max_wait,
        ))
    }
    fn decode_step_outcome(
        &self,
        run_id: &WorkflowRunId,
        step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
    ) -> Result<Option<StepOutcome<T, E>>, ValueErased> {
        crate::calls_reads::decode_workflow_step_outcome(self.codec(), run_id, step)
    }

    fn state_in_attempt<'a>(
        &'a self,
        runner: &'a crate::link::CallRunner,
    ) -> BoxedCall<'a, Result<WorkflowRunState, ReadRefusal>> {
        Box::pin(crate::calls_workflow::state_workflow_on(runner, self))
    }
    fn published_in_attempt<'a, V: Value>(
        &'a self,
        runner: &'a crate::link::CallRunner,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError>> {
        Box::pin(crate::calls_reads::published_workflow_on(
            runner, self, value,
        ))
    }
    fn cancel_in_attempt<'a>(
        &'a self,
        runner: &'a crate::link::CallRunner,
        how: RunningSteps,
        reason: &'a str,
    ) -> BoxedCall<
        'a,
        Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>>,
    > {
        Box::pin(crate::calls_commands::cancel_workflow_on(
            runner, self, how, reason,
        ))
    }
    fn published_in_durable<'a, V: Value>(
        &'a self,
        inner: &'a crate::calls_durable::DurableInner,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<Option<V>, ValueReadError<RecordedReadRefusal>>> {
        Box::pin(crate::calls_durable::published_workflow(inner, self, value))
    }
    fn state_in_durable<'a>(
        &'a self,
        inner: &'a crate::calls_durable::DurableInner,
    ) -> BoxedCall<'a, Result<WorkflowRunState, RecordedReadRefusal>> {
        Box::pin(crate::calls_durable::state_workflow(inner, self))
    }
    fn cancel_in_durable<'a>(
        &'a self,
        inner: &'a crate::calls_durable::DurableInner,
        how: RunningSteps,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>>> {
        Box::pin(crate::calls_durable::cancel_workflow(
            inner, self, how, reason,
        ))
    }
    fn change_of_end(
        &self,
    ) -> crate::context::WaitMember<Result<RunEnd<T, E>, crate::context::ChangeOfEndError>> {
        crate::calls_durable::change_of_workflow_end(self)
    }
    fn change_of_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> crate::context::WaitMember<
        Result<Seen<V>, ValueReadError<crate::context::ChangeOfStateError>>,
    > {
        let id = self.id().to_core().uuid();
        crate::calls_durable::change_of_published(
            crate::context::WaitMemberKind::ChangeWorkflowPublished {
                id,
                workflow_name: self.workflow_name().to_owned(),
                workflow_version: self.workflow_version(),
                value_name: value.name(),
                after_count: None,
            },
            id,
            true,
        )
    }
    fn change_of_published_after<V: Value>(
        &self,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> crate::context::WaitMember<
        Result<Seen<V>, ValueReadError<crate::context::ChangeOfAfterError>>,
    > {
        crate::calls_durable::change_of_published_after(
            self.id().to_core().uuid(),
            true,
            self.workflow_name().to_owned(),
            self.workflow_version(),
            value.name(),
            &after,
        )
    }
    fn caller_rerun<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<Started<WorkflowRunRef<In, T, E>>, WorkflowTransactionRerunError>>
    {
        Box::pin(crate::calls_caller::rerun_workflow_inline(
            route, self, reason,
        ))
    }
    fn caller_rerun_keyed<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        key: Once,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError>>
    {
        Box::pin(crate::calls_caller::rerun_workflow_deferred(
            route,
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            self,
            Some(key),
            reason,
        ))
    }
    fn outbox_rerun<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        app_database: &'a str,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError>>
    {
        Box::pin(crate::calls_caller::rerun_workflow_deferred(
            route,
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                app_database.to_owned(),
            ),
            self,
            None,
            reason,
        ))
    }
    fn outbox_rerun_keyed<'a, C: CallerConnection>(
        &'a self,
        route: &'a mut crate::calls_caller::Route<'_, C>,
        app_database: &'a str,
        key: Once,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError>>
    {
        Box::pin(crate::calls_caller::rerun_workflow_deferred(
            route,
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                app_database.to_owned(),
            ),
            self,
            Some(key),
            reason,
        ))
    }
}

/// The page that a list call asks for: the first page, or the page after a cursor. `size`: 1 to 1,000.
#[derive(Debug, Clone)]
pub struct PageRequest {
    pub(crate) size: u32,
    pub(crate) after: Option<PageCursor>,
}

impl PageRequest {
    pub fn first(size: u32) -> PageRequest {
        PageRequest { size, after: None }
    }
    pub fn after(cursor: PageCursor, size: u32) -> PageRequest {
        PageRequest {
            size,
            after: Some(cursor),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Configuration. `Client::create` checks every value; a bad value is a config problem, not a panic.
// ---------------------------------------------------------------------------------------------------------------------

/// The horsies database; horsies never logs `url`. Defaults: `pool_size` 5; `acquire_timeout` 30 s; `recycle_after`
/// 30 minutes; `tcp_user_timeout` 30 s; no transaction pooler.
#[derive(Debug, Clone)]
#[must_use]
pub struct Database {
    pub(crate) url: String,
    pub(crate) pool_size: Option<u32>,
    pub(crate) acquire_timeout: Option<Duration>,
    pub(crate) recycle_after: Option<Duration>,
    pub(crate) tcp_user_timeout: Option<Duration>,
    pub(crate) pooler_session_url: Option<String>,
}

impl Database {
    pub fn new(url: impl Into<String>) -> Database {
        Database {
            url: url.into(),
            pool_size: None,
            acquire_timeout: None,
            recycle_after: None,
            tcp_user_timeout: None,
            pooler_session_url: None,
        }
    }
    pub fn pool_size(mut self, size: u32) -> Database {
        self.pool_size = Some(size);
        self
    }
    pub fn acquire_timeout(mut self, timeout: Duration) -> Database {
        self.acquire_timeout = Some(timeout);
        self
    }
    pub fn recycle_after(mut self, age: Duration) -> Database {
        self.recycle_after = Some(age);
        self
    }
    pub fn tcp_user_timeout(mut self, timeout: Duration) -> Database {
        self.tcp_user_timeout = Some(timeout);
        self
    }
    /// A transaction pooler sits in front of the database; `url` is the pooler, and this is a session-mode URL for the
    /// statements that need a session (advisory locks, notices).
    pub fn pooler_session_url(mut self, url: impl Into<String>) -> Database {
        self.pooler_session_url = Some(url.into());
        self
    }
}

/// A separate app database for caller transactions (`transaction_in`); every call there is deferred in its outbox.
/// horsies uses `url` to relay outbox rows and run live checks (never logged). The name is `[a-z][a-z0-9_]{0,62}`; an
/// app declares at most 64 app databases.
#[derive(Debug, Clone)]
#[must_use]
pub struct AppDatabase {
    pub(crate) name: String,
    pub(crate) url: String,
    pub(crate) relay_wake: RelayWake,
    pub(crate) schema: Option<String>,
}

impl AppDatabase {
    /// `relay_wake` is required. The outbox table lives in schema `public` unless [`AppDatabase::schema`] says otherwise.
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        relay_wake: RelayWake,
    ) -> AppDatabase {
        AppDatabase {
            name: name.into(),
            url: url.into(),
            relay_wake,
            schema: None,
        }
    }
    /// The schema of the app database that holds the outbox table (1 to 63 bytes, the PostgreSQL name limit).
    pub fn schema(mut self, schema: impl Into<String>) -> AppDatabase {
        self.schema = Some(schema.into());
        self
    }
}

/// How a worker learns that an app database's outbox has new rows. Required; there is no fallback.
#[derive(Debug, Clone)]
pub enum RelayWake {
    /// LISTEN through the app database URL; a worker refuses to start when the URL goes through a transaction pooler,
    /// where LISTEN does not work.
    ListenOnDatabaseUrl,
    /// LISTEN through a session-mode URL of the same database (never logged).
    ListenOnSessionUrl(String),
    /// No LISTEN; read the outbox at this interval (at least 100 ms, which keeps a busy poll off the app database).
    Poll(Duration),
}

/// Settings of the whole cluster; each worker registers them. Defaults: `stored_value_limit_bytes` 8,388,608;
/// `repeat_records` 1 day; `worker_snapshots` 7 days; `incident_records` 30 days; `batches_at_once` 4 (sizes the
/// lock-table live check); `lock_entries_for_other_apps` 1,000; `cluster_cap` `Cap::Unlimited`. Bounds:
/// `stored_value_limit_bytes` 1 KiB to 256 MiB; `repeat_records`, `worker_snapshots` and `incident_records` are whole
/// days, 1 to 1,825 (`horsies check` refuses a part of a day); `batches_at_once` 0 to 10,000.
#[derive(Debug, Clone)]
#[must_use]
pub struct Cluster {
    pub(crate) stored_value_limit_bytes: u64,
    pub(crate) repeat_records: Duration,
    pub(crate) worker_snapshots: Duration,
    pub(crate) incident_records: Duration,
    pub(crate) batches_at_once: u32,
    pub(crate) lock_entries_for_other_apps: u32,
    pub(crate) cluster_cap: Cap,
}

impl Cluster {
    pub fn new() -> Cluster {
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        Cluster {
            stored_value_limit_bytes: 8_388_608,
            repeat_records: DAY,
            worker_snapshots: 7 * DAY,
            incident_records: 30 * DAY,
            batches_at_once: 4,
            lock_entries_for_other_apps: 1_000,
            cluster_cap: Cap::Unlimited,
        }
    }
    pub fn stored_value_limit_bytes(mut self, bytes: u64) -> Cluster {
        self.stored_value_limit_bytes = bytes;
        self
    }
    pub fn repeat_records(mut self, keep: Duration) -> Cluster {
        self.repeat_records = keep;
        self
    }
    pub fn worker_snapshots(mut self, keep: Duration) -> Cluster {
        self.worker_snapshots = keep;
        self
    }
    pub fn incident_records(mut self, keep: Duration) -> Cluster {
        self.incident_records = keep;
        self
    }
    pub fn batches_at_once(mut self, count: u32) -> Cluster {
        self.batches_at_once = count;
        self
    }
    pub fn lock_entries_for_other_apps(mut self, count: u32) -> Cluster {
        self.lock_entries_for_other_apps = count;
        self
    }
    pub fn cluster_cap(mut self, cap: Cap) -> Cluster {
        self.cluster_cap = cap;
        self
    }
}

impl Default for Cluster {
    fn default() -> Cluster {
        Cluster::new()
    }
}

/// The settings of a worker of an app with workflows. `wake_up_crash_limit` has no built-in value. Defaults:
/// `wake_up_time_limit` 60 s (max wall time of one wake-up); `wake_up_time_slice` 10 s (commit interval);
/// `linger` 2 s (wait for fast step completions before yielding seat). Bounds: `wake_up_crash_limit` 1 to 1,000 (also in
/// `TestRuntime`); `wake_up_time_limit` 1 s to 1 h; `wake_up_time_slice` 1 s to 10 min; `linger` 0 to 60 s.
#[derive(Debug, Clone)]
#[must_use]
pub struct WorkflowPolicy {
    pub(crate) wake_up_crash_limit: u32,
    pub(crate) wake_up_time_limit: Duration,
    pub(crate) wake_up_time_slice: Duration,
    pub(crate) linger: Duration,
}

impl WorkflowPolicy {
    pub fn new(wake_up_crash_limit: u32) -> WorkflowPolicy {
        WorkflowPolicy {
            wake_up_crash_limit,
            wake_up_time_limit: Duration::from_secs(60),
            wake_up_time_slice: Duration::from_secs(10),
            linger: Duration::from_secs(2),
        }
    }
    pub fn wake_up_time_limit(mut self, limit: Duration) -> WorkflowPolicy {
        self.wake_up_time_limit = limit;
        self
    }
    pub fn wake_up_time_slice(mut self, slice: Duration) -> WorkflowPolicy {
        self.wake_up_time_slice = slice;
        self
    }
    pub fn linger(mut self, linger: Duration) -> WorkflowPolicy {
        self.linger = linger;
        self
    }
}

/// The required capacity and drain bound of a worker's shared child processes (no built-in defaults).
///
/// If a shared child process dies without a known culprit, each attempt that was running in it runs alone in an
/// isolated child process to identify the culprit.
#[derive(Debug, Clone, Copy)]
pub struct SharedProcessSpec {
    pub count: u32,
    pub seats_per_process: u32,
    pub max_drain_time: Duration,
}

/// The shared child processes of a worker with async seats (`async fn` bodies). Defaults:
/// `database_step_connections` 0; no recycle.
#[derive(Debug, Clone)]
#[must_use]
pub struct SharedAsyncProcesses {
    pub(crate) spec: SharedProcessSpec,
    pub(crate) database_step_connections: u32,
    pub(crate) recycle_after_count: Option<u32>,
    pub(crate) recycle_above_memory_bytes: Option<u64>,
}

impl SharedAsyncProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedAsyncProcesses {
        SharedAsyncProcesses {
            spec,
            database_step_connections: 0,
            recycle_after_count: None,
            recycle_above_memory_bytes: None,
        }
    }
    pub fn database_step_connections(mut self, per_process: u32) -> SharedAsyncProcesses {
        self.database_step_connections = per_process;
        self
    }
    pub fn recycle_after_count(mut self, attempts: u32) -> SharedAsyncProcesses {
        self.recycle_after_count = Some(attempts);
        self
    }
    pub fn recycle_above_memory_bytes(mut self, bytes: u64) -> SharedAsyncProcesses {
        self.recycle_above_memory_bytes = Some(bytes);
        self
    }
}

/// The shared child processes of a worker with thread seats (blocking `fn` bodies). Defaults:
/// `database_step_connections` 0; no recycle.
#[derive(Debug, Clone)]
#[must_use]
pub struct SharedThreadProcesses {
    pub(crate) spec: SharedProcessSpec,
    pub(crate) database_step_connections: u32,
    pub(crate) recycle_after_count: Option<u32>,
    pub(crate) recycle_above_memory_bytes: Option<u64>,
}

impl SharedThreadProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedThreadProcesses {
        SharedThreadProcesses {
            spec,
            database_step_connections: 0,
            recycle_after_count: None,
            recycle_above_memory_bytes: None,
        }
    }
    pub fn database_step_connections(mut self, per_process: u32) -> SharedThreadProcesses {
        self.database_step_connections = per_process;
        self
    }
    pub fn recycle_after_count(mut self, attempts: u32) -> SharedThreadProcesses {
        self.recycle_after_count = Some(attempts);
        self
    }
    pub fn recycle_above_memory_bytes(mut self, bytes: u64) -> SharedThreadProcesses {
        self.recycle_above_memory_bytes = Some(bytes);
        self
    }
}

/// The isolated child processes of a worker: one child process per attempt or wake-up (`count`: 1 to 1,024). Default: no recycle.
#[derive(Debug, Clone)]
#[must_use]
pub struct IsolatedProcesses {
    pub(crate) count: u32,
    pub(crate) recycle_after_count: Option<u32>,
    pub(crate) recycle_above_memory_bytes: Option<u64>,
}

impl IsolatedProcesses {
    pub fn new(count: u32) -> IsolatedProcesses {
        IsolatedProcesses {
            count,
            recycle_after_count: None,
            recycle_above_memory_bytes: None,
        }
    }
    pub fn recycle_after_count(mut self, attempts: u32) -> IsolatedProcesses {
        self.recycle_after_count = Some(attempts);
        self
    }
    pub fn recycle_above_memory_bytes(mut self, bytes: u64) -> IsolatedProcesses {
        self.recycle_above_memory_bytes = Some(bytes);
        self
    }
}

/// A function that runs once in each new child process before any work, within `max_duration` (a panic or timeout
/// prevents the child from taking work).
#[derive(Clone)]
pub struct ChildProcessStart {
    pub(crate) function: std::sync::Arc<dyn Fn() + Send + Sync>,
    pub(crate) max_duration: Duration,
}

impl ChildProcessStart {
    pub fn new(
        function: impl Fn() + Send + Sync + 'static,
        max_duration: Duration,
    ) -> ChildProcessStart {
        ChildProcessStart {
            function: std::sync::Arc::new(function),
            max_duration,
        }
    }
}

impl std::fmt::Debug for ChildProcessStart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildProcessStart")
            .field("max_duration", &self.max_duration)
            .finish()
    }
}

/// A worker profile: what this process runs when `serve` is called. Defaults: [`Cluster`] defaults; `claim_lease` 60 s;
/// `beat_interval` 30 s; `self_stop_after` 120 s (stop if DB beats fail this long); `liveness_margin` 30 s (extra
/// margin before peers declare dead); `shutdown_wait_limit` 300 s; no prefetch; no child process start. A worker needs
/// at least one group of child processes; an app with workflows gives `workflows` (`WorkflowPolicyMissing`). Bounds:
/// `claim_lease` 1 s to 1 h; `beat_interval` 1 s to 2 min; `self_stop_after` 2 s to 1 h; `liveness_margin` 1 s to 10 min.
/// `parent_cpu` defaults to [`ParentCpu::Shared`]; [`ParentCpu::OwnCore`] gives the parent process a CPU core of its own on Linux.
#[derive(Debug, Clone)]
#[must_use]
pub struct Worker {
    pub(crate) name: String,
    pub(crate) shared_async: Option<SharedAsyncProcesses>,
    pub(crate) shared_thread: Option<SharedThreadProcesses>,
    pub(crate) isolated: Option<IsolatedProcesses>,
    pub(crate) workflows: Option<WorkflowPolicy>,
    pub(crate) prefetch_buffer: u32,
    pub(crate) child_process_start: Option<ChildProcessStart>,
    pub(crate) cluster: Cluster,
    pub(crate) claim_lease: Duration,
    pub(crate) beat_interval: Duration,
    pub(crate) self_stop_after: Duration,
    pub(crate) liveness_margin: Duration,
    pub(crate) shutdown_wait_limit: Duration,
    pub(crate) parent_cpu: ParentCpu,
}

impl Worker {
    pub fn new(name: impl Into<String>) -> Worker {
        Worker {
            name: name.into(),
            shared_async: None,
            shared_thread: None,
            isolated: None,
            workflows: None,
            prefetch_buffer: 0,
            child_process_start: None,
            cluster: Cluster::new(),
            claim_lease: Duration::from_secs(60),
            beat_interval: Duration::from_secs(30),
            self_stop_after: Duration::from_secs(120),
            liveness_margin: Duration::from_secs(30),
            shutdown_wait_limit: Duration::from_secs(300),
            parent_cpu: ParentCpu::Shared,
        }
    }
    pub fn shared_async(mut self, processes: SharedAsyncProcesses) -> Worker {
        self.shared_async = Some(processes);
        self
    }
    pub fn shared_thread(mut self, processes: SharedThreadProcesses) -> Worker {
        self.shared_thread = Some(processes);
        self
    }
    pub fn isolated(mut self, processes: IsolatedProcesses) -> Worker {
        self.isolated = Some(processes);
        self
    }
    pub fn workflows(mut self, policy: WorkflowPolicy) -> Worker {
        self.workflows = Some(policy);
        self
    }
    /// Attempts claimed ahead (never with a cluster cap).
    pub fn prefetch_buffer(mut self, attempts: u32) -> Worker {
        self.prefetch_buffer = attempts;
        self
    }
    pub fn child_process_start(mut self, start: ChildProcessStart) -> Worker {
        self.child_process_start = Some(start);
        self
    }
    pub fn cluster(mut self, cluster: Cluster) -> Worker {
        self.cluster = cluster;
        self
    }
    pub fn claim_lease(mut self, lease: Duration) -> Worker {
        self.claim_lease = lease;
        self
    }
    pub fn beat_interval(mut self, interval: Duration) -> Worker {
        self.beat_interval = interval;
        self
    }
    pub fn self_stop_after(mut self, after: Duration) -> Worker {
        self.self_stop_after = after;
        self
    }
    pub fn liveness_margin(mut self, margin: Duration) -> Worker {
        self.liveness_margin = margin;
        self
    }
    pub fn shutdown_wait_limit(mut self, limit: Duration) -> Worker {
        self.shutdown_wait_limit = limit;
        self
    }
    pub fn parent_cpu(mut self, placement: ParentCpu) -> Worker {
        self.parent_cpu = placement;
        self
    }
}

/// Where the worker's parent process runs. `Shared` (default): the operating system places it on any CPU. `OwnCore`: on
/// Linux, the parent process gets a CPU core of its own, so its beats and claims stay on time while task bodies use the
/// other cores. Refusals at deploy (`DeployError`): `WorkerPlacementNotOnLinux`, `WorkerAllowedCpusUnreadable`,
/// `WorkerTooFewCoresForOwnCore`, `WorkerCpuTopologyUnreadable`,
/// `WorkerThreadsUnlisted`, `WorkerThreadsAboveMaximum`, `WorkerThreadCpusRefused`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentCpu {
    Shared,
    OwnCore,
}

/// The scheduler of this process. Several schedulers never fire a fire time twice. `check_interval`: whole seconds, 1 to 60 (default 1 s).
#[derive(Debug, Clone)]
#[must_use]
pub struct Scheduler {
    pub(crate) check_interval: Duration,
}

impl Scheduler {
    pub fn new() -> Scheduler {
        Scheduler {
            check_interval: Duration::from_secs(1),
        }
    }
    pub fn check_interval(mut self, interval: Duration) -> Scheduler {
        self.check_interval = interval;
        self
    }
}

impl Default for Scheduler {
    fn default() -> Scheduler {
        Scheduler::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

/// Logs, metrics and traces. Defaults: text logs, no Prometheus metrics HTTP endpoint (`metrics_port` binds one), no trace export.
#[derive(Debug, Clone)]
pub struct Telemetry {
    pub(crate) logs: LogFormat,
    pub(crate) metrics_port: Option<u16>,
    pub(crate) otlp_trace_endpoint: Option<String>,
}

impl Telemetry {
    pub fn new() -> Telemetry {
        Telemetry {
            logs: LogFormat::Text,
            metrics_port: None,
            otlp_trace_endpoint: None,
        }
    }
    pub fn logs(mut self, format: LogFormat) -> Telemetry {
        self.logs = format;
        self
    }
    pub fn metrics_port(mut self, port: u16) -> Telemetry {
        self.metrics_port = Some(port);
        self
    }
    pub fn otlp_trace_endpoint(mut self, endpoint: impl Into<String>) -> Telemetry {
        self.otlp_trace_endpoint = Some(endpoint.into());
        self
    }
}

impl Default for Telemetry {
    fn default() -> Telemetry {
        Telemetry::new()
    }
}

/// What a stored value is, for the value codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecRole {
    Input,
    Output,
    ErrorData,
    SignalPayload,
    Reply,
    PublishedValue,
    RecordedValue,
    OutputChunk,
    StoredScheduleInput,
    KeyText,
    MatchKeyText,
}

/// The root of the tree whose key protects a value. `to_text` is one text form for a codec that derives one key id and
/// does not branch on the kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecRoot {
    TaskRun(TaskRunId),
    WorkflowRun(WorkflowRunId),
    /// The root of a `StoredScheduleInput`: the schedule's id, before any run exists.
    Schedule(uuid::Uuid),
    /// The root of the `SignalPayload` and `MatchKeyText` of a signal or signal-or-start held in a caller transaction:
    /// the call's id, until the relay delivers it and encodes it again for the receiving run's tree (a destroyed key at
    /// that decode answers the call `ValueErased`).
    HeldCall(uuid::Uuid),
}

impl CodecRoot {
    pub fn to_text(&self) -> String {
        let core = match self {
            CodecRoot::TaskRun(id) => horsies_core::values::CodecRoot::TaskRun(id.to_core()),
            CodecRoot::WorkflowRun(id) => {
                horsies_core::values::CodecRoot::WorkflowRun(id.to_core())
            }
            CodecRoot::Schedule(id) => horsies_core::values::CodecRoot::Schedule(*id),
            CodecRoot::HeldCall(id) => horsies_core::values::CodecRoot::HeldCall(*id),
        };
        core.to_text()
    }
}

/// What the codec knows of one value: its role and the root of its tree (one key per tree: erasure of a tree is one
/// key destroyed).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CodecContext {
    pub role: CodecRole,
    pub root: CodecRoot,
}

/// A value codec (encryption, compression). `decode` returns `None` for a value whose key was destroyed (`ValueErased`);
/// codec failures/panics refuse `DeployError(ValueCodecRefused)`. Every process of the app declares the same codec.
pub trait ValueCodec: Send + Sync + 'static {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8>;
    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>>;
}

/// The configuration of a client: the database, and what `serve` runs (no worker: a sender-only process). Defaults:
/// no scheduler, no app database, the [`Telemetry`] defaults, no value codec, sends and starts allowed.
#[must_use]
pub struct Config {
    pub(crate) database: Database,
    pub(crate) worker: Option<Worker>,
    pub(crate) scheduler: Option<Scheduler>,
    pub(crate) app_databases: Vec<AppDatabase>,
    pub(crate) telemetry: Telemetry,
    pub(crate) value_codec: Option<std::sync::Arc<dyn ValueCodec>>,
    pub(crate) sends_and_starts_allowed: bool,
}

impl Config {
    pub fn new(database: Database) -> Config {
        Config {
            database,
            worker: None,
            scheduler: None,
            app_databases: Vec::new(),
            telemetry: Telemetry::new(),
            value_codec: None,
            sends_and_starts_allowed: true,
        }
    }
    pub fn worker(mut self, worker: Worker) -> Config {
        self.worker = Some(worker);
        self
    }
    pub fn scheduler(mut self, scheduler: Scheduler) -> Config {
        self.scheduler = Some(scheduler);
        self
    }
    pub fn app_database(mut self, database: AppDatabase) -> Config {
        self.app_databases.push(database);
        self
    }
    pub fn telemetry(mut self, telemetry: Telemetry) -> Config {
        self.telemetry = telemetry;
        self
    }
    pub fn value_codec(mut self, codec: impl ValueCodec) -> Config {
        self.value_codec = Some(std::sync::Arc::new(codec));
        self
    }
    /// Refuses `send`, `send_keyed`, `start`, `start_keyed`, `send_batch`, `start_batch`, `signal_or_start`, `rerun`,
    /// and `rerun_keyed` with `SendsAndStartsTurnedOff`, for a rolling deploy.
    pub fn refuse_sends_and_starts(mut self) -> Config {
        self.sends_and_starts_allowed = false;
        self
    }
}

/// Closed list of configuration, static-check, and live-check problem codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckProblemCode {
    NodeIdRepeated,
    NodeIdInvalid,
    NodeValueUsedOutsideInput,
    /// A node reads the outcome or value of a node that is not in its `waits_for`. Add that node to `waits_for`.
    NodeInputNotADependency,
    /// A node reads the value of a node that is in its `waits_for`, but the `waits_for` does not make sure that the node succeeded. Read the outcome, or require success in `waits_for`.
    NodeValueNotRequiredByWaitsFor,
    NodeOfAnotherBuilder,
    /// A quorum is larger than the number of nodes it counts.
    QuorumAboveDependencyCount,
    /// A quorum is 0. A quorum must be 1 or more.
    QuorumNotAboveZero,
    GraphTooManyNodes,
    /// A graph that a builder gave is too large to store: its stored text is over 64 MiB.
    GraphTooLarge,
    /// A join tree of a graph is nested deeper than 16 levels.
    GraphJoinTreeTooDeep,
    /// A join tree of a graph holds more than 16384 items.
    GraphJoinTreeTooLarge,
    GraphBuilderReadsClock,
    GraphBuilderRaisedOnCheckInput,
    /// A check input of a graph builder does not encode as the input of its workflow.
    GraphCheckInputDoesNotEncode,
    SinkNodeNotInEndJoin,
    OutputNodeNotRequiredByEndJoin,
    RunLimitKeyOfAnotherInput,
    RunLimitWaitCycle,
    LimitedWorkflowWithoutDeadline,
    SignalNameReserved,
    GraphSignalWaitOfEndRequest,
    ErrorCodeTextInvalid,
    ErrorCodeRepeated,
    ErrorCodeReserved,
    TypeCannotCrossWire,
    RetryCodeNotDeclaredByTask,
    RetryCodeNamedTwice,
    /// A number is outside its bound (for example above the maximum).
    ValueOutOfBound,
    /// A duration has a part below one microsecond. PostgreSQL stores a duration in whole microseconds.
    DurationNotWholeMicroseconds,
    NameInvalid,
    DefinitionReferencedNotListed,
    /// A run hook names a task that is not a queued task (for example a database step task).
    EndHookTargetNotQueuedTask,
    /// A code schedule names a task that is not a queued task as its target.
    ScheduleTargetNotQueuedTask,
    DefinitionListAboveMaximum,
    /// A database URL does not parse, or its scheme is not accepted. `subject` names the URL.
    DatabaseUrlMalformed,
    /// `pooler_session_url` is the same URL as the database URL. The session URL must reach the database without the transaction pooler.
    PoolerSessionUrlEqualsDatabaseUrl,
    WorkflowPolicyMissing,
    WorkerHasNoChildProcesses,
    /// A worker is configured and the definitions give it no queue to serve.
    WorkerServesNoQueue,
    WakeUpSliceAndLingerNotBelowTimeLimit,
    SelfStopNotAboveBeatInterval,
    ClusterCapWithPrefetch,
    TaskNameRepeated,
    WorkflowVersionListedTwice,
    QueueNameRepeated,
    SignalNameRepeated,
    /// Two versions of one workflow declare the same signal name with different `buffer_limit` values.
    SignalBufferLimitConflict,
    PublishedValueNameRepeated,
    RunLimitNameRepeated,
    ScheduleNameRepeated,
    /// Two workflow declarations of one form have the same name. A workflow is declared once.
    WorkflowNameRepeated,
    /// A graph and a durable function are declared under one workflow name.
    WorkflowFormMismatch,
    ScheduleInputDoesNotFit,
    DurableBodyReadsClock,
    DurableBodyReadsRandomness,
    DurableBodyCallsNetwork,
    DurableBodyCallsDatabase,
    EndHookInputTypeMismatch,
    EndHookCountAboveMaximum,
    SignalNotDeclared,
    PublishedValueNotDeclared,
    SleepLongerThanDeadline,
    ExecutionModeNotSupportedByClient,
    BlockingDurableBodyNeedsPanicUnwind,
    /// The program is built with the panic strategy `abort`: a panic ends the process instead of failing one call.
    PanicStrategyIsAbort,
    ImplementationNotListed,
    /// Graph node target definition is missing from `Definitions`.
    NodeDefinitionNotInDefinitions,
    /// A graph node nests the same graph, with the same check input and no `waits_for`. The graph would build itself without end.
    GraphNestsItselfWithoutWaitsFor,
    /// Found by a client-side walk of the builders, a bounded number of levels deep. Child graph nodes with no `waits_for` and no input binding repeat one graph, version and input, or go deeper than the walk bound. The nesting cannot end.
    ChildNestingCannotEnd,
    RunLimitScopeInvalid,
    RunLimitKeyIsNodeReference,
    NodeInputTooLarge,
    DurationNotAboveZero,
    ExecutionModeBodyKindMismatch,
    CertainCrashRetryWithoutLossCodes,
    /// A `Retry::exponential` or `Retry::fixed` names no code. Use `Retry::none()` for no retry.
    RetryPolicyHasNoCodes,
    DefinitionNotListed,
    InlineStepTimeoutNotBelowWakeUpTimeLimit,
    InlineStepOfLimitedTask,
    DurableBodyReadsEnvironment,
    DurableBodyReadsFile,
    DurableBodyUnorderedIteration,
    DurableBodyConcurrencyPrimitive,
    /// The source of a body is not available, so the body scan did not run on it. A finding of `check`; it does not stop `create`.
    BodySourceNotAvailable,
    /// The body is larger or deeper than a bound of the body scan, so the scan did not finish on it. A finding of `check`; it does not stop `create`.
    BodyScanBoundReached,
    DurableBodySwallowsSuspend,
    /// Step call target definition is missing from `Definitions`.
    StepCallNotInDefinitions,
    InlineStepIsolationRefused,
    /// Observed run definition is missing from `Definitions`.
    ObservedRunNotInDefinitions,
    /// Sent run definition is missing from `Definitions`.
    SentRunNotInDefinitions,
    EndHookCycle,
    EndHookTargetMaximumReached,
    RunLimitKeyOnEndHookTarget,
    RecordFunctionCallsHorsies,
    RecordFunctionDoesIo,
    PatchNotDeclared,
    NewSegmentOfAnotherWorkflow,
    InlineStepTaskPublishesValue,
    AppImportRaised,
    ScheduleInputTooLarge,
    VersionDefinitionConflict,
    VersionWithOpenRunsRemoved,
    IdleTransactionTimeoutNotBelowWakeUpTimeLimit,
    StoredOutcomeTypeChanged,
    AwaitedSignalRemoved,
    ReferencedTaskRemoved,
    BuilderWithPendingChildChanged,
    AppDatabaseOutboxMissing,
    AppDatabaseOutboxSchemaOld,
    ConnectionsAboveServerLimit,
    WorkersDisagreeOnTaskMode,
    WorkersDisagreeOnTaskQueueOrOptions,
    WaitingWorkOnUnservedRoute,
    WorkersDisagreeOnClusterSettings,
    RunLimitDefinitionConflict,
    RunLimitLiveMaxOpenDiffersFromInitial,
    TaskRunLimitConflict,
    ScheduleNameOwnedByData,
    ChildProcessExitNotSeen,
    SynchronousReplicationOff,
    IdleTransactionTimeoutOff,
    SharedLockTableSmallForBatches,
    ValueCodecCannotDecode,
    TaskRunsWithoutLiveWorker,
    AutovacuumNaptimeAboveOneSecond,
    ScheduleStoredInputDoesNotFit,
    /// Live check: this build has no graph builder for a workflow version that still has runs whose graph is not built.
    GraphBuilderRemovedWithUnbuiltRuns,
    /// Live check: an `AppDatabase` is the horsies database itself; an app database must be a separate database.
    AppDatabaseIsHorsiesDatabase,
    /// Live check: an `AppDatabase` cannot be read, so its outbox cannot be checked.
    AppDatabaseUnreadable,
    /// Live check: the server's connection limit cannot be read, so `ConnectionsAboveServerLimit` cannot be checked.
    ServerConnectionLimitUnreadable,
}

impl CheckProblemCode {
    /// The stable UPPER_SNAKE_CASE code text.
    pub fn as_text(self) -> &'static str {
        horsies_core::catalog::CodeEnum::wire_value(&crate::mirror::check_problem_code_to_core(
            self,
        ))
    }
}

/// Severity of a configuration or live-check item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckSeverity {
    /// Blocks startup or deployment.
    Problem,
    /// Non-fatal advisory finding.
    Finding,
}

/// One problem or finding: its code, severity, subject (definition or setting name), and what to fix.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ConfigProblem {
    pub code: CheckProblemCode,
    pub severity: CheckSeverity,
    pub subject: String,
    pub detail: String,
}

/// `create` or `check` found problems. Every problem is in `problems` (at least one).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct InvalidConfig {
    pub problems: Vec<ConfigProblem>,
}

impl std::fmt::Display for InvalidConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "invalid horsies config ({} problem(s))",
            self.problems.len()
        )?;
        for problem in &self.problems {
            write!(
                f,
                "; {} [{}]: {}",
                problem.code.as_text(),
                problem.subject,
                problem.detail
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for InvalidConfig {}

/// `check` passed: the definitions checked and the graph builders run on their check inputs.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CheckPassed {
    pub definitions: u32,
    pub builders_run: u32,
}

/// The answer of `check_live`: passed, or the problems/findings of this build against the live database.
#[derive(Debug, Clone)]
pub enum LiveCheck {
    Passed(CheckPassed),
    Problems(Vec<ConfigProblem>),
}

/// The checks of `horsies check`, from code, with no worker and no database.
pub fn check(definitions: &Definitions) -> Result<CheckPassed, InvalidConfig> {
    crate::checks::check_definitions_only(definitions.registry())
}

// ---------------------------------------------------------------------------------------------------------------------
// Caller transactions
// ---------------------------------------------------------------------------------------------------------------------

/// A failed statement on the caller's connection, as its driver adapter reports it (a lost connection: SQLSTATE 08).
#[derive(Debug, Clone)]
pub struct CallerStatementError {
    pub sqlstate: String,
    pub message: String,
}

/// The caller's own async driver connection, in an open transaction. Parameters use PostgreSQL `$1, $2, ...` syntax.
pub trait CallerConnection: Send {
    /// Executes a statement and returns the number of rows affected.
    fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> impl Future<Output = Result<u64, CallerStatementError>> + Send;
    /// Runs a query and returns rows of column text values (`None` for SQL NULL).
    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> impl Future<Output = Result<Vec<Vec<Option<String>>>, CallerStatementError>> + Send;
}

/// A deferred call written in a caller's transaction and applied after commit; `call_answer(&call)` reads its answer (`S`).
pub struct DeferredCall<S> {
    text: String,
    decoder: crate::calls_caller::AnswerDecoder<S>,
}

impl<S> std::fmt::Debug for DeferredCall<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeferredCall")
            .field("text", &self.text)
            .finish_non_exhaustive()
    }
}

impl<S> Clone for DeferredCall<S> {
    fn clone(&self) -> Self {
        Self {
            text: self.text.clone(),
            decoder: self.decoder.clone(),
        }
    }
}

impl<S> DeferredCall<S> {
    pub(crate) fn of_parts(
        text: String,
        decoder: crate::calls_caller::AnswerDecoder<S>,
    ) -> DeferredCall<S> {
        DeferredCall { text, decoder }
    }

    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    pub(crate) fn decode(
        &self,
        outcome: horsies_core::operations::sends::keyed::AppliedCommandOutcome,
    ) -> S {
        self.decoder.decode(outcome)
    }

    pub fn to_text(&self) -> String {
        self.text.clone()
    }
}

impl DeferredCall<EncodedValue> {
    /// Reads a stored deferred call, its answer left encoded.
    pub fn parse(text: &str) -> Result<DeferredCall<EncodedValue>, InvalidCall> {
        crate::calls_caller::parse_deferred_call(text)
    }
}

/// One item of a batch: a call, with an idempotency key or none.
#[derive(Debug)]
pub struct BatchItem<C> {
    call: C,
    key: Option<Once>,
}

impl<C> BatchItem<C> {
    pub fn new(call: C) -> BatchItem<C> {
        BatchItem { call, key: None }
    }
    pub fn keyed(call: C, key: Once) -> BatchItem<C> {
        BatchItem {
            call,
            key: Some(key),
        }
    }
    pub(crate) fn call(&self) -> &C {
        &self.call
    }
    pub(crate) fn key(&self) -> Option<&Once> {
        self.key.as_ref()
    }
}

/// A task batch in a horsies-database caller transaction: written inline (no keyed item), or deferred (any keyed item).
#[derive(Debug, Clone)]
pub(crate) enum TransactionBatch<S> {
    Written(BatchSent<S>),
    Deferred(DeferredCall<BatchSent<S>>),
}

/// The caller's own transaction on the horsies database. Unkeyed `send`, unkeyed `rerun` (task or workflow), and
/// unkeyed `send_batch` are written inline; every `start`, every keyed call (`send_batch_keyed` too), `signal`, `signal_or_start`, and
/// `start_batch` are deferred (`DeferredCall`, applied after commit). A deferred `signal` finds its target run when the
/// relay applies it, so a signal to a run that the same transaction starts is delivered after the commit. Nothing is
/// written when the caller rolls back.
#[derive(Debug)]
pub struct CallerTransaction<'c, C: CallerConnection = crate::step_connection::StepConnection> {
    origin: TransactionOrigin,
    connection: &'c mut C,
}

/// What a caller transaction belongs to: a client, or the database step whose transaction it is.
pub(crate) enum TransactionOrigin {
    Client(std::sync::Arc<ClientShared>),
    Step {
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        requests: crate::step_connection::StepRequests,
    },
}

impl std::fmt::Debug for TransactionOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransactionOrigin::Client(_) => f.write_str("TransactionOrigin::Client"),
            TransactionOrigin::Step { .. } => f.write_str("TransactionOrigin::Step"),
        }
    }
}

impl<'c> CallerTransaction<'c, crate::step_connection::StepConnection> {
    /// The transaction of the body of a database step: its calls run on the step's transaction.
    pub(crate) fn of_step(
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        requests: crate::step_connection::StepRequests,
        connection: &'c mut crate::step_connection::StepConnection,
    ) -> Self {
        CallerTransaction {
            origin: TransactionOrigin::Step { specs, requests },
            connection,
        }
    }
}

impl<'c, C: CallerConnection> CallerTransaction<'c, C> {
    pub(crate) fn route(&mut self) -> crate::calls_caller::Route<'_, C> {
        match &self.origin {
            TransactionOrigin::Client(shared) => crate::calls_caller::Route::Client {
                shared,
                connection: &mut *self.connection,
            },
            TransactionOrigin::Step { specs, requests } => {
                crate::calls_caller::Route::Step { specs, requests }
            }
        }
    }
    /// Mutable access to the underlying driver connection inside this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, TransactionCallError> {
        crate::calls_caller::send_inline(&mut self.route(), call).await
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::send_deferred(
            &mut self.route(),
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            call,
            Some(key),
        )
        .await
    }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::start_deferred(
            &mut self.route(),
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            call,
            None,
        )
        .await
    }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::start_deferred(
            &mut self.route(),
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            call,
            Some(key),
        )
        .await
    }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &mut self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> {
        crate::calls_caller::signal_deferred(
            &mut self.route(),
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            run,
            signal,
        )
        .await
    }
    pub async fn signal_or_start<
        In: Value,
        T: Value,
        E: HorsiesError,
        P: Value,
        R: Send + 'static,
    >(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
        TransactionCallError,
    > {
        crate::calls_caller::signal_or_start_deferred(
            &mut self.route(),
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            call,
            key,
            signal,
        )
        .await
    }
    /// Unkeyed rerun of a task or workflow run (written inline on the horsies database).
    pub async fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<R::TransactionRerun, R::TransactionRerunError> {
        source.caller_rerun(&mut self.route(), reason).await
    }
    /// Keyed rerun of a task or workflow run (deferred; check outcome with `call_answer`).
    pub async fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<DeferredCall<R::Rerun>, TransactionCallError> {
        source
            .caller_rerun_keyed(&mut self.route(), key, reason)
            .await
    }
    /// Batch of 1 to 1,000 task sends, written inline on the horsies database. A keyed item goes to `send_batch_keyed`.
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSent<Sent<TaskRunRef<In, T, E>>>, TransactionBatchError> {
        let items = items.into_iter().map(BatchItem::new).collect();
        match crate::calls_caller::send_batch_horsies(&mut self.route(), items).await? {
            TransactionBatch::Written(sent) => Ok(sent),
            TransactionBatch::Deferred(_) => crate::link::defect(
                "transaction.send_batch".to_owned(),
                "an unkeyed batch answered a deferred call".to_owned(),
            ),
        }
    }
    /// Batch of 1 to 1,000 task sends, each with its key (deferred; applied after commit; check with `call_answer`).
    pub async fn send_batch_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<DeferredCall<BatchSent<Sent<TaskRunRef<In, T, E>>>>, TransactionBatchError> {
        let items = items
            .into_iter()
            .map(|(call, key)| BatchItem::keyed(call, key))
            .collect();
        match crate::calls_caller::send_batch_horsies(&mut self.route(), items).await? {
            TransactionBatch::Deferred(deferred) => Ok(deferred),
            TransactionBatch::Written(_) => crate::link::defect(
                "transaction.send_batch_keyed".to_owned(),
                "a keyed batch answered inline".to_owned(),
            ),
        }
    }
    /// Batch of 1 to 1,000 workflow starts (always deferred).
    pub async fn start_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
    ) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError>
    {
        crate::calls_caller::start_batch_deferred(
            &mut self.route(),
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::Horsies,
            items,
        )
        .await
    }
}

/// The caller's own transaction on a separate [`AppDatabase`] (`transaction_in`). Every call writes to that database's
/// outbox table and returns a [`DeferredCall`] relayed to horsies after commit. Nothing is written on rollback.
#[derive(Debug)]
pub struct OutboxTransaction<'c, C: CallerConnection> {
    shared: std::sync::Arc<ClientShared>,
    app_database: String,
    connection: &'c mut C,
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    pub(crate) fn route(&mut self) -> crate::calls_caller::Route<'_, C> {
        crate::calls_caller::Route::Client {
            shared: &self.shared,
            connection: &mut *self.connection,
        }
    }
    /// Mutable access to the underlying driver connection inside this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::send_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            call,
            None,
        )
        .await
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::send_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            call,
            Some(key),
        )
        .await
    }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::start_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            call,
            None,
        )
        .await
    }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        crate::calls_caller::start_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            call,
            Some(key),
        )
        .await
    }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &mut self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> {
        crate::calls_caller::signal_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            run,
            signal,
        )
        .await
    }
    pub async fn signal_or_start<
        In: Value,
        T: Value,
        E: HorsiesError,
        P: Value,
        R: Send + 'static,
    >(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
        TransactionCallError,
    > {
        crate::calls_caller::signal_or_start_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            call,
            key,
            signal,
        )
        .await
    }
    pub async fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<DeferredCall<R::Rerun>, TransactionCallError> {
        source
            .outbox_rerun(
                &mut crate::calls_caller::Route::Client {
                    shared: &self.shared,
                    connection: &mut *self.connection,
                },
                &self.app_database,
                reason,
            )
            .await
    }
    pub async fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<DeferredCall<R::Rerun>, TransactionCallError> {
        source
            .outbox_rerun_keyed(
                &mut crate::calls_caller::Route::Client {
                    shared: &self.shared,
                    connection: &mut *self.connection,
                },
                &self.app_database,
                key,
                reason,
            )
            .await
    }
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<BatchItem<TaskCall<In, T, E>>>,
    ) -> Result<DeferredCall<BatchSent<Sent<TaskRunRef<In, T, E>>>>, TransactionBatchError> {
        crate::calls_caller::send_batch_outbox(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            &self.app_database,
            items,
        )
        .await
    }
    pub async fn start_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
    ) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError>
    {
        crate::calls_caller::start_batch_deferred(
            &mut crate::calls_caller::Route::Client {
                shared: &self.shared,
                connection: &mut *self.connection,
            },
            horsies_core::operations::wire::families::caller::database::CallerDatabaseWire::App(
                self.app_database.clone(),
            ),
            items,
        )
        .await
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Sub-surfaces
// ---------------------------------------------------------------------------------------------------------------------

/// A filter of `ops().list_runs`: one named list, narrowed by its optional builders.
#[derive(Debug, Clone)]
#[must_use]
pub struct RunFilter {
    pub(crate) list: crate::registry::ListKind,
    pub(crate) name: Option<String>,
    pub(crate) definition: Option<(&'static str, Option<u16>)>,
    pub(crate) task_state: Option<TaskRunStateCode>,
    pub(crate) workflow_state: Option<WorkflowRunStateCode>,
    pub(crate) end: Option<RunEndKind>,
    pub(crate) reasons: Vec<QuarantineReason>,
    pub(crate) before: Option<DateTime<Utc>>,
}

impl RunFilter {
    fn of(list: crate::registry::ListKind) -> RunFilter {
        RunFilter {
            list,
            name: None,
            definition: None,
            task_state: None,
            workflow_state: None,
            end: None,
            reasons: Vec::new(),
            before: None,
        }
    }
    /// Open and non-completed task runs (completed task runs are not indexed for listing; read them from the feed).
    /// Accepts `definition`, `name`, `task_state` (open states), `end` (non-completed ends), and `before`.
    pub fn task_runs() -> RunFilter {
        RunFilter::of(crate::registry::ListKind::TaskRuns)
    }
    /// Workflow runs. Accepts `definition`, `name`, `workflow_state`, `end`, and `before`.
    pub fn workflow_runs() -> RunFilter {
        RunFilter::of(crate::registry::ListKind::WorkflowRuns)
    }
    /// Quarantined workflow runs across all versions. Accepts `definition`, `name`, `reasons`, and `before`.
    pub fn quarantined() -> RunFilter {
        RunFilter::of(crate::registry::ListKind::Quarantined)
    }
    /// Non-completed, non-step task runs. Accepts `definition`, `name`, `end` (non-completed), and `before`.
    pub fn not_completed_task_runs() -> RunFilter {
        RunFilter::of(crate::registry::ListKind::NotCompletedTaskRuns)
    }
    /// Non-completed workflow runs. Accepts `definition`, `name`, `end` (non-completed), and `before`.
    pub fn not_completed_workflow_runs() -> RunFilter {
        RunFilter::of(crate::registry::ListKind::NotCompletedWorkflowRuns)
    }
    /// Claimed and running task runs (bounded scan of at most 10,000 open entries per page; check `RunPage::scan_limit_reached` and continue while `next_page` is `Some`).
    pub fn live_task_runs() -> RunFilter {
        RunFilter::of(crate::registry::ListKind::LiveTaskRuns)
    }
    pub fn children_of<In, T, E>(run: &WorkflowRunRef<In, T, E>) -> RunFilter {
        RunFilter::of(crate::registry::ListKind::ChildrenOf(run.id().clone()))
    }
    pub fn steps_of<In, T, E>(run: &WorkflowRunRef<In, T, E>) -> RunFilter {
        RunFilter::of(crate::registry::ListKind::StepsOf(run.id().clone()))
    }
    pub fn reruns_of<R: RunRef>(run: &R) -> RunFilter {
        RunFilter::of(crate::registry::ListKind::RerunsOf(run.run_id()))
    }
    /// Only runs of this exact definition (for workflows, this version only).
    pub fn definition<R>(mut self, definition: DefinitionRef<R>) -> RunFilter {
        self.definition = Some((definition.name(), definition.version()));
        self
    }
    /// Only runs of this registered task or workflow name (across all versions for workflows; refuses `InvalidCall(NameInvalid)` on bad text).
    pub fn name(mut self, name: &str) -> RunFilter {
        self.name = Some(name.to_owned());
        self
    }
    /// Applies to `task_runs` (open states only).
    pub fn task_state(mut self, state: TaskRunStateCode) -> RunFilter {
        self.task_state = Some(state);
        self
    }
    /// Applies to `workflow_runs`.
    pub fn workflow_state(mut self, state: WorkflowRunStateCode) -> RunFilter {
        self.workflow_state = Some(state);
        self
    }
    /// Applies to `workflow_runs`, `not_completed_workflow_runs`, `task_runs` (non-completed ends only), and `not_completed_task_runs`.
    pub fn end(mut self, end: RunEndKind) -> RunFilter {
        self.end = Some(end);
        self
    }
    /// Applies to `quarantined`.
    pub fn reasons(mut self, reasons: &[QuarantineReason]) -> RunFilter {
        self.reasons = reasons.to_vec();
        self
    }
    /// Only runs whose ordered timestamp is before `at` (a stable cutoff for pagination loops).
    pub fn before(mut self, at: DateTime<Utc>) -> RunFilter {
        self.before = Some(at);
        self
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleCreated {
    pub first_fire_at: DateTime<Utc>,
}

/// Schedules at run time. A schedule is declared in code (`Definitions::schedule`) or created at runtime with
/// `schedules().create` (`ScheduleOwner::Data`). `reason`: bounded text (1 to 1,024 bytes) kept with the command.
#[derive(Debug)]
pub struct Schedules {
    pub(crate) shared: std::sync::Arc<ClientShared>,
}

impl Schedules {
    /// Creates a runtime-managed schedule. `catch_up`: 1 to 2,147,483,647. `retention`: `None` uses the target's retention. `deadline_after` (> 0, no maximum) and `priority` (1 to 100) apply to task targets only.
    pub async fn create(
        &self,
        name: &str,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
        retention: Option<Retention>,
        deadline_after: Option<Duration>,
        priority: Option<u8>,
        reason: &str,
    ) -> Result<ScheduleCreated, ScheduleCreateError> {
        crate::calls_schedules::create(
            &self.shared.link,
            &self.shared.registry,
            name,
            target,
            pattern,
            timezone,
            catch_up,
            retention,
            deadline_after,
            priority,
            reason,
        )
        .await
    }
    /// Updates a runtime-managed schedule (`ScheduleOwner::Data`).
    pub async fn change(
        &self,
        name: &str,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
        retention: Option<Retention>,
        deadline_after: Option<Duration>,
        priority: Option<u8>,
        reason: &str,
    ) -> Result<CommandApplied, ScheduleChangeError> {
        crate::calls_schedules::change(
            &self.shared.link,
            &self.shared.registry,
            name,
            target,
            pattern,
            timezone,
            catch_up,
            retention,
            deadline_after,
            priority,
            reason,
        )
        .await
    }
    pub async fn remove(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, ScheduleChangeError> {
        crate::calls_schedules::remove(&self.shared.link, name, reason).await
    }
    pub async fn pause(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, SchedulePauseError> {
        crate::calls_schedules::pause(&self.shared.link, name, reason).await
    }
    pub async fn resume(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, SchedulePauseError> {
        crate::calls_schedules::resume(&self.shared.link, name, reason).await
    }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run (`already_fired: true` if already fired).
    pub async fn fire(
        &self,
        name: &str,
        fire_time: DateTime<Utc>,
        reason: &str,
    ) -> Result<FiredRun, ScheduleFireError> {
        crate::calls_schedules::fire(&self.shared.link, name, fire_time, reason).await
    }
    pub async fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadError> {
        crate::calls_schedules::state(&self.shared.link, name).await
    }
    /// Fire history of a schedule, optionally bounded to `[from, to]`.
    pub async fn fires(
        &self,
        name: &str,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        page: PageRequest,
    ) -> Result<Page<Fire>, ScheduleReadError> {
        crate::calls_schedules::fires(&self.shared.link, name, from, to, page).await
    }
}

/// Queues at run time.
#[derive(Debug)]
pub struct Queues {
    pub(crate) shared: std::sync::Arc<ClientShared>,
}

impl Queues {
    pub async fn state(&self, name: &str) -> Result<QueueState, InfrastructureRefusal> {
        crate::calls_commands::queue_state(&self.shared.link, name).await
    }
    pub async fn pause(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> {
        crate::calls_commands::queue_pause(&self.shared.link, name, reason).await
    }
    pub async fn resume(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> {
        crate::calls_commands::queue_resume(&self.shared.link, name, reason).await
    }
}

/// Which key of a run limit to query in `limits().list_runs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitKey<'a> {
    /// Every key of the limit (or the whole unkeyed limit).
    All,
    /// The value of the top-level input field that the limit declares as its key field (`RunLimit::per_key`).
    Text(&'a str),
    /// The value of the top-level input field that the limit declares as its key field (`RunLimit::per_key_int`).
    Int(i64),
    /// Runs created by one specific run (`RunLimit::per_creating_run`).
    CreatingRun(RunId),
    /// Runs created outside any run: top-level, scheduled, and rerun runs (`RunLimit::per_creating_run`).
    CreatedByNoRun,
}

/// Run limits at run time.
#[derive(Debug)]
pub struct Limits {
    pub(crate) shared: std::sync::Arc<ClientShared>,
}

impl Limits {
    pub async fn set_max_open(
        &self,
        name: &str,
        max_open: u32,
        reason: &str,
    ) -> Result<MaxOpenChanged, OperatorCommandError<MaxOpenChanged>> {
        crate::calls_commands::limit_set_max_open(&self.shared.link, name, max_open, reason).await
    }
    pub async fn state(&self, name: &str) -> Result<RunLimitState, InfrastructureRefusal> {
        crate::calls_commands::limit_state(&self.shared.link, name).await
    }
    /// Runs holding or waiting for places of `name`, filtered by `key` and optional `role` (`HoldsPlace` / `WaitsForPlace`).
    /// Refuses `InvalidCall` (field `key`) with `RunLimitHasNoKeyField` for `Text` or `Int` on a limit that is not keyed
    /// by an input field, and with `RunLimitNotKeyedByCreatingRun` for `CreatingRun` or `CreatedByNoRun` on a limit that
    /// is not keyed by the creating run.
    pub async fn list_runs(
        &self,
        name: &str,
        key: LimitKey<'_>,
        role: Option<LimitRole>,
        page: PageRequest,
    ) -> Result<RunPage, InfrastructureRefusal> {
        crate::calls_commands::limit_list_runs(&self.shared.link, name, key, role, page).await
    }
}

/// The event feed: every run event in transaction order, for registered readers.
#[derive(Debug)]
pub struct Feed {
    pub(crate) shared: std::sync::Arc<ClientShared>,
}

impl Feed {
    /// Registers a feed reader. A `FeedStart::At` position that is out of range refuses `InvalidCall`
    /// (`FeedStartPositionOutOfRange`). Retention keeps unread events up to `max_lag` (>= 1 minute, no maximum), after which retention may drop them and `read` returns `FeedGap`.
    pub async fn register(
        &self,
        name: &str,
        start: FeedStart,
        max_lag: Duration,
    ) -> Result<FeedReaderRegistered, FeedError> {
        crate::calls_ops::feed_register(&self.shared.link, name, start, max_lag).await
    }
    pub async fn unregister(&self, name: &str) -> Result<FeedReaderRemoved, FeedError> {
        crate::calls_ops::feed_unregister(&self.shared.link, name).await
    }
    /// Reads at most 1,000 events after `after`, in feed order, advancing the reader's acknowledged position to `after`.
    /// Every event has its own position: a reader that saves the position of an event and crashes passes it as `after`
    /// and resumes at the next event, with no event lost or repeated.
    pub async fn read(
        &self,
        name: &str,
        after: &FeedPosition,
        max_wait: Duration,
    ) -> Result<FeedRead, FeedReadError> {
        crate::calls_ops::feed_read(&self.shared.link, name, after, max_wait).await
    }
    pub async fn current_position(&self) -> Result<FeedPosition, ServiceRefusal> {
        crate::calls_ops::feed_current_position(&self.shared.link).await
    }
}

/// A mountable web UI: live state and history, and the commands when `allow_commands` is true.
pub struct WebUi {
    handler: horsies_core::web::WebHandler,
    allow_commands: bool,
}

impl std::fmt::Debug for WebUi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebUi")
            .field("allow_commands", &self.allow_commands)
            .finish_non_exhaustive()
    }
}

impl WebUi {
    /// Handles one HTTP request (`method`, `path`) and returns `(status_code, body)`.
    pub async fn handle(&self, method: &str, path: &str) -> (u16, String) {
        crate::calls_ops::web_ui_handle(&self.handler, self.allow_commands, method, path).await
    }
}

/// Live runs of one version that the new code would quarantine at the same first difference.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayQuarantineGroup {
    pub workflow_name: String,
    pub workflow_version: u16,
    pub first_difference: String,
    /// Sample of affected run ids (at most 100); `total` counts all affected runs.
    pub runs: Vec<WorkflowRunId>,
    pub total: u32,
}

/// Why a live run could not be replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayStopStep {
    /// The replay stopped before it reached any step.
    NoStepReached,
    /// The replay stopped at this 1-based step.
    Step(u32),
}

/// Live runs of one version that stopped at the same 1-based `step` for the same `reason`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayCouldNotTestGroup {
    pub workflow_name: String,
    pub workflow_version: u16,
    pub step: ReplayStopStep,
    pub reason: ReplayCouldNotTestReason,
    /// Sample of affected run ids (at most 100); `total` counts all affected runs.
    pub runs: Vec<WorkflowRunId>,
    pub total: u32,
}

/// `tested` live runs were replayed; `not_tested` were over `max_runs`; `could_not_test` lists runs that could not be replayed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayReport {
    pub tested: u32,
    /// Live runs beyond `max_runs`.
    pub not_tested: u32,
    pub groups: Vec<ReplayQuarantineGroup>,
    /// Live runs within `max_runs` that could not be replayed. They are in neither `tested` nor `not_tested`.
    pub could_not_test: Vec<ReplayCouldNotTestGroup>,
}

impl ReplayReport {
    /// `not_tested` is 0, and `groups` and `could_not_test` are empty.
    pub fn clean(&self) -> bool {
        self.not_tested == 0 && self.groups.is_empty() && self.could_not_test.is_empty()
    }
}

/// Operator, monitoring and deploy calls.
#[derive(Debug)]
pub struct Ops {
    pub(crate) shared: std::sync::Arc<ClientShared>,
}

impl Ops {
    pub async fn list_runs(
        &self,
        filter: RunFilter,
        page: PageRequest,
    ) -> Result<RunPage, InfrastructureRefusal> {
        crate::calls_ops::list_runs(&self.shared.link, filter, page).await
    }
    /// Cluster health checks and live worker snapshots (bounded by registered workers and checks).
    pub async fn health(&self) -> Result<HealthReport, ServiceRefusal> {
        crate::calls_ops::health(&self.shared.link).await
    }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub async fn drain_worker(
        &self,
        worker: &WorkerId,
        reason: &str,
    ) -> Result<CommandApplied, DrainError> {
        crate::calls_ops::drain_worker(&self.shared.link, worker, reason).await
    }
    /// Registered metadata for workflow `name` (all versions when `version` is `None`, or one specific version).
    pub async fn registered_workflow(
        &self,
        name: &str,
        version: Option<u16>,
    ) -> Result<RegisteredWorkflow, InfrastructureRefusal> {
        crate::calls_ops::registered_workflow(&self.shared.link, name, version).await
    }
    pub async fn database_time(&self) -> Result<DateTime<Utc>, ServiceRefusal> {
        crate::calls_ops::database_time(&self.shared.link).await
    }
    /// The checks of `horsies check --live`: this build against the live database.
    pub async fn check_live(&self) -> Result<LiveCheck, ServiceRefusal> {
        crate::calls_ops::check_live(&self.shared.link).await
    }
    /// Runs this build's durable function code against the records of its live runs, with no side effect. `max_runs`: 1 to 1,000,000.
    pub async fn replay_test(&self, max_runs: u32) -> Result<ReplayReport, InfrastructureRefusal> {
        crate::calls_ops::replay_test(&self.shared.link, max_runs).await
    }
    /// Calls `handler` in this worker process for each event that this worker writes (best-effort local telemetry;
    /// requires a configured `Worker`; use `feed` for durable consumption).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) {
        crate::calls_ops::on_notice(&self.shared, handler);
    }
    pub fn web_ui(&self, allow_commands: bool) -> WebUi {
        WebUi {
            handler: crate::calls_ops::web_ui_handler(&self.shared.link, allow_commands),
            allow_commands,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStopCause {
    StopSignal,
    DrainRequest,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkerStopped {
    pub cause: WorkerStopCause,
    pub stopped_at: DateTime<Utc>,
}

// ---------------------------------------------------------------------------------------------------------------------
// The client
// ---------------------------------------------------------------------------------------------------------------------

/// The async client. `close` closes its connections. `reason` of a command: bounded text (1 to 1,024 bytes) kept in the
/// run's history. Every wait is bounded by `max_wait` (above 0, no maximum; shared listener + bounded internal slices).
#[derive(Debug)]
pub struct Client {
    pub(crate) shared: std::sync::Arc<ClientShared>,
    schedules: Schedules,
    queues: Queues,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        let shared = std::sync::Arc::clone(&self.shared);
        Client {
            schedules: Schedules {
                shared: std::sync::Arc::clone(&shared),
            },
            queues: Queues {
                shared: std::sync::Arc::clone(&shared),
            },
            limits: Limits {
                shared: std::sync::Arc::clone(&shared),
            },
            feed: Feed {
                shared: std::sync::Arc::clone(&shared),
            },
            ops: Ops {
                shared: std::sync::Arc::clone(&shared),
            },
            shared,
        }
    }
}

/// What a client and its sub-surfaces share: the link to the core and the definitions of the app.
pub struct ClientShared {
    pub(crate) link: crate::link::Link,
    pub(crate) registry: std::sync::Arc<crate::registry::Registry>,
    pub(crate) specs: std::sync::Arc<crate::registry::CallSpecs>,
    pub(crate) notice_counter: std::sync::atomic::AtomicUsize,
    pub(crate) notice_handlers: std::sync::Mutex<horsies_core::host::EventHandlerSet>,
    pub(crate) pending_child: std::sync::Mutex<Option<crate::child::PendingChild>>,
}

impl std::fmt::Debug for ClientShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClientShared")
    }
}

impl Client {
    /// Checks the configuration and the definitions, with no I/O. It parses the database settings and reads no file
    /// (`DatabaseConnectionSettingsUnreadable` shows at the first connect).
    pub fn create(definitions: Definitions, config: Config) -> Result<Client, InvalidConfig> {
        Client::create_in_form(definitions, &config, horsies_core::client::CallForm::Async)
    }

    /// The client of `definitions` and `config`, whose calls have the form `form`.
    pub(crate) fn create_in_form(
        definitions: Definitions,
        config: &Config,
        form: horsies_core::client::CallForm,
    ) -> Result<Client, InvalidConfig> {
        let pending_child = crate::child::detect_child_mode(definitions.registry(), config);
        let checked = crate::checks::check_config(definitions.registry(), config)?;
        let core = std::sync::Arc::new(horsies_core::client::ClientCore::create(checked));
        let link = crate::link::Link::new(core, form);
        Ok(Client::over_with_child(
            link,
            std::sync::Arc::new(definitions.into_registry()),
            pending_child,
        ))
    }

    /// The client over `link` and the definitions `registry`.
    pub(crate) fn over(
        link: crate::link::Link,
        registry: std::sync::Arc<crate::registry::Registry>,
    ) -> Client {
        Client::over_with_child(link, registry, None)
    }

    fn over_with_child(
        link: crate::link::Link,
        registry: std::sync::Arc<crate::registry::Registry>,
        pending_child: Option<crate::child::PendingChild>,
    ) -> Client {
        let specs = registry.call_specs();
        let shared = std::sync::Arc::new(ClientShared {
            link,
            registry,
            specs,
            notice_counter: std::sync::atomic::AtomicUsize::new(0),
            notice_handlers: std::sync::Mutex::new(horsies_core::host::EventHandlerSet::new()),
            pending_child: std::sync::Mutex::new(pending_child),
        });
        Client {
            schedules: Schedules {
                shared: std::sync::Arc::clone(&shared),
            },
            queues: Queues {
                shared: std::sync::Arc::clone(&shared),
            },
            limits: Limits {
                shared: std::sync::Arc::clone(&shared),
            },
            feed: Feed {
                shared: std::sync::Arc::clone(&shared),
            },
            ops: Ops {
                shared: std::sync::Arc::clone(&shared),
            },
            shared,
        }
    }
    pub async fn close(self) {
        let _ = crate::link::with_v9_defects(self.shared.link.core().close()).await;
    }
    pub fn schedules(&self) -> &Schedules {
        &self.schedules
    }
    pub fn queues(&self) -> &Queues {
        &self.queues
    }
    pub fn limits(&self) -> &Limits {
        &self.limits
    }
    pub fn feed(&self) -> &Feed {
        &self.feed
    }
    pub fn ops(&self) -> &Ops {
        &self.ops
    }
    /// Sends one task run.
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<Sent<TaskRunRef<In, T, E>>>> {
        crate::calls::send_task(self, call, None).await
    }
    /// Sends one task run guarded by an idempotency key.
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedSendError<Sent<TaskRunRef<In, T, E>>>> {
        crate::calls::send_task(self, call, Some(key)).await
    }
    /// Starts one workflow run.
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, SendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        crate::calls_workflow::start_workflow(self, call, None).await
    }
    /// Starts one workflow run guarded by an idempotency key.
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedSendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        crate::calls_workflow::start_workflow(self, call, Some(key)).await
    }
    /// Sends a batch of 1 to 1,000 task runs atomically.
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &self,
        items: Vec<BatchItem<TaskCall<In, T, E>>>,
    ) -> Result<
        BatchSent<Sent<TaskRunRef<In, T, E>>>,
        BatchError<BatchSent<Sent<TaskRunRef<In, T, E>>>>,
    > {
        crate::calls::send_batch(self, items).await
    }
    /// Starts a batch of 1 to 1,000 workflow runs atomically.
    pub async fn start_batch<In: Value, T: Value, E: HorsiesError>(
        &self,
        items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
    ) -> Result<
        BatchSent<Started<WorkflowRunRef<In, T, E>>>,
        BatchError<BatchSent<Started<WorkflowRunRef<In, T, E>>>>,
    > {
        crate::calls_workflow::start_workflow_batch(self, items).await
    }
    /// Sends a signal to an open workflow run.
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
        crate::calls_workflow::signal_workflow(self, run, signal).await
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
        crate::calls_workflow::signal_or_start(self, call, key, signal).await
    }
    /// Starts a new run from the input of a failed, cancelled, or deadline-passed run (`Origin::RerunOf`). A task rerun keeps
    /// the run limit of the task: an input-field limit keeps the source run's key; a per-creating-run limit counts the
    /// rerun's issuer, so a rerun issued by an app or an operator is created by no run (`LimitKey::CreatedByNoRun`).
    pub async fn rerun<R: RunRef>(
        &self,
        source: &R,
        reason: &str,
    ) -> Result<R::Rerun, R::RerunError> {
        source.rerun_run(self, reason).await
    }
    pub async fn rerun_keyed<R: RunRef>(
        &self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<R::Rerun, R::KeyedRerunError> {
        source.rerun_keyed_run(self, key, reason).await
    }
    /// Repairs a lost reply: finds the record of the first call, or applies the exact request now.
    pub async fn repeat<S>(&self, lost: OutcomeUnknown<S>) -> Result<Repaired<S>, RepeatError<S>> {
        crate::calls::repeat(self, lost).await
    }
    /// The run that an idempotency key of `definition` names now (`None`: no key row: never used, or expired).
    pub async fn run_for_key<R>(
        &self,
        definition: DefinitionRef<R>,
        key: &str,
    ) -> Result<Option<KeyedRun<R>>, InfrastructureRefusal> {
        crate::calls_reads::run_for_key(self, definition, key).await
    }
    /// Wraps the caller's connection to the horsies database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
    ) -> CallerTransaction<'c, C> {
        CallerTransaction {
            origin: TransactionOrigin::Client(std::sync::Arc::clone(&self.shared)),
            connection,
        }
    }
    /// Wraps the caller's connection to the separate app database `app_database` (every call is deferred in its outbox). No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        OutboxTransaction {
            shared: std::sync::Arc::clone(&self.shared),
            app_database: app_database.to_owned(),
            connection,
        }
    }
    /// Reads the answer of a deferred call after the caller's commit.
    pub async fn call_answer<S>(
        &self,
        call: &DeferredCall<S>,
    ) -> Result<CallAnswer<S>, CallAnswerError> {
        crate::calls_caller::call_answer(self, call).await
    }
    /// Waits until the run ends, up to `max_wait`. A pause is not an end.
    pub async fn wait<R: RunRef>(
        &self,
        run: &R,
        max_wait: Duration,
    ) -> Result<R::Value, R::WaitError> {
        run.wait_run(self, max_wait).await
    }
    /// Returns a workflow run's current state immediately with its change token (for a subsequent `wait_change_after`).
    /// A task run has no state wait: wait for its end (`wait`), a published value or its output.
    pub async fn wait_change<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        max_wait: Duration,
    ) -> Result<Seen<WorkflowRunState>, StateWaitError<WorkflowRunStateCode>> {
        crate::calls_reads::wait_change(self, run, max_wait).await
    }
    /// Waits up to `max_wait` for the next state change of a workflow run after `after`.
    pub async fn wait_change_after<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<Seen<WorkflowRunState>, ChangeWaitError<WorkflowRunStateCode>> {
        crate::calls_reads::wait_change_after(self, run, after, max_wait).await
    }
    /// Returns the latest published value immediately if one exists, or waits up to `max_wait` for the first publication.
    /// A run that has ended with no publish newer than the token answers `WaitTimedOut` with its ended state code at once.
    pub async fn wait_published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> Result<Seen<V>, OutputWaitError<R::StateCode>> {
        run.wait_published_run(self, value, max_wait).await
    }
    /// Waits up to `max_wait` for the next published value after `after`.
    pub async fn wait_published_after<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<Seen<V>, ChangeWaitError<R::StateCode, ValueReadError>> {
        run.wait_published_after_run(self, value, after, max_wait)
            .await
    }
    /// Waits up to `max_wait` for the reply to a sent signal whose reply type crosses the wire.
    pub async fn wait_reply<R: Value>(
        &self,
        sent: &SignalSent<R>,
        max_wait: Duration,
    ) -> Result<R, ReplyWaitError> {
        crate::calls_reads::wait_reply(self, sent, max_wait).await
    }
    /// Waits for live output chunks after the position `after` (`None`: chunk 1 of the newest attempt). Chunk numbers
    /// restart at 1 in every attempt. A position of an earlier attempt than the newest starts the newest attempt at chunk 1.
    pub async fn wait_output<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
        after: Option<OutputPosition>,
        max_wait: Duration,
    ) -> Result<OutputRead, OutputWaitError> {
        crate::calls_reads::wait_output(self, run, after, max_wait).await
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadRefusal> {
        run.state_of_run(self).await
    }
    pub async fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, ValueReadError> {
        run.input_of_run(self).await
    }
    /// The latest value that the run published under this name (`None`: none yet).
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError> {
        run.published_of_run(self, value).await
    }
    /// Attempts of a task run, in attempt order (1 to 32,767 attempts).
    pub async fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<AttemptFacts>, ReadRefusal> {
        crate::calls_reads::attempts(self, run).await
    }
    pub async fn steps<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        page: PageRequest,
    ) -> Result<Page<StepFacts>, StepsReadError> {
        crate::calls_reads::steps(self, run, page).await
    }
    /// One step read with the definition that it ran (`Task`, `BlockingTask`, `DatabaseStepTask`, `BlockingDatabaseStepTask`, `DurableFunction`, `BlockingDurableFunction`, or `Graph`).
    pub async fn step<In, T, E, R: RunRef>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        step: impl Into<StepAddress>,
        definition: DefinitionRef<R>,
    ) -> Result<StepState<R::StepOutcome>, StepReadError> {
        crate::calls_reads::step(self, run, step.into(), definition).await
    }
    /// The runs that the run end hooks started.
    pub async fn end_hooks<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
    ) -> Result<EndHooks, ReadRefusal> {
        crate::calls_reads::end_hooks(self, run).await
    }
    /// The runs that the end hooks of one step started (`step`: 1-based step number or graph node id).
    pub async fn step_end_hooks<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        step: impl Into<StepAddress>,
    ) -> Result<EndHooks, StepReadError<ReadRefusal>> {
        crate::calls_reads::step_end_hooks(self, run, step.into()).await
    }
    /// The run's events with their times, in order (the feed gives positions; a history row has none).
    pub async fn history<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        page: PageRequest,
    ) -> Result<Page<(DateTime<Utc>, WorkflowRunEvent)>, ReadRefusal> {
        crate::calls_reads::history(self, run, page).await
    }
    /// Cancels a run. A workflow run cancels its open steps and child runs. A cancel of a workflow run that is
    /// quarantined while ending lifts the quarantine and keeps the run's intended end
    /// (`StateChangeCause::QuarantineLiftedByOperatorCancel`).
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, R::CancelRefusal>> {
        run.cancel_run(self, how, reason).await
    }
    pub async fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
        crate::calls_commands::pause_workflow(self, run, reason).await
    }
    pub async fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
        crate::calls_commands::resume_workflow(self, run, reason).await
    }
    /// Lets a quarantined run go on after its cause is fixed; `quarantine` names the quarantine that the fix answers.
    pub async fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, UnblockRefusal>> {
        crate::calls_commands::unblock_workflow(self, run, quarantine, reason).await
    }
    /// Ends the workflow run as `Failed` (`FailedByOperator`) and cancels open steps; `running_steps` controls running steps.
    pub async fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
        crate::calls_commands::fail_workflow(self, run, running_steps, reason).await
    }
    /// Asks a durable function run to end (`window`: > 0, no maximum): its code decides; after `window` it ends cancelled. Graph runs refuse it.
    pub async fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, CommandError<EndRequestRecorded, RequestEndRefusal>> {
        crate::calls_commands::request_end(self, run, window, reason).await
    }
    /// Moves an open durable function run to `version` (checked by replay); a refused move leaves the run unchanged, and existing refs stay valid for the same run id.
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, CommandError<VersionMoveRecorded, VersionMoveRefusal>> {
        crate::calls_commands::move_to_version(self, run, version, reason).await
    }
    /// Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or drain
    /// request. Refuses `InvalidCall(WorkerConfigMissing)` when no worker is configured. A start that the deployment
    /// cannot give is a `DeployError` whose code names the cause (the codes of the registry, the served queues, the
    /// placement of the worker and its children, and the session URL); a database fault that can clear is a
    /// `TransientError`.
    pub async fn serve(&self) -> Result<WorkerStopped, InfrastructureRefusal> {
        crate::calls::serve(self).await
    }
}
