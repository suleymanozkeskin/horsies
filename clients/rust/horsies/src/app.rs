//! The async client, its configuration, its caller transactions, its sub-surfaces (`schedules`, `queues`, `limits`,
//! `feed`, `ops`) and the refusal enums of its calls.
//!
//! Every call names its target first: `app.wait(&run, ..)`. A refusal enum lists only the refusals of its call, flat;
//! a command groups the refusals of reading its target as `Refused(ReadRefusal)`, and puts its own refusal in
//! `Command(R)` (Rust has no union of enums). A call of the outer client inside a worker child process is a programmer
//! defect (a panic with [`HorsiesDefect`](crate::HorsiesDefect)). The blocking client is [`crate::blocking::Client`].

use std::future::Future;
use std::marker::PhantomData;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::context::{NodeOutcome, RecordedReadRefusal, RunEnd, SignaledOrStarted, StepError};
use crate::definitions::{
    Cap, DefinitionRef, Definitions, HorsiesError, Once, PublishedValue, Retention, SchedulePattern, ScheduleTarget,
    SignalCall, TaskCall, Value, WorkflowCall,
};
use crate::results::*;
use crate::runs::*;

pub(crate) mod sealed {
    pub trait Sealed {}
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

refusal_enum!(ReadRefusal { RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, InvalidCall, DeployError, TransientError });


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
    KeyConflict, KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, RunLimitFull, BatchItemRefused, BatchItemRunLimitFull,
    SignalBufferFull, SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding, SignalRefusedWorkflowRunEnded,
    RunAlreadyEnded, CommandOnOwnRun, CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, CommandNotAllowedInState,
    NotQuarantined, QuarantineNotCurrent, GraphRunRefusesEndRequest, VersionMoveOfGraphRun, VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal, ScheduleNameTaken, ScheduleOwnedByCode, ScheduleWasRemoved,
    FireTimeTakenByAnotherRun, IdRangeClosed, WorkerNotFound, WorkerAlreadyDeclaredDead, RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded, RerunSourceIsChild, Refused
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
    KeyConflict, RunLimitFull, RunNotFound, RunDroppedByRetention, RunOfAnotherDefinition,
    SignalRefusedWorkflowRunEnding, SignalRefusedWorkflowRunEnded, SignalBufferFull, SignalDedupKeyConflict,
    KeyRunEnding, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, BatchItemRefused, BatchItemRunLimitFull,
    RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, IdRangeClosed, InvalidCall,
    RunNotFoundMayStillCommit, ValueErased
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

refusal_enum!(CallAnswerError { Refused, ApplyRefused, OutcomeUnknowable, DeployError, TransientError });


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

refusal_enum!(StepsReadError { GraphNotBuiltYet, Refused });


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

refusal_enum!(ReplyWaitRefusal { RunDroppedByRetention, InvalidCall, DeployError, TransientError });


/// The command refusals of a task run cancel.
#[derive(Debug, Clone)]
pub enum TaskCancelRefusal {
    CancelRefusedTaskRunning(CancelRefusedTaskRunning),
    TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun),
}

refusal_enum!(TaskCancelRefusal { CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun });


/// The command refusals of `unblock`.
#[derive(Debug, Clone)]
pub enum UnblockRefusal {
    CommandNotAllowedInState(CommandNotAllowedInState),
    NotQuarantined(NotQuarantined),
    QuarantineNotCurrent(QuarantineNotCurrent),
}

refusal_enum!(UnblockRefusal { CommandNotAllowedInState, NotQuarantined, QuarantineNotCurrent });


/// The command refusals of `request_end`.
#[derive(Debug, Clone)]
pub enum RequestEndRefusal {
    CommandNotAllowedInState(CommandNotAllowedInState),
    GraphRunRefusesEndRequest(GraphRunRefusesEndRequest),
}

refusal_enum!(RequestEndRefusal { CommandNotAllowedInState, GraphRunRefusesEndRequest });


/// The command refusals of `move_to_version`.
#[derive(Debug, Clone)]
pub enum VersionMoveRefusal {
    CommandNotAllowedInState(CommandNotAllowedInState),
    VersionMoveOfGraphRun(VersionMoveOfGraphRun),
    VersionMoveChangesRunLimit(VersionMoveChangesRunLimit),
    VersionMoveDropsBufferedSignal(VersionMoveDropsBufferedSignal),
}

refusal_enum!(VersionMoveRefusal { CommandNotAllowedInState, VersionMoveOfGraphRun, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal });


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

refusal_enum!(TransactionCallError { CallerTransactionFailed, InvalidCall, DeployError, TransientError });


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

refusal_enum!(TaskTransactionRerunError { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError, TransientError });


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

refusal_enum!(WorkflowTransactionRerunError { RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit, RunOfAnotherDefinition, CallerTransactionFailed, InvalidCall, DeployError, TransientError });


/// The refusals of a batch in a caller's transaction (run-limit checks happen at arrival/apply, never inline).
#[derive(Debug, Clone)]
pub enum TransactionBatchError {
    BatchItemRefused(BatchItemRefused),
    CallerTransactionFailed(CallerTransactionFailed),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(TransactionBatchError { BatchItemRefused, CallerTransactionFailed, InvalidCall, DeployError, TransientError });


/// The refusals of `schedules().create`.
#[derive(Debug, Clone)]
pub enum ScheduleCreateError {
    ScheduleNameTaken(ScheduleNameTaken),
    OutcomeUnknown(OutcomeUnknown<ScheduleCreated>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ScheduleCreateError { ScheduleNameTaken, OutcomeUnknown, InvalidCall, DeployError, TransientError });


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

refusal_enum!(ScheduleChangeError { ScheduleOwnedByCode, ScheduleWasRemoved, OutcomeUnknown, InvalidCall, DeployError, TransientError });


/// The refusals of `schedules().pause` and `resume`.
#[derive(Debug, Clone)]
pub enum SchedulePauseError {
    ScheduleWasRemoved(ScheduleWasRemoved),
    OutcomeUnknown(OutcomeUnknown<CommandApplied>),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(SchedulePauseError { ScheduleWasRemoved, OutcomeUnknown, InvalidCall, DeployError, TransientError });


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

refusal_enum!(ScheduleFireError { FireTimeTakenByAnotherRun, RunLimitFull, IdRangeClosed, ScheduleWasRemoved, OutcomeUnknown, InvalidCall, DeployError, TransientError });


/// The refusals of `schedules().state` and `fires`.
#[derive(Debug, Clone)]
pub enum ScheduleReadError {
    ScheduleWasRemoved(ScheduleWasRemoved),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ScheduleReadError { ScheduleWasRemoved, InvalidCall, DeployError, TransientError });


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

refusal_enum!(FeedError { OutcomeUnknownCallAgain, InvalidCall, DeployError, TransientError });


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

refusal_enum!(FeedReadError { FeedGap, FeedReaderNotRegistered, FeedPositionAheadOfReader, OutcomeUnknownCallAgain, InvalidCall, DeployError, TransientError });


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

refusal_enum!(DrainError { WorkerNotFound, WorkerAlreadyDeclaredDead, OutcomeUnknown, InvalidCall, DeployError, TransientError });


/// A refusal of one of the three infrastructure kinds only.
#[derive(Debug, Clone)]
pub enum InfrastructureRefusal {
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(InfrastructureRefusal { InvalidCall, DeployError, TransientError });


/// A refusal of the deployment or the database (calls with no validated input).
#[derive(Debug, Clone)]
pub enum ServiceRefusal {
    DeployError(DeployError),
    TransientError(TransientError),
}

refusal_enum!(ServiceRefusal { DeployError, TransientError });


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

/// How `wait_change` (no prior token, no stored value) gave no change.
#[derive(Debug, Clone)]
pub enum StateWaitError<S = RunStateCode> {
    WaitTimedOut(WaitTimedOut<S>),
    Refused(ReadRefusal),
}

/// How `wait_output` or `wait_published` (no prior token) gave no value.
#[derive(Debug, Clone)]
pub enum OutputWaitError<S = TaskRunStateCode> {
    WaitTimedOut(WaitTimedOut<S>),
    ValueErased(ValueErased),
    Refused(ReadRefusal),
}

/// How `wait_change_after` or `wait_published_after` gave no change (`R`: `ReadRefusal` for state; `ValueReadError` for published).
#[derive(Debug, Clone)]
pub enum ChangeWaitError<S = RunStateCode, R = ReadRefusal> {
    WaitTimedOut(WaitTimedOut<S>),
    TokenOfAnotherRun(TokenOfAnotherRun),
    Refused(R),
}

/// How `wait_reply` gave no reply: none can come, the bound, an erased value, or a refusal.
#[derive(Debug, Clone)]
pub enum ReplyWaitError {
    ReplyNotComing(ReplyNotComing),
    WaitTimedOut(WaitTimedOut<WorkflowRunStateCode>),
    ValueErased(ValueErased),
    Refused(ReplyWaitRefusal),
}

// ---------------------------------------------------------------------------------------------------------------------
// Run refs as call targets
// ---------------------------------------------------------------------------------------------------------------------

/// A run ref as the target of a call: what each call answers for its run kind. Implemented by [`TaskRunRef`] and
/// [`WorkflowRunRef`] only.
pub trait RunRef: sealed::Sealed {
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
}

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
}

/// The page that a list call asks for: the first page, or the page after a cursor. `size`: 1 to 1,000.
#[derive(Debug, Clone)]
pub struct PageRequest {
    size: u32,
    after: Option<PageCursor>,
}

impl PageRequest {
    pub fn first(size: u32) -> PageRequest {
        todo!()
    }
    pub fn after(cursor: PageCursor, size: u32) -> PageRequest {
        todo!()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Configuration. `Client::create` checks every value; a bad value is a config problem, not a panic.
// ---------------------------------------------------------------------------------------------------------------------

/// The horsies database; horsies never logs `url`. Defaults: `pool_size` 5; `acquire_timeout` 30 s; `recycle_after`
/// 30 minutes; `tcp_user_timeout` 30 s; no transaction pooler.
#[derive(Debug, Clone)]
pub struct Database {
    url: String,
}

impl Database {
    pub fn new(url: impl Into<String>) -> Database {
        todo!()
    }
    pub fn pool_size(self, size: u32) -> Database {
        todo!()
    }
    pub fn acquire_timeout(self, timeout: Duration) -> Database {
        todo!()
    }
    pub fn recycle_after(self, age: Duration) -> Database {
        todo!()
    }
    pub fn tcp_user_timeout(self, timeout: Duration) -> Database {
        todo!()
    }
    /// A transaction pooler sits in front of the database; `url` is the pooler, and this is a session-mode URL for the
    /// statements that need a session (advisory locks, notices).
    pub fn pooler_session_url(self, url: impl Into<String>) -> Database {
        todo!()
    }
}

/// A separate app database for caller transactions (`transaction_in`); every call there is deferred in its outbox.
/// horsies uses `url` to relay outbox rows and run live checks (never logged).
#[derive(Debug, Clone)]
pub struct AppDatabase {
    name: String,
}

impl AppDatabase {
    /// `relay_wake` is required. The outbox table lives in schema `public` unless [`AppDatabase::schema`] says otherwise.
    pub fn new(name: impl Into<String>, url: impl Into<String>, relay_wake: RelayWake) -> AppDatabase { todo!() }
    /// The schema of the app database that holds the outbox table (1 to 63 bytes, the PostgreSQL name limit).
    pub fn schema(self, schema: impl Into<String>) -> AppDatabase { todo!() }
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
/// lock-table live check); `lock_entries_for_other_apps` 1,000; `cluster_cap` `Cap::Unlimited`.
#[derive(Debug, Clone)]
pub struct Cluster {
    stored_value_limit_bytes: u64,
}

impl Cluster {
    pub fn new() -> Cluster { todo!() }
    pub fn stored_value_limit_bytes(self, bytes: u64) -> Cluster { todo!() }
    pub fn repeat_records(self, keep: Duration) -> Cluster { todo!() }
    pub fn worker_snapshots(self, keep: Duration) -> Cluster { todo!() }
    pub fn incident_records(self, keep: Duration) -> Cluster { todo!() }
    pub fn batches_at_once(self, count: u32) -> Cluster { todo!() }
    pub fn lock_entries_for_other_apps(self, count: u32) -> Cluster { todo!() }
    pub fn cluster_cap(self, cap: Cap) -> Cluster { todo!() }
}

impl Default for Cluster {
    fn default() -> Cluster { todo!() }
}

/// The settings of a worker of an app with workflows. `wake_up_crash_limit` has no built-in value. Defaults:
/// `wake_up_time_limit` 60 s (max wall time of one wake-up); `wake_up_time_slice` 10 s (commit interval);
/// `linger` 2 s (wait for fast step completions before yielding seat).
#[derive(Debug, Clone)]
pub struct WorkflowPolicy {
    wake_up_crash_limit: u32,
}

impl WorkflowPolicy {
    pub fn new(wake_up_crash_limit: u32) -> WorkflowPolicy { todo!() }
    pub fn wake_up_time_limit(self, limit: Duration) -> WorkflowPolicy { todo!() }
    pub fn wake_up_time_slice(self, slice: Duration) -> WorkflowPolicy { todo!() }
    pub fn linger(self, linger: Duration) -> WorkflowPolicy { todo!() }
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
pub struct SharedAsyncProcesses {
    spec: SharedProcessSpec,
}

impl SharedAsyncProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedAsyncProcesses { todo!() }
    pub fn database_step_connections(self, per_process: u32) -> SharedAsyncProcesses { todo!() }
    pub fn recycle_after_count(self, attempts: u32) -> SharedAsyncProcesses { todo!() }
    pub fn recycle_above_memory_bytes(self, bytes: u64) -> SharedAsyncProcesses { todo!() }
}

/// The shared child processes of a worker with thread seats (blocking `fn` bodies). Defaults:
/// `database_step_connections` 0; no recycle.
#[derive(Debug, Clone)]
pub struct SharedThreadProcesses {
    spec: SharedProcessSpec,
}

impl SharedThreadProcesses {
    pub fn new(spec: SharedProcessSpec) -> SharedThreadProcesses { todo!() }
    pub fn database_step_connections(self, per_process: u32) -> SharedThreadProcesses { todo!() }
    pub fn recycle_after_count(self, attempts: u32) -> SharedThreadProcesses { todo!() }
    pub fn recycle_above_memory_bytes(self, bytes: u64) -> SharedThreadProcesses { todo!() }
}

/// The isolated child processes of a worker: one child process per attempt or wake-up. Default: no recycle.
#[derive(Debug, Clone)]
pub struct IsolatedProcesses {
    count: u32,
}

impl IsolatedProcesses {
    pub fn new(count: u32) -> IsolatedProcesses { todo!() }
    pub fn recycle_after_count(self, attempts: u32) -> IsolatedProcesses { todo!() }
    pub fn recycle_above_memory_bytes(self, bytes: u64) -> IsolatedProcesses { todo!() }
}

/// A function that runs once in each new child process before any work, within `max_duration` (a panic or timeout
/// prevents the child from taking work).
#[derive(Debug, Clone)]
pub struct ChildProcessStart {
    max_duration: Duration,
}

impl ChildProcessStart {
    pub fn new(function: impl Fn() + Send + Sync + 'static, max_duration: Duration) -> ChildProcessStart { todo!() }
}

/// A worker profile: what this process runs when `serve` is called. Defaults: [`Cluster`] defaults; `claim_lease` 60 s;
/// `beat_interval` 30 s; `self_stop_after` 120 s (stop if DB beats fail this long); `liveness_margin` 30 s (extra
/// margin before peers declare dead); `shutdown_wait_limit` 300 s; no prefetch; no child process start. A worker needs
/// at least one group of child processes; an app with workflows gives `workflows` (`WorkflowPolicyMissing`).
#[derive(Debug, Clone)]
pub struct Worker {
    name: String,
}

impl Worker {
    pub fn new(name: impl Into<String>) -> Worker { todo!() }
    pub fn shared_async(self, processes: SharedAsyncProcesses) -> Worker { todo!() }
    pub fn shared_thread(self, processes: SharedThreadProcesses) -> Worker { todo!() }
    pub fn isolated(self, processes: IsolatedProcesses) -> Worker { todo!() }
    pub fn workflows(self, policy: WorkflowPolicy) -> Worker { todo!() }
    /// Attempts claimed ahead (never with a cluster cap).
    pub fn prefetch_buffer(self, attempts: u32) -> Worker { todo!() }
    pub fn child_process_start(self, start: ChildProcessStart) -> Worker { todo!() }
    pub fn cluster(self, cluster: Cluster) -> Worker { todo!() }
    pub fn claim_lease(self, lease: Duration) -> Worker { todo!() }
    pub fn beat_interval(self, interval: Duration) -> Worker { todo!() }
    pub fn self_stop_after(self, after: Duration) -> Worker { todo!() }
    pub fn liveness_margin(self, margin: Duration) -> Worker { todo!() }
    pub fn shutdown_wait_limit(self, limit: Duration) -> Worker { todo!() }
}

/// The scheduler of this process. Several schedulers never fire a fire time twice. Default: `check_interval` 1 s.
#[derive(Debug, Clone)]
pub struct Scheduler {
    check_interval: Duration,
}

impl Scheduler {
    pub fn new() -> Scheduler { todo!() }
    pub fn check_interval(self, interval: Duration) -> Scheduler { todo!() }
}

impl Default for Scheduler {
    fn default() -> Scheduler { todo!() }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Text,
    Json,
}

/// Logs, metrics and traces. Defaults: text logs, no Prometheus metrics HTTP endpoint (`metrics_port` binds one), no trace export.
#[derive(Debug, Clone)]
pub struct Telemetry {
    logs: LogFormat,
}

impl Telemetry {
    pub fn new() -> Telemetry { todo!() }
    pub fn logs(self, format: LogFormat) -> Telemetry { todo!() }
    pub fn metrics_port(self, port: u16) -> Telemetry { todo!() }
    pub fn otlp_trace_endpoint(self, endpoint: impl Into<String>) -> Telemetry { todo!() }
}

impl Default for Telemetry {
    fn default() -> Telemetry { todo!() }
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

/// What the codec knows of one value: its role and the root of its run tree (one key per tree: erasure of a tree is one
/// key destroyed). Three values use a synthetic root id instead: a `StoredScheduleInput` (the schedule's id, before any
/// run exists), and the `SignalPayload` and `MatchKeyText` of a signal or signal-or-start held in a caller transaction
/// (the call's id, until the relay delivers it and encodes it again for the receiving run's tree; a destroyed key at that
/// decode answers the call `ValueErased`).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CodecContext {
    pub role: CodecRole,
    pub root: RunId,
}

/// A value codec (encryption, compression). `decode` returns `None` for a value whose key was destroyed (`ValueErased`);
/// codec failures/panics refuse `DeployError(ValueCodecRefused)`. Every process of the app declares the same codec.
pub trait ValueCodec: Send + Sync + 'static {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8>;
    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>>;
}

/// The configuration of a client: the database, and what `serve` runs (no worker: a sender-only process). Defaults:
/// no scheduler, no app database, the [`Telemetry`] defaults, no value codec, sends and starts allowed.
pub struct Config {
    database: Database,
}

impl Config {
    pub fn new(database: Database) -> Config { todo!() }
    pub fn worker(self, worker: Worker) -> Config { todo!() }
    pub fn scheduler(self, scheduler: Scheduler) -> Config { todo!() }
    pub fn app_database(self, database: AppDatabase) -> Config { todo!() }
    pub fn telemetry(self, telemetry: Telemetry) -> Config { todo!() }
    pub fn value_codec(self, codec: impl ValueCodec) -> Config { todo!() }
    /// Refuses `send`, `send_keyed`, `start`, `start_keyed`, `send_batch`, `start_batch`, `signal_or_start`, `rerun`,
    /// and `rerun_keyed` with `SendsAndStartsTurnedOff`, for a rolling deploy.
    pub fn refuse_sends_and_starts(self) -> Config { todo!() }
}

/// Closed list of configuration, static-check, and live-check problem codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckProblemCode {
    NodeIdRepeated,
    NodeIdInvalid,
    NodeInputTypeMismatch,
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
    GraphBuilderReadsClock,
    GraphBuilderRaisedOnCheckInput,
    BuilderBranchNotRunByCheckInputs,
    SinkNodeNotInEndJoin,
    OutputNodeNotRequiredByEndJoin,
    RunLimitKeyOfAnotherInput,
    RunLimitWaitCycle,
    LimitedWorkflowWithoutDeadline,
    SignalNameReserved,
    SignalReplyOnGraph,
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
    AppCallInsideWorkerChildProcess,
    ExecutionModeNotSupportedByClient,
    BlockingDurableBodyNeedsPanicUnwind,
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
    DefinitionNotListed,
    InlineStepTimeoutNotBelowWakeUpTimeLimit,
    InlineStepOfLimitedTask,
    DatabaseStepConnectionsAbovePoolSize,
    DurableBodyReadsEnvironment,
    DurableBodyReadsFile,
    DurableBodyUnorderedIteration,
    DurableBodyConcurrencyPrimitive,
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
    SignalPayloadIsEndRequest,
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
    pub const fn as_text(self) -> &'static str { "" }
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
pub fn check(definitions: &Definitions) -> Result<CheckPassed, InvalidConfig> { todo!() }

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
    fn execute(&mut self, statement: &str, params: &[&str]) -> impl Future<Output = Result<u64, CallerStatementError>> + Send;
    /// Runs a query and returns rows of column text values (`None` for SQL NULL).
    fn query(&mut self, statement: &str, params: &[&str]) -> impl Future<Output = Result<Vec<Vec<Option<String>>>, CallerStatementError>> + Send;
}

/// A deferred call written in a caller's transaction and applied after commit; `call_answer(&call)` reads its answer (`S`).
#[derive(Debug, Clone)]
pub struct DeferredCall<S> {
    id: String,
    answer: PhantomData<fn() -> S>,
}

impl<S> DeferredCall<S> {
    pub fn to_text(&self) -> String { todo!() }
}

impl DeferredCall<EncodedValue> {
    /// Reads a stored deferred call, its answer left encoded.
    pub fn parse(text: &str) -> Result<DeferredCall<EncodedValue>, InvalidCall> { todo!() }
}

/// One item of a batch: a call, with an idempotency key or none.
#[derive(Debug)]
pub struct BatchItem<C> {
    call: C,
    key: Option<Once>,
}

impl<C> BatchItem<C> {
    pub fn new(call: C) -> BatchItem<C> { todo!() }
    pub fn keyed(call: C, key: Once) -> BatchItem<C> { todo!() }
}

/// A task batch in a horsies-database caller transaction: written inline (no keyed item), or deferred (any keyed item).
#[derive(Debug, Clone)]
pub enum TransactionBatch<S> {
    Written(BatchSent<S>),
    Deferred(DeferredCall<BatchSent<S>>),
}

/// The caller's own transaction on the horsies database. Unkeyed `send`, unkeyed `rerun` (task or workflow), and
/// unkeyed `send_batch` are written inline; every `start`, every keyed call, `signal`, `signal_or_start`, and
/// `start_batch` are deferred (`DeferredCall`, applied after commit). A deferred `signal` finds its target run when the
/// relay applies it, so a signal to a run that the same transaction starts is delivered after the commit. Nothing is
/// written when the caller rolls back.
#[derive(Debug)]
pub struct CallerTransaction<'c, C: CallerConnection> {
    connection: &'c mut C,
}

impl<'c, C: CallerConnection> CallerTransaction<'c, C> {
    /// Mutable access to the underlying driver connection inside this open transaction.
    pub fn connection(&mut self) -> &mut C { self.connection }
    pub async fn send<In: Value, T: Value, E: HorsiesError>(&mut self, call: TaskCall<In, T, E>) -> Result<Sent<TaskRunRef<In, T, E>>, TransactionCallError> { todo!() }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(&mut self, call: TaskCall<In, T, E>, key: Once) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(&mut self, call: WorkflowCall<In, T, E>) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(&mut self, call: WorkflowCall<In, T, E>, key: Once) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(&mut self, run: &WorkflowRunRef<In, T, E>, signal: SignalCall<P, R>) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> { todo!() }
    pub async fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(&mut self, call: WorkflowCall<In, T, E>, key: Once, signal: SignalCall<P, R>) -> Result<DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>, TransactionCallError> { todo!() }
    /// Unkeyed rerun of a task or workflow run (written inline on the horsies database).
    pub async fn rerun<R: RunRef>(&mut self, source: &R, reason: &str) -> Result<R::TransactionRerun, R::TransactionRerunError> { todo!() }
    /// Keyed rerun of a task or workflow run (deferred; check outcome with `call_answer`).
    pub async fn rerun_keyed<R: RunRef>(&mut self, source: &R, key: Once, reason: &str) -> Result<DeferredCall<R::Rerun>, TransactionCallError> { todo!() }
    /// Batch of 1 to 1,000 task sends (inline if no item has a key; deferred if any item is keyed).
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(&mut self, items: Vec<BatchItem<TaskCall<In, T, E>>>) -> Result<TransactionBatch<Sent<TaskRunRef<In, T, E>>>, TransactionBatchError> { todo!() }
    /// Batch of 1 to 1,000 workflow starts (always deferred).
    pub async fn start_batch<In: Value, T: Value, E: HorsiesError>(&mut self, items: Vec<BatchItem<WorkflowCall<In, T, E>>>) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError> { todo!() }
}

/// The caller's own transaction on a separate [`AppDatabase`] (`transaction_in`). Every call writes to that database's
/// outbox table and returns a [`DeferredCall`] relayed to horsies after commit. Nothing is written on rollback.
#[derive(Debug)]
pub struct OutboxTransaction<'c, C: CallerConnection> {
    connection: &'c mut C,
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    /// Mutable access to the underlying driver connection inside this open transaction.
    pub fn connection(&mut self) -> &mut C { self.connection }
    pub async fn send<In: Value, T: Value, E: HorsiesError>(&mut self, call: TaskCall<In, T, E>) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(&mut self, call: TaskCall<In, T, E>, key: Once) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(&mut self, call: WorkflowCall<In, T, E>) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(&mut self, call: WorkflowCall<In, T, E>, key: Once) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> { todo!() }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(&mut self, run: &WorkflowRunRef<In, T, E>, signal: SignalCall<P, R>) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> { todo!() }
    pub async fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(&mut self, call: WorkflowCall<In, T, E>, key: Once, signal: SignalCall<P, R>) -> Result<DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>, TransactionCallError> { todo!() }
    pub async fn rerun<R: RunRef>(&mut self, source: &R, reason: &str) -> Result<DeferredCall<R::Rerun>, TransactionCallError> { todo!() }
    pub async fn rerun_keyed<R: RunRef>(&mut self, source: &R, key: Once, reason: &str) -> Result<DeferredCall<R::Rerun>, TransactionCallError> { todo!() }
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(&mut self, items: Vec<BatchItem<TaskCall<In, T, E>>>) -> Result<DeferredCall<BatchSent<Sent<TaskRunRef<In, T, E>>>>, TransactionBatchError> { todo!() }
    pub async fn start_batch<In: Value, T: Value, E: HorsiesError>(&mut self, items: Vec<BatchItem<WorkflowCall<In, T, E>>>) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError> { todo!() }
}

// ---------------------------------------------------------------------------------------------------------------------
// Sub-surfaces
// ---------------------------------------------------------------------------------------------------------------------

/// A filter of `ops().list_runs`: one named list, narrowed by its optional builders.
#[derive(Debug, Clone)]
pub struct RunFilter {
    list: u8,
}

impl RunFilter {
    /// Open and non-completed task runs (completed task runs are not indexed for listing; read them from the feed).
    /// Accepts `definition`, `name`, `task_state` (open states), `end` (non-completed ends), and `before`.
    pub fn task_runs() -> RunFilter { todo!() }
    /// Workflow runs. Accepts `definition`, `name`, `workflow_state`, `end`, and `before`.
    pub fn workflow_runs() -> RunFilter { todo!() }
    /// Quarantined workflow runs across all versions. Accepts `definition`, `name`, `reasons`, and `before`.
    pub fn quarantined() -> RunFilter { todo!() }
    /// Non-completed, non-step task runs. Accepts `definition`, `name`, `end` (non-completed), and `before`.
    pub fn not_completed_task_runs() -> RunFilter { todo!() }
    /// Non-completed workflow runs. Accepts `definition`, `name`, `end` (non-completed), and `before`.
    pub fn not_completed_workflow_runs() -> RunFilter { todo!() }
    /// Claimed and running task runs (bounded scan of at most 10,000 open entries per page; check `RunPage::scan_limit_reached` and continue while `next_page` is `Some`).
    pub fn live_task_runs() -> RunFilter { todo!() }
    pub fn children_of<In, T, E>(run: &WorkflowRunRef<In, T, E>) -> RunFilter { todo!() }
    pub fn steps_of<In, T, E>(run: &WorkflowRunRef<In, T, E>) -> RunFilter { todo!() }
    pub fn reruns_of<R: RunRef>(run: &R) -> RunFilter { todo!() }
    /// Only runs of this exact definition (for workflows, this version only).
    pub fn definition<R>(self, definition: DefinitionRef<R>) -> RunFilter { todo!() }
    /// Only runs of this registered task or workflow name (across all versions for workflows; refuses `InvalidCall(NameInvalid)` on bad text).
    pub fn name(self, name: &str) -> RunFilter { todo!() }
    /// Applies to `task_runs` (open states only).
    pub fn task_state(self, state: TaskRunStateCode) -> RunFilter { todo!() }
    /// Applies to `workflow_runs`.
    pub fn workflow_state(self, state: WorkflowRunStateCode) -> RunFilter { todo!() }
    /// Applies to `workflow_runs`, `not_completed_workflow_runs`, `task_runs` (non-completed ends only), and `not_completed_task_runs`.
    pub fn end(self, end: RunEndKind) -> RunFilter { todo!() }
    /// Applies to `quarantined`.
    pub fn reasons(self, reasons: &[QuarantineReason]) -> RunFilter { todo!() }
    /// Only runs whose ordered timestamp is before `at` (a stable cutoff for pagination loops).
    pub fn before(self, at: DateTime<Utc>) -> RunFilter { todo!() }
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
    client: (),
}

impl Schedules {
    /// Creates a runtime-managed schedule. `catch_up`: >= 1. `deadline_after` (> 0, no maximum) and `priority` (1 to 100) apply to task targets only.
    pub async fn create(&self, name: &str, target: impl ScheduleTarget, pattern: SchedulePattern, timezone: Tz, catch_up: u32, retention: Retention, deadline_after: Option<Duration>, priority: Option<u8>, reason: &str) -> Result<ScheduleCreated, ScheduleCreateError> { todo!() }
    /// Updates a runtime-managed schedule (`ScheduleOwner::Data`).
    pub async fn change(&self, name: &str, target: impl ScheduleTarget, pattern: SchedulePattern, timezone: Tz, catch_up: u32, retention: Retention, deadline_after: Option<Duration>, priority: Option<u8>, reason: &str) -> Result<CommandApplied, ScheduleChangeError> { todo!() }
    pub async fn remove(&self, name: &str, reason: &str) -> Result<CommandApplied, ScheduleChangeError> { todo!() }
    pub async fn pause(&self, name: &str, reason: &str) -> Result<CommandApplied, SchedulePauseError> { todo!() }
    pub async fn resume(&self, name: &str, reason: &str) -> Result<CommandApplied, SchedulePauseError> { todo!() }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run (`already_fired: true` if already fired).
    pub async fn fire(&self, name: &str, fire_time: DateTime<Utc>, reason: &str) -> Result<FiredRun, ScheduleFireError> { todo!() }
    pub async fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadError> { todo!() }
    /// Fire history of a schedule, optionally bounded to `[from, to]`.
    pub async fn fires(&self, name: &str, from: Option<DateTime<Utc>>, to: Option<DateTime<Utc>>, page: PageRequest) -> Result<Page<Fire>, ScheduleReadError> { todo!() }
}

/// Queues at run time.
#[derive(Debug)]
pub struct Queues {
    client: (),
}

impl Queues {
    pub async fn state(&self, name: &str) -> Result<QueueState, InfrastructureRefusal> { todo!() }
    pub async fn pause(&self, name: &str, reason: &str) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> { todo!() }
    pub async fn resume(&self, name: &str, reason: &str) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> { todo!() }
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
    client: (),
}

impl Limits {
    pub async fn set_max_open(&self, name: &str, max_open: u32, reason: &str) -> Result<MaxOpenChanged, OperatorCommandError<MaxOpenChanged>> { todo!() }
    pub async fn state(&self, name: &str) -> Result<RunLimitState, InfrastructureRefusal> { todo!() }
    /// Runs holding or waiting for places of `name`, filtered by `key` and optional `role` (`HoldsPlace` / `WaitsForPlace`).
    /// Refuses `InvalidCall` (field `key`) with `RunLimitHasNoKeyField` for `Text` or `Int` on a limit that is not keyed
    /// by an input field, and with `RunLimitNotKeyedByCreatingRun` for `CreatingRun` or `CreatedByNoRun` on a limit that
    /// is not keyed by the creating run.
    pub async fn list_runs(&self, name: &str, key: LimitKey<'_>, role: Option<LimitRole>, page: PageRequest) -> Result<RunPage, InfrastructureRefusal> { todo!() }
}

/// The event feed: every run event in transaction order, for registered readers.
#[derive(Debug)]
pub struct Feed {
    client: (),
}

impl Feed {
    /// Registers a feed reader. A `FeedStart::At` position that is out of range refuses `InvalidCall`
    /// (`FeedStartPositionOutOfRange`). Retention keeps unread events up to `max_lag` (>= 1 minute, no maximum), after which retention may drop them and `read` returns `FeedGap`.
    pub async fn register(&self, name: &str, start: FeedStart, max_lag: Duration) -> Result<FeedReaderRegistered, FeedError> { todo!() }
    pub async fn unregister(&self, name: &str) -> Result<FeedReaderRemoved, FeedError> { todo!() }
    /// Reads at most 1,000 events after `after`, in feed order, advancing the reader's acknowledged position to `after`.
    /// Every event has its own position: a reader that saves the position of an event and crashes passes it as `after`
    /// and resumes at the next event, with no event lost or repeated.
    pub async fn read(&self, name: &str, after: &FeedPosition, max_wait: Duration) -> Result<FeedRead, FeedReadError> { todo!() }
    pub async fn current_position(&self) -> Result<FeedPosition, ServiceRefusal> { todo!() }
}

/// A mountable web UI: live state and history, and the commands when `allow_commands` is true.
#[derive(Debug)]
pub struct WebUi {
    allow_commands: bool,
}

impl WebUi {
    /// Handles one HTTP request (`method`, `path`) and returns `(status_code, body)`.
    pub async fn handle(&self, method: &str, path: &str) -> (u16, String) { todo!() }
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
}

/// Live runs of one version that stopped at the same 1-based `step` for the same `reason`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayCouldNotTestGroup {
    pub workflow_name: String,
    pub workflow_version: u16,
    pub step: u32,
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
    pub fn clean(&self) -> bool { todo!() }
}

/// Operator, monitoring and deploy calls.
#[derive(Debug)]
pub struct Ops {
    client: (),
}

impl Ops {
    pub async fn list_runs(&self, filter: RunFilter, page: PageRequest) -> Result<RunPage, InfrastructureRefusal> { todo!() }
    /// Cluster health checks and live worker snapshots (bounded by registered workers and checks).
    pub async fn health(&self) -> Result<HealthReport, ServiceRefusal> { todo!() }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub async fn drain_worker(&self, worker: &WorkerId, reason: &str) -> Result<CommandApplied, DrainError> { todo!() }
    /// Registered metadata for workflow `name` (all versions when `version` is `None`, or one specific version).
    pub async fn registered_workflow(&self, name: &str, version: Option<u16>) -> Result<RegisteredWorkflow, InfrastructureRefusal> { todo!() }
    pub async fn database_time(&self) -> Result<DateTime<Utc>, ServiceRefusal> { todo!() }
    /// The checks of `horsies check --live`: this build against the live database.
    pub async fn check_live(&self) -> Result<LiveCheck, ServiceRefusal> { todo!() }
    /// Runs this build's durable function code against the records of its live runs, with no side effect. `max_runs`: 1 to 1,000,000.
    pub async fn replay_test(&self, max_runs: u32) -> Result<ReplayReport, InfrastructureRefusal> { todo!() }
    /// Calls `handler` in this worker process for each event that this worker writes (best-effort local telemetry;
    /// requires a configured `Worker`; use `feed` for durable consumption).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) { todo!() }
    pub fn web_ui(&self, allow_commands: bool) -> WebUi { todo!() }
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
    schedules: Schedules,
    queues: Queues,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

impl Client {
    /// Checks the configuration and the definitions, with no I/O. It parses the database settings and reads no file
    /// (`DatabaseConnectionSettingsUnreadable` shows at the first connect).
    pub fn create(definitions: Definitions, config: Config) -> Result<Client, InvalidConfig> { todo!() }
    pub async fn close(self) { todo!() }
    pub fn schedules(&self) -> &Schedules { &self.schedules }
    pub fn queues(&self) -> &Queues { &self.queues }
    pub fn limits(&self) -> &Limits { &self.limits }
    pub fn feed(&self) -> &Feed { &self.feed }
    pub fn ops(&self) -> &Ops { &self.ops }
    /// Sends one task run.
    pub async fn send<In: Value, T: Value, E: HorsiesError>(&self, call: TaskCall<In, T, E>) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<Sent<TaskRunRef<In, T, E>>>> { todo!() }
    /// Sends one task run guarded by an idempotency key.
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(&self, call: TaskCall<In, T, E>, key: Once) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedSendError<Sent<TaskRunRef<In, T, E>>>> { todo!() }
    /// Starts one workflow run.
    pub async fn start<In: Value, T: Value, E: HorsiesError>(&self, call: WorkflowCall<In, T, E>) -> Result<Started<WorkflowRunRef<In, T, E>>, SendError<Started<WorkflowRunRef<In, T, E>>>> { todo!() }
    /// Starts one workflow run guarded by an idempotency key.
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(&self, call: WorkflowCall<In, T, E>, key: Once) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedSendError<Started<WorkflowRunRef<In, T, E>>>> { todo!() }
    /// Sends a batch of 1 to 1,000 task runs atomically.
    pub async fn send_batch<In: Value, T: Value, E: HorsiesError>(&self, items: Vec<BatchItem<TaskCall<In, T, E>>>) -> Result<BatchSent<Sent<TaskRunRef<In, T, E>>>, BatchError<BatchSent<Sent<TaskRunRef<In, T, E>>>>> { todo!() }
    /// Starts a batch of 1 to 1,000 workflow runs atomically.
    pub async fn start_batch<In: Value, T: Value, E: HorsiesError>(&self, items: Vec<BatchItem<WorkflowCall<In, T, E>>>) -> Result<BatchSent<Started<WorkflowRunRef<In, T, E>>>, BatchError<BatchSent<Started<WorkflowRunRef<In, T, E>>>>> { todo!() }
    /// Sends a signal to an open workflow run.
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(&self, run: &WorkflowRunRef<In, T, E>, signal: SignalCall<P, R>) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> { todo!() }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction.
    pub async fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(&self, call: WorkflowCall<In, T, E>, key: Once, signal: SignalCall<P, R>) -> Result<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>, SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>> { todo!() }
    /// Starts a new run from the input of a failed, cancelled, or deadline-passed run (`Origin::RerunOf`). A task rerun keeps
    /// the run limit of the task: an input-field limit keeps the source run's key; a per-creating-run limit counts the
    /// rerun's issuer, so a rerun issued by an app or an operator is created by no run (`LimitKey::CreatedByNoRun`).
    pub async fn rerun<R: RunRef>(&self, source: &R, reason: &str) -> Result<R::Rerun, R::RerunError> { todo!() }
    pub async fn rerun_keyed<R: RunRef>(&self, source: &R, key: Once, reason: &str) -> Result<R::Rerun, R::KeyedRerunError> { todo!() }
    /// Repairs a lost reply: finds the record of the first call, or applies the exact request now.
    pub async fn repeat<S>(&self, lost: OutcomeUnknown<S>) -> Result<Repaired<S>, RepeatError<S>> { todo!() }
    /// The run that an idempotency key of `definition` names now (`None`: no key row: never used, or expired).
    pub async fn run_for_key<R>(&self, definition: DefinitionRef<R>, key: &str) -> Result<Option<KeyedRun<R>>, InfrastructureRefusal> { todo!() }
    /// Wraps the caller's connection to the horsies database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(&self, connection: &'c mut C) -> CallerTransaction<'c, C> { todo!() }
    /// Wraps the caller's connection to the separate app database `app_database` (every call is deferred in its outbox). No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(&self, connection: &'c mut C, app_database: &str) -> OutboxTransaction<'c, C> { todo!() }
    /// Reads the answer of a deferred call after the caller's commit.
    pub async fn call_answer<S>(&self, call: &DeferredCall<S>) -> Result<CallAnswer<S>, CallAnswerError> { todo!() }
    /// Waits until the run ends, up to `max_wait`. A pause is not an end.
    pub async fn wait<R: RunRef>(&self, run: &R, max_wait: Duration) -> Result<R::Value, R::WaitError> { todo!() }
    /// Returns a workflow run's current state immediately with its change token (for a subsequent `wait_change_after`).
    /// A task run has no state wait: wait for its end (`wait`), a published value or its output.
    pub async fn wait_change<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, max_wait: Duration) -> Result<Seen<WorkflowRunState>, StateWaitError<WorkflowRunStateCode>> { todo!() }
    /// Waits up to `max_wait` for the next state change of a workflow run after `after`.
    pub async fn wait_change_after<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, after: &ChangeToken, max_wait: Duration) -> Result<Seen<WorkflowRunState>, ChangeWaitError<WorkflowRunStateCode>> { todo!() }
    /// Returns the latest published value immediately if one exists, or waits up to `max_wait` for the first publication.
    /// A run that has ended with no publish newer than the token answers `WaitTimedOut` with its ended state code at once.
    pub async fn wait_published<R: RunRef, V: Value>(&self, run: &R, value: PublishedValue<V>, max_wait: Duration) -> Result<Seen<V>, OutputWaitError<R::StateCode>> { todo!() }
    /// Waits up to `max_wait` for the next published value after `after`.
    pub async fn wait_published_after<R: RunRef, V: Value>(&self, run: &R, value: PublishedValue<V>, after: &ChangeToken, max_wait: Duration) -> Result<Seen<V>, ChangeWaitError<R::StateCode, ValueReadError>> { todo!() }
    /// Waits up to `max_wait` for the reply to a sent signal whose reply type crosses the wire.
    pub async fn wait_reply<R: Value>(&self, sent: &SignalSent<R>, max_wait: Duration) -> Result<R, ReplyWaitError> { todo!() }
    /// Waits for live output chunks after 1-based chunk number `after` (`0`: from the start). Chunk numbers continue
    /// increasing across retries of the task run.
    pub async fn wait_output<In, T, E>(&self, run: &TaskRunRef<In, T, E>, after: u32, max_wait: Duration) -> Result<OutputRead, OutputWaitError> { todo!() }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadRefusal> { todo!() }
    pub async fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, ValueReadError> { todo!() }
    /// The latest value that the run published under this name (`None`: none yet).
    pub async fn published<R: RunRef, V: Value>(&self, run: &R, value: PublishedValue<V>) -> Result<Option<V>, ValueReadError> { todo!() }
    /// Attempts of a task run, in attempt order (1 to 32,767 attempts).
    pub async fn attempts<In, T, E>(&self, run: &TaskRunRef<In, T, E>) -> Result<Vec<AttemptFacts>, ReadRefusal> { todo!() }
    pub async fn steps<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, page: PageRequest) -> Result<Page<StepFacts>, StepsReadError> { todo!() }
    /// One step read with the definition that it ran (`Task`, `BlockingTask`, `DatabaseStepTask`, `BlockingDatabaseStepTask`, `DurableFunction`, `BlockingDurableFunction`, or `Graph`).
    pub async fn step<In, T, E, R: RunRef>(&self, run: &WorkflowRunRef<In, T, E>, step: impl Into<StepAddress>, definition: DefinitionRef<R>) -> Result<StepState<R::StepOutcome>, StepReadError> { todo!() }
    /// The runs that the run end hooks started.
    pub async fn end_hooks<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>) -> Result<EndHooks, ReadRefusal> { todo!() }
    /// The runs that the end hooks of one step started (`step`: 1-based step number or graph node id).
    pub async fn step_end_hooks<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, step: impl Into<StepAddress>) -> Result<EndHooks, StepReadError<ReadRefusal>> { todo!() }
    /// The run's events with their times, in order (the feed gives positions; a history row has none).
    pub async fn history<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, page: PageRequest) -> Result<Page<(DateTime<Utc>, WorkflowRunEvent)>, ReadRefusal> { todo!() }
    /// Cancels a run. A workflow run cancels its open steps and child runs. A cancel of a workflow run that is
    /// quarantined while ending lifts the quarantine and keeps the run's intended end
    /// (`StateChangeCause::QuarantineLiftedByOperatorCancel`).
    pub async fn cancel<R: RunRef>(&self, run: &R, how: R::CancelHow, reason: &str) -> Result<CommandApplied, CommandError<CommandApplied, R::CancelRefusal>> { todo!() }
    pub async fn pause<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, reason: &str) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> { todo!() }
    pub async fn resume<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, reason: &str) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> { todo!() }
    /// Lets a quarantined run go on after its cause is fixed; `quarantine` names the quarantine that the fix answers.
    pub async fn unblock<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, quarantine: &QuarantineId, reason: &str) -> Result<CommandApplied, CommandError<CommandApplied, UnblockRefusal>> { todo!() }
    /// Ends the workflow run as `Failed` (`FailedByOperator`) and cancels open steps; `running_steps` controls running steps.
    pub async fn fail<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, running_steps: RunningSteps, reason: &str) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> { todo!() }
    /// Asks a durable function run to end (`window`: > 0, no maximum): its code decides; after `window` it ends cancelled. Graph runs refuse it.
    pub async fn request_end<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, window: Duration, reason: &str) -> Result<EndRequestRecorded, CommandError<EndRequestRecorded, RequestEndRefusal>> { todo!() }
    /// Moves an open durable function run to `version` (checked by replay); a refused move leaves the run unchanged, and existing refs stay valid for the same run id.
    pub async fn move_to_version<In, T, E>(&self, run: &WorkflowRunRef<In, T, E>, version: u16, reason: &str) -> Result<VersionMoveRecorded, CommandError<VersionMoveRecorded, VersionMoveRefusal>> { todo!() }
    /// Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or drain
    /// request. Refuses `InvalidCall(WorkerConfigMissing)` when no worker is configured. A start that the deployment
    /// cannot give is a `DeployError` whose code names the cause (the codes of the registry, the served queues, the
    /// placement of the worker and its children, and the session URL); a database fault that can clear is a
    /// `TransientError`.
    pub async fn serve(&self) -> Result<WorkerStopped, InfrastructureRefusal> { todo!() }
}
