# horsies API v10, Python projection: the exact outcomes of the calls of a caller transaction, and the answers of held calls.
# `horsies.sets` exports them.
# pyright: reportPrivateUsage=false
# `_SignalTarget` and `_RerunSource`: the shared parts of the outcomes, which no module exports.

from ._outcomes import (
    AlreadyRerun, AlreadySent, AlreadyStarted, BatchSent, BatchSentOnCommit, BatchStarted, BatchStartedOnCommit,
    CallNotCommitted, CallNotCommittedYet, CallNotYetApplied, HeldRerun, HeldKeyedRerun, HeldSend, HeldBatchSend,
    HeldKeyedBatchSend, HeldKeyedSend, HeldStart, HeldBatchStart, HeldKeyedBatchStart, HeldKeyedStart, KeyConflict,
    KeyedBatchSent, KeyedBatchStarted, MaybeBatchSent, MaybeBatchStarted, MaybeKeyedBatchSent, MaybeKeyedBatchStarted,
    MaybeKeyedRerun, MaybeKeyedSent, MaybeKeyedStarted, MaybeRerun, MaybeSent, MaybeSignaled,
    MaybeSignaledOrStarted, MaybeStarted, NotRead, NotRerun, NotSent, NotSignaled, NotSignaledOrStarted,
    NotStarted, Rerun, RerunHeld, RerunOnCommit, SendBatchHeld, SendHeld, Sent, SentOnCommit, SignalHeld,
    SignalOrStartHeld, Signaled, SignaledOpenRun, StartBatchHeld, StartHeld, Started, StartedOnCommit,
    StartedWithSignal, _RerunSource, _SignalTarget,
)
from ._reasons import (
    ApplyRefused, BatchItemKeyConflict, BatchItemRefused, BatchItemRunLimitFull, CallerTransactionFailed,
    DeployError, IdRangeClosed, InvalidCall, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding,
    OutcomeUnknowable, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded, RerunSourceIsChild,
    RunDroppedByRetention, RunDroppedOutsideRetention, RunLimitFull, RunNotFound, RunOfAnotherDefinition, SignalBufferFull,
    SignalDedupKeyConflict, TransientError, ValueErased,
)
from ._transaction_codes import (
    HeldAnswerDeploy, HeldAnswerInvalid, HeldAnswerTransient, OutboxCallCallerCause, OutboxCallDeploy,
    OutboxCallInvalid, TxRerunCallerCause, TxRerunDeploy, TxRerunInvalid, TxKeyedRerunCallerCause,
    TxKeyedRerunDeploy, TxKeyedRerunInvalid, TxBatchSendCallerCause, TxBatchSendDeploy, TxBatchSendInvalid,
    TxKeyedBatchSendCallerCause, TxKeyedBatchSendDeploy, TxKeyedBatchSendInvalid, TxSendCallerCause, TxSendDeploy,
    TxSendInvalid, TxKeyedSendCallerCause, TxKeyedSendDeploy, TxKeyedSendInvalid, TxSignalCallerCause,
    TxSignalDeploy, TxSignalInvalid, TxSignalOrStartCallerCause, TxSignalOrStartDeploy, TxSignalOrStartInvalid,
    TxBatchStartCallerCause, TxBatchStartDeploy, TxBatchStartInvalid, TxStartCallerCause, TxStartDeploy,
    TxStartInvalid, TxKeyedStartCallerCause, TxKeyedStartDeploy, TxKeyedStartInvalid,
)

# The answer of the apply of each held call (app.held_answer), beyond the pending answers.
type HeldSendAnswer[R] = (
    Sent[R] | NotSent[RunLimitFull] | NotSent[IdRangeClosed] | NotSent[ValueErased] | NotSent[ApplyRefused]
    | MaybeSent[R, OutcomeUnknowable]
)
type HeldKeyedSendAnswer[R] = (
    Sent[R] | AlreadySent[R] | KeyConflict[R] | NotSent[RunLimitFull] | NotSent[IdRangeClosed] | NotSent[ValueErased]
    | NotSent[ApplyRefused] | MaybeKeyedSent[R, OutcomeUnknowable]
)
type HeldBatchSendAnswer[R] = (
    BatchSent[R] | NotSent[BatchItemRunLimitFull] | NotSent[IdRangeClosed] | NotSent[ValueErased]
    | NotSent[ApplyRefused] | MaybeBatchSent[R, OutcomeUnknowable]
)
type HeldKeyedBatchSendAnswer[R] = (
    KeyedBatchSent[R] | NotSent[BatchItemKeyConflict] | NotSent[BatchItemRunLimitFull] | NotSent[IdRangeClosed]
    | NotSent[ValueErased] | NotSent[ApplyRefused] | MaybeKeyedBatchSent[R, OutcomeUnknowable]
)
type HeldStartAnswer[R] = (
    Started[R] | NotStarted[RunLimitFull] | NotStarted[IdRangeClosed] | NotStarted[ValueErased]
    | NotStarted[ApplyRefused] | MaybeStarted[R, OutcomeUnknowable]
)
type HeldKeyedStartAnswer[R] = (
    Started[R] | AlreadyStarted[R] | KeyConflict[R] | NotStarted[RunLimitFull] | NotStarted[IdRangeClosed] | NotStarted[ValueErased]
    | NotStarted[ApplyRefused] | MaybeKeyedStarted[R, OutcomeUnknowable]
)
type HeldBatchStartAnswer[R] = (
    BatchStarted[R] | NotStarted[BatchItemRunLimitFull] | NotStarted[IdRangeClosed] | NotStarted[ValueErased]
    | NotStarted[ApplyRefused] | MaybeBatchStarted[R, OutcomeUnknowable]
)
type HeldKeyedBatchStartAnswer[R] = (
    KeyedBatchStarted[R] | NotStarted[BatchItemKeyConflict] | NotStarted[BatchItemRunLimitFull] | NotStarted[IdRangeClosed]
    | NotStarted[ValueErased] | NotStarted[ApplyRefused] | MaybeKeyedBatchStarted[R, OutcomeUnknowable]
)
type HeldSignalAnswer[S] = (
    Signaled[S] | _SignalTarget | NotSignaled[ValueErased] | NotSignaled[ApplyRefused]
    | MaybeSignaled[S, OutcomeUnknowable]
)
type HeldSignalOrStartAnswer[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[IdRangeClosed]
    | NotSignaledOrStarted[ValueErased] | NotSignaledOrStarted[ApplyRefused]
    | MaybeSignaledOrStarted[R, S, OutcomeUnknowable]
)
type HeldRerunAnswer[R] = (
    Rerun[R] | NotRerun[RerunRefusedSourceCompleted] | NotRerun[RerunRefusedSourceNotEnded]
    | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull] | NotRerun[RunNotFound] | NotRerun[RunDroppedByRetention] | NotRerun[RunDroppedOutsideRetention]
    | NotRerun[RunOfAnotherDefinition] | NotRerun[IdRangeClosed] | NotRerun[ApplyRefused]
    | MaybeRerun[R, OutcomeUnknowable]
)
# A held rerun has one answer set for a task source and a workflow source (RerunSourceIsChild is decided at the
# apply, from the stored request).
type HeldKeyedRerunAnswer[R] = (
    Rerun[R] | AlreadyRerun[R] | KeyConflict[R] | NotRerun[RerunRefusedSourceCompleted] | NotRerun[RerunRefusedSourceNotEnded]
    | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull] | NotRerun[RunNotFound] | NotRerun[RunDroppedByRetention]
    | NotRerun[RunDroppedOutsideRetention]
    | NotRerun[RunOfAnotherDefinition] | NotRerun[IdRangeClosed] | NotRerun[ApplyRefused]
    | NotRerun[ValueErased] | MaybeKeyedRerun[R, OutcomeUnknowable]
)

type HeldAnswerOutcome[A] = (
    A | CallNotCommittedYet | CallNotYetApplied | CallNotCommitted | NotRead[InvalidCall[HeldAnswerInvalid]]
    | NotRead[DeployError[HeldAnswerDeploy]] | NotRead[TransientError[HeldAnswerTransient]]
)

# The caller transaction on the horsies database
type TxSendOutcome[R] = (
    SentOnCommit[R] | NotSent[CallerTransactionFailed[TxSendCallerCause]] | NotSent[InvalidCall[TxSendInvalid]]
    | NotSent[DeployError[TxSendDeploy]]
)
type TxKeyedSendOutcome[R] = (
    SendHeld[R, HeldKeyedSend[R]] | NotSent[CallerTransactionFailed[TxKeyedSendCallerCause]]
    | NotSent[InvalidCall[TxKeyedSendInvalid]] | NotSent[DeployError[TxKeyedSendDeploy]]
)
type TxBatchSendOutcome[R] = (
    BatchSentOnCommit[R] | NotSent[BatchItemRefused] | NotSent[CallerTransactionFailed[TxBatchSendCallerCause]]
    | NotSent[InvalidCall[TxBatchSendInvalid]] | NotSent[DeployError[TxBatchSendDeploy]]
)
type TxKeyedBatchSendOutcome[R] = (
    SendBatchHeld[R, HeldKeyedBatchSend[R]] | NotSent[BatchItemRefused]
    | NotSent[CallerTransactionFailed[TxKeyedBatchSendCallerCause]] | NotSent[InvalidCall[TxKeyedBatchSendInvalid]]
    | NotSent[DeployError[TxKeyedBatchSendDeploy]]
)
type TxStartOutcome[R] = (
    StartedOnCommit[R] | NotStarted[CallerTransactionFailed[TxStartCallerCause]]
    | NotStarted[InvalidCall[TxStartInvalid]] | NotStarted[DeployError[TxStartDeploy]]
)
type TxKeyedStartOutcome[R] = (
    StartHeld[R, HeldKeyedStart[R]] | NotStarted[CallerTransactionFailed[TxKeyedStartCallerCause]]
    | NotStarted[InvalidCall[TxKeyedStartInvalid]] | NotStarted[DeployError[TxKeyedStartDeploy]]
)
type TxBatchStartOutcome[R] = (
    BatchStartedOnCommit[R] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[TxBatchStartCallerCause]] | NotStarted[InvalidCall[TxBatchStartInvalid]]
    | NotStarted[DeployError[TxBatchStartDeploy]]
)
type TxKeyedBatchStartOutcome[R] = (
    StartBatchHeld[R, HeldKeyedBatchStart[R]] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[TxBatchStartCallerCause]] | NotStarted[InvalidCall[TxBatchStartInvalid]]
    | NotStarted[DeployError[TxBatchStartDeploy]]
)
type TxSignalOutcome[S] = (
    SignalHeld[S] | NotSignaled[CallerTransactionFailed[TxSignalCallerCause]]
    | NotSignaled[InvalidCall[TxSignalInvalid]] | NotSignaled[DeployError[TxSignalDeploy]]
)
type TxSignalOrStartOutcome[R, S] = (
    SignalOrStartHeld[R, S]
    | NotSignaledOrStarted[CallerTransactionFailed[TxSignalOrStartCallerCause]]
    | NotSignaledOrStarted[InvalidCall[TxSignalOrStartInvalid]] | NotSignaledOrStarted[DeployError[TxSignalOrStartDeploy]]
)
type TxTaskRerunOutcome[R] = (
    RerunOnCommit[R] | _RerunSource | NotRerun[CallerTransactionFailed[TxRerunCallerCause]]
    | NotRerun[InvalidCall[TxRerunInvalid]] | NotRerun[DeployError[TxRerunDeploy]]
)
type TxWorkflowRerunOutcome[R] = (
    RerunOnCommit[R] | _RerunSource | NotRerun[RerunSourceIsChild] | NotRerun[CallerTransactionFailed[TxRerunCallerCause]]
    | NotRerun[InvalidCall[TxRerunInvalid]] | NotRerun[DeployError[TxRerunDeploy]]
)
type TxKeyedRerunOutcome[R] = (
    RerunHeld[R, HeldKeyedRerun[R]] | _RerunSource | NotRerun[RerunSourceIsChild]
    | NotRerun[CallerTransactionFailed[TxKeyedRerunCallerCause]] | NotRerun[InvalidCall[TxKeyedRerunInvalid]]
    | NotRerun[DeployError[TxKeyedRerunDeploy]]
)

# The caller transaction on a separate app database: every call is held
type OutboxSendOutcome[R] = (
    SendHeld[R, HeldSend[R]] | NotSent[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotSent[InvalidCall[OutboxCallInvalid]] | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxKeyedSendOutcome[R] = (
    SendHeld[R, HeldKeyedSend[R]] | NotSent[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotSent[InvalidCall[OutboxCallInvalid]] | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxBatchSendOutcome[R] = (
    SendBatchHeld[R, HeldBatchSend[R]] | NotSent[BatchItemRefused]
    | NotSent[CallerTransactionFailed[OutboxCallCallerCause]] | NotSent[InvalidCall[OutboxCallInvalid]]
    | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxKeyedBatchSendOutcome[R] = (
    SendBatchHeld[R, HeldKeyedBatchSend[R]] | NotSent[BatchItemRefused]
    | NotSent[CallerTransactionFailed[OutboxCallCallerCause]] | NotSent[InvalidCall[OutboxCallInvalid]]
    | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxStartOutcome[R] = (
    StartHeld[R, HeldStart[R]] | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotStarted[InvalidCall[OutboxCallInvalid]] | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxKeyedStartOutcome[R] = (
    StartHeld[R, HeldKeyedStart[R]] | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotStarted[InvalidCall[OutboxCallInvalid]] | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxBatchStartOutcome[R] = (
    StartBatchHeld[R, HeldBatchStart[R]] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]] | NotStarted[InvalidCall[OutboxCallInvalid]]
    | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxKeyedBatchStartOutcome[R] = (
    StartBatchHeld[R, HeldKeyedBatchStart[R]] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]] | NotStarted[InvalidCall[OutboxCallInvalid]]
    | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxSignalOutcome[S] = (
    SignalHeld[S] | NotSignaled[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotSignaled[InvalidCall[OutboxCallInvalid]] | NotSignaled[DeployError[OutboxCallDeploy]]
)
type OutboxSignalOrStartOutcome[R, S] = (
    SignalOrStartHeld[R, S]
    | NotSignaledOrStarted[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotSignaledOrStarted[InvalidCall[OutboxCallInvalid]] | NotSignaledOrStarted[DeployError[OutboxCallDeploy]]
)
type OutboxRerunOutcome[R] = (
    RerunHeld[R, HeldRerun[R]] | NotRerun[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotRerun[InvalidCall[OutboxCallInvalid]] | NotRerun[DeployError[OutboxCallDeploy]]
)
type OutboxKeyedRerunOutcome[R] = (
    RerunHeld[R, HeldKeyedRerun[R]] | NotRerun[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotRerun[InvalidCall[OutboxCallInvalid]] | NotRerun[DeployError[OutboxCallDeploy]]
)
