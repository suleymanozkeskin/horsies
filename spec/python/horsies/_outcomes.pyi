# horsies API v10, Python projection: the outcome of every call, as a value. No call raises (only HorsiesDefect).
# - One set of names per verb. A write has three facts: it happened, it did not happen (`Not...`, nothing was written
#   and nothing will be), it may have happened (`Maybe...`). `Maybe...` is never a kind of `Not...`.
# - No class is a base of two outcomes, and no outcome is a `Reason`. Each outcome class is final.
# - Each `Not...` outcome is generic over its reason, and a call lists one member per reason, so the type checker
#   proves a `match` that names one reason. A coded reason carries the exact codes of its call (`_codes.pyi`).
# - Each type parameter has a default: `NotSent` alone means "NotSent with any reason".
# - A call that can only work or fail gives `Ok(value)` or `Err(reason)`.

from datetime import datetime
from typing import Never, Self, final
from uuid import UUID

from ._app import ConfigProblem, ReplayQuarantineGroup, ReplayReport, ShortSample
from ._codes import (
    CallAnswerDeploy, CallAnswerInvalid, CallAnswerTransient, ChildEndCancel, ChildEndDeadline, ChildEndFailure,
    CommandDeploy, CommandInvalid, CommandMoveVersionDeploy, CommandMoveVersionInvalid, CommandMoveVersionTransient,
    CommandRequestEndDeploy, CommandRequestEndInvalid, CommandRequestEndTransient, CommandTransient, FeedReadDeploy,
    FeedReadInvalid, FeedReadTransient, FeedRegisterDeploy, FeedRegisterInvalid, FeedRegisterTransient,
    FeedUnregisterDeploy, FeedUnregisterInvalid, FeedUnregisterTransient, LimitCommandDeploy, LimitCommandInvalid,
    LimitCommandTransient, LimitListDeploy, LimitListInvalid, LimitListTransient, LimitReadDeploy, LimitReadInvalid,
    LimitReadTransient, ListRunsDeploy, ListRunsInvalid, ListRunsTransient, NodeEndCancel, NodeEndDeadline,
    NodeEndFailure, OpsDrainDeploy, OpsDrainInvalid, OpsDrainTransient, OpsReadDeploy, OpsReadTransient,
    OpsRegisteredWorkflowDeploy, OpsRegisteredWorkflowInvalid, OpsRegisteredWorkflowTransient, OutboxCallCallerCause,
    OutboxCallDeploy, OutboxCallInvalid, OutboxInstallDeploy, OutboxInstallInvalid, OutboxInstallTransient,
    ParseDeferredInvalid, ParseInvalid, QueueCommandDeploy, QueueCommandInvalid, QueueCommandTransient, QueueReadDeploy,
    QueueReadInvalid, QueueReadTransient, ReadByIdDeploy, ReadByIdTransient, ReadEndHooksDeploy, ReadEndHooksInvalid,
    ReadEndHooksTransient, ReadPagesDeploy, ReadPagesInvalid, ReadPagesTransient, ReadPublishedDeploy,
    ReadPublishedInvalid, ReadPublishedTransient, ReadStateDeploy, ReadStateInvalid, ReadStateTransient, ReadStepDeploy,
    ReadStepInvalid, ReadStepTransient, ReadValueDeploy, ReadValueInvalid, ReadValueTransient, RecordedCommandInvalid,
    RecordedMoveVersionInvalid, RecordedPublishedInvalid, RecordedReadInvalid, RecordedRequestEndInvalid,
    RecordedSendInvalid, RecordedSendKeyedInvalid, RecordedSignalInvalid, RecordedSignalOrStartInvalid,
    RepeatRerunTaskDeploy, RepeatRerunWorkflowDeploy,
    RepeatSendBatchDeploy, RepeatSendBatchInvalid, RepeatSendDeploy, RepeatSendInvalid, RepeatSignalDeploy, RepeatSignalInvalid, RepeatStartBatchDeploy,
    RepeatStartBatchInvalid, RepeatStartDeploy, RepeatStartInvalid,
    ReplayTestDeploy, ReplayTestInvalid, ReplayTestTransient, RerunTaskDeploy, RerunTaskInvalid, RerunTaskKeyedDeploy,
    RerunTaskKeyedInvalid, RerunTaskKeyedTransient, RerunTaskTransient, RerunWorkflowDeploy, RerunWorkflowInvalid,
    RerunWorkflowKeyedDeploy, RerunWorkflowKeyedInvalid, RerunWorkflowKeyedTransient, RerunWorkflowTransient,
    RunForKeyDeploy, RunForKeyInvalid, RunForKeyTransient, ScheduleChangeDeploy, ScheduleChangeInvalid,
    ScheduleChangeTransient, ScheduleCommandDeploy, ScheduleCommandInvalid, ScheduleCommandTransient,
    ScheduleCreateDeploy, ScheduleCreateInvalid, ScheduleCreateTransient, ScheduleFireDeploy, ScheduleFireInvalid,
    ScheduleFireTransient, ScheduleFiresDeploy, ScheduleFiresInvalid, ScheduleFiresTransient, ScheduleReadDeploy,
    ScheduleReadInvalid, ScheduleReadTransient, SendBatchDeploy, SendBatchInvalid, SendBatchKeyedDeploy,
    SendBatchKeyedInvalid, SendBatchKeyedTransient, SendBatchTransient, SendDeploy, SendInvalid, SendKeyedDeploy,
    SendKeyedInvalid, SendKeyedTransient, SendTransient, SignalDeploy, SignalInvalid, SignalOrStartDeploy,
    SignalOrStartInvalid, SignalOrStartTransient, SignalTransient, StartBatchDeploy, StartBatchInvalid,
    StartBatchKeyedDeploy, StartBatchKeyedInvalid, StartBatchKeyedTransient, StartBatchTransient, StartDeploy,
    StartInvalid, StartKeyedDeploy, StartKeyedInvalid, StartKeyedTransient, StartTransient, StepEndCancel,
    StepEndDeadline, StepEndFailure, TaskRunEndCancel, TaskRunEndDeadline, TaskRunEndFailure, TxRerunCallerCause,
    TxRerunDeploy, TxRerunInvalid, TxRerunKeyedCallerCause, TxRerunKeyedDeploy, TxRerunKeyedInvalid,
    TxSendBatchCallerCause, TxSendBatchDeploy, TxSendBatchInvalid, TxSendBatchKeyedCallerCause, TxSendBatchKeyedDeploy,
    TxSendBatchKeyedInvalid, TxSendCallerCause, TxSendDeploy, TxSendInvalid, TxSendKeyedCallerCause, TxSendKeyedDeploy,
    TxSendKeyedInvalid, TxSignalCallerCause, TxSignalDeploy, TxSignalInvalid, TxSignalOrStartCallerCause,
    TxSignalOrStartDeploy, TxSignalOrStartInvalid, TxStartBatchCallerCause, TxStartBatchDeploy, TxStartBatchInvalid,
    TxStartCallerCause, TxStartDeploy, TxStartInvalid, TxStartKeyedCallerCause, TxStartKeyedDeploy, TxStartKeyedInvalid,
    WaitChangeAfterDeploy, WaitChangeAfterInvalid, WaitChangeAfterTransient, WaitChangeDeploy, WaitChangeInvalid,
    WaitChangeTransient, WaitOutputDeploy, WaitOutputInvalid, WaitOutputTransient, WaitPublishedAfterDeploy,
    WaitPublishedAfterInvalid, WaitPublishedAfterTransient, WaitPublishedDeploy, WaitPublishedInvalid,
    WaitPublishedTransient, WaitReplyDeploy, WaitReplyInvalid, WaitReplyTransient, WaitRunDeploy, WaitRunInvalid,
    WaitRunTransient, WorkflowRunEndCancel, WorkflowRunEndDeadline, WorkflowRunEndFailure,
)
from ._context import EndRunCancelled, NewSegment
from ._definitions import Error
from ._reasons import (
    ApplyRefused, AttemptLostClaim, BatchItemKeyConflict, BatchItemRefused, BatchItemRunLimitFull,
    CallerTransactionFailed, CancelRefusedTaskRunning, Cancelled, CommandNotAllowedInState, CommandOnOwnRun, DeadlinePassed, DeployError,
    EndJoinNotMet, FailedOutcomeReturned, FeedGap, FeedPositionAheadOfReader, FeedReaderNotRegistered, FireTimeTakenByAnotherRun,
    GraphNotBuiltYet, IdRangeClosed, InvalidCall, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding,
    LostReply, LostReplyCallAgain, LostReplyReadsTheState, LostReplyOnlyAsRepeat, MaybeReason, NodeSkipped, NotQuarantined, OutcomeUnknowable,
    QuarantineNotCurrent, Reason, RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded, RerunSourceIsChild, RunAlreadyEnded, RunDroppedByRetention, RunEndReason,
    RunLimitFull, RunNotFound, RunNotFoundMayStillCommit, RunOfAnotherDefinition, ScheduleOwnedByCode,
    ScheduleWasRemoved, SignalBufferFull, SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding, StepNotInGraph,
    StepNotRecordedYet, BuiltInFailure, TaskRunIsStepOfWorkflowRun, TokenOfAnotherRun, TransientError, ValueErased,
    VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal, WaitTargetRunsInsideWakeUp, WorkerAlreadyDeclaredDead,
    WorkerNotFound,
)
from ._runs import (
    AnyRunRef, AnyTaskRunRef, AnyWorkflowRunRef, AttemptFacts, DurableRunRef, EncodedError, EncodedTaskRunRef,
    EncodedValue, EncodedWorkflowRunRef, GraphRunRef, EndHooksStarted, EventAtPosition, FeedEvent,
    FeedPosition, Fire, HealthReport, KeyedRun, OutputChunk, OutputPosition, Page, QueueState, RegisteredWorkflow, RunEndKind,
    RunLimitState, RunPage, ScheduleState, SignalSent, StepFacts, StopCause, TaskRunStateCode,
    WorkflowRunEvent, WorkflowRunFacts, WorkflowRunStateCode, ChangeToken, ReplyNotComingCause,
)

# --- A call that can only work or fail

@final
class Ok[T]:
    """The call worked. Also what a task or durable body returns on success."""
    __match_args__ = ("value",)
    def __init__(self, value: T) -> None: ...
    @property
    def value(self) -> T: ...

@final
class Err[E]:
    """The call failed with `error` (a reason). Also what a body returns to end with a declared error."""
    __match_args__ = ("error",)
    def __init__(self, error: E) -> None: ...
    @property
    def error(self) -> E: ...

# --- send, send_keyed, send_batch, send_batch_keyed

@final
class Sent[R = AnyTaskRunRef]:
    """The send committed. `already_sent` is true when the key named a run of an earlier, equal send."""
    __match_args__ = ("run", "already_sent")
    @property
    def run(self) -> R: ...
    @property
    def already_sent(self) -> bool: ...

@final
class NotSent[R: Reason = Reason]:
    """Nothing was sent, and nothing will be."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeSent[R = AnyTaskRunRef, M: MaybeReason = MaybeReason]:
    """The send may have committed. `run` is the run it has if it exists. `reason.retry` says the repair: the same
    call again with a key, `app.repeat(maybe)` without one. `to_text()` stores it (it holds the input: private data)."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeSent[R, LostReply]) -> str: ...

@final
class KeyConflict[R = AnyRunRef]:
    """Keyed calls only: the key names a run made from another request. `run` is that run."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class BatchSent[R = AnyTaskRunRef]:
    """Every item of the batch committed in one transaction: one answer per item, in input order."""
    __match_args__ = ("answers",)
    @property
    def answers(self) -> tuple[Sent[R], ...]: ...

@final
class MaybeBatchSent[R = AnyTaskRunRef, M: MaybeReason = MaybeReason]:
    """The batch may have committed. `runs` are the runs it has if it exists, in input order."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def runs(self) -> tuple[R, ...]: ...
    def to_text(self: MaybeBatchSent[R, LostReply]) -> str: ...

# --- start, start_keyed, start_batch, start_batch_keyed

@final
class Started[R = AnyWorkflowRunRef]:
    """The start committed. `already_started` is true when the key named a run of an earlier, equal start."""
    __match_args__ = ("run", "already_started")
    @property
    def run(self) -> R: ...
    @property
    def already_started(self) -> bool: ...

@final
class NotStarted[R: Reason = Reason]:
    """Nothing was started, and nothing will be."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeStarted[R = AnyWorkflowRunRef, M: MaybeReason = MaybeReason]:
    """The start may have committed. `run` is the run it has if it exists."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeStarted[R, LostReply]) -> str: ...

@final
class BatchStarted[R = AnyWorkflowRunRef]:
    """Every item of the batch committed in one transaction: one answer per item, in input order."""
    __match_args__ = ("answers",)
    @property
    def answers(self) -> tuple[Started[R], ...]: ...

@final
class MaybeBatchStarted[R = AnyWorkflowRunRef, M: MaybeReason = MaybeReason]:
    """The batch may have committed. `runs` are the runs it has if it exists, in input order."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def runs(self) -> tuple[R, ...]: ...
    def to_text(self: MaybeBatchStarted[R, LostReply]) -> str: ...

# --- signal

@final
class Signaled[S = SignalSent]:
    """The signal committed. `sent` is a `SignalAwaitingReply[R]` for a signal with a reply type."""
    __match_args__ = ("sent",)
    @property
    def sent(self) -> S: ...

@final
class NotSignaled[R: Reason = Reason]:
    """The signal was not written. An ended run gives `NotSignaled(RunAlreadyEnded)`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeSignaled[S = SignalSent, M: MaybeReason = MaybeReason]:
    """The signal may have committed. `retry` is `SAME_CALL_AGAIN` with a dedup key, else `ONLY_AS_REPEAT`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    def to_text(self: MaybeSignaled[S, LostReply]) -> str: ...
    def _sent_type(self) -> S: ...

# --- signal_or_start

@final
class SignaledOpenRun[R = AnyWorkflowRunRef, S = SignalSent]:
    """The key named an open run; the signal went to it."""
    __match_args__ = ("run", "sent")
    @property
    def run(self) -> R: ...
    @property
    def sent(self) -> S: ...

@final
class StartedWithSignal[R = AnyWorkflowRunRef, S = SignalSent]:
    """No open run had the key; a new run started with the key and the signal."""
    __match_args__ = ("run", "sent")
    @property
    def run(self) -> R: ...
    @property
    def sent(self) -> S: ...

@final
class NotSignaledOrStarted[R: Reason = Reason]:
    """Nothing was signaled and nothing was started."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeSignaledOrStarted[R = AnyWorkflowRunRef, S = SignalSent, M: MaybeReason = MaybeReason]:
    """The call may have committed. `run` is the run a start would make. After a lost reply (`retry` is
    `SAME_CALL_AGAIN`) the same call again is safe: its dedup key stops a second signal, and a signal that was written
    answers `SignalDelivery.DUPLICATE`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def _sent_type(self) -> S: ...

# --- rerun, rerun_keyed

@final
class Rerun[R = AnyRunRef]:
    """The rerun committed: `run` is the new run. `already_rerun` is true when the key named an earlier, equal rerun."""
    __match_args__ = ("run", "already_rerun")
    @property
    def run(self) -> R: ...
    @property
    def already_rerun(self) -> bool: ...

@final
class NotRerun[R: Reason = Reason]:
    """No rerun was made."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeRerun[R = AnyRunRef, M: MaybeReason = MaybeReason]:
    """The rerun may have committed. `run` is the new run if it exists."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeRerun[R, LostReply]) -> str: ...

# --- In a caller transaction: the commit of the caller decides, so there is no `Maybe...`

@final
class SentOnCommit[R = AnyTaskRunRef]:
    """The send is written in the caller transaction; the run exists if and only if that transaction commits."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class BatchSentOnCommit[R = AnyTaskRunRef]:
    """The batch is written in the caller transaction; the runs exist if and only if it commits."""
    __match_args__ = ("runs",)
    @property
    def runs(self) -> tuple[R, ...]: ...

@final
class StartedOnCommit[R = AnyWorkflowRunRef]:
    """The start is written in the caller transaction; the run exists if and only if that transaction commits."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class BatchStartedOnCommit[R = AnyWorkflowRunRef]:
    """The batch is written in the caller transaction; the runs exist if and only if it commits."""
    __match_args__ = ("runs",)
    @property
    def runs(self) -> tuple[R, ...]: ...

@final
class RerunOnCommit[R = AnyRunRef]:
    """The rerun is written in the caller transaction; the new run exists if and only if it commits."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

class DeferredCall:
    """A call held in a caller transaction, of one verb (the base of the per-verb deferred calls; subclassed only by
    horsies). After the commit horsies applies it; `app.call_answer(call)` on a per-verb deferred call reads the
    answer of that verb. `to_text()` stores it; `DeferredCall.parse(text)` reads it back as `AnyDeferredCall`, whose
    variant a `match` narrows before `call_answer`."""
    # One deferred-call type per held verb; no program matches the answers of every verb. pyright expands a union
    # argument over the overloads of call_answer, so Python narrows by match (TypeScript and Rust refuse the union).
    @property
    def id(self) -> UUID:
        """The id of the held call. A `HeldCallRefusedEvent` of the call has the same id."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[AnyDeferredCall] | Err[InvalidCall[ParseDeferredInvalid]]: ...

@final
class DeferredSend[R = AnyTaskRunRef](DeferredCall):
    """A held unkeyed send. `app.call_answer(call)` gives `SendHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredSendKeyed[R = AnyTaskRunRef](DeferredCall):
    """A held keyed send. `app.call_answer(call)` gives `SendKeyedHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredSendBatch[R = AnyTaskRunRef](DeferredCall):
    """A held unkeyed send batch. `app.call_answer(call)` gives `SendBatchHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredSendBatchKeyed[R = AnyTaskRunRef](DeferredCall):
    """A held keyed send batch. `app.call_answer(call)` gives `SendBatchKeyedHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredStart[R = AnyWorkflowRunRef](DeferredCall):
    """A held unkeyed start. `app.call_answer(call)` gives `StartHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredStartKeyed[R = AnyWorkflowRunRef](DeferredCall):
    """A held keyed start. `app.call_answer(call)` gives `StartKeyedHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredStartBatch[R = AnyWorkflowRunRef](DeferredCall):
    """A held unkeyed start batch. `app.call_answer(call)` gives `StartBatchHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredStartBatchKeyed[R = AnyWorkflowRunRef](DeferredCall):
    """A held keyed start batch. `app.call_answer(call)` gives `StartBatchKeyedHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredSignal[S = SignalSent](DeferredCall):
    """A held signal. `app.call_answer(call)` gives `SignalHeldAnswer[S]` or a pending answer."""
    def _sent_type(self) -> S: ...

@final
class DeferredSignalOrStart[R = AnyWorkflowRunRef, S = SignalSent](DeferredCall):
    """A held signal_or_start. `app.call_answer(call)` gives `SignalOrStartHeldAnswer[R, S]` or a pending answer."""
    def _run_type(self) -> R: ...
    def _sent_type(self) -> S: ...

@final
class DeferredRerun[R = AnyRunRef](DeferredCall):
    """A held unkeyed rerun. `app.call_answer(call)` gives `RerunHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class DeferredRerunKeyed[R = AnyRunRef](DeferredCall):
    """A held keyed rerun. `app.call_answer(call)` gives `RerunKeyedHeldAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

type AnyDeferredCall = (
    DeferredSend[EncodedTaskRunRef] | DeferredSendKeyed[EncodedTaskRunRef] | DeferredSendBatch[EncodedTaskRunRef]
    | DeferredSendBatchKeyed[EncodedTaskRunRef] | DeferredStart[EncodedWorkflowRunRef]
    | DeferredStartKeyed[EncodedWorkflowRunRef] | DeferredStartBatch[EncodedWorkflowRunRef]
    | DeferredStartBatchKeyed[EncodedWorkflowRunRef] | DeferredSignal[SignalSent]
    | DeferredSignalOrStart[EncodedWorkflowRunRef, SignalSent] | DeferredRerun[EncodedTaskRunRef | EncodedWorkflowRunRef]
    | DeferredRerunKeyed[EncodedTaskRunRef | EncodedWorkflowRunRef]
)
"""A stored held call read back by `DeferredCall.parse`, with its values left encoded: one variant per held verb."""

@final
class SendHeld[R = AnyTaskRunRef, D: DeferredCall = DeferredSend[AnyTaskRunRef]]:
    """The send is held in the caller transaction; after the commit horsies applies it. `run` is the run it makes if
    the apply works; `app.call_answer(call)` reads the answer."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> D: ...

@final
class SendBatchHeld[R = AnyTaskRunRef, D: DeferredCall = DeferredSendBatch[AnyTaskRunRef]]:
    """The batch is held in the caller transaction; after the commit horsies applies it."""
    __match_args__ = ("runs", "call")
    @property
    def runs(self) -> tuple[R, ...]: ...
    @property
    def call(self) -> D: ...

@final
class StartHeld[R = AnyWorkflowRunRef, D: DeferredCall = DeferredStart[AnyWorkflowRunRef]]:
    """The start is held in the caller transaction; after the commit horsies applies it. `run` is the run it makes
    if the apply works."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> D: ...

@final
class StartBatchHeld[R = AnyWorkflowRunRef, D: DeferredCall = DeferredStartBatch[AnyWorkflowRunRef]]:
    """The batch is held in the caller transaction; after the commit horsies applies it."""
    __match_args__ = ("runs", "call")
    @property
    def runs(self) -> tuple[R, ...]: ...
    @property
    def call(self) -> D: ...

@final
class SignalHeld[S = SignalSent]:
    """The signal is held in the caller transaction; after the commit horsies applies it and finds its run then (a
    signal to a run that the same transaction starts is delivered after the commit)."""
    __match_args__ = ("call",)
    @property
    def call(self) -> DeferredSignal[S]: ...

@final
class SignalOrStartHeld[R = AnyWorkflowRunRef, S = SignalSent]:
    """The call is held in the caller transaction; after the commit horsies applies it."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> DeferredSignalOrStart[R, S]: ...

@final
class RerunHeld[R = AnyRunRef, D: DeferredCall = DeferredRerun[AnyRunRef]]:
    """The rerun is held in the caller transaction; after the commit horsies applies it."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> D: ...

@final
class CallNotCommittedYet:
    """`call_answer`: no record yet and the id window is open: the caller transaction may still be open."""

@final
class CallNotYetApplied:
    """`call_answer`: the caller transaction committed; horsies has not applied the held call yet."""

@final
class CallNotCommitted:
    """`call_answer`: the caller transaction rolled back, or a failover lost it before it reached the new primary; the held
    call never applies."""

# --- Commands

@final
class Applied:
    """The command changed the state of its target."""
    __match_args__ = ("applied_at",)
    @property
    def applied_at(self) -> datetime: ...

@final
class AlreadyInTargetState:
    """The target was already in the state that the command asks for. Nothing was written."""

@final
class NotApplied[R: Reason = Reason]:
    """The command was not applied."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeApplied:
    """The command may have been applied (`retry` is `SAME_CALL_READS_THE_STATE`). `app.repeat` does not take it. A command sets
    a state, so the same command again is safe: after an applied first command it finds the state set and answers so
    (`AlreadyInTargetState`, or the refusal of that state: `RunAlreadyEnded` after a cancel or a fail ended the run,
    `CommandNotAllowedInState` while a failed run ends, `NotQuarantined` after an unblock, `ScheduleWasRemoved` after a
    remove; `EarlierEndRequestKept` for `request_end`; the same `VersionMoveRecorded` or `MaxOpenChanged`; `Applied`
    again for a schedule change, which writes the same values); after a first command that wrote nothing it applies
    now."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> LostReplyReadsTheState: ...

@final
class EndRequestRecorded:
    """`request_end`: the end request is recorded. A run still open at `window_ends_at` ends cancelled."""
    __match_args__ = ("window_ends_at",)
    @property
    def window_ends_at(self) -> datetime: ...

@final
class EarlierEndRequestKept:
    """`request_end`: an earlier end request of the run stays in effect, with its window."""
    # Two facts have two names: an earlier request kept in effect has its own outcome.
    __match_args__ = ("window_ends_at",)
    @property
    def window_ends_at(self) -> datetime: ...

@final
class VersionMoveRecorded:
    """`move_to_version`: the move is recorded; the next wake-up of the run replays on `version`."""
    __match_args__ = ("version",)
    @property
    def version(self) -> int: ...

@final
class MaxOpenChanged:
    """`limits.set_max_open`: the live bound changed; `holders_above` runs hold places above it until they end."""
    __match_args__ = ("max_open", "holders_above")
    @property
    def max_open(self) -> int: ...
    @property
    def holders_above(self) -> int: ...

# --- schedules.create and schedules.fire

@final
class ScheduleCreated:
    """The data schedule `name` was created; `first_fire_at` is its first fire time."""
    __match_args__ = ("name", "first_fire_at")
    @property
    def name(self) -> str: ...
    @property
    def first_fire_at(self) -> datetime: ...

@final
class ScheduleAlreadyCreated:
    """A data schedule with this name and this definition exists; nothing was written. `next_fire_at` is its next fire
    time, and `None` while the schedule is paused."""
    __match_args__ = ("name", "next_fire_at")
    @property
    def name(self) -> str: ...
    @property
    def next_fire_at(self) -> datetime | None: ...

@final
class ScheduleNameTaken:
    """A schedule with this name exists and has another definition, or the code owns it; nothing was written. A name
    names one schedule."""

@final
class ScheduleNotCreated[R: Reason = Reason]:
    """No schedule was created."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeScheduleCreated:
    """The create may have committed (`retry` is `SAME_CALL_READS_THE_STATE`). `app.repeat` does not take it. The same
    call again is safe: it answers `ScheduleAlreadyCreated` when the first create committed, and `ScheduleCreated` when
    it did not."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> LostReplyReadsTheState: ...

@final
class Fired:
    """The fire time made a run. `run` is the typed ref of the schedule's target; `skipped_before` counts missed fire
    times beyond catch-up."""
    __match_args__ = ("run", "fire_time")
    @property
    def run(self) -> AnyRunRef: ...
    @property
    def fire_time(self) -> datetime: ...
    @property
    def skipped_before(self) -> int: ...

@final
class AlreadyFired:
    """The fire time had fired already; `run` is its typed ref."""
    # Two facts have two names: a fired run has its own outcome.
    __match_args__ = ("run", "fire_time")
    @property
    def run(self) -> AnyRunRef: ...
    @property
    def fire_time(self) -> datetime: ...

@final
class NotFired[R: Reason = Reason]:
    """The fire time made no run."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeFired:
    """The fire may have committed (`retry` is `SAME_CALL_READS_THE_STATE`). `app.repeat` does not take it. The same call again is
    safe: the schedule name and the fire time fix the id of the run, so it answers `AlreadyFired` with that run when
    the first fire committed, and `Fired` when it did not. After a change of the input or the target of the schedule,
    a fired time answers `NotFired(FireTimeTakenByAnotherRun)` with that run."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> LostReplyReadsTheState: ...

# --- The event feed

@final
class ReaderRegistered:
    """The feed reader is registered at `position`."""
    __match_args__ = ("position",)
    @property
    def position(self) -> FeedPosition: ...

@final
class ReaderAlreadyRegistered:
    """A reader had this name already; its `position` stays."""
    # Two facts have two names: a registered reader has its own outcome.
    __match_args__ = ("position",)
    @property
    def position(self) -> FeedPosition: ...

@final
class ReaderNotRegistered[R: Reason = Reason]:
    """The reader was not registered."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeReaderRegistered:
    """The register may have committed. The same call again is safe."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> LostReplyCallAgain: ...

@final
class ReaderRemoved:
    """The feed reader was removed."""

@final
class ReaderAlreadyAbsent:
    """No reader had this name."""
    # Two facts have two names: an absent reader has its own outcome.

@final
class ReaderNotRemoved[R: Reason = Reason]:
    """The reader was not removed."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeReaderRemoved:
    """The remove may have committed. The same call again is safe."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> LostReplyCallAgain: ...

@final
class FeedWindow:
    """Events after the position of the reader, in feed order (at most 1,000). `last_position` is the position of the
    last event."""
    __match_args__ = ("events", "last_position")
    @property
    def events(self) -> tuple[EventAtPosition[FeedEvent], ...]: ...
    @property
    def last_position(self) -> FeedPosition: ...

@final
class FeedEmpty:
    """No event came within `max_wait`."""
    __match_args__ = ("position",)
    @property
    def position(self) -> FeedPosition: ...

@final
class MaybeAcknowledged:
    """`feed.acknowledge_and_read` acknowledges `acknowledge_to`; its reply was lost, so the acknowledgment may have happened and no events
    came back. The same call again is safe."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> LostReplyCallAgain: ...

# --- Steps, waits and reads

@final
class Completed[T = object]:
    """The step or run completed with `value`."""
    __match_args__ = ("value",)
    @property
    def value(self) -> T: ...
    def passed_up(self) -> Self:
        """This outcome itself. See `NotCompleted.passed_up`."""

@final
class NotCompleted[R: RunEndReason = RunEndReason]:
    """The step or run ended with no output and with no declared error. Returning it from a body ends the body as
    failed, with this call as the cause (`FAILED_OUTCOME_RETURNED`)."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...
    def passed_up(self) -> Self:
        """This outcome itself, for the body to return. Each member of the outcome of a step or a child has `passed_up`:
        `Completed` and `NotCompleted` stay as they are, and a declared error `error` becomes `Err(error)`. So a durable
        body passes every failure up with one `case failure: return failure`. The call is not a look at the outcome, and
        neither is a `case Err(...)` on what it gives: handle a failure on the outcome itself. A failure that the body does
        not return and never looks at ends the run with `UNHANDLED_FAILED_OUTCOME`."""

@final
class NodeNotEnded:
    """A graph node that had not ended when a task read its outcome. A member of an any-of join that the join left
    unended is read this way: the task runs without waiting for the member. `node` names it."""
    __match_args__ = ("node",)
    @property
    def node(self) -> str: ...

@final
class StillOpen[S = TaskRunStateCode | WorkflowRunStateCode]:
    """`max_wait` passed and the run is still open. `state` is its state then."""
    __match_args__ = ("state",)
    @property
    def state(self) -> S: ...

@final
class NotRead[R: Reason = Reason]:
    """The read or the wait could not read."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class Replied[V = object]:
    """The run replied to the signal with `value`."""
    __match_args__ = ("value",)
    @property
    def value(self) -> V: ...

@final
class ReplyNotComing:
    """No reply can come: the run ended (`cause` says whether a wait took the signal)."""
    __match_args__ = ("cause",)
    @property
    def cause(self) -> ReplyNotComingCause: ...
    @property
    def receiver_end(self) -> RunEndKind: ...

@final
class Found[V = object]:
    """The read found its value (a state, an input, a page, a report)."""
    # One name for every read that finds a value.
    __match_args__ = ("value",)
    @property
    def value(self) -> V: ...

@final
class Published[V = object]:
    """The latest value published under this name."""
    __match_args__ = ("value",)
    @property
    def value(self) -> V: ...

@final
class NotPublishedYet:
    """The run has not published a value under this name yet. A fact, not a failure."""

@final
class NoRunForKey:
    """No run holds this key (never used, or past its keep window)."""
    # The name states the fact, not the storage.

@final
class SubjectNotEnded:
    """The run or the step has not ended, so it has no end yet (its end hooks have not started)."""

@final
class Seen[V = object]:
    """A change wait saw `value` at `token`; `skipped` counts the changes between `after` and `token`."""
    __match_args__ = ("value", "token")
    @property
    def value(self) -> V: ...
    @property
    def token(self) -> ChangeToken: ...
    @property
    def skipped(self) -> int: ...

@final
class NoChangeYet[S = WorkflowRunStateCode]:
    """`wait_change`: `max_wait` passed with no newer state. `state` is the state of the run then."""
    __match_args__ = ("state",)
    @property
    def state(self) -> S: ...

@final
class NoMoreValues:
    """`wait_published`: the run ended, and it published no value after the given token (or none, with no token). An
    ended run cannot publish, so no later wait finds one."""
    __match_args__ = ("end",)
    @property
    def end(self) -> RunEndKind: ...

@final
class NoNewValueYet[S = TaskRunStateCode | WorkflowRunStateCode]:
    """`wait_published`: `max_wait` passed on an open run with no newer value. `state` is the state of the run then."""
    __match_args__ = ("state",)
    @property
    def state(self) -> S: ...

@final
class OutputRead:
    """Output chunks of attempt `attempt` after the position (at most 1,000 chunks and 4 MiB)."""
    __match_args__ = ("attempt", "chunks")
    @property
    def attempt(self) -> int: ...
    @property
    def chunks(self) -> tuple[OutputChunk, ...]: ...

@final
class OutputCut:
    """The output of the attempt of `position` reached the output limit of its task, and every stored chunk was read.
    Nothing more of this attempt comes. A read after `position` waits for the next attempt or the end of the run."""
    __match_args__ = ("position",)
    @property
    def position(self) -> OutputPosition: ...

@final
class OutputDone:
    """The task run ended and every chunk after the position was read."""
    __match_args__ = ("end",)
    @property
    def end(self) -> RunEndKind: ...

@final
class NoOutputYet:
    """`wait_output`: `max_wait` passed with no new chunk."""
    __match_args__ = ("state",)
    @property
    def state(self) -> TaskRunStateCode: ...

@final
class RunEndedValueTooLarge:
    """`ChangeOf.end`: the run ended with a value over the recorded-value limit; read it outside with `app.wait`."""
    __match_args__ = ("end",)
    @property
    def end(self) -> RunEndKind: ...

# --- ops.replay_test and ops.check_live

@final
class ReplayClean:
    """Every open run replays on this build with no problem."""
    __match_args__ = ("report",)
    @property
    def report(self) -> ReplayReport: ...

@final
class ReplayFoundProblems:
    """This build would quarantine open runs (`groups`). Wins over `ReplayIncomplete` when both hold. `report` holds
    the counts of the test."""
    # `report` stays with the groups, so the counts are never lost.
    __match_args__ = ("groups", "report")
    @property
    def groups(self) -> tuple[ReplayQuarantineGroup, *tuple[ReplayQuarantineGroup, ...]]: ...
    @property
    def report(self) -> ReplayReport: ...

@final
class ReplayIncomplete:
    """No problem found, but some runs were not tested: `report.could_not_test` or `report.not_tested`."""
    __match_args__ = ("report",)
    @property
    def report(self) -> ReplayReport: ...

@final
class NotTested[R: Reason = Reason]:
    """The replay test did not run."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class LiveCheckPassed:
    """The live check found no problem. `installation` is the installation id line of the database.

    `short_samples` lists the samples of stored values that the check could not fill in its time; they are no finding."""
    @property
    def installation(self) -> str: ...
    @property
    def short_samples(self) -> tuple[ShortSample, ...]: ...

@final
class LiveCheckReport:
    """The live check found something. `problems` block a start, and `findings` do not; at least one of the two lists
    has an entry. `installation` is the installation id line of the database.

    `short_samples` lists the samples of stored values that the check could not fill in its time; they are no finding."""
    __match_args__ = ("problems", "findings")
    @property
    def problems(self) -> tuple[ConfigProblem, ...]: ...
    @property
    def findings(self) -> tuple[ConfigProblem, ...]: ...
    @property
    def installation(self) -> str: ...
    @property
    def short_samples(self) -> tuple[ShortSample, ...]: ...

@final
class NotChecked[R: Reason = Reason]:
    """The live check did not run."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class OutboxInstalled:
    """The call created the outbox table and its queue index in the separate app database."""

@final
class OutboxAlreadyCurrent:
    """The outbox table and its queue index were already those of this build; the call wrote nothing."""

@final
class OutboxNotInstalled[R: Reason = Reason]:
    """Nothing was installed, and the app database is unchanged."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

# --- ctx.wait_first: each answer names its member by position

@final
class First[A]:
    """Member 1 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Second[A]:
    """Member 2 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Third[A]:
    """Member 3 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Fourth[A]:
    """Member 4 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Fifth[A]:
    """Member 5 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Sixth[A]:
    """Member 6 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Seventh[A]:
    """Member 7 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

@final
class Eighth[A]:
    """Member 8 of the wait came first; `value` is its answer."""
    __match_args__ = ("value",)
    @property
    def value(self) -> A: ...

# --- attempt.stop_request()

@final
class StopRequested:
    """A stop request reached this attempt."""
    __match_args__ = ("cause",)
    @property
    def cause(self) -> StopCause: ...
    @property
    def requested_at(self) -> datetime: ...

@final
class NoStopRequest:
    """No stop request reached this attempt."""
    # No stop request is a named fact, not an absent value.

# --- The exact set of each call. `_ReadTarget` and `_CommandTarget` are the reasons of a run that a ref names.

type _ReadTarget = (
    NotRead[RunNotFound] | NotRead[RunDroppedByRetention] | NotRead[RunNotFoundMayStillCommit]
    | NotRead[RunOfAnotherDefinition]
)
type _CommandTarget = (
    NotApplied[RunAlreadyEnded] | NotApplied[RunNotFound] | NotApplied[RunDroppedByRetention]
    | NotApplied[RunNotFoundMayStillCommit] | NotApplied[RunOfAnotherDefinition]
)
type _SignalTarget = (
    NotSignaled[RunNotFound] | NotSignaled[RunDroppedByRetention] | NotSignaled[RunNotFoundMayStillCommit]
    | NotSignaled[RunOfAnotherDefinition] | NotSignaled[RunAlreadyEnded] | NotSignaled[SignalRefusedWorkflowRunEnding]
    | NotSignaled[SignalBufferFull] | NotSignaled[SignalDedupKeyConflict]
)
type _RerunSource = (
    NotRerun[RerunRefusedSourceCompleted] | NotRerun[RerunRefusedSourceNotEnded] | NotRerun[RunNotFound]
    | NotRerun[RunDroppedByRetention] | NotRerun[RunNotFoundMayStillCommit] | NotRerun[RunOfAnotherDefinition]
)

# send, send_keyed, send_batch, send_batch_keyed
type SendOutcome[R] = (
    Sent[R] | NotSent[InvalidCall[SendInvalid]] | NotSent[RunLimitFull]
    | NotSent[DeployError[SendDeploy]]
    | NotSent[TransientError[SendTransient]] | MaybeSent[R, LostReplyOnlyAsRepeat]
)
type KeyedSendOutcome[R] = (
    Sent[R] | KeyConflict[R] | NotSent[InvalidCall[SendKeyedInvalid]] | NotSent[RunLimitFull]
    | NotSent[DeployError[SendKeyedDeploy]] | NotSent[TransientError[SendKeyedTransient]]
    | MaybeSent[R, LostReplyCallAgain]
)
type BatchSendOutcome[R] = (
    BatchSent[R] | NotSent[BatchItemRefused] | NotSent[BatchItemRunLimitFull] | NotSent[InvalidCall[SendBatchInvalid]]
    | NotSent[DeployError[SendBatchDeploy]] | NotSent[TransientError[SendBatchTransient]]
    | MaybeBatchSent[R, LostReplyOnlyAsRepeat]
)
type KeyedBatchSendOutcome[R] = (
    BatchSent[R] | NotSent[BatchItemRefused] | NotSent[BatchItemKeyConflict] | NotSent[BatchItemRunLimitFull]
    | NotSent[InvalidCall[SendBatchKeyedInvalid]]
    | NotSent[DeployError[SendBatchKeyedDeploy]]
    | NotSent[TransientError[SendBatchKeyedTransient]] | MaybeBatchSent[R, LostReplyCallAgain]
)

# start, start_keyed, start_batch, start_batch_keyed
type StartOutcome[R] = (
    Started[R] | NotStarted[InvalidCall[StartInvalid]] | NotStarted[RunLimitFull]
    | NotStarted[DeployError[StartDeploy]]
    | NotStarted[TransientError[StartTransient]] | MaybeStarted[R, LostReplyOnlyAsRepeat]
)
type KeyedStartOutcome[R] = (
    Started[R] | KeyConflict[R] | NotStarted[InvalidCall[StartKeyedInvalid]] | NotStarted[RunLimitFull]
    | NotStarted[DeployError[StartKeyedDeploy]]
    | NotStarted[TransientError[StartKeyedTransient]]
    | MaybeStarted[R, LostReplyCallAgain]
)
type BatchStartOutcome[R] = (
    BatchStarted[R] | NotStarted[BatchItemRefused] | NotStarted[BatchItemRunLimitFull]
    | NotStarted[InvalidCall[StartBatchInvalid]]
    | NotStarted[DeployError[StartBatchDeploy]]
    | NotStarted[TransientError[StartBatchTransient]] | MaybeBatchStarted[R, LostReplyOnlyAsRepeat]
)
type KeyedBatchStartOutcome[R] = (
    BatchStarted[R] | NotStarted[BatchItemRefused] | NotStarted[BatchItemKeyConflict] | NotStarted[BatchItemRunLimitFull]
    | NotStarted[InvalidCall[StartBatchKeyedInvalid]]
    | NotStarted[DeployError[StartBatchKeyedDeploy]]
    | NotStarted[TransientError[StartBatchKeyedTransient]] | MaybeBatchStarted[R, LostReplyCallAgain]
)

# signal (the lost reply follows the dedup key), signal_or_start (always keyed)
type SignalOutcome[S] = (
    Signaled[S] | _SignalTarget | NotSignaled[InvalidCall[SignalInvalid]]
    | NotSignaled[DeployError[SignalDeploy]]
    | NotSignaled[TransientError[SignalTransient]] | MaybeSignaled[S, LostReplyOnlyAsRepeat]
)
type DedupSignalOutcome[S] = (
    Signaled[S] | _SignalTarget | NotSignaled[InvalidCall[SignalInvalid]]
    | NotSignaled[DeployError[SignalDeploy]]
    | NotSignaled[TransientError[SignalTransient]] | MaybeSignaled[S, LostReplyCallAgain]
)
type SignalOrStartOutcome[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | KeyConflict[R] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[InvalidCall[SignalOrStartInvalid]]
    | NotSignaledOrStarted[DeployError[SignalOrStartDeploy]]
    | NotSignaledOrStarted[TransientError[SignalOrStartTransient]]
    | MaybeSignaledOrStarted[R, S, LostReplyCallAgain]
)

# The writes of the no-wait app (attempt.app) add AttemptLostClaim: they commit only while the attempt holds its claim.
type NoWaitSendOutcome[R] = SendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitKeyedSendOutcome[R] = KeyedSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitBatchSendOutcome[R] = BatchSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitKeyedBatchSendOutcome[R] = KeyedBatchSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitStartOutcome[R] = StartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitKeyedStartOutcome[R] = KeyedStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitBatchStartOutcome[R] = BatchStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitKeyedBatchStartOutcome[R] = KeyedBatchStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitSignalOutcome[S] = SignalOutcome[S] | NotSignaled[AttemptLostClaim]
type NoWaitDedupSignalOutcome[S] = DedupSignalOutcome[S] | NotSignaled[AttemptLostClaim]
type NoWaitSignalOrStartOutcome[R, S] = SignalOrStartOutcome[R, S] | NotSignaledOrStarted[AttemptLostClaim]
type NoWaitRepeatSendOutcome[R] = RepeatSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitRepeatBatchSendOutcome[R] = RepeatBatchSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitRepeatStartOutcome[R] = RepeatStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitRepeatBatchStartOutcome[R] = RepeatBatchStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitRepeatSignalOutcome[S] = RepeatSignalOutcome[S] | NotSignaled[AttemptLostClaim]

# rerun, rerun_keyed
type TaskRerunOutcome[R] = (
    Rerun[R] | _RerunSource | NotRerun[RunLimitFull] | NotRerun[InvalidCall[RerunTaskInvalid]]
    | NotRerun[DeployError[RerunTaskDeploy]] | NotRerun[TransientError[RerunTaskTransient]]
    | MaybeRerun[R, LostReplyOnlyAsRepeat]
)
type WorkflowRerunOutcome[R] = (
    Rerun[R] | _RerunSource | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull]
    | NotRerun[InvalidCall[RerunWorkflowInvalid]] | NotRerun[DeployError[RerunWorkflowDeploy]]
    | NotRerun[TransientError[RerunWorkflowTransient]] | MaybeRerun[R, LostReplyOnlyAsRepeat]
)
type KeyedTaskRerunOutcome[R] = (
    Rerun[R] | KeyConflict[R] | _RerunSource | NotRerun[RunLimitFull] | NotRerun[InvalidCall[RerunTaskKeyedInvalid]]
    | NotRerun[DeployError[RerunTaskKeyedDeploy]] | NotRerun[TransientError[RerunTaskKeyedTransient]]
    | MaybeRerun[R, LostReplyCallAgain]
)
type KeyedWorkflowRerunOutcome[R] = (
    Rerun[R] | KeyConflict[R] | _RerunSource | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull]
    | NotRerun[InvalidCall[RerunWorkflowKeyedInvalid]] | NotRerun[DeployError[RerunWorkflowKeyedDeploy]]
    | NotRerun[TransientError[RerunWorkflowKeyedTransient]] | MaybeRerun[R, LostReplyCallAgain]
)

# app.repeat: the answer of the first call if it committed, else the same request applied now
type RepeatSendOutcome[R] = (
    Sent[R] | NotSent[RepeatRefusedFirstCallNotCommitted] | NotSent[RunLimitFull]
    | NotSent[InvalidCall[RepeatSendInvalid]] | NotSent[DeployError[RepeatSendDeploy]]
    | MaybeSent[R, LostReplyOnlyAsRepeat] | MaybeSent[R, OutcomeUnknowable]
)
type RepeatBatchSendOutcome[R] = (
    BatchSent[R] | NotSent[RepeatRefusedFirstCallNotCommitted] | NotSent[BatchItemRefused]
    | NotSent[BatchItemRunLimitFull]
    | NotSent[InvalidCall[RepeatSendBatchInvalid]] | NotSent[DeployError[RepeatSendBatchDeploy]]
    | MaybeBatchSent[R, LostReplyOnlyAsRepeat] | MaybeBatchSent[R, OutcomeUnknowable]
)
type RepeatStartOutcome[R] = (
    Started[R] | NotStarted[RepeatRefusedFirstCallNotCommitted] | NotStarted[RunLimitFull]
    | NotStarted[InvalidCall[RepeatStartInvalid]] | NotStarted[DeployError[RepeatStartDeploy]]
    | MaybeStarted[R, LostReplyOnlyAsRepeat] | MaybeStarted[R, OutcomeUnknowable]
)
type RepeatBatchStartOutcome[R] = (
    BatchStarted[R] | NotStarted[RepeatRefusedFirstCallNotCommitted] | NotStarted[BatchItemRefused]
    | NotStarted[BatchItemRunLimitFull]
    | NotStarted[InvalidCall[RepeatStartBatchInvalid]] | NotStarted[DeployError[RepeatStartBatchDeploy]]
    | MaybeBatchStarted[R, LostReplyOnlyAsRepeat] | MaybeBatchStarted[R, OutcomeUnknowable]
)
type RepeatSignalOutcome[S] = (
    Signaled[S] | NotSignaled[RepeatRefusedFirstCallNotCommitted] | _SignalTarget
    | NotSignaled[InvalidCall[RepeatSignalInvalid]] | NotSignaled[DeployError[RepeatSignalDeploy]]
    | MaybeSignaled[S, LostReplyOnlyAsRepeat] | MaybeSignaled[S, OutcomeUnknowable]
)
type RepeatTaskRerunOutcome[R] = (
    Rerun[R] | NotRerun[RepeatRefusedFirstCallNotCommitted] | _RerunSource | NotRerun[RunLimitFull]
    | NotRerun[DeployError[RepeatRerunTaskDeploy]]
    | MaybeRerun[R, LostReplyOnlyAsRepeat] | MaybeRerun[R, OutcomeUnknowable]
)
type RepeatWorkflowRerunOutcome[R] = (
    Rerun[R] | NotRerun[RepeatRefusedFirstCallNotCommitted] | _RerunSource | NotRerun[RerunSourceIsChild]
    | NotRerun[RunLimitFull] | NotRerun[DeployError[RepeatRerunWorkflowDeploy]]
    | MaybeRerun[R, LostReplyOnlyAsRepeat] | MaybeRerun[R, OutcomeUnknowable]
)
type LostCall = (
    MaybeSent[EncodedTaskRunRef, LostReplyOnlyAsRepeat] | MaybeBatchSent[EncodedTaskRunRef, LostReplyOnlyAsRepeat]
    | MaybeStarted[EncodedWorkflowRunRef, LostReplyOnlyAsRepeat]
    | MaybeBatchStarted[EncodedWorkflowRunRef, LostReplyOnlyAsRepeat] | MaybeSignaled[SignalSent, LostReplyOnlyAsRepeat]
    | MaybeRerun[EncodedTaskRunRef, LostReplyOnlyAsRepeat]
    | MaybeRerun[DurableRunRef[EncodedValue, EncodedValue, EncodedError], LostReplyOnlyAsRepeat]
    | MaybeRerun[GraphRunRef[EncodedValue, EncodedValue], LostReplyOnlyAsRepeat]
)
"""Any lost write that `app.repeat` takes, as `parse_lost_call` reads it back: each ref names its form, so
`app.repeat(lost)` takes every member."""

def parse_lost_call(text: str) -> Ok[LostCall] | Err[InvalidCall[ParseInvalid]]:
    """Reads back the stored `to_text()` of any `Maybe...` outcome that `app.repeat` takes (a write with no key). A
    typed form for one definition: `task.parse_lost_send`, `workflow.parse_lost_start`."""

type RunForKeyOutcome[R] = (
    Found[KeyedRun[R]] | NoRunForKey | NotRead[InvalidCall[RunForKeyInvalid]] | NotRead[DeployError[RunForKeyDeploy]]
    | NotRead[TransientError[RunForKeyTransient]]
)

# The answer of the apply of each held call (app.call_answer), beyond the pending answers.
type SendHeldAnswer[R] = (
    Sent[R] | NotSent[RunLimitFull] | NotSent[IdRangeClosed] | NotSent[ValueErased] | NotSent[ApplyRefused]
    | MaybeSent[R, OutcomeUnknowable]
)
type SendKeyedHeldAnswer[R] = (
    Sent[R] | KeyConflict[R] | NotSent[RunLimitFull] | NotSent[IdRangeClosed] | NotSent[ValueErased]
    | NotSent[ApplyRefused] | MaybeSent[R, OutcomeUnknowable]
)
type SendBatchHeldAnswer[R] = (
    BatchSent[R] | NotSent[BatchItemRunLimitFull] | NotSent[IdRangeClosed] | NotSent[ValueErased]
    | NotSent[ApplyRefused] | MaybeBatchSent[R, OutcomeUnknowable]
)
type SendBatchKeyedHeldAnswer[R] = (
    BatchSent[R] | NotSent[BatchItemKeyConflict] | NotSent[BatchItemRunLimitFull] | NotSent[IdRangeClosed]
    | NotSent[ValueErased] | NotSent[ApplyRefused] | MaybeBatchSent[R, OutcomeUnknowable]
)
type StartHeldAnswer[R] = (
    Started[R] | NotStarted[RunLimitFull] | NotStarted[IdRangeClosed] | NotStarted[ValueErased]
    | NotStarted[ApplyRefused] | MaybeStarted[R, OutcomeUnknowable]
)
type StartKeyedHeldAnswer[R] = (
    Started[R] | KeyConflict[R] | NotStarted[RunLimitFull] | NotStarted[IdRangeClosed] | NotStarted[ValueErased]
    | NotStarted[ApplyRefused] | MaybeStarted[R, OutcomeUnknowable]
)
type StartBatchHeldAnswer[R] = (
    BatchStarted[R] | NotStarted[BatchItemRunLimitFull] | NotStarted[IdRangeClosed] | NotStarted[ValueErased]
    | NotStarted[ApplyRefused] | MaybeBatchStarted[R, OutcomeUnknowable]
)
type StartBatchKeyedHeldAnswer[R] = (
    BatchStarted[R] | NotStarted[BatchItemKeyConflict] | NotStarted[BatchItemRunLimitFull] | NotStarted[IdRangeClosed]
    | NotStarted[ValueErased] | NotStarted[ApplyRefused] | MaybeBatchStarted[R, OutcomeUnknowable]
)
type SignalHeldAnswer[S] = (
    Signaled[S] | _SignalTarget | NotSignaled[ValueErased] | NotSignaled[ApplyRefused]
    | MaybeSignaled[S, OutcomeUnknowable]
)
type SignalOrStartHeldAnswer[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | KeyConflict[R] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[IdRangeClosed]
    | NotSignaledOrStarted[ValueErased] | NotSignaledOrStarted[ApplyRefused]
    | MaybeSignaledOrStarted[R, S, OutcomeUnknowable]
)
type RerunHeldAnswer[R] = (
    Rerun[R] | NotRerun[RerunRefusedSourceCompleted] | NotRerun[RerunRefusedSourceNotEnded]
    | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull] | NotRerun[RunNotFound] | NotRerun[RunDroppedByRetention]
    | NotRerun[RunOfAnotherDefinition] | NotRerun[IdRangeClosed] | NotRerun[ApplyRefused]
    | MaybeRerun[R, OutcomeUnknowable]
)
# A held rerun has one answer set for a task source and a workflow source (RerunSourceIsChild is decided at the
# apply, from the stored request).
type RerunKeyedHeldAnswer[R] = RerunHeldAnswer[R] | KeyConflict[R] | NotRerun[ValueErased]

type CallAnswerOutcome[A] = (
    A | CallNotCommittedYet | CallNotYetApplied | CallNotCommitted | NotRead[InvalidCall[CallAnswerInvalid]]
    | NotRead[DeployError[CallAnswerDeploy]] | NotRead[TransientError[CallAnswerTransient]]
)

# The caller transaction on the horsies database
type TxSendOutcome[R] = (
    SentOnCommit[R] | NotSent[CallerTransactionFailed[TxSendCallerCause]] | NotSent[InvalidCall[TxSendInvalid]]
    | NotSent[DeployError[TxSendDeploy]]
)
type TxSendKeyedOutcome[R] = (
    SendHeld[R, DeferredSendKeyed[R]] | NotSent[CallerTransactionFailed[TxSendKeyedCallerCause]]
    | NotSent[InvalidCall[TxSendKeyedInvalid]] | NotSent[DeployError[TxSendKeyedDeploy]]
)
type TxSendBatchOutcome[R] = (
    BatchSentOnCommit[R] | NotSent[BatchItemRefused] | NotSent[CallerTransactionFailed[TxSendBatchCallerCause]]
    | NotSent[InvalidCall[TxSendBatchInvalid]] | NotSent[DeployError[TxSendBatchDeploy]]
)
type TxSendBatchKeyedOutcome[R] = (
    SendBatchHeld[R, DeferredSendBatchKeyed[R]] | NotSent[BatchItemRefused]
    | NotSent[CallerTransactionFailed[TxSendBatchKeyedCallerCause]] | NotSent[InvalidCall[TxSendBatchKeyedInvalid]]
    | NotSent[DeployError[TxSendBatchKeyedDeploy]]
)
type TxStartOutcome[R] = (
    StartedOnCommit[R] | NotStarted[CallerTransactionFailed[TxStartCallerCause]]
    | NotStarted[InvalidCall[TxStartInvalid]] | NotStarted[DeployError[TxStartDeploy]]
)
type TxStartKeyedOutcome[R] = (
    StartHeld[R, DeferredStartKeyed[R]] | NotStarted[CallerTransactionFailed[TxStartKeyedCallerCause]]
    | NotStarted[InvalidCall[TxStartKeyedInvalid]] | NotStarted[DeployError[TxStartKeyedDeploy]]
)
type TxStartBatchOutcome[R] = (
    BatchStartedOnCommit[R] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[TxStartBatchCallerCause]] | NotStarted[InvalidCall[TxStartBatchInvalid]]
    | NotStarted[DeployError[TxStartBatchDeploy]]
)
type TxStartBatchKeyedOutcome[R] = (
    StartBatchHeld[R, DeferredStartBatchKeyed[R]] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[TxStartBatchCallerCause]] | NotStarted[InvalidCall[TxStartBatchInvalid]]
    | NotStarted[DeployError[TxStartBatchDeploy]]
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
type TxRerunKeyedOutcome[R] = (
    RerunHeld[R, DeferredRerunKeyed[R]] | _RerunSource | NotRerun[RerunSourceIsChild]
    | NotRerun[CallerTransactionFailed[TxRerunKeyedCallerCause]] | NotRerun[InvalidCall[TxRerunKeyedInvalid]]
    | NotRerun[DeployError[TxRerunKeyedDeploy]]
)

# The caller transaction on a separate app database: every call is held
type OutboxSendOutcome[R] = (
    SendHeld[R, DeferredSend[R]] | NotSent[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotSent[InvalidCall[OutboxCallInvalid]] | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxSendKeyedOutcome[R] = (
    SendHeld[R, DeferredSendKeyed[R]] | NotSent[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotSent[InvalidCall[OutboxCallInvalid]] | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxSendBatchOutcome[R] = (
    SendBatchHeld[R, DeferredSendBatch[R]] | NotSent[BatchItemRefused]
    | NotSent[CallerTransactionFailed[OutboxCallCallerCause]] | NotSent[InvalidCall[OutboxCallInvalid]]
    | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxSendBatchKeyedOutcome[R] = (
    SendBatchHeld[R, DeferredSendBatchKeyed[R]] | NotSent[BatchItemRefused]
    | NotSent[CallerTransactionFailed[OutboxCallCallerCause]] | NotSent[InvalidCall[OutboxCallInvalid]]
    | NotSent[DeployError[OutboxCallDeploy]]
)
type OutboxStartOutcome[R] = (
    StartHeld[R, DeferredStart[R]] | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotStarted[InvalidCall[OutboxCallInvalid]] | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxStartKeyedOutcome[R] = (
    StartHeld[R, DeferredStartKeyed[R]] | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotStarted[InvalidCall[OutboxCallInvalid]] | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxStartBatchOutcome[R] = (
    StartBatchHeld[R, DeferredStartBatch[R]] | NotStarted[BatchItemRefused]
    | NotStarted[CallerTransactionFailed[OutboxCallCallerCause]] | NotStarted[InvalidCall[OutboxCallInvalid]]
    | NotStarted[DeployError[OutboxCallDeploy]]
)
type OutboxStartBatchKeyedOutcome[R] = (
    StartBatchHeld[R, DeferredStartBatchKeyed[R]] | NotStarted[BatchItemRefused]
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
    RerunHeld[R, DeferredRerun[R]] | NotRerun[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotRerun[InvalidCall[OutboxCallInvalid]] | NotRerun[DeployError[OutboxCallDeploy]]
)
type OutboxRerunKeyedOutcome[R] = (
    RerunHeld[R, DeferredRerunKeyed[R]] | NotRerun[CallerTransactionFailed[OutboxCallCallerCause]]
    | NotRerun[InvalidCall[OutboxCallInvalid]] | NotRerun[DeployError[OutboxCallDeploy]]
)

# Reads
type StateReadOutcome[S] = (
    Found[S] | _ReadTarget | NotRead[InvalidCall[ReadStateInvalid]] | NotRead[DeployError[ReadStateDeploy]]
    | NotRead[TransientError[ReadStateTransient]]
)
type WorkflowRunOfIdOutcome = (
    Found[EncodedWorkflowRunRef] | NotRead[RunNotFound] | NotRead[RunDroppedByRetention]
    | NotRead[RunNotFoundMayStillCommit] | NotRead[DeployError[ReadByIdDeploy]] | NotRead[TransientError[ReadByIdTransient]]
)
"""`app.workflow_run(id)`: the ref of the form that the run has."""
type InputReadOutcome[V] = (
    Found[V] | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[ReadValueInvalid]]
    | NotRead[DeployError[ReadValueDeploy]] | NotRead[TransientError[ReadValueTransient]]
)
type PublishedReadOutcome[V] = (
    Published[V] | NotPublishedYet | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[ReadPublishedInvalid]]
    | NotRead[DeployError[ReadPublishedDeploy]] | NotRead[TransientError[ReadPublishedTransient]]
)
type StepsReadOutcome = (
    Found[Page[StepFacts]] | _ReadTarget | NotRead[InvalidCall[ReadPagesInvalid]] | NotRead[DeployError[ReadPagesDeploy]]
    | NotRead[TransientError[ReadPagesTransient]]
)
type GraphStepsReadOutcome = StepsReadOutcome | NotRead[GraphNotBuiltYet]
type StepReadOutcome[S] = (
    Found[S] | NotRead[StepNotRecordedYet] | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[ReadStepInvalid]]
    | NotRead[DeployError[ReadStepDeploy]] | NotRead[TransientError[ReadStepTransient]]
)
type NodeReadOutcome[S] = (
    Found[S] | NotRead[StepNotInGraph] | NotRead[GraphNotBuiltYet] | _ReadTarget | NotRead[ValueErased]
    | NotRead[InvalidCall[ReadStepInvalid]] | NotRead[DeployError[ReadStepDeploy]] | NotRead[TransientError[ReadStepTransient]]
)
type AttemptsReadOutcome = (
    Found[tuple[AttemptFacts, ...]] | _ReadTarget | NotRead[InvalidCall[ReadStateInvalid]]
    | NotRead[DeployError[ReadStateDeploy]] | NotRead[TransientError[ReadStateTransient]]
)
type EndHooksReadOutcome = (
    Found[EndHooksStarted] | SubjectNotEnded | _ReadTarget | NotRead[InvalidCall[ReadStateInvalid]]
    | NotRead[DeployError[ReadStateDeploy]] | NotRead[TransientError[ReadStateTransient]]
)
type StepEndHooksReadOutcome = (
    Found[EndHooksStarted] | SubjectNotEnded | NotRead[StepNotRecordedYet] | _ReadTarget
    | NotRead[InvalidCall[ReadEndHooksInvalid]] | NotRead[DeployError[ReadEndHooksDeploy]]
    | NotRead[TransientError[ReadEndHooksTransient]]
)
type NodeEndHooksReadOutcome = (
    Found[EndHooksStarted] | SubjectNotEnded | NotRead[StepNotInGraph] | NotRead[GraphNotBuiltYet] | _ReadTarget
    | NotRead[InvalidCall[ReadEndHooksInvalid]] | NotRead[DeployError[ReadEndHooksDeploy]]
    | NotRead[TransientError[ReadEndHooksTransient]]
)
type HistoryReadOutcome = (
    Found[Page[tuple[datetime, WorkflowRunEvent]]] | _ReadTarget | NotRead[InvalidCall[ReadPagesInvalid]]
    | NotRead[DeployError[ReadPagesDeploy]] | NotRead[TransientError[ReadPagesTransient]]
)
type ListRunsOutcome = (
    Found[RunPage] | NotRead[InvalidCall[ListRunsInvalid]] | NotRead[DeployError[ListRunsDeploy]]
    | NotRead[TransientError[ListRunsTransient]]
)

# Waits
type _WaitFailure = (
    _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[WaitRunInvalid]] | NotRead[DeployError[WaitRunDeploy]]
    | NotRead[TransientError[WaitRunTransient]]
)
type TaskWaitOutcome[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[TaskRunEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[TaskRunEndCancel]]
    | NotCompleted[DeadlinePassed[TaskRunEndDeadline]] | StillOpen[TaskRunStateCode] | _WaitFailure
)
type DurableWaitOutcome[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[WorkflowRunEndFailure]] | NotCompleted[FailedOutcomeReturned]
    | NotCompleted[Cancelled[WorkflowRunEndCancel]] | NotCompleted[DeadlinePassed[WorkflowRunEndDeadline]]
    | StillOpen[WorkflowRunStateCode] | _WaitFailure
)
type GraphWaitOutcome[T] = (
    Completed[T] | NotCompleted[BuiltInFailure[WorkflowRunEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[WorkflowRunEndCancel]]
    | NotCompleted[DeadlinePassed[WorkflowRunEndDeadline]] | NotCompleted[EndJoinNotMet]
    | StillOpen[WorkflowRunStateCode] | _WaitFailure
)
type ChangeWaitOutcome = (
    Seen[WorkflowRunFacts] | NoChangeYet[WorkflowRunStateCode] | _ReadTarget | NotRead[InvalidCall[WaitChangeInvalid]]
    | NotRead[DeployError[WaitChangeDeploy]] | NotRead[TransientError[WaitChangeTransient]]
)
type TokenChangeWaitOutcome = (
    Seen[WorkflowRunFacts] | NoChangeYet[WorkflowRunStateCode] | _ReadTarget | NotRead[TokenOfAnotherRun]
    | NotRead[InvalidCall[WaitChangeAfterInvalid]] | NotRead[DeployError[WaitChangeAfterDeploy]]
    | NotRead[TransientError[WaitChangeAfterTransient]]
)
type ReplyWaitOutcome[V] = (
    Replied[V] | ReplyNotComing | StillOpen[WorkflowRunStateCode] | NotRead[RunDroppedByRetention] | NotRead[ValueErased]
    | NotRead[InvalidCall[WaitReplyInvalid]] | NotRead[DeployError[WaitReplyDeploy]]
    | NotRead[TransientError[WaitReplyTransient]]
)
type PublishedWaitOutcome[V, S] = (
    Seen[V] | NoMoreValues | NoNewValueYet[S] | _ReadTarget | NotRead[ValueErased]
    | NotRead[InvalidCall[WaitPublishedInvalid]] | NotRead[DeployError[WaitPublishedDeploy]] | NotRead[TransientError[WaitPublishedTransient]]
)
type TokenPublishedWaitOutcome[V, S] = (
    Seen[V] | NoMoreValues | NoNewValueYet[S] | _ReadTarget | NotRead[TokenOfAnotherRun] | NotRead[ValueErased]
    | NotRead[InvalidCall[WaitPublishedAfterInvalid]] | NotRead[DeployError[WaitPublishedAfterDeploy]]
    | NotRead[TransientError[WaitPublishedAfterTransient]]
)
type OutputWaitOutcome = (
    OutputRead | OutputCut | OutputDone | NoOutputYet | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[WaitOutputInvalid]]
    | NotRead[DeployError[WaitOutputDeploy]] | NotRead[TransientError[WaitOutputTransient]]
)

# Commands
type _CommandFailure = (
    NotApplied[InvalidCall[CommandInvalid]] | NotApplied[DeployError[CommandDeploy]]
    | NotApplied[TransientError[CommandTransient]]
)
type TaskCancelOutcome = (
    Applied | AlreadyInTargetState | NotApplied[CancelRefusedTaskRunning]
    | NotApplied[TaskRunIsStepOfWorkflowRun] | _CommandTarget | _CommandFailure | MaybeApplied
)
type WorkflowCommandOutcome = (
    Applied | AlreadyInTargetState | NotApplied[CommandNotAllowedInState]
    | _CommandTarget | _CommandFailure | MaybeApplied
)
"""`cancel` of a workflow run, `pause`, `resume`, `fail`."""
type UnblockOutcome = (
    Applied | AlreadyInTargetState | NotApplied[CommandNotAllowedInState]
    | NotApplied[NotQuarantined] | NotApplied[QuarantineNotCurrent] | _CommandTarget | _CommandFailure | MaybeApplied
)
type RequestEndOutcome = (
    EndRequestRecorded | EarlierEndRequestKept | NotApplied[CommandNotAllowedInState]
    | _CommandTarget | NotApplied[InvalidCall[CommandRequestEndInvalid]] | NotApplied[DeployError[CommandRequestEndDeploy]]
    | NotApplied[TransientError[CommandRequestEndTransient]] | MaybeApplied
)
type MoveToVersionOutcome = (
    VersionMoveRecorded | NotApplied[CommandNotAllowedInState]
    | NotApplied[VersionMoveChangesRunLimit] | NotApplied[VersionMoveDropsBufferedSignal] | _CommandTarget
    | NotApplied[InvalidCall[CommandMoveVersionInvalid]] | NotApplied[DeployError[CommandMoveVersionDeploy]]
    | NotApplied[TransientError[CommandMoveVersionTransient]] | MaybeApplied
)
# The no-wait app (attempt.app) adds CommandOnOwnRun and AttemptLostClaim.
type NoWaitTaskCancelOutcome = TaskCancelOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitWorkflowCommandOutcome = WorkflowCommandOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitUnblockOutcome = UnblockOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitRequestEndOutcome = RequestEndOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitMoveToVersionOutcome = MoveToVersionOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
# A durable body's commands are recorded: no transient or deployment fault, no Maybe.
type RecordedTaskCancelOutcome = (
    Applied | AlreadyInTargetState | NotApplied[CancelRefusedTaskRunning] | NotApplied[TaskRunIsStepOfWorkflowRun]
    | NotApplied[CommandOnOwnRun] | _CommandTarget | NotApplied[InvalidCall[RecordedCommandInvalid]]
)
type RecordedWorkflowCommandOutcome = (
    Applied | AlreadyInTargetState | NotApplied[CommandNotAllowedInState] | NotApplied[CommandOnOwnRun] | _CommandTarget
    | NotApplied[InvalidCall[RecordedCommandInvalid]]
)
type RecordedUnblockOutcome = (
    Applied | AlreadyInTargetState | NotApplied[CommandNotAllowedInState] | NotApplied[NotQuarantined]
    | NotApplied[QuarantineNotCurrent] | NotApplied[CommandOnOwnRun] | _CommandTarget
    | NotApplied[InvalidCall[RecordedCommandInvalid]]
)
type RecordedRequestEndOutcome = (
    EndRequestRecorded | EarlierEndRequestKept | NotApplied[CommandNotAllowedInState] | NotApplied[CommandOnOwnRun]
    | _CommandTarget | NotApplied[InvalidCall[RecordedRequestEndInvalid]]
)
type RecordedMoveToVersionOutcome = (
    VersionMoveRecorded | NotApplied[CommandNotAllowedInState] | NotApplied[VersionMoveChangesRunLimit]
    | NotApplied[VersionMoveDropsBufferedSignal] | NotApplied[CommandOnOwnRun] | _CommandTarget
    | NotApplied[InvalidCall[RecordedMoveVersionInvalid]]
)

# Schedules, queues, limits, the feed, operations
type ScheduleCreateOutcome = (
    ScheduleCreated | ScheduleAlreadyCreated | ScheduleNameTaken | ScheduleNotCreated[InvalidCall[ScheduleCreateInvalid]]
    | ScheduleNotCreated[DeployError[ScheduleCreateDeploy]] | ScheduleNotCreated[TransientError[ScheduleCreateTransient]] | MaybeScheduleCreated
)
type ScheduleChangeOutcome = (
    Applied | AlreadyInTargetState | NotApplied[ScheduleOwnedByCode]
    | NotApplied[ScheduleWasRemoved] | NotApplied[InvalidCall[ScheduleChangeInvalid]]
    | NotApplied[DeployError[ScheduleChangeDeploy]] | NotApplied[TransientError[ScheduleChangeTransient]] | MaybeApplied
)
type ScheduleRemoveOutcome = (
    Applied | AlreadyInTargetState | NotApplied[ScheduleOwnedByCode]
    | NotApplied[ScheduleWasRemoved] | NotApplied[InvalidCall[ScheduleCommandInvalid]]
    | NotApplied[DeployError[ScheduleCommandDeploy]] | NotApplied[TransientError[ScheduleCommandTransient]] | MaybeApplied
)
type SchedulePauseOutcome = (
    Applied | AlreadyInTargetState | NotApplied[ScheduleWasRemoved]
    | NotApplied[InvalidCall[ScheduleCommandInvalid]] | NotApplied[DeployError[ScheduleCommandDeploy]]
    | NotApplied[TransientError[ScheduleCommandTransient]] | MaybeApplied
)
"""`schedules.pause` and `schedules.resume`."""
type ScheduleFireOutcome = (
    Fired | AlreadyFired | NotFired[FireTimeTakenByAnotherRun] | NotFired[RunLimitFull]
    | NotFired[IdRangeClosed] | NotFired[ScheduleWasRemoved] | NotFired[InvalidCall[ScheduleFireInvalid]]
    | NotFired[DeployError[ScheduleFireDeploy]] | NotFired[TransientError[ScheduleFireTransient]] | MaybeFired
)
type ScheduleStateOutcome = (
    Found[ScheduleState] | NotRead[ScheduleWasRemoved] | NotRead[InvalidCall[ScheduleReadInvalid]]
    | NotRead[DeployError[ScheduleReadDeploy]] | NotRead[TransientError[ScheduleReadTransient]]
)
type ScheduleFiresOutcome = (
    Found[Page[Fire]] | NotRead[ScheduleWasRemoved] | NotRead[InvalidCall[ScheduleFiresInvalid]]
    | NotRead[DeployError[ScheduleFiresDeploy]] | NotRead[TransientError[ScheduleFiresTransient]]
)
type QueueStateOutcome = (
    Found[QueueState] | NotRead[InvalidCall[QueueReadInvalid]] | NotRead[DeployError[QueueReadDeploy]]
    | NotRead[TransientError[QueueReadTransient]]
)
type QueueCommandOutcome = (
    Applied | AlreadyInTargetState | NotApplied[InvalidCall[QueueCommandInvalid]]
    | NotApplied[DeployError[QueueCommandDeploy]] | NotApplied[TransientError[QueueCommandTransient]] | MaybeApplied
)
"""`queues.pause` and `queues.resume`."""
type SetMaxOpenOutcome = (
    MaxOpenChanged | NotApplied[InvalidCall[LimitCommandInvalid]]
    | NotApplied[DeployError[LimitCommandDeploy]] | NotApplied[TransientError[LimitCommandTransient]] | MaybeApplied
)
type LimitStateOutcome = (
    Found[RunLimitState] | NotRead[InvalidCall[LimitReadInvalid]] | NotRead[DeployError[LimitReadDeploy]]
    | NotRead[TransientError[LimitReadTransient]]
)
type LimitRunsOutcome = (
    Found[RunPage] | NotRead[InvalidCall[LimitListInvalid]] | NotRead[DeployError[LimitListDeploy]]
    | NotRead[TransientError[LimitListTransient]]
)
type FeedRegisterOutcome = (
    ReaderRegistered | ReaderAlreadyRegistered | ReaderNotRegistered[InvalidCall[FeedRegisterInvalid]]
    | ReaderNotRegistered[DeployError[FeedRegisterDeploy]] | ReaderNotRegistered[TransientError[FeedRegisterTransient]] | MaybeReaderRegistered
)
type FeedUnregisterOutcome = (
    ReaderRemoved | ReaderAlreadyAbsent | ReaderNotRemoved[InvalidCall[FeedUnregisterInvalid]]
    | ReaderNotRemoved[DeployError[FeedUnregisterDeploy]] | ReaderNotRemoved[TransientError[FeedUnregisterTransient]] | MaybeReaderRemoved
)
type FeedReadOutcome = (
    FeedWindow | FeedEmpty | NotRead[FeedGap] | NotRead[FeedReaderNotRegistered] | NotRead[FeedPositionAheadOfReader]
    | NotRead[InvalidCall[FeedReadInvalid]] | NotRead[DeployError[FeedReadDeploy]] | NotRead[TransientError[FeedReadTransient]]
    | MaybeAcknowledged
)
type _OpsReadFailure = NotRead[DeployError[OpsReadDeploy]] | NotRead[TransientError[OpsReadTransient]]
type FeedPositionOutcome = Found[FeedPosition] | _OpsReadFailure
type HealthOutcome = Found[HealthReport] | _OpsReadFailure
type DatabaseTimeOutcome = Found[datetime] | _OpsReadFailure
type DrainWorkerOutcome = (
    Applied | AlreadyInTargetState | NotApplied[WorkerNotFound]
    | NotApplied[WorkerAlreadyDeclaredDead] | NotApplied[InvalidCall[OpsDrainInvalid]]
    | NotApplied[DeployError[OpsDrainDeploy]] | NotApplied[TransientError[OpsDrainTransient]] | MaybeApplied
)
type RegisteredWorkflowOutcome = (
    Found[RegisteredWorkflow] | NotRead[InvalidCall[OpsRegisteredWorkflowInvalid]]
    | NotRead[DeployError[OpsRegisteredWorkflowDeploy]] | NotRead[TransientError[OpsRegisteredWorkflowTransient]]
)
type LiveCheckOutcome = (
    LiveCheckPassed | LiveCheckReport | NotChecked[DeployError[OpsReadDeploy]]
    | NotChecked[TransientError[OpsReadTransient]]
)
type ReplayTestOutcome = (
    ReplayClean | ReplayFoundProblems | ReplayIncomplete | NotTested[InvalidCall[ReplayTestInvalid]]
    | NotTested[DeployError[ReplayTestDeploy]] | NotTested[TransientError[ReplayTestTransient]]
)
type OutboxInstallOutcome = (
    OutboxInstalled | OutboxAlreadyCurrent | OutboxNotInstalled[InvalidCall[OutboxInstallInvalid]]
    | OutboxNotInstalled[DeployError[OutboxInstallDeploy]] | OutboxNotInstalled[TransientError[OutboxInstallTransient]]
)

# Task attempts and durable bodies
type AttemptPublishedReadOutcome[V] = (
    Published[V] | NotPublishedYet | NotRead[ValueErased] | NotRead[InvalidCall[ReadPublishedInvalid]]
    | NotRead[DeployError[ReadPublishedDeploy]] | NotRead[TransientError[ReadPublishedTransient]]
)
type StepOutcome[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[StepEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[StepEndCancel]]
    | NotCompleted[DeadlinePassed[StepEndDeadline]]
)
"""`ctx.run_step`, `run_inline_step`, `run_database_step`: the declared errors `E` come as themselves."""
type ChildOutcome[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[ChildEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[ChildEndCancel]]
    | NotCompleted[DeadlinePassed[ChildEndDeadline]]
)
"""`ctx.run_child` of a durable function."""
type GraphChildOutcome[T] = ChildOutcome[T, Never] | NotCompleted[EndJoinNotMet]
"""`ctx.run_child` of a graph."""
type NodeOutcome[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[NodeEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[NodeEndCancel]]
    | NotCompleted[DeadlinePassed[NodeEndDeadline]] | NotCompleted[NodeSkipped] | NodeNotEnded
)
"""The outcome of a graph node that runs a task or a durable function."""
type GraphChildNodeOutcome[T] = NodeOutcome[T, Never] | NotCompleted[EndJoinNotMet]
"""The outcome of a graph node that runs a child graph."""
type RecordedSendOutcome[R] = Sent[R] | NotSent[InvalidCall[RecordedSendInvalid]] | NotSent[RunLimitFull]
"""`ctx.send` in a durable body: the replay handles the rest."""
type RecordedKeyedSendOutcome[R] = (
    Sent[R] | KeyConflict[R] | NotSent[InvalidCall[RecordedSendKeyedInvalid]] | NotSent[RunLimitFull]
)
type RecordedStartOutcome[R] = Started[R] | NotStarted[InvalidCall[RecordedSendInvalid]] | NotStarted[RunLimitFull]
type RecordedKeyedStartOutcome[R] = (
    Started[R] | KeyConflict[R] | NotStarted[InvalidCall[RecordedSendKeyedInvalid]] | NotStarted[RunLimitFull]
)
type RecordedSignalOutcome[S] = Signaled[S] | _SignalTarget | NotSignaled[InvalidCall[RecordedSignalInvalid]]
type RecordedSignalOrStartOutcome[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | KeyConflict[R] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[InvalidCall[RecordedSignalOrStartInvalid]]
)
type RecordedStateOutcome[S] = Found[S] | _ReadTarget | NotRead[InvalidCall[RecordedReadInvalid]]
type RecordedPublishedOutcome[V] = (
    Published[V] | NotPublishedYet | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[RecordedPublishedInvalid]]
)
# The answers of ChangeOf members inside ctx.wait_first and ctx.wait_all
type TaskEndChange[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[TaskRunEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[TaskRunEndCancel]]
    | NotCompleted[DeadlinePassed[TaskRunEndDeadline]] | RunEndedValueTooLarge | NotRead[WaitTargetRunsInsideWakeUp]
    | NotRead[ValueErased] | _ReadTarget | NotRead[InvalidCall[RecordedReadInvalid]]
)
type DurableEndChange[T, E] = (
    Completed[T] | E | NotCompleted[BuiltInFailure[WorkflowRunEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[WorkflowRunEndCancel]]
    | NotCompleted[DeadlinePassed[WorkflowRunEndDeadline]] | RunEndedValueTooLarge | NotRead[ValueErased]
    | _ReadTarget | NotRead[InvalidCall[RecordedReadInvalid]]
)
type GraphEndChange[T] = (
    Completed[T] | NotCompleted[BuiltInFailure[WorkflowRunEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[WorkflowRunEndCancel]]
    | NotCompleted[DeadlinePassed[WorkflowRunEndDeadline]] | NotCompleted[EndJoinNotMet] | RunEndedValueTooLarge
    | NotRead[ValueErased] | _ReadTarget | NotRead[InvalidCall[RecordedReadInvalid]]
)
type StateChange = Seen[WorkflowRunFacts] | NotRead[TokenOfAnotherRun] | _ReadTarget | NotRead[InvalidCall[RecordedReadInvalid]]
type PublishedChange[V] = (
    Seen[V] | NotRead[TokenOfAnotherRun] | NotRead[WaitTargetRunsInsideWakeUp] | NotRead[ValueErased] | _ReadTarget
    | NotRead[InvalidCall[RecordedPublishedInvalid]]
)
type ReplyChange[V] = Replied[V] | ReplyNotComing | NotRead[RunDroppedByRetention] | NotRead[ValueErased]

# --- What a body returns

type AttemptCallFailure = (
    NotSent | NotStarted | NotSignaled | NotSignaledOrStarted | NotApplied | NotRead
    | MaybeSent[AnyTaskRunRef, LostReplyCallAgain] | MaybeBatchSent[AnyTaskRunRef, LostReplyCallAgain]
    | MaybeStarted[AnyWorkflowRunRef, LostReplyCallAgain] | MaybeBatchStarted[AnyWorkflowRunRef, LostReplyCallAgain]
    | MaybeSignaled[SignalSent, LostReplyCallAgain]
    | MaybeSignaledOrStarted[AnyWorkflowRunRef, SignalSent, LostReplyCallAgain]
)
"""A failed outcome of an `attempt` call that the next attempt can safely repeat: a `Not...` outcome (nothing was
written), or the `Maybe...` of a KEYED call (`LostReplyCallAgain`: the same call again is safe). A task body may
return it: the attempt fails with that cause (`FAILED_OUTCOME_RETURNED`), and the retry policy decides. The `Maybe...`
of an unkeyed call (`LostReplyOnlyAsRepeat`: a repeat would write twice) and `OutcomeUnknowable` are not in it, so
returning one is a type error. A body that never looks at one ends with `UNHANDLED_MAYBE_OUTCOME`."""
type WorkflowCallFailure = (
    NotCompleted | NotSent | NotStarted | NotSignaled | NotSignaledOrStarted | NotApplied | NotRead
)
"""A failed outcome of a `ctx` call. A durable body may return it: the run ends as failed with that cause."""
type TaskResult[T, E: Error = Never] = Ok[T] | Err[E] | AttemptCallFailure | StopRequested
"""What a task body returns. `E` is the union of its declared errors (subclasses of `horsies.Error`); omit it when
there are none. A body that saw a stop request ends cleanly by returning the `StopRequested` that
`attempt.stop_request()` gave it: a cancel ends the run `Cancelled` with the request's cancel cause, `WORKER_DRAINING`
releases the attempt (no failure, no retry), and a timeout, a wake-up time limit or a lost claim keep their own end."""
# A task body has a clean end for a stop request: it returns the StopRequested of attempt.stop_request.
type DatabaseStepResult[T, E: Error = Never] = Ok[T] | Err[E] | AttemptCallFailure
"""What a database step body returns: a `TaskResult` with no `StopRequested`, as a step has no attempt that can stop at a
stop request. A failed outcome of a call of its transaction ends the step with `FAILED_OUTCOME_RETURNED`."""
type WorkflowResult[T, E: Error = Never] = Ok[T] | Err[E] | WorkflowCallFailure | EndRunCancelled | NewSegment
"""What a durable body returns. A declared error of a step is not here: the author says what it means for the run."""

type AnyOutcome = (
    Ok[object] | Err[object] | Sent | NotSent | MaybeSent | KeyConflict | BatchSent | MaybeBatchSent | Started
    | NotStarted | MaybeStarted | BatchStarted | MaybeBatchStarted | Signaled | NotSignaled | MaybeSignaled
    | SignaledOpenRun | StartedWithSignal | NotSignaledOrStarted | MaybeSignaledOrStarted | Rerun | NotRerun | MaybeRerun
    | SentOnCommit | BatchSentOnCommit | StartedOnCommit | BatchStartedOnCommit | RerunOnCommit
    | SendHeld | SendBatchHeld | StartHeld | StartBatchHeld
    | SignalHeld | SignalOrStartHeld | RerunHeld | CallNotCommittedYet | CallNotYetApplied | CallNotCommitted | Applied
    | AlreadyInTargetState | NotApplied | MaybeApplied | EndRequestRecorded | EarlierEndRequestKept
    | VersionMoveRecorded | MaxOpenChanged | ScheduleCreated | ScheduleAlreadyCreated | ScheduleNameTaken | ScheduleNotCreated | MaybeScheduleCreated | Fired
    | AlreadyFired | NotFired | MaybeFired | ReaderRegistered | ReaderAlreadyRegistered | ReaderNotRegistered | MaybeReaderRegistered
    | ReaderRemoved | ReaderAlreadyAbsent | ReaderNotRemoved | MaybeReaderRemoved | FeedWindow | FeedEmpty | MaybeAcknowledged | Completed
    | NotCompleted | StillOpen | NotRead | Replied | ReplyNotComing | Found | Published | NotPublishedYet | NoRunForKey
    | SubjectNotEnded | Seen | NoChangeYet | NoMoreValues | NoNewValueYet | OutputRead | OutputCut | OutputDone | NoOutputYet
    | RunEndedValueTooLarge | ReplayClean | ReplayFoundProblems | ReplayIncomplete | NotTested | LiveCheckPassed
    | LiveCheckReport | NotChecked | OutboxInstalled | OutboxAlreadyCurrent | OutboxNotInstalled
    | First[object] | Second[object] | Third[object] | Fourth[object]
    | Fifth[object] | Sixth[object] | Seventh[object] | Eighth[object]
)
"""Every outcome of a call (no base class joins them)."""

def ignore(outcome: AnyOutcome | Error) -> None:
    """The one deliberate discard of an outcome: it counts as looked at, so a failure there does not end the body.
    `_ = <horsies call>` is not a discard: horsies cannot see it, and `horsies check` names the line
    (`OUTCOME_DISCARDED_WITHOUT_IGNORE`)."""

