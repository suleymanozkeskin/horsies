# Perennial API v10, Python projection: the outcome of every call, as a value. No call raises (only PerennialDefect).
# - One set of names per verb. A write has three facts: it happened, it did not happen (`Not...`, nothing was written
#   and nothing will be), it may have happened (`Maybe...`). `Maybe...` is never a kind of `Not...`.
# - No class is a base of two outcomes, and no outcome is a `Reason`. Each outcome class is final.
# - Each `Not...` outcome is generic over its reason, and a call lists one member per reason, so the type checker
#   proves a `match` that names one reason. A coded reason carries the exact codes of its call (`_codes.pyi`).
# - Each type parameter has a default: `NotSent` alone means "NotSent with any reason".
# - A call that can only work or fail gives `Ok(value)` or `Err(reason)`.

from datetime import datetime
from typing import LiteralString, Never, Self, final
from uuid import UUID

from ._app import ConfigProblem, ReplayQuarantineGroup, ReplayReport, ShortSample
from ._codes import (
    ChildEndCancel, ChildEndDeadline, ChildEndFailure, CommandDeploy, CommandInvalid, VersionMoveDeploy,
    VersionMoveInvalid, VersionMoveTransient, CommandRequestEndDeploy, CommandRequestEndInvalid,
    CommandRequestEndTransient, CommandTransient, FeedReadDeploy, FeedReadInvalid, FeedReadTransient,
    FeedRegisterDeploy, FeedRegisterInvalid, FeedRegisterTransient, FeedUnregisterDeploy, FeedUnregisterInvalid,
    FeedUnregisterTransient, LimitSetMaxOpenDeploy, LimitSetMaxOpenInvalid, LimitSetMaxOpenTransient, LimitRunsReadDeploy,
    LimitRunsReadInvalid, LimitRunsReadTransient, LimitReadDeploy, LimitReadInvalid, LimitReadTransient, ListRunsDeploy,
    ListRunsInvalid, ListRunsTransient, NodeEndCancel, NodeEndDeadline, NodeEndFailure, WorkerDrainDeploy,
    WorkerDrainInvalid, WorkerDrainTransient, OpsReadDeploy, OpsReadTransient, OpsRegisteredWorkflowDeploy,
    OpsRegisteredWorkflowInvalid, OpsRegisteredWorkflowTransient, OutboxInstallDeploy, OutboxInstallInvalid,
    OutboxInstallTransient, ParseHeldCallInvalid, ParseInvalid, QueueCommandDeploy, QueueCommandInvalid,
    TaskCommandDeploy, TaskCommandInvalid, TaskCommandTransient, TaskStateReadDeploy, TaskStateReadInvalid,
    TaskStateReadTransient, QueueCommandTransient, QueueReadDeploy, QueueReadInvalid, QueueReadTransient, ReadByIdDeploy,
    ReadByIdTransient, DurableStepEndHooksReadDeploy, DurableStepEndHooksReadInvalid, DurableStepEndHooksReadTransient,
    GraphStepEndHooksReadDeploy, GraphStepEndHooksReadInvalid, GraphStepEndHooksReadTransient, ReadPagesDeploy,
    ReadPagesInvalid, ReadPagesTransient, PublishedReadDeploy, PublishedReadInvalid, PublishedReadTransient,
    StateReadDeploy, StateReadInvalid, StateReadTransient, DurableStepReadDeploy, GraphStepReadDeploy,
    DurableStepReadInvalid, GraphStepReadInvalid, DurableStepReadTransient, GraphStepReadTransient, InputReadDeploy,
    InputReadInvalid, InputReadTransient, RecordedCommandInvalid, RecordedVersionMoveDeploy, RecordedVersionMoveInvalid,
    RecordedPublishedReadInvalid, RecordedReadInvalid, RecordedRequestEndInvalid, RecordedSendInvalid,
    RecordedKeyedSendInvalid, RecordedSignalInvalid, RecordedSignalOrStartInvalid, RepeatTaskRerunDeploy,
    RepeatWorkflowRerunDeploy, RepeatBatchSendDeploy, RepeatBatchSendInvalid, RepeatSendDeploy, RepeatSendInvalid,
    RepeatSignalDeploy, RepeatSignalInvalid, RepeatSignalOrStartDeploy, RepeatSignalOrStartInvalid,
    RepeatBatchStartDeploy, RepeatBatchStartInvalid, RepeatStartDeploy,
    RepeatStartInvalid, ReplayTestDeploy, ReplayTestInvalid, ReplayTestTransient, TaskRerunDeploy, TaskRerunInvalid,
    KeyedTaskRerunDeploy, KeyedTaskRerunInvalid, KeyedTaskRerunTransient, TaskRerunTransient, WorkflowRerunDeploy,
    WorkflowRerunInvalid, KeyedWorkflowRerunDeploy, KeyedWorkflowRerunInvalid, KeyedWorkflowRerunTransient,
    WorkflowRerunTransient, RunForKeyDeploy, RunForKeyInvalid, RunForKeyTransient, ScheduleChangeDeploy,
    ScheduleChangeInvalid, ScheduleChangeTransient, SchedulePauseDeploy, SchedulePauseInvalid, SchedulePauseTransient,
    ScheduleCreateDeploy, ScheduleCreateInvalid, ScheduleCreateTransient, ScheduleFireDeploy, ScheduleFireInvalid,
    ScheduleFireTransient, ScheduleFiresDeploy, ScheduleFiresInvalid, ScheduleFiresTransient, ScheduleReadDeploy,
    ScheduleReadInvalid, ScheduleReadTransient, BatchSendDeploy, BatchSendInvalid, KeyedBatchSendDeploy,
    KeyedBatchSendInvalid, KeyedBatchSendTransient, BatchSendTransient, SendDeploy, SendInvalid, KeyedSendDeploy,
    KeyedSendInvalid, KeyedSendTransient, SendTransient, SignalDeploy, SignalInvalid, SignalOrStartDeploy,
    SignalOrStartInvalid, SignalOrStartTransient, SignalTransient, BatchStartDeploy, BatchStartInvalid,
    KeyedBatchStartDeploy, KeyedBatchStartInvalid, KeyedBatchStartTransient, BatchStartTransient, StartDeploy,
    StartInvalid, KeyedStartDeploy, KeyedStartInvalid, KeyedStartTransient, StartTransient, StepEndCancel,
    StepEndDeadline, StepEndFailure, TaskRunEndCancel, TaskRunEndDeadline, TaskRunEndFailure, TokenChangeWaitDeploy,
    TokenChangeWaitInvalid, TokenChangeWaitTransient, ChangeWaitDeploy, ChangeWaitInvalid, ChangeWaitTransient,
    OutputWaitDeploy, OutputWaitInvalid, OutputWaitTransient, TokenPublishedWaitDeploy, TokenPublishedWaitInvalid,
    TokenPublishedWaitTransient, PublishedWaitDeploy, PublishedWaitInvalid, PublishedWaitTransient, ReplyWaitDeploy,
    ReplyWaitInvalid, ReplyWaitTransient, RunWaitDeploy, RunWaitInvalid, RunWaitTransient, WorkflowRunEndCancel,
    WorkflowRunEndDeadline, WorkflowRunEndFailure, RepeatKeyedBatchSendDeploy, RepeatKeyedBatchSendInvalid,
    RepeatKeyedBatchStartDeploy, RepeatKeyedBatchStartInvalid, RepeatKeyedSendDeploy, RepeatKeyedSendInvalid,
    RepeatKeyedStartDeploy, RepeatKeyedStartInvalid, RepeatKeyedTaskRerunDeploy, RepeatKeyedWorkflowRerunDeploy,
)
from ._context import EndRunCancelled, NewSegment
from ._definitions import Error
from ._reasons import (
    AttemptLostClaim, BatchItemKeyConflict, BatchItemRefused, BatchItemRunLimitFull, BuiltInFailure,
    CancelRefusedTaskRunning, Cancelled, CommandNotAllowedInState, CommandOnOwnRun, DeadlinePassed, DeployError,
    EndJoinNotMet, FailedOutcomeReturned, FeedGap, FeedPositionAheadOfReader, FeedReaderNotRegistered,
    FireTimeTakenByAnotherRun, GraphNotBuiltYet, IdRangeClosed, InvalidCall, KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever, KeyRunEnding, LostReply, LostReplyCallAgain, LostReplyOnlyAsRepeat,
    LostReplyReadsTheState, MaybeReason, NodeSkipped, NotQuarantined, OutcomeUnknowable, QuarantineNotCurrent,
    Reason, RepeatRefusedFirstCallNotCommitted, RerunRefusedSourceCompleted, RerunRefusedSourceNotEnded,
    RerunSourceIsChild, RunAlreadyEnded, RunDroppedByRetention, RunDroppedOutsideRetention, RunEndReason, RunLimitFull, RunNotFound,
    RunNotFoundMayStillCommit, RunOfAnotherDefinition, ScheduleOwnedByCode, ScheduleWasRemoved, SignalBufferFull,
    SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding, StepNotInGraph, StepNotRecordedYet,
    TaskRunIsStepOfWorkflowRun, TokenOfAnotherRun, TransientError, ValueErased, VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal, WaitTargetRunsInsideWakeUp, WorkerAlreadyDeclaredDead, WorkerNotFound,
)
from ._runs import (
    AnyRunRef, AnyTaskRunRef, AnyWorkflowRunRef, AttemptFacts, DurableRunRef, EncodedError, EncodedTaskRunRef,
    EncodedValue, EncodedWorkflowRunRef, GraphRunRef, EndHooksStarted, EventAtPosition, FeedEvent,
    FeedPosition, Fire, HealthReport, KeyedRun, OnTest, OutputChunk, OutputPosition, Page, RunsAlone, SharesProcess, QueueState, RegisteredWorkflow, RunEndKind,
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
    """The send committed: this call made `run`."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class AlreadySent[R = AnyTaskRunRef]:
    """Keyed calls only: an earlier, equal send made `run`. This call wrote nothing, and its options had no effect."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class NotSent[R: Reason = Reason]:
    """Nothing was sent, and nothing will be."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> R: ...

@final
class MaybeSent[R = AnyTaskRunRef, M: MaybeReason = MaybeReason]:
    """The send may have committed. `run` is the run it has if it exists. `app.repeat(maybe)` repairs it. `to_text()`
    stores it (it holds the input: private data)."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeSent[R, LostReply]) -> str: ...

@final
class MaybeKeyedSent[R = AnyTaskRunRef, M: MaybeReason = MaybeReason]:
    """The keyed send may have committed. `run` is the run that this call made if it committed; the key can name another
    run. The same call again repairs it, and so does `app.repeat(maybe)`. `to_text()` stores it (private data)."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeKeyedSent[R, LostReply]) -> str: ...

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
class KeyedBatchSent[R = AnyTaskRunRef]:
    """Every item of the keyed batch has its run: one answer per item, in input order. This call made the run
    (`Sent`), or an earlier, equal call did (`AlreadySent`)."""
    __match_args__ = ("answers",)
    @property
    def answers(self) -> tuple[Sent[R] | AlreadySent[R], ...]: ...

@final
class MaybeBatchSent[R = AnyTaskRunRef, M: MaybeReason = MaybeReason]:
    """The batch may have committed. `runs` are the runs it has if it exists, in input order."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def runs(self) -> tuple[R, ...]: ...
    def to_text(self: MaybeBatchSent[R, LostReply]) -> str: ...

@final
class MaybeKeyedBatchSent[R = AnyTaskRunRef, M: MaybeReason = MaybeReason]:
    """The keyed batch may have committed. `runs` are the runs that this call made if it committed; a key can name
    another run. The same call again repairs it, and so does `app.repeat(maybe)`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def runs(self) -> tuple[R, ...]: ...
    def to_text(self: MaybeKeyedBatchSent[R, LostReply]) -> str: ...

# --- start, start_keyed, start_batch, start_batch_keyed

@final
class Started[R = AnyWorkflowRunRef]:
    """The start committed: this call made `run`."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class AlreadyStarted[R = AnyWorkflowRunRef]:
    """Keyed calls only: an earlier, equal start made `run`. This call wrote nothing, and its options had no effect."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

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
class MaybeKeyedStarted[R = AnyWorkflowRunRef, M: MaybeReason = MaybeReason]:
    """The keyed start may have committed. `run` is the run that this call made if it committed; the key can name
    another run. The same call again repairs it, and so does `app.repeat(maybe)`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeKeyedStarted[R, LostReply]) -> str: ...

@final
class BatchStarted[R = AnyWorkflowRunRef]:
    """Every item of the batch committed in one transaction: one answer per item, in input order."""
    __match_args__ = ("answers",)
    @property
    def answers(self) -> tuple[Started[R], ...]: ...

@final
class KeyedBatchStarted[R = AnyWorkflowRunRef]:
    """Every item of the keyed batch has its run: one answer per item, in input order. This call made the run
    (`Started`), or an earlier, equal call did (`AlreadyStarted`)."""
    __match_args__ = ("answers",)
    @property
    def answers(self) -> tuple[Started[R] | AlreadyStarted[R], ...]: ...

@final
class MaybeBatchStarted[R = AnyWorkflowRunRef, M: MaybeReason = MaybeReason]:
    """The batch may have committed. `runs` are the runs it has if it exists, in input order."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def runs(self) -> tuple[R, ...]: ...
    def to_text(self: MaybeBatchStarted[R, LostReply]) -> str: ...

@final
class MaybeKeyedBatchStarted[R = AnyWorkflowRunRef, M: MaybeReason = MaybeReason]:
    """The keyed batch may have committed. `runs` are the runs that this call made if it committed; a key can name
    another run. The same call again repairs it, and so does `app.repeat(maybe)`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def runs(self) -> tuple[R, ...]: ...
    def to_text(self: MaybeKeyedBatchStarted[R, LostReply]) -> str: ...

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
    """The signal may have committed. It had no dedup key: `app.repeat(maybe)` repairs it."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    def to_text(self: MaybeSignaled[S, LostReply]) -> str: ...
    def _sent_type(self) -> S: ...

@final
class MaybeKeyedSignaled[S = SignalSent, M: MaybeReason = MaybeReason]:
    """The signal with a dedup key may have committed. The same call again repairs it, and so does `app.repeat(maybe)`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    def to_text(self: MaybeKeyedSignaled[S, LostReply]) -> str: ...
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
    """The call may have committed. `run` is the run a start would make. `retry` is `SAME_CALL_AGAIN` with a dedup key:
    the same call again is safe while the key names the run, and a signal that was written answers
    `SignalDelivery.DUPLICATE`. Without one it is `ONLY_AS_REPEAT`: `app.repeat` repairs it."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeSignaledOrStarted[R, S, LostReply]) -> str: ...
    def _sent_type(self) -> S: ...

# --- rerun, rerun_keyed

@final
class Rerun[R = AnyRunRef]:
    """The rerun committed: `run` is the new run, which this call made."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

@final
class AlreadyRerun[R = AnyRunRef]:
    """Keyed calls only: an earlier, equal rerun made `run`. This call wrote nothing, and its options had no effect."""
    __match_args__ = ("run",)
    @property
    def run(self) -> R: ...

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

@final
class MaybeKeyedRerun[R = AnyRunRef, M: MaybeReason = MaybeReason]:
    """The keyed rerun may have committed. `run` is the run that this call made if it committed; the key can name
    another run. The same call again repairs it, and so does `app.repeat(maybe)`."""
    __match_args__ = ("reason",)
    @property
    def reason(self) -> M: ...
    @property
    def run(self) -> R: ...
    def to_text(self: MaybeKeyedRerun[R, LostReply]) -> str: ...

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

class HeldCall:
    """A call held in a caller transaction, of one verb (the base of the per-verb held calls; subclassed only by
    Perennial). After the commit Perennial applies it; `app.held_answer(call)` on a per-verb held call reads the
    answer of that verb. `to_text()` stores it; `HeldCall.parse(text)` reads it back as `AnyHeldCall`, whose
    variant a `match` narrows before `held_answer`."""
    # One held-call type per held verb; no program matches the answers of every verb. pyright expands a union
    # argument over the overloads of held_answer, so Python narrows by match (TypeScript and Rust refuse the union).
    @property
    def id(self) -> UUID:
        """The id of the held call. A `HeldCallRefusedEvent` of the call has the same id."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[AnyHeldCall] | Err[InvalidCall[ParseHeldCallInvalid]]: ...

@final
class HeldSend[R = AnyTaskRunRef](HeldCall):
    """A held unkeyed send. `app.held_answer(call)` gives `HeldSendAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldKeyedSend[R = AnyTaskRunRef](HeldCall):
    """A held keyed send. `app.held_answer(call)` gives `HeldKeyedSendAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldBatchSend[R = AnyTaskRunRef](HeldCall):
    """A held unkeyed send batch. `app.held_answer(call)` gives `HeldBatchSendAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldKeyedBatchSend[R = AnyTaskRunRef](HeldCall):
    """A held keyed send batch. `app.held_answer(call)` gives `HeldKeyedBatchSendAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldStart[R = AnyWorkflowRunRef](HeldCall):
    """A held unkeyed start. `app.held_answer(call)` gives `HeldStartAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldKeyedStart[R = AnyWorkflowRunRef](HeldCall):
    """A held keyed start. `app.held_answer(call)` gives `HeldKeyedStartAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldBatchStart[R = AnyWorkflowRunRef](HeldCall):
    """A held unkeyed start batch. `app.held_answer(call)` gives `HeldBatchStartAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldKeyedBatchStart[R = AnyWorkflowRunRef](HeldCall):
    """A held keyed start batch. `app.held_answer(call)` gives `HeldKeyedBatchStartAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldSignal[S = SignalSent](HeldCall):
    """A held signal. `app.held_answer(call)` gives `HeldSignalAnswer[S]` or a pending answer."""
    def _sent_type(self) -> S: ...

@final
class HeldSignalOrStart[R = AnyWorkflowRunRef, S = SignalSent](HeldCall):
    """A held signal_or_start. `app.held_answer(call)` gives `HeldSignalOrStartAnswer[R, S]` or a pending answer."""
    def _run_type(self) -> R: ...
    def _sent_type(self) -> S: ...

@final
class HeldRerun[R = AnyRunRef](HeldCall):
    """A held unkeyed rerun. `app.held_answer(call)` gives `HeldRerunAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

@final
class HeldKeyedRerun[R = AnyRunRef](HeldCall):
    """A held keyed rerun. `app.held_answer(call)` gives `HeldKeyedRerunAnswer[R]` or a pending answer."""
    def _run_type(self) -> R: ...

type AnyHeldCall = (
    HeldSend[EncodedTaskRunRef] | HeldKeyedSend[EncodedTaskRunRef] | HeldBatchSend[EncodedTaskRunRef]
    | HeldKeyedBatchSend[EncodedTaskRunRef] | HeldStart[EncodedWorkflowRunRef]
    | HeldKeyedStart[EncodedWorkflowRunRef] | HeldBatchStart[EncodedWorkflowRunRef]
    | HeldKeyedBatchStart[EncodedWorkflowRunRef] | HeldSignal[SignalSent]
    | HeldSignalOrStart[EncodedWorkflowRunRef, SignalSent] | HeldRerun[EncodedTaskRunRef | EncodedWorkflowRunRef]
    | HeldKeyedRerun[EncodedTaskRunRef | EncodedWorkflowRunRef]
)
"""A stored held call read back by `HeldCall.parse`, with its values left encoded: one variant per held verb."""

@final
class SendHeld[R = AnyTaskRunRef, D: HeldCall = HeldSend[AnyTaskRunRef]]:
    """The send is held in the caller transaction; after the commit Perennial applies it. `run` is the run it makes if
    the apply works; `app.held_answer(call)` reads the answer."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> D: ...

@final
class SendBatchHeld[R = AnyTaskRunRef, D: HeldCall = HeldBatchSend[AnyTaskRunRef]]:
    """The batch is held in the caller transaction; after the commit Perennial applies it."""
    __match_args__ = ("runs", "call")
    @property
    def runs(self) -> tuple[R, ...]: ...
    @property
    def call(self) -> D: ...

@final
class StartHeld[R = AnyWorkflowRunRef, D: HeldCall = HeldStart[AnyWorkflowRunRef]]:
    """The start is held in the caller transaction; after the commit Perennial applies it. `run` is the run it makes
    if the apply works."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> D: ...

@final
class StartBatchHeld[R = AnyWorkflowRunRef, D: HeldCall = HeldBatchStart[AnyWorkflowRunRef]]:
    """The batch is held in the caller transaction; after the commit Perennial applies it."""
    __match_args__ = ("runs", "call")
    @property
    def runs(self) -> tuple[R, ...]: ...
    @property
    def call(self) -> D: ...

@final
class SignalHeld[S = SignalSent]:
    """The signal is held in the caller transaction; after the commit Perennial applies it and finds its run then (a
    signal to a run that the same transaction starts is delivered after the commit)."""
    __match_args__ = ("call",)
    @property
    def call(self) -> HeldSignal[S]: ...

@final
class SignalOrStartHeld[R = AnyWorkflowRunRef, S = SignalSent]:
    """The call is held in the caller transaction; after the commit Perennial applies it."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> HeldSignalOrStart[R, S]: ...

@final
class RerunHeld[R = AnyRunRef, D: HeldCall = HeldRerun[AnyRunRef]]:
    """The rerun is held in the caller transaction; after the commit Perennial applies it."""
    __match_args__ = ("run", "call")
    @property
    def run(self) -> R: ...
    @property
    def call(self) -> D: ...

@final
class CallNotCommittedYet:
    """`held_answer`: no record yet and the id window is open: the caller transaction may still be open."""

@final
class CallNotYetApplied:
    """`held_answer`: the caller transaction committed; Perennial has not applied the held call yet."""

@final
class CallNotCommitted:
    """`held_answer`: the caller transaction rolled back, or a failover lost it before it reached the new primary; the held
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

# --- ctx.wait_first: the answer names its member

@final
class First[K: LiteralString, A]:
    """The member `member` of the wait came first; `answer` is its answer. Match the member first, and then its answer: a
    type checker does not see a pattern of the answer inside the pattern of the member as complete."""
    __match_args__ = ("member", "answer")
    @property
    def member(self) -> K: ...
    @property
    def answer(self) -> A: ...

@final
class FirstOfList[A]:
    """The member at `index` of the list of `wait_first_list` came first (0 is the first member); `answer` is its answer."""
    __match_args__ = ("index", "answer")
    @property
    def index(self) -> int: ...
    @property
    def answer(self) -> A: ...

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
    NotRead[RunNotFound] | NotRead[RunDroppedByRetention] | NotRead[RunDroppedOutsideRetention] | NotRead[RunNotFoundMayStillCommit]
    | NotRead[RunOfAnotherDefinition]
)
type _CommandTarget = (
    NotApplied[RunAlreadyEnded] | NotApplied[RunNotFound] | NotApplied[RunDroppedByRetention] | NotApplied[RunDroppedOutsideRetention]
    | NotApplied[RunNotFoundMayStillCommit] | NotApplied[RunOfAnotherDefinition]
)
type _SignalTarget = (
    NotSignaled[RunNotFound] | NotSignaled[RunDroppedByRetention] | NotSignaled[RunDroppedOutsideRetention] | NotSignaled[RunNotFoundMayStillCommit]
    | NotSignaled[RunOfAnotherDefinition] | NotSignaled[RunAlreadyEnded] | NotSignaled[SignalRefusedWorkflowRunEnding]
    | NotSignaled[SignalBufferFull] | NotSignaled[SignalDedupKeyConflict]
)
type _RerunSource = (
    NotRerun[RerunRefusedSourceCompleted] | NotRerun[RerunRefusedSourceNotEnded] | NotRerun[RunNotFound]
    | NotRerun[RunDroppedByRetention] | NotRerun[RunDroppedOutsideRetention] | NotRerun[RunNotFoundMayStillCommit] | NotRerun[RunOfAnotherDefinition]
)

# send, send_keyed, send_batch, send_batch_keyed
type SendOutcome[R] = (
    Sent[R] | NotSent[InvalidCall[SendInvalid]] | NotSent[RunLimitFull]
    | NotSent[DeployError[SendDeploy]]
    | NotSent[TransientError[SendTransient]] | MaybeSent[R, LostReplyOnlyAsRepeat]
)
type KeyedSendOutcome[R] = (
    Sent[R] | AlreadySent[R] | KeyConflict[R] | NotSent[InvalidCall[KeyedSendInvalid]] | NotSent[RunLimitFull]
    | NotSent[DeployError[KeyedSendDeploy]] | NotSent[TransientError[KeyedSendTransient]]
    | MaybeKeyedSent[R, LostReplyCallAgain]
)
type BatchSendOutcome[R] = (
    BatchSent[R] | NotSent[BatchItemRefused] | NotSent[BatchItemRunLimitFull] | NotSent[InvalidCall[BatchSendInvalid]]
    | NotSent[DeployError[BatchSendDeploy]] | NotSent[TransientError[BatchSendTransient]]
    | MaybeBatchSent[R, LostReplyOnlyAsRepeat]
)
type KeyedBatchSendOutcome[R] = (
    KeyedBatchSent[R] | NotSent[BatchItemRefused] | NotSent[BatchItemKeyConflict] | NotSent[BatchItemRunLimitFull]
    | NotSent[InvalidCall[KeyedBatchSendInvalid]]
    | NotSent[DeployError[KeyedBatchSendDeploy]]
    | NotSent[TransientError[KeyedBatchSendTransient]] | MaybeKeyedBatchSent[R, LostReplyCallAgain]
)

# start, start_keyed, start_batch, start_batch_keyed
type StartOutcome[R] = (
    Started[R] | NotStarted[InvalidCall[StartInvalid]] | NotStarted[RunLimitFull]
    | NotStarted[DeployError[StartDeploy]]
    | NotStarted[TransientError[StartTransient]] | MaybeStarted[R, LostReplyOnlyAsRepeat]
)
type KeyedStartOutcome[R] = (
    Started[R] | AlreadyStarted[R] | KeyConflict[R] | NotStarted[InvalidCall[KeyedStartInvalid]] | NotStarted[RunLimitFull]
    | NotStarted[DeployError[KeyedStartDeploy]]
    | NotStarted[TransientError[KeyedStartTransient]]
    | MaybeKeyedStarted[R, LostReplyCallAgain]
)
type BatchStartOutcome[R] = (
    BatchStarted[R] | NotStarted[BatchItemRefused] | NotStarted[BatchItemRunLimitFull]
    | NotStarted[InvalidCall[BatchStartInvalid]]
    | NotStarted[DeployError[BatchStartDeploy]]
    | NotStarted[TransientError[BatchStartTransient]] | MaybeBatchStarted[R, LostReplyOnlyAsRepeat]
)
type KeyedBatchStartOutcome[R] = (
    KeyedBatchStarted[R] | NotStarted[BatchItemRefused] | NotStarted[BatchItemKeyConflict] | NotStarted[BatchItemRunLimitFull]
    | NotStarted[InvalidCall[KeyedBatchStartInvalid]]
    | NotStarted[DeployError[KeyedBatchStartDeploy]]
    | NotStarted[TransientError[KeyedBatchStartTransient]] | MaybeKeyedBatchStarted[R, LostReplyCallAgain]
)

# signal, signal_or_start (the lost reply follows the dedup key)
type SignalOutcome[S] = (
    Signaled[S] | _SignalTarget | NotSignaled[InvalidCall[SignalInvalid]]
    | NotSignaled[DeployError[SignalDeploy]]
    | NotSignaled[TransientError[SignalTransient]] | MaybeSignaled[S, LostReplyOnlyAsRepeat]
)
type DedupSignalOutcome[S] = (
    Signaled[S] | _SignalTarget | NotSignaled[InvalidCall[SignalInvalid]]
    | NotSignaled[DeployError[SignalDeploy]]
    | NotSignaled[TransientError[SignalTransient]] | MaybeKeyedSignaled[S, LostReplyCallAgain]
)
type SignalOrStartOutcome[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[InvalidCall[SignalOrStartInvalid]]
    | NotSignaledOrStarted[DeployError[SignalOrStartDeploy]]
    | NotSignaledOrStarted[TransientError[SignalOrStartTransient]]
    | MaybeSignaledOrStarted[R, S, LostReplyOnlyAsRepeat]
)
type DedupSignalOrStartOutcome[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | NotSignaledOrStarted[KeyRunEnding]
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
type NoWaitDedupSignalOrStartOutcome[R, S] = DedupSignalOrStartOutcome[R, S] | NotSignaledOrStarted[AttemptLostClaim]
type NoWaitRepeatSendOutcome[R] = RepeatSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitRepeatBatchSendOutcome[R] = RepeatBatchSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitRepeatStartOutcome[R] = RepeatStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitRepeatBatchStartOutcome[R] = RepeatBatchStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitRepeatSignalOutcome[S] = RepeatSignalOutcome[S] | NotSignaled[AttemptLostClaim]
type NoWaitRepeatKeyedSendOutcome[R] = RepeatKeyedSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitRepeatKeyedBatchSendOutcome[R] = RepeatKeyedBatchSendOutcome[R] | NotSent[AttemptLostClaim]
type NoWaitRepeatKeyedStartOutcome[R] = RepeatKeyedStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitRepeatKeyedBatchStartOutcome[R] = RepeatKeyedBatchStartOutcome[R] | NotStarted[AttemptLostClaim]
type NoWaitRepeatKeyedSignalOutcome[S] = RepeatKeyedSignalOutcome[S] | NotSignaled[AttemptLostClaim]
type NoWaitRepeatSignalOrStartOutcome[R, S] = RepeatSignalOrStartOutcome[R, S] | NotSignaledOrStarted[AttemptLostClaim]

# rerun, rerun_keyed
type TaskRerunOutcome[R] = (
    Rerun[R] | _RerunSource | NotRerun[RunLimitFull] | NotRerun[InvalidCall[TaskRerunInvalid]]
    | NotRerun[DeployError[TaskRerunDeploy]] | NotRerun[TransientError[TaskRerunTransient]]
    | MaybeRerun[R, LostReplyOnlyAsRepeat]
)
type WorkflowRerunOutcome[R] = (
    Rerun[R] | _RerunSource | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull]
    | NotRerun[InvalidCall[WorkflowRerunInvalid]] | NotRerun[DeployError[WorkflowRerunDeploy]]
    | NotRerun[TransientError[WorkflowRerunTransient]] | MaybeRerun[R, LostReplyOnlyAsRepeat]
)
type KeyedTaskRerunOutcome[R] = (
    Rerun[R] | AlreadyRerun[R] | KeyConflict[R] | _RerunSource | NotRerun[RunLimitFull] | NotRerun[InvalidCall[KeyedTaskRerunInvalid]]
    | NotRerun[DeployError[KeyedTaskRerunDeploy]] | NotRerun[TransientError[KeyedTaskRerunTransient]]
    | MaybeKeyedRerun[R, LostReplyCallAgain]
)
type KeyedWorkflowRerunOutcome[R] = (
    Rerun[R] | AlreadyRerun[R] | KeyConflict[R] | _RerunSource | NotRerun[RerunSourceIsChild] | NotRerun[RunLimitFull]
    | NotRerun[InvalidCall[KeyedWorkflowRerunInvalid]] | NotRerun[DeployError[KeyedWorkflowRerunDeploy]]
    | NotRerun[TransientError[KeyedWorkflowRerunTransient]] | MaybeKeyedRerun[R, LostReplyCallAgain]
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
    | NotSent[InvalidCall[RepeatBatchSendInvalid]] | NotSent[DeployError[RepeatBatchSendDeploy]]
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
    | NotStarted[InvalidCall[RepeatBatchStartInvalid]] | NotStarted[DeployError[RepeatBatchStartDeploy]]
    | MaybeBatchStarted[R, LostReplyOnlyAsRepeat] | MaybeBatchStarted[R, OutcomeUnknowable]
)
type RepeatSignalOutcome[S] = (
    Signaled[S] | NotSignaled[RepeatRefusedFirstCallNotCommitted] | _SignalTarget
    | NotSignaled[InvalidCall[RepeatSignalInvalid]] | NotSignaled[DeployError[RepeatSignalDeploy]]
    | MaybeSignaled[S, LostReplyOnlyAsRepeat] | MaybeSignaled[S, OutcomeUnknowable]
)
type RepeatSignalOrStartOutcome[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S]
    | NotSignaledOrStarted[RepeatRefusedFirstCallNotCommitted] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[InvalidCall[RepeatSignalOrStartInvalid]]
    | NotSignaledOrStarted[DeployError[RepeatSignalOrStartDeploy]]
    | MaybeSignaledOrStarted[R, S, LostReplyOnlyAsRepeat] | MaybeSignaledOrStarted[R, S, OutcomeUnknowable]
)
type RepeatTaskRerunOutcome[R] = (
    Rerun[R] | NotRerun[RepeatRefusedFirstCallNotCommitted] | _RerunSource | NotRerun[RunLimitFull]
    | NotRerun[DeployError[RepeatTaskRerunDeploy]]
    | MaybeRerun[R, LostReplyOnlyAsRepeat] | MaybeRerun[R, OutcomeUnknowable]
)
type RepeatWorkflowRerunOutcome[R] = (
    Rerun[R] | NotRerun[RepeatRefusedFirstCallNotCommitted] | _RerunSource | NotRerun[RerunSourceIsChild]
    | NotRerun[RunLimitFull] | NotRerun[DeployError[RepeatWorkflowRerunDeploy]]
    | MaybeRerun[R, LostReplyOnlyAsRepeat] | MaybeRerun[R, OutcomeUnknowable]
)
# app.repeat of a keyed call: its key can name the run of an equal call, or of another request
type RepeatKeyedSendOutcome[R] = (
    Sent[R] | AlreadySent[R] | KeyConflict[R] | NotSent[RepeatRefusedFirstCallNotCommitted] | NotSent[RunLimitFull]
    | NotSent[InvalidCall[RepeatKeyedSendInvalid]] | NotSent[DeployError[RepeatKeyedSendDeploy]]
    | MaybeKeyedSent[R, LostReplyCallAgain] | MaybeKeyedSent[R, OutcomeUnknowable]
)
type RepeatKeyedBatchSendOutcome[R] = (
    KeyedBatchSent[R] | NotSent[RepeatRefusedFirstCallNotCommitted] | NotSent[BatchItemRefused] | NotSent[BatchItemKeyConflict]
    | NotSent[BatchItemRunLimitFull]
    | NotSent[InvalidCall[RepeatKeyedBatchSendInvalid]] | NotSent[DeployError[RepeatKeyedBatchSendDeploy]]
    | MaybeKeyedBatchSent[R, LostReplyCallAgain] | MaybeKeyedBatchSent[R, OutcomeUnknowable]
)
type RepeatKeyedStartOutcome[R] = (
    Started[R] | AlreadyStarted[R] | KeyConflict[R] | NotStarted[RepeatRefusedFirstCallNotCommitted] | NotStarted[RunLimitFull]
    | NotStarted[InvalidCall[RepeatKeyedStartInvalid]] | NotStarted[DeployError[RepeatKeyedStartDeploy]]
    | MaybeKeyedStarted[R, LostReplyCallAgain] | MaybeKeyedStarted[R, OutcomeUnknowable]
)
type RepeatKeyedBatchStartOutcome[R] = (
    KeyedBatchStarted[R] | NotStarted[RepeatRefusedFirstCallNotCommitted] | NotStarted[BatchItemRefused] | NotStarted[BatchItemKeyConflict]
    | NotStarted[BatchItemRunLimitFull]
    | NotStarted[InvalidCall[RepeatKeyedBatchStartInvalid]] | NotStarted[DeployError[RepeatKeyedBatchStartDeploy]]
    | MaybeKeyedBatchStarted[R, LostReplyCallAgain] | MaybeKeyedBatchStarted[R, OutcomeUnknowable]
)
type RepeatKeyedSignalOutcome[S] = (
    Signaled[S] | NotSignaled[RepeatRefusedFirstCallNotCommitted] | _SignalTarget
    | NotSignaled[InvalidCall[RepeatSignalInvalid]] | NotSignaled[DeployError[RepeatSignalDeploy]]
    | MaybeKeyedSignaled[S, LostReplyCallAgain] | MaybeKeyedSignaled[S, OutcomeUnknowable]
)
type RepeatKeyedTaskRerunOutcome[R] = (
    Rerun[R] | AlreadyRerun[R] | KeyConflict[R] | NotRerun[RepeatRefusedFirstCallNotCommitted] | _RerunSource | NotRerun[RunLimitFull]
    | NotRerun[DeployError[RepeatKeyedTaskRerunDeploy]]
    | MaybeKeyedRerun[R, LostReplyCallAgain] | MaybeKeyedRerun[R, OutcomeUnknowable]
)
type RepeatKeyedWorkflowRerunOutcome[R] = (
    Rerun[R] | AlreadyRerun[R] | KeyConflict[R] | NotRerun[RepeatRefusedFirstCallNotCommitted] | _RerunSource | NotRerun[RerunSourceIsChild]
    | NotRerun[RunLimitFull] | NotRerun[DeployError[RepeatKeyedWorkflowRerunDeploy]]
    | MaybeKeyedRerun[R, LostReplyCallAgain] | MaybeKeyedRerun[R, OutcomeUnknowable]
)
type LostCall = (
    MaybeSent[EncodedTaskRunRef, LostReplyOnlyAsRepeat] | MaybeBatchSent[EncodedTaskRunRef, LostReplyOnlyAsRepeat]
    | MaybeStarted[EncodedWorkflowRunRef, LostReplyOnlyAsRepeat]
    | MaybeBatchStarted[EncodedWorkflowRunRef, LostReplyOnlyAsRepeat] | MaybeSignaled[SignalSent, LostReplyOnlyAsRepeat]
    | MaybeSignaledOrStarted[EncodedWorkflowRunRef, SignalSent, LostReplyOnlyAsRepeat]
    | MaybeRerun[EncodedTaskRunRef, LostReplyOnlyAsRepeat]
    | MaybeRerun[DurableRunRef[EncodedValue, EncodedValue, EncodedError], LostReplyOnlyAsRepeat]
    | MaybeRerun[GraphRunRef[EncodedValue, EncodedValue], LostReplyOnlyAsRepeat]
    | MaybeKeyedSent[EncodedTaskRunRef, LostReplyCallAgain] | MaybeKeyedBatchSent[EncodedTaskRunRef, LostReplyCallAgain]
    | MaybeKeyedStarted[EncodedWorkflowRunRef, LostReplyCallAgain]
    | MaybeKeyedBatchStarted[EncodedWorkflowRunRef, LostReplyCallAgain] | MaybeKeyedSignaled[SignalSent, LostReplyCallAgain]
    | MaybeKeyedRerun[EncodedTaskRunRef, LostReplyCallAgain]
    | MaybeKeyedRerun[DurableRunRef[EncodedValue, EncodedValue, EncodedError], LostReplyCallAgain]
    | MaybeKeyedRerun[GraphRunRef[EncodedValue, EncodedValue], LostReplyCallAgain]
)
"""Any lost write that `app.repeat` takes, as `parse_lost_call` reads it back: each ref names its form, so
`app.repeat(lost)` takes every member."""

def parse_lost_call(text: str) -> Ok[LostCall] | Err[InvalidCall[ParseInvalid]]:
    """Reads back the stored `to_text()` of any `Maybe...` outcome that `app.repeat` takes: the outcome of a call with a
    key is a `MaybeKeyed...`. Typed forms for one definition: `task.parse_lost_send`, `task.parse_lost_keyed_send`,
    `workflow.parse_lost_start`, `workflow.parse_lost_keyed_start`."""

type RunForKeyOutcome[R] = (
    Found[KeyedRun[R]] | NoRunForKey | NotRead[InvalidCall[RunForKeyInvalid]] | NotRead[DeployError[RunForKeyDeploy]]
    | NotRead[TransientError[RunForKeyTransient]]
)

# Reads
type StateReadOutcome[S] = (
    Found[S] | _ReadTarget | NotRead[InvalidCall[StateReadInvalid]] | NotRead[DeployError[StateReadDeploy]]
    | NotRead[TransientError[StateReadTransient]]
)
type WorkflowRunReadOutcome = (
    Found[EncodedWorkflowRunRef] | NotRead[RunNotFound] | NotRead[RunDroppedByRetention] | NotRead[RunDroppedOutsideRetention]
    | NotRead[RunNotFoundMayStillCommit] | NotRead[DeployError[ReadByIdDeploy]] | NotRead[TransientError[ReadByIdTransient]]
)
"""`app.workflow_run(id)`: the ref of the form that the run has."""
type InputReadOutcome[V] = (
    Found[V] | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[InputReadInvalid]]
    | NotRead[DeployError[InputReadDeploy]] | NotRead[TransientError[InputReadTransient]]
)
type PublishedReadOutcome[V] = (
    Published[V] | NotPublishedYet | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[PublishedReadInvalid]]
    | NotRead[DeployError[PublishedReadDeploy]] | NotRead[TransientError[PublishedReadTransient]]
)
type DurableStepsReadOutcome = (
    Found[Page[StepFacts]] | _ReadTarget | NotRead[InvalidCall[ReadPagesInvalid]] | NotRead[DeployError[ReadPagesDeploy]]
    | NotRead[TransientError[ReadPagesTransient]]
)
type GraphStepsReadOutcome = DurableStepsReadOutcome | NotRead[GraphNotBuiltYet]
type DurableStepReadOutcome[S] = (
    Found[S] | NotRead[StepNotRecordedYet] | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[DurableStepReadInvalid]]
    | NotRead[DeployError[DurableStepReadDeploy]] | NotRead[TransientError[DurableStepReadTransient]]
)
type GraphStepReadOutcome[S] = (
    Found[S] | NotRead[StepNotInGraph] | NotRead[GraphNotBuiltYet] | _ReadTarget | NotRead[ValueErased]
    | NotRead[InvalidCall[GraphStepReadInvalid]] | NotRead[DeployError[GraphStepReadDeploy]] | NotRead[TransientError[GraphStepReadTransient]]
)
type AttemptsReadOutcome = (
    Found[tuple[AttemptFacts, ...]] | _ReadTarget | NotRead[InvalidCall[StateReadInvalid]]
    | NotRead[DeployError[StateReadDeploy]] | NotRead[TransientError[StateReadTransient]]
)
type EndHooksReadOutcome = (
    Found[EndHooksStarted] | SubjectNotEnded | _ReadTarget | NotRead[InvalidCall[StateReadInvalid]]
    | NotRead[DeployError[StateReadDeploy]] | NotRead[TransientError[StateReadTransient]]
)
type DurableStepEndHooksReadOutcome = (
    Found[EndHooksStarted] | SubjectNotEnded | NotRead[StepNotRecordedYet] | _ReadTarget
    | NotRead[InvalidCall[DurableStepEndHooksReadInvalid]] | NotRead[DeployError[DurableStepEndHooksReadDeploy]]
    | NotRead[TransientError[DurableStepEndHooksReadTransient]]
)
type GraphStepEndHooksReadOutcome = (
    Found[EndHooksStarted] | SubjectNotEnded | NotRead[StepNotInGraph] | NotRead[GraphNotBuiltYet] | _ReadTarget
    | NotRead[InvalidCall[GraphStepEndHooksReadInvalid]] | NotRead[DeployError[GraphStepEndHooksReadDeploy]]
    | NotRead[TransientError[GraphStepEndHooksReadTransient]]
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
    _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[RunWaitInvalid]] | NotRead[DeployError[RunWaitDeploy]]
    | NotRead[TransientError[RunWaitTransient]]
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
    Seen[WorkflowRunFacts] | NoChangeYet[WorkflowRunStateCode] | _ReadTarget | NotRead[InvalidCall[ChangeWaitInvalid]]
    | NotRead[DeployError[ChangeWaitDeploy]] | NotRead[TransientError[ChangeWaitTransient]]
)
type TokenChangeWaitOutcome = (
    Seen[WorkflowRunFacts] | NoChangeYet[WorkflowRunStateCode] | _ReadTarget | NotRead[TokenOfAnotherRun]
    | NotRead[InvalidCall[TokenChangeWaitInvalid]] | NotRead[DeployError[TokenChangeWaitDeploy]]
    | NotRead[TransientError[TokenChangeWaitTransient]]
)
type ReplyWaitOutcome[V] = (
    Replied[V] | ReplyNotComing | StillOpen[WorkflowRunStateCode]
    | NotRead[RunNotFound] | NotRead[RunDroppedByRetention] | NotRead[RunDroppedOutsideRetention]
    | NotRead[RunNotFoundMayStillCommit] | NotRead[ValueErased]
    | NotRead[InvalidCall[ReplyWaitInvalid]] | NotRead[DeployError[ReplyWaitDeploy]]
    | NotRead[TransientError[ReplyWaitTransient]]
)
type PublishedWaitOutcome[V, S] = (
    Seen[V] | NoMoreValues | NoNewValueYet[S] | _ReadTarget | NotRead[ValueErased]
    | NotRead[InvalidCall[PublishedWaitInvalid]] | NotRead[DeployError[PublishedWaitDeploy]] | NotRead[TransientError[PublishedWaitTransient]]
)
type TokenPublishedWaitOutcome[V, S] = (
    Seen[V] | NoMoreValues | NoNewValueYet[S] | _ReadTarget | NotRead[TokenOfAnotherRun] | NotRead[ValueErased]
    | NotRead[InvalidCall[TokenPublishedWaitInvalid]] | NotRead[DeployError[TokenPublishedWaitDeploy]]
    | NotRead[TransientError[TokenPublishedWaitTransient]]
)
type OutputWaitOutcome = (
    OutputRead | OutputCut | OutputDone | NoOutputYet | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[OutputWaitInvalid]]
    | NotRead[DeployError[OutputWaitDeploy]] | NotRead[TransientError[OutputWaitTransient]]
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
type VersionMoveOutcome = (
    VersionMoveRecorded | NotApplied[CommandNotAllowedInState]
    | NotApplied[VersionMoveChangesRunLimit] | NotApplied[VersionMoveDropsBufferedSignal] | _CommandTarget
    | NotApplied[InvalidCall[VersionMoveInvalid]] | NotApplied[DeployError[VersionMoveDeploy]]
    | NotApplied[TransientError[VersionMoveTransient]] | MaybeApplied
)
# The no-wait app (attempt.app) adds CommandOnOwnRun and AttemptLostClaim.
type NoWaitTaskCancelOutcome = TaskCancelOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitWorkflowCommandOutcome = WorkflowCommandOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitUnblockOutcome = UnblockOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitRequestEndOutcome = RequestEndOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
type NoWaitVersionMoveOutcome = VersionMoveOutcome | NotApplied[CommandOnOwnRun] | NotApplied[AttemptLostClaim]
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
type RecordedVersionMoveOutcome = (
    VersionMoveRecorded | NotApplied[CommandNotAllowedInState] | NotApplied[VersionMoveChangesRunLimit]
    | NotApplied[VersionMoveDropsBufferedSignal] | NotApplied[CommandOnOwnRun] | _CommandTarget
    | NotApplied[InvalidCall[RecordedVersionMoveInvalid]] | NotApplied[DeployError[RecordedVersionMoveDeploy]]
)

# Schedules, queues, limits, the feed, operations
type ScheduleCreateOutcome = (
    ScheduleCreated | ScheduleAlreadyCreated | ScheduleNameTaken | ScheduleNotCreated[InvalidCall[ScheduleCreateInvalid]]
    | ScheduleNotCreated[DeployError[ScheduleCreateDeploy]] | ScheduleNotCreated[TransientError[ScheduleCreateTransient]] | MaybeScheduleCreated
)
type ScheduleChangeOutcome = (
    Applied | NotApplied[ScheduleOwnedByCode]
    | NotApplied[ScheduleWasRemoved] | NotApplied[InvalidCall[ScheduleChangeInvalid]]
    | NotApplied[DeployError[ScheduleChangeDeploy]] | NotApplied[TransientError[ScheduleChangeTransient]] | MaybeApplied
)
type ScheduleRemoveOutcome = (
    Applied | NotApplied[ScheduleOwnedByCode]
    | NotApplied[ScheduleWasRemoved] | NotApplied[InvalidCall[SchedulePauseInvalid]]
    | NotApplied[DeployError[SchedulePauseDeploy]] | NotApplied[TransientError[SchedulePauseTransient]] | MaybeApplied
)
type SchedulePauseOutcome = (
    Applied | AlreadyInTargetState | NotApplied[ScheduleWasRemoved]
    | NotApplied[InvalidCall[SchedulePauseInvalid]] | NotApplied[DeployError[SchedulePauseDeploy]]
    | NotApplied[TransientError[SchedulePauseTransient]] | MaybeApplied
)
"""`schedules.pause` and `schedules.resume`."""
type ScheduleFireOutcome = (
    Fired | AlreadyFired | NotFired[FireTimeTakenByAnotherRun] | NotFired[RunLimitFull]
    | NotFired[IdRangeClosed] | NotFired[ScheduleWasRemoved] | NotFired[InvalidCall[ScheduleFireInvalid]]
    | NotFired[DeployError[ScheduleFireDeploy]] | NotFired[TransientError[ScheduleFireTransient]] | MaybeFired
)
type ScheduleReadOutcome = (
    Found[ScheduleState] | NotRead[ScheduleWasRemoved] | NotRead[InvalidCall[ScheduleReadInvalid]]
    | NotRead[DeployError[ScheduleReadDeploy]] | NotRead[TransientError[ScheduleReadTransient]]
)
type ScheduleFiresReadOutcome = (
    Found[Page[Fire]] | NotRead[ScheduleWasRemoved] | NotRead[InvalidCall[ScheduleFiresInvalid]]
    | NotRead[DeployError[ScheduleFiresDeploy]] | NotRead[TransientError[ScheduleFiresTransient]]
)
type QueueReadOutcome = (
    Found[QueueState] | NotRead[InvalidCall[QueueReadInvalid]] | NotRead[DeployError[QueueReadDeploy]]
    | NotRead[TransientError[QueueReadTransient]]
)
type QueueCommandOutcome = (
    Applied | AlreadyInTargetState | NotApplied[InvalidCall[QueueCommandInvalid]]
    | NotApplied[DeployError[QueueCommandDeploy]] | NotApplied[TransientError[QueueCommandTransient]] | MaybeApplied
)
"""`queues.pause` and `queues.resume`."""
type TaskStateReadOutcome = (
    Found[SharesProcess] | Found[OnTest] | Found[RunsAlone] | NotRead[InvalidCall[TaskStateReadInvalid]]
    | NotRead[DeployError[TaskStateReadDeploy]] | NotRead[TransientError[TaskStateReadTransient]]
)
type TaskCommandOutcome = (
    Applied | AlreadyInTargetState | NotApplied[InvalidCall[TaskCommandInvalid]]
    | NotApplied[DeployError[TaskCommandDeploy]] | NotApplied[TransientError[TaskCommandTransient]] | MaybeApplied
)
"""`tasks.run_alone` and `tasks.share_again`."""
type LimitSetMaxOpenOutcome = (
    MaxOpenChanged | NotApplied[InvalidCall[LimitSetMaxOpenInvalid]]
    | NotApplied[DeployError[LimitSetMaxOpenDeploy]] | NotApplied[TransientError[LimitSetMaxOpenTransient]] | MaybeApplied
)
type LimitReadOutcome = (
    Found[RunLimitState] | NotRead[InvalidCall[LimitReadInvalid]] | NotRead[DeployError[LimitReadDeploy]]
    | NotRead[TransientError[LimitReadTransient]]
)
type LimitRunsReadOutcome = (
    Found[RunPage] | NotRead[InvalidCall[LimitRunsReadInvalid]] | NotRead[DeployError[LimitRunsReadDeploy]]
    | NotRead[TransientError[LimitRunsReadTransient]]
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
type WorkerDrainOutcome = (
    Applied | AlreadyInTargetState | NotApplied[WorkerNotFound]
    | NotApplied[WorkerAlreadyDeclaredDead] | NotApplied[InvalidCall[WorkerDrainInvalid]]
    | NotApplied[DeployError[WorkerDrainDeploy]] | NotApplied[TransientError[WorkerDrainTransient]] | MaybeApplied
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
    Published[V] | NotPublishedYet | NotRead[ValueErased] | NotRead[InvalidCall[PublishedReadInvalid]]
    | NotRead[DeployError[PublishedReadDeploy]] | NotRead[TransientError[PublishedReadTransient]]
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
    Sent[R] | AlreadySent[R] | KeyConflict[R] | NotSent[InvalidCall[RecordedKeyedSendInvalid]] | NotSent[RunLimitFull]
)
type RecordedStartOutcome[R] = Started[R] | NotStarted[InvalidCall[RecordedSendInvalid]] | NotStarted[RunLimitFull]
type RecordedKeyedStartOutcome[R] = (
    Started[R] | AlreadyStarted[R] | KeyConflict[R] | NotStarted[InvalidCall[RecordedKeyedSendInvalid]] | NotStarted[RunLimitFull]
)
type RecordedSignalOutcome[S] = Signaled[S] | _SignalTarget | NotSignaled[InvalidCall[RecordedSignalInvalid]]
type RecordedSignalOrStartOutcome[R, S] = (
    SignaledOpenRun[R, S] | StartedWithSignal[R, S] | NotSignaledOrStarted[KeyRunEnding]
    | NotSignaledOrStarted[KeyRunEndedInsideWindow] | NotSignaledOrStarted[KeyRunEndedKeyKeptForever]
    | NotSignaledOrStarted[RunLimitFull] | NotSignaledOrStarted[SignalBufferFull]
    | NotSignaledOrStarted[SignalDedupKeyConflict] | NotSignaledOrStarted[InvalidCall[RecordedSignalOrStartInvalid]]
)
type RecordedStateReadOutcome[S] = Found[S] | _ReadTarget | NotRead[InvalidCall[RecordedReadInvalid]]
type RecordedPublishedReadOutcome[V] = (
    Published[V] | NotPublishedYet | _ReadTarget | NotRead[ValueErased] | NotRead[InvalidCall[RecordedPublishedReadInvalid]]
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
    | NotRead[InvalidCall[RecordedPublishedReadInvalid]]
)
type ReplyChange[V] = (
    Replied[V] | ReplyNotComing | NotRead[RunNotFound] | NotRead[RunDroppedByRetention]
    | NotRead[RunDroppedOutsideRetention] | NotRead[RunNotFoundMayStillCommit] | NotRead[ValueErased]
)

# --- What a body returns

type AttemptCallFailure = (
    NotSent | NotStarted | NotSignaled | NotSignaledOrStarted | NotApplied | NotRead
    | MaybeKeyedSent[AnyTaskRunRef, LostReplyCallAgain] | MaybeKeyedBatchSent[AnyTaskRunRef, LostReplyCallAgain]
    | MaybeKeyedStarted[AnyWorkflowRunRef, LostReplyCallAgain] | MaybeKeyedBatchStarted[AnyWorkflowRunRef, LostReplyCallAgain]
    | MaybeKeyedSignaled[SignalSent, LostReplyCallAgain]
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
"""What a task body returns. `E` is the union of its declared errors (subclasses of `perennial.Error`); omit it when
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
    Ok[object] | Err[object] | Sent | AlreadySent | NotSent | MaybeSent | MaybeKeyedSent | KeyConflict | BatchSent
    | KeyedBatchSent | MaybeBatchSent | MaybeKeyedBatchSent | Started | AlreadyStarted | NotStarted | MaybeStarted
    | MaybeKeyedStarted | BatchStarted | KeyedBatchStarted | MaybeBatchStarted | MaybeKeyedBatchStarted | Signaled
    | NotSignaled | MaybeSignaled | MaybeKeyedSignaled | SignaledOpenRun | StartedWithSignal | NotSignaledOrStarted
    | MaybeSignaledOrStarted | Rerun | AlreadyRerun | NotRerun | MaybeRerun | MaybeKeyedRerun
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
    | First[LiteralString, object] | FirstOfList[object]
)
"""Every outcome of a call (no base class joins them)."""

def ignore(outcome: AnyOutcome | Error) -> None:
    """The one deliberate discard of an outcome: it counts as looked at, so a failure there does not end the body.
    `_ = <perennial call>` is not a discard: Perennial cannot see it, and `perennial check` names the line
    (`OUTCOME_DISCARDED_WITHOUT_IGNORE`)."""

