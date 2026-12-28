"""The failed side of a write: from a wire refusal to the `Not...`, `Maybe...` or `KeyConflict` outcome of its verb.

Each verb of the API has one `Not...` outcome (nothing was written, and nothing will be) and one `Maybe...` outcome (the
write may have happened). `failed_write` picks them by verb. The success side stays in the decode function of each call.
"""

from __future__ import annotations

from collections.abc import Callable
from enum import Enum
from typing import Any, assert_never, cast

from perennial._outcomes import (
    KeyConflict,
    MaybeAcknowledged,
    MaybeApplied,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeFired,
    MaybeKeyedBatchSent,
    MaybeKeyedBatchStarted,
    MaybeKeyedRerun,
    MaybeKeyedSent,
    MaybeKeyedSignaled,
    MaybeKeyedStarted,
    MaybeReaderRegistered,
    MaybeReaderRemoved,
    MaybeRerun,
    MaybeScheduleCreated,
    MaybeSent,
    MaybeSignaled,
    MaybeSignaledOrStarted,
    MaybeStarted,
    NotApplied,
    NotFired,
    NotRead,
    NotRerun,
    NotSent,
    NotSignaled,
    NotSignaledOrStarted,
    NotStarted,
    ReaderNotRegistered,
    ReaderNotRemoved,
    ScheduleNotCreated,
)
from perennial._reasons import (
    CallName,
    DeployCode,
    DeployError,
    PerennialDefect,
    LostReply,
    LostReplyCallAgain,
    LostReplyOnlyAsRepeat,
    LostReplyReadsTheState,
    MaybeReason,
    OutcomeUnknowable,
    Reason,
    ReasonSubject,
    ReplyLost,
    RetryCondition,
)
from perennial._runs import (
    AnyRunRef,
    AnyTaskRunRef,
    AnyWorkflowRunRef,
    SignalSent,
    TaskRunId,
    WorkflowRunId,
)
from perennial.core.codec_failures import (
    BytesNotJson,
    DecodeFailure,
    ErrorCodeNotDeclared,
    MemberMissing,
    MemberNotInType,
    NoUnionBranch,
    TextNotUtf8,
    ValueRefused,
    WrongJsonKind,
)
from perennial.core.refusals import (
    CallAgainWire,
    KeyConflictWire,
    LostDecoder,
    LostWriteWire,
    ReadsTheStateWire,
    ScheduleNameTakenWire,
    UnmappedReasonWire,
    WireRefusal,
)

type RunIds = tuple[TaskRunId | WorkflowRunId, ...]
type RefsOf = Callable[[RunIds], tuple[AnyRunRef, ...]]
type ReasonDecoder[R: Reason] = Callable[[Reason], R]

type NotWrittenOutcome[R: Reason] = (
    NotSent[R] | NotStarted[R] | NotSignaled[R] | NotSignaledOrStarted[R] | NotRerun[R] | NotApplied[R]
    | ScheduleNotCreated[R] | NotFired[R] | ReaderNotRegistered[R] | ReaderNotRemoved[R]
)

type MaybeWrittenOutcome = (
    MaybeSent[AnyTaskRunRef, MaybeReason] | MaybeBatchSent[AnyTaskRunRef, MaybeReason]
    | MaybeStarted[AnyWorkflowRunRef, MaybeReason] | MaybeBatchStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeSignaled[SignalSent, MaybeReason] | MaybeSignaledOrStarted[AnyWorkflowRunRef, SignalSent, MaybeReason]
    | MaybeRerun[AnyRunRef, MaybeReason]
    | MaybeKeyedSent[AnyTaskRunRef, MaybeReason] | MaybeKeyedBatchSent[AnyTaskRunRef, MaybeReason]
    | MaybeKeyedStarted[AnyWorkflowRunRef, MaybeReason] | MaybeKeyedBatchStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeKeyedSignaled[SignalSent, MaybeReason] | MaybeKeyedRerun[AnyRunRef, MaybeReason] | MaybeApplied | MaybeScheduleCreated | MaybeFired | MaybeReaderRegistered | MaybeReaderRemoved
    | MaybeAcknowledged
)

type FailedWriteOutcome[R: Reason] = (
    NotWrittenOutcome[R] | MaybeWrittenOutcome | KeyConflict[AnyRunRef] | KeyConflict[AnyTaskRunRef]
    | KeyConflict[AnyWorkflowRunRef]
)


class WriteVerb(Enum):
    """The verb of a write, which names its `Not...` and `Maybe...` outcomes."""

    SEND = 'SEND'
    KEYED_SEND = 'KEYED_SEND'
    SEND_BATCH = 'SEND_BATCH'
    KEYED_SEND_BATCH = 'KEYED_SEND_BATCH'
    START = 'START'
    KEYED_START = 'KEYED_START'
    START_BATCH = 'START_BATCH'
    KEYED_START_BATCH = 'KEYED_START_BATCH'
    SIGNAL = 'SIGNAL'
    KEYED_SIGNAL = 'KEYED_SIGNAL'
    SIGNAL_OR_START = 'SIGNAL_OR_START'
    RERUN = 'RERUN'
    KEYED_RERUN = 'KEYED_RERUN'
    APPLY = 'APPLY'
    CREATE_SCHEDULE = 'CREATE_SCHEDULE'
    FIRE_SCHEDULE = 'FIRE_SCHEDULE'
    REGISTER_READER = 'REGISTER_READER'
    REMOVE = 'REMOVE'
    FEED_READ = 'FEED_READ'


def lost_reply_of(lost: LostWriteWire) -> LostReplyCallAgain | LostReplyOnlyAsRepeat:
    """The reason of a lost reply. `retry` is the value that the core gives in `lost_call.keying`."""
    match lost.retry:
        case RetryCondition.SAME_CALL_AGAIN:
            return LostReply(retry=RetryCondition.SAME_CALL_AGAIN, why=lost.why, subject=lost.subject, detail=lost.detail)
        case RetryCondition.ONLY_AS_REPEAT:
            return LostReply(retry=RetryCondition.ONLY_AS_REPEAT, why=lost.why, subject=lost.subject, detail=lost.detail)
        case _:
            assert_never(lost.retry)


def _first[T](values: tuple[T, ...], verb: WriteVerb) -> T:
    if not values:
        raise PerennialDefect('failed_write', f'the lost {verb.value} names no run, so its Maybe outcome has no run')
    return values[0]


def not_written[R: Reason](
    verb: WriteVerb,
    reason: Reason,
    decoder: ReasonDecoder[R],
) -> NotWrittenOutcome[R]:
    """The `Not...` outcome of `verb` for `reason`, narrowed by the call's own reason decoder."""
    narrowed = decoder(reason)
    match verb:
        case WriteVerb.SEND | WriteVerb.SEND_BATCH | WriteVerb.KEYED_SEND | WriteVerb.KEYED_SEND_BATCH:
            return NotSent(narrowed)
        case WriteVerb.START | WriteVerb.START_BATCH | WriteVerb.KEYED_START | WriteVerb.KEYED_START_BATCH:
            return NotStarted(narrowed)
        case WriteVerb.SIGNAL | WriteVerb.KEYED_SIGNAL:
            return NotSignaled(narrowed)
        case WriteVerb.SIGNAL_OR_START:
            return NotSignaledOrStarted(narrowed)
        case WriteVerb.RERUN | WriteVerb.KEYED_RERUN:
            return NotRerun(narrowed)
        case WriteVerb.APPLY:
            return NotApplied(narrowed)
        case WriteVerb.CREATE_SCHEDULE:
            return ScheduleNotCreated(narrowed)
        case WriteVerb.FIRE_SCHEDULE:
            return NotFired(narrowed)
        case WriteVerb.REGISTER_READER:
            return ReaderNotRegistered(narrowed)
        case WriteVerb.REMOVE:
            return ReaderNotRemoved(narrowed)
        case WriteVerb.FEED_READ:
            raise PerennialDefect('not_written', 'feed.acknowledge_and_read gives NotRead, which the caller builds')


def _same_call_only(
    reason: LostReplyCallAgain | LostReplyOnlyAsRepeat | LostReplyReadsTheState | OutcomeUnknowable,
    verb: WriteVerb,
) -> LostReplyCallAgain:
    if not isinstance(reason, OutcomeUnknowable) and reason.retry is RetryCondition.SAME_CALL_AGAIN:
        return LostReply(retry=RetryCondition.SAME_CALL_AGAIN, why=reason.why, subject=reason.subject, detail=reason.detail)
    raise PerennialDefect(
        f'outcome_map.{verb.value}',
        f'expected a lost reply with retry SAME_CALL_AGAIN, got {reason.retry.value}',
    )


def _reads_the_state_only(
    reason: LostReplyCallAgain | LostReplyOnlyAsRepeat | LostReplyReadsTheState | OutcomeUnknowable,
    verb: WriteVerb,
) -> LostReplyReadsTheState:
    if not isinstance(reason, OutcomeUnknowable) and reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE:
        return LostReply(retry=RetryCondition.SAME_CALL_READS_THE_STATE, why=reason.why, subject=reason.subject, detail=reason.detail)
    raise PerennialDefect(
        f'outcome_map.{verb.value}',
        f'expected a lost reply with retry SAME_CALL_READS_THE_STATE, got {reason.retry.value}',
    )


def maybe_written[R: Reason](
    verb: WriteVerb,
    reason: LostReplyCallAgain | LostReplyOnlyAsRepeat | LostReplyReadsTheState | OutcomeUnknowable,
    *,
    decoder: ReasonDecoder[R],
    runs: tuple[AnyRunRef, ...],
    text: str | None,
    lost_decoder: LostDecoder | None,
) -> MaybeWrittenOutcome:
    """The `Maybe...` outcome of `verb`. `runs` are the typed refs of the runs that the write would have made."""
    # SAFETY: the call's own reason decoder narrows the wire reason to a MaybeReason of its verb.
    narrowed = cast('MaybeReason', decoder(reason))
    match verb:
        case WriteVerb.SEND:
            # SAFETY: the caller passes task run refs for a send.
            return MaybeSent(reason=narrowed, run=cast('AnyTaskRunRef', _first(runs, verb)), _text=text, _decoder=lost_decoder)
        case WriteVerb.KEYED_SEND:
            # SAFETY: the caller passes task run refs for a send.
            return MaybeKeyedSent(reason=narrowed, run=cast('AnyTaskRunRef', _first(runs, verb)), _text=text, _decoder=lost_decoder)
        case WriteVerb.SEND_BATCH:
            # SAFETY: the caller passes task run refs for a send batch.
            return MaybeBatchSent(reason=narrowed, runs=cast('tuple[AnyTaskRunRef, ...]', runs), _text=text, _decoder=lost_decoder)
        case WriteVerb.KEYED_SEND_BATCH:
            # SAFETY: the caller passes task run refs for a send batch.
            return MaybeKeyedBatchSent(reason=narrowed, runs=cast('tuple[AnyTaskRunRef, ...]', runs), _text=text, _decoder=lost_decoder)
        case WriteVerb.START:
            # SAFETY: the caller passes workflow run refs for a start.
            return MaybeStarted(reason=narrowed, run=cast('AnyWorkflowRunRef', _first(runs, verb)), _text=text, _decoder=lost_decoder)
        case WriteVerb.KEYED_START:
            # SAFETY: the caller passes workflow run refs for a start.
            return MaybeKeyedStarted(reason=narrowed, run=cast('AnyWorkflowRunRef', _first(runs, verb)), _text=text, _decoder=lost_decoder)
        case WriteVerb.START_BATCH:
            # SAFETY: the caller passes workflow run refs for a start batch.
            return MaybeBatchStarted(reason=narrowed, runs=cast('tuple[AnyWorkflowRunRef, ...]', runs), _text=text, _decoder=lost_decoder)
        case WriteVerb.KEYED_START_BATCH:
            # SAFETY: the caller passes workflow run refs for a start batch.
            return MaybeKeyedBatchStarted(reason=narrowed, runs=cast('tuple[AnyWorkflowRunRef, ...]', runs), _text=text, _decoder=lost_decoder)
        case WriteVerb.SIGNAL:
            return MaybeSignaled(reason=narrowed, _text=text, _decoder=lost_decoder)
        case WriteVerb.KEYED_SIGNAL:
            return MaybeKeyedSignaled(reason=narrowed, _text=text, _decoder=lost_decoder)
        case WriteVerb.SIGNAL_OR_START:
            # SAFETY: the caller passes the workflow run ref of a signal-or-start start.
            return MaybeSignaledOrStarted(reason=narrowed, run=cast('AnyWorkflowRunRef', _first(runs, verb)), _text=text, _decoder=lost_decoder)
        case WriteVerb.RERUN:
            return MaybeRerun(reason=narrowed, run=_first(runs, verb), _text=text, _decoder=lost_decoder)
        case WriteVerb.KEYED_RERUN:
            return MaybeKeyedRerun(reason=narrowed, run=_first(runs, verb), _text=text, _decoder=lost_decoder)
        case WriteVerb.APPLY:
            return MaybeApplied(_reads_the_state_only(reason, verb))
        case WriteVerb.CREATE_SCHEDULE:
            return MaybeScheduleCreated(_reads_the_state_only(reason, verb))
        case WriteVerb.FIRE_SCHEDULE:
            return MaybeFired(_reads_the_state_only(reason, verb))
        case WriteVerb.REGISTER_READER:
            return MaybeReaderRegistered(_same_call_only(reason, verb))
        case WriteVerb.REMOVE:
            return MaybeReaderRemoved(_same_call_only(reason, verb))
        case WriteVerb.FEED_READ:
            return MaybeAcknowledged(_same_call_only(reason, verb))


def _lost_run_refs(refs_of: RefsOf | None, run_ids: RunIds, verb: WriteVerb) -> tuple[AnyRunRef, ...]:
    """The refs of the runs that a lost write of `verb` may have created. Runs that a verb with no refs names are a
    defect."""
    if refs_of is not None:
        return refs_of(run_ids)
    if run_ids:
        raise PerennialDefect('failed_write', f'the lost {verb.value} names runs, and the call gave no way to make refs of them')
    return ()


def failed_write[R: Reason](
    refusal: WireRefusal,
    verb: WriteVerb,
    *,
    decoder: ReasonDecoder[R],
    refs_of: RefsOf | None = None,
    # SAFETY: the callback gives the run ref type of the calling verb (task or workflow), which `failed_write` does not name.
    conflict_ref_of: Callable[[TaskRunId | WorkflowRunId], Any] | None = None,
    lost_text: str | None = None,
) -> FailedWriteOutcome[R]:
    """The failed outcome of a write that the core refused or whose reply was lost.

    A `KeyConflictWire` gives `KeyConflict(run)`, which needs `conflict_ref_of`. An `OutcomeUnknowable` gives the
    `Maybe...` of the verb, because the write may have committed; `lost_text` is the text of the lost call that
    `app.repeat` ran again. A wire refusal with no v10 reason is a defect: the call that can meet it says so before it
    calls this.
    """
    match refusal:
        case LostWriteWire() as lost:
            runs = _lost_run_refs(refs_of, lost.new_runs, verb)
            return maybe_written(
                verb, lost_reply_of(lost), decoder=decoder, runs=runs, text=lost.text, lost_decoder=lost.decoder
            )
        case CallAgainWire() as again:
            return maybe_written(
                verb,
                LostReply(retry=RetryCondition.SAME_CALL_AGAIN, why=ReplyLost(), subject=again.subject, detail=again.detail),
                decoder=decoder,
                runs=(),
                text=None,
                lost_decoder=None,
            )
        case ReadsTheStateWire() as lost_command:
            return maybe_written(
                verb,
                LostReply(
                    retry=RetryCondition.SAME_CALL_READS_THE_STATE,
                    why=ReplyLost(),
                    subject=lost_command.subject,
                    detail=lost_command.detail,
                ),
                decoder=decoder,
                runs=(),
                text=None,
                lost_decoder=None,
            )
        case OutcomeUnknowable() as unknowable:
            runs = _lost_run_refs(refs_of, unknowable.run_ids, verb)
            return maybe_written(verb, unknowable, decoder=decoder, runs=runs, text=lost_text, lost_decoder=None)
        case KeyConflictWire() as conflict:
            if conflict_ref_of is None:
                raise PerennialDefect('failed_write', f'{verb.value} met a key conflict, and has no run type for it')
            return KeyConflict(conflict_ref_of(conflict.existing))
        case ScheduleNameTakenWire():
            raise PerennialDefect('failed_write', f'{verb.value} met a schedule name conflict')
        case UnmappedReasonWire() as unmapped:
            raise PerennialDefect(
                'failed_write', f'{verb.value} met {unmapped.refusal_class}, which has no reason in the v10 API'
            )
        case Reason() as reason:
            return not_written(verb, reason, decoder)


def reason_of(refusal: WireRefusal, call: CallName) -> Reason:
    """The reason of a read, a wait or a test that the core refused. A wire answer that is no reason is a defect."""
    match refusal:
        case Reason() as reason:
            return reason
        case KeyConflictWire() | ScheduleNameTakenWire() | LostWriteWire() | CallAgainWire() | ReadsTheStateWire() | UnmappedReasonWire():
            raise PerennialDefect(call.value, f'the call met a wire answer that is no reason: {refusal!r}')
        case _:
            assert_never(refusal)


def not_read[R: Reason](
    refusal: WireRefusal,
    call: CallName,
    decoder: ReasonDecoder[R],
) -> NotRead[R]:
    """`NotRead(reason)` for a read or a wait that the core refused, narrowed by the call's own reason decoder."""
    return NotRead(decoder(reason_of(refusal, call)))


def value_unreadable(call: CallName, failure: DecodeFailure) -> NotRead[DeployError[DeployCode]]:
    """`NotRead(DeployError(...))` for a stored value that does not decode into its declared type: `RUN_VALUE_UNREADABLE`,
    or `RUN_ERROR_CODE_UNKNOWN` for an error that the definition of the reader does not declare.

    The value is in the database and is not changed. A deployment change (a definition that fits the stored value) lets
    the same read work.
    """
    match failure:
        case ErrorCodeNotDeclared():
            code = DeployCode.RUN_ERROR_CODE_UNKNOWN
        case (
            BytesNotJson()
            | TextNotUtf8()
            | WrongJsonKind()
            | MemberMissing()
            | ValueRefused()
            | NoUnionBranch()
            | MemberNotInType()
        ):
            code = DeployCode.RUN_VALUE_UNREADABLE
    return NotRead(
        DeployError(
            code=code,
            subject=ReasonSubject(call=call, target=None),
            detail=failure.message,
        )
    )


def caller_refusal(refusal: WireRefusal, call: str) -> Reason:
    """The reason of a call in a caller transaction that the core refused."""
    match refusal:
        case Reason() as reason:
            return reason
        case KeyConflictWire() | ScheduleNameTakenWire() | LostWriteWire() | CallAgainWire() | ReadsTheStateWire() | UnmappedReasonWire():
            raise PerennialDefect(call, f'the call met a wire answer that is no reason: {refusal!r}')
        case _:
            assert_never(refusal)
