"""The failed side of a write: from a wire refusal to the `Not...`, `Maybe...` or `KeyConflict` outcome of its verb.

Each verb of the API has one `Not...` outcome (nothing was written, and nothing will be) and one `Maybe...` outcome (the
write may have happened). `failed_write` picks them by verb. The success side stays in the decode function of each call.
"""

from __future__ import annotations

from collections.abc import Callable
from enum import Enum
from typing import Any

from horsies._outcomes import (
    KeyConflict,
    MaybeApplied,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeCreated,
    MaybeFired,
    MaybeRead,
    MaybeRegistered,
    MaybeRemoved,
    MaybeRerun,
    MaybeSent,
    MaybeSignaled,
    MaybeSignaledOrStarted,
    MaybeStarted,
    NotApplied,
    NotCreated,
    NotFired,
    NotRead,
    NotRegistered,
    NotRemoved,
    NotRerun,
    NotSent,
    NotSignaled,
    NotSignaledOrStarted,
    NotStarted,
)
from horsies._reasons import (
    CallName,
    DeployCode,
    DeployError,
    HorsiesDefect,
    LostReply,
    Reason,
    ReasonSubject,
    RetryCondition,
)
from horsies._runs import TaskRunId, WorkflowRunId
from horsies.core.codec_failures import DecodeFailure
from horsies.core.refusals import (
    KeyConflictWire,
    LostWriteWire,
    NoV10ReasonWire,
    ScheduleNameTakenWire,
    WireRefusal,
)

type RunIds = tuple[TaskRunId | WorkflowRunId, ...]
type RefsOf = Callable[[RunIds], tuple[Any, ...]]


class WriteVerb(Enum):
    """The verb of a write, which names its `Not...` and `Maybe...` outcomes."""

    SEND = 'SEND'
    SEND_BATCH = 'SEND_BATCH'
    START = 'START'
    START_BATCH = 'START_BATCH'
    SIGNAL = 'SIGNAL'
    SIGNAL_OR_START = 'SIGNAL_OR_START'
    RERUN = 'RERUN'
    APPLY = 'APPLY'
    CREATE_SCHEDULE = 'CREATE_SCHEDULE'
    FIRE_SCHEDULE = 'FIRE_SCHEDULE'
    REGISTER_READER = 'REGISTER_READER'
    REMOVE = 'REMOVE'
    FEED_READ = 'FEED_READ'


def lost_reply_of(lost: LostWriteWire) -> LostReply:
    """The reason of a lost reply. `retry` is the value that the core gives in `lost_call.keying`."""
    match lost.retry:
        case RetryCondition.SAME_CALL_AGAIN:
            return LostReply(retry=RetryCondition.SAME_CALL_AGAIN, subject=lost.subject, detail=lost.detail)
        case RetryCondition.ONLY_AS_REPEAT:
            return LostReply(retry=RetryCondition.ONLY_AS_REPEAT, subject=lost.subject, detail=lost.detail)
        case _:
            raise HorsiesDefect('lost_reply_of', f'a lost reply cannot carry the retry value {lost.retry.value}')


def _first[T](values: tuple[T, ...], verb: WriteVerb) -> T:
    if not values:
        raise HorsiesDefect('failed_write', f'the lost {verb.value} names no run, so its Maybe outcome has no run')
    return values[0]


# The return type is `Any`: `verb` picks the `Not...` outcome type at run time, and each caller passes the verb that builds the outcome type it returns, so no static type links the verb to the type.
def not_written(verb: WriteVerb, reason: Reason) -> Any:
    """The `Not...` outcome of `verb` for `reason`."""
    match verb:
        case WriteVerb.SEND | WriteVerb.SEND_BATCH:
            return NotSent(reason)
        case WriteVerb.START | WriteVerb.START_BATCH:
            return NotStarted(reason)
        case WriteVerb.SIGNAL:
            return NotSignaled(reason)
        case WriteVerb.SIGNAL_OR_START:
            return NotSignaledOrStarted(reason)
        case WriteVerb.RERUN:
            return NotRerun(reason)
        case WriteVerb.APPLY:
            return NotApplied(reason)
        case WriteVerb.CREATE_SCHEDULE:
            return NotCreated(reason)
        case WriteVerb.FIRE_SCHEDULE:
            return NotFired(reason)
        case WriteVerb.REGISTER_READER:
            return NotRegistered(reason)
        case WriteVerb.REMOVE:
            return NotRemoved(reason)
        case WriteVerb.FEED_READ:
            raise HorsiesDefect('not_written', 'feed.read gives NotRead, which the caller builds')


def maybe_written(
    # SAFETY: `verb` picks the `Maybe...` outcome type at run time, and the caller passes the reason, the refs and the decoder of that type; no static type links the verb to the type.
    verb: WriteVerb, reason: Any, *, runs: tuple[Any, ...], text: str, decoder: Callable[[object, bool], Any] | None
) -> Any:
    """The `Maybe...` outcome of `verb`. `runs` are the typed refs of the runs that the write would have made."""
    match verb:
        case WriteVerb.SEND:
            return MaybeSent(reason=reason, run=_first(runs, verb), _text=text, _decoder=decoder)
        case WriteVerb.SEND_BATCH:
            return MaybeBatchSent(reason=reason, runs=runs, _text=text, _decoder=decoder)
        case WriteVerb.START:
            return MaybeStarted(reason=reason, run=_first(runs, verb), _text=text, _decoder=decoder)
        case WriteVerb.START_BATCH:
            return MaybeBatchStarted(reason=reason, runs=runs, _text=text, _decoder=decoder)
        case WriteVerb.SIGNAL:
            return MaybeSignaled(reason=reason, _text=text, _decoder=decoder)
        case WriteVerb.SIGNAL_OR_START:
            return MaybeSignaledOrStarted(reason=reason, run=_first(runs, verb))
        case WriteVerb.RERUN:
            return MaybeRerun(reason=reason, run=_first(runs, verb), _text=text, _decoder=decoder)
        case WriteVerb.APPLY:
            return MaybeApplied(reason)
        case WriteVerb.CREATE_SCHEDULE:
            return MaybeCreated(reason)
        case WriteVerb.FIRE_SCHEDULE:
            return MaybeFired(reason)
        case WriteVerb.REGISTER_READER:
            return MaybeRegistered(reason)
        case WriteVerb.REMOVE:
            return MaybeRemoved(reason)
        case WriteVerb.FEED_READ:
            return MaybeRead(reason)


def failed_write(
    refusal: WireRefusal,
    verb: WriteVerb,
    *,
    refs_of: RefsOf | None = None,
    # SAFETY: the callback gives the run ref type of the calling verb (task or workflow), which `failed_write` does not name.
    conflict_ref_of: Callable[[TaskRunId | WorkflowRunId], Any] | None = None,
) -> Any:
    """The failed outcome of a write that the core refused or whose reply was lost.

    A `KeyConflictWire` gives `KeyConflict(run)`, which needs `conflict_ref_of`. A wire refusal with no v10 reason is a
    defect: the call that can meet it says so before it calls this.
    """
    match refusal:
        case LostWriteWire() as lost:
            if refs_of is None and lost.new_runs:
                raise HorsiesDefect('failed_write', f'the lost {verb.value} names runs, and the call gave no way to make refs of them')
            runs = refs_of(lost.new_runs) if refs_of is not None else ()
            return maybe_written(
                verb, lost_reply_of(lost), runs=runs, text=lost.text, decoder=lost.decoder
            )
        case KeyConflictWire() as conflict:
            if conflict_ref_of is None:
                raise HorsiesDefect('failed_write', f'{verb.value} met a key conflict, and has no run type for it')
            return KeyConflict(conflict_ref_of(conflict.existing))
        case ScheduleNameTakenWire():
            raise HorsiesDefect('failed_write', f'{verb.value} met a schedule name conflict')
        case NoV10ReasonWire() as unmapped:
            raise HorsiesDefect(
                'failed_write', f'{verb.value} met {unmapped.refusal_class}, which has no reason in the v10 API'
            )
        case Reason() as reason:
            return not_written(verb, reason)


def reason_of(refusal: WireRefusal, call: CallName) -> Reason:
    """The reason of a read, a wait or a test that the core refused. A wire answer that is no reason is a defect."""
    match refusal:
        case Reason() as reason:
            return reason
        case _:
            raise HorsiesDefect(call.value, f'the call met a wire answer that is no reason: {refusal!r}')


# The return type is `Any`: each caller returns this `NotRead` as the not-read variant of its own outcome type, and the reasons that variant allows differ per call.
def not_read(refusal: WireRefusal, call: CallName) -> Any:
    """`NotRead(reason)` for a read or a wait that the core refused."""
    return NotRead(reason_of(refusal, call))


def value_unreadable(call: CallName, failure: DecodeFailure) -> NotRead[DeployError[DeployCode]]:
    """`NotRead(DeployError(RUN_VALUE_UNREADABLE))` for a stored value that does not decode into its declared type.

    The value is in the database and is not changed. A deployment change (a type that fits the stored value) lets the
    same read work.
    """
    return NotRead(
        DeployError(
            code=DeployCode.RUN_VALUE_UNREADABLE,
            subject=ReasonSubject(call=call, target=None),
            detail=failure.message,
        )
    )


def caller_refusal(refusal: WireRefusal, call: str) -> Reason:
    """The reason of a call in a caller transaction that the core refused."""
    match refusal:
        case Reason() as reason:
            return reason
        case _:
            raise HorsiesDefect(call, f'the call met a wire answer that is no reason: {refusal!r}')
