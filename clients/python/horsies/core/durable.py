"""Durable function wire helpers, body wrappers, and suspend control flow."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Protocol, assert_never, cast, overload

import horsies._core as _core
from horsies.core.bridge_dict import BridgeDict
from horsies._class_markers import signal_name_of
from horsies._catalog import wire_context as wc
from horsies._catalog.defaults import CLUSTER_STORED_VALUE_LIMIT_BYTES
from horsies._outcomes import (
    AnyOutcome,
    Applied,
    AlreadyInTargetState,
    ChildOutcome,
    Completed,
    EarlierEndRequestKept,
    EndRequestRecorded,
    Err,
    Found,
    GraphChildOutcome,
    KeyConflict,
    NotApplied,
    NotCompleted,
    NotPublishedYet,
    NotRead,
    NotSent,
    NotSignaled,
    NotSignaledOrStarted,
    NotStarted,
    Ok,
    Published,
    RecordedKeyedSendOutcome,
    RecordedMoveToVersionOutcome,
    RecordedPublishedOutcome,
    RecordedRequestEndOutcome,
    RecordedSendOutcome,
    RecordedUnblockOutcome,
    RecordedWorkflowCommandOutcome,
    Replied,
    ReplyNotComing,
    Seen,
    Sent,
    Signaled,
    SignaledOpenRun,
    Started,
    StartedWithSignal,
    StepOutcome,
    VersionMoveRecorded,
)
from horsies._outcome_support import (
    BodyEndClean,
    FailedOutcomeReturned,
    LookedAtLedger,
    UnhandledFailedOutcome,
    UnhandledMaybeOutcome,
    begin_ledger,
    end_ledger,
    judge_body_end,
    track_if_failed,
)
from horsies._reasons import (
    CallName,
    CancelRefusedTaskRunning,
    ChildStepReleased,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    HorsiesDefect,
    InvalidCall,
    InvalidCallCode,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    KeyRunEnding,
    NameKind,
    NamedTarget,
    NewSegmentWithOpenSteps,
    NotQuarantined,
    QuarantineNotCurrent,
    ReasonSubject,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
    TaskRunIsStepOfWorkflowRun,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    WaitTargetRunsInsideWakeUp,
)
from horsies._runs import (
    AnyWorkflowRunRef,
    ChangeToken,
    DeadlineCause,
    Origin,
    QuarantineId,
    ReplyNotComingCause,
    RunEndKind,
    SignalAwaitingReply,
    SignalDelivery,
    SignalSent,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
    WorkflowRunStateCode,
)
from horsies.core.codec_failures import DecodeFailure
from horsies.core.deadline_scope import deadline_first_attempt_only
from horsies.core.retry_wire import stored_step_options
from horsies.core.text_refusal import key_refusal, text_refusal
from horsies.core.end_kind import run_end_kind_of
from horsies.core.exception_text import exception_message
from horsies.core.outcome_map import value_unreadable
from horsies.core.codec import (
    cancelled_ordeadline_passed_end,
    decode_bytes,
    decode_error_outcome,
    deadline_passed_end,
    encode_failed_outcome_error_data,
    encode_value,
    extract_declared_error_payload,
    extract_signal_reply_type,
    is_never_type,
    require_ended_at,
)
from horsies.core.events_conv import decode_origin_dict
from horsies.core.telemetry import context_trace_of
from horsies.core.wire_reads import decode_task_state_record, decode_wf_state_record, required_dedup_digest
from horsies.core.run_limit_key import limit_key_json
from horsies.core.wire_sends import encode_run_limit

if TYPE_CHECKING:
    from horsies._app import CodecRole, CodecRoot, ValueCodec
    from horsies._codes import RecordedSendInvalid, RecordedSendKeyedInvalid
    from horsies._context import (
        ChildAtParentEnd,
        NewSegment,
        Pending,
        _ChangeMember,
        SignalArrival,
        WaitMember,
    )
    from horsies._definitions import (
        DatabaseStepTask,
        Deadline,
        DurableFunction,
        EndHook,
        KeyedRunLimit,
        Once,
        PublishedValue,
        Queue,
        Retention,
        RunLimit,
        Signal,
        Task,
        WorkflowDefinition,
    )

def encode_ctx_retention[D, F](ret: Retention | None, days_cls: Callable[..., D], forever_cls: type[F]) -> D | F:
    """Encode a `Retention` into a generated context-wire retention union."""
    if ret is None:
        from horsies._definitions import DEFAULT_RETENTION_DAYS

        return days_cls(days=DEFAULT_RETENTION_DAYS)
    if ret._days is None:
        return forever_cls()
    return days_cls(days=ret._days)


def encode_ctx_location_retention[D, F, N](
    ret: Retention | None,
    days_cls: Callable[..., D],
    forever_cls: type[F],
    not_known_cls: type[N],
) -> D | F | N:
    """Encode a run-location `Retention` into a generated context-wire location retention union.
    An id-only ref carries `None` and is sent as `not_known` so the core locates its class."""
    if ret is None:
        return not_known_cls()
    if ret._days is None:
        return forever_cls()
    return days_cls(days=ret._days)


def encode_opt_ctx_retention[D, F](
    ret: Retention | None, days_cls: Callable[..., D], forever_cls: type[F]
) -> D | F | None:
    """Encode an optional `Retention` for a context send/start/signal-or-start (`None` lets the core resolve it)."""
    if ret is None:
        return None
    if ret._days is None:
        return forever_cls()
    return days_cls(days=ret._days)


# SAFETY: `wire` is one of the generated retention classes of a context answer (`Days` with a `days` field, or `Forever` with none); the function reads only `days`, and `int()` refuses a value that is no number.
def decode_ctx_retention(wire: object) -> Retention:
    """Decode a generated context-wire retention union into `Retention`."""
    from horsies._definitions import Retention

    days = getattr(wire, 'days', None)
    if days is None:
        return Retention.forever()
    return Retention.days(int(days))


def retention_of_ref(ref: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef) -> Retention | None:
    """Return the declared or explicit `Retention` for a typed run ref, or `None` for `of_id` refs."""
    if ref._retention is not None:
        return ref._retention
    defn = ref._definition
    if defn is not None:
        from horsies._definitions import resolved_retention

        return resolved_retention(defn._retention)
    return None


class _HorsiesSuspend(BaseException):
    """Internal control-flow signal raised when a durable wake-up suspends or stops.

    Inherits from `BaseException` (not `Exception`) so user `except Exception:` blocks
    do not swallow suspension; `horsies check` flags bare `except:` / `except BaseException:`.
    """


def _run_limit_full(run_limit: RunLimit | KeyedRunLimit | None, max_open: int, subject: ReasonSubject) -> RunLimitFull:
    """The `RunLimitFull` of a call that the core refused for a full limit. The core names the number of places; the limit
    is the one that the definition of the call declares, so a refusal for a call that declares none is a defect."""
    from horsies._definitions import KeyedRunLimit

    if run_limit is None:
        raise HorsiesDefect(subject.call.value, 'core fact missing: the core refused a call that declares no run limit for a full limit')
    limit_name = run_limit._limit._name if isinstance(run_limit, KeyedRunLimit) else run_limit._name
    return RunLimitFull(limit=limit_name, max_open=max_open, subject=subject, detail='run limit full')


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to `limit_key_json`, which hands it to the key function that the run limit declared for that input.
def _step_limit_key(run_limit: RunLimit | KeyedRunLimit | None, input_val: object, subject: str) -> bytes | None:
    """The plain canonical JSON of the key value of a step's target limit keyed by an input field, as a send of the same
    input carries it; `None` for a target whose limit has another scope or that names no limit. A key value that does
    not encode is a defect, as a step input that does not encode is."""
    from horsies._definitions import KeyedRunLimit

    if not isinstance(run_limit, KeyedRunLimit):
        return None
    match run_limit._scope:
        case 'CREATING_RUN':
            return None
        case 'INPUT_FIELD':
            encoded = limit_key_json(run_limit, input_val, subject)
            if isinstance(encoded, Err):
                raise HorsiesDefect(subject, f'the run limit key cannot be encoded: {encoded.error.message}')
            return encoded.value
        case other:
            raise HorsiesDefect(subject, f'a keyed run limit has the scope {other!r}, which the wire does not name')


# SAFETY: `value` is a user value of any type; `encode_value` returns an `Err` for a value that cannot cross the wire, and the function turns it into an `InvalidCall`.
def _encoded_or_invalid(
    value: object, call: CallName, field: str, code: InvalidCallCode = InvalidCallCode.INPUT_REFUSED
) -> bytes | InvalidCall:
    """The wire bytes of `value`, or the `InvalidCall` (with `code`) that names why it cannot cross the wire."""
    encoded = encode_value(value)
    if isinstance(encoded, Err):
        return InvalidCall(code=code, field=field, subject=_subject(call), detail=encoded.error.message)
    return encoded.value


# SAFETY: `value` is a user value of any type; `encode_value` returns an `Err` for a value that cannot cross the wire, and the function turns it into a `HorsiesDefect`.
def _encoded_or_defect(value: object, subject: str, what: str) -> bytes:
    """The wire bytes of `value`. A value that cannot cross the wire where the call has no refusal is a defect."""
    encoded = encode_value(value)
    if isinstance(encoded, Err):
        raise HorsiesDefect(subject, f'{what} cannot be encoded: {encoded.error.message}')
    return encoded.value


def _decoded_or_defect(decoded: Ok[object] | Err[DecodeFailure], subject: str, what: str) -> object:
    """The decoded value. A stored value that does not decode where the call has no unreadable answer is a defect."""
    if isinstance(decoded, Err):
        raise HorsiesDefect(subject, f'{what} does not decode into its declared type: {decoded.error.message}')
    return decoded.value


class _UnreadableRecord(BaseException):
    """A recorded value that does not decode into its declared type. The wake-up ends as
    `RECORD_UNREADABLE` with the record, the declared type and the decode cause."""

    def __init__(self, record: str, declared_type: str, cause: str) -> None:
        self.record = record
        self.declared_type = declared_type
        self.cause = cause
        super().__init__(f'{record} ({declared_type}): {cause}')


# SAFETY: `tp` is a declared Python type in any typing form (a class, a generic alias, a union); the function reads only its name.
def _type_text(tp: object) -> str:
    """The name of a declared Python type for the subject of an unreadable record."""
    for name in (getattr(tp, '__qualname__', None), getattr(tp, '__name__', None)):
        if isinstance(name, str) and name:
            return name
    return str(tp)


# SAFETY: `declared_type` is a declared Python type in any typing form; it goes unchanged to `_type_text`, which reads only its name.
def _decoded_or_unreadable(
    decoded: Ok[object] | Err[DecodeFailure], record: str, declared_type: object, what: str
) -> object:
    """The decoded value. A recorded value that does not decode into its declared type ends the
    wake-up as an unreadable record; it is never the code raise of the body."""
    if isinstance(decoded, Err):
        raise _UnreadableRecord(record, _type_text(declared_type), f'{what}: {decoded.error.message}')
    return decoded.value


def _declared_signal_name(signal_cls: type[object] | None, subject: str) -> str:
    """The name that `@horsies.signal` set on `signal_cls`. A class without it is a defect of the program: the call
    cannot name the signal. Effects: none."""
    if signal_cls is None:
        raise HorsiesDefect(subject, 'a signal wait member names no signal class')
    name = signal_name_of(signal_cls)
    if name is None:
        raise HorsiesDefect(subject, f'signal class {signal_cls.__name__} is not decorated with @horsies.signal')
    return name


@dataclass(frozen=True, slots=True)
class _SignalRequestParts:
    """The wire members of one `ctx.signal` request except its client UUIDv7 request id, which is minted after the
    inputs of the call pass validation."""

    target: wc.CtxSignalReqTarget
    expected_workflow_name: str | None
    signal_name: str
    payload: bytes
    match_key: wc.CtxSignalReqMatchKey
    dedup: wc.CtxSignalReqDedup

    def encode(self, request_id: uuid.UUID) -> tuple[bytes, bytes]:
        return wc.encode_ctx_signal(
            wc.CtxSignalReq(
                target=self.target,
                expected_workflow_name=self.expected_workflow_name,
                signal_name=self.signal_name,
                payload=self.payload,
                match_key=self.match_key,
                dedup=self.dedup,
                request_id=request_id,
            )
        )


def _published_value_name(member: _ChangeMember[Any]) -> str:
    """The name of the published value that a PUBLISHED change member watches. The constructor of the member always sets
    it for this kind; a member without it is a defect. Effects: none."""
    if member._published_name is None:
        raise HorsiesDefect('ctx.wait', 'core fact missing: a PUBLISHED change member has no published value name')
    return member._published_name


def workflow_hook_version(hook: EndHook) -> int:
    """The version of the workflow that a workflow end hook starts. Only a workflow definition is a target of this kind;
    any other target is a defect. Effects: none."""
    from horsies._definitions import AnyWorkflow

    target = hook._target
    if not isinstance(target, AnyWorkflow):
        raise HorsiesDefect('end_hook', f'a workflow end hook names {type(target).__name__}, which is no workflow')
    return target.version


def _subject(call: CallName, target: TaskRunId | WorkflowRunId | NamedTarget | None = None) -> ReasonSubject:
    return ReasonSubject(call=call, target=target)


def _make_invalid(call: CallName, code: str, field: str, detail: str) -> InvalidCall:
    """An `InvalidCall`. A code that the catalog does not name is a defect of the core contract."""
    try:
        enum_code = InvalidCallCode(code)
    except ValueError as err:
        raise HorsiesDefect(f'ctx.{call.value}', f'the core named the invalid-call code {code!r}, which is not in the catalog') from err
    return InvalidCall(code=enum_code, field=field, subject=_subject(call), detail=detail)


def _handle_unanswered(
    meta: bytes,
    _values: bytes,
    *,
    call: CallName,
    allow_invalid_call: bool = False,
    allow_new_segment_refusal: bool = False,
) -> InvalidCall | NewSegmentWithOpenSteps:
    unans = wc.decode_ctx_unanswered(meta)
    match unans:
        case wc.CtxUnansweredReplySuspended() | wc.CtxUnansweredReplyStopped():
            raise _HorsiesSuspend()
        case wc.CtxUnansweredReplyDefect(subject=subj, cause=cause):
            raise HorsiesDefect(subj, cause)
        case wc.CtxUnansweredReplyFailed(error=err):
            match err:
                case wc.CtxUnansweredReplyFailedErrorSuspend():
                    raise _HorsiesSuspend()
                case wc.CtxUnansweredReplyFailedErrorInvalidCall(detail=detail, code=code, field=field):
                    if allow_invalid_call:
                        return _make_invalid(call, code, field, detail)
                    raise HorsiesDefect(f'ctx.{call.value}', f'{code} ({field}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorNewSegment(detail=detail, refusal=ref):
                    if allow_new_segment_refusal and isinstance(
                        ref, wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalNewSegmentWithOpenSteps
                    ):
                        return NewSegmentWithOpenSteps(
                            open_steps=ref.open_steps,
                            subject=_subject(call),
                            detail=detail,
                        )
                    refusal_name = type(ref).__name__.rpartition('Refusal')[-1] or type(ref).__name__
                    raise HorsiesDefect(f'ctx.{call.value}', f'new_segment refused ({refusal_name}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorRunNotActive():
                    raise _HorsiesSuspend()
                case wc.CtxUnansweredReplyFailedErrorQuarantine(detail=detail, reason=reason):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the run is quarantined ({reason}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorWorkflowFailed(detail=detail, error_code=error_code):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the workflow failed ({error_code}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorWakeUpTimeLimit(detail=detail, step_seq=step_seq):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the wake-up time limit fired at step {step_seq}: {detail}')
                case wc.CtxUnansweredReplyFailedErrorLostClaim(detail=detail):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the wake-up claim was lost: {detail}')
                case wc.CtxUnansweredReplyFailedErrorRunAbsent(detail=detail):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the run is absent: {detail}')
                case wc.CtxUnansweredReplyFailedErrorCallDeferred(detail=detail, step_seq=step_seq):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the call of step {step_seq} was deferred: {detail}')
                case wc.CtxUnansweredReplyFailedErrorVersionMoveRefused(detail=detail):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the version move was refused: {detail}')
                case wc.CtxUnansweredReplyFailedErrorVersionMoveSuperseded(detail=detail):
                    raise HorsiesDefect(f'ctx.{call.value}', f'another version move committed: {detail}')
                case wc.CtxUnansweredReplyFailedErrorBroker(detail=detail):
                    raise HorsiesDefect(f'ctx.{call.value}', f'the core failed: {detail}')
                case _:
                    assert_never(err)
        case _:
            assert_never(unans)


def encode_step_deadline(deadline: Deadline | None) -> wc.CtxRunStepReqDeadline | None:
    if deadline is None:
        return None
    scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
        'BEFORE_FIRST_ATTEMPT' if deadline_first_attempt_only(deadline, 'ctx.run_step') else 'BEFORE_EVERY_ATTEMPT'
    )
    if isinstance(deadline._start_by, timedelta):
        return wc.CtxRunStepReqDeadlineAfterDue(duration=deadline._start_by, scope=scope)
    return wc.CtxRunStepReqDeadlineAt(instant=deadline._start_by, scope=scope)


def encode_start_step_deadline(deadline: Deadline | None) -> wc.CtxStartStepReqDeadline | None:
    if deadline is None:
        return None
    scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
        'BEFORE_FIRST_ATTEMPT' if deadline_first_attempt_only(deadline, 'ctx.start_step') else 'BEFORE_EVERY_ATTEMPT'
    )
    if isinstance(deadline._start_by, timedelta):
        return wc.CtxStartStepReqDeadlineAfterDue(duration=deadline._start_by, scope=scope)
    return wc.CtxStartStepReqDeadlineAt(instant=deadline._start_by, scope=scope)


def _encode_hooks_for[T, W, A, N](
    hooks: Sequence[EndHook],
    task_cls: Callable[..., T],
    wf_cls: Callable[..., W],
    after_cls: Callable[..., A],
    no_dl_cls: Callable[[], N],
) -> list[T | W]:
    out: list[T | W] = []
    for hook in hooks:
        match hook._kind:
            case 'TASK':
                dl = no_dl_cls() if hook._deadline is None else after_cls(length=hook._deadline)
                out.append(task_cls(task_name=hook._target.name, deadline=dl))
            case 'WORKFLOW_VERSION':
                out.append(wf_cls(workflow_name=hook._target.name, version=workflow_hook_version(hook)))
            case other:
                raise HorsiesDefect('end_hook', f'the end hook has the kind {other!r}, which this client does not know')
    return out


type _StepOrChildOutcome = StepOutcome[object, object] | ChildOutcome[object, object] | GraphChildOutcome[object]


# SAFETY: `ok_type` is the declared output type of a step (any typing form); `decode_bytes` refuses a stored value that does not decode into it.
def decode_step_outcome_fields(
    ans: wc.CtxRunStepAns | wc.CtxAwaitStepAns | wc.CtxRunInlineStepAns | wc.CtxRunDatabaseStepAns | wc.CtxRunChildAns,
    *,
    ok_type: object,
    error_map: Mapping[str, type],
) -> _StepOrChildOutcome:
    """The `StepOutcome` or `ChildOutcome` of an ended step or child: `Completed`, a declared error, or `NotCompleted`."""
    if isinstance(
        ans,
        (
            wc.CtxRunStepAnsSucceeded,
            wc.CtxAwaitStepAnsSucceeded,
            wc.CtxRunInlineStepAnsSucceeded,
            wc.CtxRunDatabaseStepAnsSucceeded,
            wc.CtxRunChildAnsSucceeded,
        ),
    ):
        return Completed(
            _decoded_or_unreadable(
                decode_bytes(ans.output, ok_type, error_map=error_map),
                'STEP_OUTCOME',
                ok_type,
                'the stored output of a step does not decode into its declared type',
            )
        )
    if isinstance(
        ans,
        (
            wc.CtxRunStepAnsFailed,
            wc.CtxAwaitStepAnsFailed,
            wc.CtxRunInlineStepAnsFailed,
            wc.CtxRunDatabaseStepAnsFailed,
            wc.CtxRunChildAnsFailed,
        ),
    ):
        # SAFETY: the runtime declared error map of the step or child gives one outcome of its declared outcome union.
        return cast(
            '_StepOrChildOutcome',
            _decode_failed_step_outcome(
                ans.error_code, ans.error_message, ans.error_data, ans.ended_at, ans.deadline_cause, error_map
            ),
        )
    if isinstance(
        ans,
        (
            wc.CtxRunStepAnsCancelled,
            wc.CtxAwaitStepAnsCancelled,
            wc.CtxRunInlineStepAnsCancelled,
            wc.CtxRunDatabaseStepAnsCancelled,
            wc.CtxRunChildAnsCancelled,
        ),
    ):
        # SAFETY: a cancelled step or child gives the cancelled or deadline-passed variant of its outcome union.
        return cast(
            '_StepOrChildOutcome',
            cancelled_ordeadline_passed_end(
                'ctx.step_outcome',
                ended_at=ans.ended_at,
                cancel_cause=ans.cancel_cause,
                deadline_cause=ans.deadline_cause,
            ),
        )
    # SAFETY: a released child step is the released variant of a child workflow step outcome.
    return cast('_StepOrChildOutcome', _child_step_released(WorkflowRunId._from_uuid(ans.child_run), ans.released_at))


def _child_step_released(child: WorkflowRunId, released_at: datetime) -> NotCompleted[ChildStepReleased]:
    return NotCompleted(
        ChildStepReleased(
            child=child,
            released_at=released_at,
            subject=_subject(CallName.STEP),
            detail='the parent run ended and released the child run of this step',
        )
    )


def _decode_failed_step_outcome(
    error_code: str,
    error_message: str | None,
    error_data: bytes | None,
    ended_at: datetime | None,
    deadline_cause: str | None,
    error_map: Mapping[str, type],
) -> object:
    if deadline_cause is not None:
        return deadline_passed_end(
            DeadlineCause(deadline_cause), require_ended_at(ended_at, 'ctx.step_outcome', error_code)
        )
    declared = error_map.get(error_code)
    declared_type: object = error_code if declared is None else declared
    return _decoded_or_unreadable(
        decode_error_outcome(error_code, error_message, error_data, error_map, ended_at=ended_at),
        'STEP_OUTCOME',
        declared_type,
        f'the stored error data of a step ({error_code}) does not decode into its declared type',
    )


# SAFETY: `ok_type` is the declared output type of a step (any typing form); `decode_bytes` refuses a stored value that does not decode into it.
def _decode_wait_step_outcome(
    outcome: wc.CtxWaitFirstAnsStepEndedOutcome | wc.CtxWaitAllAnsAllEndedMembersItemStepOutcome,
    *,
    ok_type: object,
    error_map: Mapping[str, type],
) -> object:
    if isinstance(outcome, (wc.CtxWaitFirstAnsStepEndedOutcomeSucceeded, wc.CtxWaitAllAnsAllEndedMembersItemStepOutcomeSucceeded)):
        return Completed(
            _decoded_or_unreadable(
                decode_bytes(outcome.output, ok_type, error_map=error_map),
                'STEP_OUTCOME',
                ok_type,
                'the stored output of a step does not decode into its declared type',
            )
        )
    if isinstance(outcome, (wc.CtxWaitFirstAnsStepEndedOutcomeFailed, wc.CtxWaitAllAnsAllEndedMembersItemStepOutcomeFailed)):
        return _decode_failed_step_outcome(
            outcome.error_code,
            outcome.error_message,
            outcome.error_data,
            outcome.ended_at,
            outcome.deadline_cause,
            error_map,
        )
    if isinstance(outcome, (wc.CtxWaitFirstAnsStepEndedOutcomeCancelled, wc.CtxWaitAllAnsAllEndedMembersItemStepOutcomeCancelled)):
        return cancelled_ordeadline_passed_end(
            'ctx.wait_step_outcome',
            ended_at=outcome.ended_at,
            cancel_cause=outcome.cancel_cause,
            deadline_cause=outcome.deadline_cause,
        )
    return _child_step_released(WorkflowRunId._from_uuid(outcome.child_run), outcome.released_at)


_FAILURE_MESSAGE_GIVEN = (
    wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailureMessageGiven,
    wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailureMessageGiven,
    wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEndedFailureMessageGiven,
    wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskEndedFailureMessageGiven,
)


def _change_token_position(text: str) -> int:
    """The position (state change number or publish count) that a change token holds. The client writes the text itself, so
    a text that is no whole number is a defect."""
    try:
        return int(text)
    except ValueError as err:
        raise HorsiesDefect('ctx.wait', f'a change token holds the position {text!r}, which is no whole number') from err


def _ended_failure_of(
    failure: (
        wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure
        | wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure
        | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEndedFailure
        | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskEndedFailure
        | None
    ),
) -> tuple[str, str | None]:
    """The code and the message of a failed run's ended fact; `None` for a message that the run did not give."""
    if failure is None:
        raise HorsiesDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    if isinstance(failure.message, _FAILURE_MESSAGE_GIVEN):
        return failure.error_code, failure.message.text
    return failure.error_code, None


def _workflow_state_enum(text: str) -> WorkflowRunStateCode:
    if text in ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED', 'DEADLINE_PASSED'):
        return WorkflowRunStateCode.ENDED
    return WorkflowRunStateCode(text)


def _end_kind_from_wf_state(text: str, subject: str) -> RunEndKind:
    """The end kind of an ended workflow state text. `EXPIRED` is the state text of `DEADLINE_PASSED`. A text that
    names no end kind is a defect of the client build (`HorsiesDefect` with the subject and the text)."""
    if text == 'EXPIRED':
        return RunEndKind.DEADLINE_PASSED
    return run_end_kind_of(text, subject)


def _decode_absent_reason(reason: str, call: CallName) -> RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit:
    subj = _subject(call)
    if reason == 'RUN_DROPPED_BY_RETENTION':
        return RunDroppedByRetention(subject=subj, detail=reason)
    if reason == 'RUN_NOT_FOUND_MAY_STILL_COMMIT':
        return RunNotFoundMayStillCommit(subject=subj, detail=reason)
    return RunNotFound(subject=subj, detail=reason)


def _unwrap_stored_bytes(
    raw: bytes,
    *,
    role: CodecRole,
    root: CodecRoot,
    value_codec: ValueCodec | None,
    call: CallName,
) -> bytes | ValueErased:
    """Strip the 1-byte stored-value codec header (`0x00` plain, `0x01` custom codec)."""
    from horsies._app import CodecContext

    if not raw:
        return raw
    header = raw[0]
    body = raw[1:]
    if header == 0x00:
        return body
    if header == 0x01:
        if value_codec is None:
            raise HorsiesDefect('ValueCodec', f'custom-encoded stored value ({role.value}) received with no ValueCodec')
        decoded = value_codec.decode(body, CodecContext(role=role, root=root))
        if decoded is None:
            return ValueErased(subject=_subject(call), detail=f'stored value ({role.value}) erased by value codec')
        return decoded
    return raw


def _decode_change_answer(
    answer: wc.CtxWaitFirstAnsChangedAnswer | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
    member: WaitMember[Any],
    *,
    value_codec: ValueCodec | None = None,
) -> object:
    """The answer of a `ChangeOf` member: the member's change type (`TaskEndChange`, `StateChange`, ...)."""
    from horsies._app import CodecRole

    # SAFETY: the core answers with a changed answer only for a wait member of the kind `Change` on the wire, and `encode_wait_first_member` and `encode_wait_all_member` write that kind only for a `_ChangeMember`.
    cm = cast('_ChangeMember[Any]', member)
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerRefused, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerRefused)):
        if answer.refusal == 'WAIT_TARGET_RUNS_INSIDE_WAKE_UP':
            return NotRead(WaitTargetRunsInsideWakeUp(subject=_subject(CallName.WAIT), detail=answer.refusal))
        return NotRead(_decode_absent_reason(answer.refusal, CallName.WAIT))
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplySignalNotFound, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplySignalNotFound)):
        return NotRead(RunDroppedByRetention(subject=_subject(CallName.WAIT_REPLY), detail='signal not found'))
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplyNotComing, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplyNotComing)):
        return ReplyNotComing(
            cause=ReplyNotComingCause(answer.cause),
            receiver_end=_end_kind_from_wf_state(answer.receiver_end, f'ctx.{CallName.WAIT_REPLY.value}'),
        )
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplied, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplied)):
        plain = _unwrap_stored_bytes(
            answer.stored_value,
            role=CodecRole.REPLY,
            root=WorkflowRunId._from_uuid(answer.codec_root),
            value_codec=value_codec,
            call=CallName.WAIT_REPLY,
        )
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        return Replied(
            _decoded_or_unreadable(
                decode_bytes(plain, cm._value_type),
                'WAIT_ANSWER',
                cm._value_type,
                'the stored reply does not decode into its declared type',
            )
        )
    fact = answer.fact
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowState, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowState)):
        st = decode_wf_state_record(fact.state, CallName.WAIT)
        tok = ChangeToken._from_raw(str(fact.state_change_seq))
        return Seen(st, tok, 0)
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowPublished, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowPublished)):
        plain = _unwrap_stored_bytes(
            fact.stored_value,
            role=CodecRole.PUBLISHED_VALUE,
            root=WorkflowRunId._from_uuid(fact.codec_root),
            value_codec=value_codec,
            call=CallName.WAIT,
        )
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        val = decode_bytes(plain, cm._value_type)
        if isinstance(val, Err):
            return value_unreadable(CallName.WAIT, val.error)
        tok = ChangeToken._from_raw(str(fact.publish_count))
        return Seen(val.value, tok, 0)
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublished, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskPublished)):
        plain = _unwrap_stored_bytes(
            fact.stored_value,
            role=CodecRole.PUBLISHED_VALUE,
            root=TaskRunId._from_uuid(cm._run_uuid),
            value_codec=value_codec,
            call=CallName.WAIT,
        )
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        val = decode_bytes(plain, cm._value_type)
        if isinstance(val, Err):
            return value_unreadable(CallName.WAIT, val.error)
        tok = ChangeToken._from_raw(str(fact.publish_count))
        return Seen(val.value, tok, 0)
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEnded, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEnded)):
        return _decode_workflow_ended_fact(fact, cm, value_codec)
    return _decode_task_ended_fact(fact, cm, value_codec)


def _stored_or_erased(
    raw: bytes, *, role: CodecRole, root: CodecRoot, value_codec: ValueCodec | None
) -> bytes | ValueErased:
    return _unwrap_stored_bytes(raw, role=role, root=root, value_codec=value_codec, call=CallName.WAIT)


type _WorkflowEndedFact = (
    wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEnded
    | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEnded
)
type _TaskEndedFact = (
    wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEnded
    | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskEnded
)


def _decode_workflow_ended_fact(fact: _WorkflowEndedFact, cm: _ChangeMember[Any], value_codec: ValueCodec | None) -> object:
    from horsies._app import CodecRole

    root = WorkflowRunId._from_uuid(fact.codec_root)
    if fact.state == 'COMPLETED':
        if fact.stored_result is None:
            plain: bytes | ValueErased = b'null'
        else:
            plain = _stored_or_erased(fact.stored_result, role=CodecRole.OUTPUT, root=root, value_codec=value_codec)
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        done = decode_bytes(plain, cm._value_type, error_map=cm._error_map)
        if isinstance(done, Err):
            return value_unreadable(CallName.WAIT, done.error)
        return Completed(done.value)
    if fact.state in ('CANCELLED', 'EXPIRED'):
        return cancelled_ordeadline_passed_end(
            'ctx.wait', ended_at=fact.ended_at, cancel_cause=fact.cancel_cause, deadline_cause=fact.deadline_cause
        )
    if fact.failure is None:
        raise HorsiesDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    failure_code, failure_message = _ended_failure_of(fact.failure)
    failed = decode_error_outcome(
        failure_code,
        failure_message,
        None,
        cm._error_map,
        ended_at=fact.ended_at,
        return_encoded=cm._return_encoded,
    )
    if isinstance(failed, Err):
        return value_unreadable(CallName.WAIT, failed.error)
    return failed.value


def _decode_task_ended_fact(fact: _TaskEndedFact, cm: _ChangeMember[Any], value_codec: ValueCodec | None) -> object:
    from horsies._app import CodecRole

    root = TaskRunId._from_uuid(cm._run_uuid)
    if fact.outcome == 'COMPLETED':
        if fact.stored_result is None:
            plain: bytes | ValueErased = b'null'
        else:
            plain = _stored_or_erased(fact.stored_result, role=CodecRole.OUTPUT, root=root, value_codec=value_codec)
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        done = decode_bytes(plain, cm._value_type, error_map=cm._error_map)
        if isinstance(done, Err):
            return value_unreadable(CallName.WAIT, done.error)
        return Completed(done.value)
    if fact.outcome in ('CANCELLED', 'EXPIRED'):
        return cancelled_ordeadline_passed_end(
            'ctx.wait', ended_at=fact.ended_at, cancel_cause=fact.cancel_cause, deadline_cause=fact.deadline_cause
        )
    if fact.failure is None:
        raise HorsiesDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    t_err_plain: bytes | None = None
    if fact.failure.stored_error_data is not None:
        unwrapped = _stored_or_erased(fact.failure.stored_error_data, role=CodecRole.ERROR_DATA, root=root, value_codec=value_codec)
        if isinstance(unwrapped, ValueErased):
            return NotRead(unwrapped)
        t_err_plain = unwrapped
    task_failure_code, task_failure_message = _ended_failure_of(fact.failure)
    task_failed = decode_error_outcome(
        task_failure_code,
        task_failure_message,
        t_err_plain,
        cm._error_map,
        ended_at=fact.ended_at,
        return_encoded=cm._return_encoded,
    )
    if isinstance(task_failed, Err):
        return value_unreadable(CallName.WAIT, task_failed.error)
    return task_failed.value


type _StepHandleKind = Literal[
    'QUEUED_TASK',
    'INLINE_TASK',
    'DATABASE_TASK',
    'CHILD_WORKFLOW',
    'SLEEP',
    'SIGNAL_WAIT',
    'RECORDED_COMMAND',
    'PUBLISHED_VALUE',
    'RECORDED_VALUE',
    'SIGNAL_REPLY',
    'RECORDED_READ',
    'SIGNAL_OR_START',
    'WAIT_FIRST',
    'WAIT_ALL',
    'STOP_STEPS',
    'SIGNAL',
    'JOIN_NODE',
    'SEND',
    'START',
]


def _step_handle_kind(member: Pending[Any]) -> _StepHandleKind:
    # SAFETY: a `Pending` stores the `kind` of the core's own start-step answer (`kind=ans.kind` in every call that builds one), and that field has exactly these literals.
    return cast('_StepHandleKind', member._kind)


def encode_wait_first_member(member: WaitMember[Any]) -> wc.CtxWaitFirstReqMembersItem:
    from horsies._context import Pending, SignalArrival, _ChangeMember

    if isinstance(member, Pending):
        return wc.CtxWaitFirstReqMembersItemStep(
            handle=wc.CtxWaitFirstReqMembersItemStepHandle(
                step_seq=member._step_seq,
                kind=_step_handle_kind(member),
                task_run_id=member._task_run_id,
                child_workflow_run_id=member._child_workflow_run_id,
            )
        )
    if isinstance(member, SignalArrival):
        if member._is_end_request:
            return wc.CtxWaitFirstReqMembersItemSignal(arrival=wc.CtxWaitFirstReqMembersItemSignalArrivalEndRequest())
        sig_name = _declared_signal_name(member._signal_cls, 'ctx.wait_first')
        mk: wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKey = (
            wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKeyNoKey()
            if member._match_key is None
            else wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKeyKey(key=member._match_key)
        )
        return wc.CtxWaitFirstReqMembersItemSignal(
            arrival=wc.CtxWaitFirstReqMembersItemSignalArrivalDeclared(name=str(sig_name), match_key=mk)
        )
    if isinstance(member, _ChangeMember):
        return wc.CtxWaitFirstReqMembersItemChange(member=_encode_change_member_first(member))
    raise HorsiesDefect('ctx.wait_first', f'unsupported wait member {type(member).__name__}')


def _pending_member(member: WaitMember[Any]) -> Pending[Any]:
    """The step handle that a step-ended answer of the core names. An answer for another member kind is a defect."""
    from horsies._context import Pending

    if not isinstance(member, Pending):
        raise HorsiesDefect('ctx.wait', f'the core answered a step end for a wait member that is no step: {type(member).__name__}')
    return member


def _signal_arrival_member(member: WaitMember[Any]) -> SignalArrival[Any]:
    """The signal arrival that a signal-received answer of the core names. An answer for another member kind is a defect."""
    from horsies._context import SignalArrival

    if not isinstance(member, SignalArrival):
        raise HorsiesDefect('ctx.wait', f'the core answered a signal for a wait member that is no signal arrival: {type(member).__name__}')
    return member


def _reply_sent_of(cm: _ChangeMember[Any]) -> SignalAwaitingReply[Any]:
    """The sent signal that a reply wait member waits on. A reply member is built with one."""
    if cm._sent is None:
        raise HorsiesDefect('ctx.wait', 'a reply wait member carries no sent signal')
    return cm._sent


def _encode_change_member_first(cm: _ChangeMember[Any]) -> wc.CtxWaitFirstReqMembersItemChangeMember:
    if cm._kind == 'REPLY':
        sent = _reply_sent_of(cm)
        return wc.CtxWaitFirstReqMembersItemChangeMemberReply(
            sent=wc.CtxWaitFirstReqMembersItemChangeMemberReplySent(
                receiver=wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiver(
                    workflow_run_id=sent.run._uuid,
                    retention=encode_ctx_location_retention(
                        sent._retention,
                        wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiverRetentionDays,
                        wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiverRetentionForever,
                        wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiverRetentionNotKnown,
                    ),
                ),
                dedup_digest=required_dedup_digest(sent, 'ctx.wait'),
            )
        )
    after: wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfter = (
        wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterNotSeenYet()
    )
    if cm._after is not None:
        seq_val = _change_token_position(cm._after.to_text())
        if cm._kind == 'STATE':
            after = wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterStateChangeSeq(seq=seq_val)
        else:
            after = wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterPublishCount(count=seq_val)
    if cm._is_workflow:
        fact: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFact
        if cm._kind == 'END':
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactEnd()
        elif cm._kind == 'STATE':
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactState()
        else:
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactPublishedValue(
                workflow_name=cm._def_name,
                value_name=_published_value_name(cm),
            )
        watched: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatched = (
            wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRun(
                run=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRun(
                    workflow_run_id=cm._run_uuid,
                    retention=encode_ctx_location_retention(
                        cm._retention,
                        wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionDays,
                        wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionForever,
                        wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionNotKnown,
                    ),
                ),
                fact=fact,
            )
        )
    else:
        tfact: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFact = (
            wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFactEnd()
            if cm._kind == 'END'
            else wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFactPublishedValue(
                task_name=cm._def_name,
                value_name=_published_value_name(cm),
            )
        )
        watched = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRun(
            run=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRun(
                task_run_id=cm._run_uuid,
                retention=encode_ctx_location_retention(
                    cm._retention,
                    wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionDays,
                    wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionForever,
                    wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionNotKnown,
                ),
            ),
            fact=tfact,
        )
    return wc.CtxWaitFirstReqMembersItemChangeMemberObserve(watched=watched, after=after)


def encode_wait_all_member(member: WaitMember[Any]) -> wc.CtxWaitAllReqMembersItem:
    from horsies._context import Pending, _ChangeMember

    if isinstance(member, Pending):
        return wc.CtxWaitAllReqMembersItemStep(
            handle=wc.CtxWaitAllReqMembersItemStepHandle(
                step_seq=member._step_seq,
                kind=_step_handle_kind(member),
                task_run_id=member._task_run_id,
                child_workflow_run_id=member._child_workflow_run_id,
            )
        )
    if isinstance(member, _ChangeMember):
        return wc.CtxWaitAllReqMembersItemChange(member=_encode_change_member_all(member))
    raise HorsiesDefect('ctx.wait_all', f'unsupported wait_all member {type(member).__name__}')


def _encode_change_member_all(cm: _ChangeMember[Any]) -> wc.CtxWaitAllReqMembersItemChangeMember:
    if cm._kind == 'REPLY':
        sent = _reply_sent_of(cm)
        return wc.CtxWaitAllReqMembersItemChangeMemberReply(
            sent=wc.CtxWaitAllReqMembersItemChangeMemberReplySent(
                receiver=wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiver(
                    workflow_run_id=sent.run._uuid,
                    retention=encode_ctx_location_retention(
                        sent._retention,
                        wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiverRetentionDays,
                        wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiverRetentionForever,
                        wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiverRetentionNotKnown,
                    ),
                ),
                dedup_digest=required_dedup_digest(sent, 'ctx.wait'),
            )
        )
    after: wc.CtxWaitAllReqMembersItemChangeMemberObserveAfter = (
        wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterNotSeenYet()
    )
    if cm._after is not None:
        seq_val = _change_token_position(cm._after.to_text())
        if cm._kind == 'STATE':
            after = wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterStateChangeSeq(seq=seq_val)
        else:
            after = wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterPublishCount(count=seq_val)
    if cm._is_workflow:
        fact: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFact
        if cm._kind == 'END':
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactEnd()
        elif cm._kind == 'STATE':
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactState()
        else:
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactPublishedValue(
                workflow_name=cm._def_name,
                value_name=_published_value_name(cm),
            )
        watched: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatched = (
            wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRun(
                run=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRun(
                    workflow_run_id=cm._run_uuid,
                    retention=encode_ctx_location_retention(
                        cm._retention,
                        wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionDays,
                        wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionForever,
                        wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionNotKnown,
                    ),
                ),
                fact=fact,
            )
        )
    else:
        tfact: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFact = (
            wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFactEnd()
            if cm._kind == 'END'
            else wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFactPublishedValue(
                task_name=cm._def_name,
                value_name=_published_value_name(cm),
            )
        )
        watched = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRun(
            run=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRun(
                task_run_id=cm._run_uuid,
                retention=encode_ctx_location_retention(
                    cm._retention,
                    wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionDays,
                    wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionForever,
                    wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionNotKnown,
                ),
            ),
            fact=tfact,
        )
    return wc.CtxWaitAllReqMembersItemChangeMemberObserve(watched=watched, after=after)


def encode_wait_all_early(arr: SignalArrival[Any]) -> wc.CtxWaitAllReqEarlyItem:
    if arr._is_end_request:
        return wc.CtxWaitAllReqEarlyItemEndRequest()
    sig_name = _declared_signal_name(arr._signal_cls, 'ctx.wait_all')
    mk: wc.CtxWaitAllReqEarlyItemDeclaredMatchKey = (
        wc.CtxWaitAllReqEarlyItemDeclaredMatchKeyNoKey()
        if arr._match_key is None
        else wc.CtxWaitAllReqEarlyItemDeclaredMatchKeyKey(key=arr._match_key)
    )
    return wc.CtxWaitAllReqEarlyItemDeclared(name=str(sig_name), match_key=mk)


def _inline_step_retry(task: Task[Any, Any, Any]) -> wc.CtxRunInlineStepReqConfigRetry:
    """The retry of an inline step: by the stored options of its task, none when the task has no policy."""
    options = stored_step_options(task._retry, task._timeout)
    if options is None:
        return wc.CtxRunInlineStepReqConfigRetryNoRetry()
    return wc.CtxRunInlineStepReqConfigRetryByTaskOptions(options=options.encode('utf-8'))


def _database_step_retry(task: DatabaseStepTask[Any, Any, Any]) -> wc.CtxRunDatabaseStepReqConfigRetry:
    """The retry of a database step: by the stored options of its task, none when the task has no policy."""
    options = stored_step_options(task._retry, task._timeout)
    if options is None:
        return wc.CtxRunDatabaseStepReqConfigRetryNoRetry()
    return wc.CtxRunDatabaseStepReqConfigRetryByTaskOptions(options=options.encode('utf-8'))


class DurableContextEngine:
    """Shared request-encoding and answer-decoding logic for `AsyncWorkflowContext` and `WorkflowContext`."""

    __slots__ = ('_core', '_wf_name', '_origin', '_root_origin', '_value_codec')
    _core: _core.CoreDurableContext
    _wf_name: str
    _origin: Origin
    _root_origin: Origin
    _value_codec: ValueCodec | None

    def __init__(
        self, core_ctx: _core.CoreDurableContext, wf_name: str, *, value_codec: ValueCodec | None = None
    ) -> None:
        self._core = core_ctx
        self._wf_name = wf_name
        self._origin = decode_origin_dict(core_ctx.origin)
        self._root_origin = decode_origin_dict(core_ctx.root_origin)
        self._value_codec = value_codec

    async def _call_async[Answer](
        self,
        meta: bytes,
        values: bytes,
        decode_fn: Callable[[bytes, bytes], Answer],
        *,
        call: CallName,
        invalid_as: Callable[[InvalidCall], AnyOutcome] | None = None,
        named_as: str | None = None,
    ) -> Answer:
        """One call of the body. `invalid_as` turns an `InvalidCall` that the core gives into the outcome of the call;
        a call with no such outcome leaves it `None`, and the `InvalidCall` is a defect."""
        answered, ans_meta, ans_values = await self._core.dispatch_wire_async(meta, values)
        return self._finish(answered, ans_meta, ans_values, decode_fn, call, invalid_as, named_as)

    def _call_blocking[Answer](
        self,
        meta: bytes,
        values: bytes,
        decode_fn: Callable[[bytes, bytes], Answer],
        *,
        call: CallName,
        invalid_as: Callable[[InvalidCall], AnyOutcome] | None = None,
        named_as: str | None = None,
    ) -> Answer:
        answered, ans_meta, ans_values = self._core.dispatch_wire_blocking(meta, values)
        return self._finish(answered, ans_meta, ans_values, decode_fn, call, invalid_as, named_as)

    def _finish[Answer](
        self,
        answered: bool,
        ans_meta: bytes,
        ans_values: bytes,
        decode_fn: Callable[[bytes, bytes], Answer],
        call: CallName,
        invalid_as: Callable[[InvalidCall], AnyOutcome] | None,
        named_as: str | None,
    ) -> Answer:
        """`named_as` is the name of the call in the text of an end (`ctx.run_step`) when the call has no `CallName` of
        its own; the reason of a refusal keeps `call`."""
        tracked_name = named_as if named_as is not None else call.value
        if answered:
            return track_if_failed(decode_fn(ans_meta, ans_values), tracked_name)
        refused = _handle_unanswered(ans_meta, ans_values, call=call, allow_invalid_call=invalid_as is not None)
        if invalid_as is None or not isinstance(refused, InvalidCall):
            raise HorsiesDefect(
                f'ctx.{call.value}', f'the core refused the call with {type(refused).__name__}, which the call does not take'
            )
        # SAFETY: the call's `invalid_as` gives the outcome of the same call whose answer `Answer` is; the core refuses only the InvalidCall of that call.
        return cast('Answer', track_if_failed(invalid_as(refused), tracked_name))

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_run_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        deadline: Deadline | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunStepReq(
            task_name=task.name,
            plain_input=_encoded_or_defect(input_val, 'ctx.run_step', 'the step input'),
            queue_override=None,
            priority_override=priority,
            limit_key=_step_limit_key(task._run_limit, input_val, 'ctx.run_step'),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunStepReqEndHooksItemTask,
                wc.CtxRunStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=encode_step_deadline(deadline),
        )
        return wc.encode_ctx_run_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_start_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        deadline: Deadline | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxStartStepReq(
            task_name=task.name,
            plain_input=_encoded_or_defect(input_val, 'ctx.start_step', 'the step input'),
            queue_override=None,
            priority_override=priority,
            limit_key=_step_limit_key(task._run_limit, input_val, 'ctx.start_step'),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxStartStepReqEndHooksItemTask,
                wc.CtxStartStepReqEndHooksItemWorkflowVersion,
                wc.CtxStartStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxStartStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=encode_start_step_deadline(deadline),
        )
        return wc.encode_ctx_start_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_run_inline_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunInlineStepReq(
            task_name=task.name,
            plain_input=_encoded_or_defect(input_val, 'ctx.run_inline_step', 'the step input'),
            config=wc.CtxRunInlineStepReqConfig(
                retry=_inline_step_retry(task),
                attempt_timeout=task._timeout,
                stored_value_limit=CLUSTER_STORED_VALUE_LIMIT_BYTES,
            ),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunInlineStepReqEndHooksItemTask,
                wc.CtxRunInlineStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunInlineStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunInlineStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
        )
        return wc.encode_ctx_run_inline_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_run_database_step(
        self,
        task: DatabaseStepTask[Any, Any, Any],
        input_val: object,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunDatabaseStepReq(
            task_name=task.name,
            plain_input=_encoded_or_defect(input_val, 'ctx.run_database_step', 'the step input'),
            config=wc.CtxRunDatabaseStepReqConfig(
                retry=_database_step_retry(task),
                step_timeout=task._timeout,
                stored_value_limit=CLUSTER_STORED_VALUE_LIMIT_BYTES,
            ),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunDatabaseStepReqEndHooksItemTask,
                wc.CtxRunDatabaseStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunDatabaseStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunDatabaseStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
        )
        return wc.encode_ctx_run_database_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_run_child(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        deadline: timedelta | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        dl: wc.CtxRunChildReqDeadline = (
            wc.CtxRunChildReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxRunChildReqDeadlineAfterDue(duration=deadline)
        )
        req = wc.CtxRunChildReq(
            workflow_name=workflow.name,
            version=workflow.version,
            plain_input=_encoded_or_defect(input_val, 'ctx.run_child', 'the step input'),
            priority_override=None,
            when_parent_ends='CANCEL',
            limit_key=_step_limit_key(workflow._run_limit, input_val, 'ctx.run_child'),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunChildReqEndHooksItemTask,
                wc.CtxRunChildReqEndHooksItemWorkflowVersion,
                wc.CtxRunChildReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunChildReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=dl,
        )
        return wc.encode_ctx_run_child(req)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_start_child(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None,
        end_hooks: Sequence[EndHook],
    ) -> tuple[bytes, bytes]:
        dl: wc.CtxStartChildReqDeadline = (
            wc.CtxStartChildReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxStartChildReqDeadlineAfterDue(duration=deadline)
        )
        req = wc.CtxStartChildReq(
            workflow_name=workflow.name,
            version=workflow.version,
            plain_input=_encoded_or_defect(input_val, 'ctx.start_child', 'the step input'),
            priority_override=None,
            when_parent_ends=when_parent_ends.value,
            limit_key=_step_limit_key(workflow._run_limit, input_val, 'ctx.start_child'),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxStartChildReqEndHooksItemTask,
                wc.CtxStartChildReqEndHooksItemWorkflowVersion,
                wc.CtxStartChildReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxStartChildReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            deadline=dl,
        )
        return wc.encode_ctx_start_child(req)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_send(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        key: Once | None,
        deadline: Deadline | None,
        delay: timedelta | datetime | None,
        priority: int | None,
        retention: Retention | None,
        queue: Queue | None,
    ) -> tuple[bytes, bytes] | InvalidCall:
        refused_key = key_refusal(CallName.SEND, 'key', key)
        if refused_key is not None:
            return refused_key
        plain_input = _encoded_or_invalid(input_val, CallName.SEND, 'input')
        if isinstance(plain_input, InvalidCall):
            return plain_input
        from horsies._definitions import explicit_retention

        ret = retention if retention is not None else explicit_retention(task._retention)
        due: wc.CtxSendReqDue
        if delay is None:
            due = wc.CtxSendReqDueImmediate()
        elif isinstance(delay, timedelta):
            due = wc.CtxSendReqDueAfterDelay(delay=delay)
        else:
            due = wc.CtxSendReqDueAt(instant=delay)
        dl: wc.CtxSendReqDeadline | None = None
        if deadline is not None:
            scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
                'BEFORE_FIRST_ATTEMPT' if deadline_first_attempt_only(deadline, 'ctx.send') else 'BEFORE_EVERY_ATTEMPT'
            )
            dl = (
                wc.CtxSendReqDeadlineAfterDue(duration=deadline._start_by, scope=scope)
                if isinstance(deadline._start_by, timedelta)
                else wc.CtxSendReqDeadlineAt(instant=deadline._start_by, scope=scope)
            )
        once_wire: wc.CtxSendReqOnce | None = None
        if key is not None:
            keep: wc.CtxSendReqOnceKeep = (
                wc.CtxSendReqOnceKeepForever()
                if key._keep is None
                else wc.CtxSendReqOnceKeepAfterEnd(
                    micros=(key._keep.days * 86_400 + key._keep.seconds) * 1_000_000 + key._keep.microseconds
                )
            )
            once_wire = wc.CtxSendReqOnce(key=key._key, keep=keep)
        run_limit = encode_run_limit(
            task._run_limit,
            input_val,
            wc.CtxSendReqRunLimitWhole,
            wc.CtxSendReqRunLimitInputField,
            wc.CtxSendReqRunLimitCreatingRun,
            CallName.SEND,
            'input',
        )
        if isinstance(run_limit, InvalidCall):
            return run_limit
        req = wc.CtxSendReq(
            task_run_id=None,
            task_name=task.name,
            queue_override=queue.name if queue is not None else None,
            priority=priority if priority is not None else task._execution.queue._priority,
            max_attempts=1 if task._retry._kind == 'NONE' else task._retry._max_attempts,
            retention=encode_opt_ctx_retention(ret, wc.CtxSendReqRetentionDays, wc.CtxSendReqRetentionForever),
            plain_input=plain_input,
            due=due,
            deadline=dl,
            once=once_wire,
            run_limit=run_limit,
            trace=context_trace_of(wc.CtxSendReqTrace),
            sent_at=None,
        )
        return wc.encode_ctx_send(req)

    @overload
    def decode_send_answer[In, T, E](
        self,
        ans: wc.CtxSendAns,
        task: Task[In, T, E],
        *,
        retention: Retention | None = None,
        keyed: Literal[False],
    ) -> RecordedSendOutcome[TaskRunRef[In, T, E]]: ...

    @overload
    def decode_send_answer[In, T, E](
        self,
        ans: wc.CtxSendAns,
        task: Task[In, T, E],
        *,
        retention: Retention | None = None,
        keyed: Literal[True],
    ) -> RecordedKeyedSendOutcome[TaskRunRef[In, T, E]]: ...

    def decode_send_answer[In, T, E](
        self,
        ans: wc.CtxSendAns,
        task: Task[In, T, E],
        *,
        retention: Retention | None = None,
        keyed: bool,
    ) -> RecordedSendOutcome[TaskRunRef[In, T, E]] | RecordedKeyedSendOutcome[TaskRunRef[In, T, E]]:
        """`Sent`, `KeyConflict` or `NotSent` of `ctx.send` and `ctx.send_keyed`."""

        def ref_of(uid: uuid.UUID) -> TaskRunRef[In, T, E]:
            return TaskRunRef(TaskRunId._from_uuid(uid), task.name, task, retention=retention)

        match ans:
            case wc.CtxSendAnsSent(task_run_id=uid):
                return Sent(ref_of(uid), False)
            case wc.CtxSendAnsKeyReplayed(task_run_id=uid):
                return Sent(ref_of(uid), True)
            case wc.CtxSendAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxSendAnsRefusedRefusalKeyConflict(existing_run_id=eid):
                        if not keyed:
                            raise HorsiesDefect('ctx.send', 'core fact broken: an unkeyed send answered a key conflict')
                        return KeyConflict(ref_of(eid))
                    case wc.CtxSendAnsRefusedRefusalRunLimitFull(max_open=max_open):
                        return NotSent(_run_limit_full(task._run_limit, max_open, _subject(CallName.SEND)))
                    case wc.CtxSendAnsRefusedRefusalInputRefused(cause=c):
                        invalid = _make_invalid(CallName.SEND, InvalidCallCode.INPUT_REFUSED.value, 'input', c)
                        if keyed:
                            # SAFETY: the core's input-refused answer of a keyed send carries a code of `RecordedSendKeyedInvalid`.
                            return NotSent(cast('InvalidCall[RecordedSendKeyedInvalid]', invalid))
                        # SAFETY: the core's input-refused answer of an unkeyed send carries a code of `RecordedSendInvalid`.
                        return NotSent(cast('InvalidCall[RecordedSendInvalid]', invalid))
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_start(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        key: Once | None,
        deadline: timedelta | None,
        delay: timedelta | datetime | None,
        priority: int | None,
        retention: Retention | None,
    ) -> tuple[bytes, bytes] | InvalidCall:
        refused_key = key_refusal(CallName.START, 'key', key)
        if refused_key is not None:
            return refused_key
        plain_input = _encoded_or_invalid(input_val, CallName.START, 'input')
        if isinstance(plain_input, InvalidCall):
            return plain_input
        from horsies._definitions import explicit_retention

        ret = retention if retention is not None else explicit_retention(workflow._retention)
        due: wc.CtxStartReqDue
        if delay is None:
            due = wc.CtxStartReqDueImmediate()
        elif isinstance(delay, timedelta):
            due = wc.CtxStartReqDueAfterDelay(delay=delay)
        else:
            due = wc.CtxStartReqDueAt(instant=delay)
        dl: wc.CtxStartReqDeadline = (
            wc.CtxStartReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxStartReqDeadlineAfterDue(duration=deadline)
        )
        once_wire: wc.CtxStartReqOnce | None = None
        if key is not None:
            keep: wc.CtxStartReqOnceKeep = (
                wc.CtxStartReqOnceKeepForever()
                if key._keep is None
                else wc.CtxStartReqOnceKeepAfterEnd(
                    micros=(key._keep.days * 86_400 + key._keep.seconds) * 1_000_000 + key._keep.microseconds
                )
            )
            once_wire = wc.CtxStartReqOnce(key=key._key, keep=keep)
        run_limit = encode_run_limit(
            workflow._run_limit,
            input_val,
            wc.CtxStartReqRunLimitWhole,
            wc.CtxStartReqRunLimitInputField,
            wc.CtxStartReqRunLimitCreatingRun,
            CallName.START,
            'input',
        )
        if isinstance(run_limit, InvalidCall):
            return run_limit
        req = wc.CtxStartReq(
            workflow_run_id=None,
            workflow_name=workflow.name,
            version=workflow.version,
            priority_override=priority,
            retention=encode_opt_ctx_retention(ret, wc.CtxStartReqRetentionDays, wc.CtxStartReqRetentionForever),
            plain_input=plain_input,
            due=due,
            deadline=dl,
            once=once_wire,
            run_limit=run_limit,
            trace=context_trace_of(wc.CtxStartReqTrace),
            started_at=None,
        )
        return wc.encode_ctx_start(req)

    def decode_start_answer(
        self, ans: wc.CtxStartAns, workflow: WorkflowDefinition, *, retention: Retention | None = None
    ) -> Started | KeyConflict[AnyWorkflowRunRef] | NotStarted:
        """`Started`, `KeyConflict` or `NotStarted` of `ctx.start` and `ctx.start_keyed`."""

        def ref_of(uid: uuid.UUID) -> AnyWorkflowRunRef:
            ref = workflow.ref(WorkflowRunId._from_uuid(uid))
            if retention is not None:
                ref._retention = retention
            return ref

        match ans:
            case wc.CtxStartAnsStarted(workflow_run_id=uid):
                return Started(ref_of(uid), False)
            case wc.CtxStartAnsKeyReplayed(workflow_run_id=uid):
                return Started(ref_of(uid), True)
            case wc.CtxStartAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxStartAnsRefusedRefusalKeyConflict(existing_run_id=eid):
                        return KeyConflict(ref_of(eid))
                    case wc.CtxStartAnsRefusedRefusalRunLimitFull(max_open=max_open):
                        return NotStarted(
                            _run_limit_full(workflow._run_limit, max_open, _subject(CallName.START))
                        )
                    case wc.CtxStartAnsRefusedRefusalInputRefused(cause=c):
                        return NotStarted(_make_invalid(CallName.START, InvalidCallCode.INPUT_REFUSED.value, 'input', c))
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    def prepare_signal(
        self,
        run: AnyWorkflowRunRef,
        payload: Signal[Any],
        match_key: str | None,
        dedup_key: str | None,
    ) -> _SignalRequestParts | InvalidCall:
        """Validate a `ctx.signal` call and build its members; the caller mints the request id with `ctx.new_id`
        only when the inputs pass, so a refused call records no step."""
        refused_match_key = text_refusal(CallName.SIGNAL, 'match_key', match_key)
        if refused_match_key is not None:
            return refused_match_key
        refused_dedup_key = text_refusal(CallName.SIGNAL, 'dedup_key', dedup_key)
        if refused_dedup_key is not None:
            return refused_dedup_key
        raw_payload = _encoded_or_invalid(payload, CallName.SIGNAL, 'payload', InvalidCallCode.PAYLOAD_REFUSED)
        if isinstance(raw_payload, InvalidCall):
            return raw_payload
        sig_name = _declared_signal_name(type(payload), 'ctx.signal')
        mk: wc.CtxSignalReqMatchKey = (
            wc.CtxSignalReqMatchKeyNoKey() if match_key is None else wc.CtxSignalReqMatchKeyKey(key=match_key)
        )
        dk: wc.CtxSignalReqDedup = (
            wc.CtxSignalReqDedupByRequestId() if dedup_key is None else wc.CtxSignalReqDedupByKey(key=dedup_key)
        )
        return _SignalRequestParts(
            target=wc.CtxSignalReqTarget(
                workflow_run_id=run.id._uuid,
                retention=encode_ctx_location_retention(
                    retention_of_ref(run),
                    wc.CtxSignalReqTargetRetentionDays,
                    wc.CtxSignalReqTargetRetentionForever,
                    wc.CtxSignalReqTargetRetentionNotKnown,
                ),
            ),
            expected_workflow_name=run._workflow_name or None,
            signal_name=str(sig_name),
            payload=raw_payload,
            match_key=mk,
            dedup=dk,
        )

    def encode_signal(
        self,
        run: AnyWorkflowRunRef,
        payload: Signal[Any],
        match_key: str | None,
        dedup_key: str | None,
        request_id: uuid.UUID,
    ) -> tuple[bytes, bytes] | InvalidCall:
        """Encode a `ctx.signal` call with its client UUIDv7 request id."""
        parts = self.prepare_signal(run, payload, match_key, dedup_key)
        if isinstance(parts, InvalidCall):
            return parts
        return parts.encode(request_id)

    def decode_signal_answer(
        self,
        ans: wc.CtxSignalAns,
        run: AnyWorkflowRunRef,
        payload: Signal[Any],
    ) -> Signaled | NotSignaled:
        """`Signaled` or `NotSignaled` of `ctx.signal`."""
        reply_tp = extract_signal_reply_type(type(payload))
        match ans:
            case wc.CtxSignalAnsAccepted(answer=inner, sent=sent_meta):
                if isinstance(inner, wc.CtxSignalAnsAcceptedAnswerAccepted | wc.CtxSignalAnsAcceptedAnswerAlreadyApplied):
                    delivery = SignalDelivery(inner.delivery)
                    buffered: int | None = inner.buffered
                else:
                    delivery = SignalDelivery.DUPLICATE
                    buffered = None
                return Signaled(
                    _signal_sent_of(run.id, delivery, buffered, inner.signal_seq, reply_tp, sent_meta)
                )
            case wc.CtxSignalAnsRefused(refusal=ref):
                return NotSignaled(_decode_ctx_signal_refusal(ref, CallName.SIGNAL))
            case _:
                assert_never(ans)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def encode_signal_or_start(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        payload: Signal[Any],
        key: Once,
        match_key: str | None,
        dedup_key: str | None,
    ) -> tuple[bytes, bytes] | InvalidCall:
        refused_key = key_refusal(CallName.SIGNAL_OR_START, 'key', key)
        if refused_key is not None:
            return refused_key
        refused_match_key = text_refusal(CallName.SIGNAL_OR_START, 'match_key', match_key)
        if refused_match_key is not None:
            return refused_match_key
        refused_dedup_key = text_refusal(CallName.SIGNAL_OR_START, 'dedup_key', dedup_key)
        if refused_dedup_key is not None:
            return refused_dedup_key
        plain_input = _encoded_or_invalid(input_val, CallName.SIGNAL_OR_START, 'input')
        if isinstance(plain_input, InvalidCall):
            return plain_input
        raw_payload = _encoded_or_invalid(payload, CallName.SIGNAL_OR_START, 'payload', InvalidCallCode.PAYLOAD_REFUSED)
        if isinstance(raw_payload, InvalidCall):
            return raw_payload
        sig_name = _declared_signal_name(type(payload), 'ctx.signal_or_start')
        keep: wc.CtxSignalOrStartReqStartOnceKeep = (
            wc.CtxSignalOrStartReqStartOnceKeepForever()
            if key._keep is None
            else wc.CtxSignalOrStartReqStartOnceKeepAfterEnd(
                micros=(key._keep.days * 86_400 + key._keep.seconds) * 1_000_000 + key._keep.microseconds
            )
        )
        run_limit = encode_run_limit(
            workflow._run_limit,
            input_val,
            wc.CtxSignalOrStartReqStartRunLimitWhole,
            wc.CtxSignalOrStartReqStartRunLimitInputField,
            wc.CtxSignalOrStartReqStartRunLimitCreatingRun,
            CallName.SIGNAL_OR_START,
            'input',
        )
        if isinstance(run_limit, InvalidCall):
            return run_limit
        mk: wc.CtxSignalOrStartReqMatchKey = (
            wc.CtxSignalOrStartReqMatchKeyNoKey()
            if match_key is None
            else wc.CtxSignalOrStartReqMatchKeyKey(key=match_key)
        )
        dk: wc.CtxSignalOrStartReqDedup = (
            wc.CtxSignalOrStartReqDedupByRequestId()
            if dedup_key is None
            else wc.CtxSignalOrStartReqDedupByKey(key=dedup_key)
        )
        from horsies._definitions import explicit_retention

        req = wc.CtxSignalOrStartReq(
            start=wc.CtxSignalOrStartReqStart(
                workflow_run_id=None,
                workflow_name=workflow.name,
                version=workflow.version,
                priority_override=None,
                retention=encode_opt_ctx_retention(
                    explicit_retention(workflow._retention),
                    wc.CtxSignalOrStartReqStartRetentionDays,
                    wc.CtxSignalOrStartReqStartRetentionForever,
                ),
                plain_input=plain_input,
                due=wc.CtxSignalOrStartReqStartDueImmediate(),
                deadline=wc.CtxSignalOrStartReqStartDeadlineOfVersion(),
                once=wc.CtxSignalOrStartReqStartOnce(key=key._key, keep=keep),
                run_limit=run_limit,
                trace=context_trace_of(wc.CtxSignalOrStartReqStartTrace),
                started_at=None,
            ),
            signal_name=str(sig_name),
            payload=raw_payload,
            match_key=mk,
            dedup=dk,
        )
        return wc.encode_ctx_signal_or_start(req)

    def decode_signal_or_start_answer(
        self,
        ans: wc.CtxSignalOrStartAns,
        workflow: WorkflowDefinition,
        payload: Signal[Any],
    ) -> StartedWithSignal | SignaledOpenRun | KeyConflict[AnyWorkflowRunRef] | NotSignaledOrStarted:
        """`StartedWithSignal`, `SignaledOpenRun`, `KeyConflict` or `NotSignaledOrStarted` of `ctx.signal_or_start`."""
        reply_tp = extract_signal_reply_type(type(payload))
        match ans:
            case wc.CtxSignalOrStartAnsStartedWithSignal(
                workflow_run_id=uid, signal_seq=seq, delivery=deliv, buffered=buf, sent=sent_meta
            ):
                wf_id = WorkflowRunId._from_uuid(uid)
                sent = _signal_sent_of(wf_id, SignalDelivery(deliv), buf, seq, reply_tp, sent_meta)
                return StartedWithSignal(workflow.ref(wf_id), sent)
            case wc.CtxSignalOrStartAnsSignaledOpenRun(workflow_run_id=uid, answer=inner, sent=sent_meta):
                wf_id = WorkflowRunId._from_uuid(uid)
                if isinstance(
                    inner,
                    wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAccepted
                    | wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAlreadyApplied,
                ):
                    deliv_enum = SignalDelivery(inner.delivery)
                    buf_val: int | None = inner.buffered
                else:
                    deliv_enum = SignalDelivery.DUPLICATE
                    buf_val = None
                sent = _signal_sent_of(wf_id, deliv_enum, buf_val, inner.signal_seq, reply_tp, sent_meta)
                return SignaledOpenRun(workflow.ref(wf_id), sent)
            case wc.CtxSignalOrStartAnsRefused(refusal=ref):
                return _decode_ctx_sos_refusal(ref, workflow)
            case _:
                assert_never(ans)

    def decode_read_state_answer(
        self, ans: wc.CtxReadOtherRunAns, run: TaskRunRef[object, object, object] | AnyWorkflowRunRef
    ) -> Found[object] | NotRead:
        match ans:
            case wc.CtxReadOtherRunAnsWorkflowState(state=st):
                return Found(decode_wf_state_record(st, CallName.STATE))
            case wc.CtxReadOtherRunAnsTaskState(state=st):
                return Found(decode_task_state_record(st, CallName.STATE))
            case wc.CtxReadOtherRunAnsRefused(refusal=r):
                return NotRead(_decode_read_refusal(r, _name_kind_of_run(run), CallName.STATE))
            case _:
                raise HorsiesDefect('ctx.state', f'unexpected state read answer {type(ans).__name__}')

    def decode_read_published_answer[V](
        self,
        ans: wc.CtxReadOtherRunAns,
        published: PublishedValue[V],
        run: TaskRunRef[object, object, object] | AnyWorkflowRunRef,
    ) -> RecordedPublishedOutcome[V]:
        from horsies._app import CodecRole

        match ans:
            case wc.CtxReadOtherRunAnsWorkflowPublished(stored_value=raw, codec_root=root_uid):
                root: CodecRoot = WorkflowRunId._from_uuid(root_uid)
            case wc.CtxReadOtherRunAnsTaskPublished(stored_value=raw):
                root = TaskRunId._from_uuid(run.id._uuid)
            case wc.CtxReadOtherRunAnsNotPublished():
                return NotPublishedYet()
            case wc.CtxReadOtherRunAnsRefused(refusal=r):
                # SAFETY: a read of another run refused with one of the `_ReadTarget` reasons of the recorded published outcome.
                return cast(
                    'RecordedPublishedOutcome[V]',
                    NotRead(_decode_read_refusal(r, _name_kind_of_run(run), CallName.PUBLISHED)),
                )
            case _:
                raise HorsiesDefect('ctx.published', f'unexpected published read answer {type(ans).__name__}')
        plain = _unwrap_stored_bytes(
            raw, role=CodecRole.PUBLISHED_VALUE, root=root, value_codec=self._value_codec, call=CallName.PUBLISHED
        )
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        stored = decode_bytes(plain, published._value_type)
        if isinstance(stored, Err):
            # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `ReadPublishedDeploy`.
            return cast('RecordedPublishedOutcome[V]', value_unreadable(CallName.PUBLISHED, stored.error))
        # SAFETY: the stored value decoded with the declared value type of `published`.
        return Published(cast('V', stored.value))

    def decode_wait_first_answer(self, ans: wc.CtxWaitFirstAns, members: Sequence[WaitMember[Any]]) -> object:
        """`First(answer)` to `Eighth(answer)` for the member that came first, or `TimeReached`."""
        from horsies._context import (
            EndRequested,
            SignalReceived,
            TimeReached,
            numbered_answer,
        )

        match ans:
            case wc.CtxWaitFirstAnsTimeReached(reached_at=at):
                return TimeReached(reached_at=at)
            case wc.CtxWaitFirstAnsStepEnded(member=idx, outcome=out):
                pending = _pending_member(members[idx])
                answer = _decode_wait_step_outcome(out, ok_type=pending._ok_type, error_map=pending._error_map)
            case wc.CtxWaitFirstAnsSignalReceived(member=idx, signal=sig):
                arr = _signal_arrival_member(members[idx])
                answer = SignalReceived(
                    payload=_decoded_or_unreadable(
                        decode_bytes(sig.payload, arr._signal_cls),
                        'WAIT_ANSWER',
                        arr._signal_cls,
                        'the stored payload of a signal does not decode into its declared type',
                    ),
                    match_key=sig.match_key,
                    sent_at=sig.sent_at,
                    signal_seq=sig.signal_seq,
                    raw_payload=sig.payload,
                    dedup_digest=sig.dedup_digest,
                )
            case wc.CtxWaitFirstAnsEndRequested(member=idx, requested=req):
                answer = EndRequested._create(
                    requested_at=req.requested_at,
                    window_ends_at=req.window_ends_at,
                    reason=req.reason,
                    command_id=req.command_id,
                )
            case wc.CtxWaitFirstAnsChanged(member=idx, answer=ch_ans):
                answer = _decode_change_answer(ch_ans, members[idx], value_codec=self._value_codec)
            case _:
                assert_never(ans)
        return numbered_answer(idx, answer)

    def decode_wait_all_answer(
        self,
        ans: wc.CtxWaitAllAns,
        members: Sequence[WaitMember[Any]],
        early: Sequence[SignalArrival[Any]],
    ) -> object:
        from horsies._context import EndRequested, SignalReceived, TimeReached

        match ans:
            case wc.CtxWaitAllAnsTimeReached(reached_at=at):
                return TimeReached(reached_at=at)
            case wc.CtxWaitAllAnsEarlySignal(member=idx, signal=sig):
                arr = early[idx]
                return SignalReceived(
                    payload=_decoded_or_unreadable(
                        decode_bytes(sig.payload, arr._signal_cls),
                        'WAIT_ANSWER',
                        arr._signal_cls,
                        'the stored payload of a signal does not decode into its declared type',
                    ),
                    match_key=sig.match_key,
                    sent_at=sig.sent_at,
                    signal_seq=sig.signal_seq,
                    raw_payload=sig.payload,
                    dedup_digest=sig.dedup_digest,
                )
            case wc.CtxWaitAllAnsEarlyEndRequest(requested=req):
                return EndRequested._create(
                    requested_at=req.requested_at,
                    window_ends_at=req.window_ends_at,
                    reason=req.reason,
                    command_id=req.command_id,
                )
            case wc.CtxWaitAllAnsAllEnded(members=items):
                results: list[object] = []
                for m, item in zip(members, items, strict=True):
                    if isinstance(item, wc.CtxWaitAllAnsAllEndedMembersItemStep):
                        pending = _pending_member(m)
                        results.append(
                            _decode_wait_step_outcome(
                                item.outcome, ok_type=pending._ok_type, error_map=pending._error_map
                            )
                        )
                    else:
                        results.append(_decode_change_answer(item.answer, m, value_codec=self._value_codec))
                return tuple(results)
            case _:
                assert_never(ans)

    @overload
    def decode_command_wf_answer(
        self,
        ans: wc.CtxCommandWorkflowRunAns,
        call: Literal[CallName.UNBLOCK_WORKFLOW_RUN],
        *,
        target_run: WorkflowRunId | None = None,
    ) -> RecordedUnblockOutcome: ...

    @overload
    def decode_command_wf_answer(
        self,
        ans: wc.CtxCommandWorkflowRunAns,
        call: Literal[CallName.MOVE_WORKFLOW_TO_VERSION],
        *,
        target_run: WorkflowRunId | None = None,
    ) -> RecordedMoveToVersionOutcome: ...

    @overload
    def decode_command_wf_answer(
        self,
        ans: wc.CtxCommandWorkflowRunAns,
        call: Literal[
            CallName.PAUSE_WORKFLOW_RUN,
            CallName.RESUME_WORKFLOW_RUN,
            CallName.FAIL_WORKFLOW_RUN,
            CallName.CANCEL_RUN,
        ],
        *,
        target_run: WorkflowRunId | None = None,
    ) -> RecordedWorkflowCommandOutcome: ...

    @overload
    def decode_command_wf_answer(
        self, ans: wc.CtxCommandWorkflowRunAns, call: CallName, *, target_run: WorkflowRunId | None = None
    ) -> RecordedWorkflowCommandOutcome | RecordedUnblockOutcome | RecordedMoveToVersionOutcome: ...

    def decode_command_wf_answer(
        self, ans: wc.CtxCommandWorkflowRunAns, call: CallName, *, target_run: WorkflowRunId | None = None
    ) -> RecordedWorkflowCommandOutcome | RecordedUnblockOutcome | RecordedMoveToVersionOutcome:
        """`Applied`, `AlreadyInTargetState`, `VersionMoveRecorded` or `NotApplied` of a workflow command."""
        subj = _subject(call)
        match ans:
            case wc.CtxCommandWorkflowRunAnsAnswered(answer=inner):
                if isinstance(inner, (wc.CtxCommandWorkflowRunAnsAnsweredAnswerApplied, wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyApplied)):
                    return Applied(applied_at=inner.applied_at)
                if isinstance(inner, wc.CtxCommandWorkflowRunAnsAnsweredAnswerVersionMoveRecorded):
                    return VersionMoveRecorded(version=inner.version)
                return AlreadyInTargetState()
            case wc.CtxCommandWorkflowRunAnsAbsent(reason=r):
                # SAFETY: an absent workflow command target is one of the `_CommandTarget` reasons of the recorded command outcome.
                return cast(
                    'RecordedWorkflowCommandOutcome | RecordedUnblockOutcome | RecordedMoveToVersionOutcome',
                    NotApplied(_decode_absent_reason(r, call)),
                )
            case wc.CtxCommandWorkflowRunAnsRefused(refusal=ref):
                # SAFETY: the core refusal profile of the workflow command names only its recorded command reasons.
                return cast(
                    'RecordedWorkflowCommandOutcome | RecordedUnblockOutcome | RecordedMoveToVersionOutcome',
                    NotApplied(_decode_ctx_cmd_wf_refusal(ref, subj, target_run)),
                )
            case _:
                assert_never(ans)

    def decode_cancel_task_answer(self, ans: wc.CtxCancelTaskRunAns) -> Applied | AlreadyInTargetState | NotApplied:
        """`Applied`, `AlreadyInTargetState` or `NotApplied` of `ctx.cancel` of a task run."""
        subj = _subject(CallName.CANCEL_RUN)
        match ans:
            case wc.CtxCancelTaskRunAnsApplied(applied_at=at):
                return Applied(applied_at=at)
            case wc.CtxCancelTaskRunAnsAlreadyCancelling():
                return AlreadyInTargetState()
            case wc.CtxCancelTaskRunAnsAlreadyEnded(outcome=out, ended_at=at):
                return NotApplied(
                    RunAlreadyEnded(end=run_end_kind_of(out, f'ctx.{CallName.CANCEL_RUN.value}'), ended_at=at, subject=subj, detail='task run already ended')
                )
            case wc.CtxCancelTaskRunAnsRefusedTaskRunning():
                return NotApplied(CancelRefusedTaskRunning(subject=subj, detail='task is running'))
            case wc.CtxCancelTaskRunAnsTaskRunIsStepOfWorkflowRun(workflow_run_id=wid):
                return NotApplied(
                    TaskRunIsStepOfWorkflowRun(
                        workflow_run=WorkflowRunId._from_uuid(wid), subject=subj, detail='task is step of workflow'
                    )
                )
            case wc.CtxCancelTaskRunAnsAbsent():
                return NotApplied(RunNotFound(subject=subj, detail='task run not found'))
            case _:
                assert_never(ans)

    def decode_request_end_answer(self, ans: wc.CtxRequestEndAns) -> RecordedRequestEndOutcome:
        """`EndRequestRecorded`, `EarlierEndRequestKept` or `NotApplied` of `ctx.request_end`."""
        subj = _subject(CallName.REQUEST_WORKFLOW_END)
        match ans:
            case wc.CtxRequestEndAnsAnswered(answer=inner):
                if isinstance(inner, wc.CtxRequestEndAnsAnsweredAnswerRecorded):
                    return EndRequestRecorded(window_ends_at=inner.window_ends_at)
                return EarlierEndRequestKept(window_ends_at=inner.window_ends_at)
            case wc.CtxRequestEndAnsAbsent(reason=r):
                # SAFETY: an absent end-request target is one of the `_CommandTarget` reasons of the recorded request-end outcome.
                return cast(
                    'RecordedRequestEndOutcome',
                    NotApplied(_decode_absent_reason(r, CallName.REQUEST_WORKFLOW_END)),
                )
            case wc.CtxRequestEndAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxRequestEndAnsRefusedRefusalGraphRunRefusesEndRequest():
                        raise HorsiesDefect(
                            'ctx.request_end',
                            'a graph run refused an end request: the typed ref of a graph has no `request_end`',
                        )
                    case wc.CtxRequestEndAnsRefusedRefusalNotAllowedInState(state=st):
                        return NotApplied(
                            CommandNotAllowedInState(
                                state=_workflow_state_enum(st), subject=subj, detail=f'not allowed in {st}'
                            )
                        )
                    case wc.CtxRequestEndAnsRefusedRefusalRunAlreadyEnded(state=st, ended_at=at):
                        return NotApplied(
                            RunAlreadyEnded(
                                end=_end_kind_from_wf_state(st, f'ctx.{CallName.REQUEST_WORKFLOW_END.value}'), ended_at=at, subject=subj, detail='already ended'
                            )
                        )
                    case wc.CtxRequestEndAnsRefusedRefusalCommandOnOwnRun():
                        return NotApplied(CommandOnOwnRun(subject=subj, detail='command on own run'))
                    case wc.CtxRequestEndAnsRefusedRefusalRequestRecordLostToRetention():
                        return NotApplied(RunDroppedByRetention(subject=subj, detail='request record lost to retention'))
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    def segment_steps_left(self) -> int:
        answered, ans_meta, ans_values = self._core.segment_steps_left()
        if not answered:
            _handle_unanswered(ans_meta, ans_values, call=CallName.START)
        return wc.decode_ctx_segment_steps_left_answer(ans_meta, ans_values)

    # SAFETY: `input_val` is the caller's input of any type; `_encoded_or_defect` or `_encoded_or_invalid` refuses a value that cannot cross the wire before the request is built.
    def new_segment(
        self, workflow: DurableFunction[Any, Any, Any], input_val: object
    ) -> Ok[NewSegment] | Err[NewSegmentWithOpenSteps]:
        from horsies._context import NewSegment

        if workflow.name != self._wf_name:
            raise HorsiesDefect(
                'ctx.new_segment',
                f'new_segment names the workflow `{workflow.name}`; a segment continues the workflow `{self._wf_name}` only',
            )
        carry = _encoded_or_defect(input_val, 'ctx.new_segment', 'the carried input')
        meta, values = wc.encode_ctx_new_segment(
            wc.CtxNewSegmentReq(carry=carry, target_workflow=workflow.name, target_version=workflow.version)
        )
        answered, ans_meta, ans_values = self._core.new_segment(meta, values)
        if not answered:
            res = _handle_unanswered(ans_meta, ans_values, call=CallName.START, allow_new_segment_refusal=True)
            if isinstance(res, NewSegmentWithOpenSteps):
                return Err(res)
            raise HorsiesDefect('ctx.new_segment', 'the core refused new_segment with a reason that is not a catalog entry')
        ans = wc.decode_ctx_new_segment_answer(ans_meta, ans_values)
        if isinstance(ans, wc.CtxNewSegmentAnsNewSegment):
            tv = ans.target_version if ans.target_version is not None else workflow.version
            return Ok(NewSegment(_carry=ans.carry, _target_version=tv))
        return Ok(NewSegment(_carry=carry, _target_version=workflow.version))

class _SentReceiverMeta(Protocol):
    """The receiver record of the `sent` metadata that each signal answer of the core carries."""

    @property
    def retention(self) -> object: ...


class _SentMeta(Protocol):
    """The `sent` metadata that each signal answer of the core carries."""

    @property
    def receiver(self) -> _SentReceiverMeta: ...

    @property
    def dedup_digest(self) -> uuid.UUID: ...


# SAFETY: `reply_tp` is the typing form of the reply type of a signal (any form); `is_never_type` is the only check that reads it, and `SignalAwaitingReply` stores it unread.
def _signal_sent_of(
    run: WorkflowRunId,
    delivery: SignalDelivery,
    buffered: int | None,
    signal_seq: int,
    reply_tp: object,
    sent_meta: _SentMeta,
) -> SignalSent | SignalAwaitingReply[Any]:
    """The `SignalSent` of a signal, or its `SignalAwaitingReply` when the signal declares a reply type."""
    retention = decode_ctx_retention(sent_meta.receiver.retention)
    dedup = sent_meta.dedup_digest
    if is_never_type(reply_tp):
        return SignalSent(run, delivery, buffered, signal_seq, 1, dedup, retention=retention)
    return SignalAwaitingReply[Any](run, delivery, buffered, signal_seq, reply_tp, 1, dedup, retention=retention)


def _name_kind_of_run(run: TaskRunRef[object, object, object] | AnyWorkflowRunRef) -> NameKind:
    """The kind of the definition that the ref of `run` names."""
    return NameKind.TASK if isinstance(run, TaskRunRef) else NameKind.WORKFLOW


def _decode_read_refusal(ref: wc.CtxReadOtherRunAnsRefusedRefusal, kind: NameKind, call: CallName) -> RunOfAnotherDefinition | RunNotFound | RunNotFoundMayStillCommit | RunDroppedByRetention:
    """The reason of a read of another run that the core refused in a durable body."""
    subj = _subject(call)
    match ref:
        case wc.CtxReadOtherRunAnsRefusedRefusalRunOfAnotherDefinition(found=found):
            return RunOfAnotherDefinition(found=NamedTarget(kind=kind, name=found), subject=subj, detail='another definition')
        case wc.CtxReadOtherRunAnsRefusedRefusalRunNotFound():
            return RunNotFound(subject=subj, detail='RUN_NOT_FOUND')
        case wc.CtxReadOtherRunAnsRefusedRefusalRunNotFoundMayStillCommit():
            return RunNotFoundMayStillCommit(subject=subj, detail='RUN_NOT_FOUND_MAY_STILL_COMMIT')
        case wc.CtxReadOtherRunAnsRefusedRefusalRunDroppedByRetention():
            return RunDroppedByRetention(subject=subj, detail='RUN_DROPPED_BY_RETENTION')
        case _:
            assert_never(ref)


def _decode_ctx_signal_refusal(ref: wc.CtxSignalAnsRefusedRefusal, call: CallName) -> RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | SignalRefusedWorkflowRunEnding | RunAlreadyEnded | RunOfAnotherDefinition | InvalidCall | SignalBufferFull | SignalDedupKeyConflict:
    """The reason of a signal that the core refused in a durable body."""
    subj = _subject(call)
    if isinstance(ref, wc.CtxSignalAnsRefusedRefusalAbsent):
        return _decode_absent_reason(ref.reason, call)
    sig = ref.refusal
    match sig:
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalRunEnding():
            return SignalRefusedWorkflowRunEnding(subject=subj, detail='workflow run ending')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalRunEnded(end=end, ended_at=ended_at):
            return RunAlreadyEnded(end=run_end_kind_of(end, f'ctx.{call.value}'), ended_at=ended_at, subject=subj, detail='workflow run ended')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalRunOfAnotherDefinition(found=found):
            return RunOfAnotherDefinition(found=NamedTarget(kind=NameKind.WORKFLOW, name=found), subject=subj, detail='another definition')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalNotDeclared():
            return _make_invalid(call, InvalidCallCode.INPUT_REFUSED.value, 'payload', 'signal not declared')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalBufferFull(buffer_limit=bl):
            return SignalBufferFull(buffer_limit=bl, subject=subj, detail='signal buffer full')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalDedupKeyConflict(first_sent_at=at):
            return SignalDedupKeyConflict(first_sent_at=at, subject=subj, detail='signal dedup key conflict')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalPayloadOverLimit():
            return _make_invalid(call, InvalidCallCode.VALUE_TOO_LARGE.value, 'payload', 'signal payload over limit')
        case _:
            assert_never(sig)


def _decode_ctx_sos_refusal(ref: wc.CtxSignalOrStartAnsRefusedRefusal, workflow: WorkflowDefinition) -> NotSignaledOrStarted | KeyConflict[AnyWorkflowRunRef]:
    """`KeyConflict` or `NotSignaledOrStarted` of a `ctx.signal_or_start` that the core refused."""
    subj = _subject(CallName.SIGNAL_OR_START)
    match ref:
        case wc.CtxSignalOrStartAnsRefusedRefusalKeyRunEnding(workflow_run_id=wid):
            return NotSignaledOrStarted(KeyRunEnding(run=WorkflowRunId._from_uuid(wid), subject=subj, detail='key run ending'))
        case wc.CtxSignalOrStartAnsRefusedRefusalKeyRunEndedInsideWindow(workflow_run_id=wid, window_ends_at=at):
            ended = WorkflowRunId._from_uuid(wid)
            if at is None:
                return NotSignaledOrStarted(
                    KeyRunEndedKeyKeptForever(ended_run=ended, subject=subj, detail='key kept forever')
                )
            return NotSignaledOrStarted(
                KeyRunEndedInsideWindow(ended_run=ended, window_ends_at=at, subject=subj, detail='key ended inside window')
            )
        case wc.CtxSignalOrStartAnsRefusedRefusalSignal(refusal=sig):
            if isinstance(sig, wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalBufferFull):
                return NotSignaledOrStarted(
                    SignalBufferFull(buffer_limit=sig.buffer_limit, subject=subj, detail='buffer full')
                )
            if isinstance(sig, wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalDedupKeyConflict):
                return NotSignaledOrStarted(
                    SignalDedupKeyConflict(first_sent_at=sig.first_sent_at, subject=subj, detail='dedup conflict')
                )
            if isinstance(sig, wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalNotDeclared):
                return NotSignaledOrStarted(
                    _make_invalid(CallName.SIGNAL_OR_START, InvalidCallCode.INPUT_REFUSED.value, 'payload', 'signal not declared')
                )
            return NotSignaledOrStarted(
                _make_invalid(CallName.SIGNAL_OR_START, InvalidCallCode.VALUE_TOO_LARGE.value, 'payload', 'signal refused')
            )
        case wc.CtxSignalOrStartAnsRefusedRefusalStart(refusal=st):
            if isinstance(st, wc.CtxSignalOrStartAnsRefusedRefusalStartRefusalKeyConflict):
                return KeyConflict(workflow.ref(WorkflowRunId._from_uuid(st.existing_run_id)))
            if isinstance(st, wc.CtxSignalOrStartAnsRefusedRefusalStartRefusalRunLimitFull):
                return NotSignaledOrStarted(_run_limit_full(workflow._run_limit, st.max_open, subj))
            return NotSignaledOrStarted(
                _make_invalid(CallName.SIGNAL_OR_START, InvalidCallCode.INPUT_REFUSED.value, 'input', st.cause)
            )
        case _:
            assert_never(ref)


def _decode_ctx_cmd_wf_refusal(
    ref: wc.CtxCommandWorkflowRunAnsRefusedRefusal,
    subj: ReasonSubject,
    target_run: WorkflowRunId | None = None,
) -> CommandNotAllowedInState | RunAlreadyEnded | NotQuarantined | QuarantineNotCurrent | CommandOnOwnRun | RunDroppedByRetention | InvalidCall | VersionMoveChangesRunLimit | VersionMoveDropsBufferedSignal:
    """The reason of a workflow command that the core refused in a durable body."""
    match ref:
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalNotAllowedInState(state=st):
            return CommandNotAllowedInState(state=_workflow_state_enum(st), subject=subj, detail=f'not allowed in {st}')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalRunAlreadyEnded(state=st, ended_at=at):
            return RunAlreadyEnded(end=_end_kind_from_wf_state(st, f'ctx.{subj.call.value}'), ended_at=at, subject=subj, detail='already ended')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalNotQuarantined():
            return NotQuarantined(subject=subj, detail='not quarantined')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalQuarantineNotCurrent(current=cur):
            return QuarantineNotCurrent(
                current=QuarantineId._from_parts(cur, None if target_run is None else target_run._uuid),
                subject=subj,
                detail='quarantine not current',
            )
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalCommandOnOwnRun():
            return CommandOnOwnRun(subject=subj, detail='command on own run')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalRequestRecordLostToRetention():
            return RunDroppedByRetention(subject=subj, detail='request record lost')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveOfGraphRun():
            raise HorsiesDefect(
                'ctx.move_to_version',
                'a graph run refused a version move: the typed ref of a graph has no `move_to_version`',
            )
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionNotRegistered(version=v):
            return _make_invalid(subj.call, InvalidCallCode.COUNT_OUT_OF_RANGE.value, 'version', f'version {v} not registered')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveChangesRunLimit():
            return VersionMoveChangesRunLimit(subject=subj, detail='version move changes run limit')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveDropsBufferedSignal(signal=sig):
            return VersionMoveDropsBufferedSignal(signal=sig, subject=subj, detail=f'drops buffered signal {sig}')
        case _:
            assert_never(ref)


def decode_publish_answer(meta: bytes, values: bytes) -> None:
    """`ctx.publish` gives no outcome: the core answers nothing (a value over the limit quarantines the run, which the
    core records)."""
    _ = wc.decode_ctx_publish_answer(meta, values)


def decode_reply_answer(meta: bytes, values: bytes) -> None:
    """`ctx.reply` gives no outcome. A second reply to one signal is a defect."""
    ans = wc.decode_ctx_reply_answer(meta, values)
    if isinstance(ans, wc.CtxReplyAnsAlreadyReplied):
        raise HorsiesDefect('ctx.reply', 'a second reply to one signal')


# SAFETY: `result` is the return value of a user durable body (any type); `judge_body_end` and `encode_durable_return_dict` accept `Ok`, `Err`, `EndRunCancelled`, `NewSegment` or a failed outcome, and raise a defect for every other value.
def encode_durable_end(result: object, ledger: LookedAtLedger) -> BridgeDict:
    """The end of a durable body: its return value, or the end that the core builds for a failed outcome that the body
    left unlooked at (`UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME` for a Maybe) or returned
    (`FAILED_OUTCOME_RETURNED`). The client names the call and the outcome. The core builds the code and the message.
    """
    match judge_body_end(result, ledger):
        case UnhandledMaybeOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_MAYBE_OUTCOME', 'call': call, 'outcome': outcome_type}
        case UnhandledFailedOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_FAILED_OUTCOME', 'call': call, 'outcome': outcome_type}
        case FailedOutcomeReturned(call=call, outcome_type=outcome_type, reason_code=reason_code):
            data = encode_failed_outcome_error_data(result)
            out: BridgeDict = {
                'kind': 'FAILED_OUTCOME_RETURNED',
                'call': call,
                'outcome': outcome_type,
                'reason_code': reason_code,
            }
            if data is not None:
                out['error_data'] = data
            return out
        case BodyEndClean():
            return encode_durable_return_dict(result)


# SAFETY: `result` is the return value of a user durable body (any type); the `isinstance` checks below accept `Ok`, `Err`, `NewSegment` or `EndRunCancelled`, and the function raises a defect for every other value.
def encode_durable_return_dict(result: object) -> BridgeDict:
    """Convert the return value of a durable body (`Ok`, `Err`, `EndRunCancelled`, `NewSegment`) to the bridge dict.

    """
    from horsies._context import EndRunCancelled, NewSegment

    if isinstance(result, Ok):
        # SAFETY: `isinstance(result, Ok)` above holds; the payload has any type, and `_encoded_or_defect` checks that it encodes.
        val = cast('Ok[object]', result).value
        return {'kind': 'COMPLETED', 'output': _encoded_or_defect(val, 'durable body', 'the return value')}
    if isinstance(result, Err):
        # SAFETY: `isinstance(result, Err)` above holds; the payload has any type, and `extract_declared_error_payload` checks that it is a declared error.
        err_val = cast('Err[object]', result).error
        payload = extract_declared_error_payload(err_val)
        if isinstance(payload, Err):
            raise HorsiesDefect('durable body', f'the data of the declared error cannot be encoded: {payload.error.message}')
        code, message, data_bytes = payload.value
        return {'kind': 'FAILED', 'error_code': code, 'error_message': message, 'error_data': data_bytes}
    if isinstance(result, NewSegment):
        return {'kind': 'NEW_SEGMENT', 'carry': result._carry, 'target_version': result._target_version}
    if isinstance(result, EndRunCancelled):
        return {'kind': 'CANCELLED_BY_END_REQUEST', 'command_id': str(result._command_id)}
    raise HorsiesDefect(
        'durable body', f'a durable body returns Ok, Err, EndRunCancelled, NewSegment or a failed outcome; got {type(result).__name__}'
    )


def wrap_async_durable_body(
    wf: DurableFunction[Any, Any, Any], *, value_codec: ValueCodec | None = None
) -> Callable[[_core.CoreDurableContext], Coroutine[None, None, BridgeDict]]:
    """Wrap an `async def` durable function body for `bridge/src/app_code.rs`."""
    from horsies._context import AsyncWorkflowContext

    async def _runner(core_ctx: _core.CoreDurableContext) -> BridgeDict:
        ctx = AsyncWorkflowContext(DurableContextEngine(core_ctx, wf.name, value_codec=value_codec))
        ledger, token = begin_ledger()
        try:
            decoded_in = _decoded_or_defect(
                decode_bytes(core_ctx.input_bytes, wf._input_type), f'workflow {wf.name}', 'the stored input'
            )
            res = await wf._body(ctx, decoded_in)
            return encode_durable_end(res, ledger)
        except _UnreadableRecord as exc:
            return {'kind': 'RECORD_UNREADABLE', 'record': exc.record, 'declared_type': exc.declared_type, 'cause': exc.cause}
        except _HorsiesSuspend:
            return {'kind': 'SUSPENDED'}
        except (Exception, KeyboardInterrupt) as exc:
            return {'kind': 'RAISED', 'error_type': type(exc).__name__, 'message': exception_message(exc)}
        finally:
            end_ledger(token)

    return _runner


def wrap_blocking_durable_body(
    wf: DurableFunction[Any, Any, Any], *, value_codec: ValueCodec | None = None
) -> Callable[[_core.CoreDurableContext], BridgeDict]:
    """Wrap a blocking `def` durable function body for `bridge/src/app_code.rs`."""
    from horsies._blocking import WorkflowContext

    def _runner(core_ctx: _core.CoreDurableContext) -> BridgeDict:
        ctx = WorkflowContext(DurableContextEngine(core_ctx, wf.name, value_codec=value_codec))
        ledger, token = begin_ledger()
        try:
            decoded_in = _decoded_or_defect(
                decode_bytes(core_ctx.input_bytes, wf._input_type), f'workflow {wf.name}', 'the stored input'
            )
            res = wf._body(ctx, decoded_in)
            return encode_durable_end(res, ledger)
        except _UnreadableRecord as exc:
            return {'kind': 'RECORD_UNREADABLE', 'record': exc.record, 'declared_type': exc.declared_type, 'cause': exc.cause}
        except _HorsiesSuspend:
            return {'kind': 'SUSPENDED'}
        except (Exception, KeyboardInterrupt) as exc:
            return {'kind': 'RAISED', 'error_type': type(exc).__name__, 'message': exception_message(exc)}
        finally:
            end_ledger(token)

    return _runner
