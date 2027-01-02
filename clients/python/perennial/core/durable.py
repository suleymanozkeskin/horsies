"""Durable function wire helpers, body wrappers, and suspend control flow."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, Never, Protocol, assert_never, cast, overload

import perennial._core as _core
from perennial.core.bridge_dict import BridgeDict
from perennial.core.wait_member_names import WAIT_MEMBERS_MAXIMUM, WAIT_MEMBERS_MINIMUM, is_wait_member_identifier
from perennial._class_markers import MatchKeyRule, error_code_of, signal_match_key_rule_of, signal_name_of
from perennial._catalog import wire_context as wc
from perennial._catalog.defaults import BATCH_ITEM_MAXIMUM, STORED_VALUE_MAXIMUM
from perennial._outcomes import (
    AlreadyInTargetState,
    AlreadyStarted,
    AnyOutcome,
    Applied,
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
    RecordedPublishedReadOutcome,
    RecordedRequestEndOutcome,
    RecordedSendOutcome,
    RecordedUnblockOutcome,
    RecordedVersionMoveOutcome,
    RecordedWorkflowCommandOutcome,
    Replied,
    ReplyNotComing,
    RunEndedValueTooLarge,
    Seen,
    Sent,
    Signaled,
    SignaledOpenRun,
    Started,
    StartedWithSignal,
    StepOutcome,
    VersionMoveRecorded,
    First,
    FirstOfList,
)
from perennial._outcome_support import (
    BodyEndClean,
    FailedOutcomeReturned,
    LookedAtLedger,
    UnhandledFailedOutcome,
    UnhandledMaybeOutcome,
    begin_ledger,
    end_ledger,
    judge_body_end,
    record_looked_at,
    track_if_failed,
)
from perennial._reasons import (
    BuiltInCode,
    CallName,
    CancelRefusedTaskRunning,
    ChildStepKeptRunning,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    DeployCode,
    DeployError,
    PerennialDefect,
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
    RunDroppedOutsideRetention,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding,
    TaskRunIsStepOfWorkflowRun,
    TokenOfAnotherRun,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    WaitTargetRunsInsideWakeUp,
    QuarantineReason,
)
from perennial._runs import (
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
from perennial.core.codec_failures import AboveStoredMaximum, DecodeFailure, EncodeFailure, ReadsBackAsAnother, TextAboveLimit, has_no_stored_form
from perennial.core.codec_plan import decode_plan_bytes_in_pieces, plan_of
from perennial.core.start_by import bounds_first_attempt_only
from perennial.core.declared_members import encode_as_declared, encode_as_declared_in_pieces
from perennial.core.pieces import Pieces, at_once, in_later_turns, in_turns
from perennial.core.read_back import error_difference_after_read_in_pieces
from perennial.core.retry_wire import stored_step_options_bytes
from perennial.core.text_refusal import key_refusal, text_refusal
from perennial.core.end_kind import run_end_kind_of
from perennial.core.body_log import durable_body, log_raised
from perennial.core.exception_text import exception_message
from perennial.core.codec import (
    cancelled_ordeadline_passed_end,
    WalkWork,
    decode_bytes,
    decode_error_outcome,
    deadline_passed_end,
    declared_error_payload_in_pieces,
    extract_signal_reply_type,
    is_never_type,
    log_codec_failure,
    require_ended_at,
    stored_text_of_hook_input,
)
from perennial.core.events_conv import decode_origin_dict
from perennial.core.returned_outcome import returned_outcome_end
from perennial.core.telemetry import context_trace_of
from perennial.core.wire_reads import decode_task_state_record, decode_wf_state_record, required_dedup_digest
from perennial.core.run_limit_key import limit_key_json
from perennial.core.wire_sends import (
    _encoded,
    buffered_count_of,
    encode_run_limit,
    form_of_ref,
    keyed_sent,
    keyed_started,
    send_times_refused,
    start_times_refused,
    unkeyed_sent,
    unkeyed_started,
)

if TYPE_CHECKING:
    from perennial._app import CodecRole, CodecRoot, ValueCodec
    from perennial._codes import RecordedKeyedSendInvalid, RecordedSendInvalid, RecordedValueInvalid
    from perennial._context import (
        ChildAtParentEnd,
        Named,
        NewSegment,
        Pending,
        SignalArrival,
        SignalReceived,
        StepItem,
        TimeReached,
        WaitMember,
        _ChangeMember,
    )
    from perennial._definitions import (
        DatabaseStepTask,
        StartBy,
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
        from perennial._definitions import DEFAULT_RETENTION_DAYS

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
    """The retention that names where a run lives, for a call on that run: only one that an answer of the core gave.
    `None` crosses as `not_known`, and the core finds the run by its id."""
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
    from perennial._definitions import Retention

    days = getattr(wire, 'days', None)
    if days is None:
        return Retention.forever()
    return Retention.days(int(days))


class _PerennialSuspend(BaseException):
    """Internal control-flow signal raised when a durable wake-up suspends or stops.

    Inherits from `BaseException` (not `Exception`) so user `except Exception:` blocks
    do not swallow suspension; `perennial check` flags bare `except:` / `except BaseException:`.
    """


def _run_limit_full(run_limit: RunLimit | KeyedRunLimit | None, max_open: int, subject: ReasonSubject) -> RunLimitFull:
    """The `RunLimitFull` of a call that the core refused for a full limit. The core names the number of places; the limit
    is the one that the definition of the call declares, so a refusal for a call that declares none is a defect."""
    from perennial._definitions import KeyedRunLimit

    if run_limit is None:
        raise PerennialDefect(subject.call.value, 'core fact missing: the core refused a call that declares no run limit for a full limit')
    limit_name = run_limit._limit._name if isinstance(run_limit, KeyedRunLimit) else run_limit._name
    return RunLimitFull(limit=limit_name, max_open=max_open, subject=subject, detail='run limit full')


@dataclass(frozen=True, slots=True)
class _KeyedByInputField:
    """A step target whose run limit is keyed by a field of its input: each step carries the key of its own input."""

    run_limit: KeyedRunLimit


@dataclass(frozen=True, slots=True)
class _NoStepKey:
    """A step target with no run limit, or with a limit of another scope: a step carries no key."""


type _StepKeyRule = _KeyedByInputField | _NoStepKey

_NO_STEP_KEY: Final[_NoStepKey] = _NoStepKey()


def _step_key_rule(run_limit: RunLimit | KeyedRunLimit | None, subject: str) -> _StepKeyRule:
    """Whether a step of a target with `run_limit` carries a key. It depends on the target only, so a call with many
    items reads it once."""
    from perennial._definitions import KeyedRunLimit

    if not isinstance(run_limit, KeyedRunLimit):
        return _NO_STEP_KEY
    match run_limit._scope:
        case 'CREATING_RUN':
            return _NO_STEP_KEY
        case 'INPUT_FIELD':
            return _KeyedByInputField(run_limit)
        case other:
            raise PerennialDefect(subject, f'a keyed run limit has the scope {other!r}, which the wire does not name')


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to `limit_key_json`, which reads the key field of the limit from it.
def _step_key_of(rule: _KeyedByInputField, input_val: object, subject: str) -> bytes:
    """The plain canonical JSON of the key value of `input_val`, as a send of the same input carries it. A key value that
    does not encode is a defect, as a step input that does not encode is."""
    encoded = limit_key_json(rule.run_limit, input_val, subject)
    if isinstance(encoded, Err):
        raise PerennialDefect(subject, f'the run limit key cannot be encoded: {encoded.error.message}')
    return encoded.value


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to `limit_key_json`, which reads the key field of the limit from it.
def _step_limit_key(run_limit: RunLimit | KeyedRunLimit | None, input_val: object, subject: str) -> bytes | None:
    """The plain canonical JSON of the key value of a step's target limit keyed by an input field, as a send of the same
    input carries it; `None` for a target whose limit has another scope or that names no limit. A key value that does
    not encode is a defect, as a step input that does not encode is."""
    match _step_key_rule(run_limit, subject):
        case _NoStepKey():
            return None
        case _KeyedByInputField() as rule:
            return _step_key_of(rule, input_val, subject)


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (the type that the definition declares for it): the standard library has no type for it. `encode_as_declared` returns an `Err` for a value that does not fit, and the function turns it into a `PerennialDefect`.
def encoded_or_defect(value: object, subject: str, what: str, *, declared: object) -> bytes:
    """The wire bytes of `value`. A value that cannot cross the wire, or that does not read back as `declared`, is a
    defect where the call has no refusal. It is raised before anything is written."""
    encoded = encode_as_declared(value, declared)
    if isinstance(encoded, Err):
        raise PerennialDefect(subject, f'{what} cannot be encoded: {encoded.error.message}')
    return encoded.value


# SAFETY: `value` and `declared` as in `encoded_or_defect`.
def encoded_step_input(value: object, subject: str, what: str, *, declared: object) -> wc.CtxRunStepReqPlainInput:
    """The input of a step or a child as its request carries it. For a value whose JSON is above the largest stored value the
    request says only that, and the core ends the step as `STEP_INPUT_REFUSED`. Every other value that does not encode is a
    defect, raised before anything is written."""
    encoded = encode_as_declared(value, declared)
    if isinstance(encoded, Ok):
        return wc.CtxRunStepReqPlainInputJson(value=encoded.value)
    if isinstance(encoded.error, AboveStoredMaximum):
        return wc.CtxRunStepReqPlainInputAboveStoredMaximum()
    raise PerennialDefect(subject, f'{what} cannot be encoded: {encoded.error.message}')


class _UnreadableRecord(BaseException):
    """A recorded value that does not decode into its declared type. The wake-up ends as
    `RECORD_UNREADABLE` with the record, the declared type and the decode cause."""

    def __init__(self, record: str, declared_type: str, cause: str) -> None:
        self.record = record
        self.declared_type = declared_type
        self.cause = cause
        super().__init__(f'{record} ({declared_type}): {cause}')


# SAFETY: `tp` is a Python type expression (class, alias, generic, union): the standard library has no type for it, and the function reads only its name.
def type_text(tp: object) -> str:
    """The name of a declared Python type for the subject of an unreadable record."""
    for name in (getattr(tp, '__qualname__', None), getattr(tp, '__name__', None)):
        if isinstance(name, str) and name:
            return name
    return str(tp)


type _RecordName = Literal['RUN_INPUT', 'STEP_OUTCOME', 'RECORDED_VALUE', 'RECORDED_CALL', 'WAIT_ANSWER']
"""The records that a wake-up reads: the input of the run, and what the calls of the body read back (the names of the
core)."""


# SAFETY: `declared_type` is a type expression of the author (any typing form) or a name; only `type_text` reads it, for the text of the end.
def _unreadable(record: _RecordName, declared_type: object, cause: str) -> Never:
    """Ends the wake-up as an unreadable record; it is never the code raise of the body."""
    raise _UnreadableRecord(record, type_text(declared_type), cause)


# SAFETY: `declared_type` is a type expression of the author (any typing form) or a name; only `_unreadable` reads it, for the text of the end.
def _decoded_or_unreadable(
    decoded: Ok[object] | Err[DecodeFailure], record: _RecordName, declared_type: object, what: str
) -> object:
    """The decoded value. A recorded value that does not decode into its declared type is an unreadable record."""
    if isinstance(decoded, Err):
        _unreadable(record, declared_type, f'{what}: {decoded.error.message}')
    return decoded.value


@dataclass(frozen=True, slots=True)
class _DeclaredSignal:
    """What `@perennial.signal` set on a signal class, as a wait names the signal."""

    name: str
    match_key: MatchKeyRule


def _declared_signal(signal_cls: type[object] | None, subject: str) -> _DeclaredSignal:
    """The declaration of `signal_cls`. A class without it is a defect of the program: the call cannot name the signal.
    Effects: none."""
    if signal_cls is None:
        raise PerennialDefect(subject, 'a signal wait member names no signal class')
    name = signal_name_of(signal_cls)
    if name is None:
        raise PerennialDefect(subject, f'signal class {signal_cls.__name__} is not decorated with @perennial.signal')
    return _DeclaredSignal(name=name, match_key=signal_match_key_rule_of(signal_cls))


@dataclass(frozen=True, slots=True)
class _SignalRequestParts:
    """The wire members of one `ctx.signal` request except its client UUIDv7 request id, which is minted after the
    inputs of the call pass validation."""

    target: wc.CtxSignalReqTarget
    expected: wc.CtxSignalReqExpected
    signal_name: str
    payload: bytes
    match_key: wc.CtxSignalReqMatchKey
    dedup: wc.CtxSignalReqDedup

    def encode(self, request_id: uuid.UUID) -> tuple[bytes, bytes]:
        return wc.encode_ctx_signal(
            wc.CtxSignalReq(
                target=self.target,
                expected=self.expected,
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
        raise PerennialDefect('ctx.wait', 'core fact missing: a PUBLISHED change member has no published value name')
    return member._published_name


def workflow_hook_version(hook: EndHook) -> int:
    """The version of the workflow that a workflow end hook starts. Only a workflow definition is a target of this kind;
    any other target is a defect. Effects: none."""
    from perennial._definitions import AnyWorkflow

    target = hook._target
    if not isinstance(target, AnyWorkflow):
        raise PerennialDefect('end_hook', f'a workflow end hook names {type(target).__name__}, which is no workflow')
    return target.version


def _subject(call: CallName, target: TaskRunId | WorkflowRunId | NamedTarget | None = None) -> ReasonSubject:
    return ReasonSubject(call=call, target=target)


def _make_invalid(call: CallName, code: str, field: str, detail: str) -> InvalidCall:
    """An `InvalidCall`. A code that the catalog does not name is a defect of the core contract."""
    try:
        enum_code = InvalidCallCode(code)
    except ValueError as err:
        raise PerennialDefect(f'ctx.{call.value}', f'the core named the invalid-call code {code!r}, which is not in the catalog') from err
    return InvalidCall(code=enum_code, field=field, subject=_subject(call), detail=detail)


LENGTH_MICROSECONDS_MAXIMUM: Final[int] = 2**53 - 1
"""The longest length of time in a call (285 years): the wire carries it as a JSON integer of microseconds."""


def _key_refused(call: CallName, key: Once | None) -> InvalidCall | None:
    """The refusal of a key whose text UTF-8 cannot encode or whose window the wire cannot carry, else `None`."""
    if key is None:
        return None
    if key._keep is not None and key._keep > timedelta(microseconds=LENGTH_MICROSECONDS_MAXIMUM):
        return _make_invalid(
            call,
            InvalidCallCode.DURATION_OUT_OF_RANGE.value,
            'key.keep',
            f'key.keep is {key._keep}; it is above {LENGTH_MICROSECONDS_MAXIMUM} microseconds',
        )
    return key_refusal(call, 'key', key)


def _signal_not_declared(call: CallName) -> InvalidCall:
    """`SIGNAL_NOT_DECLARED` for a payload whose class is not decorated with `@perennial.signal`."""
    return _make_invalid(
        call, InvalidCallCode.SIGNAL_NOT_DECLARED.value, 'payload', 'signal payload is not decorated with @perennial.signal'
    )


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
            raise _PerennialSuspend()
        case wc.CtxUnansweredReplyDefect(subject=subj, cause=cause):
            raise PerennialDefect(subj, cause)
        case wc.CtxUnansweredReplyFailed(error=err):
            match err:
                case wc.CtxUnansweredReplyFailedErrorSuspend():
                    raise _PerennialSuspend()
                case wc.CtxUnansweredReplyFailedErrorInvalidCall(detail=detail, code=code, field=field):
                    if allow_invalid_call:
                        return _make_invalid(call, code, field, detail)
                    raise PerennialDefect(f'ctx.{call.value}', f'{code} ({field}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorNewSegment(detail=detail, refusal=ref):
                    match ref:
                        case wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalNewSegmentWithOpenSteps(open_steps=steps) if allow_new_segment_refusal:
                            return NewSegmentWithOpenSteps(open_steps=steps, subject=_subject(call), detail=detail)
                        case (
                            wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalCarryValueTooLarge()
                            | wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalCarryValueAboveStoredMaximum()
                        ) if allow_new_segment_refusal:
                            return _make_invalid(call, InvalidCallCode.VALUE_TOO_LARGE.value, 'input', detail)
                        case (
                            wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalNewSegmentWithOpenSteps()
                            | wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalCarryValueTooLarge()
                            | wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalCarryValueAboveStoredMaximum()
                            | wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalCodec()
                            | wc.CtxUnansweredReplyFailedErrorNewSegmentRefusalBroker()
                        ):
                            refusal_name = type(ref).__name__.rpartition('Refusal')[-1]
                            raise PerennialDefect(f'ctx.{call.value}', f'new_segment refused ({refusal_name}): {detail}')
                        case _:
                            assert_never(ref)
                case wc.CtxUnansweredReplyFailedErrorRunNotActive():
                    raise _PerennialSuspend()
                case wc.CtxUnansweredReplyFailedErrorQuarantine(detail=detail, reason=reason):
                    raise PerennialDefect(f'ctx.{call.value}', f'the run is quarantined ({reason}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorWorkflowFailed(detail=detail, error_code=error_code):
                    raise PerennialDefect(f'ctx.{call.value}', f'the workflow failed ({error_code}): {detail}')
                case wc.CtxUnansweredReplyFailedErrorWakeUpTimeLimit(detail=detail, step_seq=step_seq):
                    raise PerennialDefect(f'ctx.{call.value}', f'the wake-up time limit fired at step {step_seq}: {detail}')
                case wc.CtxUnansweredReplyFailedErrorLostClaim(detail=detail):
                    raise PerennialDefect(f'ctx.{call.value}', f'the wake-up claim was lost: {detail}')
                case wc.CtxUnansweredReplyFailedErrorRunAbsent(detail=detail):
                    raise PerennialDefect(f'ctx.{call.value}', f'the run is absent: {detail}')
                case wc.CtxUnansweredReplyFailedErrorCallDeferred(detail=detail, step_seq=step_seq):
                    raise PerennialDefect(f'ctx.{call.value}', f'the call of step {step_seq} was deferred: {detail}')
                case wc.CtxUnansweredReplyFailedErrorVersionMoveRefused(detail=detail):
                    raise PerennialDefect(f'ctx.{call.value}', f'the version move was refused: {detail}')
                case wc.CtxUnansweredReplyFailedErrorVersionMoveSuperseded(detail=detail):
                    raise PerennialDefect(f'ctx.{call.value}', f'another version move committed: {detail}')
                case wc.CtxUnansweredReplyFailedErrorBroker(detail=detail):
                    raise PerennialDefect(f'ctx.{call.value}', f'the core failed: {detail}')
                case _:
                    assert_never(err)
        case _:
            assert_never(unans)


def encode_step_deadline(start_by: StartBy | None) -> wc.CtxRunStepReqDeadline | None:
    if start_by is None:
        return None
    scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
        'BEFORE_FIRST_ATTEMPT' if bounds_first_attempt_only(start_by) else 'BEFORE_EVERY_ATTEMPT'
    )
    if isinstance(start_by._time, timedelta):
        return wc.CtxRunStepReqDeadlineAfterDue(duration=start_by._time, scope=scope)
    return wc.CtxRunStepReqDeadlineAt(instant=start_by._time, scope=scope)


def encode_start_step_deadline(start_by: StartBy | None) -> wc.CtxStartStepReqDeadline | None:
    if start_by is None:
        return None
    scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
        'BEFORE_FIRST_ATTEMPT' if bounds_first_attempt_only(start_by) else 'BEFORE_EVERY_ATTEMPT'
    )
    if isinstance(start_by._time, timedelta):
        return wc.CtxStartStepReqDeadlineAfterDue(duration=start_by._time, scope=scope)
    return wc.CtxStartStepReqDeadlineAt(instant=start_by._time, scope=scope)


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
                dl = no_dl_cls() if hook._start_within is None else after_cls(length=hook._start_within)
                out.append(task_cls(task_name=hook._target.name, deadline=dl))
            case 'WORKFLOW_VERSION':
                out.append(wf_cls(workflow_name=hook._target.name, version=workflow_hook_version(hook)))
            case other:
                raise PerennialDefect('end_hook', f'the end hook has the kind {other!r}, which this client does not know')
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
    match ans:
        case wc.CtxRunStepAnsSucceeded(output=output):
            return _completed_step(output, ok_type, error_map)
        case wc.CtxRunStepAnsFailed():
            # SAFETY: the runtime declared error map of the step or child gives one outcome of its declared outcome union.
            return cast(
                '_StepOrChildOutcome',
                _decode_failed_step_outcome(
                    ans.error_code, ans.error_message, ans.error_data, ans.ended_at, ans.deadline_cause, error_map
                ),
            )
        case wc.CtxRunStepAnsCancelled():
            # SAFETY: a cancelled step or child gives the cancelled or deadline-passed variant of its outcome union.
            return cast(
                '_StepOrChildOutcome',
                cancelled_ordeadline_passed_end(
                    'ctx.step_outcome',
                    ended_at=ans.ended_at,
                    cancel_cause=ans.cancel_cause,
                    deadline_cause=ans.deadline_cause,
                    reason_subject=_subject(CallName.STEP),
                ),
            )
        case wc.CtxRunStepAnsKeptRunning(child_run=child, parent_ended_at=at):
            # SAFETY: a kept child step is the kept running variant of a child workflow step outcome.
            return cast('_StepOrChildOutcome', _child_step_kept_running(WorkflowRunId._from_uuid(child), at))
        case _:
            assert_never(ans)


# SAFETY: `ok_type` is the declared output type of a step (any typing form); `decode_bytes` refuses a stored value that does not decode into it.
def _completed_step(output: bytes, ok_type: object, error_map: Mapping[str, type]) -> Completed[object]:
    return Completed(
        _decoded_or_unreadable(
            decode_bytes(output, ok_type, error_map=error_map),
            'STEP_OUTCOME',
            ok_type,
            'the stored output of a step does not decode into its declared type',
        )
    )


def _child_step_kept_running(child: WorkflowRunId, parent_ended_at: datetime) -> NotCompleted[ChildStepKeptRunning]:
    return NotCompleted(
        ChildStepKeptRunning(
            child=child,
            parent_ended_at=parent_ended_at,
            subject=_subject(CallName.STEP),
            detail='the parent run ended and the child run of this step kept running',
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
            DeadlineCause(deadline_cause),
            require_ended_at(ended_at, 'ctx.step_outcome', error_code),
            subject=_subject(CallName.STEP),
        )
    return _recorded_failure(
        _StoredFailure(error_code, error_message, error_data, ended_at),
        error_map,
        record='STEP_OUTCOME',
        of='a step',
        call=CallName.STEP,
    )


@dataclass(frozen=True, slots=True)
class _StoredFailure:
    """The failure of an ended step or run as the core stores it: `data` is the plain JSON of the error data."""

    code: str
    message: str | None
    data: bytes | None
    ended_at: datetime | None


def _recorded_failure(
    failure: _StoredFailure,
    error_map: Mapping[str, type],
    *,
    record: _RecordName,
    of: str,
    call: CallName,
    return_encoded: bool = False,
) -> object:
    """The outcome of a recorded failure: a declared error, or `NotCompleted` for a failure of the catalog. A code that
    no error class declares, or error data that does not fit its class, ends the wake-up as an unreadable record: the
    run was recorded by a build that declared another error. `call`: the call of the app that reads the same fact."""
    return _decoded_or_unreadable(
        decode_error_outcome(
            failure.code,
            failure.message,
            failure.data,
            error_map,
            ended_at=failure.ended_at,
            return_encoded=return_encoded,
            reason_subject=_subject(call),
        ),
        record,
        error_map.get(failure.code, failure.code),
        f'the stored error data of {of} ({failure.code}) does not decode into its declared type',
    )


# SAFETY: `ok_type` is the declared output type of a step (any typing form); `decode_bytes` refuses a stored value that does not decode into it.
def _decode_wait_step_outcome(
    outcome: wc.CtxWaitFirstAnsStepEndedOutcome | wc.CtxWaitAllAnsAllEndedMembersItemStepOutcome,
    *,
    ok_type: object,
    error_map: Mapping[str, type],
) -> object:
    match outcome:
        case wc.CtxWaitFirstAnsStepEndedOutcomeSucceeded(output=output):
            return _completed_step(output, ok_type, error_map)
        case wc.CtxWaitFirstAnsStepEndedOutcomeFailed():
            return _decode_failed_step_outcome(
                outcome.error_code,
                outcome.error_message,
                outcome.error_data,
                outcome.ended_at,
                outcome.deadline_cause,
                error_map,
            )
        case wc.CtxWaitFirstAnsStepEndedOutcomeCancelled():
            return cancelled_ordeadline_passed_end(
                'ctx.wait_step_outcome',
                ended_at=outcome.ended_at,
                cancel_cause=outcome.cancel_cause,
                deadline_cause=outcome.deadline_cause,
                reason_subject=_subject(CallName.STEP),
            )
        case wc.CtxWaitFirstAnsStepEndedOutcomeKeptRunning(child_run=child, parent_ended_at=at):
            return _child_step_kept_running(WorkflowRunId._from_uuid(child), at)
        case _:
            assert_never(outcome)


@dataclass(frozen=True, slots=True)
class _NothingSeen:
    """The wait names no token: a state wait answers at once, a published value wait answers the first value."""


@dataclass(frozen=True, slots=True)
class _SeenUpTo:
    """The token of the wait, as its text, and the state change number or the publish count that it saw. The core checks
    that the token belongs to the run and the fact of the member."""

    token: str
    count: int


@dataclass(frozen=True, slots=True)
class _TokenNotReadable:
    """The text of the token does not read."""


type _SeenBefore = _NothingSeen | _SeenUpTo | _TokenNotReadable


def _seen_before(cm: _ChangeMember[Any]) -> _SeenBefore:
    """What the token of a change member saw. The wait asks the core for the changes after it."""
    if cm._after is None:
        return _NothingSeen()
    text = cm._after.to_text()
    cached = cm._after._count
    if cached is not None:
        return _SeenUpTo(text, cached)
    try:
        _, _, count = _core.read_change_token(text)
    except ValueError:
        return _TokenNotReadable()
    cm._after._count = count
    return _SeenUpTo(text, count)


def _skipped_before(seen: _SeenBefore, count: int) -> int:
    """The changes between the token of the wait and the change that answered it: 0 for a wait with no token."""
    match seen:
        case _SeenUpTo(count=seen_count):
            return max(0, count - seen_count - 1)
        case _NothingSeen() | _TokenNotReadable():
            return 0


_TOKEN_MISMATCH: Final[
    Mapping[Literal['ANOTHER_RUN', 'OF_PUBLISHED_VALUE', 'OF_STATE', 'ANOTHER_VALUE', 'NOT_READABLE'], str]
] = {
    'ANOTHER_RUN': 'the change token belongs to another run',
    'OF_PUBLISHED_VALUE': 'the change token is a published-value token, not a state token',
    'OF_STATE': 'the change token is a state token, not a published-value token',
    'ANOTHER_VALUE': 'the change token belongs to another published value',
    'NOT_READABLE': 'the change token does not read',
}
"""Why the core refused the token of a change member."""


def _refused_change(
    refusal: wc.CtxWaitFirstAnsChangedAnswerRefusedRefusal | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerRefusedRefusal,
    call: CallName,
    name_kind: NameKind,
) -> (
    NotRead[RunNotFound]
    | NotRead[RunDroppedByRetention]
    | NotRead[RunDroppedOutsideRetention]
    | NotRead[RunNotFoundMayStillCommit]
    | NotRead[WaitTargetRunsInsideWakeUp]
    | NotRead[RunOfAnotherDefinition]
    | NotRead[InvalidCall]
    | NotRead[TokenOfAnotherRun]
):
    """The answer of a change member that the core refused. `name_kind`: the kind of the definitions of its run."""
    match refusal:
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalRunNotFound():
            return NotRead(RunNotFound(subject=_subject(call), detail='the run is not found'))
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalRunNotFoundMayStillCommit():
            return NotRead(
                RunNotFoundMayStillCommit(subject=_subject(call), detail='the run is not found yet and may still commit')
            )
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalRunDroppedByRetention():
            return NotRead(RunDroppedByRetention(subject=_subject(call), detail='retention dropped the run'))
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalRunDroppedOutsideRetention():
            return NotRead(
                RunDroppedOutsideRetention(subject=_subject(call), detail='the partition of the run was dropped outside retention')
            )
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalWaitTargetRunsInsideWakeUp():
            return NotRead(
                WaitTargetRunsInsideWakeUp(subject=_subject(call), detail='the task run runs inside a wake-up')
            )
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalRunOfAnotherDefinition(found=found):
            return NotRead(
                RunOfAnotherDefinition(
                    found=NamedTarget(kind=name_kind, name=found), subject=_subject(call), detail='another definition'
                )
            )
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalPublishedValueNotDeclared(value_name=name, definition=owner):
            return NotRead(
                InvalidCall(
                    code=InvalidCallCode.PUBLISHED_VALUE_NOT_DECLARED,
                    field='published',
                    subject=_subject(call),
                    detail=f'{owner!r} registers no published value {name!r}',
                )
            )
        case wc.CtxWaitFirstAnsChangedAnswerRefusedRefusalTokenOfAnotherRun(cause=cause):
            return NotRead(TokenOfAnotherRun(subject=_subject(call), detail=_TOKEN_MISMATCH[cause]))
        case _:
            assert_never(refusal)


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
        raise PerennialDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    match failure.message:
        case wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailureMessageGiven(text=text):
            return failure.error_code, text
        case wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailureMessageNotGiven():
            return failure.error_code, None
        case _:
            assert_never(failure.message)


def _workflow_state_enum(text: str) -> WorkflowRunStateCode:
    if text in ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED', 'DEADLINE_PASSED'):
        return WorkflowRunStateCode.ENDED
    return WorkflowRunStateCode(text)


def _end_kind_from_wf_state(text: str, subject: str) -> RunEndKind:
    """The end kind of an ended workflow state text. `EXPIRED` is the state text of `DEADLINE_PASSED`. A text that
    names no end kind is a defect of the client build (`PerennialDefect` with the subject and the text)."""
    if text == 'EXPIRED':
        return RunEndKind.DEADLINE_PASSED
    return run_end_kind_of(text, subject)


def _decode_absent_reason(
    reason: Literal['RUN_NOT_FOUND', 'RUN_DROPPED_BY_RETENTION', 'RUN_DROPPED_OUTSIDE_RETENTION', 'RUN_NOT_FOUND_MAY_STILL_COMMIT'],
    call: CallName,
) -> RunNotFound | RunDroppedByRetention | RunDroppedOutsideRetention | RunNotFoundMayStillCommit:
    subj = _subject(call)
    match reason:
        case 'RUN_NOT_FOUND':
            return RunNotFound(subject=subj, detail=reason)
        case 'RUN_DROPPED_BY_RETENTION':
            return RunDroppedByRetention(subject=subj, detail=reason)
        case 'RUN_DROPPED_OUTSIDE_RETENTION':
            return RunDroppedOutsideRetention(subject=subj, detail=reason)
        case 'RUN_NOT_FOUND_MAY_STILL_COMMIT':
            return RunNotFoundMayStillCommit(subject=subj, detail=reason)
        case _:
            assert_never(reason)


def _unwrap_stored_bytes(
    raw: bytes,
    *,
    role: CodecRole,
    root: CodecRoot,
    value_codec: ValueCodec | None,
    call: CallName,
    record: _RecordName = 'WAIT_ANSWER',
) -> bytes | ValueErased:
    """Strip the 1-byte stored-value codec header (`0x00` plain, `0x01` custom codec). Bytes that the codec refuses (it
    raises), and bytes with no header or another one, end the wake-up as an unreadable record."""
    from perennial._app import CodecContext

    header, body = raw[:1], raw[1:]
    if header == b'\x00':
        return body
    if header != b'\x01':
        _unreadable(record, role.value, f'a stored value has the codec header {header!r}, which is no header of a stored value')
    if value_codec is None:
        raise PerennialDefect('ValueCodec', f'custom-encoded stored value ({role.value}) received with no ValueCodec')
    context = CodecContext(role=role, root=root)
    try:
        decoded = value_codec.decode(body, context)
    except Exception as refused:
        log_codec_failure('decode', context, refused)
        _unreadable(record, role.value, f'the value codec raised {type(refused).__name__}')
    if decoded is None:
        return ValueErased(subject=_subject(call), detail=f'stored value ({role.value}) erased by value codec')
    return decoded


_WAIT_OF_CHANGE: Final[Mapping[Literal['END', 'STATE', 'PUBLISHED', 'REPLY'], CallName]] = {
    'END': CallName.WAIT,
    'STATE': CallName.WAIT_CHANGE,
    'PUBLISHED': CallName.WAIT_PUBLISHED,
    'REPLY': CallName.WAIT_REPLY,
}
"""The wait of the app that watches the same fact as a change member: its name stands in the reasons of the member."""


def _decode_change_answer(
    answer: wc.CtxWaitFirstAnsChangedAnswer | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
    member: WaitMember[Any],
    *,
    value_codec: ValueCodec | None = None,
) -> object:
    """The answer of a `ChangeOf` member: the member's change type (`TaskEndChange`, `StateChange`, ...)."""
    from perennial._app import CodecRole

    cm = _change_member(member)
    call = _WAIT_OF_CHANGE[cm._kind]
    seen = _seen_before(cm)
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerRefused, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerRefused)):
        return _refused_change(answer.refusal, call, NameKind.WORKFLOW if cm._is_workflow else NameKind.TASK)
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplySignalNotFound, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplySignalNotFound)):
        return NotRead(RunDroppedByRetention(subject=_subject(call), detail='signal not found'))
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerEndedValueTooLarge, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerEndedValueTooLarge)):
        return RunEndedValueTooLarge(end=RunEndKind(answer.end))
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplyNotComing, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplyNotComing)):
        return ReplyNotComing(
            cause=ReplyNotComingCause(answer.cause),
            receiver_end=_end_kind_from_wf_state(answer.receiver_end, f'ctx.{call.value}'),
        )
    if isinstance(answer, (wc.CtxWaitFirstAnsChangedAnswerReplied, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerReplied)):
        plain = _unwrap_stored_bytes(
            answer.stored_value,
            role=CodecRole.REPLY,
            root=WorkflowRunId._from_uuid(answer.codec_root),
            value_codec=value_codec,
            call=call,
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
        st = decode_wf_state_record(fact.state, call)
        tok = ChangeToken._from_raw(
            _core.format_state_change_token(cm._run_uuid, fact.state_change_seq),
            count=fact.state_change_seq,
        )
        return Seen(st, tok, _skipped_before(seen, fact.state_change_seq))
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowPublished, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowPublished)):
        root: CodecRoot = WorkflowRunId._from_uuid(fact.codec_root)
        return _decode_published_fact(fact, CodecRole(fact.codec_role), root, cm, seen, value_codec)
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublished, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskPublished)):
        root = _codec_root_of_task(fact.codec_root, call)
        return _decode_published_fact(fact, CodecRole.PUBLISHED_VALUE, root, cm, seen, value_codec)
    if isinstance(fact, (wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEnded, wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowEnded)):
        return _decode_workflow_ended_fact(fact, cm, value_codec)
    return _decode_task_ended_fact(fact, cm, value_codec)


type _RootOfTaskValues = (
    wc.CtxReadOtherRunAnsTaskPublishedCodecRoot
    | wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedCodecRoot
    | wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublishedCodecRoot
    | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskEndedCodecRoot
    | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskPublishedCodecRoot
)


def _codec_root_of_task(root: _RootOfTaskValues, call: CallName) -> CodecRoot:
    """The codec root of the values of a task run: the root of its tree. It is another run for a rerun, for a step and
    for an end hook."""
    match root:
        case wc.CtxReadOtherRunAnsTaskPublishedCodecRootTaskRun():
            return TaskRunId._from_uuid(root.id)
        case wc.CtxReadOtherRunAnsTaskPublishedCodecRootWorkflowRun():
            return WorkflowRunId._from_uuid(root.id)
        case (
            wc.CtxReadOtherRunAnsTaskPublishedCodecRootSchedule()
            | wc.CtxReadOtherRunAnsTaskPublishedCodecRootHeldCall()
        ):
            raise PerennialDefect(f'ctx.{call.value}', f'core contract broken: the values of a task run have the root {root!r}')
        case _:
            assert_never(root)


type _PublishedFact = (
    wc.CtxWaitFirstAnsChangedAnswerObservedFactWorkflowPublished
    | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactWorkflowPublished
    | wc.CtxWaitFirstAnsChangedAnswerObservedFactTaskPublished
    | wc.CtxWaitAllAnsAllEndedMembersItemChangeAnswerObservedFactTaskPublished
)


def _decode_published_fact(
    fact: _PublishedFact,
    role: CodecRole,
    root: CodecRoot,
    cm: _ChangeMember[Any],
    seen: _SeenBefore,
    value_codec: ValueCodec | None,
) -> Seen[object] | NotRead[ValueErased]:
    plain = _unwrap_stored_bytes(
        fact.stored_value,
        role=role,
        root=root,
        value_codec=value_codec,
        call=CallName.WAIT_PUBLISHED,
    )
    if isinstance(plain, ValueErased):
        return NotRead(plain)
    value = _decoded_or_unreadable(
        decode_bytes(plain, cm._value_type),
        'WAIT_ANSWER',
        cm._value_type,
        'the published value of a run does not decode into its declared type',
    )
    token = _core.format_published_change_token(cm._run_uuid, fact.value_name_id, fact.publish_count)
    return Seen(value, ChangeToken._from_raw(token, count=fact.publish_count), _skipped_before(seen, fact.publish_count))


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
    from perennial._app import CodecRole

    root = WorkflowRunId._from_uuid(fact.codec_root)
    if fact.state == 'COMPLETED':
        if fact.stored_result is None:
            raise PerennialDefect('ctx.wait', 'core contract broken: the ended fact of a completed run carries no value')
        plain = _stored_or_erased(fact.stored_result, role=CodecRole.OUTPUT, root=root, value_codec=value_codec)
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        return _completed_change(plain, cm)
    if fact.state in ('CANCELLED', 'EXPIRED'):
        return cancelled_ordeadline_passed_end(
            'ctx.wait', ended_at=fact.ended_at, cancel_cause=fact.cancel_cause, deadline_cause=fact.deadline_cause
        )
    if fact.failure is None:
        raise PerennialDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    # The error data of a failed workflow run is its stored result.
    error_data = _error_data_or_erased(fact.stored_result, root, value_codec)
    if isinstance(error_data, ValueErased):
        return NotRead(error_data)
    code, message = _ended_failure_of(fact.failure)
    return _failed_change(_StoredFailure(code, message, error_data, fact.ended_at), cm)


def _decode_task_ended_fact(fact: _TaskEndedFact, cm: _ChangeMember[Any], value_codec: ValueCodec | None) -> object:
    from perennial._app import CodecRole

    root = _codec_root_of_task(fact.codec_root, CallName.WAIT)
    if fact.outcome == 'COMPLETED':
        if fact.stored_result is None:
            raise PerennialDefect('ctx.wait', 'core contract broken: the ended fact of a completed run carries no value')
        plain = _stored_or_erased(fact.stored_result, role=CodecRole.OUTPUT, root=root, value_codec=value_codec)
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        return _completed_change(plain, cm)
    if fact.outcome in ('CANCELLED', 'EXPIRED'):
        return cancelled_ordeadline_passed_end(
            'ctx.wait', ended_at=fact.ended_at, cancel_cause=fact.cancel_cause, deadline_cause=fact.deadline_cause
        )
    if fact.failure is None:
        raise PerennialDefect('ctx.wait', 'core contract broken: the ended fact of a failed run carries no failure')
    error_data = _error_data_or_erased(fact.failure.stored_error_data, root, value_codec)
    if isinstance(error_data, ValueErased):
        return NotRead(error_data)
    code, message = _ended_failure_of(fact.failure)
    return _failed_change(_StoredFailure(code, message, error_data, fact.ended_at), cm)


def _completed_change(plain: bytes, cm: _ChangeMember[Any]) -> Completed[object]:
    """`Completed` with the output of the run that a wait watched."""
    return Completed(
        _decoded_or_unreadable(
            decode_bytes(plain, cm._value_type, error_map=cm._error_map),
            'WAIT_ANSWER',
            cm._value_type,
            'the stored output of a run does not decode into its declared type',
        )
    )


def _failed_change(failure: _StoredFailure, cm: _ChangeMember[Any]) -> object:
    """The failed end of the run that a wait watched. A wait on an id alone knows no declared errors: it gives the
    `EncodedError`."""
    return _recorded_failure(
        failure, cm._error_map, record='WAIT_ANSWER', of='a run', call=CallName.WAIT, return_encoded=cm._return_encoded
    )


def _error_data_or_erased(
    stored: bytes | None, root: CodecRoot, value_codec: ValueCodec | None
) -> bytes | ValueErased | None:
    """The plain JSON of the stored error data of a run, `None` for a run that stored none."""
    from perennial._app import CodecRole

    if stored is None:
        return None
    return _stored_or_erased(stored, role=CodecRole.ERROR_DATA, root=root, value_codec=value_codec)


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


# SAFETY: an untyped caller can pass any object as a member; the function checks the class of each one.
def checked_named_members(members: Sequence[object]) -> list[Named[Any, Any]]:
    """Gives the members back when their count is 2 to 8 and each one is a `Named` with a name of its own that is an
    identifier. Another list is a defect of the body: `perennial check` finds a name before the deploy, and this is the last
    guard."""
    from perennial._context import Named

    if not WAIT_MEMBERS_MINIMUM <= len(members) <= WAIT_MEMBERS_MAXIMUM:
        raise PerennialDefect('ctx.wait_first', f'the call has {len(members)} members, and it takes 2 to 8; `ctx.wait` takes one')
    checked: list[Named[Any, Any]] = []
    names: set[str] = set()
    for position, member in enumerate(members, start=1):
        if not isinstance(member, Named):
            kind = type(member).__name__
            raise PerennialDefect('ctx.wait_first', f'member {position} is a {kind}: wrap it in Named(name, member)')
        # SAFETY: the check above holds; a `Named` of any caller has a name and a member of any type.
        named = cast('Named[Any, Any]', member)
        name: str = named._name
        if name == '':
            raise PerennialDefect('ctx.wait_first', f'the name of member {position} is empty')
        if not is_wait_member_identifier(name):
            raise PerennialDefect('ctx.wait_first', f'the name {name!r} of member {position} is no identifier')
        if name in names:
            raise PerennialDefect('ctx.wait_first', f'two members have the name {name!r}')
        names.add(name)
        checked.append(named)
    return checked


def encode_wait_first_member(member: WaitMember[Any]) -> wc.CtxWaitFirstReqMembersItem:
    from perennial._context import Pending, SignalArrival, _ChangeMember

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
        sig = _declared_signal(member._signal_cls, 'ctx.wait_first')
        return wc.CtxWaitFirstReqMembersItemSignal(
            arrival=wc.CtxWaitFirstReqMembersItemSignalArrivalDeclared(
                name=sig.name,
                match_key=wc.CtxWaitFirstReqMembersItemSignalArrivalDeclaredMatchKey(
                    declared=sig.match_key, key=member._match_key
                ),
            )
        )
    if isinstance(member, _ChangeMember):
        return wc.CtxWaitFirstReqMembersItemChange(member=_encode_change_member_first(member))
    raise PerennialDefect('ctx.wait_first', f'unsupported wait member {type(member).__name__}')


# SAFETY: the members of a wait have answers of different types; the caller reads the member by its class.
def _member_at[Member](members: Sequence[Member], index: int) -> Member:
    """The member of a wait that the core names in its answer. An index that the wait does not have is a defect."""
    if index not in range(len(members)):
        raise PerennialDefect('ctx.wait', f'the core answered the wait member {index}, and the wait has {len(members)} members')
    return members[index]


def _change_member(member: WaitMember[Any]) -> _ChangeMember[Any]:
    """The change member that a changed answer of the core names. An answer for another member kind is a defect."""
    from perennial._context import _ChangeMember

    if not isinstance(member, _ChangeMember):
        raise PerennialDefect('ctx.wait', f'the core answered a change for a wait member that watches no run: {type(member).__name__}')
    return member


def list_refused_start(
    refused: wc.CtxStartChildAnsRefused | None, error_map: Mapping[str, type]
) -> object | None:
    """The failure of a child that was refused at its start, listed as not looked at: a body that never waits for the
    child ends with `UNHANDLED_FAILED_OUTCOME`. `None`: the run of the child began."""
    if refused is None:
        return None
    outcome = _decode_failed_step_outcome(refused.error_code, refused.error_message, None, refused.ended_at, None, error_map)
    return track_if_failed(outcome, 'ctx.start_child')


def forget_refused_start(pending: Pending[Any]) -> None:
    """Takes the refusal of the start of `pending` off the list: the body gets the outcome of the child from a wait, or
    it stops the child."""
    if pending._refused_start is not None:
        record_looked_at(pending._refused_start)


def forget_refused_starts(members: Sequence[WaitMember[Any]]) -> None:
    """As `forget_refused_start`, for each step handle among the members of a wait that stopped the ones that did not come
    first."""
    from perennial._context import Pending

    for member in members:
        if isinstance(member, Pending):
            forget_refused_start(member)


def _pending_member(member: WaitMember[Any]) -> Pending[Any]:
    """The step handle that a step-ended answer of the core names. An answer for another member kind is a defect."""
    from perennial._context import Pending

    if not isinstance(member, Pending):
        raise PerennialDefect('ctx.wait', f'the core answered a step end for a wait member that is no step: {type(member).__name__}')
    return member


def _signal_arrival_member(member: WaitMember[Any]) -> SignalArrival[Any]:
    """The signal arrival that a signal-received answer of the core names. An answer for another member kind is a defect."""
    from perennial._context import SignalArrival

    if not isinstance(member, SignalArrival):
        raise PerennialDefect('ctx.wait', f'the core answered a signal for a wait member that is no signal arrival: {type(member).__name__}')
    return member


def _reply_sent_of(cm: _ChangeMember[Any]) -> SignalAwaitingReply[Any]:
    """The sent signal that a reply wait member waits on. A reply member is built with one."""
    if cm._sent is None:
        raise PerennialDefect('ctx.wait', 'a reply wait member carries no sent signal')
    return cm._sent


def _encode_change_member_first(cm: _ChangeMember[Any]) -> wc.CtxWaitFirstReqMembersItemChangeMember:
    if cm._kind == 'REPLY':
        sent = _reply_sent_of(cm)
        return wc.CtxWaitFirstReqMembersItemChangeMemberReply(
            sent=wc.CtxWaitFirstReqMembersItemChangeMemberReplySent(
                receiver=wc.CtxWaitFirstReqMembersItemChangeMemberReplySentReceiver(
                    workflow_run_id=sent.run_id._uuid,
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
    seen = _seen_before(cm)
    match seen:
        case _SeenUpTo(token=token):
            after = wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterToken(token=token)
        case _TokenNotReadable():
            after = wc.CtxWaitFirstReqMembersItemChangeMemberObserveAfterNotReadable()
        case _NothingSeen():
            pass
        case _:
            assert_never(seen)
    if cm._is_workflow:
        fact: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFact
        if cm._kind == 'END':
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactEnd()
        elif cm._kind == 'STATE':
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactState()
        else:
            fact = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunFactPublishedValue(
                value_name=_published_value_name(cm),
            )
        watched: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatched = (
            wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRun(
                run=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRun(
                    workflow_run_id=cm._run_uuid,
                    retention=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionNotKnown(),
                ),
                expected=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunExpected(
                    definition=(
                        wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunExpectedDefinitionNotKnown()
                        if cm._def_name is None
                        else wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedWorkflowRunExpectedDefinitionNamed(name=cm._def_name)
                    ),
                    form=cm._form,
                ),
                fact=fact,
            )
        )
    else:
        tfact: wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFact = (
            wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFactEnd()
            if cm._kind == 'END'
            else wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunFactPublishedValue(
                value_name=_published_value_name(cm),
            )
        )
        watched = wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRun(
            run=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRun(
                task_run_id=cm._run_uuid,
                retention=wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionNotKnown(),
            ),
            expected=(
                wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunExpectedNotKnown()
                if cm._def_name is None
                else wc.CtxWaitFirstReqMembersItemChangeMemberObserveWatchedTaskRunExpectedNamed(name=cm._def_name)
            ),
            fact=tfact,
        )
    return wc.CtxWaitFirstReqMembersItemChangeMemberObserve(watched=watched, after=after)


def encode_wait_all_member(member: WaitMember[Any]) -> wc.CtxWaitAllReqMembersItem:
    from perennial._context import Pending, _ChangeMember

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
    raise PerennialDefect('ctx.wait_all', f'unsupported wait_all member {type(member).__name__}')


def _encode_change_member_all(cm: _ChangeMember[Any]) -> wc.CtxWaitAllReqMembersItemChangeMember:
    if cm._kind == 'REPLY':
        sent = _reply_sent_of(cm)
        return wc.CtxWaitAllReqMembersItemChangeMemberReply(
            sent=wc.CtxWaitAllReqMembersItemChangeMemberReplySent(
                receiver=wc.CtxWaitAllReqMembersItemChangeMemberReplySentReceiver(
                    workflow_run_id=sent.run_id._uuid,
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
    seen = _seen_before(cm)
    match seen:
        case _SeenUpTo(token=token):
            after = wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterToken(token=token)
        case _TokenNotReadable():
            after = wc.CtxWaitAllReqMembersItemChangeMemberObserveAfterNotReadable()
        case _NothingSeen():
            pass
        case _:
            assert_never(seen)
    if cm._is_workflow:
        fact: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFact
        if cm._kind == 'END':
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactEnd()
        elif cm._kind == 'STATE':
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactState()
        else:
            fact = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunFactPublishedValue(
                value_name=_published_value_name(cm),
            )
        watched: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatched = (
            wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRun(
                run=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRun(
                    workflow_run_id=cm._run_uuid,
                    retention=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunRunRetentionNotKnown(),
                ),
                expected=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunExpected(
                    definition=(
                        wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunExpectedDefinitionNotKnown()
                        if cm._def_name is None
                        else wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedWorkflowRunExpectedDefinitionNamed(name=cm._def_name)
                    ),
                    form=cm._form,
                ),
                fact=fact,
            )
        )
    else:
        tfact: wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFact = (
            wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFactEnd()
            if cm._kind == 'END'
            else wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunFactPublishedValue(
                value_name=_published_value_name(cm),
            )
        )
        watched = wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRun(
            run=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRun(
                task_run_id=cm._run_uuid,
                retention=wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunRunRetentionNotKnown(),
            ),
            expected=(
                wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunExpectedNotKnown()
                if cm._def_name is None
                else wc.CtxWaitAllReqMembersItemChangeMemberObserveWatchedTaskRunExpectedNamed(name=cm._def_name)
            ),
            fact=tfact,
        )
    return wc.CtxWaitAllReqMembersItemChangeMemberObserve(watched=watched, after=after)


def encode_wait_all_early(arr: SignalArrival[Any]) -> wc.CtxWaitAllReqEarlyItem:
    if arr._is_end_request:
        return wc.CtxWaitAllReqEarlyItemEndRequest()
    sig = _declared_signal(arr._signal_cls, 'ctx.wait_all')
    return wc.CtxWaitAllReqEarlyItemDeclared(
        name=sig.name,
        match_key=wc.CtxWaitAllReqEarlyItemDeclaredMatchKey(declared=sig.match_key, key=arr._match_key),
    )


def _names_of(
    among: Sequence[Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any] | WorkflowDefinition] | None,
) -> list[str] | None:
    """The names of the definitions that a call can start, as it declares them; `None` for a call that declares none."""
    return None if among is None else [definition.name for definition in among]


def _inline_step_retry(task: Task[Any, Any, Any]) -> wc.CtxRunInlineStepReqConfigRetry:
    """The retry of an inline step: by the stored options of its task, none when the task has no policy."""
    options = stored_step_options_bytes(task._retry, task._timeout)
    if options is None:
        return wc.CtxRunInlineStepReqConfigRetryNoRetry()
    return wc.CtxRunInlineStepReqConfigRetryByTaskOptions(options=options)


def _database_step_retry(task: DatabaseStepTask[Any, Any, Any]) -> wc.CtxRunDatabaseStepReqConfigRetry:
    """The retry of a database step: by the stored options of its task, none when the task has no policy."""
    options = stored_step_options_bytes(task._retry, task._timeout)
    if options is None:
        return wc.CtxRunDatabaseStepReqConfigRetryNoRetry()
    return wc.CtxRunDatabaseStepReqConfigRetryByTaskOptions(options=options)


type _MemberCame = (
    wc.CtxWaitFirstAnsStepEnded | wc.CtxWaitFirstAnsSignalReceived | wc.CtxWaitFirstAnsEndRequested | wc.CtxWaitFirstAnsChanged
)
"""The answer of a wait whose member came before the time bound."""


def _time_reached(ans: wc.CtxWaitFirstAnsTimeReached) -> TimeReached:
    from perennial._context import TimeReached

    return TimeReached(reached_at=ans.reached_at)


def _refusal_of(call: str, raised: Exception) -> PerennialDefect:
    """The defect of `call`, a `ctx` call that `raised` ended. It names the call: a shared encoder names itself or another
    call, and a value of another type raises an exception of Python. Pure."""
    if not isinstance(raised, PerennialDefect):
        return PerennialDefect(call, f'{type(raised).__name__}: {exception_message(raised)}')
    # The subject of an item of a list goes on after the call: `ctx.start_steps, item 3`.
    if raised.subject == call or raised.subject.startswith(f'{call},'):
        return raised
    return PerennialDefect(call, raised.cause if raised.subject.startswith('ctx.') else str(raised))


def refused_call(engine: DurableContextEngine, call: str, raised: Exception) -> PerennialDefect:
    """The defect with which the `ctx` call `call` leaves when `raised` ended it: the end of the wake-up, also when the body
    catches it, so the run ends as if the body had not caught it. It names the call. When the wake-up had ended before,
    `raised` is the first error, and it stays as it is. Effects: the engine keeps the defect.

    `tools/gen_context_calls.py` puts the body of each method of a workflow context inside a `try` that raises this, so no part
    of a call can go around it. The suspend and an unreadable record are no `Exception`, and they pass."""
    if raised is engine.ended_by and isinstance(raised, PerennialDefect):
        return raised
    refused = _refusal_of(call, raised)
    engine.keep_refusal(refused)
    return refused


class DurableContextEngine:
    """Shared request-encoding and answer-decoding logic for `AsyncWorkflowContext` and `WorkflowContext`.

    A record of the run that does not read is the end of the wake-up, and so is a call that this library refuses before
    the core gets it (a step input that does not fit its declared type). Code of the app can take the exception (a helper
    that handles every exception, `asyncio.wait`), so the engine keeps the first one: each later call raises it again, and
    the end of the body answers it, whatever the body returned."""

    __slots__ = ('_core', '_wf_name', '_origin', '_root_origin', '_value_codec', '_ended_by')
    _core: _core.CoreDurableContext
    _wf_name: str
    _origin: Origin | None
    _root_origin: Origin | None
    _value_codec: ValueCodec | None
    _ended_by: _UnreadableRecord | PerennialDefect | None

    def __init__(
        self,
        core_ctx: _core.CoreDurableContext,
        wf_name: str,
        *,
        value_codec: ValueCodec | None = None,
    ) -> None:
        self._core = core_ctx
        self._wf_name = wf_name
        self._origin = None
        self._root_origin = None
        self._value_codec = value_codec
        self._ended_by = None

    @property
    def origin(self) -> Origin:
        if self._origin is None:
            self._origin = decode_origin_dict(self._core.origin)
        return self._origin

    @property
    def root_origin(self) -> Origin:
        if self._root_origin is None:
            self._root_origin = decode_origin_dict(self._core.root_origin)
        return self._root_origin

    @property
    def ended_by(self) -> _UnreadableRecord | PerennialDefect | None:
        """What ended this wake-up first: a record that did not read, or the refusal of a call. `None` while neither came."""
        return self._ended_by

    def require_open_wake_up(self) -> None:
        """The first step of each call. After the end of the wake-up, no call reaches the core."""
        if self._ended_by is not None:
            raise self._ended_by

    def reading[Read](self, read: Callable[[], Read]) -> Read:
        """What `read` gives. Keeps the first record that it cannot read, and raises its signal."""
        try:
            return read()
        except _UnreadableRecord as unreadable:
            self._keep_unreadable(unreadable)
            raise

    def _keep_unreadable(self, unreadable: _UnreadableRecord) -> None:
        """Keeps the first record that the body could not read, when nothing ended the wake-up before it."""
        self._ended_by = self._ended_by or unreadable

    def keep_refusal(self, refused: PerennialDefect) -> None:
        """Keeps the defect of a call that the core did not get, when nothing ended the wake-up before it."""
        self._ended_by = self._ended_by or refused

    # SAFETY: `value` is the caller's value of any type; `encoded_or_defect` refuses one that does not fit the declared type of `published`.
    def published_value(self, published: PublishedValue[Any], value: object) -> bytes:
        """The wire bytes of a value that the run publishes."""
        return encoded_or_defect(value, 'ctx.publish', 'the value', declared=published._value_type)

    # SAFETY: `value` is the caller's value of any type; `encode_reply_value` refuses one that does not fit the reply type of the signal.
    def reply_value(self, received: SignalReceived[Any], value: object) -> bytes:
        """The wire bytes of a reply to `received`."""
        return encode_reply_value(received, value)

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
        self.require_open_wake_up()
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
        self.require_open_wake_up()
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
            # The decode runs here and not through `reading`: no closure is made for each answer.
            try:
                decoded = decode_fn(ans_meta, ans_values)
            except _UnreadableRecord as unreadable:
                self._keep_unreadable(unreadable)
                raise
            return track_if_failed(decoded, tracked_name)
        refused = _handle_unanswered(ans_meta, ans_values, call=call, allow_invalid_call=invalid_as is not None)
        if invalid_as is None or not isinstance(refused, InvalidCall):
            raise PerennialDefect(
                f'ctx.{call.value}', f'the core refused the call with {type(refused).__name__}, which the call does not take'
            )
        # SAFETY: the call's `invalid_as` gives the outcome of the same call whose answer `Answer` is; the core refuses only the InvalidCall of that call.
        return cast('Answer', track_if_failed(invalid_as(refused), tracked_name))

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_run_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        start_by: StartBy | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
        among: Sequence[Task[Any, Any, Any]] | None,
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunStepReq(
            task_name=task.name,
            plain_input=encoded_step_input(input_val, 'ctx.run_step', 'the step input', declared=task._input_type),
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
            deadline=encode_step_deadline(start_by),
            among=_names_of(among),
        )
        return wc.encode_ctx_run_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_start_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        start_by: StartBy | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
        among: Sequence[Task[Any, Any, Any]] | None,
    ) -> tuple[bytes, bytes]:
        req = wc.CtxStartStepReq(
            task_name=task.name,
            plain_input=encoded_step_input(input_val, 'ctx.start_step', 'the step input', declared=task._input_type),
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
            deadline=encode_start_step_deadline(start_by),
            among=_names_of(among),
        )
        return wc.encode_ctx_start_step(req)

    # SAFETY: the items hold inputs of any type; `encoded_or_defect` refuses one that does not fit the input type of `task`.
    def encode_start_steps(
        self, task: Task[Any, Any, Any], items: Sequence[StepItem[Any]], among: Sequence[Task[Any, Any, Any]] | None
    ) -> list[tuple[bytes, bytes]]:
        """The calls that start `items` in their order, each with at most `BATCH_ITEM_MAXIMUM` of them. Every item is encoded
        here, before the first call: one that does not encode is a defect that starts no step. A list that the core refuses
        (empty, or too long) goes to it as it is."""
        # The key rule of the task, once for all items: an item makes the text of its key only when it has a key.
        key_rule = _step_key_rule(task._run_limit, 'ctx.start_steps')
        encoded = [
            wc.CtxStartStepsReqItemsItem(
                plain_input=encoded_step_input(item._input, 'ctx.start_steps', f'the input of item {index}', declared=task._input_type),
                priority_override=item._priority,
                limit_key=(
                    _step_key_of(key_rule, item._input, f'ctx.start_steps, item {index}')
                    if isinstance(key_rule, _KeyedByInputField)
                    else None
                ),
                end_hooks=_encode_hooks_for(
                    item._end_hooks,
                    wc.CtxRunStepReqEndHooksItemTask,
                    wc.CtxRunStepReqEndHooksItemWorkflowVersion,
                    wc.CtxRunStepReqEndHooksItemTaskDeadlineAfterEnd,
                    wc.CtxRunStepReqEndHooksItemTaskDeadlineNoDeadline,
                ),
                deadline=encode_step_deadline(item._start_by),
            )
            for index, item in enumerate(items)
        ]
        among_names = _names_of(among)
        starts = range(0, len(encoded), BATCH_ITEM_MAXIMUM) or range(1)
        return [
            wc.encode_ctx_start_steps(
                wc.CtxStartStepsReq(
                    task_name=task.name,
                    items=encoded[start : start + BATCH_ITEM_MAXIMUM],
                    items_after=max(0, len(encoded) - start - BATCH_ITEM_MAXIMUM),
                    among=among_names,
                )
            )
            for start in starts
        ]

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_run_inline_step(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        end_hooks: Sequence[EndHook],
        among: Sequence[Task[Any, Any, Any]] | None,
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunInlineStepReq(
            task_name=task.name,
            plain_input=encoded_step_input(input_val, 'ctx.run_inline_step', 'the step input', declared=task._input_type),
            config=wc.CtxRunInlineStepReqConfig(
                retry=_inline_step_retry(task),
                attempt_timeout=task._timeout,
            ),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunInlineStepReqEndHooksItemTask,
                wc.CtxRunInlineStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunInlineStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunInlineStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            among=_names_of(among),
        )
        return wc.encode_ctx_run_inline_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_run_database_step(
        self,
        task: DatabaseStepTask[Any, Any, Any],
        input_val: object,
        end_hooks: Sequence[EndHook],
        among: Sequence[DatabaseStepTask[Any, Any, Any]] | None,
    ) -> tuple[bytes, bytes]:
        req = wc.CtxRunDatabaseStepReq(
            task_name=task.name,
            plain_input=encoded_step_input(input_val, 'ctx.run_database_step', 'the step input', declared=task._input_type),
            config=wc.CtxRunDatabaseStepReqConfig(
                retry=_database_step_retry(task),
                step_timeout=task._timeout,
            ),
            end_hooks=_encode_hooks_for(
                end_hooks,
                wc.CtxRunDatabaseStepReqEndHooksItemTask,
                wc.CtxRunDatabaseStepReqEndHooksItemWorkflowVersion,
                wc.CtxRunDatabaseStepReqEndHooksItemTaskDeadlineAfterEnd,
                wc.CtxRunDatabaseStepReqEndHooksItemTaskDeadlineNoDeadline,
            ),
            among=_names_of(among),
        )
        return wc.encode_ctx_run_database_step(req)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_run_child(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        deadline: timedelta | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
        among: Sequence[WorkflowDefinition] | None,
    ) -> tuple[bytes, bytes]:
        dl: wc.CtxRunChildReqDeadline = (
            wc.CtxRunChildReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxRunChildReqDeadlineAfterDue(duration=deadline)
        )
        req = wc.CtxRunChildReq(
            workflow_name=workflow.name,
            version=workflow.version,
            plain_input=encoded_step_input(input_val, 'ctx.run_child', 'the step input', declared=workflow._input_type),
            priority_override=priority,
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
            among=_names_of(among),
        )
        return wc.encode_ctx_run_child(req)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_start_child(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None,
        priority: int | None,
        end_hooks: Sequence[EndHook],
        among: Sequence[WorkflowDefinition] | None,
    ) -> tuple[bytes, bytes]:
        dl: wc.CtxStartChildReqDeadline = (
            wc.CtxStartChildReqDeadlineOfVersion()
            if deadline is None
            else wc.CtxStartChildReqDeadlineAfterDue(duration=deadline)
        )
        req = wc.CtxStartChildReq(
            workflow_name=workflow.name,
            version=workflow.version,
            plain_input=encoded_step_input(input_val, 'ctx.start_child', 'the step input', declared=workflow._input_type),
            priority_override=priority,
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
            among=_names_of(among),
        )
        return wc.encode_ctx_start_child(req)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_send(
        self,
        task: Task[Any, Any, Any],
        input_val: object,
        key: Once | None,
        start_by: StartBy | None,
        delay: timedelta | datetime | None,
        priority: int | None,
        retention: Retention | None,
        queue: Queue | None,
    ) -> tuple[bytes, bytes] | InvalidCall:
        plain_input = _encoded(input_val, CallName.SEND, 'input', declared=task._input_type)
        if isinstance(plain_input, InvalidCall):
            return plain_input
        refused = send_times_refused(CallName.SEND, delay, start_by) or _key_refused(CallName.SEND, key)
        if refused is not None:
            return refused
        due: wc.CtxSendReqDue
        if delay is None:
            due = wc.CtxSendReqDueImmediate()
        elif isinstance(delay, timedelta):
            due = wc.CtxSendReqDueAfterDelay(delay=delay)
        else:
            due = wc.CtxSendReqDueAt(instant=delay)
        dl: wc.CtxSendReqDeadline | None = None
        if start_by is not None:
            scope: Literal['BEFORE_FIRST_ATTEMPT', 'BEFORE_EVERY_ATTEMPT'] = (
                'BEFORE_FIRST_ATTEMPT' if bounds_first_attempt_only(start_by) else 'BEFORE_EVERY_ATTEMPT'
            )
            dl = (
                wc.CtxSendReqDeadlineAfterDue(duration=start_by._time, scope=scope)
                if isinstance(start_by._time, timedelta)
                else wc.CtxSendReqDeadlineAt(instant=start_by._time, scope=scope)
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
        queue_of_the_run = task._execution.queue if queue is None else queue
        req = wc.CtxSendReq(
            task_run_id=None,
            task_name=task.name,
            queue_override=queue.name if queue is not None else None,
            priority_override=priority,
            queue_priority=queue_of_the_run._priority,
            max_attempts=1 if task._retry._kind == 'NONE' else task._retry._max_attempts,
            retention=encode_opt_ctx_retention(retention, wc.CtxSendReqRetentionDays, wc.CtxSendReqRetentionForever),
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
        keyed: Literal[False],
    ) -> RecordedSendOutcome[TaskRunRef[In, T, E]]: ...

    @overload
    def decode_send_answer[In, T, E](
        self,
        ans: wc.CtxSendAns,
        task: Task[In, T, E],
        *,
        keyed: Literal[True],
    ) -> RecordedKeyedSendOutcome[TaskRunRef[In, T, E]]: ...

    def decode_send_answer[In, T, E](
        self,
        ans: wc.CtxSendAns,
        task: Task[In, T, E],
        *,
        keyed: bool,
    ) -> RecordedSendOutcome[TaskRunRef[In, T, E]] | RecordedKeyedSendOutcome[TaskRunRef[In, T, E]]:
        """`Sent`, `AlreadySent`, `KeyConflict` or `NotSent` of `ctx.send` and `ctx.send_keyed`."""

        def ref_of(uid: uuid.UUID) -> TaskRunRef[In, T, E]:
            return task.ref(TaskRunId._from_uuid(uid))

        match ans:
            case wc.CtxSendAnsSent(task_run_id=uid):
                return Sent(ref_of(uid))
            case wc.CtxSendAnsKeyReplayed(task_run_id=uid):
                run = ref_of(uid)
                return keyed_sent(run, replayed=True) if keyed else unkeyed_sent(run, replayed=True)
            case wc.CtxSendAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxSendAnsRefusedRefusalKeyConflict(existing_run_id=eid):
                        if not keyed:
                            raise PerennialDefect('ctx.send', 'core fact broken: an unkeyed send answered a key conflict')
                        return KeyConflict(ref_of(eid))
                    case wc.CtxSendAnsRefusedRefusalRunLimitFull(max_open=max_open):
                        return NotSent(_run_limit_full(task._run_limit, max_open, _subject(CallName.SEND)))
                    case wc.CtxSendAnsRefusedRefusalInvalidCall(code=code, field=field, cause=c):
                        invalid = _make_invalid(CallName.SEND, code, field, c)
                        if keyed:
                            # SAFETY: the core's refused-argument answer of a keyed send carries a code of `RecordedKeyedSendInvalid`.
                            return NotSent(cast('InvalidCall[RecordedKeyedSendInvalid]', invalid))
                        # SAFETY: the core's refused-argument answer of an unkeyed send carries a code of `RecordedSendInvalid`.
                        return NotSent(cast('InvalidCall[RecordedSendInvalid]', invalid))
                    case _:
                        assert_never(ref)
            case _:
                assert_never(ans)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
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
        plain_input = _encoded(input_val, CallName.START, 'input', declared=workflow._input_type)
        if isinstance(plain_input, InvalidCall):
            return plain_input
        refused = start_times_refused(CallName.START, delay, deadline) or _key_refused(CallName.START, key)
        if refused is not None:
            return refused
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
            retention=encode_opt_ctx_retention(retention, wc.CtxStartReqRetentionDays, wc.CtxStartReqRetentionForever),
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
        self, ans: wc.CtxStartAns, workflow: WorkflowDefinition, *, keyed: bool
    ) -> Started | AlreadyStarted | KeyConflict[AnyWorkflowRunRef] | NotStarted:
        """`Started`, `AlreadyStarted`, `KeyConflict` or `NotStarted` of `ctx.start` and `ctx.start_keyed`."""

        def ref_of(uid: uuid.UUID) -> AnyWorkflowRunRef:
            return workflow.ref(WorkflowRunId._from_uuid(uid))

        match ans:
            case wc.CtxStartAnsStarted(workflow_run_id=uid):
                return Started(ref_of(uid))
            case wc.CtxStartAnsKeyReplayed(workflow_run_id=uid):
                run = ref_of(uid)
                return keyed_started(run, replayed=True) if keyed else unkeyed_started(run, replayed=True)
            case wc.CtxStartAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxStartAnsRefusedRefusalKeyConflict(existing_run_id=eid):
                        return KeyConflict(ref_of(eid))
                    case wc.CtxStartAnsRefusedRefusalRunLimitFull(max_open=max_open):
                        return NotStarted(
                            _run_limit_full(workflow._run_limit, max_open, _subject(CallName.START))
                        )
                    case wc.CtxStartAnsRefusedRefusalInvalidCall(code=code, field=field, cause=c):
                        return NotStarted(_make_invalid(CallName.START, code, field, c))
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
        sig_name = signal_name_of(type(payload))
        if sig_name is None:
            return _signal_not_declared(CallName.SIGNAL)
        refused_match_key = text_refusal(CallName.SIGNAL, 'match_key', match_key)
        if refused_match_key is not None:
            return refused_match_key
        refused_dedup_key = text_refusal(CallName.SIGNAL, 'dedup_key', dedup_key)
        if refused_dedup_key is not None:
            return refused_dedup_key
        raw_payload = _encoded(
            payload, CallName.SIGNAL, 'payload', InvalidCallCode.PAYLOAD_REFUSED, declared=type(payload)
        )
        if isinstance(raw_payload, InvalidCall):
            return raw_payload
        dk: wc.CtxSignalReqDedup = (
            wc.CtxSignalReqDedupByRequestId() if dedup_key is None else wc.CtxSignalReqDedupByKey(key=dedup_key)
        )
        return _SignalRequestParts(
            target=wc.CtxSignalReqTarget(
                workflow_run_id=run.id._uuid,
                retention=wc.CtxSignalReqTargetRetentionNotKnown(),
            ),
            expected=wc.CtxSignalReqExpected(
                definition=(
                    wc.CtxSignalReqExpectedDefinitionNamed(name=run._workflow_name)
                    if run._workflow_name
                    else wc.CtxSignalReqExpectedDefinitionNotKnown()
                ),
                form=form_of_ref(run),
            ),
            signal_name=sig_name,
            payload=raw_payload,
            match_key=wc.CtxSignalReqMatchKey(declared=signal_match_key_rule_of(type(payload)), key=match_key),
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
                match inner:
                    case wc.CtxSignalAnsAcceptedAnswerAccepted() | wc.CtxSignalAnsAcceptedAnswerAlreadyApplied():
                        delivery = SignalDelivery(inner.delivery)
                        buffered: int | None = inner.buffered
                    case wc.CtxSignalAnsAcceptedAnswerDuplicate():
                        delivery = SignalDelivery.DUPLICATE
                        buffered = None
                    case _:
                        assert_never(inner)
                return Signaled(
                    _signal_sent_of(run.id, delivery, buffered, inner.signal_seq, reply_tp, sent_meta)
                )
            case wc.CtxSignalAnsRefused(refusal=ref):
                return NotSignaled(_decode_ctx_signal_refusal(ref, CallName.SIGNAL))
            case _:
                assert_never(ans)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def encode_signal_or_start(
        self,
        workflow: WorkflowDefinition,
        input_val: object,
        payload: Signal[Any],
        key: Once,
        match_key: str | None,
        dedup_key: str | None,
    ) -> tuple[bytes, bytes] | InvalidCall:
        sig_name = signal_name_of(type(payload))
        if sig_name is None:
            return _signal_not_declared(CallName.SIGNAL_OR_START)
        refused_key = _key_refused(CallName.SIGNAL_OR_START, key)
        if refused_key is not None:
            return refused_key
        refused_match_key = text_refusal(CallName.SIGNAL_OR_START, 'match_key', match_key)
        if refused_match_key is not None:
            return refused_match_key
        refused_dedup_key = text_refusal(CallName.SIGNAL_OR_START, 'dedup_key', dedup_key)
        if refused_dedup_key is not None:
            return refused_dedup_key
        plain_input = _encoded(input_val, CallName.SIGNAL_OR_START, 'input', declared=workflow._input_type)
        if isinstance(plain_input, InvalidCall):
            return plain_input
        raw_payload = _encoded(
            payload, CallName.SIGNAL_OR_START, 'payload', InvalidCallCode.PAYLOAD_REFUSED, declared=type(payload)
        )
        if isinstance(raw_payload, InvalidCall):
            return raw_payload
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
        dk: wc.CtxSignalOrStartReqDedup = (
            wc.CtxSignalOrStartReqDedupByRequestId()
            if dedup_key is None
            else wc.CtxSignalOrStartReqDedupByKey(key=dedup_key)
        )
        req = wc.CtxSignalOrStartReq(
            start=wc.CtxSignalOrStartReqStart(
                workflow_run_id=None,
                workflow_name=workflow.name,
                version=workflow.version,
                priority_override=None,
                retention=None,
                plain_input=plain_input,
                due=wc.CtxSignalOrStartReqStartDueImmediate(),
                deadline=wc.CtxSignalOrStartReqStartDeadlineOfVersion(),
                once=wc.CtxSignalOrStartReqStartOnce(key=key._key, keep=keep),
                run_limit=run_limit,
                trace=context_trace_of(wc.CtxSignalOrStartReqStartTrace),
                started_at=None,
            ),
            signal_name=sig_name,
            payload=raw_payload,
            match_key=wc.CtxSignalOrStartReqMatchKey(declared=signal_match_key_rule_of(type(payload)), key=match_key),
            dedup=dk,
        )
        return wc.encode_ctx_signal_or_start(req)

    def decode_signal_or_start_answer(
        self,
        ans: wc.CtxSignalOrStartAns,
        workflow: WorkflowDefinition,
        payload: Signal[Any],
    ) -> StartedWithSignal | SignaledOpenRun | NotSignaledOrStarted:
        """`StartedWithSignal`, `SignaledOpenRun` or `NotSignaledOrStarted` of `ctx.signal_or_start`."""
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
                match inner:
                    case (
                        wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAccepted()
                        | wc.CtxSignalOrStartAnsSignaledOpenRunAnswerAlreadyApplied()
                    ):
                        deliv_enum = SignalDelivery(inner.delivery)
                        buf_val: int | None = inner.buffered
                    case wc.CtxSignalOrStartAnsSignaledOpenRunAnswerDuplicate():
                        deliv_enum = SignalDelivery.DUPLICATE
                        buf_val = None
                    case _:
                        assert_never(inner)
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
            case (
                wc.CtxReadOtherRunAnsWorkflowPublished()
                | wc.CtxReadOtherRunAnsTaskPublished()
                | wc.CtxReadOtherRunAnsNotPublished()
            ):
                raise PerennialDefect('ctx.state', f'unexpected state read answer {type(ans).__name__}')
            case _:
                assert_never(ans)

    def decode_read_published_answer[V](
        self,
        ans: wc.CtxReadOtherRunAns,
        published: PublishedValue[V],
        run: TaskRunRef[object, object, object] | AnyWorkflowRunRef,
    ) -> RecordedPublishedReadOutcome[V]:
        from perennial._app import CodecRole

        match ans:
            case wc.CtxReadOtherRunAnsWorkflowPublished(stored_value=raw, codec_role=stored_role, codec_root=root_uid):
                role = CodecRole(stored_role)
                root: CodecRoot = WorkflowRunId._from_uuid(root_uid)
            case wc.CtxReadOtherRunAnsTaskPublished(stored_value=raw, codec_root=task_root):
                role = CodecRole.PUBLISHED_VALUE
                root = _codec_root_of_task(task_root, CallName.PUBLISHED)
            case wc.CtxReadOtherRunAnsNotPublished():
                return NotPublishedYet()
            case wc.CtxReadOtherRunAnsRefused(refusal=r):
                # SAFETY: a read of another run refused with one of the `_ReadTarget` reasons of the recorded published outcome.
                return cast(
                    'RecordedPublishedReadOutcome[V]',
                    NotRead(_decode_read_refusal(r, _name_kind_of_run(run), CallName.PUBLISHED)),
                )
            case wc.CtxReadOtherRunAnsWorkflowState() | wc.CtxReadOtherRunAnsTaskState():
                raise PerennialDefect('ctx.published', f'unexpected published read answer {type(ans).__name__}')
            case _:
                assert_never(ans)
        plain = _unwrap_stored_bytes(
            raw,
            role=role,
            root=root,
            value_codec=self._value_codec,
            call=CallName.PUBLISHED,
            record='RECORDED_CALL',
        )
        if isinstance(plain, ValueErased):
            return NotRead(plain)
        value = _decoded_or_unreadable(
            decode_bytes(plain, published._value_type),
            'RECORDED_CALL',
            published._value_type,
            'the published value of a run does not decode into its declared type',
        )
        # SAFETY: the stored value decoded with the declared value type of `published`.
        return Published(cast('V', value))

    def decode_wait_first_answer(self, ans: wc.CtxWaitFirstAns, members: Sequence[Named[Any, Any]]) -> object:
        """`First(name, answer)` for the member that came first, or `TimeReached`."""
        if isinstance(ans, wc.CtxWaitFirstAnsTimeReached):
            return _time_reached(ans)
        first = _member_at(members, ans.member)
        return First(first._name, self._answer_of_member(ans, [named._member for named in members]))

    def decode_wait_first_list_answer(self, ans: wc.CtxWaitFirstAns, members: Sequence[WaitMember[Any]]) -> object:
        """`FirstOfList(index, answer)` for the member that came first, or `TimeReached`."""
        if isinstance(ans, wc.CtxWaitFirstAnsTimeReached):
            return _time_reached(ans)
        _ = _member_at(members, ans.member)
        return FirstOfList(ans.member, self._answer_of_member(ans, members))

    def decode_wait_answer(self, ans: wc.CtxWaitFirstAns, member: WaitMember[Any]) -> object:
        """The answer of `member`, or `TimeReached`."""
        if isinstance(ans, wc.CtxWaitFirstAnsTimeReached):
            return _time_reached(ans)
        return self._answer_of_member(ans, (member,))

    def _answer_of_member(self, ans: _MemberCame, members: Sequence[WaitMember[Any]]) -> object:
        """The answer of the member that came first."""
        from perennial._context import EndRequested, SignalReceived

        match ans:
            case wc.CtxWaitFirstAnsStepEnded(member=idx, outcome=out):
                pending = _pending_member(_member_at(members, idx))
                forget_refused_start(pending)
                return _decode_wait_step_outcome(out, ok_type=pending._ok_type, error_map=pending._error_map)
            case wc.CtxWaitFirstAnsSignalReceived(member=idx, signal=sig):
                arr = _signal_arrival_member(_member_at(members, idx))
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
            case wc.CtxWaitFirstAnsEndRequested(requested=req):
                return EndRequested._create(
                    requested_at=req.requested_at,
                    window_ends_at=req.window_ends_at,
                    reason=req.reason,
                    command_id=req.command_id,
                )
            case wc.CtxWaitFirstAnsChanged(member=idx, answer=ch_ans):
                return _decode_change_answer(ch_ans, _member_at(members, idx), value_codec=self._value_codec)
            case _:
                assert_never(ans)

    def decode_wait_all_answer(
        self,
        ans: wc.CtxWaitAllAns,
        members: Sequence[WaitMember[Any]],
        early: Sequence[SignalArrival[Any]],
    ) -> object:
        from perennial._context import EndRequested, SignalReceived, TimeReached

        match ans:
            case wc.CtxWaitAllAnsTimeReached(reached_at=at):
                return TimeReached(reached_at=at)
            case wc.CtxWaitAllAnsEarlySignal(member=idx, signal=sig):
                arr = _member_at(early, idx)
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
                if len(items) != len(members):
                    raise PerennialDefect('ctx.wait', f'the core answered {len(items)} members, and the wait has {len(members)}')
                results: list[object] = []
                for m, item in zip(members, items, strict=True):
                    match item:
                        case wc.CtxWaitAllAnsAllEndedMembersItemStep(outcome=outcome):
                            pending = _pending_member(m)
                            forget_refused_start(pending)
                            results.append(
                                _decode_wait_step_outcome(outcome, ok_type=pending._ok_type, error_map=pending._error_map)
                            )
                        case wc.CtxWaitAllAnsAllEndedMembersItemChange(answer=answer):
                            results.append(_decode_change_answer(answer, m, value_codec=self._value_codec))
                        case _:
                            assert_never(item)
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
        call: Literal[
            CallName.PAUSE_WORKFLOW_RUN,
            CallName.RESUME_WORKFLOW_RUN,
            CallName.FAIL_WORKFLOW_RUN,
            CallName.CANCEL_RUN,
        ],
        *,
        target_run: WorkflowRunId | None = None,
    ) -> RecordedWorkflowCommandOutcome: ...

    def decode_command_wf_answer(
        self, ans: wc.CtxCommandWorkflowRunAns, call: CallName, *, target_run: WorkflowRunId | None = None
    ) -> RecordedWorkflowCommandOutcome | RecordedUnblockOutcome:
        """`Applied`, `AlreadyInTargetState` or `NotApplied` of a workflow command that moves no version."""
        match ans:
            case wc.CtxCommandWorkflowRunAnsAnswered(answer=inner):
                match inner:
                    case (
                        wc.CtxCommandWorkflowRunAnsAnsweredAnswerApplied(applied_at=at)
                        | wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyApplied(applied_at=at)
                    ):
                        return Applied(applied_at=at)
                    case wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyInTargetState():
                        return AlreadyInTargetState()
                    case wc.CtxCommandWorkflowRunAnsAnsweredAnswerVersionMoveRecorded():
                        raise PerennialDefect(
                            f'ctx.{call.value}', 'core fact broken: a command that moves no version answered a version move'
                        )
                    case _:
                        assert_never(inner)
            case wc.CtxCommandWorkflowRunAnsAbsent() | wc.CtxCommandWorkflowRunAnsRefused():
                # SAFETY: the core refusal profile of the workflow command names only its recorded command reasons.
                return cast(
                    'RecordedWorkflowCommandOutcome | RecordedUnblockOutcome', _not_applied_command(ans, call, target_run)
                )
            case _:
                assert_never(ans)

    def decode_move_to_version_answer(
        self, ans: wc.CtxCommandWorkflowRunAns, version: int
    ) -> RecordedVersionMoveOutcome:
        """`VersionMoveRecorded` or `NotApplied` of `ctx.move_to_version`. A move to the version that the run holds, or
        that an earlier move recorded, answers the version that the caller named, as the call of the app does."""
        match ans:
            case wc.CtxCommandWorkflowRunAnsAnswered(answer=inner):
                match inner:
                    case wc.CtxCommandWorkflowRunAnsAnsweredAnswerVersionMoveRecorded(version=recorded):
                        return VersionMoveRecorded(version=recorded)
                    case (
                        wc.CtxCommandWorkflowRunAnsAnsweredAnswerApplied()
                        | wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyApplied()
                        | wc.CtxCommandWorkflowRunAnsAnsweredAnswerAlreadyInTargetState()
                    ):
                        return VersionMoveRecorded(version=version)
                    case _:
                        assert_never(inner)
            case wc.CtxCommandWorkflowRunAnsAbsent() | wc.CtxCommandWorkflowRunAnsRefused():
                # SAFETY: the core refusal profile of a version move names only the reasons of its recorded outcome.
                return cast(
                    'RecordedVersionMoveOutcome', _not_applied_command(ans, CallName.MOVE_WORKFLOW_TO_VERSION, None)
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
            case wc.CtxCancelTaskRunAnsRunOfAnotherDefinition(found=found):
                return NotApplied(
                    RunOfAnotherDefinition(
                        found=NamedTarget(kind=NameKind.TASK, name=found), subject=subj, detail='another definition'
                    )
                )
            case wc.CtxCancelTaskRunAnsAbsent(reason=reason):
                return NotApplied(_decode_absent_reason(reason, CallName.CANCEL_RUN))
            case _:
                assert_never(ans)

    def decode_request_end_answer(self, ans: wc.CtxRequestEndAns) -> RecordedRequestEndOutcome:
        """`EndRequestRecorded`, `EarlierEndRequestKept` or `NotApplied` of `ctx.request_end`."""
        subj = _subject(CallName.REQUEST_WORKFLOW_END)
        match ans:
            case wc.CtxRequestEndAnsAnswered(answer=inner):
                match inner:
                    case (
                        wc.CtxRequestEndAnsAnsweredAnswerRecorded(window_ends_at=at)
                        | wc.CtxRequestEndAnsAnsweredAnswerAlreadyApplied(window_ends_at=at)
                    ):
                        # `AlreadyApplied` is the row that this same command wrote.
                        return EndRequestRecorded(window_ends_at=at)
                    case wc.CtxRequestEndAnsAnsweredAnswerAlreadyRequested(window_ends_at=at):
                        return EarlierEndRequestKept(window_ends_at=at)
                    case _:
                        assert_never(inner)
            case wc.CtxRequestEndAnsAbsent(reason=r):
                # SAFETY: an absent end-request target is one of the `_CommandTarget` reasons of the recorded request-end outcome.
                return cast(
                    'RecordedRequestEndOutcome',
                    NotApplied(_decode_absent_reason(r, CallName.REQUEST_WORKFLOW_END)),
                )
            case wc.CtxRequestEndAnsRefused(refusal=ref):
                match ref:
                    case wc.CtxRequestEndAnsRefusedRefusalRunOfAnotherDefinition(found=found):
                        return NotApplied(
                            RunOfAnotherDefinition(
                                found=NamedTarget(kind=NameKind.WORKFLOW, name=found), subject=subj, detail='another definition'
                            )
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
        self.require_open_wake_up()
        answered, ans_meta, ans_values = self._core.segment_steps_left()
        if not answered:
            _handle_unanswered(ans_meta, ans_values, call=CallName.START)
        return wc.decode_ctx_segment_steps_left_answer(ans_meta, ans_values)

    # SAFETY: `input_val` is the caller's input of any type; `encoded_or_defect` or `_encoded` refuses a value that does not fit its declared type before the request is built.
    def new_segment(
        self, workflow: DurableFunction[Any, Any, Any], input_val: object
    ) -> Ok[NewSegment] | Err[NewSegmentWithOpenSteps] | Err[InvalidCall[RecordedValueInvalid]]:
        from perennial._context import NewSegment

        if workflow.name != self._wf_name:
            raise PerennialDefect(
                'ctx.new_segment',
                f'new_segment names the workflow `{workflow.name}`; a segment continues the workflow `{self._wf_name}` only',
            )
        carry = _carried_input(input_val, workflow._input_type)
        meta, values = wc.encode_ctx_new_segment(
            wc.CtxNewSegmentReq(carry=carry, target_workflow=workflow.name, target_version=workflow.version)
        )
        self.require_open_wake_up()
        answered, ans_meta, ans_values = self._core.new_segment(meta, values)
        if not answered:
            res = _handle_unanswered(ans_meta, ans_values, call=CallName.START, allow_new_segment_refusal=True)
            if isinstance(res, NewSegmentWithOpenSteps):
                return Err(res)
            # SAFETY: with `allow_new_segment_refusal` the one other refusal is an input over the limit (`VALUE_TOO_LARGE`).
            return Err(cast('InvalidCall[RecordedValueInvalid]', res))
        ans = wc.decode_ctx_new_segment_answer(ans_meta, ans_values)
        match ans:
            case wc.CtxNewSegmentAnsNewSegment(carry=recorded, target_version=version):
                return Ok(NewSegment(_carry=recorded, _target_version=workflow.version if version is None else version))
            case (
                wc.CtxNewSegmentAnsCompleted()
                | wc.CtxNewSegmentAnsFailed()
                | wc.CtxNewSegmentAnsYield()
                | wc.CtxNewSegmentAnsCancelledByEndRequest()
            ):
                raise PerennialDefect('ctx.new_segment', f'the core answered with {type(ans).__name__}, which the call does not take')
            case _:
                assert_never(ans)


# SAFETY: `value` is the input that the caller gives to its next segment, and `declared` is a type expression; the codec checks both.
def _carried_input(value: object, declared: object) -> wc.CtxNewSegmentReqCarry:
    """The input of the next segment as its request carries it. A run that an end hook started carries the input of the hook on
    as it was stored. For a value whose JSON is above the largest stored value the request says only that, and the core refuses
    the call as `VALUE_TOO_LARGE`. Every other input that does not fit `declared` is a defect."""
    stored = stored_text_of_hook_input(value)
    if stored is None:
        encoded = encode_as_declared(value, declared)
        if isinstance(encoded, Ok):
            return wc.CtxNewSegmentReqCarryJson(value=encoded.value)
        if isinstance(encoded.error, AboveStoredMaximum):
            return wc.CtxNewSegmentReqCarryAboveStoredMaximum()
        raise PerennialDefect('ctx.new_segment', f'the carried input cannot be encoded: {encoded.error.message}')
    read = decode_bytes(stored, declared)
    if isinstance(read, Err):
        raise PerennialDefect('ctx.new_segment', f'the carried input does not fit the input type: {read.error.message}')
    return wc.CtxNewSegmentReqCarryJson(value=stored)


class _SentReceiverMeta(Protocol):
    """The receiver record of the `sent` metadata that each signal answer of the core carries."""

    @property
    def retention(self) -> object: ...

    @property
    def retention_class_id(self) -> int: ...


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
    waiting_in_buffer: int | None,
    signal_seq: int,
    reply_tp: object,
    sent_meta: _SentMeta,
) -> SignalSent | SignalAwaitingReply[Any]:
    """The `SignalSent` of a signal, or its `SignalAwaitingReply` when the signal declares a reply type."""
    retention = decode_ctx_retention(sent_meta.receiver.retention)
    class_id = sent_meta.receiver.retention_class_id
    dedup = sent_meta.dedup_digest
    buffered = buffered_count_of(delivery, waiting_in_buffer)
    if is_never_type(reply_tp):
        return SignalSent(run, delivery, buffered, signal_seq, class_id, dedup, retention=retention)
    return SignalAwaitingReply[Any](run, delivery, buffered, signal_seq, reply_tp, class_id, dedup, retention=retention)


def _name_kind_of_run(run: TaskRunRef[object, object, object] | AnyWorkflowRunRef) -> NameKind:
    """The kind of the definition that the ref of `run` names."""
    return NameKind.TASK if isinstance(run, TaskRunRef) else NameKind.WORKFLOW


def _decode_read_refusal(ref: wc.CtxReadOtherRunAnsRefusedRefusal, kind: NameKind, call: CallName) -> RunOfAnotherDefinition | RunNotFound | RunNotFoundMayStillCommit | RunDroppedByRetention | RunDroppedOutsideRetention:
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
        case wc.CtxReadOtherRunAnsRefusedRefusalRunDroppedOutsideRetention():
            return RunDroppedOutsideRetention(subject=subj, detail='RUN_DROPPED_OUTSIDE_RETENTION')
        case _:
            assert_never(ref)


def _decode_ctx_signal_refusal(ref: wc.CtxSignalAnsRefusedRefusal, call: CallName) -> RunNotFound | RunDroppedByRetention | RunDroppedOutsideRetention | RunNotFoundMayStillCommit | SignalRefusedWorkflowRunEnding | RunAlreadyEnded | RunOfAnotherDefinition | InvalidCall | SignalBufferFull | SignalDedupKeyConflict:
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
            return _make_invalid(
                call, InvalidCallCode.SIGNAL_NOT_DECLARED.value, 'payload', 'the target workflow does not declare the signal'
            )
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalBufferFull(buffer_limit=bl):
            return SignalBufferFull(buffer_limit=bl, subject=subj, detail='signal buffer full')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalDedupKeyConflict(first_sent_at=at):
            return SignalDedupKeyConflict(first_sent_at=at, subject=subj, detail='signal dedup key conflict')
        case wc.CtxSignalAnsRefusedRefusalSignalRefusalPayloadOverLimit(stored_bytes=stored, limit_bytes=limit):
            return _make_invalid(call, InvalidCallCode.VALUE_TOO_LARGE.value, 'payload', _payload_over_limit(stored, limit))
        case _:
            assert_never(sig)


def _payload_over_limit(stored_bytes: int, limit_bytes: int) -> str:
    return f'the signal payload of {stored_bytes} bytes is over the limit of {limit_bytes}'


def _signal_refusal_of_open_run(
    sig: wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusal, subj: ReasonSubject
) -> SignalBufferFull | SignalDedupKeyConflict | InvalidCall:
    """The reason of a `ctx.signal_or_start` whose signal the open run of the key refused. The run of the key is open and
    of the workflow of the call, so a refusal for an ending run, an ended run or a run of another definition is a defect:
    the core answers these with the `KeyRun...` reasons."""
    match sig:
        case wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalBufferFull(buffer_limit=limit):
            return SignalBufferFull(buffer_limit=limit, subject=subj, detail='buffer full')
        case wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalDedupKeyConflict(first_sent_at=at):
            return SignalDedupKeyConflict(first_sent_at=at, subject=subj, detail='dedup conflict')
        case wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalNotDeclared():
            return _make_invalid(
                subj.call,
                InvalidCallCode.SIGNAL_NOT_DECLARED.value,
                'payload',
                'the target workflow does not declare the signal',
            )
        case wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalPayloadOverLimit(stored_bytes=stored, limit_bytes=limit):
            return _make_invalid(
                subj.call, InvalidCallCode.VALUE_TOO_LARGE.value, 'payload', _payload_over_limit(stored, limit)
            )
        case (
            wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalRunEnding()
            | wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalRunEnded()
            | wc.CtxSignalOrStartAnsRefusedRefusalSignalRefusalRunOfAnotherDefinition()
        ):
            raise PerennialDefect(
                'ctx.signal_or_start',
                f'core fact broken: the open run of the key refused the signal with {type(sig).__name__.rpartition("Refusal")[-1]}',
            )
        case _:
            assert_never(sig)


def _decode_ctx_sos_refusal(ref: wc.CtxSignalOrStartAnsRefusedRefusal, workflow: WorkflowDefinition) -> NotSignaledOrStarted:
    """`NotSignaledOrStarted` of a `ctx.signal_or_start` that the core refused."""
    subj = _subject(CallName.SIGNAL_OR_START)
    match ref:
        case wc.CtxSignalOrStartAnsRefusedRefusalKeyRunEnding(workflow_run_id=wid):
            return NotSignaledOrStarted(KeyRunEnding(run_id=WorkflowRunId._from_uuid(wid), subject=subj, detail='key run ending'))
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
            return NotSignaledOrStarted(_signal_refusal_of_open_run(sig, subj))
        case wc.CtxSignalOrStartAnsRefusedRefusalStart(refusal=st):
            match st:
                case wc.CtxSignalOrStartAnsRefusedRefusalStartRefusalRunLimitFull(max_open=max_open):
                    return NotSignaledOrStarted(_run_limit_full(workflow._run_limit, max_open, subj))
                case wc.CtxSignalOrStartAnsRefusedRefusalStartRefusalInvalidCall(code=code, field=field, cause=cause):
                    return NotSignaledOrStarted(_make_invalid(CallName.SIGNAL_OR_START, code, field, cause))
                case _:
                    assert_never(st)
        case _:
            assert_never(ref)


def _not_applied_command(
    ans: wc.CtxCommandWorkflowRunAnsAbsent | wc.CtxCommandWorkflowRunAnsRefused,
    call: CallName,
    target_run: WorkflowRunId | None,
) -> NotApplied:
    """`NotApplied` of a workflow command whose run is absent, or that the core refused."""
    match ans:
        case wc.CtxCommandWorkflowRunAnsAbsent(reason=reason):
            return NotApplied(_decode_absent_reason(reason, call))
        case wc.CtxCommandWorkflowRunAnsRefused(refusal=refusal):
            return NotApplied(_decode_ctx_cmd_wf_refusal(refusal, _subject(call), target_run))
        case _:
            assert_never(ans)


def _decode_ctx_cmd_wf_refusal(
    ref: wc.CtxCommandWorkflowRunAnsRefusedRefusal,
    subj: ReasonSubject,
    target_run: WorkflowRunId | None = None,
) -> CommandNotAllowedInState | RunAlreadyEnded | NotQuarantined | QuarantineNotCurrent | CommandOnOwnRun | RunDroppedByRetention | RunOfAnotherDefinition | DeployError[DeployCode] | VersionMoveChangesRunLimit | VersionMoveDropsBufferedSignal:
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
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalRunOfAnotherDefinition(found=found):
            return RunOfAnotherDefinition(found=NamedTarget(kind=NameKind.WORKFLOW, name=found), subject=subj, detail='another definition')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionNotRegistered(version=v):
            return DeployError(code=DeployCode.WORKFLOW_VERSION_NOT_REGISTERED, subject=subj, detail=f'version {v} is not registered: start a worker that has it, then make the same call')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveChangesRunLimit():
            return VersionMoveChangesRunLimit(subject=subj, detail='version move changes run limit')
        case wc.CtxCommandWorkflowRunAnsRefusedRefusalVersionMoveDropsBufferedSignal(signal=sig):
            return VersionMoveDropsBufferedSignal(signal=sig, subject=subj, detail=f'drops buffered signal {sig}')
        case _:
            assert_never(ref)


type _RecordedOutcome = wc.CtxRecordBeginAnsRecordedOutcome | wc.CtxRecordFinishAns


# SAFETY: `declared` is the return type of the recorded function (any typing form); `decode_bytes` refuses a recorded value that does not decode into it.
def decode_recorded_value(outcome: _RecordedOutcome, declared: object) -> Ok[object] | Err[InvalidCall]:
    """The answer of `ctx.record` from the record: the first run and every replay give the same value. A value over the
    size limit is recorded as a failed step, and its answer is `VALUE_TOO_LARGE`."""
    match outcome:
        case wc.CtxRecordBeginAnsRecordedOutcomeSucceeded(output=raw) | wc.CtxRecordFinishAnsSucceeded(output=raw):
            return Ok(
                _decoded_or_unreadable(
                    decode_bytes(raw, declared),
                    'RECORDED_VALUE',
                    declared,
                    'the recorded value does not decode into the return type of its function',
                )
            )
        case (
            wc.CtxRecordBeginAnsRecordedOutcomeFailed(error_code=code, error_message=message)
            | wc.CtxRecordFinishAnsFailed(error_code=code, error_message=message)
        ) if code == BuiltInCode.VALUE_TOO_LARGE_TO_RECORD.value:
            detail = code if message is None else message
            return Err(_make_invalid(CallName.START, InvalidCallCode.VALUE_TOO_LARGE.value, 'compute', detail))
        case (
            wc.CtxRecordBeginAnsRecordedOutcomeFailed()
            | wc.CtxRecordBeginAnsRecordedOutcomeCancelled()
            | wc.CtxRecordBeginAnsRecordedOutcomeKeptRunning()
            | wc.CtxRecordFinishAnsFailed()
            | wc.CtxRecordFinishAnsCancelled()
            | wc.CtxRecordFinishAnsKeptRunning()
        ):
            raise PerennialDefect('ctx.record', f'core contract broken: a recorded value ended as {type(outcome).__name__}')
        case _:
            assert_never(outcome)


# SAFETY: `value` is the reply of a user body (any type); `encoded_or_defect` refuses one that does not fit the reply type of the signal.
def encode_reply_value(received: SignalReceived[Any], value: object) -> bytes:
    """The wire bytes of a reply. A value that does not fit the reply type of the signal, and a reply to a signal that
    declares no reply type, are defects of the body."""
    # SAFETY: the payload of a received signal is an instance of its signal class, whose type exists only at run time.
    signal_cls = cast('type[object]', type(received.payload))
    reply_type = extract_signal_reply_type(signal_cls)
    if is_never_type(reply_type):
        raise PerennialDefect('ctx.reply', f'the signal {signal_cls.__name__} declares no reply type')
    return encoded_or_defect(value, 'ctx.reply', 'the reply value', declared=reply_type)


def decode_publish_answer(meta: bytes, values: bytes) -> None:
    """`ctx.publish` gives no outcome: the core answers nothing (a value over the limit quarantines the run, which the
    core records)."""
    _ = wc.decode_ctx_publish_answer(meta, values)


def decode_reply_answer(meta: bytes, values: bytes) -> None:
    """`ctx.reply` gives no outcome: the core answers nothing (a second reply to one signal quarantines the run, which
    the core records)."""
    _ = wc.decode_ctx_reply_answer(meta, values)


# SAFETY: `result` is the return value of a user durable body (any type); `judge_body_end` and `durable_return_in_pieces` accept `Ok`, `Err`, `EndRunCancelled`, `NewSegment` or a failed outcome, and raise a defect for every other value. `ok_type` is the declared output type of the function (any typing form), which `plan_of` reads.
def durable_end_in_pieces(
    result: object,
    ledger: LookedAtLedger,
    ok_type: object,
    *,
    text_limit: int = STORED_VALUE_MAXIMUM,
    ok_plan: _core.TypePlan | None = None,
) -> Pieces[BridgeDict]:
    """The end of a durable body: its return value, or the end that the core builds for a failed outcome that the body
    left unlooked at (`UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME` for a Maybe) or returned
    (`FAILED_OUTCOME_RETURNED`). The client names the call and the outcome. The core builds the code and the message.
    `text_limit`: as in `wrap_task_body`.
    """
    match judge_body_end(result, ledger):
        case UnhandledMaybeOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_MAYBE_OUTCOME', 'call': call, 'outcome': outcome_type}
        case UnhandledFailedOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_FAILED_OUTCOME', 'call': call, 'outcome': outcome_type}
        case FailedOutcomeReturned() as returned:
            return returned_outcome_end(result, returned)
        case BodyEndClean():
            return (yield from durable_return_in_pieces(result, ok_type, text_limit=text_limit, ok_plan=ok_plan))


def _refused_return(failure: EncodeFailure | DecodeFailure | ReadsBackAsAnother, message: str) -> BridgeDict:
    """The end of a durable body whose return the run cannot end with. The core quarantines the run with this reason, and its
    recorded steps stay: a corrected build completes it after an unblock."""
    if isinstance(failure, ReadsBackAsAnother):
        reason = QuarantineReason.RESULT_DOES_NOT_READ_BACK
    else:
        reason = (
            QuarantineReason.RETURN_VALUE_NOT_STORABLE if has_no_stored_form(failure) else QuarantineReason.RETURN_TYPE_MISMATCH
        )
    return {'kind': 'RETURN_REFUSED', 'error_code': reason.value, 'message': message}


# SAFETY: `result` is the return value of a user durable body (any type); the `isinstance` checks below accept `Ok`, `Err`, `NewSegment` or `EndRunCancelled`, and the function raises a defect for every other value. `ok_type` is the declared output type of the function (any typing form), which `plan_of` reads.
def durable_return_in_pieces(
    result: object,
    ok_type: object,
    *,
    text_limit: int = STORED_VALUE_MAXIMUM,
    ok_plan: _core.TypePlan | None = None,
) -> Pieces[BridgeDict]:
    """Convert the return value of a durable body (`Ok`, `Err`, `EndRunCancelled`, `NewSegment`) to the bridge dict. The
    value of an `Ok` must fit the declared output type: a reader of the run could not read it otherwise. A value or error
    data above `text_limit` is not sent: the core ends the run `RESULT_TOO_LARGE`. Another return that the run cannot end
    with is `RETURN_REFUSED` with its reason."""
    from perennial._context import EndRunCancelled, NewSegment

    if isinstance(result, Ok):
        plan = plan_of(ok_type) if ok_plan is None else ok_plan
        # SAFETY: `isinstance(result, Ok)` above holds; the payload has any type, and `encode_as_declared_in_pieces` checks that it fits `ok_type` and reads back equal.
        ok_value = cast('Ok[object]', result).value
        encoded = yield from encode_as_declared_in_pieces(ok_value, ok_type, text_limit=text_limit, plan=plan)
        if isinstance(encoded, Ok):
            return {'kind': 'COMPLETED', 'output': encoded.value}
        if isinstance(encoded.error, (AboveStoredMaximum, TextAboveLimit)):
            return {'kind': 'OUTPUT_ABOVE_STORED_MAXIMUM'}
        return _refused_return(encoded.error, f'the return value cannot be stored: {encoded.error.message}')
    if isinstance(result, Err):
        # SAFETY: `isinstance(result, Err)` above holds; the payload has any type, and `declared_error_payload_in_pieces` checks that it is a declared error.
        err_val = cast('Err[object]', result).error
        payload = yield from declared_error_payload_in_pieces(err_val, WalkWork(limit=text_limit))
        if isinstance(payload, Err):
            error_code = error_code_of(type(err_val))
            if isinstance(payload.error, (AboveStoredMaximum, TextAboveLimit)) and error_code is not None:
                return {'kind': 'ERROR_DATA_ABOVE_STORED_MAXIMUM', 'error_code': error_code}
            return _refused_return(payload.error, f'the data of the declared error cannot be stored: {payload.error.message}')
        code, message, data_bytes = payload.value
        changed = yield from error_difference_after_read_in_pieces(err_val, data_bytes)
        if changed is not None:
            return _refused_return(changed, f'the data of the declared error does not read back as it was returned: {changed.message}')
        return {'kind': 'FAILED', 'error_code': code, 'error_message': message, 'error_data': data_bytes}
    if isinstance(result, NewSegment):
        return {'kind': 'NEW_SEGMENT', 'carry': result._carry, 'target_version': result._target_version}
    if isinstance(result, EndRunCancelled):
        return {'kind': 'CANCELLED_BY_END_REQUEST', 'command_id': str(result._command_id)}
    return {
        'kind': 'RETURN_REFUSED',
        'error_code': QuarantineReason.RETURN_NOT_A_TASK_RESULT.value,
        'message': f'a durable body returns Ok, Err, EndRunCancelled, NewSegment or a failed outcome; got {type(result).__name__}',
    }


def _unreadable_record_end(unreadable: _UnreadableRecord) -> BridgeDict:
    """The end of a wake-up that read a record which does not decode into its declared type."""
    return {
        'kind': 'RECORD_UNREADABLE',
        'record': unreadable.record,
        'declared_type': unreadable.declared_type,
        'cause': unreadable.cause,
    }


def _raised_end(error: BaseException) -> BridgeDict:
    """The end of a wake-up whose body raised `error`. Pure."""
    return {'kind': 'RAISED', 'error_type': type(error).__name__, 'message': exception_message(error)}


def _end_of_wake_up(
    name: str,
    core_ctx: _core.CoreDurableContext,
    ended_by: _UnreadableRecord | PerennialDefect | None,
    end_of_body: BridgeDict,
) -> BridgeDict:
    """The end of the wake-up: what ended it before the body did, else the end of the body. Effects: the log record of a
    refusal that the body took."""
    match ended_by:
        case None:
            return end_of_body
        case _UnreadableRecord():
            return _unreadable_record_end(ended_by)
        case PerennialDefect():
            if end_of_body.get('kind') != 'RAISED':
                _log_raised_body(name, core_ctx, ended_by)
            return _raised_end(ended_by)


def _log_raised_body(name: str, core_ctx: _core.CoreDurableContext, error: BaseException) -> None:
    """Writes the record of a durable body that raised. The body of a replay test writes none: the test changes nothing,
    and its report holds the type and the text of the exception. Effects: the log only."""
    if not core_ctx.is_replay_test:
        log_raised(durable_body(name, core_ctx), error)


def wrap_async_durable_body(
    wf: DurableFunction[Any, Any, Any], *, value_codec: ValueCodec | None = None
) -> Callable[[_core.CoreDurableContext], Coroutine[None, None, BridgeDict]]:
    """Wrap an `async def` durable function body for `bridge/src/app_code.rs`."""
    from perennial._context import AsyncWorkflowContext

    in_plan: _core.TypePlan | None = None
    ok_plan: _core.TypePlan | None = None

    async def _runner(core_ctx: _core.CoreDurableContext) -> BridgeDict:
        nonlocal in_plan, ok_plan
        engine = DurableContextEngine(core_ctx, wf.name, value_codec=value_codec)
        ctx = AsyncWorkflowContext(engine)
        ledger, token = begin_ledger()
        try:
            if in_plan is None:
                in_plan = plan_of(wf._input_type)
            decoded_in = _decoded_or_unreadable(
                await in_turns(decode_plan_bytes_in_pieces(in_plan, core_ctx.input_bytes), None),
                'RUN_INPUT',
                wf._input_type,
                'the stored input',
            )
            res = await wf._body(ctx, decoded_in)
            if ok_plan is None:
                ok_plan = plan_of(wf._ok_type)
            end: BridgeDict = await in_later_turns(durable_end_in_pieces(res, ledger, wf._ok_type, ok_plan=ok_plan), None)
        except _UnreadableRecord as exc:
            end = _unreadable_record_end(exc)
        except _PerennialSuspend:
            end = {'kind': 'SUSPENDED'}
        except (Exception, KeyboardInterrupt, SystemExit) as exc:
            _log_raised_body(wf.name, core_ctx, exc)
            end = _raised_end(exc)
        finally:
            end_ledger(token)
        return _end_of_wake_up(wf.name, core_ctx, engine.ended_by, end)

    return _runner


def wrap_blocking_durable_body(
    wf: DurableFunction[Any, Any, Any], *, value_codec: ValueCodec | None = None
) -> Callable[[_core.CoreDurableContext], BridgeDict]:
    """Wrap a blocking `def` durable function body for `bridge/src/app_code.rs`."""
    from perennial._blocking import WorkflowContext

    in_plan: _core.TypePlan | None = None
    ok_plan: _core.TypePlan | None = None

    def _runner(core_ctx: _core.CoreDurableContext) -> BridgeDict:
        nonlocal in_plan, ok_plan
        engine = DurableContextEngine(core_ctx, wf.name, value_codec=value_codec)
        ctx = WorkflowContext(engine)
        ledger, token = begin_ledger()
        try:
            if in_plan is None:
                in_plan = plan_of(wf._input_type)
            ok_in, val_in = in_plan.decode_bytes(core_ctx.input_bytes)
            if not ok_in:
                # SAFETY: `TypePlan.decode_bytes` returns `(False, DecodeFailure)` on refusal.
                failure = cast('DecodeFailure', val_in)
                _unreadable('RUN_INPUT', wf._input_type, f'the stored input: {failure.message}')
            res = wf._body(ctx, val_in)
            if ok_plan is None:
                ok_plan = plan_of(wf._ok_type)
            end: BridgeDict = at_once(durable_end_in_pieces(res, ledger, wf._ok_type, ok_plan=ok_plan), None)
        except _UnreadableRecord as exc:
            end = _unreadable_record_end(exc)
        except _PerennialSuspend:
            end = {'kind': 'SUSPENDED'}
        except (Exception, KeyboardInterrupt, SystemExit) as exc:
            _log_raised_body(wf.name, core_ctx, exc)
            end = _raised_end(exc)
        finally:
            end_ledger(token)
        return _end_of_wake_up(wf.name, core_ctx, engine.ended_by, end)

    return _runner
