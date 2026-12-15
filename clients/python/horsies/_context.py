"""horsies public API, Python client: task attempts, durable workflow contexts, graphs, and end-hook inputs."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import typing
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Final, Literal, Never, cast, final, overload
from uuid import UUID

import horsies._core as _core
from horsies._catalog import wire_context as wc
from horsies._catalog import wire_ops as wo
from horsies._definitions import (
    DatabaseStepTask,
    Deadline,
    DurableFunction,
    EndHook,
    Once,
    Patch,
    PublishedValue,
    Queue,
    Retention,
    Signal,
    Task,
    Workflow,
)
from horsies._results import (
    AttemptLostClaim,
    CallName,
    CancelRefusedTaskRunning,
    CommandNotAllowedInState,
    CommandOnOwnRun,
    DeployError,
    Err,
    GraphRunRefusesEndRequest,
    HorsiesDefect,
    InlineStepHasNoOutput,
    InvalidCall,
    KeyConflict,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    KeyRunEnding,
    NewSegmentWithOpenSteps,
    NotQuarantined,
    Ok,
    OutcomeUnknowable,
    OutcomeUnknown,
    OutcomeUnknownCallAgain,
    OutputAfterLimit,
    QuarantineNotCurrent,
    RefusalCode,
    RefusalSubject,
    RepeatRefusedFirstCallNotCommitted,
    RunAlreadyEnded,
    RunDroppedByRetention,
    RunEndKind,
    RunLimitFull,
    RunNotFound,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    SignalAlreadyReplied,
    SignalBufferFull,
    SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnded,
    SignalRefusedWorkflowRunEnding,
    StepEndKind,
    TaskRunIsStepOfWorkflowRun,
    TokenOfAnotherRun,
    TransientError,
    ValueErased,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    VersionMoveOfGraphRun,
    WaitTargetRunsInsideWakeUp,
)
from horsies._runs import (
    Cancelled,
    CancelScope,
    ChangeToken,
    ChildStepReleased,
    CommandApplied,
    DeadlinePassed,
    EndJoinNotMet,
    EndRequestRecorded,
    NodeSkipped,
    NotPublishedYet,
    Origin,
    QuarantineId,
    Repaired,
    ReplyNotComing,
    RunEndedValueTooLarge,
    RunningSteps,
    Seen,
    Sent,
    SentByCaller,
    SignalAwaitingReply,
    SignalSent,
    Started,
    StopCause,
    StopRequested,
    SystemFailure,
    TaskRunId,
    TaskRunRef,
    TaskRunState,
    VersionMoveRecorded,
    WorkerId,
    WorkflowRunId,
    WorkflowRunRef,
    WorkflowRunState,
)
from horsies.core.codec import CodecError, NodeBindingPlaceholder, decode_bytes, encode_value
from horsies.core.durable import (
    DurableContextEngine,
    decode_step_outcome_fields,
    encode_ctx_retention,
    encode_wait_all_early,
    encode_wait_all_member,
    encode_wait_first_member,
    retention_of_ref,
)
from horsies.core.events_conv import decode_origin_dict
from horsies.core.graph import GraphBuildState
from horsies.core.wire_reads import (
    build_published_call,
    build_state_call,
    decode_command_applied_reply,
    decode_move_to_version_reply,
    decode_published_reply,
    decode_request_end_reply,
    decode_state_reply,
)
from horsies.core.wire_sends import (
    build_attempt_publish_call,
    build_attempt_read_published_call,
    build_send_task_call,
    build_signal_call,
    build_signal_or_start_call,
    build_start_workflow_call,
    build_write_output_call,
    decode_attempt_publish_reply,
    decode_attempt_read_published_reply,
    decode_repeat_reply,
    decode_send_task_reply,
    decode_signal_or_start_reply,
    decode_signal_reply,
    decode_start_workflow_reply,
    decode_write_output_reply,
)

# --- Result forms shared across callers

type ReadRefusal = (
    RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
    | DeployError
    | TransientError
)
"""Refusals of a read or wait targeting one run by its ref."""
type RecordedRefusal = (
    RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall
)
"""Refusals recorded by durable code (replays take the same branch; no transient or deployment errors)."""
type SendResult[R] = (
    Ok[Sent[R]] | RunLimitFull | OutcomeUnknown[Sent[R], RunLimitFull] | InvalidCall | DeployError | TransientError
)
"""Unkeyed send result: never `KeyConflict`."""
type KeyedSendResult[R] = (
    Ok[Sent[R]]
    | KeyConflict
    | RunLimitFull
    | OutcomeUnknown[Sent[R], KeyConflict | RunLimitFull]
    | InvalidCall
    | DeployError
    | TransientError
)
type StartResult[R] = (
    Ok[Started[R]] | RunLimitFull | OutcomeUnknown[Started[R], RunLimitFull] | InvalidCall | DeployError | TransientError
)
type KeyedStartResult[R] = (
    Ok[Started[R]]
    | KeyConflict
    | RunLimitFull
    | OutcomeUnknown[Started[R], KeyConflict | RunLimitFull]
    | InvalidCall
    | DeployError
    | TransientError
)
type _SignalRepeatRefusal = (
    RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | SignalRefusedWorkflowRunEnding
    | SignalRefusedWorkflowRunEnded
    | SignalBufferFull
    | SignalDedupKeyConflict
)
type SignalRefusal = _SignalRepeatRefusal | InvalidCall | DeployError | TransientError
type SignalResult[S] = Ok[S] | SignalRefusal | OutcomeUnknown[S, _SignalRepeatRefusal]
type _SignalOrStartRepeatRefusal = (
    KeyConflict
    | KeyRunEnding
    | KeyRunEndedInsideWindow
    | KeyRunEndedKeyKeptForever
    | RunLimitFull
    | SignalBufferFull
    | SignalDedupKeyConflict
)
type SignalOrStartRefusal = _SignalOrStartRepeatRefusal | InvalidCall | DeployError | TransientError
type _SignalOrStartResult[S] = Ok[S] | SignalOrStartRefusal | OutcomeUnknown[S, _SignalOrStartRepeatRefusal]
type _RecordedSignalRefusal = _SignalRepeatRefusal | InvalidCall
type _RecordedSignalOrStartRefusal = _SignalOrStartRepeatRefusal | InvalidCall
type CommandResult[A, R] = Ok[A] | RunAlreadyEnded | R | OutcomeUnknown[A, RunAlreadyEnded | R] | ReadRefusal
"""Command result for the app or no-wait app."""
type RecordedCommandResult[A, R] = Ok[A] | RunAlreadyEnded | R | CommandOnOwnRun | RecordedRefusal
type StepOutcome[T, E] = Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed
"""Outcome of a task step in a durable function."""
type RunEnd[T, E] = Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed | EndJoinNotMet
"""Outcome of a workflow run (child run or end hook input)."""
type NodeOutcome[T, E] = Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed | NodeSkipped
"""Outcome of a graph node passed into a downstream node input (a child node holds `EndJoinNotMet` in `E`)."""
type UnblockRefusal = CommandNotAllowedInState | NotQuarantined | QuarantineNotCurrent
type VersionMoveRefusal = (
    CommandNotAllowedInState | VersionMoveOfGraphRun | VersionMoveChangesRunLimit | VersionMoveDropsBufferedSignal
)

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ZERO_UUID: Final[UUID] = UUID(int=0)


class ChildAtParentEnd(Enum):
    """What a started child workflow run does when its parent ends."""

    CANCEL = 'CANCEL'
    KEEP_RUNNING = 'KEEP_RUNNING'


@final
class SignaledOrStarted[R, S]:
    """`signal_or_start` answer: either signaled the key's open run (`started` false) or started a new run with the signal."""

    __slots__ = ('_run', '_started', '_signal')
    _run: R
    _started: bool
    _signal: S

    def __init__(self, run: R, started: bool, signal: S) -> None:
        self._run = run
        self._started = started
        self._signal = signal

    @property
    def run(self) -> R:
        return self._run

    @property
    def started(self) -> bool:
        return self._started

    @property
    def signal(self) -> S:
        return self._signal

    def __repr__(self) -> str:
        return f'SignaledOrStarted(run={self._run!r}, started={self._started!r}, signal={self._signal!r})'


# --- Wait members, signals, and the end request


class WaitMember[A]:
    """One member of a durable wait (`wait_first`). `A` is the value returned when this member resolves."""

    def _answer(self) -> A:
        raise HorsiesDefect('WaitMember._answer', 'type-check marker only')


class _WaitAllMember[A](WaitMember[A]):
    """Wait member eligible for both `wait_first` and `wait_all` (`Pending` or `ChangeOf`)."""


class _SignalArrival[A](WaitMember[A]):
    """Signal or `EndRequest` arrival member for `wait_first` or `wait_all(..., on_signal=...)`."""

    __slots__ = ('_signal_cls', '_match_key', '_is_end_request')
    _signal_cls: type[object] | None
    _match_key: str | None
    _is_end_request: bool

    def __init__(
        self,
        *,
        signal_cls: type[object] | None,
        match_key: str | None,
        is_end_request: bool,
    ) -> None:
        self._signal_cls = signal_cls
        self._match_key = match_key
        self._is_end_request = is_end_request


class _ChangeMember[A](_WaitAllMember[A]):
    """Wait member built by `ChangeOf.*`."""

    __slots__ = (
        '_kind',
        '_is_workflow',
        '_run_uuid',
        '_def_name',
        '_def_version',
        '_value_type',
        '_error_map',
        '_return_encoded',
        '_after',
        '_sent',
        '_published_name',
        '_retention',
    )
    _kind: Literal['END', 'STATE', 'PUBLISHED', 'REPLY']
    _is_workflow: bool
    _run_uuid: UUID
    _def_name: str
    _def_version: int
    _value_type: object
    _error_map: Mapping[str, type]
    _return_encoded: bool
    _after: ChangeToken | None
    _sent: SignalAwaitingReply[Any] | None
    _published_name: str | None
    _retention: Retention | None

    def __init__(
        self,
        *,
        kind: Literal['END', 'STATE', 'PUBLISHED', 'REPLY'],
        is_workflow: bool,
        run_uuid: UUID,
        def_name: str = '',
        def_version: int = 1,
        value_type: object = object,
        error_map: Mapping[str, type] | None = None,
        return_encoded: bool = False,
        after: ChangeToken | None = None,
        sent: SignalAwaitingReply[Any] | None = None,
        published_name: str | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._kind = kind
        self._is_workflow = is_workflow
        self._run_uuid = run_uuid
        self._def_name = def_name
        self._def_version = def_version
        self._value_type = value_type
        self._error_map = error_map if error_map is not None else {}
        self._return_encoded = return_encoded
        self._after = after
        self._sent = sent
        self._published_name = published_name
        self._retention = retention


@final
class SignalReceived[S]:
    """A signal delivered to a wait. Reply via `ctx.reply(it, value)` when the signal declares a reply type."""

    __match_args__ = ('payload', 'match_key', 'sent_at')
    __slots__ = ('_payload', '_match_key', '_sent_at', '_signal_seq', '_raw_payload', '_dedup_digest')
    _payload: S
    _match_key: str | None
    _sent_at: datetime
    _signal_seq: int
    _raw_payload: bytes
    _dedup_digest: UUID | None

    def __init__(
        self,
        *,
        payload: S,
        match_key: str | None,
        sent_at: datetime,
        signal_seq: int = 0,
        raw_payload: bytes = b'',
        dedup_digest: UUID | None = None,
    ) -> None:
        self._payload = payload
        self._match_key = match_key
        self._sent_at = sent_at
        self._signal_seq = signal_seq
        self._raw_payload = raw_payload
        self._dedup_digest = dedup_digest

    @property
    def payload(self) -> S:
        return self._payload

    @property
    def match_key(self) -> str | None:
        return self._match_key

    @property
    def sent_at(self) -> datetime:
        return self._sent_at

    def __repr__(self) -> str:
        return f'SignalReceived(payload={self._payload!r}, match_key={self._match_key!r}, sent_at={self._sent_at!r})'


@final
@dataclass(frozen=True)
class EndRunCancelled:
    """Return value ending a durable function cancelled after `EndRequest` (`END_REQUEST_ACCEPTED_BY_CODE`); created only by `EndRequested.end_run_cancelled()`."""

    _command_id: UUID = field(default=_ZERO_UUID, init=False, repr=False, compare=False)

    @staticmethod
    def _create(command_id: UUID) -> EndRunCancelled:
        obj = EndRunCancelled()
        object.__setattr__(obj, '_command_id', command_id)
        return obj


@final
@dataclass(frozen=True)
class EndRequested:
    """A wait received the run's end request. If still open at `window_ends_at`, the run ends cancelled (`END_WINDOW_PASSED`)."""

    requested_at: datetime
    window_ends_at: datetime
    reason: str
    _command_id: UUID = field(default=_ZERO_UUID, init=False, repr=False, compare=False)

    @staticmethod
    def _create(
        *,
        requested_at: datetime,
        window_ends_at: datetime,
        reason: str,
        command_id: UUID,
    ) -> EndRequested:
        obj = EndRequested(requested_at=requested_at, window_ends_at=window_ends_at, reason=reason)
        object.__setattr__(obj, '_command_id', command_id)
        return obj

    def end_run_cancelled(self) -> EndRunCancelled:
        return EndRunCancelled._create(self._command_id)


@final
@dataclass(frozen=True)
class TimeReached:
    """The `until` bound of a durable wait elapsed first."""

    reached_at: datetime


@final
class NewSegment:
    """Return value continuing the durable function in a fresh segment with the same run id (`ctx.new_segment(workflow, input)`)."""

    __slots__ = ('_carry', '_target_version')
    _carry: bytes
    _target_version: int

    def __init__(self, *, _carry: bytes, _target_version: int) -> None:
        self._carry = _carry
        self._target_version = _target_version


type WorkflowResult[T, E = Never] = Ok[T] | Err[E] | EndRunCancelled | NewSegment
"""Return value of a durable function body."""


@final
class Pending[A](_WaitAllMember[A]):
    """A started step or child not yet awaited; pass to `wait_first`, `wait_all`, `wait_all_list`, or `stop_steps`."""

    __slots__ = ('_step_seq', '_kind', '_task_run_id', '_child_workflow_run_id', '_ok_type', '_error_map')
    _step_seq: int
    _kind: str
    _task_run_id: UUID | None
    _child_workflow_run_id: UUID | None
    _ok_type: object
    _error_map: Mapping[str, type]

    def __init__(
        self,
        *,
        step_seq: int,
        kind: str,
        task_run_id: UUID | None,
        child_workflow_run_id: UUID | None,
        ok_type: object,
        error_map: Mapping[str, type],
    ) -> None:
        self._step_seq = step_seq
        self._kind = kind
        self._task_run_id = task_run_id
        self._child_workflow_run_id = child_workflow_run_id
        self._ok_type = ok_type
        self._error_map = error_map


@final
class ChangeOf:
    """Wait members observing another run inside `wait_first` or `wait_all`."""

    @overload
    @staticmethod
    def end[In, T, E](
        run: TaskRunRef[In, T, E],
    ) -> _WaitAllMember[StepOutcome[T, E] | RunEndedValueTooLarge | WaitTargetRunsInsideWakeUp | ValueErased | RecordedRefusal]: ...
    @overload
    @staticmethod
    def end[In, T, E](
        run: WorkflowRunRef[In, T, E],
    ) -> _WaitAllMember[RunEnd[T, E] | RunEndedValueTooLarge | ValueErased | RecordedRefusal]: ...
    @staticmethod
    def end(run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]) -> _WaitAllMember[Any]:
        defn = run._definition
        ok_tp = getattr(defn, '_ok_type', object) if defn is not None else object
        err_map: Mapping[str, type] = getattr(defn, '_error_map', {}) if defn is not None else {}
        if isinstance(run, WorkflowRunRef):
            return _ChangeMember(
                kind='END',
                is_workflow=True,
                run_uuid=run.id._uuid,
                def_name=run.workflow_name,
                def_version=run.workflow_version,
                value_type=ok_tp,
                error_map=err_map,
                return_encoded=defn is None,
                retention=retention_of_ref(run),
            )
        return _ChangeMember(
            kind='END',
            is_workflow=False,
            run_uuid=run.id._uuid,
            def_name=run.task_name,
            value_type=ok_tp,
            error_map=err_map,
            return_encoded=defn is None,
            retention=retention_of_ref(run),
        )

    @staticmethod
    def state(
        run: WorkflowRunRef[object, object, object], after: ChangeToken | None = None
    ) -> _WaitAllMember[Ok[Seen[WorkflowRunState]] | TokenOfAnotherRun | RecordedRefusal]:
        """Waits for a workflow run's state (`after=None` returns the current state immediately; non-None waits for a newer token)."""
        return _ChangeMember(
            kind='STATE',
            is_workflow=True,
            run_uuid=run.id._uuid,
            def_name=run.workflow_name,
            def_version=run.workflow_version,
            after=after,
            retention=retention_of_ref(run),
        )

    @staticmethod
    def published[V](
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
        after: ChangeToken | None = None,
    ) -> _WaitAllMember[Ok[Seen[V]] | TokenOfAnotherRun | WaitTargetRunsInsideWakeUp | ValueErased | RecordedRefusal]:
        """Waits for a published value (`after=None` returns the current value if published, or waits for the first publish)."""
        is_wf = isinstance(run, WorkflowRunRef)
        return _ChangeMember(
            kind='PUBLISHED',
            is_workflow=is_wf,
            run_uuid=run.id._uuid,
            def_name=run.workflow_name if isinstance(run, WorkflowRunRef) else run.task_name,
            def_version=run.workflow_version if isinstance(run, WorkflowRunRef) else 1,
            value_type=published._value_type,
            after=after,
            published_name=published.name,
            retention=retention_of_ref(run),
        )

    @staticmethod
    def reply[R](
        sent: SignalAwaitingReply[R],
    ) -> _WaitAllMember[Ok[R] | ReplyNotComing | RunDroppedByRetention | ValueErased | InvalidCall]:
        """Waits for the reply to a signal sent with a reply type."""
        return _ChangeMember(
            kind='REPLY',
            is_workflow=True,
            run_uuid=sent.run._uuid,
            value_type=sent._reply_type_hint,
            sent=sent,
        )


# --- Task attempts


def _parse_stop_request(core_attempt: _core.CoreAttempt) -> StopRequested | None:
    if not core_attempt.stop_requested():
        return None
    raw_cause = core_attempt.stop_cause()
    if raw_cause == 'DEADLINE':
        cause = StopCause.TIMEOUT_PASSED
    elif raw_cause == 'OPERATOR':
        cause = StopCause.TASK_RUN_CANCEL
    elif raw_cause == 'CLAIM_LOST':
        cause = StopCause.CLAIM_LOST
    elif raw_cause is not None:
        try:
            cause = StopCause(raw_cause)
        except ValueError:
            cause = StopCause.TASK_RUN_CANCEL
    else:
        cause = StopCause.TASK_RUN_CANCEL
    us = core_attempt.stop_requested_at_us()
    at = _EPOCH if us is None else datetime.fromtimestamp(us / 1_000_000, tz=timezone.utc)
    return StopRequested(cause=cause, requested_at=at)


def _attempt_task_uuid(core_attempt: _core.CoreAttempt) -> UUID:
    text = core_attempt.task_run_id
    try:
        return UUID(text)
    except ValueError:
        return _ZERO_UUID


def _attempt_retention_class(core_attempt: _core.CoreAttempt) -> int:
    val = getattr(core_attempt, 'retention_class_id', 1)
    if isinstance(val, int) and val >= 1:
        return val
    return 0


def _is_missing_retention_slot(res: object) -> bool:
    return isinstance(res, AttemptLostClaim)


@final
class AsyncOutputWriter:
    """Live output of one attempt: ordered byte chunks read via `app.wait_output`."""

    __slots__ = ('_core', '_next_seq', '_resolved_retention')
    _core: _core.CoreAttempt
    _next_seq: int
    _resolved_retention: int

    def __init__(self, core_attempt: _core.CoreAttempt) -> None:
        self._core = core_attempt
        self._next_seq = 1
        self._resolved_retention = _attempt_retention_class(core_attempt)

    async def write(
        self, chunk: bytes
    ) -> (
        Ok[None]
        | AttemptLostClaim
        | OutputAfterLimit
        | InlineStepHasNoOutput
        | InvalidCall
        | DeployError
        | TransientError
        | OutcomeUnknownCallAgain
    ):
        seq = self._next_seq
        candidates = (self._resolved_retention,) if self._resolved_retention >= 1 else tuple(range(1, 9))
        res: Any = None
        for ret_class in candidates:
            meta, values = build_write_output_call(
                _attempt_task_uuid(self._core),
                ret_class,
                seq,
                chunk,
            )
            answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
            res = decode_write_output_reply(answered, ans_meta, ans_values)
            if isinstance(res, Ok):
                self._resolved_retention = ret_class
                self._next_seq += 1
                return cast('Ok[None]', res)
            if not _is_missing_retention_slot(res):
                return res
        return res


@final
class AsyncNoWaitApp:
    """Non-waiting calls usable inside a task body (a body must not hold a seat waiting on other runs)."""

    __slots__ = ('_core',)
    _core: _core.CoreAttempt

    def __init__(self, core_attempt: _core.CoreAttempt) -> None:
        self._core = core_attempt

    @overload
    async def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> SendResult[TaskRunRef[In, T, E]]: ...
    @overload
    async def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> KeyedSendResult[TaskRunRef[In, T, E]]: ...
    async def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        built = build_send_task_call(
            task, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention, queue=queue
        )
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = await self._core.run_wire_async(built[0], built[1])
        return decode_send_task_reply(answered, ans_meta, ans_values, task)

    @overload
    async def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> StartResult[WorkflowRunRef[In, T, E]]: ...
    @overload
    async def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> KeyedStartResult[WorkflowRunRef[In, T, E]]: ...
    async def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        built = build_start_workflow_call(
            workflow, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention
        )
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = await self._core.run_wire_async(built[0], built[1])
        return decode_start_workflow_reply(answered, ans_meta, ans_values, workflow)

    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalSent]: ...
    @overload
    async def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalAwaitingReply[R]]: ...
    async def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_call(run, payload, match_key=match_key, dedup_key=dedup_key)
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = await self._core.run_wire_async(built[0], built[1])
        return decode_signal_reply(answered, ans_meta, ans_values, run, payload)

    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent]]: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]]]: ...
    async def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_or_start_call(
            workflow, input, payload, key=key, match_key=match_key, dedup_key=dedup_key
        )
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = await self._core.run_wire_async(built[0], built[1])
        return decode_signal_or_start_reply(answered, ans_meta, ans_values, workflow, payload)

    @overload
    async def state(self, run: TaskRunRef[object, object, object]) -> Ok[TaskRunState] | ReadRefusal: ...
    @overload
    async def state(self, run: WorkflowRunRef[object, object, object]) -> Ok[WorkflowRunState] | ReadRefusal: ...
    async def state(self, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> Any:
        meta, values = build_state_call(run)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_state_reply(answered, ans_meta, ans_values, run)

    async def published[V](
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
    ) -> Ok[V] | NotPublishedYet | ValueErased | ReadRefusal:
        meta, values = build_published_call(run, published)
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_published_reply(answered, ans_meta, ans_values, run, published)

    async def repeat[S, R](
        self, lost: OutcomeUnknown[S, R]
    ) -> (
        Ok[Repaired[S]]
        | R
        | RepeatRefusedFirstCallNotCommitted
        | OutcomeUnknowable
        | OutcomeUnknown[S, R]
        | DeployError
        | TransientError
    ):
        meta, values = wo.encode_repeat(wo.RepeatReq(lost=lost.to_text().encode('utf-8')))
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_repeat_reply(answered, ans_meta, ans_values, lost)

    @overload
    async def cancel(
        self, run: TaskRunRef[object, object, object], *, scope: CancelScope, reason: str
    ) -> CommandResult[CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun | CommandOnOwnRun]: ...
    @overload
    async def cancel(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]: ...
    async def cancel(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        *,
        scope: CancelScope | None = None,
        running_steps: RunningSteps | None = None,
        reason: str,
    ) -> Any:
        if isinstance(run, TaskRunRef):
            sc: Literal['STOP_IF_RUNNING', 'ONLY_IF_NOT_RUNNING'] = (
                'ONLY_IF_NOT_RUNNING' if scope is CancelScope.ONLY_IF_NOT_RUNNING else 'STOP_IF_RUNNING'
            )
            meta, values = wo.encode_cancel_task_run(
                wo.CancelTaskRunReq(
                    run=run.id._uuid,
                    expected=run.task_name or None,
                    scope=sc,
                    reason=reason,
                )
            )
            answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
            return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_task_run_answer)
        rs: Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH'] = (
            'LET_RUNNING_STEPS_FINISH'
            if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH
            else 'STOP_RUNNING_STEPS'
        )
        meta, values = wo.encode_cancel_workflow_run(
            wo.CancelWorkflowRunReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                running_steps=rs,
                reason=reason,
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_workflow_run_answer)

    async def pause(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]:
        meta, values = wo.encode_pause_workflow_run(
            wo.PauseWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_workflow_run_answer)

    async def resume(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]:
        meta, values = wo.encode_resume_workflow_run(
            wo.ResumeWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_workflow_run_answer)

    async def unblock(
        self, run: WorkflowRunRef[object, object, object], *, quarantine: QuarantineId, reason: str
    ) -> CommandResult[CommandApplied, UnblockRefusal | CommandOnOwnRun]:
        meta, values = wo.encode_unblock_workflow_run(
            wo.UnblockWorkflowRunReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                quarantine=quarantine._event_seq,
                reason=reason,
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_unblock_workflow_run_answer)

    async def fail(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]:
        rs: Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH'] = (
            'LET_RUNNING_STEPS_FINISH'
            if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH
            else 'STOP_RUNNING_STEPS'
        )
        meta, values = wo.encode_fail_workflow_run(
            wo.FailWorkflowRunReq(
                run=run.id._uuid, expected=run.workflow_name or None, running_steps=rs, reason=reason
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_fail_workflow_run_answer)

    async def request_end(
        self, run: WorkflowRunRef[object, object, object], *, window: timedelta, reason: str
    ) -> CommandResult[EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest | CommandOnOwnRun]:
        meta, values = wo.encode_request_workflow_end(
            wo.RequestWorkflowEndReq(
                run=run.id._uuid, expected=run.workflow_name or None, window=window, reason=reason
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_request_end_reply(answered, ans_meta, ans_values)

    async def move_to_version(
        self, run: WorkflowRunRef[object, object, object], *, version: int, reason: str
    ) -> CommandResult[VersionMoveRecorded, VersionMoveRefusal | CommandOnOwnRun]:
        meta, values = wo.encode_move_workflow_to_version(
            wo.MoveWorkflowToVersionReq(
                run=run.id._uuid, expected=run.workflow_name or None, version=version, reason=reason
            )
        )
        answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
        return decode_move_to_version_reply(answered, ans_meta, ans_values)


@final
class AsyncAttempt:
    """One attempt of a task run, as seen by an `async def` task body."""

    __slots__ = ('_core', '_output', '_app', '_run', '_worker', '_origin', '_root_origin')
    _core: _core.CoreAttempt
    _output: AsyncOutputWriter
    _app: AsyncNoWaitApp
    _run: TaskRunId
    _worker: WorkerId
    _origin: Origin
    _root_origin: Origin

    def __init__(self, core_attempt: _core.CoreAttempt) -> None:
        self._core = core_attempt
        self._output = AsyncOutputWriter(core_attempt)
        self._app = AsyncNoWaitApp(core_attempt)
        self._run = TaskRunId._from_uuid(_attempt_task_uuid(core_attempt))
        wid = core_attempt.worker_id
        self._worker = WorkerId._from_int(wid if wid is not None else 0)
        raw_orig = core_attempt.origin
        raw_root = core_attempt.root_origin
        self._origin = decode_origin_dict(raw_orig) if raw_orig is not None else SentByCaller()
        self._root_origin = decode_origin_dict(raw_root) if raw_root is not None else SentByCaller()

    @property
    def output(self) -> AsyncOutputWriter:
        return self._output

    @property
    def operation_key(self) -> str:
        return self._core.operation_key

    @property
    def fencing_token(self) -> int:
        tok = self._core.fencing_token
        return tok if tok is not None else self._core.attempt

    @property
    def app(self) -> AsyncNoWaitApp:
        return self._app

    @property
    def run(self) -> TaskRunId:
        return self._run

    @property
    def number(self) -> int:
        return self._core.attempt

    @property
    def worker(self) -> WorkerId:
        return self._worker

    @property
    def origin(self) -> Origin:
        return self._origin

    @property
    def root_origin(self) -> Origin:
        return self._root_origin

    def stop_request(self) -> StopRequested | None:
        return _parse_stop_request(self._core)

    async def publish[V](
        self, published: PublishedValue[V], value: V
    ) -> Ok[None] | AttemptLostClaim | InvalidCall | DeployError | TransientError | OutcomeUnknownCallAgain:
        known = _attempt_retention_class(self._core)
        candidates = (known,) if known >= 1 else tuple(range(1, 9))
        res: Any = None
        for ret_class in candidates:
            built = build_attempt_publish_call(self._run._uuid, ret_class, published, value)
            if isinstance(built, InvalidCall):
                return built
            answered, ans_meta, ans_values = await self._core.run_wire_async(built[0], built[1])
            res = decode_attempt_publish_reply(answered, ans_meta, ans_values)
            if not _is_missing_retention_slot(res):
                return res
        return res

    async def read_published[V](
        self, published: PublishedValue[V]
    ) -> Ok[V] | NotPublishedYet | ValueErased | InvalidCall | DeployError | TransientError:
        known = _attempt_retention_class(self._core)
        candidates = (known,) if known >= 1 else tuple(range(1, 9))
        res: Any = None
        for ret_class in candidates:
            meta, values = build_attempt_read_published_call(self._run._uuid, ret_class, published)
            answered, ans_meta, ans_values = await self._core.run_wire_async(meta, values)
            res = decode_attempt_read_published_reply(answered, ans_meta, ans_values, published)
            if not isinstance(res, NotPublishedYet):
                return res
        return res


@final
class OutputWriter:
    """Blocking form of `AsyncOutputWriter`."""

    __slots__ = ('_core', '_next_seq', '_resolved_retention')
    _core: _core.CoreAttempt
    _next_seq: int
    _resolved_retention: int

    def __init__(self, core_attempt: _core.CoreAttempt) -> None:
        self._core = core_attempt
        self._next_seq = 1
        self._resolved_retention = _attempt_retention_class(core_attempt)

    def write(
        self, chunk: bytes
    ) -> (
        Ok[None]
        | AttemptLostClaim
        | OutputAfterLimit
        | InlineStepHasNoOutput
        | InvalidCall
        | DeployError
        | TransientError
        | OutcomeUnknownCallAgain
    ):
        seq = self._next_seq
        candidates = (self._resolved_retention,) if self._resolved_retention >= 1 else tuple(range(1, 9))
        res: Any = None
        for ret_class in candidates:
            meta, values = build_write_output_call(
                _attempt_task_uuid(self._core),
                ret_class,
                seq,
                chunk,
            )
            answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
            res = decode_write_output_reply(answered, ans_meta, ans_values)
            if isinstance(res, Ok):
                self._resolved_retention = ret_class
                self._next_seq += 1
                return cast('Ok[None]', res)
            if not _is_missing_retention_slot(res):
                return res
        return res


@final
class NoWaitApp:
    """Blocking form of `AsyncNoWaitApp`."""

    __slots__ = ('_core',)
    _core: _core.CoreAttempt

    def __init__(self, core_attempt: _core.CoreAttempt) -> None:
        self._core = core_attempt

    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> SendResult[TaskRunRef[In, T, E]]: ...
    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> KeyedSendResult[TaskRunRef[In, T, E]]: ...
    def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        built = build_send_task_call(
            task, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention, queue=queue
        )
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = self._core.run_wire_blocking(built[0], built[1])
        return decode_send_task_reply(answered, ans_meta, ans_values, task)

    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> StartResult[WorkflowRunRef[In, T, E]]: ...
    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> KeyedStartResult[WorkflowRunRef[In, T, E]]: ...
    def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        built = build_start_workflow_call(
            workflow, input, key=key, deadline=deadline, delay=delay, priority=priority, retention=retention
        )
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = self._core.run_wire_blocking(built[0], built[1])
        return decode_start_workflow_reply(answered, ans_meta, ans_values, workflow)

    @overload
    def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalSent]: ...
    @overload
    def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> SignalResult[SignalAwaitingReply[R]]: ...
    def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_call(run, payload, match_key=match_key, dedup_key=dedup_key)
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = self._core.run_wire_blocking(built[0], built[1])
        return decode_signal_reply(answered, ans_meta, ans_values, run, payload)

    @overload
    def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent]]: ...
    @overload
    def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> _SignalOrStartResult[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]]]: ...
    def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        built = build_signal_or_start_call(
            workflow, input, payload, key=key, match_key=match_key, dedup_key=dedup_key
        )
        if isinstance(built, InvalidCall):
            return built
        answered, ans_meta, ans_values = self._core.run_wire_blocking(built[0], built[1])
        return decode_signal_or_start_reply(answered, ans_meta, ans_values, workflow, payload)

    @overload
    def state(self, run: TaskRunRef[object, object, object]) -> Ok[TaskRunState] | ReadRefusal: ...
    @overload
    def state(self, run: WorkflowRunRef[object, object, object]) -> Ok[WorkflowRunState] | ReadRefusal: ...
    def state(self, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> Any:
        meta, values = build_state_call(run)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_state_reply(answered, ans_meta, ans_values, run)

    def published[V](
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
    ) -> Ok[V] | NotPublishedYet | ValueErased | ReadRefusal:
        meta, values = build_published_call(run, published)
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_published_reply(answered, ans_meta, ans_values, run, published)

    def repeat[S, R](
        self, lost: OutcomeUnknown[S, R]
    ) -> (
        Ok[Repaired[S]]
        | R
        | RepeatRefusedFirstCallNotCommitted
        | OutcomeUnknowable
        | OutcomeUnknown[S, R]
        | DeployError
        | TransientError
    ):
        meta, values = wo.encode_repeat(wo.RepeatReq(lost=lost.to_text().encode('utf-8')))
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_repeat_reply(answered, ans_meta, ans_values, lost)

    @overload
    def cancel(
        self, run: TaskRunRef[object, object, object], *, scope: CancelScope, reason: str
    ) -> CommandResult[CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun | CommandOnOwnRun]: ...
    @overload
    def cancel(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]: ...
    def cancel(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        *,
        scope: CancelScope | None = None,
        running_steps: RunningSteps | None = None,
        reason: str,
    ) -> Any:
        if isinstance(run, TaskRunRef):
            sc: Literal['STOP_IF_RUNNING', 'ONLY_IF_NOT_RUNNING'] = (
                'ONLY_IF_NOT_RUNNING' if scope is CancelScope.ONLY_IF_NOT_RUNNING else 'STOP_IF_RUNNING'
            )
            meta, values = wo.encode_cancel_task_run(
                wo.CancelTaskRunReq(
                    run=run.id._uuid,
                    expected=run.task_name or None,
                    scope=sc,
                    reason=reason,
                )
            )
            answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
            return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_task_run_answer)
        rs: Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH'] = (
            'LET_RUNNING_STEPS_FINISH'
            if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH
            else 'STOP_RUNNING_STEPS'
        )
        meta, values = wo.encode_cancel_workflow_run(
            wo.CancelWorkflowRunReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                running_steps=rs,
                reason=reason,
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_cancel_workflow_run_answer)

    def pause(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]:
        meta, values = wo.encode_pause_workflow_run(
            wo.PauseWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_pause_workflow_run_answer)

    def resume(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]:
        meta, values = wo.encode_resume_workflow_run(
            wo.ResumeWorkflowRunReq(run=run.id._uuid, expected=run.workflow_name or None, reason=reason)
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_resume_workflow_run_answer)

    def unblock(
        self, run: WorkflowRunRef[object, object, object], *, quarantine: QuarantineId, reason: str
    ) -> CommandResult[CommandApplied, UnblockRefusal | CommandOnOwnRun]:
        meta, values = wo.encode_unblock_workflow_run(
            wo.UnblockWorkflowRunReq(
                run=run.id._uuid,
                expected=run.workflow_name or None,
                quarantine=quarantine._event_seq,
                reason=reason,
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_unblock_workflow_run_answer)

    def fail(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> CommandResult[CommandApplied, CommandNotAllowedInState | CommandOnOwnRun]:
        rs: Literal['STOP_RUNNING_STEPS', 'LET_RUNNING_STEPS_FINISH'] = (
            'LET_RUNNING_STEPS_FINISH'
            if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH
            else 'STOP_RUNNING_STEPS'
        )
        meta, values = wo.encode_fail_workflow_run(
            wo.FailWorkflowRunReq(
                run=run.id._uuid, expected=run.workflow_name or None, running_steps=rs, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_command_applied_reply(answered, ans_meta, ans_values, wo.decode_fail_workflow_run_answer)

    def request_end(
        self, run: WorkflowRunRef[object, object, object], *, window: timedelta, reason: str
    ) -> CommandResult[EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest | CommandOnOwnRun]:
        meta, values = wo.encode_request_workflow_end(
            wo.RequestWorkflowEndReq(
                run=run.id._uuid, expected=run.workflow_name or None, window=window, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_request_end_reply(answered, ans_meta, ans_values)

    def move_to_version(
        self, run: WorkflowRunRef[object, object, object], *, version: int, reason: str
    ) -> CommandResult[VersionMoveRecorded, VersionMoveRefusal | CommandOnOwnRun]:
        meta, values = wo.encode_move_workflow_to_version(
            wo.MoveWorkflowToVersionReq(
                run=run.id._uuid, expected=run.workflow_name or None, version=version, reason=reason
            )
        )
        answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
        return decode_move_to_version_reply(answered, ans_meta, ans_values)


@final
class Attempt:
    """Blocking form of `AsyncAttempt`."""

    __slots__ = ('_core', '_output', '_app', '_run', '_worker', '_origin', '_root_origin')
    _core: _core.CoreAttempt
    _output: OutputWriter
    _app: NoWaitApp
    _run: TaskRunId
    _worker: WorkerId
    _origin: Origin
    _root_origin: Origin

    def __init__(self, core_attempt: _core.CoreAttempt) -> None:
        self._core = core_attempt
        self._output = OutputWriter(core_attempt)
        self._app = NoWaitApp(core_attempt)
        self._run = TaskRunId._from_uuid(_attempt_task_uuid(core_attempt))
        wid = core_attempt.worker_id
        self._worker = WorkerId._from_int(wid if wid is not None else 0)
        raw_orig = core_attempt.origin
        raw_root = core_attempt.root_origin
        self._origin = decode_origin_dict(raw_orig) if raw_orig is not None else SentByCaller()
        self._root_origin = decode_origin_dict(raw_root) if raw_root is not None else SentByCaller()

    @property
    def output(self) -> OutputWriter:
        return self._output

    @property
    def operation_key(self) -> str:
        return self._core.operation_key

    @property
    def fencing_token(self) -> int:
        tok = self._core.fencing_token
        return tok if tok is not None else self._core.attempt

    @property
    def app(self) -> NoWaitApp:
        return self._app

    @property
    def run(self) -> TaskRunId:
        return self._run

    @property
    def number(self) -> int:
        return self._core.attempt

    @property
    def worker(self) -> WorkerId:
        return self._worker

    @property
    def origin(self) -> Origin:
        return self._origin

    @property
    def root_origin(self) -> Origin:
        return self._root_origin

    def stop_request(self) -> StopRequested | None:
        return _parse_stop_request(self._core)

    def publish[V](
        self, published: PublishedValue[V], value: V
    ) -> Ok[None] | AttemptLostClaim | InvalidCall | DeployError | TransientError | OutcomeUnknownCallAgain:
        known = _attempt_retention_class(self._core)
        candidates = (known,) if known >= 1 else tuple(range(1, 9))
        res: Any = None
        for ret_class in candidates:
            built = build_attempt_publish_call(self._run._uuid, ret_class, published, value)
            if isinstance(built, InvalidCall):
                return built
            answered, ans_meta, ans_values = self._core.run_wire_blocking(built[0], built[1])
            res = decode_attempt_publish_reply(answered, ans_meta, ans_values)
            if not _is_missing_retention_slot(res):
                return res
        return res

    def read_published[V](
        self, published: PublishedValue[V]
    ) -> Ok[V] | NotPublishedYet | ValueErased | InvalidCall | DeployError | TransientError:
        known = _attempt_retention_class(self._core)
        candidates = (known,) if known >= 1 else tuple(range(1, 9))
        res: Any = None
        for ret_class in candidates:
            meta, values = build_attempt_read_published_call(self._run._uuid, ret_class, published)
            answered, ans_meta, ans_values = self._core.run_wire_blocking(meta, values)
            res = decode_attempt_read_published_reply(answered, ans_meta, ans_values, published)
            if not isinstance(res, NotPublishedYet):
                return res
        return res


# --- Durable functions


def _record_return_type(compute: Callable[[], Any]) -> object:
    try:
        hints = typing.get_type_hints(compute)
        return hints.get('return', object)
    except Exception:
        return object


def _td_us_ctx(td: timedelta) -> int:
    return (td.days * 86_400 + td.seconds) * 1_000_000 + td.microseconds


def _encode_until_first(until: timedelta | datetime) -> wc.CtxWaitFirstReqUntil:
    if isinstance(until, timedelta):
        return wc.CtxWaitFirstReqUntilBound(
            target=wc.CtxWaitFirstReqUntilBoundTargetAfterDuration(duration_micros=_td_us_ctx(until))
        )
    return wc.CtxWaitFirstReqUntilBound(target=wc.CtxWaitFirstReqUntilBoundTargetUntil(instant=until))


def _encode_until_all(until: timedelta | datetime | None) -> wc.CtxWaitAllReqUntil:
    if until is None:
        return wc.CtxWaitAllReqUntilNoTimeBound()
    if isinstance(until, timedelta):
        return wc.CtxWaitAllReqUntilBound(
            target=wc.CtxWaitAllReqUntilBoundTargetAfterDuration(duration_micros=_td_us_ctx(until))
        )
    return wc.CtxWaitAllReqUntilBound(target=wc.CtxWaitAllReqUntilBoundTargetUntil(instant=until))


def _encode_sleep_target(until: timedelta | datetime) -> wc.CtxSleepReqTarget:
    if isinstance(until, timedelta):
        return wc.CtxSleepReqTargetAfterDuration(duration_micros=_td_us_ctx(until))
    return wc.CtxSleepReqTargetUntil(instant=until)


def _encode_read_other_state(run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> tuple[bytes, bytes]:
    if isinstance(run, WorkflowRunRef):
        return wc.encode_ctx_read_other_run(
            wc.CtxReadOtherRunReq(
                target=wc.CtxReadOtherRunReqTargetWorkflowRun(
                    run=wc.CtxReadOtherRunReqTargetWorkflowRunRun(
                        workflow_run_id=run.id._uuid,
                        retention=encode_ctx_retention(
                            retention_of_ref(run),
                            wc.CtxReadOtherRunReqTargetWorkflowRunRunRetentionDays,
                            wc.CtxReadOtherRunReqTargetWorkflowRunRunRetentionForever,
                        ),
                    ),
                    workflow_name=run.workflow_name,
                ),
                what=wc.CtxReadOtherRunReqWhatState(),
            )
        )
    return wc.encode_ctx_read_other_run(
        wc.CtxReadOtherRunReq(
            target=wc.CtxReadOtherRunReqTargetTaskRun(
                run=wc.CtxReadOtherRunReqTargetTaskRunRun(
                    task_run_id=run.id._uuid,
                    retention=encode_ctx_retention(
                        retention_of_ref(run),
                        wc.CtxReadOtherRunReqTargetTaskRunRunRetentionDays,
                        wc.CtxReadOtherRunReqTargetTaskRunRunRetentionForever,
                    ),
                ),
                task_name=run.task_name,
            ),
            what=wc.CtxReadOtherRunReqWhatState(),
        )
    )


def _encode_read_other_published(
    run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
    published: PublishedValue[Any],
) -> tuple[bytes, bytes]:
    if isinstance(run, WorkflowRunRef):
        return wc.encode_ctx_read_other_run(
            wc.CtxReadOtherRunReq(
                target=wc.CtxReadOtherRunReqTargetWorkflowRun(
                    run=wc.CtxReadOtherRunReqTargetWorkflowRunRun(
                        workflow_run_id=run.id._uuid,
                        retention=encode_ctx_retention(
                            retention_of_ref(run),
                            wc.CtxReadOtherRunReqTargetWorkflowRunRunRetentionDays,
                            wc.CtxReadOtherRunReqTargetWorkflowRunRunRetentionForever,
                        ),
                    ),
                    workflow_name=run.workflow_name,
                ),
                what=wc.CtxReadOtherRunReqWhatPublishedValue(value_name=published.name),
            )
        )
    return wc.encode_ctx_read_other_run(
        wc.CtxReadOtherRunReq(
            target=wc.CtxReadOtherRunReqTargetTaskRun(
                run=wc.CtxReadOtherRunReqTargetTaskRunRun(
                    task_run_id=run.id._uuid,
                    retention=encode_ctx_retention(
                        retention_of_ref(run),
                        wc.CtxReadOtherRunReqTargetTaskRunRunRetentionDays,
                        wc.CtxReadOtherRunReqTargetTaskRunRunRetentionForever,
                    ),
                ),
                task_name=run.task_name,
            ),
            what=wc.CtxReadOtherRunReqWhatPublishedValue(value_name=published.name),
        )
    )


def _encode_cmd_wf(
    run: WorkflowRunRef[object, object, object],
    action: wc.CtxCommandWorkflowRunReqAction,
    reason: str,
) -> tuple[bytes, bytes]:
    return wc.encode_ctx_command_workflow_run(
        wc.CtxCommandWorkflowRunReq(
            target=wc.CtxCommandWorkflowRunReqTarget(
                workflow_run_id=run.id._uuid,
                retention=encode_ctx_retention(
                    retention_of_ref(run),
                    wc.CtxCommandWorkflowRunReqTargetRetentionDays,
                    wc.CtxCommandWorkflowRunReqTargetRetentionForever,
                ),
            ),
            action=action,
            reason=reason,
        )
    )


def _running_steps_ctx(running_steps: RunningSteps | None) -> Literal['WAITING_OR_CLAIMED_ONLY', 'INCLUDE_RUNNING']:
    return 'WAITING_OR_CLAIMED_ONLY' if running_steps is RunningSteps.LET_RUNNING_STEPS_FINISH else 'INCLUDE_RUNNING'


def _decode_publish_ans(m: bytes, v: bytes) -> Ok[None] | InvalidCall:
    ans = wc.decode_ctx_publish_answer(m, v)
    if isinstance(ans, wc.CtxPublishAnsValueTooLarge):
        return InvalidCall(
            code=cast('Any', RefusalCode.VALUE_TOO_LARGE),
            field='value',
            subject=RefusalSubject(call=CallName.PUBLISH, target=None),
            detail=f'stored value {ans.stored_bytes} bytes exceeds limit {ans.limit_bytes}',
        )
    return Ok(None)


def _ctx_invalid_input(call: CallName, field_name: str, detail: str) -> InvalidCall:
    return InvalidCall(
        code=cast('Any', RefusalCode.INPUT_REFUSED),
        field=field_name,
        subject=RefusalSubject(call=call, target=None),
        detail=detail,
    )


@final
class AsyncWorkflowContext:
    """Context of an `async def` durable function body."""

    __slots__ = ('_eng',)
    _eng: DurableContextEngine

    def __init__(self, engine: DurableContextEngine) -> None:
        self._eng = engine

    async def run_step[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        deadline: Deadline | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> StepOutcome[T, E]:
        meta, values = self._eng.encode_run_step(task, input, deadline, priority, end_hooks)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_step_answer(m, v), ok_type=task._ok_type, error_map=task._error_map
            ),
            call=CallName.SEND,
        )

    async def start_step[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        deadline: Deadline | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> Pending[StepOutcome[T, E]]:
        meta, values = self._eng.encode_start_step(task, input, deadline, priority, end_hooks)

        def _dec(m: bytes, v: bytes) -> Pending[StepOutcome[T, E]]:
            ans = wc.decode_ctx_start_step_answer(m, v)
            return Pending(
                step_seq=ans.step_seq,
                kind=ans.kind,
                task_run_id=ans.task_run_id,
                child_workflow_run_id=ans.child_workflow_run_id,
                ok_type=task._ok_type,
                error_map=task._error_map,
            )

        return cast('Pending[StepOutcome[T, E]]', await self._eng._call_async(meta, values, _dec, call=CallName.SEND))

    async def run_inline_step[In, T, E](
        self, task: Task[In, T, E], input: In, *, end_hooks: Sequence[EndHook] = ()
    ) -> StepOutcome[T, E]:
        meta, values = self._eng.encode_run_inline_step(task, input, end_hooks)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_inline_step_answer(m, v), ok_type=task._ok_type, error_map=task._error_map
            ),
            call=CallName.SEND,
        )

    async def run_database_step[In, T, E](
        self, task: DatabaseStepTask[In, T, E], input: In, *, end_hooks: Sequence[EndHook] = ()
    ) -> StepOutcome[T, E]:
        meta, values = self._eng.encode_run_database_step(task, input, end_hooks)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_database_step_answer(m, v), ok_type=task._ok_type, error_map=task._error_map
            ),
            call=CallName.SEND,
        )

    async def run_child[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        deadline: timedelta | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> RunEnd[T, E]:
        meta, values = self._eng.encode_run_child(workflow, input, deadline, end_hooks)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_child_answer(m, v), ok_type=workflow._ok_type, error_map=workflow._error_map
            ),
            call=CallName.START,
        )

    async def start_child[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> Pending[RunEnd[T, E]]:
        meta, values = self._eng.encode_start_child(workflow, input, when_parent_ends, deadline, end_hooks)

        def _dec(m: bytes, v: bytes) -> Pending[RunEnd[T, E]]:
            ans = wc.decode_ctx_start_child_answer(m, v)
            return Pending(
                step_seq=ans.step_seq,
                kind=ans.kind,
                task_run_id=ans.task_run_id,
                child_workflow_run_id=ans.child_workflow_run_id,
                ok_type=workflow._ok_type,
                error_map=workflow._error_map,
            )

        return cast('Pending[RunEnd[T, E]]', await self._eng._call_async(meta, values, _dec, call=CallName.START))

    @overload
    async def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | RunLimitFull | InvalidCall: ...
    @overload
    async def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | KeyConflict | RunLimitFull | InvalidCall: ...
    async def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_send(task, input, key, deadline, delay, priority, retention, queue)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.SEND, 'input', str(err))
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_send_answer(wc.decode_ctx_send_answer(m, v), task, retention=retention),
            call=CallName.SEND,
            allow_invalid_call=True,
        )

    @overload
    async def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | RunLimitFull | InvalidCall: ...
    @overload
    async def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | KeyConflict | RunLimitFull | InvalidCall: ...
    async def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_start(workflow, input, key, deadline, delay, priority, retention)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.START, 'input', str(err))
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_start_answer(wc.decode_ctx_start_answer(m, v), workflow, retention=retention),
            call=CallName.START,
            allow_invalid_call=True,
        )

    @overload
    async def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignalSent] | _RecordedSignalRefusal: ...
    @overload
    async def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignalAwaitingReply[R]] | _RecordedSignalRefusal: ...
    async def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_signal(run, payload, match_key, dedup_key)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.SIGNAL, 'payload', str(err))
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_signal_answer(wc.decode_ctx_signal_answer(m, v), run, payload),
            call=CallName.SIGNAL,
            allow_invalid_call=True,
        )

    @overload
    async def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent]] | _RecordedSignalOrStartRefusal: ...
    @overload
    async def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]]] | _RecordedSignalOrStartRefusal: ...
    async def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_signal_or_start(workflow, input, payload, key, match_key, dedup_key)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.SIGNAL_OR_START, 'input', str(err))
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_signal_or_start_answer(
                wc.decode_ctx_signal_or_start_answer(m, v), workflow, payload
            ),
            call=CallName.SIGNAL_OR_START,
            allow_invalid_call=True,
        )

    @overload
    async def state(self, run: TaskRunRef[object, object, object]) -> Ok[TaskRunState] | RecordedRefusal: ...
    @overload
    async def state(self, run: WorkflowRunRef[object, object, object]) -> Ok[WorkflowRunState] | RecordedRefusal: ...
    async def state(self, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> Any:
        meta, values = _encode_read_other_state(run)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_read_state_answer(wc.decode_ctx_read_other_run_answer(m, v), run),
            call=CallName.STATE,
            allow_invalid_call=True,
        )

    async def published[V](
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
    ) -> Ok[V] | NotPublishedYet | ValueErased | RecordedRefusal:
        meta, values = _encode_read_other_published(run, published)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_read_published_answer(wc.decode_ctx_read_other_run_answer(m, v), published, run),
            call=CallName.PUBLISHED,
            allow_invalid_call=True,
        )

    async def publish[V](self, published: PublishedValue[V], value: V) -> Ok[None] | InvalidCall:
        try:
            raw = encode_value(value)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.PUBLISH, 'value', str(err))
        meta, values = wc.encode_ctx_publish(wc.CtxPublishReq(name=published.name, plain_value=raw))
        return cast(
            'Ok[None] | InvalidCall',
            await self._eng._call_async(
                meta,
                values,
                _decode_publish_ans,
                call=CallName.PUBLISH,
                allow_invalid_call=True,
            ),
        )

    async def reply[R](self, received: SignalReceived[Signal[R]], value: R) -> Ok[None] | SignalAlreadyReplied:
        raw = encode_value(value)
        meta, values = wc.encode_ctx_reply(
            wc.CtxReplyReq(
                received=wc.CtxReplyReqReceived(
                    signal_seq=received._signal_seq,
                    payload=received._raw_payload,
                    match_key=received.match_key,
                    sent_at=received.sent_at,
                    dedup_digest=received._dedup_digest if received._dedup_digest is not None else _ZERO_UUID,
                ),
                plain_value=raw,
            )
        )

        def _dec(m: bytes, v: bytes) -> Ok[None] | SignalAlreadyReplied:
            ans = wc.decode_ctx_reply_answer(m, v)
            if isinstance(ans, wc.CtxReplyAnsAlreadyReplied):
                return SignalAlreadyReplied(
                    subject=RefusalSubject(call=CallName.REPLY, target=None),
                    detail='signal already replied',
                    replied_at=ans.replied_at_micros,
                )
            return Ok(None)

        return cast('Ok[None] | SignalAlreadyReplied', await self._eng._call_async(meta, values, _dec, call=CallName.REPLY))

    @overload
    async def wait_first[A](self, a: WaitMember[A], /, *, until: timedelta | datetime) -> A | TimeReached: ...
    @overload
    async def wait_first[A, B](
        self, a: WaitMember[A], b: WaitMember[B], /, *, until: timedelta | datetime
    ) -> A | B | TimeReached: ...
    @overload
    async def wait_first[A, B, C](
        self, a: WaitMember[A], b: WaitMember[B], c: WaitMember[C], /, *, until: timedelta | datetime
    ) -> A | B | C | TimeReached: ...
    @overload
    async def wait_first[A, B, C, D](
        self, a: WaitMember[A], b: WaitMember[B], c: WaitMember[C], d: WaitMember[D], /, *, until: timedelta | datetime
    ) -> A | B | C | D | TimeReached: ...
    @overload
    async def wait_first[A, B, C, D, E](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | TimeReached: ...
    @overload
    async def wait_first[A, B, C, D, E, F](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        f: WaitMember[F],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | F | TimeReached: ...
    @overload
    async def wait_first[A, B, C, D, E, F, G](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        f: WaitMember[F],
        g: WaitMember[G],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | F | G | TimeReached: ...
    @overload
    async def wait_first[A, B, C, D, E, F, G, H](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        f: WaitMember[F],
        g: WaitMember[G],
        h: WaitMember[H],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | F | G | H | TimeReached: ...
    async def wait_first(self, *members: WaitMember[Any], until: timedelta | datetime) -> Any:
        wire_members = [encode_wait_first_member(m) for m in members]
        meta, values = wc.encode_ctx_wait_first(
            wc.CtxWaitFirstReq(members=wire_members, until=_encode_until_first(until))
        )
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_wait_first_answer(wc.decode_ctx_wait_first_answer(m, v), members),
            call=CallName.WAIT,
        )

    @overload
    async def wait_all[A, S = Never](
        self,
        a: _WaitAllMember[A],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, F, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        f: _WaitAllMember[F],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E, F] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, F, G, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        f: _WaitAllMember[F],
        g: _WaitAllMember[G],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E, F, G] | S | TimeReached: ...
    @overload
    async def wait_all[A, B, C, D, E, F, G, H, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        f: _WaitAllMember[F],
        g: _WaitAllMember[G],
        h: _WaitAllMember[H],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E, F, G, H] | S | TimeReached: ...
    async def wait_all(
        self,
        *members: _WaitAllMember[Any],
        on_signal: Sequence[_SignalArrival[Any]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> Any:
        early_seq = tuple(on_signal) if on_signal is not None else ()
        req = wc.CtxWaitAllReq(
            members=[encode_wait_all_member(m) for m in members],
            early=[encode_wait_all_early(a) for a in early_seq],
            until=_encode_until_all(until),
        )
        meta, values = wc.encode_ctx_wait_all(req)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_wait_all_answer(wc.decode_ctx_wait_all_answer(m, v), members, early_seq),
            call=CallName.WAIT,
        )

    @overload
    async def wait_all_list[A, S = Never](
        self,
        pending: Sequence[_WaitAllMember[A]],
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: None = None,
    ) -> tuple[A, ...] | S: ...
    @overload
    async def wait_all_list[A, S = Never](
        self,
        pending: Sequence[_WaitAllMember[A]],
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A, ...] | S | TimeReached: ...
    async def wait_all_list(
        self,
        pending: Sequence[_WaitAllMember[Any]],
        *,
        on_signal: Sequence[_SignalArrival[Any]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> Any:
        members = tuple(pending)
        early_seq = tuple(on_signal) if on_signal is not None else ()
        req = wc.CtxWaitAllReq(
            members=[encode_wait_all_member(m) for m in members],
            early=[encode_wait_all_early(a) for a in early_seq],
            until=_encode_until_all(until),
        )
        meta, values = wc.encode_ctx_wait_all(req)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_wait_all_answer(wc.decode_ctx_wait_all_answer(m, v), members, early_seq),
            call=CallName.WAIT,
        )

    async def stop_steps(self, *pending: Pending[object]) -> None:
        handles = [
            wc.CtxStopStepsReqHandlesItem(
                step_seq=p._step_seq,
                kind=cast('Any', p._kind),
                task_run_id=p._task_run_id,
                child_workflow_run_id=p._child_workflow_run_id,
            )
            for p in pending
        ]
        meta, values = wc.encode_ctx_stop_steps(wc.CtxStopStepsReq(handles=handles))
        await self._eng._call_async(meta, values, wc.decode_ctx_stop_steps_answer, call=CallName.CANCEL_RUN)

    async def sleep(self, until: timedelta | datetime) -> None:
        meta, values = wc.encode_ctx_sleep(wc.CtxSleepReq(target=_encode_sleep_target(until)))
        await self._eng._call_async(meta, values, wc.decode_ctx_sleep_answer, call=CallName.WAIT)

    async def record[V](self, compute: Callable[[], V]) -> Ok[V] | InvalidCall:
        ret_tp = _record_return_type(compute)
        b_meta, b_values = wc.encode_ctx_record_begin(wc.CtxRecordBeginReq())
        begin_ans = await self._eng._call_async(
            b_meta, b_values, wc.decode_ctx_record_begin_answer, call=CallName.START, allow_invalid_call=True
        )
        if isinstance(begin_ans, InvalidCall):
            return begin_ans
        if isinstance(begin_ans, wc.CtxRecordBeginAnsRecorded):
            out = begin_ans.outcome
            if isinstance(out, wc.CtxRecordBeginAnsRecordedOutcomeSucceeded):
                return Ok(cast('V', decode_bytes(out.output, ret_tp)))
            if isinstance(out, wc.CtxRecordBeginAnsRecordedOutcomeFailed):
                return _ctx_invalid_input(CallName.START, 'compute', out.error_message or out.error_code)
            raise HorsiesDefect('ctx.record', f'unexpected recorded outcome {type(out).__name__}')
        slot = cast('wc.CtxRecordBeginAnsComputeNow', begin_ans).slot
        try:
            val = compute()
            raw = encode_value(val)
        except Exception as exc:
            f_meta, f_values = wc.encode_ctx_record_finish(
                wc.CtxRecordFinishReq(
                    slot=slot,
                    computed=wc.CtxRecordFinishReqComputedRaised(
                        error_type=type(exc).__name__, message=str(exc)
                    ),
                )
            )
            await self._eng._call_async(
                f_meta, f_values, wc.decode_ctx_record_finish_answer, call=CallName.START, allow_invalid_call=True
            )
            raise
        f_meta, f_values = wc.encode_ctx_record_finish(
            wc.CtxRecordFinishReq(slot=slot, computed=wc.CtxRecordFinishReqComputedValue(value=raw))
        )
        fin = await self._eng._call_async(
            f_meta, f_values, wc.decode_ctx_record_finish_answer, call=CallName.START, allow_invalid_call=True
        )
        if isinstance(fin, InvalidCall):
            return fin
        return Ok(val)

    async def now(self) -> datetime:
        meta, values = wc.encode_ctx_now(wc.CtxNowReq())
        return cast('datetime', await self._eng._call_async(meta, values, wc.decode_ctx_now_answer, call=CallName.DATABASE_TIME))

    async def new_id(self) -> UUID:
        meta, values = wc.encode_ctx_new_id(wc.CtxNewIdReq())
        return cast('UUID', await self._eng._call_async(meta, values, wc.decode_ctx_new_id_answer, call=CallName.START))

    async def patch_applies(self, patch: Patch) -> bool:
        meta, values = wc.encode_ctx_patch_applies(wc.CtxPatchAppliesReq(patch_id=patch._name))
        return cast('bool', await self._eng._call_async(meta, values, wc.decode_ctx_patch_applies_answer, call=CallName.START))

    def segment_steps_left(self) -> int:
        return self._eng.segment_steps_left()

    def new_segment[In](
        self, workflow: DurableFunction[In, object, object], input: In
    ) -> Ok[NewSegment] | NewSegmentWithOpenSteps:
        return self._eng.new_segment(workflow, input)

    def origin(self) -> Origin:
        return self._eng._origin

    def root_origin(self) -> Origin:
        return self._eng._root_origin

    @overload
    async def cancel(
        self, run: TaskRunRef[object, object, object], *, scope: CancelScope, reason: str
    ) -> RecordedCommandResult[CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun]: ...
    @overload
    async def cancel(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]: ...
    async def cancel(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        *,
        scope: CancelScope | None = None,
        running_steps: RunningSteps | None = None,
        reason: str,
    ) -> Any:
        if isinstance(run, TaskRunRef):
            sc: Literal['STOP_IF_RUNNING', 'ONLY_IF_NOT_RUNNING'] = (
                'ONLY_IF_NOT_RUNNING' if scope is CancelScope.ONLY_IF_NOT_RUNNING else 'STOP_IF_RUNNING'
            )
            meta, values = wc.encode_ctx_cancel_task_run(
                wc.CtxCancelTaskRunReq(
                    target=wc.CtxCancelTaskRunReqTarget(
                        task_run_id=run.id._uuid,
                        retention=encode_ctx_retention(
                            retention_of_ref(run),
                            wc.CtxCancelTaskRunReqTargetRetentionDays,
                            wc.CtxCancelTaskRunReqTargetRetentionForever,
                        ),
                    ),
                    scope=sc,
                    reason=reason,
                )
            )
            return await self._eng._call_async(
                meta,
                values,
                lambda m, v: self._eng.decode_cancel_task_answer(wc.decode_ctx_cancel_task_run_answer(m, v)),
                call=CallName.CANCEL_RUN,
                allow_invalid_call=True,
            )
        meta, values = _encode_cmd_wf(
            run, wc.CtxCommandWorkflowRunReqActionCancel(running_steps=_running_steps_ctx(running_steps)), reason
        )
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.CANCEL_RUN
            ),
            call=CallName.CANCEL_RUN,
            allow_invalid_call=True,
        )

    async def pause(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = _encode_cmd_wf(run, wc.CtxCommandWorkflowRunReqActionPause(), reason)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.PAUSE_WORKFLOW_RUN
            ),
            call=CallName.PAUSE_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    async def resume(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = _encode_cmd_wf(run, wc.CtxCommandWorkflowRunReqActionResume(), reason)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.RESUME_WORKFLOW_RUN
            ),
            call=CallName.RESUME_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    async def unblock(
        self, run: WorkflowRunRef[object, object, object], *, quarantine: QuarantineId, reason: str
    ) -> RecordedCommandResult[CommandApplied, UnblockRefusal]:
        meta, values = _encode_cmd_wf(
            run, wc.CtxCommandWorkflowRunReqActionUnblock(quarantine=quarantine._event_seq), reason
        )
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.UNBLOCK_WORKFLOW_RUN
            ),
            call=CallName.UNBLOCK_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    async def fail(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = _encode_cmd_wf(
            run, wc.CtxCommandWorkflowRunReqActionFail(running_steps=_running_steps_ctx(running_steps)), reason
        )
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.FAIL_WORKFLOW_RUN
            ),
            call=CallName.FAIL_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    async def request_end(
        self, run: WorkflowRunRef[object, object, object], *, window: timedelta, reason: str
    ) -> RecordedCommandResult[EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest]:
        meta, values = wc.encode_ctx_request_end(
            wc.CtxRequestEndReq(
                target=wc.CtxRequestEndReqTarget(
                    workflow_run_id=run.id._uuid,
                    retention=encode_ctx_retention(
                        retention_of_ref(run),
                        wc.CtxRequestEndReqTargetRetentionDays,
                        wc.CtxRequestEndReqTargetRetentionForever,
                    ),
                ),
                window=window,
                reason=reason,
            )
        )
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_request_end_answer(wc.decode_ctx_request_end_answer(m, v)),
            call=CallName.REQUEST_WORKFLOW_END,
            allow_invalid_call=True,
        )

    async def move_to_version(
        self, run: WorkflowRunRef[object, object, object], *, version: int, reason: str
    ) -> RecordedCommandResult[VersionMoveRecorded, VersionMoveRefusal]:
        meta, values = _encode_cmd_wf(run, wc.CtxCommandWorkflowRunReqActionMoveToVersion(version=version), reason)
        return await self._eng._call_async(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.MOVE_WORKFLOW_TO_VERSION
            ),
            call=CallName.MOVE_WORKFLOW_TO_VERSION,
            allow_invalid_call=True,
        )


@final
class WorkflowContext:
    """Blocking form of `AsyncWorkflowContext`."""

    __slots__ = ('_eng',)
    _eng: DurableContextEngine

    def __init__(self, engine: DurableContextEngine) -> None:
        self._eng = engine

    def run_step[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        deadline: Deadline | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> StepOutcome[T, E]:
        meta, values = self._eng.encode_run_step(task, input, deadline, priority, end_hooks)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_step_answer(m, v), ok_type=task._ok_type, error_map=task._error_map
            ),
            call=CallName.SEND,
        )

    def start_step[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        deadline: Deadline | None = None,
        priority: int | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> Pending[StepOutcome[T, E]]:
        meta, values = self._eng.encode_start_step(task, input, deadline, priority, end_hooks)

        def _dec(m: bytes, v: bytes) -> Pending[StepOutcome[T, E]]:
            ans = wc.decode_ctx_start_step_answer(m, v)
            return Pending(
                step_seq=ans.step_seq,
                kind=ans.kind,
                task_run_id=ans.task_run_id,
                child_workflow_run_id=ans.child_workflow_run_id,
                ok_type=task._ok_type,
                error_map=task._error_map,
            )

        return cast('Pending[StepOutcome[T, E]]', self._eng._call_blocking(meta, values, _dec, call=CallName.SEND))

    def run_inline_step[In, T, E](
        self, task: Task[In, T, E], input: In, *, end_hooks: Sequence[EndHook] = ()
    ) -> StepOutcome[T, E]:
        meta, values = self._eng.encode_run_inline_step(task, input, end_hooks)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_inline_step_answer(m, v), ok_type=task._ok_type, error_map=task._error_map
            ),
            call=CallName.SEND,
        )

    def run_database_step[In, T, E](
        self, task: DatabaseStepTask[In, T, E], input: In, *, end_hooks: Sequence[EndHook] = ()
    ) -> StepOutcome[T, E]:
        meta, values = self._eng.encode_run_database_step(task, input, end_hooks)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_database_step_answer(m, v), ok_type=task._ok_type, error_map=task._error_map
            ),
            call=CallName.SEND,
        )

    def run_child[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        deadline: timedelta | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> RunEnd[T, E]:
        meta, values = self._eng.encode_run_child(workflow, input, deadline, end_hooks)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: decode_step_outcome_fields(
                wc.decode_ctx_run_child_answer(m, v), ok_type=workflow._ok_type, error_map=workflow._error_map
            ),
            call=CallName.START,
        )

    def start_child[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        when_parent_ends: ChildAtParentEnd,
        deadline: timedelta | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> Pending[RunEnd[T, E]]:
        meta, values = self._eng.encode_start_child(workflow, input, when_parent_ends, deadline, end_hooks)

        def _dec(m: bytes, v: bytes) -> Pending[RunEnd[T, E]]:
            ans = wc.decode_ctx_start_child_answer(m, v)
            return Pending(
                step_seq=ans.step_seq,
                kind=ans.kind,
                task_run_id=ans.task_run_id,
                child_workflow_run_id=ans.child_workflow_run_id,
                ok_type=workflow._ok_type,
                error_map=workflow._error_map,
            )

        return cast('Pending[RunEnd[T, E]]', self._eng._call_blocking(meta, values, _dec, call=CallName.START))

    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | RunLimitFull | InvalidCall: ...
    @overload
    def send[In, T, E](
        self,
        task: Task[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Ok[Sent[TaskRunRef[In, T, E]]] | KeyConflict | RunLimitFull | InvalidCall: ...
    def send(
        self,
        task: Task[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: Deadline | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
        queue: Queue | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_send(task, input, key, deadline, delay, priority, retention, queue)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.SEND, 'input', str(err))
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_send_answer(wc.decode_ctx_send_answer(m, v), task, retention=retention),
            call=CallName.SEND,
            allow_invalid_call=True,
        )

    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | RunLimitFull | InvalidCall: ...
    @overload
    def start[In, T, E](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        key: Once,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Ok[Started[WorkflowRunRef[In, T, E]]] | KeyConflict | RunLimitFull | InvalidCall: ...
    def start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        *,
        key: Once | None = None,
        deadline: timedelta | None = None,
        delay: timedelta | datetime | None = None,
        priority: int | None = None,
        retention: Retention | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_start(workflow, input, key, deadline, delay, priority, retention)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.START, 'input', str(err))
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_start_answer(wc.decode_ctx_start_answer(m, v), workflow, retention=retention),
            call=CallName.START,
            allow_invalid_call=True,
        )

    @overload
    def signal(  # pyright: ignore[reportOverlappingOverload]
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Never],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignalSent] | _RecordedSignalRefusal: ...
    @overload
    def signal[R](
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[R],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignalAwaitingReply[R]] | _RecordedSignalRefusal: ...
    def signal(
        self,
        run: WorkflowRunRef[object, object, object],
        payload: Signal[Any],
        *,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_signal(run, payload, match_key, dedup_key)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.SIGNAL, 'payload', str(err))
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_signal_answer(wc.decode_ctx_signal_answer(m, v), run, payload),
            call=CallName.SIGNAL,
            allow_invalid_call=True,
        )

    @overload
    def signal_or_start[In, T, E](  # pyright: ignore[reportOverlappingOverload]
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[Never],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalSent]] | _RecordedSignalOrStartRefusal: ...
    @overload
    def signal_or_start[In, T, E, R](
        self,
        workflow: Workflow[In, T, E],
        input: In,
        payload: Signal[R],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Ok[SignaledOrStarted[WorkflowRunRef[In, T, E], SignalAwaitingReply[R]]] | _RecordedSignalOrStartRefusal: ...
    def signal_or_start(
        self,
        workflow: Workflow[Any, Any, Any],
        input: Any,
        payload: Signal[Any],
        *,
        key: Once,
        match_key: str | None = None,
        dedup_key: str | None = None,
    ) -> Any:
        try:
            meta, values = self._eng.encode_signal_or_start(workflow, input, payload, key, match_key, dedup_key)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.SIGNAL_OR_START, 'input', str(err))
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_signal_or_start_answer(
                wc.decode_ctx_signal_or_start_answer(m, v), workflow, payload
            ),
            call=CallName.SIGNAL_OR_START,
            allow_invalid_call=True,
        )

    @overload
    def state(self, run: TaskRunRef[object, object, object]) -> Ok[TaskRunState] | RecordedRefusal: ...
    @overload
    def state(self, run: WorkflowRunRef[object, object, object]) -> Ok[WorkflowRunState] | RecordedRefusal: ...
    def state(self, run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object]) -> Any:
        meta, values = _encode_read_other_state(run)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_read_state_answer(wc.decode_ctx_read_other_run_answer(m, v), run),
            call=CallName.STATE,
            allow_invalid_call=True,
        )

    def published[V](
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        published: PublishedValue[V],
    ) -> Ok[V] | NotPublishedYet | ValueErased | RecordedRefusal:
        meta, values = _encode_read_other_published(run, published)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_read_published_answer(wc.decode_ctx_read_other_run_answer(m, v), published, run),
            call=CallName.PUBLISHED,
            allow_invalid_call=True,
        )

    def publish[V](self, published: PublishedValue[V], value: V) -> Ok[None] | InvalidCall:
        try:
            raw = encode_value(value)
        except (CodecError, ValueError, TypeError) as err:
            return _ctx_invalid_input(CallName.PUBLISH, 'value', str(err))
        meta, values = wc.encode_ctx_publish(wc.CtxPublishReq(name=published.name, plain_value=raw))
        return cast(
            'Ok[None] | InvalidCall',
            self._eng._call_blocking(
                meta,
                values,
                _decode_publish_ans,
                call=CallName.PUBLISH,
                allow_invalid_call=True,
            ),
        )

    def reply[R](self, received: SignalReceived[Signal[R]], value: R) -> Ok[None] | SignalAlreadyReplied:
        raw = encode_value(value)
        meta, values = wc.encode_ctx_reply(
            wc.CtxReplyReq(
                received=wc.CtxReplyReqReceived(
                    signal_seq=received._signal_seq,
                    payload=received._raw_payload,
                    match_key=received.match_key,
                    sent_at=received.sent_at,
                    dedup_digest=received._dedup_digest if received._dedup_digest is not None else _ZERO_UUID,
                ),
                plain_value=raw,
            )
        )

        def _dec(m: bytes, v: bytes) -> Ok[None] | SignalAlreadyReplied:
            ans = wc.decode_ctx_reply_answer(m, v)
            if isinstance(ans, wc.CtxReplyAnsAlreadyReplied):
                return SignalAlreadyReplied(
                    subject=RefusalSubject(call=CallName.REPLY, target=None),
                    detail='signal already replied',
                    replied_at=ans.replied_at_micros,
                )
            return Ok(None)

        return cast('Ok[None] | SignalAlreadyReplied', self._eng._call_blocking(meta, values, _dec, call=CallName.REPLY))

    @overload
    def wait_first[A](self, a: WaitMember[A], /, *, until: timedelta | datetime) -> A | TimeReached: ...
    @overload
    def wait_first[A, B](
        self, a: WaitMember[A], b: WaitMember[B], /, *, until: timedelta | datetime
    ) -> A | B | TimeReached: ...
    @overload
    def wait_first[A, B, C](
        self, a: WaitMember[A], b: WaitMember[B], c: WaitMember[C], /, *, until: timedelta | datetime
    ) -> A | B | C | TimeReached: ...
    @overload
    def wait_first[A, B, C, D](
        self, a: WaitMember[A], b: WaitMember[B], c: WaitMember[C], d: WaitMember[D], /, *, until: timedelta | datetime
    ) -> A | B | C | D | TimeReached: ...
    @overload
    def wait_first[A, B, C, D, E](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | TimeReached: ...
    @overload
    def wait_first[A, B, C, D, E, F](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        f: WaitMember[F],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | F | TimeReached: ...
    @overload
    def wait_first[A, B, C, D, E, F, G](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        f: WaitMember[F],
        g: WaitMember[G],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | F | G | TimeReached: ...
    @overload
    def wait_first[A, B, C, D, E, F, G, H](
        self,
        a: WaitMember[A],
        b: WaitMember[B],
        c: WaitMember[C],
        d: WaitMember[D],
        e: WaitMember[E],
        f: WaitMember[F],
        g: WaitMember[G],
        h: WaitMember[H],
        /,
        *,
        until: timedelta | datetime,
    ) -> A | B | C | D | E | F | G | H | TimeReached: ...
    def wait_first(self, *members: WaitMember[Any], until: timedelta | datetime) -> Any:
        wire_members = [encode_wait_first_member(m) for m in members]
        meta, values = wc.encode_ctx_wait_first(
            wc.CtxWaitFirstReq(members=wire_members, until=_encode_until_first(until))
        )
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_wait_first_answer(wc.decode_ctx_wait_first_answer(m, v), members),
            call=CallName.WAIT,
        )

    @overload
    def wait_all[A, S = Never](
        self,
        a: _WaitAllMember[A],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A] | S | TimeReached: ...
    @overload
    def wait_all[A, B, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B] | S | TimeReached: ...
    @overload
    def wait_all[A, B, C, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C] | S | TimeReached: ...
    @overload
    def wait_all[A, B, C, D, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D] | S | TimeReached: ...
    @overload
    def wait_all[A, B, C, D, E, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E] | S | TimeReached: ...
    @overload
    def wait_all[A, B, C, D, E, F, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        f: _WaitAllMember[F],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E, F] | S | TimeReached: ...
    @overload
    def wait_all[A, B, C, D, E, F, G, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        f: _WaitAllMember[F],
        g: _WaitAllMember[G],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E, F, G] | S | TimeReached: ...
    @overload
    def wait_all[A, B, C, D, E, F, G, H, S = Never](
        self,
        a: _WaitAllMember[A],
        b: _WaitAllMember[B],
        c: _WaitAllMember[C],
        d: _WaitAllMember[D],
        e: _WaitAllMember[E],
        f: _WaitAllMember[F],
        g: _WaitAllMember[G],
        h: _WaitAllMember[H],
        /,
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> tuple[A, B, C, D, E, F, G, H] | S | TimeReached: ...
    def wait_all(
        self,
        *members: _WaitAllMember[Any],
        on_signal: Sequence[_SignalArrival[Any]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> Any:
        early_seq = tuple(on_signal) if on_signal is not None else ()
        req = wc.CtxWaitAllReq(
            members=[encode_wait_all_member(m) for m in members],
            early=[encode_wait_all_early(a) for a in early_seq],
            until=_encode_until_all(until),
        )
        meta, values = wc.encode_ctx_wait_all(req)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_wait_all_answer(wc.decode_ctx_wait_all_answer(m, v), members, early_seq),
            call=CallName.WAIT,
        )

    @overload
    def wait_all_list[A, S = Never](
        self,
        pending: Sequence[_WaitAllMember[A]],
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: None = None,
    ) -> tuple[A, ...] | S: ...
    @overload
    def wait_all_list[A, S = Never](
        self,
        pending: Sequence[_WaitAllMember[A]],
        *,
        on_signal: Sequence[_SignalArrival[S]] | None = None,
        until: timedelta | datetime,
    ) -> tuple[A, ...] | S | TimeReached: ...
    def wait_all_list(
        self,
        pending: Sequence[_WaitAllMember[Any]],
        *,
        on_signal: Sequence[_SignalArrival[Any]] | None = None,
        until: timedelta | datetime | None = None,
    ) -> Any:
        members = tuple(pending)
        early_seq = tuple(on_signal) if on_signal is not None else ()
        req = wc.CtxWaitAllReq(
            members=[encode_wait_all_member(m) for m in members],
            early=[encode_wait_all_early(a) for a in early_seq],
            until=_encode_until_all(until),
        )
        meta, values = wc.encode_ctx_wait_all(req)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_wait_all_answer(wc.decode_ctx_wait_all_answer(m, v), members, early_seq),
            call=CallName.WAIT,
        )

    def stop_steps(self, *pending: Pending[object]) -> None:
        handles = [
            wc.CtxStopStepsReqHandlesItem(
                step_seq=p._step_seq,
                kind=cast('Any', p._kind),
                task_run_id=p._task_run_id,
                child_workflow_run_id=p._child_workflow_run_id,
            )
            for p in pending
        ]
        meta, values = wc.encode_ctx_stop_steps(wc.CtxStopStepsReq(handles=handles))
        self._eng._call_blocking(meta, values, wc.decode_ctx_stop_steps_answer, call=CallName.CANCEL_RUN)

    def sleep(self, until: timedelta | datetime) -> None:
        meta, values = wc.encode_ctx_sleep(wc.CtxSleepReq(target=_encode_sleep_target(until)))
        self._eng._call_blocking(meta, values, wc.decode_ctx_sleep_answer, call=CallName.WAIT)

    def record[V](self, compute: Callable[[], V]) -> Ok[V] | InvalidCall:
        ret_tp = _record_return_type(compute)
        b_meta, b_values = wc.encode_ctx_record_begin(wc.CtxRecordBeginReq())
        begin_ans = self._eng._call_blocking(
            b_meta, b_values, wc.decode_ctx_record_begin_answer, call=CallName.START, allow_invalid_call=True
        )
        if isinstance(begin_ans, InvalidCall):
            return begin_ans
        if isinstance(begin_ans, wc.CtxRecordBeginAnsRecorded):
            out = begin_ans.outcome
            if isinstance(out, wc.CtxRecordBeginAnsRecordedOutcomeSucceeded):
                return Ok(cast('V', decode_bytes(out.output, ret_tp)))
            if isinstance(out, wc.CtxRecordBeginAnsRecordedOutcomeFailed):
                return _ctx_invalid_input(CallName.START, 'compute', out.error_message or out.error_code)
            raise HorsiesDefect('ctx.record', f'unexpected recorded outcome {type(out).__name__}')
        slot = cast('wc.CtxRecordBeginAnsComputeNow', begin_ans).slot
        try:
            val = compute()
            raw = encode_value(val)
        except Exception as exc:
            f_meta, f_values = wc.encode_ctx_record_finish(
                wc.CtxRecordFinishReq(
                    slot=slot,
                    computed=wc.CtxRecordFinishReqComputedRaised(
                        error_type=type(exc).__name__, message=str(exc)
                    ),
                )
            )
            self._eng._call_blocking(
                f_meta, f_values, wc.decode_ctx_record_finish_answer, call=CallName.START, allow_invalid_call=True
            )
            raise
        f_meta, f_values = wc.encode_ctx_record_finish(
            wc.CtxRecordFinishReq(slot=slot, computed=wc.CtxRecordFinishReqComputedValue(value=raw))
        )
        fin = self._eng._call_blocking(
            f_meta, f_values, wc.decode_ctx_record_finish_answer, call=CallName.START, allow_invalid_call=True
        )
        if isinstance(fin, InvalidCall):
            return fin
        return Ok(val)

    def now(self) -> datetime:
        meta, values = wc.encode_ctx_now(wc.CtxNowReq())
        return cast('datetime', self._eng._call_blocking(meta, values, wc.decode_ctx_now_answer, call=CallName.DATABASE_TIME))

    def new_id(self) -> UUID:
        meta, values = wc.encode_ctx_new_id(wc.CtxNewIdReq())
        return cast('UUID', self._eng._call_blocking(meta, values, wc.decode_ctx_new_id_answer, call=CallName.START))

    def patch_applies(self, patch: Patch) -> bool:
        meta, values = wc.encode_ctx_patch_applies(wc.CtxPatchAppliesReq(patch_id=patch._name))
        return cast('bool', self._eng._call_blocking(meta, values, wc.decode_ctx_patch_applies_answer, call=CallName.START))

    def segment_steps_left(self) -> int:
        return self._eng.segment_steps_left()

    def new_segment[In](
        self, workflow: DurableFunction[In, object, object], input: In
    ) -> Ok[NewSegment] | NewSegmentWithOpenSteps:
        return self._eng.new_segment(workflow, input)

    def origin(self) -> Origin:
        return self._eng._origin

    def root_origin(self) -> Origin:
        return self._eng._root_origin

    @overload
    def cancel(
        self, run: TaskRunRef[object, object, object], *, scope: CancelScope, reason: str
    ) -> RecordedCommandResult[CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun]: ...
    @overload
    def cancel(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]: ...
    def cancel(
        self,
        run: TaskRunRef[object, object, object] | WorkflowRunRef[object, object, object],
        *,
        scope: CancelScope | None = None,
        running_steps: RunningSteps | None = None,
        reason: str,
    ) -> Any:
        if isinstance(run, TaskRunRef):
            sc: Literal['STOP_IF_RUNNING', 'ONLY_IF_NOT_RUNNING'] = (
                'ONLY_IF_NOT_RUNNING' if scope is CancelScope.ONLY_IF_NOT_RUNNING else 'STOP_IF_RUNNING'
            )
            meta, values = wc.encode_ctx_cancel_task_run(
                wc.CtxCancelTaskRunReq(
                    target=wc.CtxCancelTaskRunReqTarget(
                        task_run_id=run.id._uuid,
                        retention=encode_ctx_retention(
                            retention_of_ref(run),
                            wc.CtxCancelTaskRunReqTargetRetentionDays,
                            wc.CtxCancelTaskRunReqTargetRetentionForever,
                        ),
                    ),
                    scope=sc,
                    reason=reason,
                )
            )
            return self._eng._call_blocking(
                meta,
                values,
                lambda m, v: self._eng.decode_cancel_task_answer(wc.decode_ctx_cancel_task_run_answer(m, v)),
                call=CallName.CANCEL_RUN,
                allow_invalid_call=True,
            )
        meta, values = _encode_cmd_wf(
            run, wc.CtxCommandWorkflowRunReqActionCancel(running_steps=_running_steps_ctx(running_steps)), reason
        )
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.CANCEL_RUN
            ),
            call=CallName.CANCEL_RUN,
            allow_invalid_call=True,
        )

    def pause(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = _encode_cmd_wf(run, wc.CtxCommandWorkflowRunReqActionPause(), reason)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.PAUSE_WORKFLOW_RUN
            ),
            call=CallName.PAUSE_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    def resume(
        self, run: WorkflowRunRef[object, object, object], *, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = _encode_cmd_wf(run, wc.CtxCommandWorkflowRunReqActionResume(), reason)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.RESUME_WORKFLOW_RUN
            ),
            call=CallName.RESUME_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    def unblock(
        self, run: WorkflowRunRef[object, object, object], *, quarantine: QuarantineId, reason: str
    ) -> RecordedCommandResult[CommandApplied, UnblockRefusal]:
        meta, values = _encode_cmd_wf(
            run, wc.CtxCommandWorkflowRunReqActionUnblock(quarantine=quarantine._event_seq), reason
        )
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.UNBLOCK_WORKFLOW_RUN
            ),
            call=CallName.UNBLOCK_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    def fail(
        self, run: WorkflowRunRef[object, object, object], *, running_steps: RunningSteps, reason: str
    ) -> RecordedCommandResult[CommandApplied, CommandNotAllowedInState]:
        meta, values = _encode_cmd_wf(
            run, wc.CtxCommandWorkflowRunReqActionFail(running_steps=_running_steps_ctx(running_steps)), reason
        )
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.FAIL_WORKFLOW_RUN
            ),
            call=CallName.FAIL_WORKFLOW_RUN,
            allow_invalid_call=True,
        )

    def request_end(
        self, run: WorkflowRunRef[object, object, object], *, window: timedelta, reason: str
    ) -> RecordedCommandResult[EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest]:
        meta, values = wc.encode_ctx_request_end(
            wc.CtxRequestEndReq(
                target=wc.CtxRequestEndReqTarget(
                    workflow_run_id=run.id._uuid,
                    retention=encode_ctx_retention(
                        retention_of_ref(run),
                        wc.CtxRequestEndReqTargetRetentionDays,
                        wc.CtxRequestEndReqTargetRetentionForever,
                    ),
                ),
                window=window,
                reason=reason,
            )
        )
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_request_end_answer(wc.decode_ctx_request_end_answer(m, v)),
            call=CallName.REQUEST_WORKFLOW_END,
            allow_invalid_call=True,
        )

    def move_to_version(
        self, run: WorkflowRunRef[object, object, object], *, version: int, reason: str
    ) -> RecordedCommandResult[VersionMoveRecorded, VersionMoveRefusal]:
        meta, values = _encode_cmd_wf(run, wc.CtxCommandWorkflowRunReqActionMoveToVersion(version=version), reason)
        return self._eng._call_blocking(
            meta,
            values,
            lambda m, v: self._eng.decode_command_wf_answer(
                wc.decode_ctx_command_workflow_run_answer(m, v), CallName.MOVE_WORKFLOW_TO_VERSION
            ),
            call=CallName.MOVE_WORKFLOW_TO_VERSION,
            allow_invalid_call=True,
        )


# --- Graphs


class Node:
    """A graph node being built; as a join member it requires this node to complete."""

    __slots__ = ('_id', '_step_seq', '_builder_id')
    _id: str
    _step_seq: int
    _builder_id: int

    def __init__(self, node_id: str, step_seq: int, builder_id: int) -> None:
        self._id = node_id
        self._step_seq = step_seq
        self._builder_id = builder_id

    @property
    def id(self) -> str:
        return self._id

    def ended(self) -> Ended:
        """Join member satisfied when this node ends with any outcome."""
        return Ended(self)


@final
class Ended:
    """Join member satisfied when a node ends with any outcome (`node.ended()`)."""

    __slots__ = ('_node',)
    _node: Node

    def __init__(self, node: Node) -> None:
        self._node = node


type _JoinMember = Node | Ended | Join


@final
class WorkNode[T, E](Node):
    """Graph node running a task or child workflow."""

    __slots__ = ()

    def value(self) -> T:
        """Placeholder for the node's output inside a downstream node's input."""
        return cast('T', NodeBindingPlaceholder(kind='NODE_VALUE', builder_id=self._builder_id, node_id=self._id))

    def outcome(self) -> NodeOutcome[T, E]:
        """Placeholder for the node's full outcome inside a downstream node's input."""
        return cast(
            'NodeOutcome[T, E]',
            NodeBindingPlaceholder(kind='NODE_OUTCOME', builder_id=self._builder_id, node_id=self._id),
        )


@final
class SignalWaitNode[S](Node):
    """Graph node waiting for a signal (no reply)."""

    __slots__ = ()

    def value(self) -> S:
        return cast('S', NodeBindingPlaceholder(kind='NODE_VALUE', builder_id=self._builder_id, node_id=self._id))


@final
class SleepNode(Node):
    """Graph node waiting until its duration (from becoming ready) or timestamp elapses."""

    __slots__ = ()


@final
class JoinNode(Node):
    """Graph node holding a reusable join; completes when its join holds."""

    __slots__ = ()


class Join:
    """Dependency or completion rule for `waits_for` and `completes_when`."""

    __slots__ = ('_members',)
    _members: tuple[_JoinMember, ...]

    def __init__(self, members: tuple[_JoinMember, ...]) -> None:
        self._members = members


@final
class AllOf(Join):
    __slots__ = ()

    def __init__(self, *members: _JoinMember) -> None:
        super().__init__(members)


@final
class AnyOf(Join):
    __slots__ = ()

    def __init__(self, *members: _JoinMember) -> None:
        super().__init__(members)


@final
class QuorumOf(Join):
    """Holds when at least `min_completed` members hold (completed nodes, `.ended()` nodes, or nested joins)."""

    __slots__ = ('_min_completed',)
    _min_completed: int

    def __init__(self, min_completed: int, *members: _JoinMember) -> None:
        super().__init__(members)
        self._min_completed = min_completed


def outcomes_of[T, E](nodes: Sequence[WorkNode[T, E]]) -> tuple[NodeOutcome[T, E], ...]:
    """Placeholder for the outcomes of `nodes` in order, for use in a downstream node's input."""
    builder_id = nodes[0]._builder_id if nodes else 0
    for n in nodes:
        if n._builder_id != builder_id:
            raise HorsiesDefect('outcomes_of', 'NODE_OF_ANOTHER_BUILDER: nodes come from different GraphBuilders')
    return cast(
        'tuple[NodeOutcome[T, E], ...]',
        NodeBindingPlaceholder(
            kind='OUTCOMES_OF',
            builder_id=builder_id,
            node_ids=tuple(n.id for n in nodes),
        ),
    )


def values_of[T](nodes: Sequence[WorkNode[T, object]]) -> tuple[T, ...]:
    """Placeholder for the values of `nodes` in order, for use in a downstream node's input."""
    builder_id = nodes[0]._builder_id if nodes else 0
    for n in nodes:
        if n._builder_id != builder_id:
            raise HorsiesDefect('values_of', 'NODE_OF_ANOTHER_BUILDER: nodes come from different GraphBuilders')
    return cast(
        'tuple[T, ...]',
        NodeBindingPlaceholder(
            kind='VALUES_OF',
            builder_id=builder_id,
            node_ids=tuple(n.id for n in nodes),
        ),
    )


@final
class GraphEnd[T]:
    """Graph end rule: its output node and completion join."""

    __slots__ = ('_output', '_completes_when')
    _output: WorkNode[T, Any]
    _completes_when: Join

    def __init__(self, output: WorkNode[T, Any], completes_when: Join) -> None:
        self._output = output
        self._completes_when = completes_when

    def _value(self) -> T:
        raise HorsiesDefect('GraphEnd._value', 'type-check marker only')


@final
class GraphBuilder:
    """Builds up to 10,000 nodes for one graph run from its input (unique node ids, 1 to 255 bytes)."""

    __slots__ = ('_state',)
    _state: GraphBuildState

    def __init__(self, state: GraphBuildState) -> None:
        self._state = state

    def task[In, T, E](
        self,
        node_id: str,
        task: Task[In, T, E],
        input: In,
        *,
        waits_for: Join | None = None,
        deadline: Deadline | None = None,
        publish_as: PublishedValue[T] | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> WorkNode[T, E]:
        seq = self._state.add_task(
            node_id, task, input, waits_for=waits_for, deadline=deadline, publish_as=publish_as, end_hooks=end_hooks
        )
        return WorkNode(node_id, seq, self._state.builder_id)

    def child[In, T, E](
        self,
        node_id: str,
        workflow: Workflow[In, T, E],
        input: In,
        *,
        waits_for: Join | None = None,
        deadline: timedelta | None = None,
        end_hooks: Sequence[EndHook] = (),
    ) -> WorkNode[T, E | EndJoinNotMet]:
        seq = self._state.add_child(
            node_id, workflow, input, waits_for=waits_for, deadline=deadline, end_hooks=end_hooks
        )
        return WorkNode(node_id, seq, self._state.builder_id)

    def signal_wait[S: Signal[Never]](
        self,
        node_id: str,
        signal: type[S],
        *,
        until: timedelta | datetime,
        match_key: str | None = None,
        waits_for: Join | None = None,
    ) -> SignalWaitNode[S]:
        seq = self._state.add_signal_wait(node_id, signal, until=until, match_key=match_key, waits_for=waits_for)
        return SignalWaitNode(node_id, seq, self._state.builder_id)

    def sleep(self, node_id: str, until: timedelta | datetime, *, waits_for: Join | None = None) -> SleepNode:
        seq = self._state.add_sleep(node_id, until, waits_for=waits_for)
        return SleepNode(node_id, seq, self._state.builder_id)

    def join(self, node_id: str, join: Join) -> JoinNode:
        seq = self._state.add_join(node_id, join)
        return JoinNode(node_id, seq, self._state.builder_id)

    def end[T](self, *, output: WorkNode[T, object], completes_when: Join) -> GraphEnd[T]:
        self._state.set_end(output=output, completes_when=completes_when)
        return GraphEnd(output, completes_when)

    def origin(self) -> Origin:
        return self._state.origin

    def root_origin(self) -> Origin:
        return self._state.root_origin


# --- End hook inputs


@final
class RunEndHookInput[In, T, E]:
    """Input passed to a workflow run end hook: the run ref, its input, and how it ended."""

    __slots__ = ('_run', '_input', '_end', '_end_kind')
    _run: WorkflowRunRef[In, T, E]
    _input: In
    _end: RunEnd[T, E]
    _end_kind: RunEndKind

    def __init__(
        self,
        *,
        run: WorkflowRunRef[In, T, E],
        input: In,
        end: RunEnd[T, E],
        end_kind: RunEndKind,
    ) -> None:
        self._run = run
        self._input = input
        self._end = end
        self._end_kind = end_kind

    @property
    def run(self) -> WorkflowRunRef[In, T, E]:
        return self._run

    @property
    def input(self) -> In:
        return self._input

    @property
    def end(self) -> RunEnd[T, E]:
        return self._end

    @property
    def end_kind(self) -> RunEndKind:
        return self._end_kind


@final
class StepEndHookInput[In, T, E]:
    """Input passed to a step end hook: the workflow run id, 1-based `step`, its input, and how it ended."""

    __slots__ = ('_run', '_step', '_input', '_end', '_end_kind')
    _run: WorkflowRunId
    _step: int
    _input: In
    _end: RunEnd[T, E] | ChildStepReleased
    _end_kind: StepEndKind

    def __init__(
        self,
        *,
        run: WorkflowRunId,
        step: int,
        input: In,
        end: RunEnd[T, E] | ChildStepReleased,
        end_kind: StepEndKind,
    ) -> None:
        self._run = run
        self._step = step
        self._input = input
        self._end = end
        self._end_kind = end_kind

    @property
    def run(self) -> WorkflowRunId:
        return self._run

    @property
    def step(self) -> int:
        return self._step

    @property
    def input(self) -> In:
        return self._input

    @property
    def end(self) -> RunEnd[T, E] | ChildStepReleased:
        return self._end

    @property
    def end_kind(self) -> StepEndKind:
        return self._end_kind
