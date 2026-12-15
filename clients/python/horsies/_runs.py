"""Run ids, typed refs, run ends, states, call answers, and lifecycle events."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Literal, Never, cast, final

import horsies._core as _core
from horsies._catalog.catalog import (
    PROCESS_LOSS_CODES as PROCESS_LOSS_CODES,
    BuiltInCode as BuiltInCode,
    CancelCause as CancelCause,
    ChildProcessExitKind as ChildProcessExitKind,
    DeadlineCause as DeadlineCause,
    ExecutionKind as ExecutionKind,
    LimitPlace as LimitPlace,
    QuarantineReason as QuarantineReason,
    RefusalCode as RefusalCode,
    RunEndKind as RunEndKind,
    TaskRunStateCode as TaskRunStateCode,
    WakeUpEndCode as WakeUpEndCode,
    WhenFull as WhenFull,
    WorkflowCommand as WorkflowCommand,
    WorkflowFailureCause as WorkflowFailureCause,
    WorkflowRunStateCode as WorkflowRunStateCode,
)

if TYPE_CHECKING:
    from horsies._definitions import Retention
    from horsies._results import InvalidCall, Ok, ValueErased


def _make_parse_refusal(err: ValueError, field: str = 'text') -> InvalidCall:
    from horsies._results import CallName, InvalidCall, RefusalSubject

    msg = str(err)
    code_text, _, detail = msg.partition('|')
    if not detail:
        code_text = RefusalCode.TEXT_FORM_MALFORMED.value
        detail = msg
    try:
        code = RefusalCode(code_text)
    except ValueError:
        code = RefusalCode.TEXT_FORM_MALFORMED
    return InvalidCall(
        code=cast(Any, code),
        field=field,
        subject=RefusalSubject(call=CallName.PARSE, target=None),
        detail=detail,
    )


@final
class TaskRunId:
    """Opaque id of a task run. `to_text()` serializes it; `parse` reads it back."""

    __slots__ = ('_uuid',)
    _uuid: uuid.UUID

    def __init__(self, _uuid: uuid.UUID) -> None:
        self._uuid = _uuid

    @classmethod
    def _from_uuid(cls, value: uuid.UUID) -> TaskRunId:
        return cls(value)

    def to_text(self) -> str:
        return _core.format_task_run_id(self._uuid)

    @staticmethod
    def parse(text: str) -> Ok[TaskRunId] | InvalidCall:
        """Parses a task run id; refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, or `TEXT_FROM_NEWER_FORMAT`."""
        from horsies._results import Ok

        try:
            parsed = _core.parse_task_run_id(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(TaskRunId(parsed))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, TaskRunId) and self._uuid == other._uuid

    def __hash__(self) -> int:
        return hash(('TaskRunId', self._uuid))

    def __repr__(self) -> str:
        return f'TaskRunId({self.to_text()!r})'


@final
class WorkflowRunId:
    """Opaque id of a workflow run (graph or durable function)."""

    __slots__ = ('_uuid',)
    _uuid: uuid.UUID

    def __init__(self, _uuid: uuid.UUID) -> None:
        self._uuid = _uuid

    @classmethod
    def _from_uuid(cls, value: uuid.UUID) -> WorkflowRunId:
        return cls(value)

    def to_text(self) -> str:
        return _core.format_workflow_run_id(self._uuid)

    @staticmethod
    def parse(text: str) -> Ok[WorkflowRunId] | InvalidCall:
        """Parses a workflow run id; refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, or `TEXT_FROM_NEWER_FORMAT`."""
        from horsies._results import Ok

        try:
            parsed = _core.parse_workflow_run_id(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(WorkflowRunId(parsed))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, WorkflowRunId) and self._uuid == other._uuid

    def __hash__(self) -> int:
        return hash(('WorkflowRunId', self._uuid))

    def __repr__(self) -> str:
        return f'WorkflowRunId({self.to_text()!r})'


@final
class TaskRunRef[In, T, E]:
    """Typed reference to a task run (`In`, `T`, `E`). Made by `task.ref(id)` or returned by a send."""

    __slots__ = ('_id', '_task_name', '_definition', '_retention')
    _id: TaskRunId
    _task_name: str
    _definition: object | None
    _retention: Retention | None

    def __init__(
        self,
        run_id: TaskRunId,
        task_name: str,
        definition: object | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._id = run_id
        self._task_name = task_name
        self._definition = definition
        self._retention = retention

    @property
    def id(self) -> TaskRunId:
        return self._id

    @property
    def task_name(self) -> str:
        return self._task_name

    @staticmethod
    def of_id(id: TaskRunId) -> TaskRunRef[EncodedValue, EncodedValue, EncodedError]:
        """Reference from an id alone: skips definition check and leaves stored values encoded."""
        return TaskRunRef(id, '', None)

    def _types(self) -> tuple[In, T, E]:
        from horsies._results import HorsiesDefect

        raise HorsiesDefect('TaskRunRef._types', 'type-check marker only')

    def __eq__(self, other: object) -> bool:
        return isinstance(other, TaskRunRef) and self._id == other._id and self._task_name == other._task_name

    def __hash__(self) -> int:
        return hash(('TaskRunRef', self._id, self._task_name))

    def __repr__(self) -> str:
        return f'TaskRunRef(id={self._id!r}, task_name={self._task_name!r})'


@final
class WorkflowRunRef[In, T, E]:
    """Typed reference to a workflow run (graph or durable function; a graph has `E = Never`)."""

    __slots__ = ('_id', '_workflow_name', '_workflow_version', '_definition', '_retention')
    _id: WorkflowRunId
    _workflow_name: str
    _workflow_version: int
    _definition: object | None
    _retention: Retention | None

    def __init__(
        self,
        run_id: WorkflowRunId,
        workflow_name: str,
        workflow_version: int,
        definition: object | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._id = run_id
        self._workflow_name = workflow_name
        self._workflow_version = workflow_version
        self._definition = definition
        self._retention = retention

    @property
    def id(self) -> WorkflowRunId:
        return self._id

    @property
    def workflow_name(self) -> str:
        return self._workflow_name

    @property
    def workflow_version(self) -> int:
        return self._workflow_version

    @staticmethod
    def of_id(id: WorkflowRunId) -> WorkflowRunRef[EncodedValue, EncodedValue, EncodedError]:
        """Reference from an id alone: skips definition check and leaves stored values encoded."""
        return WorkflowRunRef(id, '', 0, None)

    def _types(self) -> tuple[In, T, E]:
        from horsies._results import HorsiesDefect

        raise HorsiesDefect('WorkflowRunRef._types', 'type-check marker only')

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, WorkflowRunRef)
            and self._id == other._id
            and self._workflow_name == other._workflow_name
            and self._workflow_version == other._workflow_version
        )

    def __hash__(self) -> int:
        return hash(('WorkflowRunRef', self._id, self._workflow_name, self._workflow_version))

    def __repr__(self) -> str:
        return (
            f'WorkflowRunRef(id={self._id!r}, workflow_name={self._workflow_name!r}, '
            f'workflow_version={self._workflow_version!r})'
        )


@final
@dataclass(frozen=True)
class SystemFailure:
    """The run failed with a horsies cause (a `BuiltInCode` of a task run or step, or a `WorkflowFailureCause`)."""

    code: BuiltInCode | WorkflowFailureCause
    detail: str
    ended_at: datetime


@final
@dataclass(frozen=True)
class Cancelled:
    """The run ended cancelled. Work done before cancellation stays done; horsies undoes nothing."""

    cause: CancelCause
    ended_at: datetime


@final
@dataclass(frozen=True)
class DeadlinePassed:
    """The run's deadline passed before it ended."""

    cause: DeadlineCause
    ended_at: datetime


@final
@dataclass(frozen=True)
class EndJoinNotMet:
    """(graph run) Every node ended and `completes_when` did not hold. `not_completed` lists up to 100 needed node ids; `total` counts all."""

    not_completed: tuple[str, ...]
    total: int
    ended_at: datetime


@final
@dataclass(frozen=True)
class NodeSkipped:
    """(graph node) The node never ran because its `waits_for` join could no longer hold."""

    node: str


@final
@dataclass(frozen=True)
class ChildStepReleased:
    """(child workflow step) The parent run ended and released this child run (`ChildAtParentEnd.KEEP_RUNNING`)."""

    child: WorkflowRunId
    released_at: datetime


class CreatedByNoRun(Enum):
    """The `key` of `limits.list_runs` for a per-creating-run limit: the runs created outside any run (top-level, scheduled, and rerun runs)."""

    NO_RUN = 'NO_RUN'


@final
@dataclass(frozen=True)
class SentByCaller:
    """The run was sent or started by a caller outside any run."""


@final
@dataclass(frozen=True)
class ScheduledFire:
    """A schedule fired this run at `fire_time`."""

    schedule: str
    fire_time: datetime


@final
@dataclass(frozen=True)
class SentByRun:
    """A run created this run: a workflow run (as a step, child, or recorded send/start; `step` is 1-based when from a step), or a task run whose attempt sent or started it through `attempt.app` (`run` is a `TaskRunId`, `step` is `None`)."""

    run: WorkflowRunId | TaskRunId
    step: int | None


@final
@dataclass(frozen=True)
class RerunOf:
    """This run was created by `rerun` / `rerun_keyed` from `source`."""

    source: TaskRunId | WorkflowRunId


@final
@dataclass(frozen=True)
class EndHookOf:
    """An end hook started this run when `run` (or its 1-based `step`) ended."""

    run: WorkflowRunId
    step: int | None


type Origin = SentByCaller | ScheduledFire | SentByRun | RerunOf | EndHookOf


@final
@dataclass(frozen=True)
class TaskRunState:
    """Current state and facts of a task run (`end` is `None` while open; `trace_id` is captured from OTLP context when sent; `queue` is `None` for an inline or database step task run, which has no queue)."""

    state: TaskRunStateCode
    task_name: str
    queue: str | None
    origin: Origin
    sent_at: datetime
    due_at: datetime
    deadline: datetime | None
    idempotency_key: str | ValueErased | None
    operation_key: str
    priority: int
    limit_place: LimitPlace
    trace_id: str | None
    end: RunEndKind | None


@final
class QuarantineId:
    """Opaque id of one quarantine of a workflow run; a quarantine id never becomes current again."""

    __slots__ = ('_event_seq', '_workflow_run_id')
    _event_seq: int
    _workflow_run_id: uuid.UUID | None

    def __init__(self, event_seq: int, workflow_run_id: uuid.UUID | None = None) -> None:
        self._event_seq = event_seq
        self._workflow_run_id = workflow_run_id

    @classmethod
    def _from_parts(cls, event_seq: int, workflow_run_id: uuid.UUID | None = None) -> QuarantineId:
        return cls(event_seq, workflow_run_id)

    def to_text(self) -> str:
        return _core.format_quarantine_id(self._event_seq, self._workflow_run_id)

    @staticmethod
    def parse(text: str) -> Ok[QuarantineId] | InvalidCall:
        from horsies._results import Ok

        try:
            event_seq, wf_id = _core.parse_quarantine_id(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(QuarantineId(event_seq, wf_id))

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, QuarantineId)
            and self._event_seq == other._event_seq
            and self._workflow_run_id == other._workflow_run_id
        )

    def __hash__(self) -> int:
        return hash(('QuarantineId', self._event_seq, self._workflow_run_id))

    def __repr__(self) -> str:
        return f'QuarantineId({self.to_text()!r})'


@final
@dataclass(frozen=True)
class Quarantine:
    """Why the engine stopped a workflow run and what to fix before unblocking."""

    id: QuarantineId
    reason: QuarantineReason
    detail: str
    since: datetime


@final
@dataclass(frozen=True)
class WorkflowRunState:
    """Current state, allowed commands, and facts of a workflow run (`trace_id` is captured from OTLP context when started)."""

    state: WorkflowRunStateCode
    allowed_commands: frozenset[WorkflowCommand]
    workflow_name: str
    workflow_version: int
    form: Literal['GRAPH', 'DURABLE_FUNCTION']
    origin: Origin
    started_at: datetime
    due_at: datetime
    deadline: datetime | None
    idempotency_key: str | ValueErased | None
    limit_place: LimitPlace
    pause_reason: Literal['OPERATOR', 'RUN', 'PARENT'] | None
    quarantine: Quarantine | None
    end_requested_at: datetime | None
    end_window_ends_at: datetime | None
    pending_version_move: int | None
    trace_id: str | None
    end: RunEndKind | None


@final
@dataclass(frozen=True)
class WaitTimedOut[S: TaskRunStateCode | WorkflowRunStateCode = TaskRunStateCode | WorkflowRunStateCode]:
    """`max_wait` expired before the awaited event occurred (run end, state change, published value, signal reply, or output chunk). `state` is the run's state when `max_wait` expired."""

    state: S


class CancelScope(Enum):
    """What cancelling a task run does when its body is running."""

    STOP_IF_RUNNING = 'STOP_IF_RUNNING'
    ONLY_IF_NOT_RUNNING = 'ONLY_IF_NOT_RUNNING'


class RunningSteps(Enum):
    """What ending a workflow run does to currently running steps; waiting and claimed steps are always cancelled."""

    STOP_RUNNING_STEPS = 'STOP_RUNNING_STEPS'
    LET_RUNNING_STEPS_FINISH = 'LET_RUNNING_STEPS_FINISH'


@final
class Sent[R]:
    """A send committed. `run` names the task run; `replayed` is true when an idempotency key returned an earlier run."""

    __match_args__ = ('run', 'replayed')
    __slots__ = ('_run', '_replayed')
    _run: R
    _replayed: bool

    def __init__(self, run: R, replayed: bool) -> None:
        self._run = run
        self._replayed = replayed

    @property
    def run(self) -> R:
        return self._run

    @property
    def replayed(self) -> bool:
        return self._replayed

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Sent):
            return False
        other_sent = cast('Sent[object]', other)
        return bool(self._run == other_sent._run and self._replayed == other_sent._replayed)

    def __repr__(self) -> str:
        return f'Sent(run={self._run!r}, replayed={self._replayed!r})'


@final
class Started[R]:
    """A start committed. `run` names the workflow run; `replayed` is true when an idempotency key returned an earlier run."""

    __match_args__ = ('run', 'replayed')
    __slots__ = ('_run', '_replayed')
    _run: R
    _replayed: bool

    def __init__(self, run: R, replayed: bool) -> None:
        self._run = run
        self._replayed = replayed

    @property
    def run(self) -> R:
        return self._run

    @property
    def replayed(self) -> bool:
        return self._replayed

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Started):
            return False
        other_started = cast('Started[object]', other)
        return bool(self._run == other_started._run and self._replayed == other_started._replayed)

    def __repr__(self) -> str:
        return f'Started(run={self._run!r}, replayed={self._replayed!r})'


class SignalDelivery(Enum):
    DELIVERED = 'DELIVERED'
    BUFFERED = 'BUFFERED'
    DUPLICATE = 'DUPLICATE'


class SignalSent:
    """A signal committed. `buffered` is the buffered count for this signal name when `delivery == BUFFERED`, else `None`."""

    __slots__ = ('_run', '_delivery', '_buffered', '_signal_seq', '_retention_class_id', '_dedup_digest', '_retention')
    _run: WorkflowRunId
    _delivery: SignalDelivery
    _buffered: int | None
    _signal_seq: int | None
    _retention_class_id: int
    _dedup_digest: uuid.UUID | None
    _retention: Retention | None

    def __init__(
        self,
        run: WorkflowRunId,
        delivery: SignalDelivery,
        buffered: int | None,
        signal_seq: int | None = None,
        retention_class_id: int = 1,
        dedup_digest: uuid.UUID | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._run = run
        self._delivery = delivery
        self._buffered = buffered
        self._signal_seq = signal_seq
        self._retention_class_id = retention_class_id
        self._dedup_digest = dedup_digest
        self._retention = retention

    @property
    def run(self) -> WorkflowRunId:
        return self._run

    @property
    def delivery(self) -> SignalDelivery:
        return self._delivery

    @property
    def buffered(self) -> int | None:
        return self._buffered

    def __repr__(self) -> str:
        return f'{type(self).__name__}(run={self._run!r}, delivery={self._delivery!r}, buffered={self._buffered!r})'


@final
class SignalAwaitingReply[R](SignalSent):
    """A signal expecting a reply of type `R` committed; wait with `app.wait_reply` or `ChangeOf.reply`."""

    __slots__ = ('_reply_type_hint',)
    _reply_type_hint: object

    def __init__(
        self,
        run: WorkflowRunId,
        delivery: SignalDelivery,
        buffered: int | None,
        signal_seq: int | None = None,
        reply_type_hint: object = object,
        retention_class_id: int = 1,
        dedup_digest: uuid.UUID | None = None,
        retention: Retention | None = None,
    ) -> None:
        super().__init__(run, delivery, buffered, signal_seq, retention_class_id, dedup_digest, retention)
        self._reply_type_hint = reply_type_hint

    def _reply_type(self, reply: R) -> R:
        return reply


@final
class Repaired[S]:
    """`app.repeat` repaired a lost reply. `first_call_committed` is true if the original call committed, else the repeat applied it."""

    __match_args__ = ('answer', 'first_call_committed')
    __slots__ = ('_answer', '_first_call_committed')
    _answer: S
    _first_call_committed: bool

    def __init__(self, answer: S, first_call_committed: bool) -> None:
        self._answer = answer
        self._first_call_committed = first_call_committed

    @property
    def answer(self) -> S:
        return self._answer

    @property
    def first_call_committed(self) -> bool:
        return self._first_call_committed

    def __repr__(self) -> str:
        return f'Repaired(answer={self._answer!r}, first_call_committed={self._first_call_committed!r})'


@final
@dataclass(frozen=True)
class CommandCommitted:
    """(`CommandApplied`) The command changed state and committed at `applied_at`."""

    applied_at: datetime


@final
@dataclass(frozen=True)
class CommandAlreadyInTargetState:
    """(`CommandApplied`) The target was already in the state that the command asks for; nothing was written, so there is no commit time."""


type CommandApplied = CommandCommitted | CommandAlreadyInTargetState


@final
@dataclass(frozen=True)
class EndRequestRecorded:
    """`request_end` delivered the built-in `EndRequest` (once per run). If still open at `window_ends_at`, the run ends cancelled (`END_WINDOW_PASSED`). `earlier_request_kept` is true when a prior request's window remains in effect."""

    window_ends_at: datetime
    earlier_request_kept: bool


@final
@dataclass(frozen=True)
class NotPublishedYet:
    """The run has not published a value under this name yet. An answer, not a refusal."""


@final
@dataclass(frozen=True)
class CallNotCommittedYet:
    """(`call_answer`) No record yet and the id window is still open: the caller's transaction may still be open."""


@final
@dataclass(frozen=True)
class CallNotYetApplied:
    """(`call_answer`) The caller's transaction committed; horsies has not applied the deferred call yet."""


@final
@dataclass(frozen=True)
class CallNotCommitted:
    """(`call_answer`) The caller's transaction rolled back; the deferred call will never apply."""


class ReplyNotComingCause(Enum):
    SIGNAL_NOT_CONSUMED = 'SIGNAL_NOT_CONSUMED'
    CONSUMED_WITH_NO_REPLY = 'CONSUMED_WITH_NO_REPLY'


@final
@dataclass(frozen=True)
class ReplyNotComing:
    """(`wait_reply` / `ChangeOf.reply`) No reply can arrive. An answer, not a refusal."""

    cause: ReplyNotComingCause
    receiver_end: RunEndKind


@final
class WorkerId:
    """Opaque id of a worker process."""

    __slots__ = ('_value',)
    _value: int

    def __init__(self, value: int) -> None:
        self._value = value

    @classmethod
    def _from_int(cls, value: int) -> WorkerId:
        return cls(value)

    def to_text(self) -> str:
        return _core.format_worker_id(self._value)

    @staticmethod
    def parse(text: str) -> Ok[WorkerId] | InvalidCall:
        from horsies._results import Ok

        try:
            parsed = _core.parse_worker_id(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(WorkerId(parsed))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, WorkerId) and self._value == other._value

    def __hash__(self) -> int:
        return hash(('WorkerId', self._value))

    def __repr__(self) -> str:
        return f'WorkerId({self.to_text()!r})'


@final
class FeedPosition:
    """Position of one event in the event feed."""

    __slots__ = ('_kind', '_group', '_index')
    _kind: str
    _group: int
    _index: int

    def __init__(self, kind: str, group: int, index: int) -> None:
        self._kind = kind
        self._group = group
        self._index = index

    @classmethod
    def _from_parts(cls, kind: str, group: int, index: int) -> FeedPosition:
        return cls(kind, group, index)

    def to_text(self) -> str:
        return _core.format_feed_position(self._kind, self._group, self._index)

    @staticmethod
    def parse(text: str) -> Ok[FeedPosition] | InvalidCall:
        from horsies._results import Ok

        try:
            kind, group, index = _core.parse_feed_position(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(FeedPosition(kind, group, index))

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, FeedPosition)
            and self._kind == other._kind
            and self._group == other._group
            and self._index == other._index
        )

    def __hash__(self) -> int:
        return hash(('FeedPosition', self._kind, self._group, self._index))

    def __repr__(self) -> str:
        return f'FeedPosition({self.to_text()!r})'


@final
class ChangeToken:
    """Opaque version token returned by change waits; pass as `after` on the next wait."""

    __slots__ = ('_text',)
    _text: str

    def __init__(self, text: str) -> None:
        self._text = text

    @classmethod
    def _from_raw(cls, text: str) -> ChangeToken:
        return cls(text)

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[ChangeToken] | InvalidCall:
        from horsies._results import Ok

        try:
            canonical = _core.parse_change_token(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(ChangeToken(canonical))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ChangeToken) and self._text == other._text

    def __hash__(self) -> int:
        return hash(('ChangeToken', self._text))

    def __repr__(self) -> str:
        return f'ChangeToken({self._text!r})'


@final
class Seen[V]:
    """A change wait observed `value` at `token`; `skipped` counts intermediate changes since `after`."""

    __slots__ = ('_value', '_token', '_skipped')
    _value: V
    _token: ChangeToken
    _skipped: int

    def __init__(self, value: V, token: ChangeToken, skipped: int) -> None:
        self._value = value
        self._token = token
        self._skipped = skipped

    @property
    def value(self) -> V:
        return self._value

    @property
    def token(self) -> ChangeToken:
        return self._token

    @property
    def skipped(self) -> int:
        return self._skipped

    def __repr__(self) -> str:
        return f'Seen(value={self._value!r}, token={self._token!r}, skipped={self._skipped!r})'


@final
class PageCursor:
    """Opaque pagination cursor; using a cursor from another list refuses `CURSOR_OF_ANOTHER_LIST`."""

    __slots__ = ('_text',)
    _text: str

    def __init__(self, text: str) -> None:
        self._text = text

    @classmethod
    def _from_raw(cls, text: str) -> PageCursor:
        return cls(text)

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[PageCursor] | InvalidCall:
        from horsies._results import Ok

        try:
            canonical = _core.parse_page_cursor(text)
        except ValueError as err:
            return _make_parse_refusal(err)
        return Ok(PageCursor(canonical))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, PageCursor) and self._text == other._text

    def __hash__(self) -> int:
        return hash(('PageCursor', self._text))

    def __repr__(self) -> str:
        return f'PageCursor({self._text!r})'


@final
class Page[T]:
    """One page of a list (up to `page_size` items, 1 to 1,000). `next_page` is `None` on the last page."""

    __slots__ = ('_items', '_next_page')
    _items: tuple[T, ...]
    _next_page: PageCursor | None

    def __init__(self, items: tuple[T, ...], next_page: PageCursor | None) -> None:
        self._items = items
        self._next_page = next_page

    @property
    def items(self) -> tuple[T, ...]:
        return self._items

    @property
    def next_page(self) -> PageCursor | None:
        return self._next_page

    def __repr__(self) -> str:
        return f'Page(items={self._items!r}, next_page={self._next_page!r})'


@final
@dataclass(frozen=True)
class EncodedValue:
    """A stored value left encoded (from `of_id`, `OutcomeUnknown.parse`, or `DeferredCall.parse`)."""

    text: str
    size_bytes: int


@final
@dataclass(frozen=True)
class EncodedError:
    """A declared error left encoded: its `code` and encoded `data`."""

    code: str
    data: EncodedValue


class EndedBy(Enum):
    WORKER = 'WORKER'
    RECOVERY = 'RECOVERY'


@final
@dataclass(frozen=True)
class AttemptCompleted:
    ended_at: datetime


@final
@dataclass(frozen=True)
class AttemptFailed:
    """The task body returned a declared error."""

    error: EncodedError
    ended_at: datetime


@final
@dataclass(frozen=True)
class AttemptEndedByHorsies:
    """horsies ended the attempt with a built-in code, recorded by its worker or by recovery."""

    code: BuiltInCode
    ended_by: EndedBy
    ended_at: datetime


@final
@dataclass(frozen=True)
class AttemptCancelled:
    """The running attempt was stopped by cancellation."""

    cause: CancelCause
    ended_at: datetime


@final
@dataclass(frozen=True)
class AttemptFacts:
    """Facts of one task attempt (`number` is 1-based, 1 to 32,767; `end` is `None` while running)."""

    number: int
    worker: WorkerId
    claimed_at: datetime
    began_at: datetime | None
    claims: int
    end: AttemptCompleted | AttemptFailed | AttemptEndedByHorsies | AttemptCancelled | None
    ended_how: BuiltInCode | None
    exit_kind: ChildProcessExitKind | None
    exit_value: int | None


class StepKind(Enum):
    TASK = 'TASK'
    INLINE_TASK = 'INLINE_TASK'
    DATABASE_STEP = 'DATABASE_STEP'
    CHILD = 'CHILD'
    SLEEP = 'SLEEP'
    SIGNAL_WAIT = 'SIGNAL_WAIT'
    JOIN = 'JOIN'
    PUBLISHED_VALUE = 'PUBLISHED_VALUE'
    RECORDED_VALUE = 'RECORDED_VALUE'
    WAIT_FOR_FIRST = 'WAIT_FOR_FIRST'
    WAIT_FOR_ALL = 'WAIT_FOR_ALL'
    STOP_STEPS = 'STOP_STEPS'
    SEND = 'SEND'
    START = 'START'
    SIGNAL = 'SIGNAL'
    SIGNAL_OR_START = 'SIGNAL_OR_START'
    RECORDED_READ = 'RECORDED_READ'
    REPLY = 'REPLY'
    RECORDED_COMMAND = 'RECORDED_COMMAND'


class StepStateCode(Enum):
    """Lifecycle state of a workflow step."""

    PENDING = 'PENDING'
    READY = 'READY'
    STARTED = 'STARTED'
    SUCCEEDED = 'SUCCEEDED'
    FAILED = 'FAILED'
    SKIPPED = 'SKIPPED'
    CANCELLED = 'CANCELLED'
    RELEASED = 'RELEASED'


@final
@dataclass(frozen=True)
class StepFacts:
    """One step of a workflow run (`number` is 1-based; `node` is set for graph steps; `run` is the step/child run id)."""

    number: int
    node: str | None
    kind: StepKind
    state: StepStateCode
    run: TaskRunId | WorkflowRunId | None
    recorded_at: datetime
    end: RunEndKind | None


@final
class StepState[T, E, Extra = Never]:
    """One step read with its definition: its facts and typed outcome (`None` while open)."""

    __slots__ = ('_facts', '_outcome')
    _facts: StepFacts
    _outcome: Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed | NodeSkipped | Extra | None

    def __init__(
        self,
        facts: StepFacts,
        outcome: Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed | NodeSkipped | Extra | None,
    ) -> None:
        self._facts = facts
        self._outcome = outcome

    @property
    def facts(self) -> StepFacts:
        return self._facts

    @property
    def outcome(self) -> Ok[T] | E | SystemFailure | Cancelled | DeadlinePassed | NodeSkipped | Extra | None:
        return self._outcome

    def __repr__(self) -> str:
        return f'StepState(facts={self._facts!r}, outcome={self._outcome!r})'


@final
@dataclass(frozen=True)
class EndHooksStarted:
    """Runs started by the subject's end hooks."""

    runs: tuple[TaskRunId | WorkflowRunId, ...]


@final
@dataclass(frozen=True)
class SubjectNotEnded:
    """The run or step has not ended yet, so its end hooks have not started. An answer."""


@final
class RunPage:
    """One page of a run list (up to `page_size` items, 1 to 1,000). `position` is the page's snapshot feed position."""

    __slots__ = ('_items', '_next_page', '_position', '_scan_limit_reached')
    _items: tuple[RunSummary, ...]
    _next_page: PageCursor | None
    _position: FeedPosition
    _scan_limit_reached: bool

    def __init__(
        self,
        items: tuple[RunSummary, ...],
        next_page: PageCursor | None,
        position: FeedPosition,
        scan_limit_reached: bool,
    ) -> None:
        self._items = items
        self._next_page = next_page
        self._position = position
        self._scan_limit_reached = scan_limit_reached

    @property
    def items(self) -> tuple[RunSummary, ...]:
        return self._items

    @property
    def next_page(self) -> PageCursor | None:
        return self._next_page

    @property
    def position(self) -> FeedPosition:
        return self._position

    @property
    def scan_limit_reached(self) -> bool:
        return self._scan_limit_reached

    def __repr__(self) -> str:
        return (
            f'RunPage(items={self._items!r}, next_page={self._next_page!r}, '
            f'position={self._position!r}, scan_limit_reached={self._scan_limit_reached!r})'
        )


@final
@dataclass(frozen=True)
class RunSummary:
    """One row of a run list (`workflow_version` is `None` for task runs)."""

    run: TaskRunId | WorkflowRunId
    name: str
    workflow_version: int | None
    state: TaskRunStateCode | WorkflowRunStateCode
    sent_at: datetime
    end: RunEndKind | None
    quarantine: Quarantine | None


@final
class KeyedRun[R]:
    """The run named by an idempotency key and its end kind (`None` while open)."""

    __slots__ = ('_run', '_end')
    _run: R
    _end: RunEndKind | None

    def __init__(self, run: R, end: RunEndKind | None) -> None:
        self._run = run
        self._end = end

    @property
    def run(self) -> R:
        return self._run

    @property
    def end(self) -> RunEndKind | None:
        return self._end

    def __repr__(self) -> str:
        return f'KeyedRun(run={self._run!r}, end={self._end!r})'


@final
@dataclass(frozen=True)
class NoKeyRow:
    """No idempotency key row exists for this key (never used or past its `keep` window). An answer."""


@final
class BatchSent[S]:
    """Every item of a batch committed in one transaction, with one answer per item in input order."""

    __slots__ = ('_answers',)
    _answers: tuple[S, ...]

    def __init__(self, answers: tuple[S, ...]) -> None:
        self._answers = answers

    @property
    def answers(self) -> tuple[S, ...]:
        return self._answers

    def __repr__(self) -> str:
        return f'BatchSent(answers={self._answers!r})'


@final
@dataclass(frozen=True)
class VersionMoveRecorded:
    """The version move is recorded; the run's next wake-up replays on `version` (a refused replay leaves it unchanged)."""

    version: int


@final
@dataclass(frozen=True)
class RunEndedValueTooLarge:
    """(`ChangeOf.end`) The run ended with a value over the recorded-value limit; read the outcome outside with `app.wait`."""

    end: RunEndKind


@final
@dataclass(frozen=True)
class OutputChunk:
    """One chunk of live task output (`number` is 1-based within its attempt; at most 65,536 bytes)."""

    number: int
    data: bytes


@final
@dataclass(frozen=True)
class OutputPosition:
    """A read cursor in live output: chunk `number` (0 = before the first chunk) of attempt `attempt` (1-based)."""

    attempt: int
    number: int


@final
@dataclass(frozen=True)
class OutputRead:
    """Chunks of live output of attempt `attempt` after the requested position."""

    attempt: int
    chunks: tuple[OutputChunk, ...]
    end_marker: int | None


@final
@dataclass(frozen=True)
class OutputDone:
    """The task run ended and every output chunk after the requested position was read. An answer."""

    end: RunEndKind


class StopCause(Enum):
    """Why a stop request was sent to a running task attempt or inline step (8 causes)."""

    TASK_RUN_CANCEL = 'TASK_RUN_CANCEL'
    TASK_RUN_CANCEL_BY_RUN = 'TASK_RUN_CANCEL_BY_RUN'
    WORKFLOW_RUN_ENDING = 'WORKFLOW_RUN_ENDING'
    STOPPED_BY_WORKFLOW_CODE = 'STOPPED_BY_WORKFLOW_CODE'
    TIMEOUT_PASSED = 'TIMEOUT_PASSED'
    WAKE_UP_TIME_LIMIT = 'WAKE_UP_TIME_LIMIT'
    WORKER_DRAINING = 'WORKER_DRAINING'
    CLAIM_LOST = 'CLAIM_LOST'


@final
@dataclass(frozen=True)
class StopRequested:
    """(`attempt.stop_request()`) A stop request reached this attempt."""

    cause: StopCause
    requested_at: datetime


class ScheduleStateCode(Enum):
    FIRING = 'FIRING'
    PAUSED = 'PAUSED'


class ScheduleOwner(Enum):
    CODE = 'CODE'
    DATA = 'DATA'


@final
@dataclass(frozen=True)
class ScheduleState:
    state: ScheduleStateCode
    owner: ScheduleOwner
    target: str
    next_fire_at: datetime | None


@final
@dataclass(frozen=True)
class FiredRun:
    """A fire time made or matched a run."""

    fire_time: datetime
    run: TaskRunId | WorkflowRunId
    skipped_before: int
    already_fired: bool


@final
@dataclass(frozen=True)
class FireRefused:
    """A scheduled fire time produced no run, with its refusal `code`."""

    fire_time: datetime
    code: Literal[
        RefusalCode.ID_RANGE_CLOSED,
        RefusalCode.RUN_LIMIT_FULL,
        RefusalCode.QUEUE_NOT_SERVED_FOR_TASK_MODE,
        RefusalCode.VALUE_OVER_REGISTERED_LIMIT,
        RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN,
    ]
    skipped_before: int


type Fire = FiredRun | FireRefused


class QueueStateCode(Enum):
    CLAIMING = 'CLAIMING'
    PAUSED = 'PAUSED'


@final
@dataclass(frozen=True)
class QueueState:
    state: QueueStateCode
    waiting: int
    claimed: int


@final
@dataclass(frozen=True)
class RunLimitState:
    """Live bound of a run limit (`max_open` may differ from `initial_max_open` after `set_max_open`)."""

    max_open: int
    initial_max_open: int
    when_full: WhenFull


@final
@dataclass(frozen=True)
class MaxOpenChanged:
    """`holders_above` counts runs currently holding places above the new `max_open`; they keep them until they end."""

    max_open: int
    holders_above: int


@final
@dataclass(frozen=True)
class FeedReaderRegistered:
    position: FeedPosition
    already_registered: bool


@final
@dataclass(frozen=True)
class FeedReaderRemoved:
    already_absent: bool


class FeedStart(Enum):
    NOW = 'NOW'
    OLDEST = 'OLDEST'


class WorkerStateCode(Enum):
    LIVE = 'LIVE'
    DRAIN_REQUESTED = 'DRAIN_REQUESTED'
    DECLARED_DEAD = 'DECLARED_DEAD'


@final
@dataclass(frozen=True)
class ChildProcessFacts:
    """Snapshot of one child process managed by a worker."""

    pid: int
    mode: ExecutionKind
    state: Literal['SERVING', 'DRAINING', 'KILLED_EXIT_NOT_SEEN']
    occupants: int
    stuck: int


@final
@dataclass(frozen=True)
class WorkerFacts:
    """Typed worker snapshot (`tasks_without_body` and `child_processes` are each capped at 64 entries)."""

    id: WorkerId
    profile: str | None
    state: WorkerStateCode
    hostname: str
    pid: int
    started_at: datetime
    snapshot_at: datetime
    last_beat_at: datetime
    memory_bytes: int | None
    children_memory_bytes: int | None
    cpu_millicores: int | None
    attempts_running: int
    attempts_claimed: int
    wake_ups_running: int
    seats_busy: int
    seats_total: int
    seats_isolated: int
    seats_shared_async: int
    seats_shared_thread: int
    seats_down: int
    telemetry_state: Literal['OFF', 'BINDING', 'SERVING', 'DOWN']
    queues: tuple[str, ...]
    tasks_without_body: tuple[str, ...]
    tasks_without_body_count: int
    child_processes: tuple[ChildProcessFacts, ...]
    child_process_count: int


@final
@dataclass(frozen=True)
class WorkerWithoutSnapshot:
    """A worker that has registered but has not written a snapshot yet (it holds no snapshot fields)."""

    id: WorkerId
    state: WorkerStateCode
    started_at: datetime
    last_beat_at: datetime


class HealthCheckName(Enum):
    """Built-in cluster health checks reported by `ops.health()`."""

    SCHEMA = 'SCHEMA'
    FUTURE_ID_RANGES = 'FUTURE_ID_RANGES'
    FEED_READER_LAG = 'FEED_READER_LAG'
    FEED_SEQUENCER_LAG = 'FEED_SEQUENCER_LAG'
    PINNED_RANGES = 'PINNED_RANGES'
    TASK_BODY_MISSING = 'TASK_BODY_MISSING'
    ENDING_RUNS = 'ENDING_RUNS'


class HealthCheckStatus(Enum):
    PASSING = 'PASSING'
    FAILING = 'FAILING'


@final
@dataclass(frozen=True)
class HealthCheck:
    name: HealthCheckName
    status: HealthCheckStatus
    detail: str


@final
@dataclass(frozen=True)
class HealthReport:
    """Cluster health snapshot (bounded worker list and built-in checks)."""

    workers: tuple[WorkerFacts | WorkerWithoutSnapshot, ...]
    checks: tuple[HealthCheck, ...]


@final
@dataclass(frozen=True)
class RegisteredVersion:
    version: int
    queue: str
    execution: ExecutionKind
    registered_at: datetime


@final
@dataclass(frozen=True)
class RegisteredWorkflow:
    name: str
    versions: tuple[RegisteredVersion, ...]


class WorkerExitCode(Enum):
    """Process exit status of `horsies worker` (numeric exit codes 0 through 5)."""

    STOPPED = 'STOPPED'
    CONFIG_INVALID = 'CONFIG_INVALID'
    WORKER_CONFIG_MISSING = 'WORKER_CONFIG_MISSING'
    DEPLOYMENT_PROBLEM = 'DEPLOYMENT_PROBLEM'
    DATABASE_UNREACHABLE = 'DATABASE_UNREACHABLE'
    SELF_STOPPED_BY_LIVENESS = 'SELF_STOPPED_BY_LIVENESS'


WORKER_EXIT_CODE_NUMBERS: Final[dict[WorkerExitCode, int]] = {
    WorkerExitCode.STOPPED: 0,
    WorkerExitCode.CONFIG_INVALID: 1,
    WorkerExitCode.WORKER_CONFIG_MISSING: 2,
    WorkerExitCode.DEPLOYMENT_PROBLEM: 3,
    WorkerExitCode.DATABASE_UNREACHABLE: 4,
    WorkerExitCode.SELF_STOPPED_BY_LIVENESS: 5,
}


# --- Events (for `app.history`, `app.feed`, and `ops.on_notice`)


@final
@dataclass(frozen=True)
class TaskRunSentEvent:
    run: TaskRunId
    task_name: str
    origin: Origin


@final
@dataclass(frozen=True)
class DeclaredErrorCode:
    """The code of a declared error, as an event carries it."""

    code: str


@final
@dataclass(frozen=True)
class StoppedAtStopRequest:
    """A task run that an operator cancel stopped while it was running."""


@final
@dataclass(frozen=True)
class TaskRunEndedEvent:
    """A task run ended (`cause` is `None` when `end == RunEndKind.COMPLETED`)."""

    run: TaskRunId
    end: RunEndKind
    cause: BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None


@final
@dataclass(frozen=True)
class AttemptSupersededEvent:
    """Attempt `attempt` (1-based) failed and was superseded by a retry."""

    run: TaskRunId
    attempt: int
    code: BuiltInCode | DeclaredErrorCode


@final
@dataclass(frozen=True)
class WorkflowRunStartedEvent:
    run: WorkflowRunId
    workflow_name: str
    workflow_version: int
    origin: Origin


@final
@dataclass(frozen=True)
class WorkflowRunEndedEvent:
    """A workflow run ended (`cause` is `None` when `end == RunEndKind.COMPLETED`)."""

    run: WorkflowRunId
    end: RunEndKind
    cause: BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None


@final
@dataclass(frozen=True)
class SignalAcceptedEvent:
    run: WorkflowRunId
    signal: str
    delivery: SignalDelivery


@final
@dataclass(frozen=True)
class SignalConsumedEvent:
    run: WorkflowRunId
    signal: str
    step: int


@final
@dataclass(frozen=True)
class SignalNotConsumedAtEndEvent:
    run: WorkflowRunId
    signal: str


@final
@dataclass(frozen=True)
class WakeUpEndedEvent:
    """One workflow wake-up finished on `worker`."""

    run: WorkflowRunId
    worker: WorkerId
    generation: int
    began_at: datetime
    ended_at: datetime
    steps_recorded: int
    ended_how: WakeUpEndCode
    exit_kind: ChildProcessExitKind | None
    exit_value: int | None


class StateChangeCause(Enum):
    """Exact 25 causes of a workflow run state transition."""

    PAUSED_BY_OPERATOR = 'PAUSED_BY_OPERATOR'
    PAUSED_BY_RUN = 'PAUSED_BY_RUN'
    PAUSED_BY_PARENT = 'PAUSED_BY_PARENT'
    RESUMED_BY_OPERATOR = 'RESUMED_BY_OPERATOR'
    RESUMED_BY_RUN = 'RESUMED_BY_RUN'
    RESUMED_BY_PARENT = 'RESUMED_BY_PARENT'
    UNBLOCKED_BY_OPERATOR = 'UNBLOCKED_BY_OPERATOR'
    UNBLOCKED_BY_RUN = 'UNBLOCKED_BY_RUN'
    ENDING_BY_RETURN = 'ENDING_BY_RETURN'
    ENDING_BY_CODE_AFTER_END_REQUEST = 'ENDING_BY_CODE_AFTER_END_REQUEST'
    ENDING_BY_OPERATOR_FAIL = 'ENDING_BY_OPERATOR_FAIL'
    ENDING_BY_OPERATOR_CANCEL = 'ENDING_BY_OPERATOR_CANCEL'
    ENDING_BY_RUN_FAIL = 'ENDING_BY_RUN_FAIL'
    ENDING_BY_RUN_CANCEL = 'ENDING_BY_RUN_CANCEL'
    ENDING_BY_PARENT_CANCEL = 'ENDING_BY_PARENT_CANCEL'
    ENDING_BY_END_WINDOW = 'ENDING_BY_END_WINDOW'
    ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE = 'ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE'
    ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED = 'ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED'
    ENDING_BY_DEADLINE = 'ENDING_BY_DEADLINE'
    ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE = 'ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE'
    ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED = 'ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED'
    REFUSED_BY_RUN_LIMIT = 'REFUSED_BY_RUN_LIMIT'
    ENDED = 'ENDED'
    QUARANTINE_LIFTED_BY_OPERATOR_CANCEL = 'QUARANTINE_LIFTED_BY_OPERATOR_CANCEL'
    QUARANTINE_LIFTED_BY_RUN_CANCEL = 'QUARANTINE_LIFTED_BY_RUN_CANCEL'


@final
@dataclass(frozen=True)
class WorkflowRunStateChangedEvent:
    run: WorkflowRunId
    state: WorkflowRunStateCode
    cause: StateChangeCause


@final
@dataclass(frozen=True)
class WorkflowRunQuarantinedEvent:
    """A workflow run was quarantined."""

    run: WorkflowRunId
    quarantine_id: QuarantineId
    reason: QuarantineReason
    since: datetime


@final
@dataclass(frozen=True)
class CommandAppliedEvent:
    """A command that changed no state was applied to workflow run `run`."""

    run: WorkflowRunId
    command: WorkflowCommand
    reason: str
    issued_by: WorkflowRunId | TaskRunId | None


@final
@dataclass(frozen=True)
class EndRequestedEvent:
    run: WorkflowRunId
    window_ends_at: datetime
    reason: str


@final
@dataclass(frozen=True)
class EndHookNotStartedEvent:
    """An end hook started no run."""

    run: WorkflowRunId
    step: int | None
    hook: int
    code: Literal['DEPTH_LIMIT_REACHED', 'RUN_LIMIT_FULL', 'TARGET_IS_NOT_A_QUEUED_TASK']


@final
@dataclass(frozen=True)
class StepRecordedEvent:
    """A step was recorded in `state`."""

    run: WorkflowRunId
    step: int
    kind: StepKind
    state: StepStateCode


@final
@dataclass(frozen=True)
class ChildStepReleasedEvent:
    """A parent workflow run ended and released child `child` from 1-based `step`."""

    run: WorkflowRunId
    step: int
    child: WorkflowRunId


@final
@dataclass(frozen=True)
class DuplicateInboxItemDroppedEvent:
    """A duplicate workflow inbox item of kind `item_kind` was dropped when applied to `run`."""

    run: WorkflowRunId
    item_kind: Literal['STEP_ENDED', 'SIGNAL_ARRIVED', 'CHILD_ENDED', 'COMMAND', 'OTHER_RUN_CHANGED', 'REPLY_ARRIVED']


@final
@dataclass(frozen=True)
class SuspectGroup:
    """One task or workflow version group of runs that were executing in a crashed shared child process."""

    name: str
    workflow_version: int | None
    count: int
    already_suspects: int
    runs: tuple[TaskRunId | WorkflowRunId, ...]


@final
@dataclass(frozen=True)
class DroppedByRetention:
    """Retention dropped this fact after it was recorded."""


@final
@dataclass(frozen=True)
class ChildProcessIncidentEvent:
    """A shared child process died without a known culprit."""

    incident_id: int
    worker: WorkerId
    execution_mode: ExecutionKind
    exit_kind: ChildProcessExitKind
    exit_value: int | None
    suspect_count: int
    suspects: tuple[SuspectGroup, ...] | DroppedByRetention


@final
@dataclass(frozen=True)
class ScheduleFireRefusedEvent:
    schedule: str
    fire: FireRefused


@final
@dataclass(frozen=True)
class VersionMovedEvent:
    run: WorkflowRunId
    version: int


@final
@dataclass(frozen=True)
class VersionMoveRefusedEvent:
    run: WorkflowRunId
    version: int
    detail: str


type TaskRunEvent = TaskRunSentEvent | TaskRunEndedEvent | AttemptSupersededEvent
type WorkflowRunEvent = (
    WorkflowRunStartedEvent
    | WorkflowRunEndedEvent
    | SignalAcceptedEvent
    | SignalConsumedEvent
    | SignalNotConsumedAtEndEvent
    | WakeUpEndedEvent
    | WorkflowRunStateChangedEvent
    | WorkflowRunQuarantinedEvent
    | CommandAppliedEvent
    | EndRequestedEvent
    | EndHookNotStartedEvent
    | StepRecordedEvent
    | ChildStepReleasedEvent
    | DuplicateInboxItemDroppedEvent
    | VersionMovedEvent
    | VersionMoveRefusedEvent
)
type FeedEvent = TaskRunEvent | WorkflowRunEvent | ChildProcessIncidentEvent | ScheduleFireRefusedEvent


@final
class EventAtPosition[E]:
    """An event with its own `position`: pass it as `after` to resume at the next event."""

    __slots__ = ('_event', '_position', '_at')
    _event: E
    _position: FeedPosition
    _at: datetime

    def __init__(self, event: E, position: FeedPosition, at: datetime) -> None:
        self._event = event
        self._position = position
        self._at = at

    @property
    def event(self) -> E:
        return self._event

    @property
    def position(self) -> FeedPosition:
        return self._position

    @property
    def at(self) -> datetime:
        return self._at

    def __repr__(self) -> str:
        return f'EventAtPosition(event={self._event!r}, position={self._position!r}, at={self._at!r})'


@final
@dataclass(frozen=True)
class FeedWindow:
    """Events after the reader's position, in feed order (at most 1,000 events per window)."""

    events: tuple[EventAtPosition[FeedEvent], ...]
    last_position: FeedPosition


@final
@dataclass(frozen=True)
class FeedEmpty:
    """No event arrived within `max_wait`. An answer."""

    position: FeedPosition
