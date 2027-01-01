"""Run ids, typed refs, run ends, states, call answers, and lifecycle events."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, StrEnum
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, final

import perennial._catalog.catalog as _catalog
import perennial._core as _core
from perennial._catalog.catalog import (
    ChildProcessExitKind as ChildProcessExitKind,
    ExecutionKind as ExecutionKind,
    LimitPlace as LimitPlace,
    RunEndKind as RunEndKind,
    TaskRunStateCode as TaskRunStateCode,
    WakeUpEndCode as WakeUpEndCode,
    WhenFull as WhenFull,
    WorkflowCommand as WorkflowCommand,
    WorkflowRunStateCode as WorkflowRunStateCode,
)
from perennial._codes import (
    ChildEndCancel,
    ChildEndDeadline,
    ChildEndFailure,
    NodeEndCancel,
    NodeEndDeadline,
    NodeEndFailure,
    SignalWaitEndCancel,
    SignalWaitEndFailure,
)
from perennial._outcomes import Completed, Err, NotCompleted, Ok, SubjectNotEnded
from perennial._reasons import (
    BuiltInCode as BuiltInCode,
    CallName,
    CancelCause as CancelCause,
    DeadlineCause as DeadlineCause,
    PerennialDefect,
    InvalidCall,
    InvalidCallCode,
    DeployCode,
    Cancelled,
    ChildStepKeptRunning,
    DeadlinePassed,
    EndJoinNotMet,
    FailedOutcomeReturned,
    NodeSkipped,
    BuiltInFailure,
    QuarantineReason as QuarantineReason,
    WorkflowFailureCause as WorkflowFailureCause,
)
from perennial.core.text_refusal import stored_text_refusal

if TYPE_CHECKING:
    from perennial._definitions import Retention, Task, WorkflowDefinition
    from perennial._codes import ParseInvalid
    from perennial._reasons import ValueErased


PROCESS_LOSS_CODES: Final[tuple[BuiltInCode, ...]] = tuple(BuiltInCode(code.value) for code in _catalog.PROCESS_LOSS_CODES)
"""The codes of an attempt that was lost with its process and that did not cause the loss; pass with
`on=(..., *PROCESS_LOSS_CODES)` in a retry policy.
"""

TIMEOUT_CODES: Final[tuple[BuiltInCode, ...]] = tuple(BuiltInCode(code.value) for code in _catalog.TIMEOUT_CODES)
"""The codes of an attempt that ran longer than its `timeout`: `TASK_TIMEOUT`, or `TASK_STUCK` when its body did not stop.
A retry policy that names only `TASK_TIMEOUT` does not retry a stuck attempt; pass `on=(..., *TIMEOUT_CODES)`.
"""


class RunForm(Enum):
    """The kind of a run: a task run, a durable-function run or a graph run."""

    TASK = 'TASK'
    DURABLE_FUNCTION = 'DURABLE_FUNCTION'
    GRAPH = 'GRAPH'


class StepEndKind(Enum):
    """How a workflow step ended, as its step end hook sees it: the run end kinds, or `CHILD_KEPT_RUNNING` (the parent run
    ended and left the child run of the step, which keeps running)."""

    COMPLETED = 'COMPLETED'
    FAILED = 'FAILED'
    CANCELLED = 'CANCELLED'
    DEADLINE_PASSED = 'DEADLINE_PASSED'
    CHILD_KEPT_RUNNING = 'CHILD_KEPT_RUNNING'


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
    def parse(text: str) -> Ok[TaskRunId] | Err[InvalidCall[ParseInvalid]]:
        """Parses a task run id; refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, or `TEXT_FROM_NEWER_FORMAT`."""
        try:
            parsed = _core.parse_task_run_id(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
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
    def parse(text: str) -> Ok[WorkflowRunId] | Err[InvalidCall[ParseInvalid]]:
        """Parses a workflow run id; refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, or `TEXT_FROM_NEWER_FORMAT`."""
        try:
            parsed = _core.parse_workflow_run_id(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
        return Ok(WorkflowRunId(parsed))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, WorkflowRunId) and self._uuid == other._uuid

    def __hash__(self) -> int:
        return hash(('WorkflowRunId', self._uuid))

    def __repr__(self) -> str:
        return f'WorkflowRunId({self.to_text()!r})'


@final
class NotKnown:
    """Returned by a run ref getter when the ref was made from an id alone and does not carry that fact."""

    __slots__ = ()

    def __repr__(self) -> str:
        return 'NotKnown'

    def __eq__(self, other: object) -> bool:
        return isinstance(other, NotKnown)

    def __hash__(self) -> int:
        return hash('perennial.NotKnown')


NOT_KNOWN: Final = NotKnown()


@final
class TaskRunRef[In, T, E]:
    """Typed reference to a task run (`In`, `T`, `E`). Made by `task.ref(id)` or returned by a send."""

    __slots__ = ('_id', '_task_name', '_definition')
    _id: TaskRunId
    _task_name: str | None
    _definition: Task[Any, Any, Any] | None

    def __init__(
        self,
        run_id: TaskRunId,
        task_name: str | None,
        definition: Task[Any, Any, Any] | None = None,
    ) -> None:
        self._id = run_id
        self._task_name = task_name
        self._definition = definition

    @property
    def id(self) -> TaskRunId:
        return self._id

    @property
    def task_name(self) -> str | NotKnown:
        return NOT_KNOWN if self._task_name is None else self._task_name

    @staticmethod
    def of_id(id: TaskRunId) -> TaskRunRef[EncodedValue, EncodedValue, EncodedError]:
        """Reference from an id alone: skips definition check and leaves stored values encoded."""
        return TaskRunRef(id, None, None)

    def _types(self) -> tuple[In, T, E]:
        raise PerennialDefect('TaskRunRef._types', 'type-check marker only')

    def __eq__(self, other: object) -> bool:
        return isinstance(other, TaskRunRef) and self._id == other._id and self._task_name == other._task_name

    def __hash__(self) -> int:
        return hash(('TaskRunRef', self._id, self._task_name))

    def __repr__(self) -> str:
        return f'TaskRunRef(id={self._id!r}, task_name={self._task_name!r})'


class _WorkflowRunRefBase:
    """The data that a durable-function ref and a graph ref share: the id, the name, the version and the definition."""

    __slots__ = ('_id', '_workflow_name', '_workflow_version', '_definition')
    _form: ClassVar[RunForm]
    _id: WorkflowRunId
    _workflow_name: str | None
    _workflow_version: int | None
    _definition: WorkflowDefinition | None

    def __init__(
        self,
        run_id: WorkflowRunId,
        workflow_name: str | None,
        workflow_version: int | None,
        definition: WorkflowDefinition | None = None,
    ) -> None:
        self._id = run_id
        self._workflow_name = workflow_name
        self._workflow_version = workflow_version
        self._definition = definition

    @property
    def id(self) -> WorkflowRunId:
        return self._id

    @property
    def workflow_name(self) -> str | NotKnown:
        return NOT_KNOWN if self._workflow_name is None else self._workflow_name

    def _of_version(self, workflow_version: int | None) -> Self:
        """This ref for a run of another version of its workflow; `None`: the version of the run is not known."""
        return type(self)(self._id, self._workflow_name, workflow_version, self._definition)

    @property
    def workflow_version(self) -> int | NotKnown:
        return NOT_KNOWN if self._workflow_version is None else self._workflow_version

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _WorkflowRunRefBase) or type(other) is not type(self):
            return False
        return (
            self._id == other._id
            and self._workflow_name == other._workflow_name
            and self._workflow_version == other._workflow_version
        )

    def __hash__(self) -> int:
        return hash((type(self).__name__, self._id, self._workflow_name, self._workflow_version))

    def __repr__(self) -> str:
        return (
            f'{type(self).__name__}(id={self._id!r}, workflow_name={self._workflow_name!r}, '
            f'workflow_version={self._workflow_version!r})'
        )


@final
class DurableRunRef[In, T, E](_WorkflowRunRefBase):
    """Typed reference to a durable-function run (`In`, `T`, `E`). Only this ref takes `request_end` and
    `move_to_version`. Made by `durable_function.ref(id)` or returned by a start."""

    __slots__ = ()
    _form: ClassVar[RunForm] = RunForm.DURABLE_FUNCTION

    @staticmethod
    def of_id(id: WorkflowRunId) -> DurableRunRef[EncodedValue, EncodedValue, EncodedError]:
        """A ref from an id alone, for a durable-function run: it names no workflow, and the stored values are left
        encoded. A read, a wait or a rerun by it of a graph run answers `RunOfAnotherDefinition`."""
        return DurableRunRef(id, None, None, None)

    def _types(self) -> tuple[In, T, E]:
        raise PerennialDefect('DurableRunRef._types', 'a marker for the type checker; it has no value to give')


@final
class GraphRunRef[In, T](_WorkflowRunRefBase):
    """Typed reference to a graph run (`In`, `T`). A graph declares no errors."""

    __slots__ = ()
    _form: ClassVar[RunForm] = RunForm.GRAPH

    @staticmethod
    def of_id(id: WorkflowRunId) -> GraphRunRef[EncodedValue, EncodedValue]:
        """A ref from an id alone, for a graph run: it names no workflow, and the stored values are left encoded. A
        read, a wait or a rerun by it of a durable-function run answers `RunOfAnotherDefinition`."""
        return GraphRunRef(id, None, None, None)

    def _types(self) -> tuple[In, T]:
        raise PerennialDefect('GraphRunRef._types', 'a marker for the type checker; it has no value to give')


def workflow_form_of(run: AnyWorkflowRunRef) -> Literal['GRAPH', 'DURABLE_FUNCTION']:
    """The form of the workflow that the type of a ref names, also when the ref was made from an id alone."""
    return 'GRAPH' if isinstance(run, GraphRunRef) else 'DURABLE_FUNCTION'


type AnyTaskRunRef = TaskRunRef[object, object, object]
"""Any task run ref (every ref type is covariant in its parameters)."""
type AnyDurableRunRef = DurableRunRef[object, object, object]
type AnyGraphRunRef = GraphRunRef[object, object]
type AnyWorkflowRunRef = AnyDurableRunRef | AnyGraphRunRef
"""Any workflow run ref: a durable-function run or a graph run."""
type AnyRunRef = AnyTaskRunRef | AnyWorkflowRunRef
type EncodedTaskRunRef = TaskRunRef[EncodedValue, EncodedValue, EncodedError]
"""A task run ref with its values left encoded (`TaskRunRef.of_id`, `parse_lost_call`)."""
type EncodedWorkflowRunRef = (
    DurableRunRef[EncodedValue, EncodedValue, EncodedError] | GraphRunRef[EncodedValue, EncodedValue]
)
"""A workflow run ref of the form that the run has, with its values left encoded (`app.workflow_run`, run lists)."""














class CreatedByNoRun(Enum):
    """The `key` of `limits.list_runs` for a per-creating-run limit: the runs created outside any run (top-level, scheduled, and rerun runs)."""

    NO_RUN = 'NO_RUN'


@final
@dataclass(frozen=True, slots=True)
class SentByCaller:
    """The run was sent or started by a caller outside any run."""


@final
@dataclass(frozen=True, slots=True)
class ScheduledFire:
    """A schedule fired this run at `fire_time`."""

    schedule: str
    fire_time: datetime


@final
@dataclass(frozen=True, slots=True)
class SentByRun:
    """A run created this run: a workflow run (as a step, child, or recorded send/start; `step` is 1-based when from a step), or a task run whose attempt sent or started it through `attempt.app` (`run_id` is a `TaskRunId`, `step` is `None`)."""

    run_id: WorkflowRunId | TaskRunId
    step: int | None


@final
@dataclass(frozen=True, slots=True)
class RerunOf:
    """This run was created by `rerun` / `rerun_keyed` from `source`."""

    source: TaskRunId | WorkflowRunId


@final
@dataclass(frozen=True, slots=True)
class EndHookOf:
    """An end hook started this run when the run `run_id` (or its 1-based `step`) ended."""

    run_id: WorkflowRunId
    step: int | None


type Origin = SentByCaller | ScheduledFire | SentByRun | RerunOf | EndHookOf


class PauseReason(Enum):
    """Who paused a workflow run."""

    OPERATOR = 'OPERATOR'
    RUN = 'RUN'
    PARENT = 'PARENT'


@final
@dataclass(frozen=True, slots=True)
class TaskRunOpen:
    """A task run that has not ended."""

    code: Literal[
        TaskRunStateCode.WAITING,
        TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
        TaskRunStateCode.CLAIMED,
        TaskRunStateCode.RUNNING,
        TaskRunStateCode.CANCELLING,
    ]

    def __str__(self) -> str:
        """The text form: `OPEN` and the code (`OPEN RUNNING`)."""
        return f'OPEN {self.code.value}'


@final
@dataclass(frozen=True, slots=True)
class RunEnded:
    """A run that ended, and how."""

    end: RunEndKind

    def __str__(self) -> str:
        """The text form: `ENDED` and the end (`ENDED COMPLETED`)."""
        return f'ENDED {self.end.value}'


type TaskRunState = TaskRunOpen | RunEnded
"""The state of a task run: open (with its state code), or ended (with its end)."""


@final
@dataclass(frozen=True, slots=True)
class OnQueue:
    """The task run waits on the queue `name`."""

    name: str


@final
@dataclass(frozen=True, slots=True)
class InlineStepRun:
    """The task run is an inline step of a workflow run: it runs in that run's wake-up and has no queue."""


@final
@dataclass(frozen=True, slots=True)
class DatabaseStepRun:
    """The task run is a database step of a workflow run: it runs in that run's wake-up and has no queue."""


type TaskRunQueue = OnQueue | InlineStepRun | DatabaseStepRun
"""Where a task run waits for a worker."""


@final
@dataclass(frozen=True, slots=True)
class TaskRunFacts:
    """Current state and facts of a task run (`trace_id` is captured from OTLP context when sent)."""

    state: TaskRunState
    task_name: str
    queue: TaskRunQueue
    origin: Origin
    sent_at: datetime
    due_at: datetime
    start_by: datetime | None
    """The latest time at which the first attempt, or every attempt, may begin; `None`: no bound."""
    idempotency_key: str | ValueErased | None
    operation_key: str
    priority: int
    limit_place: LimitPlace
    trace_id: str | None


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
    def parse(text: str) -> Ok[QuarantineId] | Err[InvalidCall[ParseInvalid]]:
        try:
            event_seq, wf_id = _core.parse_quarantine_id(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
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
@dataclass(frozen=True, slots=True)
class Quarantine:
    """Why the engine stopped a workflow run and what to fix before unblocking."""

    id: QuarantineId
    reason: QuarantineReason
    detail: str
    since: datetime


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunOpen:
    """A workflow run that runs (`ACTIVE`) or is ending (`ENDING`: running steps or children finish or cancel before
    the end record commits)."""

    code: Literal[WorkflowRunStateCode.ACTIVE, WorkflowRunStateCode.ENDING]

    def __str__(self) -> str:
        """The text form: `OPEN` and the code (`OPEN ACTIVE`)."""
        return f'OPEN {self.code.value}'


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunPaused:
    """A paused workflow run: nothing new starts; running work finishes."""

    pause_reason: PauseReason

    def __str__(self) -> str:
        """The text form: `PAUSED` and the reason (`PAUSED OPERATOR`)."""
        return f'PAUSED {self.pause_reason.value}'


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunQuarantined:
    """A quarantined workflow run that was running (`QUARANTINED`) or ending (`QUARANTINED_WHILE_ENDING`); unblock
    returns it there."""

    code: Literal[WorkflowRunStateCode.QUARANTINED, WorkflowRunStateCode.QUARANTINED_WHILE_ENDING]
    quarantine: Quarantine

    def __str__(self) -> str:
        """The text form: the code and the quarantine reason (`QUARANTINED_WHILE_ENDING JOURNAL_MISMATCH`)."""
        return f'{self.code.value} {self.quarantine.reason.value}'


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunQuarantinedWhilePaused:
    """A quarantined workflow run that was paused; unblock returns it to paused with `pause_reason`."""

    quarantine: Quarantine
    pause_reason: PauseReason

    def __str__(self) -> str:
        """The text form: `QUARANTINED_WHILE_PAUSED`, the quarantine reason and the pause reason."""
        return f'QUARANTINED_WHILE_PAUSED {self.quarantine.reason.value} {self.pause_reason.value}'


type WorkflowRunState = (
    WorkflowRunOpen | WorkflowRunPaused | WorkflowRunQuarantined | WorkflowRunQuarantinedWhilePaused | RunEnded
)
"""The state of a workflow run, with the data that only that state has."""


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunFacts:
    """Current state, allowed commands, and facts of a workflow run (`trace_id` is captured from OTLP context when started)."""

    state: WorkflowRunState
    allowed_commands: frozenset[WorkflowCommand]
    workflow_name: str
    workflow_version: int
    form: Literal[RunForm.DURABLE_FUNCTION, RunForm.GRAPH]
    origin: Origin
    started_at: datetime
    due_at: datetime
    deadline: datetime | None
    idempotency_key: str | ValueErased | None
    limit_place: LimitPlace
    end_requested_at: datetime | None
    end_window_ends_at: datetime | None
    pending_version_move: int | None
    trace_id: str | None


class CancelScope(Enum):
    """What cancelling a task run does when its body is running."""

    STOP_IF_RUNNING = 'STOP_IF_RUNNING'
    ONLY_IF_NOT_RUNNING = 'ONLY_IF_NOT_RUNNING'


class RunningSteps(Enum):
    """What ending a workflow run does to currently running steps; waiting and claimed steps are always cancelled."""

    STOP_RUNNING_STEPS = 'STOP_RUNNING_STEPS'
    LET_RUNNING_STEPS_FINISH = 'LET_RUNNING_STEPS_FINISH'






class SignalDelivery(Enum):
    DELIVERED = 'DELIVERED'
    """A waiting step of the run took the signal."""
    BUFFERED = 'BUFFERED'
    """The signal is stored in the run's buffer until a wait takes it."""
    DUPLICATE = 'DUPLICATE'
    """An earlier signal with the same dedup key and payload already exists; this call wrote nothing."""


class SignalSent:
    """A signal committed. `buffered` is the buffered count for this signal name when `delivery == BUFFERED`, else `None`."""

    __slots__ = ('_run_id', '_delivery', '_buffered', '_signal_seq', '_retention_class_id', '_dedup_digest', '_retention')
    _run_id: WorkflowRunId
    _delivery: SignalDelivery
    _buffered: int | None
    _signal_seq: int | None
    _retention_class_id: int
    _dedup_digest: uuid.UUID | None
    _retention: Retention | None

    def __init__(
        self,
        run_id: WorkflowRunId,
        delivery: SignalDelivery,
        buffered: int | None,
        signal_seq: int | None = None,
        retention_class_id: int = 1,
        dedup_digest: uuid.UUID | None = None,
        retention: Retention | None = None,
    ) -> None:
        self._run_id = run_id
        self._delivery = delivery
        self._buffered = buffered
        self._signal_seq = signal_seq
        self._retention_class_id = retention_class_id
        self._dedup_digest = dedup_digest
        self._retention = retention

    @property
    def run_id(self) -> WorkflowRunId:
        return self._run_id

    @property
    def delivery(self) -> SignalDelivery:
        return self._delivery

    @property
    def buffered(self) -> int | None:
        return self._buffered

    def __repr__(self) -> str:
        return f'{type(self).__name__}(run_id={self._run_id!r}, delivery={self._delivery!r}, buffered={self._buffered!r})'


@final
class SignalAwaitingReply[R](SignalSent):
    """A signal expecting a reply of type `R` committed; wait with `app.wait_reply` or `ChangeOf.reply`."""

    __slots__ = ('_reply_type_hint',)
    _reply_type_hint: object

    def __init__(
        self,
        run_id: WorkflowRunId,
        delivery: SignalDelivery,
        buffered: int | None,
        signal_seq: int | None = None,
        # SAFETY: a type expression of the author (class, generic alias, union); the decoder that reads it checks it.
        reply_type_hint: object = object,
        retention_class_id: int = 1,
        dedup_digest: uuid.UUID | None = None,
        retention: Retention | None = None,
    ) -> None:
        super().__init__(run_id, delivery, buffered, signal_seq, retention_class_id, dedup_digest, retention)
        self._reply_type_hint = reply_type_hint

    def _reply_type(self, reply: R) -> R:
        return reply




















class ReplyNotComingCause(Enum):
    SIGNAL_NOT_CONSUMED = 'SIGNAL_NOT_CONSUMED'
    """The run ended before a wait took the signal."""
    CONSUMED_WITH_NO_REPLY = 'CONSUMED_WITH_NO_REPLY'
    """A wait took the signal and the run ended without replying."""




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
    def parse(text: str) -> Ok[WorkerId] | Err[InvalidCall[ParseInvalid]]:
        try:
            parsed = _core.parse_worker_id(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
        return Ok(WorkerId(parsed))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, WorkerId) and self._value == other._value

    def __hash__(self) -> int:
        return hash(('WorkerId', self._value))

    def __repr__(self) -> str:
        return f'WorkerId({self.to_text()!r})'


@final
class ChildProcessIncidentId:
    """Opaque id of one incident of a shared child process that died without a known culprit."""

    __slots__ = ('_value',)
    _value: int

    def __init__(self, value: int) -> None:
        self._value = value

    @classmethod
    def _from_int(cls, value: int) -> ChildProcessIncidentId:
        return cls(value)

    def to_text(self) -> str:
        return _core.format_child_process_incident_id(self._value)

    @staticmethod
    def parse(text: str) -> Ok[ChildProcessIncidentId] | Err[InvalidCall[ParseInvalid]]:
        try:
            parsed = _core.parse_child_process_incident_id(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
        return Ok(ChildProcessIncidentId(parsed))

    # SAFETY: the signature of `object.__eq__`; the body narrows with `isinstance`.
    def __eq__(self, other: object) -> bool:
        return isinstance(other, ChildProcessIncidentId) and self._value == other._value

    def __hash__(self) -> int:
        return hash(('ChildProcessIncidentId', self._value))

    def __repr__(self) -> str:
        return f'ChildProcessIncidentId({self.to_text()!r})'


@final
@dataclass(frozen=True, slots=True)
class RanOnTestRuntime:
    """The attempt ran on the test runtime: no worker process claimed it, so it has no `WorkerId`."""


@final
class FeedPosition:
    """Position of one event in the event feed: a (group, index) pair that the user never builds or reads, only saves and passes back. It marks the place to resume from, one position per event. `to_text()` serializes it.
    """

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
    def parse(text: str) -> Ok[FeedPosition] | Err[InvalidCall[ParseInvalid]]:
        try:
            kind, group, index = _core.parse_feed_position(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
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
    """Opaque version token of a change wait (`Seen.token`); pass it as `after` to the next wait."""

    __slots__ = ('_text', '_count')
    _text: str
    _count: int | None

    def __init__(self, text: str, *, _count: int | None = None) -> None:
        self._text = text
        self._count = _count

    @classmethod
    def _from_raw(cls, text: str, *, count: int | None = None) -> ChangeToken:
        return cls(text, _count=count)

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[ChangeToken] | Err[InvalidCall[ParseInvalid]]:
        try:
            canonical = _core.parse_change_token(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
        return Ok(ChangeToken(canonical))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ChangeToken) and self._text == other._text

    def __hash__(self) -> int:
        return hash(('ChangeToken', self._text))

    def __repr__(self) -> str:
        return f'ChangeToken({self._text!r})'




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
    def parse(text: str) -> Ok[PageCursor] | Err[InvalidCall[ParseInvalid]]:
        try:
            canonical = _core.parse_page_cursor(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
        return Ok(PageCursor(canonical))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, PageCursor) and self._text == other._text

    def __hash__(self) -> int:
        return hash(('PageCursor', self._text))

    def __repr__(self) -> str:
        return f'PageCursor({self._text!r})'


@final
class TraceLink:
    """The link of a trace id in a task detail of the web UI: an `http` or `https` URL with one `{trace_id}`, such as
    `https://traces.example.com/trace/{trace_id}`. Another text refuses `TEXT_FORM_MALFORMED`."""

    __slots__ = ('_text',)
    _text: str

    def __init__(self, text: str) -> None:
        self._text = text

    def to_text(self) -> str:
        return self._text

    @staticmethod
    def parse(text: str) -> Ok[TraceLink] | Err[InvalidCall[ParseInvalid]]:
        try:
            template = _core.parse_trace_link(text)
        except ValueError as err:
            return Err(stored_text_refusal(err))
        return Ok(TraceLink(template))

    def __eq__(self, other: object) -> bool:
        return isinstance(other, TraceLink) and self._text == other._text

    def __hash__(self) -> int:
        return hash(('TraceLink', self._text))

    def __repr__(self) -> str:
        return f'TraceLink({self._text!r})'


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
@dataclass(frozen=True, slots=True)
class EncodedValue:
    """A stored value left encoded (from `of_id`, `parse_lost_call`, or `HeldCall.parse`)."""

    text: str
    size_bytes: int


@final
@dataclass(frozen=True, slots=True)
class ErrorDataErased:
    """The declared error's data existed and was erased: its codec key was destroyed."""


@final
@dataclass(frozen=True, slots=True)
class EncodedError:
    """A declared error left encoded: its `code` and encoded `data` (`None` when the error carries no data; `ErrorDataErased` when its codec key was destroyed).
    """

    code: str
    data: EncodedValue | ErrorDataErased | None


class EndedBy(Enum):
    WORKER = 'WORKER'
    RECOVERY = 'RECOVERY'


@final
@dataclass(frozen=True, slots=True)
class AttemptCompleted:
    ended_at: datetime


@final
@dataclass(frozen=True, slots=True)
class AttemptFailed:
    """The task body returned a declared error."""

    error: EncodedError
    ended_at: datetime


@final
@dataclass(frozen=True, slots=True)
class AttemptEndedByEngine:
    """Perennial ended the attempt with a built-in code, or with the deadline cause of a task run whose deadline passed
    (`DeadlineCause`), recorded by its worker or by recovery."""

    code: BuiltInCode | DeadlineCause
    ended_by: EndedBy
    ended_at: datetime


@final
@dataclass(frozen=True, slots=True)
class AttemptCancelled:
    """The running attempt was stopped by cancellation."""

    cause: CancelCause
    ended_at: datetime


# An attempt, a step and a keyed run are closed unions by state: an open one has no end, a drain
# release records that the attempt began and was released, an ended one has its end.


@final
@dataclass(frozen=True, slots=True)
class AttemptOpen:
    """An attempt that has not ended (`number` is 1-based, 1 to 32,767; `began_at` is `None` until the body starts)."""

    number: int
    worker: WorkerId
    claimed_at: datetime
    began_at: datetime | None
    claims: int

    def __str__(self) -> str:
        """The text form: `OPEN`."""
        return 'OPEN'


@final
@dataclass(frozen=True, slots=True)
class AttemptReleasedAtDrain:
    """The attempt began, and its worker released it at a drain. The attempt is not ended: the same `number` appears again when a worker claims it again."""

    number: int
    worker: WorkerId
    claimed_at: datetime
    began_at: datetime
    claims: int
    released_at: datetime

    def __str__(self) -> str:
        """The text form: `RELEASED_AT_DRAIN`."""
        return 'RELEASED_AT_DRAIN'


@final
@dataclass(frozen=True, slots=True)
class AttemptEnded:
    """An attempt that ended, how it ended, and the exit facts that the end gave (`None` where it has none)."""

    number: int
    worker: WorkerId
    claimed_at: datetime
    began_at: datetime | None
    claims: int
    end: AttemptCompleted | AttemptFailed | AttemptEndedByEngine | AttemptCancelled
    ended_how: BuiltInCode | None
    exit_kind: ChildProcessExitKind | None
    exit_value: int | None

    def __str__(self) -> str:
        """The text form: `ENDED` and the end: `ENDED COMPLETED`, `ENDED FAILED`, `ENDED BY_ENGINE <code>`, `ENDED CANCELLED <cause>`."""
        match self.end:
            case AttemptCompleted():
                return 'ENDED COMPLETED'
            case AttemptFailed():
                return 'ENDED FAILED'
            case AttemptEndedByEngine(code=code):
                return f'ENDED BY_ENGINE {code.value}'
            case AttemptCancelled(cause=cause):
                return f'ENDED CANCELLED {cause.value}'


type AttemptFacts = AttemptOpen | AttemptReleasedAtDrain | AttemptEnded
"""Facts of one task attempt: open, released at a drain, or ended."""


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
    KEPT_RUNNING = 'KEPT_RUNNING'


def _state_word_of_end(end: RunEndKind) -> StepStateCode:
    match end:
        case RunEndKind.COMPLETED:
            return StepStateCode.SUCCEEDED
        case RunEndKind.CANCELLED:
            return StepStateCode.CANCELLED
        case RunEndKind.FAILED | RunEndKind.DEADLINE_PASSED:
            return StepStateCode.FAILED


@final
@dataclass(frozen=True, slots=True)
class StepOpen:
    """A step that has not ended (`number` is 1-based; `node` is set for graph steps; `run` says if the step made its run).
    """

    number: int
    node: str | None
    kind: StepKind
    state: Literal[StepStateCode.PENDING, StepStateCode.READY, StepStateCode.STARTED]
    run: OpenStepRun
    recorded_at: datetime

    def __str__(self) -> str:
        """The text form: `OPEN` and the state (`OPEN STARTED`)."""
        return f'OPEN {self.state.value}'


@final
@dataclass(frozen=True, slots=True)
class StepHasRun:
    """The step made a run: `run_id` is the id of its task run or child workflow run."""

    run_id: TaskRunId | WorkflowRunId


@final
@dataclass(frozen=True, slots=True)
class StepHasNoRun:
    """The step has no run: its kind never makes one (a sleep step), or the step ended before a run was made (its run limit was full, its deadline had passed, or its call was refused)."""


@final
@dataclass(frozen=True, slots=True)
class StepRunNotMadeYet:
    """The step has not made its run yet."""


type StepRun = StepHasRun | StepHasNoRun
"""The run of an ended step: the run that it made, or the statement that the step has no run."""

type OpenStepRun = StepHasRun | StepHasNoRun | StepRunNotMadeYet
"""The run of an open step: the run that it made, the statement that the step has no run, or the statement that the run is not made yet."""


@final
@dataclass(frozen=True, slots=True)
class StepEnded:
    """A step whose run ended. `ended_at` is when the step ended; `recorded_at` is when its row was first written.
    `end` is the only statement of how it ended: the state word of the step is derived from it (`COMPLETED` is
    `SUCCEEDED`, `CANCELLED` is `CANCELLED`, every other end is `FAILED`)."""

    number: int
    node: str | None
    kind: StepKind
    run: StepRun
    recorded_at: datetime
    ended_at: datetime
    end: RunEndKind

    def __str__(self) -> str:
        """The text form: `ENDED`, the state word derived from the end, and the end (`ENDED SUCCEEDED COMPLETED`)."""
        return f'ENDED {_state_word_of_end(self.end).value} {self.end.value}'


@final
@dataclass(frozen=True, slots=True)
class StepSkipped:
    """A step that never ran: it has no run and no end."""

    number: int
    node: str | None
    kind: StepKind
    state: Literal[StepStateCode.SKIPPED]
    recorded_at: datetime

    def __str__(self) -> str:
        """The text form: `SKIPPED`."""
        return self.state.value


@final
@dataclass(frozen=True, slots=True)
class StepKeptRunning:
    """A child workflow step that the parent run left running when it ended: `child` keeps running, so the step has no end."""

    number: int
    node: str | None
    kind: StepKind
    state: Literal[StepStateCode.KEPT_RUNNING]
    child: WorkflowRunId
    recorded_at: datetime
    parent_ended_at: datetime

    def __str__(self) -> str:
        """The text form: `KEPT_RUNNING`."""
        return self.state.value


type StepFacts = StepOpen | StepEnded | StepSkipped | StepKeptRunning
"""One step of a workflow run: open, ended, skipped or kept running."""

type TaskStepReadEnd = (
    NotCompleted[BuiltInFailure[NodeEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[NodeEndCancel]]
    | NotCompleted[DeadlinePassed[NodeEndDeadline]] | NotCompleted[NodeSkipped]
)
"""The ends of a task step or a graph node of a task that `app.step` reads (the codes of the profile `node_end`)."""
type DurableFunctionStepReadEnd = (
    NotCompleted[BuiltInFailure[ChildEndFailure]] | NotCompleted[FailedOutcomeReturned] | NotCompleted[Cancelled[ChildEndCancel]]
    | NotCompleted[DeadlinePassed[ChildEndDeadline]] | NotCompleted[NodeSkipped] | NotCompleted[ChildStepKeptRunning]
)
"""The ends of a durable-function child that `app.step` reads (the codes of the profile `child_end`)."""
type GraphStepReadEnd = DurableFunctionStepReadEnd | NotCompleted[EndJoinNotMet]
"""The ends of a child graph that `app.step` reads (the codes of the profile `child_end`)."""
type SignalWaitStepReadEnd = (
    NotCompleted[BuiltInFailure[SignalWaitEndFailure]] | NotCompleted[Cancelled[SignalWaitEndCancel]] | NotCompleted[NodeSkipped]
)
"""The ends of a signal wait node that `app.step` reads (the codes of the profile `signal_wait_end`)."""


@final
class StepState[T, E, End = TaskStepReadEnd]:
    """One step read with its definition: its facts and its outcome (`SubjectNotEnded` while the step is open). `End`
    holds the `NotCompleted` ends of the definition's kind."""

    __slots__ = ('_facts', '_outcome')
    _facts: StepFacts
    _outcome: Completed[T] | E | End | SubjectNotEnded

    def __init__(self, facts: StepFacts, outcome: Completed[T] | E | End | SubjectNotEnded) -> None:
        self._facts = facts
        self._outcome = outcome

    @property
    def facts(self) -> StepFacts:
        return self._facts

    @property
    def outcome(self) -> Completed[T] | E | End | SubjectNotEnded:
        return self._outcome

    def __repr__(self) -> str:
        return f'StepState(facts={self._facts!r}, outcome={self._outcome!r})'


@final
@dataclass(frozen=True, slots=True)
class EndHooksStarted:
    """Runs started by the subject's end hooks."""

    runs: tuple[TaskRunId | WorkflowRunId, ...]




@final
class RunPage:
    """One page of a run list (up to `page_size` items, 1 to 1,000). `position` is the page's snapshot feed position.
    `next_page` is `None` on the last page.
    """

    __slots__ = ('_items', '_next_page', '_position')
    _items: tuple[RunSummary, ...]
    _next_page: PageCursor | None
    _position: FeedPosition

    def __init__(
        self,
        items: tuple[RunSummary, ...],
        next_page: PageCursor | None,
        position: FeedPosition,
    ) -> None:
        self._items = items
        self._next_page = next_page
        self._position = position

    @property
    def items(self) -> tuple[RunSummary, ...]:
        return self._items

    @property
    def next_page(self) -> PageCursor | None:
        return self._next_page

    @property
    def position(self) -> FeedPosition:
        return self._position

    def __repr__(self) -> str:
        return (
            f'RunPage(items={self._items!r}, next_page={self._next_page!r}, '
            f'position={self._position!r})'
        )


@final
@dataclass(frozen=True, slots=True)
class TaskRunSummary:
    """One task run of a run list (`sent_at`: when it was sent). `TaskRunRef.of_id(run)` makes its ref."""

    run_id: TaskRunId
    form: Literal[RunForm.TASK]
    name: str
    state: TaskRunState
    sent_at: datetime


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunSummary:
    """One workflow run of a run list (`sent_at`: when it was started). `form` names the kind of the run, so a tool
    makes the ref of that form with `of_id`."""

    run_id: WorkflowRunId
    form: Literal[RunForm.DURABLE_FUNCTION, RunForm.GRAPH]
    name: str
    workflow_version: int
    state: WorkflowRunState
    sent_at: datetime


type RunSummary = TaskRunSummary | WorkflowRunSummary
"""One row of a run list: a task run or a workflow run, each with the state of its kind."""


@final
@dataclass(frozen=True, slots=True)
class KeyedRunOpen[R]:
    """The run that an idempotency key names, not ended."""

    run: R

    def __str__(self) -> str:
        """The text form: `OPEN`."""
        return 'OPEN'


@final
@dataclass(frozen=True, slots=True)
class KeyedRunEnded[R]:
    """The run that an idempotency key names, ended with `end`."""

    run: R
    end: RunEndKind

    def __str__(self) -> str:
        """The text form: `ENDED` and the end (`ENDED COMPLETED`)."""
        return f'ENDED {self.end.value}'


type KeyedRun[R] = KeyedRunOpen[R] | KeyedRunEnded[R]
"""The run that an idempotency key names now: open, or ended."""










@final
@dataclass(frozen=True, slots=True)
class OutputChunk:
    """One chunk of live task output (`number` is 1-based within its attempt; at most 65,536 bytes)."""

    number: int
    data: bytes


@final
@dataclass(frozen=True, slots=True)
class OutputPosition:
    """A read cursor in live output: chunk `number` (0 = before the first chunk) of attempt `attempt` (1-based). Chunk numbers restart at 1 in every attempt.
    """

    attempt: int
    number: int






class StopCause(Enum):
    """Why a stop request was sent to a running task attempt or inline step (8 causes). `CLAIM_LOST`: the attempt no longer holds its claim.
    """

    TASK_RUN_CANCEL = 'TASK_RUN_CANCEL'
    TASK_RUN_CANCEL_BY_RUN = 'TASK_RUN_CANCEL_BY_RUN'
    WORKFLOW_RUN_ENDING = 'WORKFLOW_RUN_ENDING'
    STOPPED_BY_WORKFLOW_CODE = 'STOPPED_BY_WORKFLOW_CODE'
    TIMEOUT_PASSED = 'TIMEOUT_PASSED'
    WAKE_UP_TIME_LIMIT = 'WAKE_UP_TIME_LIMIT'
    WORKER_DRAINING = 'WORKER_DRAINING'
    CLAIM_LOST = 'CLAIM_LOST'




class ScheduleStateCode(Enum):
    FIRING = 'FIRING'
    PAUSED = 'PAUSED'


class ScheduleOwner(Enum):
    CODE = 'CODE'
    DATA = 'DATA'


@final
@dataclass(frozen=True, slots=True)
class ScheduleState:
    state: ScheduleStateCode
    owner: ScheduleOwner
    target: str
    next_fire_at: datetime | None


@final
@dataclass(frozen=True, slots=True)
class FiredRun:
    """One entry of the fire history: a fire time that made a run. `skipped_before` counts missed fire times beyond
    catch-up.
    """

    fire_time: datetime
    run_id: TaskRunId | WorkflowRunId
    skipped_before: int


class FireRefusalCode(StrEnum):
    """Why a fire time made no run: one of eight causes."""
    ID_RANGE_CLOSED = 'ID_RANGE_CLOSED'
    RUN_LIMIT_FULL = 'RUN_LIMIT_FULL'
    QUEUE_NOT_SERVED_FOR_TASK_MODE = 'QUEUE_NOT_SERVED_FOR_TASK_MODE'
    VALUE_OVER_REGISTERED_LIMIT = 'VALUE_OVER_REGISTERED_LIMIT'
    FIRE_TIME_TAKEN_BY_ANOTHER_RUN = 'FIRE_TIME_TAKEN_BY_ANOTHER_RUN'
    LIMIT_KEY_INVALID = 'LIMIT_KEY_INVALID'
    STORED_INPUT_UNREADABLE = 'STORED_INPUT_UNREADABLE'
    TARGET_IS_NOT_A_QUEUED_TASK = 'TARGET_IS_NOT_A_QUEUED_TASK'


@final
@dataclass(frozen=True, slots=True)
class FireRefused:
    """A scheduled fire time produced no run, with its refusal `code`. The same type is the feed event payload and the schedule fire history entry.
    """

    fire_time: datetime
    code: FireRefusalCode
    skipped_before: int


type Fire = FiredRun | FireRefused


class QueueStateCode(Enum):
    CLAIMING = 'CLAIMING'
    PAUSED = 'PAUSED'


@final
@dataclass(frozen=True, slots=True)
class QueueState:
    state: QueueStateCode
    waiting: int
    claimed: int


@final
@dataclass(frozen=True, slots=True)
class CrashedAlone:
    """This run was alone in a new child process, and the process died."""
    run_id: TaskRunId


@final
@dataclass(frozen=True, slots=True)
class BlockedEventLoop:
    """This run held the event loop of its child process."""
    run_id: TaskRunId


@final
@dataclass(frozen=True, slots=True)
class Stuck:
    """The body of this run did not stop."""
    run_id: TaskRunId


@final
@dataclass(frozen=True, slots=True)
class PassedMemoryLimitAlone:
    """This run was alone in a new child process, and the process passed its memory limit."""
    run_id: TaskRunId


@final
@dataclass(frozen=True, slots=True)
class SetByOperator:
    """An operator decided it, with this reason."""
    reason: str


@final
@dataclass(frozen=True, slots=True)
class RanWithoutCrash:
    """100 attempts of the task in sequence ran alone and ended without a crash."""


type RunsAloneCause = CrashedAlone | BlockedEventLoop | Stuck | PassedMemoryLimitAlone | SetByOperator


@final
@dataclass(frozen=True, slots=True)
class SharesProcess:
    """The attempts of the task run on the seats of its declared execution."""


@final
@dataclass(frozen=True, slots=True)
class OnTest:
    """The task stood in an incident of a shared child process. `runs_left` of its attempts still have to end alone without a
    crash; its other attempts share a process."""
    runs_left: int
    since: datetime


@final
@dataclass(frozen=True, slots=True)
class RunsAlone:
    """Each attempt of the task runs alone. A task that the engine found shares a process again when `runs_without_crash`
    reaches 100; for `SetByOperator` it is 0 and is not counted, and only `share_again` ends it."""
    cause: RunsAloneCause
    since: datetime
    runs_without_crash: int


@final
@dataclass(frozen=True, slots=True)
class RunLimitState:
    """Live bound of a run limit (`max_open` may differ from `initial_max_open` after `set_max_open`). `initial_max_open` is the seed that the database stored when the limit was first registered; every reader sees the same value.
    """

    max_open: int
    initial_max_open: int
    when_full: WhenFull








class FeedStart(Enum):
    NOW = 'NOW'
    OLDEST = 'OLDEST'


class WorkerStateCode(Enum):
    LIVE = 'LIVE'
    DRAIN_REQUESTED = 'DRAIN_REQUESTED'
    STOPPED = 'STOPPED'
    DECLARED_DEAD = 'DECLARED_DEAD'


@final
@dataclass(frozen=True, slots=True)
class NoDrainClock:
    """The child process has no drain clock: it serves, it closes while its occupants finish, or it was killed."""


@final
@dataclass(frozen=True, slots=True)
class DrainClockRunning:
    """The drain clock of a draining child process: it runs since `started_at`, when an occupant of the child process was first stuck; the worker kills the child process at `deadline` at the latest."""

    started_at: datetime
    deadline: datetime


type DrainClock = NoDrainClock | DrainClockRunning
"""The drain clock of a child process: none, or running. It runs exactly when the state of the child process is `DRAINING`."""


@final
@dataclass(frozen=True, slots=True)
class ChildProcessFacts:
    """Snapshot of one child process managed by a worker."""

    pid: int
    execution: ExecutionKind
    state: Literal['SERVING', 'CLOSING', 'DRAINING', 'KILLED_EXIT_NOT_SEEN']
    occupants: int
    stuck: int
    """The number of occupants that are stuck."""
    drain: DrainClock


@final
@dataclass(frozen=True, slots=True)
class AppDatabaseWithoutListen:
    """An app database whose relay should listen and has no LISTEN: the relay polls its outbox, and the worker tries the LISTEN again."""

    name: str
    """The name that the app declares for the database."""
    since: datetime
    """Since when: the start of the worker, or the time at which it lost the connection."""


@final
@dataclass(frozen=True, slots=True)
class WorkerFacts:
    """Typed worker snapshot (`tasks_without_body` and `child_processes` are each capped at 64 entries; `*_count` holds totals).
    """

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
    children_cpu_millicores: int | None
    attempts_running: int
    attempts_claimed: int
    wake_ups_running: int
    seats_busy: int
    """Seats in use: `attempts_running` + `wake_ups_running`."""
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
    app_databases_without_listen: tuple[AppDatabaseWithoutListen, ...]
    """The app databases whose relay should listen and has no LISTEN at the time of the snapshot, in name order."""


@final
@dataclass(frozen=True, slots=True)
class WorkerWithoutSnapshot:
    """A worker that has registered but has not written a snapshot yet (it holds no snapshot fields)."""

    id: WorkerId
    state: WorkerStateCode
    started_at: datetime
    last_beat_at: datetime


class HealthCheckName(Enum):
    """Built-in cluster health checks reported by `ops.health()`."""

    SCHEMA = 'SCHEMA'
    """Schema version and required objects match the client."""
    FUTURE_ID_RANGES = 'FUTURE_ID_RANGES'
    """Time-bounded id windows are pre-allocated ahead of current time."""
    FEED_READER_LAG = 'FEED_READER_LAG'
    """Registered feed readers are within their configured `max_lag`."""
    FEED_SEQUENCER_LAG = 'FEED_SEQUENCER_LAG'
    """Pending unsequenced feed rows and their oldest age."""
    PINNED_RANGES = 'PINNED_RANGES'
    """Id windows pinned by open long-running runs and their oldest open run."""
    TASK_BODY_MISSING = 'TASK_BODY_MISSING'
    """Live workers are serving every registered task body."""
    ENDING_RUNS = 'ENDING_RUNS'
    """Workflow runs in `ENDING` are making progress toward terminal state."""
    UNSERVED_ROUTES = 'UNSERVED_ROUTES'
    """A live worker serves each queue and execution mode with due work."""
    APP_DATABASE_RELAYS = 'APP_DATABASE_RELAYS'
    """Each relay of an app database that should listen has its LISTEN; without it the relay polls."""


class HealthCheckStatus(Enum):
    PASSING = 'PASSING'
    FAILING = 'FAILING'


@final
@dataclass(frozen=True, slots=True)
class HealthCheck:
    name: HealthCheckName
    status: HealthCheckStatus
    detail: str


@final
@dataclass(frozen=True, slots=True)
class RefusedHeldCallCount:
    """The refused held calls of one refusal code, as `HeldCallRefusedEvent.code` names it."""

    code: HeldCallRefusalCode | DeployCode | InvalidCallCode
    calls: int


@final
@dataclass(frozen=True, slots=True)
class RefusedHeldCalls:
    """Held calls that were refused at their apply: the transaction of the caller committed, and the run was not made.
    `window` is how far back the counts go: 24 hours, or less when that time has more than 10,000 refusals. `by_code`
    has each code that refused a call, the most frequent first."""

    window: timedelta
    by_code: tuple[RefusedHeldCallCount, ...]


@final
@dataclass(frozen=True, slots=True)
class HealthReport:
    """Cluster health snapshot (bounded worker list and built-in checks). A worker with no snapshot yet is a `WorkerWithoutSnapshot`.
    `refused_held_calls` is a fact for an operator, and no check fails for it.
    """

    workers: tuple[WorkerFacts | WorkerWithoutSnapshot, ...]
    checks: tuple[HealthCheck, ...]
    refused_held_calls: RefusedHeldCalls


@final
@dataclass(frozen=True, slots=True)
class RegisteredVersion:
    version: int
    queue: str
    execution: ExecutionKind
    registered_at: datetime


@final
@dataclass(frozen=True, slots=True)
class RegisteredWorkflow:
    name: str
    versions: tuple[RegisteredVersion, ...]


class WorkerExitCode(Enum):
    """Process exit status of `perennial worker` (numeric exit codes 0 through 6, 9, 64 and 70)."""

    STOPPED = 'STOPPED'
    """Exit code 0: clean stop after signal or drain request."""
    CONFIG_INVALID = 'CONFIG_INVALID'
    """Exit code 1: configuration or definition check failed."""
    WORKER_CONFIG_MISSING = 'WORKER_CONFIG_MISSING'
    """Exit code 2: no `Worker` profile configured."""
    DEPLOYMENT_PROBLEM = 'DEPLOYMENT_PROBLEM'
    """Exit code 3: the deployment refused the worker (schema, registration, permissions). A new start alone is refused
    again."""
    TRANSIENT_ERROR = 'TRANSIENT_ERROR'
    """Exit code 4: a cause that may clear stopped the start or the serve, for example a database that cannot be
    reached, a deadlock or a serialization conflict. The code in the line on stderr tells which."""
    SELF_STOPPED_BY_LIVENESS = 'SELF_STOPPED_BY_LIVENESS'
    """Exit code 5: worker stopped itself before its lease expired."""
    MODULE_IMPORT_FAILED = 'MODULE_IMPORT_FAILED'
    """Exit code 6: importing the module of the app raised."""
    DEPLOYMENT_PROBLEM_MAY_CLEAR = 'DEPLOYMENT_PROBLEM_MAY_CLEAR'
    """Exit code 9: the deployment refused the worker for a cause that can pass with no change of the deployment, for
    example an older worker that still runs or a start hook that failed. Start the worker again."""
    USAGE_INVALID = 'USAGE_INVALID'
    """Exit code 64: the command line was called wrong (EX_USAGE of sysexits.h)."""
    WORKER_DEFECT = 'WORKER_DEFECT'
    """Exit code 70: a defect ended the worker (EX_SOFTWARE of sysexits.h). A restart can repair it."""


WORKER_EXIT_CODE_NUMBERS: Final[dict[WorkerExitCode, int]] = {
    WorkerExitCode.STOPPED: 0,
    WorkerExitCode.CONFIG_INVALID: 1,
    WorkerExitCode.WORKER_CONFIG_MISSING: 2,
    WorkerExitCode.DEPLOYMENT_PROBLEM: 3,
    WorkerExitCode.TRANSIENT_ERROR: 4,
    WorkerExitCode.SELF_STOPPED_BY_LIVENESS: 5,
    WorkerExitCode.MODULE_IMPORT_FAILED: 6,
    WorkerExitCode.DEPLOYMENT_PROBLEM_MAY_CLEAR: 9,
    WorkerExitCode.USAGE_INVALID: 64,
    # The core's table names it (`WorkerExitCode::WorkerDefect`, `EX_SOFTWARE` of sysexits.h).
    WorkerExitCode.WORKER_DEFECT: _core.worker_exit_code_named('WORKER_DEFECT'),
}


# --- Events (for `app.history`, `app.feed`, and `ops.on_notice`)


@final
@dataclass(frozen=True, slots=True)
class TaskRunSentEvent:
    run_id: TaskRunId
    task_name: str
    origin: Origin


@final
@dataclass(frozen=True, slots=True)
class DeclaredErrorCode:
    """The code of a declared error, as an event carries it (feed and history events never carry the error's `data`; read the run's `outcome` for the full `EncodedError`).
    """

    code: str


@final
@dataclass(frozen=True, slots=True)
class StoppedAtStopRequest:
    """A task run that an operator cancel stopped while it was running (its attempt ended at the stop request)."""


@final
@dataclass(frozen=True, slots=True)
class TaskRunEndedEvent:
    """A task run ended (`cause` is `None` when `end == RunEndKind.COMPLETED`)."""

    run_id: TaskRunId
    end: RunEndKind
    cause: BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None


@final
@dataclass(frozen=True, slots=True)
class AttemptSupersededEvent:
    """Attempt `attempt` (1-based) failed and was superseded by a retry."""

    run_id: TaskRunId
    attempt: int
    code: BuiltInCode | DeclaredErrorCode


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunStartedEvent:
    run_id: WorkflowRunId
    workflow_name: str
    workflow_version: int
    origin: Origin


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunEndedEvent:
    """A workflow run ended (`cause` is `None` when `end == RunEndKind.COMPLETED`). `BuiltInCode` appears when Perennial fails
    a workflow run with a built-in code, for example `RESULT_TOO_LARGE`; it is the code that `BuiltInFailure.code` reports for that run.
    """

    run_id: WorkflowRunId
    end: RunEndKind
    cause: BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None


@final
@dataclass(frozen=True, slots=True)
class SignalAcceptedEvent:
    run_id: WorkflowRunId
    signal: str
    delivery: SignalDelivery


@final
@dataclass(frozen=True, slots=True)
class SignalConsumedEvent:
    run_id: WorkflowRunId
    signal: str
    step: int


@final
@dataclass(frozen=True, slots=True)
class SignalNotConsumedAtEndEvent:
    run_id: WorkflowRunId
    signal: str


@final
@dataclass(frozen=True, slots=True)
class WakeUpEndedEvent:
    """One workflow wake-up finished on `worker`."""

    run_id: WorkflowRunId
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
    """A delayed or caller-transaction workflow run arrived at a full `REFUSE` run limit and ended."""
    ENDED = 'ENDED'
    QUARANTINE_LIFTED_BY_OPERATOR_CANCEL = 'QUARANTINE_LIFTED_BY_OPERATOR_CANCEL'
    """An operator's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end.
    """
    QUARANTINE_LIFTED_BY_RUN_CANCEL = 'QUARANTINE_LIFTED_BY_RUN_CANCEL'
    """A run's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end.
    """


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunStateChangedEvent:
    run_id: WorkflowRunId
    state: WorkflowRunStateCode
    cause: StateChangeCause


@final
@dataclass(frozen=True, slots=True)
class WorkflowRunQuarantinedEvent:
    """A workflow run was quarantined. The event has no `detail` (it can hold user exception text); read the run's `Quarantine` for it.
    """

    run_id: WorkflowRunId
    quarantine_id: QuarantineId
    reason: QuarantineReason
    since: datetime


@final
@dataclass(frozen=True, slots=True)
class CommandAppliedEvent:
    """A command that changed no state was applied to workflow run `run_id` (a `cancel` that only widened the policy of an ending run, or a `move_to_version`). A command that changes state is a `WorkflowRunStateChangedEvent` or a `TaskRunEndedEvent`. `issued_by` is `None` when issued by an operator. `reason` is `None` when the command gave none.
    """

    run_id: WorkflowRunId
    command: WorkflowCommand
    reason: str | None
    issued_by: WorkflowRunId | TaskRunId | None


@final
@dataclass(frozen=True, slots=True)
class EndRequestReasonErased:
    """The reason of an end request was erased: the value codec of the app no longer has the key of the run."""


@final
@dataclass(frozen=True, slots=True)
class EndRequestedEvent:
    """An end request was recorded. `reason` is the text of the request; only `app.history` can give it as `EndRequestReasonErased`."""

    run_id: WorkflowRunId
    window_ends_at: datetime
    reason: str | EndRequestReasonErased


@final
@dataclass(frozen=True, slots=True)
class EndHookNotStartedEvent:
    """An end hook started no run (`code`: depth limit > 32, a full `REFUSE` run limit, or a target task that a later deploy made a database step task). `step` is 1-based for a step hook (`None` for a run hook); `hook` is 1-based.
    """

    run_id: WorkflowRunId
    step: int | None
    hook: int
    code: Literal['DEPTH_LIMIT_REACHED', 'RUN_LIMIT_FULL', 'TARGET_IS_NOT_A_QUEUED_TASK']


@final
@dataclass(frozen=True, slots=True)
class StepRecordedEvent:
    """A step was recorded in `state` (a step has several records: for example `STARTED` then `SUCCEEDED`)."""

    run_id: WorkflowRunId
    step: int
    kind: StepKind
    state: StepStateCode


@final
@dataclass(frozen=True, slots=True)
class ChildStepKeptRunningEvent:
    """A parent workflow run ended and left child `child` from 1-based `step` (`ChildAtParentEnd.KEEP_RUNNING`)."""

    run_id: WorkflowRunId
    step: int
    child: WorkflowRunId


@final
@dataclass(frozen=True, slots=True)
class DuplicateInboxItemDroppedEvent:
    """A duplicate workflow inbox item of kind `item_kind` was dropped when applied to the run `run_id`."""

    run_id: WorkflowRunId
    item_kind: Literal['STEP_ENDED', 'SIGNAL_ARRIVED', 'CHILD_ENDED', 'COMMAND', 'OTHER_RUN_CHANGED', 'REPLY_ARRIVED']


@final
@dataclass(frozen=True, slots=True)
class SuspectGroup:
    """One task or workflow version group of runs that were executing in a crashed shared child process."""

    name: str
    workflow_version: int | None
    count: int
    already_suspects: int
    runs: tuple[TaskRunId | WorkflowRunId, ...]


@final
@dataclass(frozen=True, slots=True)
class DroppedByRetention:
    """Retention dropped this fact after it was recorded."""


@final
@dataclass(frozen=True, slots=True)
class ChildProcessIncidentEvent:
    """A shared child process died without a known culprit. Each suspect attempt ended
    `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`; it runs again, alone in an isolated child process, only if its retry
    policy lists that code. `suspects` is `DroppedByRetention` after the incident record window.
    """

    incident_id: ChildProcessIncidentId
    worker: WorkerId
    execution: ExecutionKind
    exit_kind: ChildProcessExitKind
    exit_value: int | None
    suspect_count: int
    suspects: tuple[SuspectGroup, ...] | DroppedByRetention


@final
@dataclass(frozen=True, slots=True)
class ScheduleFireRefusedEvent:
    schedule: str
    fire: FireRefused


class TaskPlacementCode(Enum):
    RUNS_ALONE = 'RUNS_ALONE'
    SHARES_PROCESS = 'SHARES_PROCESS'


@final
@dataclass(frozen=True, slots=True)
class TaskPlacementChangedEvent:
    """The attempts of a task began to run alone, or share a process again. A test alone gives no event: the
    `ChildProcessIncidentEvent` before it names the suspects."""
    task: str
    placement: TaskPlacementCode
    cause: RunsAloneCause | RanWithoutCrash


@final
@dataclass(frozen=True, slots=True)
class HeldCallRunsOfBatch:
    """The held call is a batch: its runs are in the outcome that held it."""


@final
@dataclass(frozen=True, slots=True)
class HeldCallNotReadable:
    """The stored call does not read, so this fact of it is not known."""


@final
@dataclass(frozen=True, slots=True)
class HeldCallTask:
    """The registered task of a held send or rerun."""

    name: str


@final
@dataclass(frozen=True, slots=True)
class HeldCallWorkflow:
    """The registered workflow version of a held start or rerun."""

    name: str
    version: int


@final
@dataclass(frozen=True, slots=True)
class HeldCallWorkflowOfAnyVersion:
    """The workflow of a held signal: its run ref does not name the version."""

    name: str


@final
@dataclass(frozen=True, slots=True)
class HeldCallDefinitionNotRegistered:
    """No registered definition has this name (and version)."""

    name: str


@final
@dataclass(frozen=True, slots=True)
class HeldCallDefinitionNotNamed:
    """The call holds a run ref made from an id, which names no definition."""


type HeldCallRun = TaskRunId | WorkflowRunId | HeldCallRunsOfBatch | HeldCallNotReadable
type HeldCallDefinition = (
    HeldCallTask
    | HeldCallWorkflow
    | HeldCallWorkflowOfAnyVersion
    | HeldCallDefinitionNotRegistered
    | HeldCallDefinitionNotNamed
    | HeldCallNotReadable
)
type HeldCallRefusalCode = Literal[
    'KEY_CONFLICT',
    'RUN_LIMIT_FULL',
    'ID_RANGE_CLOSED',
    'VALUE_ERASED',
    'RERUN_REFUSED_SOURCE_COMPLETED',
    'RERUN_REFUSED_SOURCE_NOT_ENDED',
    'RERUN_SOURCE_IS_CHILD',
    'RUN_NOT_FOUND',
    'RUN_DROPPED_BY_RETENTION',
    'RUN_DROPPED_OUTSIDE_RETENTION',
    'RUN_NOT_FOUND_MAY_STILL_COMMIT',
    'RUN_OF_ANOTHER_DEFINITION',
    'RUN_ALREADY_ENDED',
    'SIGNAL_REFUSED_WORKFLOW_RUN_ENDING',
    'SIGNAL_BUFFER_FULL',
    'SIGNAL_DEDUP_KEY_CONFLICT',
    'KEY_RUN_ENDING',
    'KEY_RUN_ENDED_INSIDE_WINDOW',
    'KEY_RUN_ENDED_KEY_KEPT_FOREVER',
    'RUN_ID_TAKEN',
    'CALL_NOT_READABLE',
]


@final
@dataclass(frozen=True, slots=True)
class HeldCallRefusedEvent:
    """A call held by `tx.after_commit` was refused at its apply. The transaction of the caller committed, and nothing of
    the call was written. `run` is the run that the call would have made, or the run that a signal was sent to. `item` is
    the refused item of a batch, from 0 (`None`: the whole call). `code` is the code of the reason that
    `app.held_answer` gives, and for `ApplyRefused` the code of its cause. `RUN_ID_TAKEN` and `CALL_NOT_READABLE` are
    defects of the stored call."""

    call_id: uuid.UUID
    verb: CallName
    run: HeldCallRun
    definition: HeldCallDefinition
    item: int | None
    code: HeldCallRefusalCode | DeployCode | InvalidCallCode
    refused_at: datetime


@final
@dataclass(frozen=True, slots=True)
class VersionMovedEvent:
    run_id: WorkflowRunId
    version: int


@final
@dataclass(frozen=True, slots=True)
class VersionMoveRefusedEvent:
    run_id: WorkflowRunId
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
    | ChildStepKeptRunningEvent
    | DuplicateInboxItemDroppedEvent
    | VersionMovedEvent
    | VersionMoveRefusedEvent
)
type FeedEvent = (
    TaskRunEvent | WorkflowRunEvent | ChildProcessIncidentEvent | ScheduleFireRefusedEvent | HeldCallRefusedEvent
    | TaskPlacementChangedEvent
)


@final
class EventAtPosition[E]:
    """An event with its own `position`: pass it as `acknowledge_to` to resume at the next event."""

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




