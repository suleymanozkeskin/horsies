# Perennial API v10, Python projection: run ids, run refs, states, records and events.
# Refs are data: they hold no connection. A durable-function run and a graph run have their own ref types, so a call
# that only a durable-function run takes (request_end, move_to_version) refuses a graph run by type.

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, StrEnum
from typing import Final, Literal, final
from uuid import UUID

from ._codes import (
    ChildEndCancel, ChildEndDeadline, ChildEndFailure, NodeEndCancel, NodeEndDeadline, NodeEndFailure, ParseInvalid,
    SignalWaitEndCancel, SignalWaitEndFailure,
)
from ._definitions import ExecutionKind, WhenFull
from ._outcomes import Completed, Err, NotCompleted, Ok, SubjectNotEnded
from ._reasons import (
    BuiltInCode, CallName, CancelCause, Cancelled, ChildStepKeptRunning, DeadlineCause, DeadlinePassed, DeployCode, EndJoinNotMet,
    FailedOutcomeReturned, InvalidCall, InvalidCallCode, NodeSkipped, QuarantineReason, BuiltInFailure, ValueErased,
    WorkflowFailureCause,
)
@final
class TaskRunId:
    """Opaque id of a task run. `to_text()` serializes it; `parse` reads it back."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[TaskRunId] | Err[InvalidCall[ParseInvalid]]:
        """Parses a task run id; refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, or `TEXT_FROM_NEWER_FORMAT`."""

@final
class WorkflowRunId:
    """Opaque id of a workflow run (graph or durable function)."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[WorkflowRunId] | Err[InvalidCall[ParseInvalid]]:
        """Parses a workflow run id; refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND`, or `TEXT_FROM_NEWER_FORMAT`."""

@final
class NotKnown:
    """Returned by a run ref getter when the ref was made from an id alone and does not carry that fact."""
    ...

NOT_KNOWN: Final[NotKnown]

@final
class TaskRunRef[In, T, E]:
    """Typed reference to a task run (`In`, `T`, `E`). Made by `task.ref(id)` or returned by a send."""
    @property
    def id(self) -> TaskRunId: ...
    @property
    def task_name(self) -> str | NotKnown: ...
    @staticmethod
    def of_id(id: TaskRunId) -> TaskRunRef[EncodedValue, EncodedValue, EncodedError]:
        """Reference from an id alone: skips definition check and leaves stored values encoded."""
    def _types(self) -> tuple[In, T, E]: ...


@final
class DurableRunRef[In, T, E]:
    """Typed reference to a durable-function run (`In`, `T`, `E`). Only this ref takes `request_end` and
    `move_to_version`. Made by `durable_function.ref(id)` or returned by a start."""
    @property
    def id(self) -> WorkflowRunId: ...
    @property
    def workflow_name(self) -> str | NotKnown: ...
    @property
    def workflow_version(self) -> int | NotKnown: ...
    @staticmethod
    def of_id(id: WorkflowRunId) -> DurableRunRef[EncodedValue, EncodedValue, EncodedError]:
        """A ref from an id alone, for a durable-function run: it names no workflow, and the stored values are left
        encoded. A read, a wait or a rerun by it of a graph run answers `RunOfAnotherDefinition`."""
    def _types(self) -> tuple[In, T, E]: ...

@final
class GraphRunRef[In, T]:
    """Typed reference to a graph run (`In`, `T`). A graph declares no errors."""
    @property
    def id(self) -> WorkflowRunId: ...
    @property
    def workflow_name(self) -> str | NotKnown: ...
    @property
    def workflow_version(self) -> int | NotKnown: ...
    @staticmethod
    def of_id(id: WorkflowRunId) -> GraphRunRef[EncodedValue, EncodedValue]:
        """A ref from an id alone, for a graph run: it names no workflow, and the stored values are left encoded. A
        read, a wait or a rerun by it of a durable-function run answers `RunOfAnotherDefinition`."""
    def _types(self) -> tuple[In, T]: ...

type AnyTaskRunRef = TaskRunRef[object, object, object]
"""Any task run ref (every ref type is covariant in its parameters)."""
type AnyDurableRunRef = DurableRunRef[object, object, object]
type AnyGraphRunRef = GraphRunRef[object, object]
type AnyWorkflowRunRef = AnyDurableRunRef | AnyGraphRunRef
"""Any workflow run ref: a durable-function run or a graph run."""
type AnyRunRef = AnyTaskRunRef | AnyWorkflowRunRef
type EncodedTaskRunRef = TaskRunRef[EncodedValue, EncodedValue, EncodedError]
"""A task run ref with its values left encoded (`TaskRunRef.of_id`, `parse_lost_call`)."""
type EncodedWorkflowRunRef = DurableRunRef[EncodedValue, EncodedValue, EncodedError] | GraphRunRef[EncodedValue, EncodedValue]
"""A workflow run ref of the form that the run has, with its values left encoded (`app.workflow_run`, run lists)."""

# --- Run ends

class RunEndKind(Enum):
    """How a task run or workflow run ended."""
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    DEADLINE_PASSED = "DEADLINE_PASSED"

class StepEndKind(Enum):
    """How a workflow step ended, as its step end hook sees it: the run end kinds, or `CHILD_KEPT_RUNNING` (the parent run
    ended and left the child run of the step, which keeps running)."""
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    DEADLINE_PASSED = "DEADLINE_PASSED"
    CHILD_KEPT_RUNNING = "CHILD_KEPT_RUNNING"

PROCESS_LOSS_CODES: Final[tuple[BuiltInCode, ...]]
"""The codes of an attempt that was lost with its process and that did not cause the loss; pass with
`on=(..., *PROCESS_LOSS_CODES)` in a retry policy."""

TIMEOUT_CODES: Final[tuple[BuiltInCode, ...]]
"""The codes of an attempt that ran longer than its `timeout`: `TASK_TIMEOUT`, or `TASK_STUCK` when its body did not stop.
A retry policy that names only `TASK_TIMEOUT` does not retry a stuck attempt; pass `on=(..., *TIMEOUT_CODES)`."""

# --- States

class RunForm(Enum):
    """The kind of a run: a task run, a durable-function run or a graph run."""
    TASK = "TASK"
    DURABLE_FUNCTION = "DURABLE_FUNCTION"
    GRAPH = "GRAPH"

class TaskRunStateCode(Enum):
    """The lifecycle state of a task run."""
    WAITING = "WAITING"
    WAITS_FOR_WORKFLOW_RUN = "WAITS_FOR_WORKFLOW_RUN"
    """Awaiting a dependency or workflow wake-up transition before becoming claimable."""
    CLAIMED = "CLAIMED"
    RUNNING = "RUNNING"
    CANCELLING = "CANCELLING"
    ENDED = "ENDED"

class WorkflowRunStateCode(Enum):
    """The lifecycle state of a workflow run."""
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    QUARANTINED = "QUARANTINED"
    QUARANTINED_WHILE_PAUSED = "QUARANTINED_WHILE_PAUSED"
    ENDING = "ENDING"
    """Running steps or children are finishing or cancelling before the final end record commits."""
    QUARANTINED_WHILE_ENDING = "QUARANTINED_WHILE_ENDING"
    ENDED = "ENDED"

class WorkflowCommand(Enum):
    """A command on a workflow run, from an operator or from a run."""
    PAUSE = "PAUSE"
    RESUME = "RESUME"
    UNBLOCK = "UNBLOCK"
    FAIL = "FAIL"
    CANCEL = "CANCEL"
    REQUEST_END = "REQUEST_END"
    MOVE_TO_VERSION = "MOVE_TO_VERSION"

class CreatedByNoRun(Enum):
    """The `key` of `limits.list_runs` for a per-creating-run limit: the runs created outside any run (top-level, scheduled, and rerun runs)."""
    NO_RUN = "NO_RUN"

class LimitPlace(Enum):
    """A run's place under its run limit."""
    NO_RUN_LIMIT = "NO_RUN_LIMIT"
    HOLDS_PLACE = "HOLDS_PLACE"
    WAITS_FOR_PLACE = "WAITS_FOR_PLACE"
    ARRIVES_WHEN_DUE = "ARRIVES_WHEN_DUE"
    """Delayed or caller-transaction run that will request a limit place when its due time arrives."""
    PLACE_RELEASED = "PLACE_RELEASED"
    """A limited run that ended and gave its place back. A run with no run limit stays `NO_RUN_LIMIT`."""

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
    """A run created this run: a workflow run (as a step, child, or recorded send/start; `step` is 1-based when from a step), or a task run whose attempt sent or started it through `attempt.app` (`run_id` is a `TaskRunId`, `step` is `None`)."""
    run_id: WorkflowRunId | TaskRunId
    step: int | None

@final
@dataclass(frozen=True)
class RerunOf:
    """This run was created by `rerun` / `rerun_keyed` from `source`."""
    source: TaskRunId | WorkflowRunId

@final
@dataclass(frozen=True)
class EndHookOf:
    """An end hook started this run when the run `run_id` (or its 1-based `step`) ended."""
    run_id: WorkflowRunId
    step: int | None

type Origin = SentByCaller | ScheduledFire | SentByRun | RerunOf | EndHookOf

# Run-state reads are closed unions by state: the end exists only in `RunEnded`, a quarantine only in a quarantined
# state, a pause reason only in a paused state, and a queue only for a task run that has one.
# No pair of a state and a field of another state can be written.

class PauseReason(Enum):
    """Who paused a workflow run."""
    OPERATOR = "OPERATOR"
    RUN = "RUN"
    PARENT = "PARENT"

@final
@dataclass(frozen=True)
class TaskRunOpen:
    """A task run that has not ended."""
    code: Literal[
        TaskRunStateCode.WAITING, TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN, TaskRunStateCode.CLAIMED,
        TaskRunStateCode.RUNNING, TaskRunStateCode.CANCELLING,
    ]
    def __str__(self) -> str:
        """The text form: `OPEN` and the code (`OPEN RUNNING`)."""

@final
@dataclass(frozen=True)
class RunEnded:
    """A run that ended, and how."""
    end: RunEndKind
    def __str__(self) -> str:
        """The text form: `ENDED` and the end (`ENDED COMPLETED`)."""

type TaskRunState = TaskRunOpen | RunEnded
"""The state of a task run: open (with its state code), or ended (with its end)."""

@final
@dataclass(frozen=True)
class WorkflowRunOpen:
    """A workflow run that runs (`ACTIVE`) or is ending (`ENDING`: running steps or children finish or cancel before
    the end record commits)."""
    code: Literal[WorkflowRunStateCode.ACTIVE, WorkflowRunStateCode.ENDING]
    def __str__(self) -> str:
        """The text form: `OPEN` and the code (`OPEN ACTIVE`)."""

@final
@dataclass(frozen=True)
class WorkflowRunPaused:
    """A paused workflow run: nothing new starts; running work finishes."""
    pause_reason: PauseReason
    def __str__(self) -> str:
        """The text form: `PAUSED` and the reason (`PAUSED OPERATOR`)."""

@final
@dataclass(frozen=True)
class WorkflowRunQuarantined:
    """A quarantined workflow run that was running (`QUARANTINED`) or ending (`QUARANTINED_WHILE_ENDING`); unblock
    returns it there."""
    code: Literal[WorkflowRunStateCode.QUARANTINED, WorkflowRunStateCode.QUARANTINED_WHILE_ENDING]
    quarantine: Quarantine
    def __str__(self) -> str:
        """The text form: the code and the quarantine reason (`QUARANTINED_WHILE_ENDING JOURNAL_MISMATCH`)."""

@final
@dataclass(frozen=True)
class WorkflowRunQuarantinedWhilePaused:
    """A quarantined workflow run that was paused; unblock returns it to paused with `pause_reason`."""
    quarantine: Quarantine
    pause_reason: PauseReason
    def __str__(self) -> str:
        """The text form: `QUARANTINED_WHILE_PAUSED`, the quarantine reason and the pause reason."""


type WorkflowRunState = (
    WorkflowRunOpen | WorkflowRunPaused | WorkflowRunQuarantined | WorkflowRunQuarantinedWhilePaused | RunEnded
)
"""The state of a workflow run, with the data that only that state has."""

@final
@dataclass(frozen=True)
class OnQueue:
    """The task run waits on the queue `name`."""
    name: str

@final
@dataclass(frozen=True)
class InlineStepRun:
    """The task run is an inline step of a workflow run: it runs in that run's wake-up and has no queue."""

@final
@dataclass(frozen=True)
class DatabaseStepRun:
    """The task run is a database step of a workflow run: it runs in that run's wake-up and has no queue."""

type TaskRunQueue = OnQueue | InlineStepRun | DatabaseStepRun
"""Where a task run waits for a worker."""

@final
@dataclass(frozen=True)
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
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[QuarantineId] | Err[InvalidCall[ParseInvalid]]: ...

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

# --- Call answers

class CancelScope(Enum):
    """What cancelling a task run does when its body is running."""
    STOP_IF_RUNNING = "STOP_IF_RUNNING"
    ONLY_IF_NOT_RUNNING = "ONLY_IF_NOT_RUNNING"

class RunningSteps(Enum):
    """What ending a workflow run does to currently running steps; waiting and claimed steps are always cancelled."""
    STOP_RUNNING_STEPS = "STOP_RUNNING_STEPS"
    LET_RUNNING_STEPS_FINISH = "LET_RUNNING_STEPS_FINISH"

class SignalDelivery(Enum):
    DELIVERED = "DELIVERED"
    """A waiting step of the run took the signal."""
    BUFFERED = "BUFFERED"
    """The signal is stored in the run's buffer until a wait takes it."""
    DUPLICATE = "DUPLICATE"
    """An earlier signal with the same dedup key and payload already exists; this call wrote nothing."""

class SignalSent:
    """A signal committed. `buffered` is the buffered count for this signal name when `delivery == BUFFERED`, else `None`."""
    @property
    def run_id(self) -> WorkflowRunId: ...
    @property
    def delivery(self) -> SignalDelivery: ...
    @property
    def buffered(self) -> int | None: ...

@final
class SignalAwaitingReply[R](SignalSent):
    """A signal expecting a reply of type `R` committed; wait with `app.wait_reply` or `ChangeOf.reply`."""
    def _reply_type(self, reply: R) -> R: ...

class ReplyNotComingCause(Enum):
    SIGNAL_NOT_CONSUMED = "SIGNAL_NOT_CONSUMED"
    """The run ended before a wait took the signal."""
    CONSUMED_WITH_NO_REPLY = "CONSUMED_WITH_NO_REPLY"
    """A wait took the signal and the run ended without replying."""

# --- Ids, tokens, and pages

@final
class WorkerId:
    """Opaque id of a worker process."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[WorkerId] | Err[InvalidCall[ParseInvalid]]: ...

@final
class ChildProcessIncidentId:
    """Opaque id of one incident of a shared child process that died without a known culprit."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[ChildProcessIncidentId] | Err[InvalidCall[ParseInvalid]]: ...

@final
@dataclass(frozen=True)
class RanOnTestRuntime:
    """The attempt ran on the test runtime: no worker process claimed it, so it has no `WorkerId`."""

@final
class FeedPosition:
    """Position of one event in the event feed: a (group, index) pair that the user never builds or reads, only saves and passes back. It marks the place to resume from, one position per event. `to_text()` serializes it."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[FeedPosition] | Err[InvalidCall[ParseInvalid]]: ...

@final
class ChangeToken:
    """Opaque version token of a change wait (`Seen.token`); pass it as `after` to the next wait."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[ChangeToken] | Err[InvalidCall[ParseInvalid]]: ...

@final
class PageCursor:
    """Opaque pagination cursor; using a cursor from another list refuses `CURSOR_OF_ANOTHER_LIST`."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[PageCursor] | Err[InvalidCall[ParseInvalid]]: ...

@final
class TraceLink:
    """The link of a trace id in a task detail of the web UI: an `http` or `https` URL with one `{trace_id}`, such as
    `https://traces.example.com/trace/{trace_id}`. Another text refuses `TEXT_FORM_MALFORMED`."""
    def to_text(self) -> str: ...
    @staticmethod
    def parse(text: str) -> Ok[TraceLink] | Err[InvalidCall[ParseInvalid]]: ...

@final
class Page[T]:
    """One page of a list (up to `page_size` items, 1 to 1,000). `next_page` is `None` on the last page."""
    @property
    def items(self) -> tuple[T, ...]: ...
    @property
    def next_page(self) -> PageCursor | None: ...

@final
@dataclass(frozen=True)
class EncodedValue:
    """A stored value left encoded (from `of_id`, `parse_lost_call`, or `HeldCall.parse`)."""
    text: str
    size_bytes: int

@final
@dataclass(frozen=True)
class ErrorDataErased:
    """The declared error's data existed and was erased: its codec key was destroyed."""

@final
@dataclass(frozen=True)
class EncodedError:
    """A declared error left encoded: its `code` and encoded `data` (`None` when the error carries no data; `ErrorDataErased` when its codec key was destroyed)."""
    code: str
    data: EncodedValue | ErrorDataErased | None

# --- Attempt, step, list, and operational records

class ChildProcessExitKind(Enum):
    """How a worker child process exited."""
    OS_SIGNAL = "OS_SIGNAL"
    CORE_STOPPED = "CORE_STOPPED"
    EXIT_CODE = "EXIT_CODE"
    PROTOCOL_VIOLATION = "PROTOCOL_VIOLATION"
    NOT_SEEN = "NOT_SEEN"

class EndedBy(Enum):
    WORKER = "WORKER"
    RECOVERY = "RECOVERY"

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
class AttemptEndedByEngine:
    """Perennial ended the attempt with a built-in code, or with the deadline cause of a task run whose deadline passed
    (`DeadlineCause`), recorded by its worker or by recovery."""
    code: BuiltInCode | DeadlineCause
    ended_by: EndedBy
    ended_at: datetime

@final
@dataclass(frozen=True)
class AttemptCancelled:
    """The running attempt was stopped by cancellation."""
    cause: CancelCause
    ended_at: datetime

# An attempt, a step and a keyed run are closed unions by state: an open one has no end, a drain release records that
# the attempt began and was released, an ended one has its end.
# An open run has no `end` field.

@final
@dataclass(frozen=True)
class AttemptOpen:
    """An attempt that has not ended (`number` is 1-based, 1 to 32,767; `began_at` is `None` until the body starts)."""
    number: int
    worker: WorkerId
    claimed_at: datetime
    began_at: datetime | None
    claims: int
    def __str__(self) -> str:
        """The text form: `OPEN`."""

@final
@dataclass(frozen=True)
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

@final
@dataclass(frozen=True)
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

type AttemptFacts = AttemptOpen | AttemptReleasedAtDrain | AttemptEnded
"""Facts of one task attempt: open, released at a drain, or ended."""

class StepKind(Enum):
    TASK = "TASK"
    INLINE_TASK = "INLINE_TASK"
    DATABASE_STEP = "DATABASE_STEP"
    CHILD = "CHILD"
    SLEEP = "SLEEP"
    SIGNAL_WAIT = "SIGNAL_WAIT"
    JOIN = "JOIN"
    PUBLISHED_VALUE = "PUBLISHED_VALUE"
    RECORDED_VALUE = "RECORDED_VALUE"
    WAIT_FOR_FIRST = "WAIT_FOR_FIRST"
    WAIT_FOR_ALL = "WAIT_FOR_ALL"
    STOP_STEPS = "STOP_STEPS"
    SEND = "SEND"
    START = "START"
    SIGNAL = "SIGNAL"
    SIGNAL_OR_START = "SIGNAL_OR_START"
    RECORDED_READ = "RECORDED_READ"
    REPLY = "REPLY"
    RECORDED_COMMAND = "RECORDED_COMMAND"

class StepStateCode(Enum):
    """Lifecycle state of a workflow step."""
    PENDING = "PENDING"
    READY = "READY"
    STARTED = "STARTED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"
    CANCELLED = "CANCELLED"
    KEPT_RUNNING = "KEPT_RUNNING"

@final
@dataclass(frozen=True)
class StepOpen:
    """A step that has not ended (`number` is 1-based; `node` is set for graph steps; `run` says if the step made its run)."""
    number: int
    node: str | None
    kind: StepKind
    state: Literal[StepStateCode.PENDING, StepStateCode.READY, StepStateCode.STARTED]
    run: OpenStepRun
    recorded_at: datetime
    def __str__(self) -> str:
        """The text form: `OPEN` and the state (`OPEN STARTED`)."""

@final
@dataclass(frozen=True)
class StepHasRun:
    """The step made a run: `run_id` is the id of its task run or child workflow run."""
    run_id: TaskRunId | WorkflowRunId

@final
@dataclass(frozen=True)
class StepHasNoRun:
    """The step has no run: its kind never makes one (a sleep step), or the step ended before a run was made (its run limit was full, its deadline had passed, or its call was refused)."""

@final
@dataclass(frozen=True)
class StepRunNotMadeYet:
    """The step has not made its run yet."""

type StepRun = StepHasRun | StepHasNoRun
"""The run of an ended step: the run that it made, or the statement that the step has no run."""

type OpenStepRun = StepHasRun | StepHasNoRun | StepRunNotMadeYet
"""The run of an open step: the run that it made, the statement that the step has no run, or the statement that the run is not made yet."""

@final
@dataclass(frozen=True)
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

@final
@dataclass(frozen=True)
class StepSkipped:
    """A step that never ran: it has no run and no end."""
    number: int
    node: str | None
    kind: StepKind
    state: Literal[StepStateCode.SKIPPED]
    recorded_at: datetime
    def __str__(self) -> str:
        """The text form: `SKIPPED`."""

@final
@dataclass(frozen=True)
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
    @property
    def facts(self) -> StepFacts: ...
    @property
    def outcome(self) -> Completed[T] | E | End | SubjectNotEnded: ...

@final
@dataclass(frozen=True)
class EndHooksStarted:
    """Runs started by the subject's end hooks."""
    runs: tuple[TaskRunId | WorkflowRunId, ...]

@final
class RunPage:
    """One page of a run list (up to `page_size` items, 1 to 1,000). `position` is the page's snapshot feed position.
    `next_page` is `None` on the last page."""
    @property
    def items(self) -> tuple[RunSummary, ...]: ...
    @property
    def next_page(self) -> PageCursor | None: ...
    @property
    def position(self) -> FeedPosition: ...

@final
@dataclass(frozen=True)
class TaskRunSummary:
    """One task run of a run list (`sent_at`: when it was sent). `TaskRunRef.of_id(run)` makes its ref."""
    run_id: TaskRunId
    form: Literal[RunForm.TASK]
    name: str
    state: TaskRunState
    sent_at: datetime

@final
@dataclass(frozen=True)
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
@dataclass(frozen=True)
class KeyedRunOpen[R]:
    """The run that an idempotency key names, not ended."""
    run: R
    def __str__(self) -> str:
        """The text form: `OPEN`."""

@final
@dataclass(frozen=True)
class KeyedRunEnded[R]:
    """The run that an idempotency key names, ended with `end`."""
    run: R
    end: RunEndKind
    def __str__(self) -> str:
        """The text form: `ENDED` and the end (`ENDED COMPLETED`)."""

type KeyedRun[R] = KeyedRunOpen[R] | KeyedRunEnded[R]
"""The run that an idempotency key names now: open, or ended."""

@final
@dataclass(frozen=True)
class OutputChunk:
    """One chunk of live task output (`number` is 1-based within its attempt; at most 65,536 bytes)."""
    number: int
    data: bytes

@final
@dataclass(frozen=True)
class OutputPosition:
    """A read cursor in live output: chunk `number` (0 = before the first chunk) of attempt `attempt` (1-based). Chunk numbers restart at 1 in every attempt."""
    attempt: int
    number: int

class StopCause(Enum):
    """Why a stop request was sent to a running task attempt or inline step (8 causes). `CLAIM_LOST`: the attempt no longer holds its claim."""
    TASK_RUN_CANCEL = "TASK_RUN_CANCEL"
    TASK_RUN_CANCEL_BY_RUN = "TASK_RUN_CANCEL_BY_RUN"
    WORKFLOW_RUN_ENDING = "WORKFLOW_RUN_ENDING"
    STOPPED_BY_WORKFLOW_CODE = "STOPPED_BY_WORKFLOW_CODE"
    TIMEOUT_PASSED = "TIMEOUT_PASSED"
    WAKE_UP_TIME_LIMIT = "WAKE_UP_TIME_LIMIT"
    WORKER_DRAINING = "WORKER_DRAINING"
    CLAIM_LOST = "CLAIM_LOST"

class ScheduleStateCode(Enum):
    FIRING = "FIRING"
    PAUSED = "PAUSED"

class ScheduleOwner(Enum):
    CODE = "CODE"
    DATA = "DATA"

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
    """One entry of the fire history: a fire time that made a run. `skipped_before` counts missed fire times beyond
    catch-up."""
    fire_time: datetime
    run_id: TaskRunId | WorkflowRunId
    skipped_before: int

class FireRefusalCode(StrEnum):
    """Why a fire time made no run: one of eight causes."""
    ID_RANGE_CLOSED = "ID_RANGE_CLOSED"
    RUN_LIMIT_FULL = "RUN_LIMIT_FULL"
    QUEUE_NOT_SERVED_FOR_TASK_MODE = "QUEUE_NOT_SERVED_FOR_TASK_MODE"
    VALUE_OVER_REGISTERED_LIMIT = "VALUE_OVER_REGISTERED_LIMIT"
    FIRE_TIME_TAKEN_BY_ANOTHER_RUN = "FIRE_TIME_TAKEN_BY_ANOTHER_RUN"
    LIMIT_KEY_INVALID = "LIMIT_KEY_INVALID"
    STORED_INPUT_UNREADABLE = "STORED_INPUT_UNREADABLE"
    TARGET_IS_NOT_A_QUEUED_TASK = "TARGET_IS_NOT_A_QUEUED_TASK"

@final
@dataclass(frozen=True)
class FireRefused:
    """A scheduled fire time produced no run, with its refusal `code`. The same type is the feed event payload and the schedule fire history entry."""
    fire_time: datetime
    code: FireRefusalCode
    skipped_before: int

type Fire = FiredRun | FireRefused

class QueueStateCode(Enum):
    CLAIMING = "CLAIMING"
    PAUSED = "PAUSED"

@final
@dataclass(frozen=True)
class QueueState:
    state: QueueStateCode
    waiting: int
    claimed: int

@final
@dataclass(frozen=True)
class CrashedAlone:
    """This run was alone in a new child process, and the process died."""
    run_id: TaskRunId

@final
@dataclass(frozen=True)
class BlockedEventLoop:
    """This run held the event loop of its child process."""
    run_id: TaskRunId

@final
@dataclass(frozen=True)
class Stuck:
    """The body of this run did not stop."""
    run_id: TaskRunId

@final
@dataclass(frozen=True)
class PassedMemoryLimitAlone:
    """This run was alone in a new child process, and the process passed its memory limit."""
    run_id: TaskRunId

@final
@dataclass(frozen=True)
class SetByOperator:
    """An operator decided it, with this reason."""
    reason: str

@final
@dataclass(frozen=True)
class RanWithoutCrash:
    """100 attempts of the task in sequence ran alone and ended without a crash."""

type RunsAloneCause = CrashedAlone | BlockedEventLoop | Stuck | PassedMemoryLimitAlone | SetByOperator

@final
@dataclass(frozen=True)
class SharesProcess:
    """The attempts of the task run on the seats of its declared execution."""

@final
@dataclass(frozen=True)
class OnTest:
    """The task stood in an incident of a shared child process. `runs_left` of its attempts still have to end alone without a
    crash; its other attempts share a process."""
    runs_left: int
    since: datetime

@final
@dataclass(frozen=True)
class RunsAlone:
    """Each attempt of the task runs alone. A task that the engine found shares a process again when `runs_without_crash`
    reaches 100; for `SetByOperator` it is 0 and is not counted, and only `share_again` ends it."""
    cause: RunsAloneCause
    since: datetime
    runs_without_crash: int

@final
@dataclass(frozen=True)
class RunLimitState:
    """Live bound of a run limit (`max_open` may differ from `initial_max_open` after `set_max_open`). `initial_max_open` is the seed that the database stored when the limit was first registered; every reader sees the same value."""
    max_open: int
    initial_max_open: int
    when_full: WhenFull

class FeedStart(Enum):
    NOW = "NOW"
    OLDEST = "OLDEST"

class WorkerStateCode(Enum):
    LIVE = "LIVE"
    DRAIN_REQUESTED = "DRAIN_REQUESTED"
    STOPPED = "STOPPED"
    DECLARED_DEAD = "DECLARED_DEAD"

@final
@dataclass(frozen=True)
class NoDrainClock:
    """The child process has no drain clock: it serves, it closes while its occupants finish, or it was killed."""

@final
@dataclass(frozen=True)
class DrainClockRunning:
    """The drain clock of a draining child process: it runs since `started_at`, when an occupant of the child process was first stuck; the worker kills the child process at `deadline` at the latest."""
    started_at: datetime
    deadline: datetime

type DrainClock = NoDrainClock | DrainClockRunning
"""The drain clock of a child process: none, or running. It runs exactly when the state of the child process is `DRAINING`."""

@final
@dataclass(frozen=True)
class ChildProcessFacts:
    """Snapshot of one child process managed by a worker."""
    pid: int
    execution: ExecutionKind
    state: Literal["SERVING", "CLOSING", "DRAINING", "KILLED_EXIT_NOT_SEEN"]
    occupants: int
    stuck: int
    """The number of occupants that are stuck."""
    drain: DrainClock

@final
@dataclass(frozen=True)
class AppDatabaseWithoutListen:
    """An app database whose relay should listen and has no LISTEN: the relay polls its outbox, and the worker tries the LISTEN again."""
    name: str
    """The name that the app declares for the database."""
    since: datetime
    """Since when: the start of the worker, or the time at which it lost the connection."""

@final
@dataclass(frozen=True)
class WorkerFacts:
    """Typed worker snapshot (`tasks_without_body` and `child_processes` are each capped at 64 entries; `*_count` holds totals)."""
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
    telemetry_state: Literal["OFF", "BINDING", "SERVING", "DOWN"]
    queues: tuple[str, ...]
    tasks_without_body: tuple[str, ...]
    tasks_without_body_count: int
    child_processes: tuple[ChildProcessFacts, ...]
    child_process_count: int
    app_databases_without_listen: tuple[AppDatabaseWithoutListen, ...]
    """The app databases whose relay should listen and has no LISTEN at the time of the snapshot, in name order."""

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
    SCHEMA = "SCHEMA"
    """Schema version and required objects match the client."""
    FUTURE_ID_RANGES = "FUTURE_ID_RANGES"
    """Time-bounded id windows are pre-allocated ahead of current time."""
    FEED_READER_LAG = "FEED_READER_LAG"
    """Registered feed readers are within their configured `max_lag`."""
    FEED_SEQUENCER_LAG = "FEED_SEQUENCER_LAG"
    """Pending unsequenced feed rows and their oldest age."""
    PINNED_RANGES = "PINNED_RANGES"
    """Id windows pinned by open long-running runs and their oldest open run."""
    TASK_BODY_MISSING = "TASK_BODY_MISSING"
    """Live workers are serving every registered task body."""
    ENDING_RUNS = "ENDING_RUNS"
    """Workflow runs in `ENDING` are making progress toward terminal state."""
    UNSERVED_ROUTES = "UNSERVED_ROUTES"
    """A live worker serves each queue and execution mode with due work."""
    APP_DATABASE_RELAYS = "APP_DATABASE_RELAYS"
    """Each relay of an app database that should listen has its LISTEN; without it the relay polls."""

class HealthCheckStatus(Enum):
    PASSING = "PASSING"
    FAILING = "FAILING"

@final
@dataclass(frozen=True)
class HealthCheck:
    name: HealthCheckName
    status: HealthCheckStatus
    detail: str

@final
@dataclass(frozen=True)
class RefusedHeldCallCount:
    """The refused held calls of one refusal code, as `HeldCallRefusedEvent.code` names it."""
    code: HeldCallRefusalCode | DeployCode | InvalidCallCode
    calls: int

@final
@dataclass(frozen=True)
class RefusedHeldCalls:
    """Held calls that were refused at their apply: the transaction of the caller committed, and the run was not made.
    `window` is how far back the counts go: 24 hours, or less when that time has more than 10,000 refusals. `by_code`
    has each code that refused a call, the most frequent first."""
    window: timedelta
    by_code: tuple[RefusedHeldCallCount, ...]

@final
@dataclass(frozen=True)
class HealthReport:
    """Cluster health snapshot (bounded worker list and built-in checks). A worker with no snapshot yet is a `WorkerWithoutSnapshot`.
    `refused_held_calls` is a fact for an operator, and no check fails for it."""
    workers: tuple[WorkerFacts | WorkerWithoutSnapshot, ...]
    checks: tuple[HealthCheck, ...]
    refused_held_calls: RefusedHeldCalls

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
    """Process exit status of `perennial worker` (numeric exit codes 0 through 6, 9, 64 and 70)."""
    STOPPED = "STOPPED"
    """Exit code 0: clean stop after signal or drain request."""
    CONFIG_INVALID = "CONFIG_INVALID"
    """Exit code 1: configuration or definition check failed."""
    WORKER_CONFIG_MISSING = "WORKER_CONFIG_MISSING"
    """Exit code 2: no `Worker` profile configured."""
    DEPLOYMENT_PROBLEM = "DEPLOYMENT_PROBLEM"
    """Exit code 3: the deployment refused the worker (schema, registration, permissions). A new start alone is refused
    again."""
    TRANSIENT_ERROR = "TRANSIENT_ERROR"
    """Exit code 4: a cause that may clear stopped the start or the serve, for example a database that cannot be
    reached, a deadlock or a serialization conflict. The code in the line on stderr tells which."""
    SELF_STOPPED_BY_LIVENESS = "SELF_STOPPED_BY_LIVENESS"
    """Exit code 5: worker stopped itself before its lease expired."""
    MODULE_IMPORT_FAILED = "MODULE_IMPORT_FAILED"
    """Exit code 6: importing the module of the app raised."""
    DEPLOYMENT_PROBLEM_MAY_CLEAR = "DEPLOYMENT_PROBLEM_MAY_CLEAR"
    """Exit code 9: the deployment refused the worker for a cause that can pass with no change of the deployment, for
    example an older worker that still runs or a start hook that failed. Start the worker again."""
    USAGE_INVALID = "USAGE_INVALID"
    """Exit code 64: the command line was called wrong (EX_USAGE of sysexits.h)."""
    WORKER_DEFECT = "WORKER_DEFECT"
    """Exit code 70: a defect ended the worker (EX_SOFTWARE of sysexits.h). A restart can repair it."""

# --- Events (for `app.history`, `app.feed`, and `ops.on_notice`)

@final
@dataclass(frozen=True)
class TaskRunSentEvent:
    run_id: TaskRunId
    task_name: str
    origin: Origin

@final
@dataclass(frozen=True)
class DeclaredErrorCode:
    """The code of a declared error, as an event carries it (feed and history events never carry the error's `data`; read the run's `outcome` for the full `EncodedError`)."""
    code: str

@final
@dataclass(frozen=True)
class StoppedAtStopRequest:
    """A task run that an operator cancel stopped while it was running (its attempt ended at the stop request)."""

@final
@dataclass(frozen=True)
class TaskRunEndedEvent:
    """A task run ended (`cause` is `None` when `end == RunEndKind.COMPLETED`)."""
    run_id: TaskRunId
    end: RunEndKind
    cause: BuiltInCode | CancelCause | DeadlineCause | DeclaredErrorCode | StoppedAtStopRequest | None

@final
@dataclass(frozen=True)
class AttemptSupersededEvent:
    """Attempt `attempt` (1-based) failed and was superseded by a retry."""
    run_id: TaskRunId
    attempt: int
    code: BuiltInCode | DeclaredErrorCode

@final
@dataclass(frozen=True)
class WorkflowRunStartedEvent:
    run_id: WorkflowRunId
    workflow_name: str
    workflow_version: int
    origin: Origin

@final
@dataclass(frozen=True)
class WorkflowRunEndedEvent:
    """A workflow run ended (`cause` is `None` when `end == RunEndKind.COMPLETED`). `BuiltInCode` appears when Perennial fails
    a workflow run with a built-in code, for example `RESULT_TOO_LARGE`; it is the code that `BuiltInFailure.code` reports for that run."""
    run_id: WorkflowRunId
    end: RunEndKind
    cause: BuiltInCode | WorkflowFailureCause | CancelCause | DeadlineCause | DeclaredErrorCode | None

@final
@dataclass(frozen=True)
class SignalAcceptedEvent:
    run_id: WorkflowRunId
    signal: str
    delivery: SignalDelivery

@final
@dataclass(frozen=True)
class SignalConsumedEvent:
    run_id: WorkflowRunId
    signal: str
    step: int

@final
@dataclass(frozen=True)
class SignalNotConsumedAtEndEvent:
    run_id: WorkflowRunId
    signal: str

class WakeUpEndCode(Enum):
    """How a workflow wake-up ended."""
    SUSPENDED = "SUSPENDED"
    """The run waits, and only an event starts its next wake-up. Its deadline can still end it."""
    RE_ARMED = "RE_ARMED"
    """The run waits, and its next wake-up is due at a time: the end of a sleep, of a wait or of a retry delay."""
    YIELDED = "YIELDED"
    """The wake-up reached its slice and gave its seat to other work."""
    WORKFLOW_RUN_ENDED = "WORKFLOW_RUN_ENDED"
    """The run ended in this wake-up."""
    QUARANTINED_WORKFLOW_RUN = "QUARANTINED_WORKFLOW_RUN"
    """The run was quarantined in this wake-up."""
    NEW_SEGMENT = "NEW_SEGMENT"
    """The run rolled over into a new segment."""
    WORKER_SHUTDOWN_DRAIN_BOUND = "WORKER_SHUTDOWN_DRAIN_BOUND"
    """The worker's drain time passed before the wake-up ended."""
    CRASHED_ALONE_IN_FRESH_CHILD_PROCESS = "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS"
    """The wake-up's child process crashed with this wake-up alone in it."""
    TIME_LIMIT_ALONE_IN_OWN_CODE = "TIME_LIMIT_ALONE_IN_OWN_CODE"
    """The wake-up passed the wake-up time limit, alone in its child process."""
    WORKER_LOST = "WORKER_LOST"
    """The worker was declared dead."""
    LOST_WITH_SHARED_CHILD_PROCESS = "LOST_WITH_SHARED_CHILD_PROCESS"
    """The shared child process was lost with other occupants; the wake-up is not the culprit."""
    KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP = "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP"
    """The child process was killed because another occupant blocked the shared event loop."""
    BLOCKED_SHARED_EVENT_LOOP = "BLOCKED_SHARED_EVENT_LOOP"
    """This wake-up blocked the shared event loop."""
    STUCK_CHILD_KILLED = "STUCK_CHILD_KILLED"
    """The wake-up was stuck and its child process was killed."""
    END_NOT_RECORDED = "END_NOT_RECORDED"
    """The wake-up ended without a recorded end; the next claim closed it."""
    LOST_IN_REUSED_CHILD_PROCESS = "LOST_IN_REUSED_CHILD_PROCESS"
    """A reused child process died with this wake-up in it."""
    TIME_LIMIT_ON_SHARED_SEAT = "TIME_LIMIT_ON_SHARED_SEAT"
    """The wake-up passed the wake-up time limit on a shared seat."""
    TIME_LIMIT_IN_DATABASE_CALL = "TIME_LIMIT_IN_DATABASE_CALL"
    """The wake-up passed the wake-up time limit inside a database call."""
    KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT = "KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT"
    """The child process was killed because another occupant was stuck."""
    SEAT_OCCUPANT_LEASE_EXPIRED = "SEAT_OCCUPANT_LEASE_EXPIRED"
    """The seat lease of the wake-up expired."""
    SEAT_DEFECT = "SEAT_DEFECT"
    """The seat failed with a defect."""
    DATABASE_CALL_FAILED = "DATABASE_CALL_FAILED"
    """A database call of the wake-up failed for a cause that can clear. The wake-up is due again after a delay that grows with each failure in a row, and nobody is blamed."""
    DATABASE_STATEMENT_REFUSED = "DATABASE_STATEMENT_REFUSED"
    """The database refused a statement of the wake-up for a cause that stays. The refused transaction writes nothing. The run is due again after a delay that grows with each failure in a row. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason."""
    RECORD_UNREADABLE = "RECORD_UNREADABLE"
    """A stored record of the run, or an answer of the database, broke the contract of its reader. The transaction that met it writes nothing. The run is due again after a delay that grows with each failure in a row. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason."""
    RESULT_REFUSED_BY_VALUE_CODEC = "RESULT_REFUSED_BY_VALUE_CODEC"
    """The value codec of the app failed on the value that ends the run: its output, or the data of its error. The run is due again after 30 seconds. This end counts toward `wake_up_crash_limit`. At the limit the run is quarantined with this reason."""
    NOT_HELD_BY_WORKER = "NOT_HELD_BY_WORKER"
    """The database showed the wake-up begun, and its worker lived and did not hold it: a failover lost the record of its end."""
    MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS = "MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS"
    """The wake-up was alone in a fresh child process, and the child went above its memory limit and ended itself. The wake-up is blamed."""

@final
@dataclass(frozen=True)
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
    PAUSED_BY_OPERATOR = "PAUSED_BY_OPERATOR"
    PAUSED_BY_RUN = "PAUSED_BY_RUN"
    PAUSED_BY_PARENT = "PAUSED_BY_PARENT"
    RESUMED_BY_OPERATOR = "RESUMED_BY_OPERATOR"
    RESUMED_BY_RUN = "RESUMED_BY_RUN"
    RESUMED_BY_PARENT = "RESUMED_BY_PARENT"
    UNBLOCKED_BY_OPERATOR = "UNBLOCKED_BY_OPERATOR"
    UNBLOCKED_BY_RUN = "UNBLOCKED_BY_RUN"
    ENDING_BY_RETURN = "ENDING_BY_RETURN"
    ENDING_BY_CODE_AFTER_END_REQUEST = "ENDING_BY_CODE_AFTER_END_REQUEST"
    ENDING_BY_OPERATOR_FAIL = "ENDING_BY_OPERATOR_FAIL"
    ENDING_BY_OPERATOR_CANCEL = "ENDING_BY_OPERATOR_CANCEL"
    ENDING_BY_RUN_FAIL = "ENDING_BY_RUN_FAIL"
    ENDING_BY_RUN_CANCEL = "ENDING_BY_RUN_CANCEL"
    ENDING_BY_PARENT_CANCEL = "ENDING_BY_PARENT_CANCEL"
    ENDING_BY_END_WINDOW = "ENDING_BY_END_WINDOW"
    ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE = "ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE"
    ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED = "ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED"
    ENDING_BY_DEADLINE = "ENDING_BY_DEADLINE"
    ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE = "ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE"
    ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED = "ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED"
    REFUSED_BY_RUN_LIMIT = "REFUSED_BY_RUN_LIMIT"
    """A delayed or caller-transaction workflow run arrived at a full `REFUSE` run limit and ended."""
    ENDED = "ENDED"
    QUARANTINE_LIFTED_BY_OPERATOR_CANCEL = "QUARANTINE_LIFTED_BY_OPERATOR_CANCEL"
    """An operator's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end."""
    QUARANTINE_LIFTED_BY_RUN_CANCEL = "QUARANTINE_LIFTED_BY_RUN_CANCEL"
    """A run's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end."""

@final
@dataclass(frozen=True)
class WorkflowRunStateChangedEvent:
    run_id: WorkflowRunId
    state: WorkflowRunStateCode
    cause: StateChangeCause

@final
@dataclass(frozen=True)
class WorkflowRunQuarantinedEvent:
    """A workflow run was quarantined. The event has no `detail` (it can hold user exception text); read the run's `Quarantine` for it."""
    run_id: WorkflowRunId
    quarantine_id: QuarantineId
    reason: QuarantineReason
    since: datetime

@final
@dataclass(frozen=True)
class CommandAppliedEvent:
    """A command that changed no state was applied to workflow run `run_id` (a `cancel` that only widened the policy of an ending run, or a `move_to_version`). A command that changes state is a `WorkflowRunStateChangedEvent` or a `TaskRunEndedEvent`. `issued_by` is `None` when issued by an operator. `reason` is `None` when the command gave none."""
    run_id: WorkflowRunId
    command: WorkflowCommand
    reason: str | None
    issued_by: WorkflowRunId | TaskRunId | None

@final
@dataclass(frozen=True)
class EndRequestReasonErased:
    """The reason of an end request was erased: the value codec of the app no longer has the key of the run."""

@final
@dataclass(frozen=True)
class EndRequestedEvent:
    """An end request was recorded. `reason` is the text of the request; only `app.history` can give it as `EndRequestReasonErased`."""
    run_id: WorkflowRunId
    window_ends_at: datetime
    reason: str | EndRequestReasonErased

@final
@dataclass(frozen=True)
class EndHookNotStartedEvent:
    """An end hook started no run (`code`: depth limit > 32, a full `REFUSE` run limit, or a target task that a later deploy made a database step task). `step` is 1-based for a step hook (`None` for a run hook); `hook` is 1-based."""
    run_id: WorkflowRunId
    step: int | None
    hook: int
    code: Literal["DEPTH_LIMIT_REACHED", "RUN_LIMIT_FULL", "TARGET_IS_NOT_A_QUEUED_TASK"]

@final
@dataclass(frozen=True)
class StepRecordedEvent:
    """A step was recorded in `state` (a step has several records: for example `STARTED` then `SUCCEEDED`)."""
    run_id: WorkflowRunId
    step: int
    kind: StepKind
    state: StepStateCode

@final
@dataclass(frozen=True)
class ChildStepKeptRunningEvent:
    """A parent workflow run ended and left child `child` from 1-based `step` (`ChildAtParentEnd.KEEP_RUNNING`)."""
    run_id: WorkflowRunId
    step: int
    child: WorkflowRunId

@final
@dataclass(frozen=True)
class DuplicateInboxItemDroppedEvent:
    """A duplicate workflow inbox item of kind `item_kind` was dropped when applied to the run `run_id`."""
    run_id: WorkflowRunId
    item_kind: Literal["STEP_ENDED", "SIGNAL_ARRIVED", "CHILD_ENDED", "COMMAND", "OTHER_RUN_CHANGED", "REPLY_ARRIVED"]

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
    """A shared child process died without a known culprit. Each suspect attempt ended
    `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`; it runs again, alone in an isolated child process, only if its retry
    policy lists that code. `suspects` is `DroppedByRetention` after the incident record window."""
    incident_id: ChildProcessIncidentId
    worker: WorkerId
    execution: ExecutionKind
    exit_kind: ChildProcessExitKind
    exit_value: int | None
    suspect_count: int
    suspects: tuple[SuspectGroup, ...] | DroppedByRetention

@final
@dataclass(frozen=True)
class ScheduleFireRefusedEvent:
    schedule: str
    fire: FireRefused

class TaskPlacementCode(Enum):
    RUNS_ALONE = "RUNS_ALONE"
    SHARES_PROCESS = "SHARES_PROCESS"

@final
@dataclass(frozen=True)
class TaskPlacementChangedEvent:
    """The attempts of a task began to run alone, or share a process again. A test alone gives no event: the
    `ChildProcessIncidentEvent` before it names the suspects."""
    task: str
    placement: TaskPlacementCode
    cause: RunsAloneCause | RanWithoutCrash

@final
@dataclass(frozen=True)
class HeldCallRunsOfBatch:
    """The held call is a batch: its runs are in the outcome that held it."""

@final
@dataclass(frozen=True)
class HeldCallNotReadable:
    """The stored call does not read, so this fact of it is not known."""

@final
@dataclass(frozen=True)
class HeldCallTask:
    """The registered task of a held send or rerun."""
    name: str

@final
@dataclass(frozen=True)
class HeldCallWorkflow:
    """The registered workflow version of a held start or rerun."""
    name: str
    version: int

@final
@dataclass(frozen=True)
class HeldCallWorkflowOfAnyVersion:
    """The workflow of a held signal: its run ref does not name the version."""
    name: str

@final
@dataclass(frozen=True)
class HeldCallDefinitionNotRegistered:
    """No registered definition has this name (and version)."""
    name: str

@final
@dataclass(frozen=True)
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
    "KEY_CONFLICT",
    "RUN_LIMIT_FULL",
    "ID_RANGE_CLOSED",
    "VALUE_ERASED",
    "RERUN_REFUSED_SOURCE_COMPLETED",
    "RERUN_REFUSED_SOURCE_NOT_ENDED",
    "RERUN_SOURCE_IS_CHILD",
    "RUN_NOT_FOUND",
    "RUN_DROPPED_BY_RETENTION",
    "RUN_DROPPED_OUTSIDE_RETENTION",
    "RUN_NOT_FOUND_MAY_STILL_COMMIT",
    "RUN_OF_ANOTHER_DEFINITION",
    "RUN_ALREADY_ENDED",
    "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
    "SIGNAL_BUFFER_FULL",
    "SIGNAL_DEDUP_KEY_CONFLICT",
    "KEY_RUN_ENDING",
    "KEY_RUN_ENDED_INSIDE_WINDOW",
    "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
    "RUN_ID_TAKEN",
    "CALL_NOT_READABLE",
]

@final
@dataclass(frozen=True)
class HeldCallRefusedEvent:
    """A call held by `tx.after_commit` was refused at its apply. The transaction of the caller committed, and nothing of
    the call was written. `run` is the run that the call would have made, or the run that a signal was sent to. `item` is
    the refused item of a batch, from 0 (`None`: the whole call). `code` is the code of the reason that
    `app.held_answer` gives, and for `ApplyRefused` the code of its cause. `RUN_ID_TAKEN` and `CALL_NOT_READABLE` are
    defects of the stored call."""
    call_id: UUID
    verb: CallName
    run: HeldCallRun
    definition: HeldCallDefinition
    item: int | None
    code: HeldCallRefusalCode | DeployCode | InvalidCallCode
    refused_at: datetime

@final
@dataclass(frozen=True)
class VersionMovedEvent:
    run_id: WorkflowRunId
    version: int

@final
@dataclass(frozen=True)
class VersionMoveRefusedEvent:
    run_id: WorkflowRunId
    version: int
    detail: str

type TaskRunEvent = TaskRunSentEvent | TaskRunEndedEvent | AttemptSupersededEvent
type WorkflowRunEvent = (
    WorkflowRunStartedEvent | WorkflowRunEndedEvent | SignalAcceptedEvent | SignalConsumedEvent
    | SignalNotConsumedAtEndEvent | WakeUpEndedEvent | WorkflowRunStateChangedEvent | WorkflowRunQuarantinedEvent
    | CommandAppliedEvent | EndRequestedEvent | EndHookNotStartedEvent | StepRecordedEvent | ChildStepKeptRunningEvent
    | DuplicateInboxItemDroppedEvent | VersionMovedEvent | VersionMoveRefusedEvent
)
type FeedEvent = (
    TaskRunEvent | WorkflowRunEvent | ChildProcessIncidentEvent | ScheduleFireRefusedEvent | HeldCallRefusedEvent
    | TaskPlacementChangedEvent
)

@final
class EventAtPosition[E]:
    """An event with its own `position`: pass it as `acknowledge_to` to resume at the next event."""
    @property
    def event(self) -> E: ...
    @property
    def position(self) -> FeedPosition: ...
    @property
    def at(self) -> datetime: ...

