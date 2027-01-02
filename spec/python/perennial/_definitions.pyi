# Perennial API v10, Python projection: definitions (tasks, workflows, declared errors, signals, limits, schedules).
# A definition asks only for decisions: the name, the types, the `timeout` (a workflow: `version` and `deadline`) and
# the execution word. Queue, retry (none: at most one attempt), retention and cancel grace have defaults;
# `perennial check` prints every default that a definition uses. Every length of time is a `timedelta` of whole
# microseconds.

from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from enum import Enum
from typing import ClassVar, Final, Literal, Never, Self, dataclass_transform, final, overload
from zoneinfo import ZoneInfo

from ._app import AsyncCallerTransaction
from ._codes import FireTimesInvalid, ParseLostInvalid
from ._blocking import Attempt, CallerTransaction, WorkflowContext
from ._context import (
    AsyncAttempt, AsyncWorkflowContext, EndRequested, GraphBuilder, GraphEnd, SignalArrival, SignalReceived,
)
from ._outcomes import DatabaseStepResult, Err, MaybeKeyedSent, MaybeKeyedStarted, MaybeStarted, MaybeSent, Ok, TaskResult, WorkflowResult
from ._reasons import BuiltInCode, InvalidCall, LostReplyCallAgain, LostReplyOnlyAsRepeat
from ._runs import DurableRunRef, GraphRunRef, TaskRunId, TaskRunRef, WorkflowRunId

# --- Values that definitions use

class Execution(Enum):
    """Where runs execute: one required word. The body says async or blocking."""
    SHARED = "SHARED"
    """A seat in a shared child process: an async seat for an `async def` body, a thread seat for a `def` body."""
    ISOLATED = "ISOLATED"
    """In a child process that runs one attempt at a time (an `async def` or a `def` body). The process stays for the
    next attempt, and so does its global state."""

class ExecutionKind(Enum):
    """The kind of seat that runs a body, as a worker reports it."""
    ISOLATED = "ISOLATED"
    SHARED_ASYNC = "SHARED_ASYNC"
    SHARED_THREAD = "SHARED_THREAD"

SUPPORTED_EXECUTION_KINDS: Final[frozenset[ExecutionKind]]
"""The kinds of seat that this client runs (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`)."""

class OnStopRequest(Enum):
    """What an isolated task does at a stop request: killed after `cancel_grace`, or left to the body."""
    KILL_AFTER_GRACE = "KILL_AFTER_GRACE"
    LEAVE_TO_BODY = "LEAVE_TO_BODY"

@final
class Cap:
    """A cap on work claimed or running at once: `Cap.UNLIMITED` or `Cap.at_most(limit)` (1 to 2,147,483,647)."""
    UNLIMITED: Final[Cap] = ...
    @staticmethod
    def at_most(limit: int) -> Cap:
        """At most `limit` (1 to 2,147,483,647) attempts claimed or running at once."""

@final
class OutputLimit:
    """How much live output one attempt of a task stores: `OutputLimit.at_most_bytes(limit)` or `OutputLimit.UNLIMITED`.
    The limit counts the bytes of each chunk and 112 bytes for its row and index entry. The chunk that would pass it is
    not stored: the output is cut there, and the body goes on."""
    UNLIMITED: Final[OutputLimit] = ...
    """No limit. The output of an attempt then ends only before chunk number 2,147,483,647."""
    @staticmethod
    def at_most_bytes(limit: int) -> OutputLimit:
        """At most `limit` (1 to 9,223,372,036,854,775,807) stored bytes for each attempt."""

@final
class StoredValueLimit:
    """The size limit of one stored value: an input, a result, a signal payload or a published value.
    `StoredValueLimit.at_most_bytes(limit)` or `StoredValueLimit.LARGEST_STORABLE`. A call above the limit is refused with
    `VALUE_OVER_REGISTERED_LIMIT`, and a larger result ends the run with `RESULT_TOO_LARGE`."""
    LARGEST_STORABLE: Final[StoredValueLimit] = ...
    """The largest value that Perennial can store: 255 MiB in this release. The app sets no limit of its own, and the limit
    follows the release when a later one can store more. A large value costs memory: several copies of it exist at once in
    the worker, in the child process and in PostgreSQL."""
    @staticmethod
    def at_most_bytes(limit: int) -> StoredValueLimit:
        """At most `limit` bytes, 1,024 to 267,386,880 (1 KiB to 255 MiB). The bytes are those of the encoded value."""

@final
class Queue:
    """A queue where runs wait to be claimed. `priority` 1 is the highest (1 to 100)."""
    DEFAULT: Final[Queue] = ...
    """The queue of a definition that names none: `default`, priority 50, `Cap.UNLIMITED`."""
    # The default queue is `Queue.DEFAULT` (name `default`, priority 50); the queue is not a required argument of a
    # definition.
    def __init__(self, name: str, *, priority: int, cap: Cap = ...) -> None:
        """`cap`: the most task attempts and workflow wake-ups of this queue that are claimed or running at once
        (`Cap.UNLIMITED` by default).
        """
    @property
    def name(self) -> str: ...

@final
class Retention:
    """How long the record of an ended run is kept: whole days, or forever. A call can name only a
    retention that a registered definition uses (`RETENTION_CLASS_NOT_REGISTERED`): Perennial keeps storage for
    those only."""
    @staticmethod
    def days(count: int) -> Retention:
        """1 to 18,250 days."""
    @staticmethod
    def forever() -> Retention: ...

@final
class Retry:
    """Which failures start a new attempt. `on` names declared errors of the task and built-in codes
    (`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` only when listed; `UNHANDLED_MAYBE_OUTCOME` never:
    `create` refuses a policy that names it, `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`). The default of a task is
    `Retry.none()`: at most one attempt."""
    @staticmethod
    def exponential(
        *, max_attempts: int, base: timedelta, max_delay: timedelta, jitter_pct: int,
        on: tuple[type[Error] | BuiltInCode, ...],
    ) -> Retry:
        """`max_attempts` 2 to 32,767 counts every attempt; the delay before attempt n is
        `min(base * 2^(n-2), max_delay)`, moved by up to `jitter_pct` percent (0 to 100). A delay is at least
        1 s and never above `max_delay`."""
    @staticmethod
    def fixed(
        *, max_attempts: int, delay: timedelta, on: tuple[type[Error] | BuiltInCode, ...], jitter_pct: int = 0
    ) -> Retry:
        """`max_attempts` 2 to 32,767 counts every attempt. The delay before each new attempt is `delay`, moved by up to
        `jitter_pct` percent (0 to 100). A delay is at least 1 s.
        """
    @staticmethod
    def none() -> Retry:
        """No retry: at most one attempt."""

@final
class FirstAttempt:
    """Only the first attempt of a task run must begin by `time` (a `timedelta` from the due time, or a time)."""
    def __init__(self, time: timedelta | datetime) -> None: ...

@final
class EveryAttempt:
    """Every attempt of a task run, retries too, must begin by `time` (a `timedelta` from the due time, or a time)."""
    def __init__(self, time: timedelta | datetime) -> None: ...

type StartBy = FirstAttempt | EveryAttempt
"""The latest time at which an attempt of a task run may begin. A workflow run has a `deadline`: its latest end."""

@final
class Once:
    """The key of one keyed call (1 to 255 bytes). A key belongs to one definition name: the same text on two tasks or
    workflows is two keys. While the run is open and for `keep` after its end (`keep` >= 0;
    0 frees the key at the end), the same request gives the existing run (`AlreadySent`, `AlreadyStarted`) and
    another request gives `KeyConflict`.

    The window starts at each end of the run, also when the run failed. Inside it the same request starts no new run."""
    def __init__(self, key: str, *, keep: timedelta) -> None: ...
    @staticmethod
    def forever(key: str) -> Once:
        """Keeps the key after the run ends, also when the run failed, with no end."""

class AnyPublishedValue:
    """Base of every published value declaration (for `published=` lists)."""
    @property
    def name(self) -> str: ...

@final
class PublishedValue[V](AnyPublishedValue):
    """A named value that a task attempt or a durable function publishes; readers see the latest value."""
    def __init__(self, name: str, value_type: type[V]) -> None: ...
    def _value(self, value: V) -> V: ...

class WhenFull(Enum):
    """What a new run does when its limit key has no free place."""
    WAIT = "WAIT"
    """The run waits in arrival order, bounded by its deadline."""
    REFUSE = "REFUSE"
    """The send or start gives `NotSent(RunLimitFull)` / `NotStarted(RunLimitFull)`; nothing is written."""

@final
class KeyedRunLimit:
    """A run limit applied per key (from the input by `per_key`, or per creating run)."""

@final
class PlaceReuseDelay:
    """When a place of a run limit may be taken again, beyond the end of its holder. `from_take(delay)`: the least time from
    one take of the place to the next, a rate; a run longer than the delay is followed at once. `from_end(delay)`: the
    least time from the end of a run to the next take, a gap, also after a crash or a timeout. `delay` is above 0."""
    @staticmethod
    def from_take(delay: timedelta) -> PlaceReuseDelay: ...
    @staticmethod
    def from_end(delay: timedelta) -> PlaceReuseDelay: ...

@final
class RunDeadline:
    """The latest end of the runs of a workflow version: `RunDeadline.after(length)` or `RunDeadline.NO_DEADLINE`. A
    definition gives it. A start takes only a length, or nothing for the deadline of the version."""
    NO_DEADLINE: Final[RunDeadline] = ...
    """The runs have no deadline. A workflow with a `WhenFull.WAIT` run limit cannot have it."""
    @staticmethod
    def after(length: timedelta) -> RunDeadline:
        """A run ends `DeadlinePassed` at this length after its due time."""

@final
class RunLimit:
    """A bound on the open runs that name this limit (`initial_max_open` 1 to 10,000 seeds the live value). A place is
    taken until its run ends, and until its `place_reuse_delay` passed. A delayed or caller-transaction run at a full `REFUSE` limit
    ends `Cancelled(REFUSED_BY_RUN_LIMIT)` when it arrives."""
    def __init__(
        self, name: str, *, initial_max_open: int, when_full: WhenFull, place_reuse_delay: PlaceReuseDelay | None = None
    ) -> None: ...
    def per_key(self, *, field: str) -> KeyedRunLimit:
        """Per key: the value of the top-level input field `field` (1 to 255 bytes), a text or an integer in the signed 64-bit
        range. `perennial check` refuses a field that the input does not have (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`), an
        optional field, and a field of another type (`RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`)."""
    def per_creating_run(self) -> KeyedRunLimit:
        """Per creating run (a step, child, hook or recorded call); runs made by no run share one bucket."""

# --- Declared errors

@dataclass_transform(frozen_default=True)
class Error:
    """The base of the declared errors of the author, and only of them (never of a Perennial outcome or reason).
    `class CardDeclined(perennial.Error, code="CARD_DECLINED"): decline_code: str` declares an error: its code
    (`A-Z` first, then `A-Z`, `0-9`, `_`; 1 to 64 bytes; not a built-in code, `WORKFLOW_STOPPED`, an `OutcomeKind`, a
    reason name or a `ReasonCode`: `ERROR_CODE_RESERVED`,
    refused at the definition) and its data, as a frozen dataclass. Never `@final`: Perennial
    gives an instance of a prepared subclass, to see whether the code looked at it (`DECLARED_ERROR_IS_FINAL`).

    `code` tells the code of an error (`error.code`), so a program needs no match over its error classes to name it. No
    field of the data has the name `code` or `passed_up` (`ERROR_DATA_MEMBER_RESERVED`)."""
    code: ClassVar[str]
    # The code is the class keyword `code=` (explicit, so renaming the class never changes a stored code).
    def __init_subclass__(cls, *, code: str) -> None: ...
    def passed_up(self) -> Err[Self]:
        """`Err(self)`, for a durable body that ends its run with this declared error of a step or a child. A type checker
        refuses the return when the errors of the body do not include this class. See `NotCompleted.passed_up`."""

# --- Signals and the end request

class MatchKey(Enum):
    """Whether the sends and the waits of a signal give a match key. A send or a wait of the other form is
    `InvalidCall`, so a forgotten key does not leave the signal in the buffer for a wait that has another key."""
    NOT_TAKEN = "NOT_TAKEN"
    """No send and no wait gives a match key (`SIGNAL_MATCH_KEY_NOT_TAKEN`)."""
    REQUIRED = "REQUIRED"
    """Each send and each wait gives a match key (`SIGNAL_MATCH_KEY_MISSING`); a wait takes only the signals of its
    key."""

class AnySignal:
    """Base of every signal class (for `signals=` lists)."""

class Signal[R = Never](AnySignal):
    """Base of a signal payload dataclass. `R` is the reply type; `Signal` alone takes no reply."""
    @classmethod
    def arrival(cls, *, match_key: str | None = None) -> SignalArrival[SignalReceived[Self]]:
        """The wait member for the next signal of this class. `match_key`: given exactly when the class declares
        `MatchKey.REQUIRED`; the wait then takes only a signal with this key."""
    def _reply(self, reply: R) -> R: ...

def signal[S: AnySignal](
    name: str, *, buffer_limit: int, match_key: MatchKey = MatchKey.NOT_TAKEN
) -> Callable[[type[S]], type[S]]:
    """Declares a signal name, its buffer limit (1 to 10,000; one limit per workflow and signal name,
    `SIGNAL_BUFFER_LIMIT_CONFLICT`) and whether each send and each wait of the signal gives a match key."""

@final
class EndRequest:
    """The built-in end request of a durable-function run (`app.request_end`). Not a signal, so a graph cannot wait
    for it."""
    @staticmethod
    def arrival() -> SignalArrival[EndRequested]: ...

@final
class Patch:
    """A named code change in a durable function: `ctx.patch_applies(p)` is true in a run that reaches the call after the
    deploy that adds the change."""
    def __init__(self, name: str) -> None: ...

# --- Definitions

class AnyTask:
    """Base of every task definition (for `Definitions.tasks`)."""
    @property
    def name(self) -> str: ...

@final
class Task[In, T, E](AnyTask):
    """A task with input `In`, output `T` and declared errors `E`."""
    def ref(self, id: TaskRunId) -> TaskRunRef[In, T, E]: ...
    def parse_lost_send(
        self, text: str
    ) -> Ok[MaybeSent[TaskRunRef[In, T, E], LostReplyOnlyAsRepeat]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeSent.to_text()` of a send of this task with no key, typed for `app.repeat`."""
    def parse_lost_keyed_send(
        self, text: str
    ) -> Ok[MaybeKeyedSent[TaskRunRef[In, T, E], LostReplyCallAgain]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeKeyedSent.to_text()` of a keyed send of this task, typed for `app.repeat`."""
    def _types(self, input: In) -> tuple[In, T, E]: ...

@final
class DatabaseStepTask[In, T, E](AnyTask):
    """A task whose body runs inside the step transaction of a durable function (`ctx.run_database_step`); its body
    takes that transaction: `tx.connection` for SQL, and the calls of `tx.now` and `tx.after_commit`."""
    def _types(self, input: In) -> tuple[In, T, E]: ...

class AnyWorkflow:
    """Base of every workflow definition (for `Definitions.workflows`)."""
    @property
    def name(self) -> str: ...
    @property
    def version(self) -> int: ...

@final
class DurableFunction[In, T, E](AnyWorkflow):
    """A durable function. Its runs have the ref type `DurableRunRef`."""
    def ref(self, id: WorkflowRunId) -> DurableRunRef[In, T, E]: ...
    def parse_lost_start(
        self, text: str
    ) -> Ok[MaybeStarted[DurableRunRef[In, T, E], LostReplyOnlyAsRepeat]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeStarted.to_text()` of a start of this workflow with no key."""
    def parse_lost_keyed_start(
        self, text: str
    ) -> Ok[MaybeKeyedStarted[DurableRunRef[In, T, E], LostReplyCallAgain]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeKeyedStarted.to_text()` of a keyed start of this workflow, typed for `app.repeat`."""
    def _types(self, input: In) -> tuple[In, T, E]: ...

@final
class Graph[In, T](AnyWorkflow):
    """A graph built from the input of its run. Its runs have the ref type `GraphRunRef`."""
    def ref(self, id: WorkflowRunId) -> GraphRunRef[In, T]: ...
    def parse_lost_start(
        self, text: str
    ) -> Ok[MaybeStarted[GraphRunRef[In, T], LostReplyOnlyAsRepeat]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeStarted.to_text()` of a start of this workflow with no key."""
    def parse_lost_keyed_start(
        self, text: str
    ) -> Ok[MaybeKeyedStarted[GraphRunRef[In, T], LostReplyCallAgain]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeKeyedStarted.to_text()` of a keyed start of this workflow, typed for `app.repeat`."""
    def _types(self, input: In) -> tuple[In, T]: ...

@final
class EndHook:
    """A task or workflow that starts when a workflow run or a step ends, with `RunEndHookInput` or
    `StepEndHookInput` (`perennial check`: `END_HOOK_INPUT_TYPE_MISMATCH`)."""
    @staticmethod
    def task[In, T, E](target: Task[In, T, E], *, start_within: timedelta | None = None) -> EndHook:
        """`start_within`: none, or a length above 0 from the end of the run or the step, in which every
        attempt, retries too, must begin."""
    @overload
    @staticmethod
    def workflow[In, T, E](target: DurableFunction[In, T, E]) -> EndHook: ...
    @overload
    @staticmethod
    def workflow[In, T](target: Graph[In, T]) -> EndHook:
        """A workflow target is bounded by its own deadline; it takes no hook deadline."""

@final
class TaskDecorator:
    """What `@perennial.task(...)` returns. It takes an `async def` body (an async seat, or isolated) or a `def` body
    (a thread seat, or isolated)."""
    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[AsyncAttempt, In], Awaitable[TaskResult[T, E]]]
    ) -> Task[In, T, E]: ...
    @overload
    def __call__[In, T, E: Error](self, body: Callable[[Attempt, In], TaskResult[T, E]]) -> Task[In, T, E]: ...

@overload
def task(
    name: str, *, execution: Literal[Execution.SHARED], timeout: timedelta, queue: Queue = ..., retry: Retry = ...,
    retention: Retention = ..., cancel_grace: timedelta = ..., output_limit: OutputLimit = ...,
    published: tuple[AnyPublishedValue, ...] = (), run_limit: RunLimit | KeyedRunLimit | None = None,
) -> TaskDecorator:
    """Declares a shared task (3 required arguments; `timeout`: 1 s to 49.7 days). `cancel_grace` (5 s by default,
    > 0, no maximum) is the time after a stop request before the child drains; a thread seat cannot be cancelled, so
    a `def` body takes none (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). `output_limit` (1 GiB by default) is how much live
    output one attempt stores."""
@overload
def task(
    name: str, *, execution: Literal[Execution.ISOLATED], timeout: timedelta, queue: Queue = ..., retry: Retry = ...,
    retention: Retention = ..., cancel_grace: timedelta = ..., on_stop_request: OnStopRequest = ...,
    output_limit: OutputLimit = ..., published: tuple[AnyPublishedValue, ...] = (), run_limit: RunLimit | KeyedRunLimit | None = None,
) -> TaskDecorator:
    """Declares an isolated task. `on_stop_request` (`KILL_AFTER_GRACE` by default) is only for an isolated task.
    `output_limit` (1 GiB by default) is how much live output one attempt stores."""

@final
class DatabaseStepTaskDecorator:
    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[AsyncCallerTransaction, In], Awaitable[DatabaseStepResult[T, E]]]
    ) -> DatabaseStepTask[In, T, E]: ...
    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[CallerTransaction, In], DatabaseStepResult[T, E]]
    ) -> DatabaseStepTask[In, T, E]: ...

def database_step_task(name: str, *, timeout: timedelta, retry: Retry = ...) -> DatabaseStepTaskDecorator:
    """Declares a database step task (2 required arguments). It runs in the seat of the wake-up, inside one
    transaction on the Perennial database with the step record; a retry rolls back to a savepoint."""

@final
class DurableFunctionDecorator:
    """What `@perennial.durable_function(...)` returns. It takes an `async def` or a `def` body."""
    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[AsyncWorkflowContext, In], Awaitable[WorkflowResult[T, E]]]
    ) -> DurableFunction[In, T, E]: ...
    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[WorkflowContext, In], WorkflowResult[T, E]]
    ) -> DurableFunction[In, T, E]: ...

def durable_function(
    name: str, *, version: int, execution: Execution, deadline: RunDeadline, queue: Queue = ...,
    retention: Retention = ..., signals: tuple[type[AnySignal], ...] = (), published: tuple[AnyPublishedValue, ...] = (),
    end_hooks: tuple[EndHook, ...] = (), run_limit: RunLimit | KeyedRunLimit | None = None, patches: tuple[Patch, ...] = (),
    max_steps_per_segment: int = 1_000, other_targets: tuple[AnyTask | AnyWorkflow, ...] = (),
) -> DurableFunctionDecorator:
    """Declares a durable function (4 required arguments; `version` 1 to 32,767; a `WhenFull.WAIT` run limit
    needs a finite deadline, `LIMITED_WORKFLOW_WITHOUT_DEADLINE`). It has no cancel grace:
    cleanup time belongs on the tasks that do the work. `end_hooks` 0 to 8; `max_steps_per_segment` 1 to 10,000.

    `other_targets` lists the definitions that the check cannot see at a call:
    - the definition of each run that the body reads (`ctx.state`, `ctx.published`) or waits on (`ChangeOf`);
    - each task or workflow that the body calls through code that the check cannot follow, or in a body whose source it
      cannot read.
    A call that picks its target at run time does not belong here: it names its candidates in `among`."""

@final
class GraphDecorator[In]:
    """What `@perennial.graph(...)` returns. It takes the builder function."""
    def __call__[T](self, builder: Callable[[GraphBuilder, In], GraphEnd[T]]) -> Graph[In, T]: ...

def graph[In](
    name: str, *, version: int, execution: Execution, deadline: RunDeadline, check_inputs: tuple[In, *tuple[In, ...]],
    queue: Queue = ..., retention: Retention = ..., signals: tuple[type[Signal[Never]], ...] = (),
    published: tuple[AnyPublishedValue, ...] = (), end_hooks: tuple[EndHook, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None, other_targets: tuple[AnyTask | AnyWorkflow, ...] = (),
) -> GraphDecorator[In]:
    """Declares a graph (5 required arguments). `perennial check` validates the graphs of the `check_inputs` (1 to 100).
    Graph signals take no reply.

    `other_targets` lists each task or workflow of a node that the check cannot see: the builder adds the node through
    code that the check cannot follow, or its source cannot be read. A node that picks its target at run time names its
    candidates in `among`."""

# --- Schedules and the registry

class Weekday(Enum):
    """A day of the week of a schedule."""
    MONDAY = "MONDAY"
    TUESDAY = "TUESDAY"
    WEDNESDAY = "WEDNESDAY"
    THURSDAY = "THURSDAY"
    FRIDAY = "FRIDAY"
    SATURDAY = "SATURDAY"
    SUNDAY = "SUNDAY"

@final
class SchedulePattern:
    """When a schedule fires, in its IANA time zone."""
    @staticmethod
    def interval(every: timedelta) -> SchedulePattern:
        """Every `every` (>= 1 s, no maximum), from the first registration or the last change of the pattern."""
    @staticmethod
    def hourly(*, minute: int, second: int = 0) -> SchedulePattern:
        """Hourly at `minute` (0 to 59) and `second` (0 to 59)."""
    @staticmethod
    def daily(*, hour: int, minute: int) -> SchedulePattern:
        """Daily at `hour` (0 to 23) and `minute` (0 to 59)."""
    @staticmethod
    def weekly(*, days: frozenset[Weekday], hour: int, minute: int) -> SchedulePattern:
        """Weekly on `days` (at least one) at `hour` (0 to 23) and `minute` (0 to 59)."""
    @staticmethod
    def monthly(*, day: int, hour: int, minute: int) -> SchedulePattern:
        """Monthly on `day` (1 to 31; a shorter month has no run on it) at `hour` (0 to 23) and `minute` (0 to 59)."""
    @staticmethod
    def cron(expression: str) -> SchedulePattern:
        """Five-field cron (at most 255 bytes)."""
    def fire_times(
        self, timezone: ZoneInfo, start: datetime, end: datetime, limit: int
    ) -> Ok[list[datetime]] | Err[InvalidCall[FireTimesInvalid]]:
        """Fire times in `[start, end)`, at most `limit` (1 to 10,000). Pure."""

@final
class Schedule:
    """A schedule owned by code, registered from the `ScheduleSet` of `Definitions.schedules`. `catch_up` 1 to 2,147,483,647; `retention`
    none: the target's; `priority` and `start_within` are for a task target only."""
    @overload
    def __init__[In, T, E](
        self, name: str, target: Task[In, T, E], input: In, *, pattern: SchedulePattern, timezone: ZoneInfo,
        catch_up: int, retention: Retention | None = None, priority: int | None = None,
        start_within: timedelta | None = None,
    ) -> None: ...
    @overload
    def __init__[In, T, E](
        self, name: str, target: DurableFunction[In, T, E], input: In, *, pattern: SchedulePattern,
        timezone: ZoneInfo, catch_up: int, retention: Retention | None = None,
    ) -> None: ...
    @overload
    def __init__[In, T](
        self, name: str, target: Graph[In, T], input: In, *, pattern: SchedulePattern, timezone: ZoneInfo,
        catch_up: int, retention: Retention | None = None,
    ) -> None: ...

@final
class ScheduleSet:
    """The code schedules that one service owns, under a name of its own (`name`: 1 to 255 bytes; at most 10,000
    schedules). A worker that starts writes the schedules of its set, and deletes the schedules of the same set that the
    set lists no more. It never touches a schedule of another set. `ScheduleSet(name, ())` removes every schedule of the
    set. A schedule name belongs to one set: a worker whose set lists a name of another set does not start
    (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`)."""
    def __init__(self, name: str, schedules: tuple[Schedule, ...]) -> None: ...

class SuspectedTasks(Enum):
    """What becomes of a task that stood in an incident of a shared child process: the process died, and no task of it was
    the known cause."""

    TEST_ALONE = 'TEST_ALONE'
    """The next attempts of each suspected task run alone. A task that crashes there runs alone until 100 of its attempts in
    sequence end without a crash, or until `app.tasks.share_again`."""
    KEEP_SHARED = 'KEEP_SHARED'
    """Only the retry of a suspected run runs alone. A new run of the same task shares a process."""


@final
class Cluster:
    """Settings of the whole database, given once in `Definitions` (all optional with defaults).
    Defaults: `stored_value_limit` `StoredValueLimit.at_most_bytes(8_388_608)` (8 MiB); `repeat_records` 1 day; `worker_snapshots` 7 days;
    `incident_records` 30 days; `batches_at_once` 4 (sizes live lock-table check); `lock_entries_for_other_apps` 1,000;
    `suspected_tasks` `SuspectedTasks.TEST_ALONE`; `cluster_cap` `Cap.UNLIMITED`. Bounds: `repeat_records`, `worker_snapshots`
    and `incident_records` are whole days, 1 to 1,825 (`perennial check` refuses a part of a day); `batches_at_once` 0 to 10,000."""
    def __init__(
        self, *, stored_value_limit: StoredValueLimit = ..., repeat_records: timedelta = ...,
        worker_snapshots: timedelta = ..., incident_records: timedelta = ..., batches_at_once: int = 4,
        lock_entries_for_other_apps: int = 1_000, suspected_tasks: SuspectedTasks = SuspectedTasks.TEST_ALONE,
        cluster_cap: Cap = ...,
    ) -> None: ...

@final
class Definitions:
    """The registry of every task, workflow and code schedule (`tasks` and `workflows` up to 10,000 each). Pure:
    `perennial check` reads it with no database. Queues, run limits, signals and published values come from the definitions
    that name them. `schedules`: the code schedules of this app (`None`: it owns none, and a worker deletes none).
    `default_retention` (7 days by default) is the retention of a definition that names none. `cluster`: the settings of
    the whole database.

    An object in the wrong list, or one that is no definition, raises `PerennialDefect`: no check and no worker would see it.

    The workers of one database share one registry in the database. Each worker writes its definitions there at its
    start, and the newest registration wins: the queue, the options and the retention of a task, and the cluster
    settings, are those of the newest worker."""
    # The retention default of the app lives on Definitions: 7 days.
    def __init__(
        self, *, tasks: tuple[AnyTask, ...] = (), workflows: tuple[AnyWorkflow, ...] = (),
        schedules: ScheduleSet | None = None, default_retention: Retention = ..., cluster: Cluster = ...,
    ) -> None: ...
