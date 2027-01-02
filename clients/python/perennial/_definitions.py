"""Task, workflow, signal, limit, and schedule definitions for the Perennial Python client."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import inspect
import json
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Final,
    Literal,
    Never,
    Self,
    TypedDict,
    assert_never,
    cast,
    final,
    get_args,
    overload,
)
from zoneinfo import ZoneInfo

import perennial._core as _core
from perennial._catalog import defaults as _defaults
from perennial._catalog.defaults import QUEUE_DEFAULT_PRIORITY
from perennial._class_markers import MatchKeyRule, mark_signal
from perennial._catalog.catalog import (
    ExecutionKind as ExecutionKind,
    Weekday as Weekday,
    WhenFull as WhenFull,
)
from perennial._catalog.defaults import WORKFLOW_MAX_STEPS_PER_SEGMENT
from perennial._codes import FireTimesInvalid
from perennial._outcomes import (
    DatabaseStepResult,
    Err,
    MaybeKeyedSent,
    MaybeKeyedStarted,
    MaybeSent,
    MaybeStarted,
    Ok,
    TaskResult,
    WorkflowResult,
)
from perennial._errors import Error as Error
from perennial._reasons import (
    BuiltInCode,
    LostReplyCallAgain,
    LostReplyOnlyAsRepeat,
    CallName,
    PerennialDefect,
    InvalidCall,
    InvalidCallCode,
    ReasonSubject,
)
from perennial._runs import (
    DurableRunRef,
    GraphRunRef,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)
from perennial._sites import SourceSite, caller_site, class_site, function_site
from perennial.core.text_refusal import has_lone_surrogate
from perennial.core.zone_key import zone_key_of
from perennial.core.codec import (
    extract_callable_types,
    extract_error_classes,
)

if TYPE_CHECKING:
    from perennial._app import AsyncCallerTransaction
    from perennial._blocking import Attempt, CallerTransaction, WorkflowContext
    from perennial._codes import ParseLostInvalid
    from perennial._context import (
        AsyncAttempt,
        AsyncWorkflowContext,
        EndRequested,
        GraphBuilder,
        GraphEnd,
        SignalArrival,
        SignalReceived,
    )

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)
_FIRST_TIME_IN_UTC: Final[datetime] = datetime.min.replace(tzinfo=timezone.utc)
_LAST_TIME_IN_UTC: Final[datetime] = datetime.max.replace(tzinfo=timezone.utc)
_WEEKDAY_ORDER: Final[dict[Weekday, int]] = {
    Weekday.MONDAY: 0,
    Weekday.TUESDAY: 1,
    Weekday.WEDNESDAY: 2,
    Weekday.THURSDAY: 3,
    Weekday.FRIDAY: 4,
    Weekday.SATURDAY: 5,
    Weekday.SUNDAY: 6,
}


type _FireTimesArgument = Literal['timezone', 'start', 'end', 'limit', 'pattern']
"""What a refusal of `SchedulePattern.fire_times` is for: one of its arguments, or the pattern itself."""


def _epoch_micros_of(argument: Literal['start', 'end'], time: datetime) -> Ok[int] | Err[InvalidCall[FireTimesInvalid]]:
    """The microseconds from 1970 to `time`, or the refusal of `argument`: a time with no time zone, or a time whose
    UTC time is before the year 1 or after the year 9999, which no `datetime` holds. Pure."""
    if time.utcoffset() is None:
        return _invalid_fire_times(InvalidCallCode.TIME_ZONE_MISSING, argument, f'{argument} datetime must be timezone-aware')
    if not _FIRST_TIME_IN_UTC <= time <= _LAST_TIME_IN_UTC:
        return _invalid_fire_times(
            InvalidCallCode.DURATION_OUT_OF_RANGE, argument, f'{argument} {time} is outside the years 1 to 9999 in UTC'
        )
    return Ok((time - _EPOCH) // timedelta(microseconds=1))


def _fire_times_code_of(code_text: str) -> FireTimesInvalid:
    """The code of a refusal of the core for `SchedulePattern.fire_times`. A text that is no code of this call is a
    defect: no refusal of the call is true for it. Pure."""
    for code in get_args(FireTimesInvalid.__value__):
        if code.value == code_text:
            # SAFETY: `code` is one of the members that the `Literal` type `FireTimesInvalid` names.
            return cast('FireTimesInvalid', code)
    raise PerennialDefect('SchedulePattern.fire_times', f'the core refused the call with {code_text!r}, which is no code of this call')


def _field_of_fire_times_code(code: FireTimesInvalid) -> _FireTimesArgument:
    """What a refusal of the core with `code` is for.

    The core gives four codes for this call. A time of this client fits the range of the core and has whole
    microseconds, the core knows no longest interval, and the text of a pattern has no other kind and no format version:
    each other code is a defect that names it. Pure."""
    match code:
        case InvalidCallCode.TEXT_FORM_MALFORMED:
            return 'pattern'
        case InvalidCallCode.TIME_ZONE_MISSING:
            return 'timezone'
        case InvalidCallCode.COUNT_OUT_OF_RANGE:
            return 'limit'
        case InvalidCallCode.WINDOW_ENDS_BEFORE_START:
            return 'end'
        case (
            InvalidCallCode.DURATION_OUT_OF_RANGE
            | InvalidCallCode.DURATION_OVER_MAXIMUM
            | InvalidCallCode.DURATION_NOT_WHOLE_MICROSECONDS
            | InvalidCallCode.TIME_BEFORE_MINIMUM
            | InvalidCallCode.TIME_NOT_WHOLE_MICROSECONDS
            | InvalidCallCode.TEXT_OF_ANOTHER_KIND
            | InvalidCallCode.TEXT_FROM_NEWER_FORMAT
        ):
            raise PerennialDefect(
                'SchedulePattern.fire_times', f'the core refused the call with {code.value}, which it never gives for this call'
            )
        case _:
            assert_never(code)


def _invalid_fire_times(
    code: FireTimesInvalid, field: _FireTimesArgument, detail: str
) -> Err[InvalidCall[FireTimesInvalid]]:
    return Err(InvalidCall(code=code, field=field, subject=ReasonSubject(call=CallName.PARSE, target=None), detail=detail))


def _format_iso_interval(every: timedelta) -> str:
    """The ISO 8601 text of an interval. A length below zero keeps its sign, so the core refuses it by its name."""
    if every < timedelta(0):
        return f'-{_format_iso_interval(-every)}'
    total = every.days * 86_400 + every.seconds
    if every.microseconds != 0:
        # A part below a second is written as a fraction, so the core refuses it as `DURATION_NOT_WHOLE_SECONDS`.
        return f'PT{total}.{every.microseconds:06d}S'
    days, rem = divmod(total, 86_400)
    hours, rem = divmod(rem, 3_600)
    minutes, seconds = divmod(rem, 60)
    parts: list[str] = ['P']
    if days:
        parts.append(f'{days}D')
    time_parts: list[str] = []
    if hours:
        time_parts.append(f'{hours}H')
    if minutes:
        time_parts.append(f'{minutes}M')
    if seconds or (not days and not hours and not minutes):
        time_parts.append(f'{seconds}S')
    if time_parts:
        parts.append('T')
        parts.extend(time_parts)
    return ''.join(parts)


# --- Values that definitions use


from ._generated_defaults import DEFAULT_RETENTION_DAYS as DEFAULT_RETENTION_DAYS

"""The retention of a definition that names none, when the `Definitions` of the app names no other."""


# A limit in a unit names its unit (`at_most_bytes`); a limit of a count does not (`Cap.at_most`).
@final
class Cap:
    """A cap on work claimed or running at once: `Cap.UNLIMITED` or `Cap.at_most(limit)` (1 to 2,147,483,647)."""

    __slots__ = ('_limit',)
    _limit: int | None
    UNLIMITED: ClassVar[Cap]

    def __init__(self, _limit: int | None) -> None:
        self._limit = _limit

    @staticmethod
    def at_most(limit: int) -> Cap:
        """At most `limit` (1 to 2,147,483,647) attempts claimed or running at once."""
        return Cap(limit)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Cap) and self._limit == other._limit

    def __hash__(self) -> int:
        return hash(('Cap', self._limit))

    def __repr__(self) -> str:
        return 'Cap.UNLIMITED' if self._limit is None else f'Cap.at_most({self._limit!r})'


Cap.UNLIMITED = Cap(None)


@final
class OutputLimit:
    """How much live output one attempt of a task stores: `OutputLimit.at_most_bytes(limit)` or `OutputLimit.UNLIMITED`.
    The limit counts the bytes of each chunk and 112 bytes for its row and index entry. The chunk that would pass it is
    not stored: the output is cut there, and the body goes on."""

    __slots__ = ('_limit',)
    _limit: int | None
    UNLIMITED: ClassVar[OutputLimit]
    """No limit. The output of an attempt then ends only before chunk number 2,147,483,647."""

    def __init__(self, _limit: int | None) -> None:
        self._limit = _limit

    @staticmethod
    def at_most_bytes(limit: int) -> OutputLimit:
        """At most `limit` (1 to 9,223,372,036,854,775,807) stored bytes for each attempt."""
        return OutputLimit(limit)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, OutputLimit) and self._limit == other._limit

    def __hash__(self) -> int:
        return hash(('OutputLimit', self._limit))

    def __repr__(self) -> str:
        return 'OutputLimit.UNLIMITED' if self._limit is None else f'OutputLimit.at_most_bytes({self._limit!r})'


OutputLimit.UNLIMITED = OutputLimit(None)


@final
class StoredValueLimit:
    """The size limit of one stored value: an input, a result, a signal payload or a published value.
    `StoredValueLimit.at_most_bytes(limit)` or `StoredValueLimit.LARGEST_STORABLE`. A call above the limit is refused with
    `VALUE_OVER_REGISTERED_LIMIT`, and a larger result ends the run with `RESULT_TOO_LARGE`."""

    __slots__ = ('_bytes',)
    _bytes: int | None
    LARGEST_STORABLE: ClassVar[StoredValueLimit]
    """The largest value that Perennial can store: 255 MiB in this release. The app sets no limit of its own, and the limit
    follows the release when a later one can store more. A large value costs memory: several copies of it exist at once in
    the worker, in the child process and in PostgreSQL."""

    def __init__(self, _bytes: int | None) -> None:
        self._bytes = _bytes

    @staticmethod
    def at_most_bytes(limit: int) -> StoredValueLimit:
        """At most `limit` bytes, 1,024 to 267,386,880 (1 KiB to 255 MiB). The bytes are those of the encoded value."""
        return StoredValueLimit(limit)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, StoredValueLimit) and self._bytes == other._bytes

    def __hash__(self) -> int:
        return hash(('StoredValueLimit', self._bytes))

    def __repr__(self) -> str:
        return 'StoredValueLimit.LARGEST_STORABLE' if self._bytes is None else f'StoredValueLimit.at_most_bytes({self._bytes!r})'


StoredValueLimit.LARGEST_STORABLE = StoredValueLimit(None)

_DEFAULT_STORED_VALUE_LIMIT: Final[StoredValueLimit] = StoredValueLimit.at_most_bytes(_defaults.CLUSTER_STORED_VALUE_LIMIT_BYTES)


@final
class Queue:
    """A queue where runs wait to be claimed. `priority` 1 is the highest (1 to 100)."""

    __slots__ = ('_name', '_priority', '_cap', '_site')
    _name: str
    _priority: int
    _cap: Cap
    _site: SourceSite | None
    DEFAULT: ClassVar[Queue]
    """The queue of a definition that names none: `default`, priority 50, `Cap.UNLIMITED`."""

    def __init__(self, name: str, *, priority: int, cap: Cap = Cap.UNLIMITED) -> None:
        """`cap`: the most task attempts and workflow wake-ups of this queue that are claimed or running at once
        (`Cap.UNLIMITED` by default).
        """
        self._name = name
        self._priority = priority
        self._cap = cap
        self._site = caller_site()

    @property
    def name(self) -> str:
        return self._name

    def __repr__(self) -> str:
        return f'Queue({self._name!r}, priority={self._priority!r}, cap={self._cap!r})'


Queue.DEFAULT = Queue('default', priority=QUEUE_DEFAULT_PRIORITY)
Queue.DEFAULT._site = None
"""The queue of a definition that names none: `default`, priority 50, `Cap.UNLIMITED`."""


@final
class Retention:
    """How long the record of an ended run is kept: whole days, or forever. A call can name only a
    retention that a registered definition uses (`RETENTION_CLASS_NOT_REGISTERED`): Perennial keeps storage for
    those only."""

    __slots__ = ('_days', '_site')
    _days: int | None
    _site: SourceSite | None

    def __init__(self, _days: int | None) -> None:
        self._days = _days
        self._site = caller_site()

    @staticmethod
    def days(count: int) -> Retention:
        """1 to 18,250 days."""
        return Retention(count)

    @staticmethod
    def forever() -> Retention:
        return Retention(None)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Retention) and self._days == other._days

    def __hash__(self) -> int:
        return hash(('Retention', self._days))

    def __repr__(self) -> str:
        return 'Retention.forever()' if self._days is None else f'Retention.days({self._days!r})'


class OnStopRequest(Enum):
    """What an isolated task does at a stop request: killed after `cancel_grace`, or left to the body."""

    KILL_AFTER_GRACE = 'KILL_AFTER_GRACE'
    LEAVE_TO_BODY = 'LEAVE_TO_BODY'


SUPPORTED_EXECUTION_KINDS: Final[frozenset[ExecutionKind]] = frozenset(
    {ExecutionKind.ISOLATED, ExecutionKind.SHARED_ASYNC, ExecutionKind.SHARED_THREAD}
)
"""The kinds of seat that this client runs (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`)."""

DEFAULT_CANCEL_GRACE: Final[timedelta] = timedelta(seconds=5)
"""The `cancel_grace` of a task that names none."""


class Execution(Enum):
    """Where runs execute: one required word. The body says async or blocking."""

    SHARED = 'SHARED'
    """A seat in a shared child process: an async seat for an `async def` body, a thread seat for a `def` body."""
    ISOLATED = 'ISOLATED'
    """In a child process that runs one attempt at a time (an `async def` or a `def` body). The process stays for the
    next attempt, and so does its global state."""


class _NotSetType(Enum):
    """Named marker for an omitted decorator or registry option so the core can tell 'not set' from an explicit value."""

    NOT_SET = 'NOT_SET'


_NOT_SET: Final = _NotSetType.NOT_SET


@final
class ResolvedExecution:
    """What a definition runs on, after the word and the body form are read: its `queue`, the kind of seat and, for a
    task, the cancel grace and the stop request choice."""

    __slots__ = (
        '_queue',
        '_kind',
        '_cancel_grace',
        '_on_stop_request',
        '_queue_is_set',
        '_cancel_grace_is_set',
        '_on_stop_request_is_set',
    )
    _queue: Queue
    _kind: ExecutionKind
    _cancel_grace: timedelta | None
    _on_stop_request: OnStopRequest | None
    _queue_is_set: bool
    _cancel_grace_is_set: bool
    _on_stop_request_is_set: bool

    def __init__(
        self,
        queue: Queue,
        kind: ExecutionKind,
        *,
        cancel_grace: timedelta | None = None,
        on_stop_request: OnStopRequest | None = None,
        queue_is_set: bool = True,
        cancel_grace_is_set: bool = False,
        on_stop_request_is_set: bool = False,
    ) -> None:
        self._queue = queue
        self._kind = kind
        self._cancel_grace = cancel_grace
        self._on_stop_request = on_stop_request
        self._queue_is_set = queue_is_set
        self._cancel_grace_is_set = cancel_grace_is_set
        self._on_stop_request_is_set = on_stop_request_is_set

    @property
    def queue(self) -> Queue:
        return self._queue

    @property
    def kind(self) -> ExecutionKind:
        return self._kind


def resolve_execution(
    word: Execution,
    # SAFETY: `resolve_execution` only asks whether the body is `async def`; the typed overloads of the decorator check the rest.
    body: Callable[..., Any],
    queue: Queue,
    *,
    cancel_grace: timedelta | None = None,
    on_stop_request: OnStopRequest | None = None,
    queue_is_set: bool = True,
    cancel_grace_is_set: bool = False,
    on_stop_request_is_set: bool = False,
) -> ResolvedExecution:
    """The seat kind of a body: `SHARED` with an `async def` is `SHARED_ASYNC`, with a `def` it is `SHARED_THREAD`."""
    match word:
        case Execution.SHARED:
            kind = ExecutionKind.SHARED_ASYNC if inspect.iscoroutinefunction(body) else ExecutionKind.SHARED_THREAD
        case Execution.ISOLATED:
            kind = ExecutionKind.ISOLATED
        case _:
            raise PerennialDefect('perennial.task', f'execution is {word!r}; it is Execution.SHARED or Execution.ISOLATED')
    return ResolvedExecution(
        queue,
        kind,
        cancel_grace=cancel_grace,
        on_stop_request=on_stop_request,
        queue_is_set=queue_is_set,
        cancel_grace_is_set=cancel_grace_is_set,
        on_stop_request_is_set=on_stop_request_is_set,
    )


@final
class ResolvedWorkflowExecution:
    """Where the wake-ups of a workflow run: the queue and the kind of seat."""

    __slots__ = ('_queue', '_kind', '_queue_is_set')
    _queue: Queue
    _kind: ExecutionKind
    _queue_is_set: bool

    def __init__(self, queue: Queue, kind: ExecutionKind, *, queue_is_set: bool = True) -> None:
        self._queue = queue
        self._kind = kind
        self._queue_is_set = queue_is_set

    @property
    def queue(self) -> Queue:
        return self._queue

    @property
    def kind(self) -> ExecutionKind:
        return self._kind


# SAFETY: the function only asks whether the body is `async def`; the typed overloads of the decorator check the rest.
def resolve_workflow_execution(
    word: Execution, body: Callable[..., Any], queue: Queue, *, queue_is_set: bool = True
) -> ResolvedWorkflowExecution:
    """The seat kind of a workflow body: as for a task (`SHARED` with `async def` is `SHARED_ASYNC`)."""
    resolved = resolve_execution(word, body, queue, queue_is_set=queue_is_set)
    return ResolvedWorkflowExecution(queue, resolved.kind, queue_is_set=queue_is_set)


def resolve_graph_execution(word: Execution, queue: Queue, *, queue_is_set: bool = True) -> ResolvedWorkflowExecution:
    """The seat kind of a graph: `SHARED` is `SHARED_ASYNC`, `ISOLATED` is `ISOLATED`.

    A graph builder is always a plain `def` that only builds the graph (it does not block or call out), so the
    `def` rule of `resolve_execution` (a thread seat) does not apply: a worker with async seats only serves it.
    """
    match word:
        case Execution.SHARED:
            return ResolvedWorkflowExecution(queue, ExecutionKind.SHARED_ASYNC, queue_is_set=queue_is_set)
        case Execution.ISOLATED:
            return ResolvedWorkflowExecution(queue, ExecutionKind.ISOLATED, queue_is_set=queue_is_set)


@final
class Retry:
    """Which failures start a new attempt. `on` names declared errors of the task and built-in codes
    (`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` only when listed; `UNHANDLED_MAYBE_OUTCOME` never:
    `create` refuses a policy that names it, `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`). The default of a task is
    `Retry.none()`: at most one attempt.
    """

    __slots__ = ('_kind', '_max_attempts', '_base', '_max_delay', '_delay', '_jitter_pct', '_on')
    _kind: str
    _max_attempts: int
    _base: timedelta | None
    _max_delay: timedelta | None
    _delay: timedelta | None
    _jitter_pct: int
    _on: tuple[type[Error] | BuiltInCode, ...]

    def __init__(
        self,
        *,
        kind: str,
        max_attempts: int = 1,
        base: timedelta | None = None,
        max_delay: timedelta | None = None,
        delay: timedelta | None = None,
        jitter_pct: int = 0,
        on: tuple[type[Error] | BuiltInCode, ...] = (),
    ) -> None:
        self._kind = kind
        self._max_attempts = max_attempts
        self._base = base
        self._max_delay = max_delay
        self._delay = delay
        self._jitter_pct = jitter_pct
        self._on = tuple(on)

    @staticmethod
    def exponential(
        *,
        max_attempts: int,
        base: timedelta,
        max_delay: timedelta,
        jitter_pct: int,
        on: tuple[type[Error] | BuiltInCode, ...],
    ) -> Retry:
        """`max_attempts` 2 to 32,767 counts every attempt; the delay before attempt n is
        `min(base * 2^(n-2), max_delay)`, moved by up to `jitter_pct` percent (0 to 100). A delay is at least
        1 s and never above `max_delay`.
        """
        return Retry(
            kind='EXPONENTIAL',
            max_attempts=max_attempts,
            base=base,
            max_delay=max_delay,
            jitter_pct=jitter_pct,
            on=on,
        )

    @staticmethod
    def fixed(
        *,
        max_attempts: int,
        delay: timedelta,
        on: tuple[type[Error] | BuiltInCode, ...],
        jitter_pct: int = 0,
    ) -> Retry:
        """`max_attempts` 2 to 32,767 counts every attempt. The delay before each new attempt is `delay`, moved by up to
        `jitter_pct` percent (0 to 100). A delay is at least 1 s.
        """
        return Retry(
            kind='FIXED',
            max_attempts=max_attempts,
            delay=delay,
            jitter_pct=jitter_pct,
            on=on,
        )

    @staticmethod
    def none() -> Retry:
        """No retry: at most one attempt."""
        return Retry(kind='NONE')


@final
class FirstAttempt:
    """Only the first attempt of a task run must begin by `time` (a `timedelta` from the due time, or a time)."""

    __slots__ = ('_time',)
    _time: timedelta | datetime

    def __init__(self, time: timedelta | datetime) -> None:
        self._time = time


@final
class EveryAttempt:
    """Every attempt of a task run, retries too, must begin by `time` (a `timedelta` from the due time, or a time)."""

    __slots__ = ('_time',)
    _time: timedelta | datetime

    def __init__(self, time: timedelta | datetime) -> None:
        self._time = time


type StartBy = FirstAttempt | EveryAttempt
"""The latest time at which an attempt of a task run may begin. A workflow run has a `deadline`: its latest end."""


@final
class Once:
    """The key of one keyed call (1 to 255 bytes). A key belongs to one definition name: the same text on two tasks or
    workflows is two keys. While the run is open and for `keep` after its end (`keep` >= 0;
    0 frees the key at the end), the same request gives the existing run (`AlreadySent`, `AlreadyStarted`) and
    another request gives `KeyConflict`.

    The window starts at each end of the run, also when the run failed. Inside it the same request starts no new run.
    """

    __slots__ = ('_key', '_keep')
    _key: str
    _keep: timedelta | None

    def __init__(self, key: str, *, keep: timedelta) -> None:
        self._key = key
        self._keep = keep

    @staticmethod
    def forever(key: str) -> Once:
        """Keeps the key after the run ends, also when the run failed, with no end."""
        inst = object.__new__(Once)
        inst._key = key
        inst._keep = None
        return inst


class AnyPublishedValue:
    """Base of every published value declaration (for `published=` lists)."""

    __slots__ = ('_name', '_value_type', '_site')
    _name: str
    _value_type: object
    _site: SourceSite | None

    # SAFETY: a type expression of the author (class, generic alias, union); the decoder that reads it checks it.
    def __init__(self, name: str, value_type: object) -> None:
        self._name = name
        self._value_type = value_type
        self._site = caller_site()

    @property
    def name(self) -> str:
        return self._name


@final
class PublishedValue[V](AnyPublishedValue):
    """A named value that a task attempt or a durable function publishes; readers see the latest value."""

    __slots__ = ()

    def __init__(self, name: str, value_type: type[V]) -> None:
        super().__init__(name, value_type)

    def _value(self, value: V) -> V:
        return value


@final
class RunDeadline:
    """The latest end of the runs of a workflow version: `RunDeadline.after(length)` or `RunDeadline.NO_DEADLINE`. A
    definition gives it. A start takes only a length, or nothing for the deadline of the version."""

    __slots__ = ('_length',)
    _length: timedelta | None
    NO_DEADLINE: ClassVar[RunDeadline]
    """The runs have no deadline. A workflow with a `WhenFull.WAIT` run limit cannot have it."""

    def __init__(self, _length: timedelta | None) -> None:
        self._length = _length

    @staticmethod
    def after(length: timedelta) -> RunDeadline:
        """A run ends `DeadlinePassed` at this length after its due time."""
        return RunDeadline(length)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, RunDeadline) and self._length == other._length

    def __hash__(self) -> int:
        return hash(('RunDeadline', self._length))

    def __repr__(self) -> str:
        return 'RunDeadline.NO_DEADLINE' if self._length is None else f'RunDeadline.after({self._length!r})'


RunDeadline.NO_DEADLINE = RunDeadline(None)


# SAFETY: `deadline` is what an untyped caller gave, of any type; only a `RunDeadline` goes on.
def _declared_run_deadline(decorator: str, deadline: object) -> RunDeadline:
    if not isinstance(deadline, RunDeadline):
        raise PerennialDefect(
            decorator, f'deadline is {deadline!r}; it is RunDeadline.after(length) or RunDeadline.NO_DEADLINE'
        )
    return deadline


@final
class KeyedRunLimit:
    """A run limit applied per key (from the input by `per_key`, or per creating run)."""

    __slots__ = ('_limit', '_scope', '_field')
    _limit: RunLimit
    _scope: str
    _field: str | None

    def __init__(
        self,
        limit: RunLimit,
        *,
        scope: str,
        field: str | None = None,
    ) -> None:
        self._limit = limit
        self._scope = scope
        self._field = field


@final
class PlaceReuseDelay:
    """When a place of a run limit may be taken again, beyond the end of its holder. `from_take(delay)`: the least time from
    one take of the place to the next, a rate; a run longer than the delay is followed at once. `from_end(delay)`: the
    least time from the end of a run to the next take, a gap, also after a crash or a timeout. `delay` is above 0.
    """

    __slots__ = ('_delay', '_counts_from')
    _delay: timedelta
    _counts_from: Literal['TAKE', 'HOLDER_END']

    @staticmethod
    def from_take(delay: timedelta) -> PlaceReuseDelay:
        return PlaceReuseDelay._of(delay, 'TAKE')

    @staticmethod
    def from_end(delay: timedelta) -> PlaceReuseDelay:
        return PlaceReuseDelay._of(delay, 'HOLDER_END')

    @staticmethod
    def _of(delay: timedelta, counts_from: Literal['TAKE', 'HOLDER_END']) -> PlaceReuseDelay:
        reuse = object.__new__(PlaceReuseDelay)
        reuse._delay = delay
        reuse._counts_from = counts_from
        return reuse


@final
class RunLimit:
    """A bound on the open runs that name this limit (`initial_max_open` 1 to 10,000 seeds the live value). A place is
    taken until its run ends, and until its `place_reuse_delay` passed. A delayed or caller-transaction run at a full `REFUSE` limit
    ends `Cancelled(REFUSED_BY_RUN_LIMIT)` when it arrives.
    """

    __slots__ = ('_name', '_initial_max_open', '_when_full', '_place_reuse_delay', '_site')
    _name: str
    _initial_max_open: int
    _when_full: WhenFull
    _place_reuse_delay: PlaceReuseDelay | None
    _site: SourceSite | None

    def __init__(
        self,
        name: str,
        *,
        initial_max_open: int,
        when_full: WhenFull,
        place_reuse_delay: PlaceReuseDelay | None = None,
    ) -> None:
        self._name = name
        self._initial_max_open = initial_max_open
        self._when_full = when_full
        self._place_reuse_delay = place_reuse_delay
        self._site = caller_site()

    def per_key(self, *, field: str) -> KeyedRunLimit:
        """Per key: the value of the top-level input field `field` (1 to 255 bytes), a text or an integer in the signed 64-bit
        range. `perennial check` refuses a field that the input does not have (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`), an
        optional field, and a field of another type (`RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`)."""
        return KeyedRunLimit(self, scope='INPUT_FIELD', field=field)

    def per_creating_run(self) -> KeyedRunLimit:
        """Per creating run (a step, child, hook or recorded call); runs made by no run share one bucket."""
        return KeyedRunLimit(self, scope='CREATING_RUN')


# --- Signals and the end request


class MatchKey(Enum):
    """Whether the sends and the waits of a signal give a match key. A send or a wait of the other form is
    `InvalidCall`, so a forgotten key does not leave the signal in the buffer for a wait that has another key."""

    NOT_TAKEN = 'NOT_TAKEN'
    """No send and no wait gives a match key (`SIGNAL_MATCH_KEY_NOT_TAKEN`)."""
    REQUIRED = 'REQUIRED'
    """Each send and each wait gives a match key (`SIGNAL_MATCH_KEY_MISSING`); a wait takes only the signals of its
    key."""


def _match_key_rule(match_key: MatchKey) -> MatchKeyRule:
    match match_key:
        case MatchKey.NOT_TAKEN:
            return 'NOT_TAKEN'
        case MatchKey.REQUIRED:
            return 'REQUIRED'
        case _:
            assert_never(match_key)


class AnySignal:
    """Base of every signal class (for `signals=` lists)."""

    __slots__ = ()


class Signal[R = Never](AnySignal):
    """Base of a signal payload dataclass. `R` is the reply type; `Signal` alone takes no reply."""

    __slots__ = ()

    @classmethod
    def arrival(cls, *, match_key: str | None = None) -> SignalArrival[SignalReceived[Self]]:
        """The wait member for the next signal of this class. `match_key`: given exactly when the class declares
        `MatchKey.REQUIRED`; the wait then takes only a signal with this key."""
        from perennial._context import SignalArrival

        return SignalArrival(signal_cls=cls, match_key=match_key, is_end_request=False)

    def _reply(self, reply: R) -> R:
        return reply


def signal[S: AnySignal](
    name: str, *, buffer_limit: int, match_key: MatchKey = MatchKey.NOT_TAKEN
) -> Callable[[type[S]], type[S]]:
    """Declares a signal name, its buffer limit (1 to 10,000; one limit per workflow and signal name,
    `SIGNAL_BUFFER_LIMIT_CONFLICT`) and whether each send and each wait of the signal gives a match key."""
    rule = _match_key_rule(match_key)

    def _decorate(cls: type[S]) -> type[S]:
        mark_signal(cls, name, buffer_limit, rule, class_site(cls))
        return cls

    return _decorate


@final
class EndRequest:
    """The built-in end request of a durable-function run (`app.request_end`). Not a signal, so a graph cannot wait
    for it.
    """

    __slots__ = ()

    @staticmethod
    def arrival() -> SignalArrival[EndRequested]:
        from perennial._context import SignalArrival

        return SignalArrival(signal_cls=None, match_key=None, is_end_request=True)


@final
class Patch:
    """A named code change in a durable function: `ctx.patch_applies(p)` is true in a run that reaches the call after the
    deploy that adds the change.
    """

    __slots__ = ('_name', '_site')
    _name: str
    _site: SourceSite | None

    def __init__(self, name: str) -> None:
        self._name = name
        self._site = caller_site()

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Patch) and self._name == other._name

    def __hash__(self) -> int:
        return hash(('Patch', self._name))

    def __repr__(self) -> str:
        return f'Patch({self._name!r})'


# --- Definitions


class AnyTask:
    """Base of every task definition (for `Definitions.tasks`)."""

    __slots__ = ('_name',)
    _name: str

    def __init__(self, name: str) -> None:
        self._name = name

    @property
    def name(self) -> str:
        return self._name


type DeclaredRetention = Retention | _NotSetType
"""The retention that a task or a workflow names, or that it names none. The default is a fact of the `Definitions` that
lists it (`default_retention_of`): one task can be part of two `Definitions` with two defaults."""


def explicit_retention(declared: DeclaredRetention) -> Retention | None:
    """The retention that the definition names, or `None` when it names none."""
    return declared if isinstance(declared, Retention) else None


def _declared_retention(retention: Retention | _NotSetType | None) -> DeclaredRetention:
    return _NOT_SET if retention is None else retention


@final
class _BuiltInDefaultRetention:
    """The default retention of a `Definitions` that names none: 7 days, with the site of that `Definitions`."""

    __slots__ = ('_retention',)
    _retention: Retention

    def __init__(self) -> None:
        self._retention = Retention.days(DEFAULT_RETENTION_DAYS)


@final
class Task[In, T, E](AnyTask):
    """A task with input `In`, output `T` and declared errors `E`."""

    __slots__ = (
        '_body',
        '_execution',
        '_timeout',
        '_retry',
        '_retry_is_set',
        '_retention',
        '_output_limit',
        '_published',
        '_run_limit',
        '_input_type',
        '_ok_type',
        '_err_type',
        '_error_map',
        '_is_async',
        '_site',
    )
    _body: Callable[..., Any]
    _execution: ResolvedExecution
    _timeout: timedelta
    _retry: Retry
    _retry_is_set: bool
    _retention: DeclaredRetention
    _output_limit: OutputLimit | _NotSetType
    _published: tuple[AnyPublishedValue, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _input_type: object
    _ok_type: object
    _err_type: object
    _error_map: dict[str, type]
    _is_async: bool
    _site: SourceSite | None

    def __init__(
        self,
        *,
        name: str,
        # SAFETY: the body of an author has any parameters and any return type; the typed overloads of the decorator check them.
        body: Callable[..., Any],
        execution: ResolvedExecution,
        timeout: timedelta,
        retry: Retry,
        retry_is_set: bool = True,
        retention: Retention | _NotSetType | None,
        output_limit: OutputLimit | _NotSetType = _NOT_SET,
        published: tuple[AnyPublishedValue, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
    ) -> None:
        super().__init__(name)
        self._body = body
        self._execution = execution
        self._timeout = timeout
        self._retry = retry
        self._retry_is_set = retry_is_set
        self._retention = _declared_retention(retention)
        self._output_limit = output_limit
        self._published = tuple(published)
        self._run_limit = run_limit
        in_tp, ok_tp, err_tp, is_async = extract_callable_types(body)
        self._input_type = in_tp
        self._ok_type = ok_tp
        self._err_type = err_tp
        self._error_map = extract_error_classes(err_tp)
        self._is_async = is_async
        self._site = function_site(body)

    def ref(self, id: TaskRunId) -> TaskRunRef[In, T, E]:
        return TaskRunRef(id, self._name, self)

    def parse_lost_send(
        self, text: str
    ) -> Ok[MaybeSent[TaskRunRef[In, T, E], LostReplyOnlyAsRepeat]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeSent.to_text()` of a send of this task with no key, typed for `app.repeat`."""
        from perennial.core.lost_calls import parse_lost_send_text

        return parse_lost_send_text(self, text, keyed=False)

    def parse_lost_keyed_send(
        self, text: str
    ) -> Ok[MaybeKeyedSent[TaskRunRef[In, T, E], LostReplyCallAgain]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeKeyedSent.to_text()` of a keyed send of this task, typed for `app.repeat`."""
        from perennial.core.lost_calls import parse_lost_send_text

        return parse_lost_send_text(self, text, keyed=True)

    def _types(self, input: In) -> tuple[In, T, E]:
        _ = input
        raise PerennialDefect('Task._types', 'a marker for the type checker; it has no value to give')


class AnyWorkflow:
    """Base of every workflow definition (for `Definitions.workflows`)."""

    __slots__ = ('_name', '_version')
    _name: str
    _version: int

    def __init__(self, name: str, version: int) -> None:
        self._name = name
        self._version = version

    @property
    def name(self) -> str:
        return self._name

    @property
    def version(self) -> int:
        return self._version


class _WorkflowBase(AnyWorkflow):
    """What a durable function and a graph share: the name, the version and the settings of their runs."""

    __slots__ = (
        '_execution',
        '_deadline',
        '_retention',
        '_signals',
        '_published',
        '_end_hooks',
        '_run_limit',
        '_other_targets',
        '_input_type',
        '_ok_type',
        '_err_type',
        '_error_map',
        '_site',
    )
    _execution: ResolvedWorkflowExecution
    _deadline: RunDeadline
    _retention: DeclaredRetention
    _signals: tuple[type[AnySignal], ...]
    _published: tuple[AnyPublishedValue, ...]
    _end_hooks: tuple[EndHook, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _other_targets: tuple[AnyTask | AnyWorkflow, ...]
    _input_type: object
    _ok_type: object
    _err_type: object
    _error_map: dict[str, type]
    _site: SourceSite | None

    def __init__(
        self,
        *,
        name: str,
        version: int,
        execution: ResolvedWorkflowExecution,
        deadline: RunDeadline,
        retention: Retention | _NotSetType | None,
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        other_targets: tuple[AnyTask | AnyWorkflow, ...],
        # SAFETY: a type expression of the author (class, generic alias, union); the registration reads it as a decode target.
        input_type: object,
        # SAFETY: a type expression of the author (class, generic alias, union); the registration reads it as a decode target.
        ok_type: object,
        # SAFETY: a type expression of the author (class, generic alias, union); the registration reads it as a decode target.
        err_type: object,
    ) -> None:
        super().__init__(name, version)
        self._execution = execution
        self._deadline = deadline
        self._retention = _declared_retention(retention)
        self._signals = tuple(signals)
        self._published = tuple(published)
        self._end_hooks = tuple(end_hooks)
        self._run_limit = run_limit
        self._other_targets = tuple(other_targets)
        self._input_type = input_type
        self._ok_type = ok_type
        self._err_type = err_type
        self._error_map = extract_error_classes(err_type)


@final
class DurableFunction[In, T, E](_WorkflowBase):
    """A durable function. Its runs have the ref type `DurableRunRef`."""

    __slots__ = ('_body', '_patches', '_max_steps_per_segment', '_is_async')
    _body: Callable[..., Any]
    _patches: tuple[Patch, ...]
    _max_steps_per_segment: int
    _is_async: bool

    def __init__(
        self,
        *,
        name: str,
        version: int,
        # SAFETY: the body of an author has any parameters and any return type; the typed overloads of the decorator check them.
        body: Callable[..., Any],
        execution: ResolvedWorkflowExecution,
        deadline: RunDeadline,
        retention: Retention | _NotSetType | None,
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        patches: tuple[Patch, ...],
        max_steps_per_segment: int,
        other_targets: tuple[AnyTask | AnyWorkflow, ...],
    ) -> None:
        in_tp, ok_tp, err_tp, is_async = extract_callable_types(body)
        super().__init__(
            name=name,
            version=version,
            execution=execution,
            deadline=deadline,
            retention=retention,
            signals=signals,
            published=published,
            end_hooks=end_hooks,
            run_limit=run_limit,
            other_targets=other_targets,
            input_type=in_tp,
            ok_type=ok_tp,
            err_type=err_tp,
        )
        self._body = body
        self._patches = tuple(patches)
        self._max_steps_per_segment = max_steps_per_segment
        self._is_async = is_async
        self._site = function_site(body)

    def ref(self, id: WorkflowRunId) -> DurableRunRef[In, T, E]:
        return DurableRunRef(id, self._name, self._version, self)

    def parse_lost_start(
        self, text: str
    ) -> Ok[MaybeStarted[DurableRunRef[In, T, E], LostReplyOnlyAsRepeat]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeStarted.to_text()` of a start of this workflow with no key."""
        from perennial.core.lost_calls import parse_lost_start_text

        return parse_lost_start_text(self, text, keyed=False)

    def parse_lost_keyed_start(
        self, text: str
    ) -> Ok[MaybeKeyedStarted[DurableRunRef[In, T, E], LostReplyCallAgain]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeKeyedStarted.to_text()` of a keyed start of this workflow, typed for `app.repeat`."""
        from perennial.core.lost_calls import parse_lost_start_text

        return parse_lost_start_text(self, text, keyed=True)

    def _types(self, input: In) -> tuple[In, T, E]:
        _ = input
        raise PerennialDefect('DurableFunction._types', 'a marker for the type checker; it has no value to give')


@final
class Graph[In, T](_WorkflowBase):
    """A graph built from the input of its run. Its runs have the ref type `GraphRunRef`."""

    __slots__ = ('_builder', '_check_inputs')
    _builder: Callable[..., Any]
    _check_inputs: tuple[In, ...]

    def __init__(
        self,
        *,
        name: str,
        version: int,
        # SAFETY: the graph builder of an author takes the builder and the input; the typed overloads of the decorator check them.
        builder: Callable[..., Any],
        execution: ResolvedWorkflowExecution,
        deadline: RunDeadline,
        retention: Retention | _NotSetType | None,
        check_inputs: tuple[In, ...],
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        other_targets: tuple[AnyTask | AnyWorkflow, ...],
    ) -> None:
        in_tp, ok_tp, _, _ = extract_callable_types(builder)
        super().__init__(
            name=name,
            version=version,
            execution=execution,
            deadline=deadline,
            retention=retention,
            signals=signals,
            published=published,
            end_hooks=end_hooks,
            run_limit=run_limit,
            other_targets=other_targets,
            input_type=in_tp,
            ok_type=ok_tp,
            err_type=Never,
        )
        self._builder = builder
        self._check_inputs = tuple(check_inputs)
        self._site = function_site(builder)

    def ref(self, id: WorkflowRunId) -> GraphRunRef[In, T]:
        return GraphRunRef(id, self._name, self._version, self)

    def parse_lost_start(
        self, text: str
    ) -> Ok[MaybeStarted[GraphRunRef[In, T], LostReplyOnlyAsRepeat]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeStarted.to_text()` of a start of this workflow with no key."""
        from perennial.core.lost_calls import parse_lost_start_text

        return parse_lost_start_text(self, text, keyed=False)

    def parse_lost_keyed_start(
        self, text: str
    ) -> Ok[MaybeKeyedStarted[GraphRunRef[In, T], LostReplyCallAgain]] | Err[InvalidCall[ParseLostInvalid]]:
        """Reads back a stored `MaybeKeyedStarted.to_text()` of a keyed start of this workflow, typed for `app.repeat`."""
        from perennial.core.lost_calls import parse_lost_start_text

        return parse_lost_start_text(self, text, keyed=True)

    def _types(self, input: In) -> tuple[In, T]:
        _ = input
        raise PerennialDefect('Graph._types', 'a marker for the type checker; it has no value to give')


def retention_of(definition: Task[Any, Any, Any] | WorkflowDefinition, default_retention: Retention) -> Retention:
    """The retention of a definition: the one it names, else `default_retention`, the default of the `Definitions` that
    lists it."""
    declared = definition._retention
    return declared if isinstance(declared, Retention) else default_retention


type WorkflowDefinition = DurableFunction[Any, Any, Any] | Graph[Any, Any]
"""Either workflow form, for the code of the client that handles both alike."""


@final
class EndHook:
    """A task or workflow that starts when a workflow run or a step ends, with `RunEndHookInput` or
    `StepEndHookInput` (`perennial check`: `END_HOOK_INPUT_TYPE_MISMATCH`).
    """

    __slots__ = ('_kind', '_target', '_start_within')
    _kind: str
    _target: AnyTask | AnyWorkflow
    _start_within: timedelta | None

    def __init__(self, kind: str, target: AnyTask | AnyWorkflow, start_within: timedelta | None = None) -> None:
        self._kind = kind
        self._target = target
        self._start_within = start_within

    @staticmethod
    def task[In, T, E](target: Task[In, T, E], *, start_within: timedelta | None = None) -> EndHook:
        """`start_within`: none, or a length above 0 from the end of the run or the step, in which every
        attempt, retries too, must begin."""
        return EndHook('TASK', target, start_within)

    @overload
    @staticmethod
    def workflow[In, T, E](target: DurableFunction[In, T, E]) -> EndHook: ...

    @overload
    @staticmethod
    def workflow[In, T](target: Graph[In, T]) -> EndHook:
        """A workflow target is bounded by its own deadline; it takes no hook deadline."""

    @staticmethod
    def workflow(target: DurableFunction[Any, Any, Any] | Graph[Any, Any]) -> EndHook:
        """A workflow target is bounded by its own deadline; it takes no hook deadline."""
        return EndHook('WORKFLOW_VERSION', target, None)


@final
class TaskDecorator:
    """What `@perennial.task(...)` returns. It takes an `async def` body (an async seat, or isolated) or a `def` body
    (a thread seat, or isolated)."""

    __slots__ = (
        '_name',
        '_execution_word',
        '_queue',
        '_queue_is_set',
        '_timeout',
        '_retry',
        '_retry_is_set',
        '_retention',
        '_cancel_grace',
        '_cancel_grace_is_set',
        '_on_stop_request',
        '_on_stop_request_is_set',
        '_output_limit',
        '_published',
        '_run_limit',
    )
    _name: str
    _execution_word: Execution
    _queue: Queue
    _queue_is_set: bool
    _timeout: timedelta
    _retry: Retry
    _retry_is_set: bool
    _retention: Retention | _NotSetType
    _cancel_grace: timedelta | None
    _cancel_grace_is_set: bool
    _on_stop_request: OnStopRequest | None
    _on_stop_request_is_set: bool
    _output_limit: OutputLimit | _NotSetType
    _published: tuple[AnyPublishedValue, ...]
    _run_limit: RunLimit | KeyedRunLimit | None

    def __init__(
        self,
        name: str,
        *,
        execution: Execution,
        queue: Queue,
        queue_is_set: bool,
        timeout: timedelta,
        retry: Retry,
        retry_is_set: bool,
        retention: Retention | _NotSetType,
        cancel_grace: timedelta | None,
        cancel_grace_is_set: bool,
        on_stop_request: OnStopRequest | None,
        on_stop_request_is_set: bool,
        output_limit: OutputLimit | _NotSetType,
        published: tuple[AnyPublishedValue, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
    ) -> None:
        self._name = name
        self._execution_word = execution
        self._queue = queue
        self._queue_is_set = queue_is_set
        self._timeout = timeout
        self._retry = retry
        self._retry_is_set = retry_is_set
        self._retention = retention
        self._cancel_grace = cancel_grace
        self._cancel_grace_is_set = cancel_grace_is_set
        self._on_stop_request = on_stop_request
        self._on_stop_request_is_set = on_stop_request_is_set
        self._output_limit = output_limit
        self._published = tuple(published)
        self._run_limit = run_limit

    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[AsyncAttempt, In], Awaitable[TaskResult[T, E]]]
    ) -> Task[In, T, E]: ...

    @overload
    def __call__[In, T, E: Error](self, body: Callable[[Attempt, In], TaskResult[T, E]]) -> Task[In, T, E]: ...

    # SAFETY: the body of an author has any parameters and any return type; the typed overloads of the decorator check them.
    def __call__(self, body: Callable[..., Any]) -> Task[Any, Any, Any]:
        return Task(
            name=self._name,
            body=body,
            execution=resolve_execution(
                self._execution_word,
                body,
                self._queue,
                cancel_grace=self._cancel_grace,
                on_stop_request=self._on_stop_request,
                queue_is_set=self._queue_is_set,
                cancel_grace_is_set=self._cancel_grace_is_set,
                on_stop_request_is_set=self._on_stop_request_is_set,
            ),
            timeout=self._timeout,
            retry=self._retry,
            retry_is_set=self._retry_is_set,
            retention=self._retention,
            output_limit=self._output_limit,
            published=self._published,
            run_limit=self._run_limit,
        )


@overload
def task(
    name: str,
    *,
    execution: Literal[Execution.SHARED],
    timeout: timedelta,
    queue: Queue = ...,
    retry: Retry = ...,
    retention: Retention = ...,
    cancel_grace: timedelta = ...,
    output_limit: OutputLimit = ...,
    published: tuple[AnyPublishedValue, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
) -> TaskDecorator:
    """Declares a shared task (3 required arguments; `timeout`: 1 s to 49.7 days). `cancel_grace` (5 s by default,
    > 0, no maximum) is the time after a stop request before the child drains; a thread seat cannot be cancelled, so
    a `def` body takes none (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). `output_limit` (1 GiB by default) is how much live
    output one attempt stores."""


@overload
def task(
    name: str,
    *,
    execution: Literal[Execution.ISOLATED],
    timeout: timedelta,
    queue: Queue = ...,
    retry: Retry = ...,
    retention: Retention = ...,
    cancel_grace: timedelta = ...,
    on_stop_request: OnStopRequest = ...,
    output_limit: OutputLimit = ...,
    published: tuple[AnyPublishedValue, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
) -> TaskDecorator:
    """Declares an isolated task. `on_stop_request` (`KILL_AFTER_GRACE` by default) is only for an isolated task.
    `output_limit` (1 GiB by default) is how much live output one attempt stores."""


def task(
    name: str,
    *,
    execution: Execution,
    timeout: timedelta,
    queue: Queue | _NotSetType = _NOT_SET,
    retry: Retry | None | _NotSetType = _NOT_SET,
    retention: Retention | None | _NotSetType = _NOT_SET,
    cancel_grace: timedelta | None | _NotSetType = _NOT_SET,
    on_stop_request: OnStopRequest | None | _NotSetType = _NOT_SET,
    output_limit: OutputLimit | _NotSetType = _NOT_SET,
    published: tuple[AnyPublishedValue, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
) -> TaskDecorator:
    """Declares a shared task (3 required arguments; `timeout`: 1 s to 49.7 days). `cancel_grace` (5 s by default,
    > 0, no maximum) is the time after a stop request before the child drains; a thread seat cannot be cancelled, so
    a `def` body takes none (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). `output_limit` (1 GiB by default) is how much live
    output one attempt stores.

    Declares an isolated task. `on_stop_request` (`KILL_AFTER_GRACE` by default) is only for an isolated task.
    `output_limit` (1 GiB by default) is how much live output one attempt stores.
    """
    queue_is_set = queue is not _NOT_SET
    retry_is_set = retry is not _NOT_SET and retry is not None
    cancel_grace_is_set = cancel_grace is not _NOT_SET and cancel_grace is not None
    on_stop_request_is_set = on_stop_request is not _NOT_SET and on_stop_request is not None
    return TaskDecorator(
        name,
        execution=execution,
        queue=Queue.DEFAULT if isinstance(queue, _NotSetType) else queue,
        queue_is_set=queue_is_set,
        timeout=timeout,
        retry=Retry.none() if isinstance(retry, _NotSetType) or retry is None else retry,
        retry_is_set=retry_is_set,
        retention=_NOT_SET if retention is None else retention,
        cancel_grace=None if isinstance(cancel_grace, _NotSetType) else cancel_grace,
        cancel_grace_is_set=cancel_grace_is_set,
        on_stop_request=None if isinstance(on_stop_request, _NotSetType) else on_stop_request,
        on_stop_request_is_set=on_stop_request_is_set,
        output_limit=output_limit,
        published=published,
        run_limit=run_limit,
    )


@final
class DurableFunctionDecorator:
    """What `@perennial.durable_function(...)` returns. It takes an `async def` or a `def` body."""
    __slots__ = (
        '_name',
        '_version',
        '_execution_word',
        '_queue',
        '_queue_is_set',
        '_deadline',
        '_retention',
        '_signals',
        '_published',
        '_end_hooks',
        '_run_limit',
        '_patches',
        '_max_steps_per_segment',
        '_other_targets',
    )
    _name: str
    _version: int
    _execution_word: Execution
    _queue: Queue
    _queue_is_set: bool
    _deadline: RunDeadline
    _retention: Retention | _NotSetType
    _signals: tuple[type[AnySignal], ...]
    _published: tuple[AnyPublishedValue, ...]
    _end_hooks: tuple[EndHook, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _patches: tuple[Patch, ...]
    _max_steps_per_segment: int
    _other_targets: tuple[AnyTask | AnyWorkflow, ...]

    def __init__(
        self,
        name: str,
        *,
        version: int,
        execution: Execution,
        queue: Queue,
        queue_is_set: bool = True,
        deadline: RunDeadline,
        retention: Retention | _NotSetType,
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        patches: tuple[Patch, ...],
        max_steps_per_segment: int,
        other_targets: tuple[AnyTask | AnyWorkflow, ...],
    ) -> None:
        self._name = name
        self._version = version
        self._execution_word = execution
        self._queue = queue
        self._queue_is_set = queue_is_set
        self._deadline = deadline
        self._retention = retention
        self._signals = signals
        self._published = published
        self._end_hooks = end_hooks
        self._run_limit = run_limit
        self._patches = patches
        self._max_steps_per_segment = max_steps_per_segment
        self._other_targets = other_targets

    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[AsyncWorkflowContext, In], Awaitable[WorkflowResult[T, E]]]
    ) -> DurableFunction[In, T, E]: ...

    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[WorkflowContext, In], WorkflowResult[T, E]]
    ) -> DurableFunction[In, T, E]: ...

    # SAFETY: the body of an author has any parameters and any return type; the typed overloads of the decorator check them.
    def __call__(self, body: Callable[..., Any]) -> DurableFunction[Any, Any, Any]:
        return DurableFunction(
            name=self._name,
            version=self._version,
            body=body,
            execution=resolve_workflow_execution(self._execution_word, body, self._queue, queue_is_set=self._queue_is_set),
            deadline=self._deadline,
            retention=self._retention,
            signals=self._signals,
            published=self._published,
            end_hooks=self._end_hooks,
            run_limit=self._run_limit,
            patches=self._patches,
            max_steps_per_segment=self._max_steps_per_segment,
            other_targets=self._other_targets,
        )


@final
class DatabaseStepTask[In, T, E](AnyTask):
    """A task whose body runs inside the step transaction of a durable function (`ctx.run_database_step`); its body
    takes that transaction: `tx.connection` for SQL, and the calls of `tx.now` and `tx.after_commit`.
    """

    __slots__ = (
        '_body',
        '_timeout',
        '_retry',
        '_retry_is_set',
        '_input_type',
        '_ok_type',
        '_err_type',
        '_error_map',
        '_is_async',
        '_site',
    )
    _body: Callable[..., Any]
    _timeout: timedelta
    _retry: Retry | None
    _retry_is_set: bool
    _input_type: object
    _ok_type: object
    _err_type: object
    _error_map: dict[str, type]
    _is_async: bool
    _site: SourceSite | None

    def __init__(
        self,
        *,
        name: str,
        # SAFETY: the body of an author has any parameters and any return type; the typed overloads of the decorator check them.
        body: Callable[..., Any],
        timeout: timedelta,
        retry: Retry | None,
        retry_is_set: bool | None = None,
    ) -> None:
        super().__init__(name)
        self._body = body
        self._timeout = timeout
        self._retry = retry
        self._retry_is_set = (retry is not None) if retry_is_set is None else retry_is_set
        in_tp, ok_tp, err_tp, is_async = extract_callable_types(body)
        self._input_type = in_tp
        self._ok_type = ok_tp
        self._err_type = err_tp
        self._error_map = extract_error_classes(err_tp)
        self._is_async = is_async
        self._site = function_site(body)

    def _types(self, input: In) -> tuple[In, T, E]:
        _ = input
        raise PerennialDefect('DatabaseStepTask._types', 'type-check marker only')


@final
class DatabaseStepTaskDecorator:
    __slots__ = ('_name', '_timeout', '_retry', '_retry_is_set')
    _name: str
    _timeout: timedelta
    _retry: Retry | None
    _retry_is_set: bool

    def __init__(self, name: str, *, timeout: timedelta, retry: Retry | None, retry_is_set: bool = False) -> None:
        self._name = name
        self._timeout = timeout
        self._retry = retry
        self._retry_is_set = retry_is_set

    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[AsyncCallerTransaction, In], Awaitable[DatabaseStepResult[T, E]]]
    ) -> DatabaseStepTask[In, T, E]: ...

    @overload
    def __call__[In, T, E: Error](
        self, body: Callable[[CallerTransaction, In], DatabaseStepResult[T, E]]
    ) -> DatabaseStepTask[In, T, E]: ...

    # SAFETY: the body of an author has any parameters and any return type; the typed overloads of the decorator check them.
    def __call__(self, body: Callable[..., Any]) -> DatabaseStepTask[Any, Any, Any]:
        return DatabaseStepTask(
            name=self._name, body=body, timeout=self._timeout, retry=self._retry, retry_is_set=self._retry_is_set
        )


def database_step_task(
    name: str, *, timeout: timedelta, retry: Retry | None | _NotSetType = _NOT_SET
) -> DatabaseStepTaskDecorator:
    """Declares a database step task (2 required arguments). It runs in the seat of the wake-up, inside one
    transaction on the Perennial database with the step record; a retry rolls back to a savepoint.
    """
    retry_is_set = retry is not _NOT_SET and retry is not None
    return DatabaseStepTaskDecorator(
        name,
        timeout=timeout,
        retry=None if isinstance(retry, _NotSetType) else retry,
        retry_is_set=retry_is_set,
    )


def durable_function[B](
    name: str,
    *,
    version: int,
    execution: Execution,
    deadline: RunDeadline,
    queue: Queue | _NotSetType = _NOT_SET,
    retention: Retention | None | _NotSetType = _NOT_SET,
    signals: tuple[type[AnySignal], ...] = (),
    published: tuple[AnyPublishedValue, ...] = (),
    end_hooks: tuple[EndHook, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
    patches: tuple[Patch, ...] = (),
    max_steps_per_segment: int = WORKFLOW_MAX_STEPS_PER_SEGMENT,
    other_targets: tuple[AnyTask | AnyWorkflow, ...] = (),
) -> DurableFunctionDecorator:
    """Declares a durable function (4 required arguments; `version` 1 to 32,767; a `WhenFull.WAIT` run limit
    needs a finite deadline, `LIMITED_WORKFLOW_WITHOUT_DEADLINE`). It has no cancel grace:
    cleanup time belongs on the tasks that do the work. `end_hooks` 0 to 8; `max_steps_per_segment` 1 to 10,000.

    `other_targets` lists the definitions that the check cannot see at a call:
    - the definition of each run that the body reads (`ctx.state`, `ctx.published`) or waits on (`ChangeOf`);
    - each task or workflow that the body calls through code that the check cannot follow, or in a body whose source it
      cannot read.
    A call that picks its target at run time does not belong here: it names its candidates in `among`."""
    queue_is_set = queue is not _NOT_SET
    return DurableFunctionDecorator(
        name,
        version=version,
        execution=execution,
        queue=Queue.DEFAULT if isinstance(queue, _NotSetType) else queue,
        queue_is_set=queue_is_set,
        deadline=_declared_run_deadline('perennial.durable_function', deadline),
        retention=_NOT_SET if retention is None else retention,
        signals=signals,
        published=published,
        end_hooks=end_hooks,
        run_limit=run_limit,
        patches=patches,
        max_steps_per_segment=max_steps_per_segment,
        other_targets=other_targets,
    )


@final
class GraphDecorator[In]:
    """What `@perennial.graph(...)` returns. It takes the builder function."""
    __slots__ = (
        '_name',
        '_version',
        '_execution_word',
        '_queue',
        '_queue_is_set',
        '_deadline',
        '_retention',
        '_check_inputs',
        '_signals',
        '_published',
        '_end_hooks',
        '_run_limit',
        '_other_targets',
    )
    _name: str
    _version: int
    _execution_word: Execution
    _queue: Queue
    _queue_is_set: bool
    _deadline: RunDeadline
    _retention: Retention | _NotSetType
    _check_inputs: tuple[In, ...]
    _signals: tuple[type[Signal[Never]], ...]
    _published: tuple[AnyPublishedValue, ...]
    _end_hooks: tuple[EndHook, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _other_targets: tuple[AnyTask | AnyWorkflow, ...]

    def __init__(
        self,
        name: str,
        *,
        version: int,
        execution: Execution,
        queue: Queue,
        queue_is_set: bool = True,
        deadline: RunDeadline,
        retention: Retention | _NotSetType,
        check_inputs: tuple[In, ...],
        signals: tuple[type[Signal[Never]], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        other_targets: tuple[AnyTask | AnyWorkflow, ...],
    ) -> None:
        self._name = name
        self._version = version
        self._execution_word = execution
        self._queue = queue
        self._queue_is_set = queue_is_set
        self._deadline = deadline
        self._retention = retention
        self._check_inputs = check_inputs
        self._signals = signals
        self._published = published
        self._end_hooks = end_hooks
        self._run_limit = run_limit
        self._other_targets = other_targets

    def __call__[T](self, builder: Callable[[GraphBuilder, In], GraphEnd[T]]) -> Graph[In, T]:
        return Graph(
            name=self._name,
            version=self._version,
            builder=builder,
            execution=resolve_graph_execution(self._execution_word, self._queue, queue_is_set=self._queue_is_set),
            deadline=self._deadline,
            retention=self._retention,
            check_inputs=self._check_inputs,
            signals=self._signals,
            published=self._published,
            end_hooks=self._end_hooks,
            run_limit=self._run_limit,
            other_targets=self._other_targets,
        )


def graph[In](
    name: str,
    *,
    version: int,
    execution: Execution,
    deadline: RunDeadline,
    check_inputs: tuple[In, *tuple[In, ...]],
    queue: Queue | _NotSetType = _NOT_SET,
    retention: Retention | None | _NotSetType = _NOT_SET,
    signals: tuple[type[Signal[Never]], ...] = (),
    published: tuple[AnyPublishedValue, ...] = (),
    end_hooks: tuple[EndHook, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
    other_targets: tuple[AnyTask | AnyWorkflow, ...] = (),
) -> GraphDecorator[In]:
    """Declares a graph (5 required arguments). `perennial check` validates the graphs of the `check_inputs` (1 to 100).
    Graph signals take no reply.

    `other_targets` lists each task or workflow of a node that the check cannot see: the builder adds the node through
    code that the check cannot follow, or its source cannot be read. A node that picks its target at run time names its
    candidates in `among`."""
    queue_is_set = queue is not _NOT_SET
    return GraphDecorator(
        name,
        version=version,
        execution=execution,
        queue=Queue.DEFAULT if isinstance(queue, _NotSetType) else queue,
        queue_is_set=queue_is_set,
        deadline=_declared_run_deadline('perennial.graph', deadline),
        retention=_NOT_SET if retention is None else retention,
        check_inputs=check_inputs,
        signals=signals,
        published=published,
        end_hooks=end_hooks,
        run_limit=run_limit,
        other_targets=other_targets,
    )


# --- Schedules and the registry


class DailyPatternDocument(TypedDict):
    kind: Literal['daily']
    time: str


class IntervalPatternDocument(TypedDict):
    kind: Literal['interval']
    every: str


class HourlyPatternDocument(TypedDict):
    kind: Literal['hourly']
    minute: int
    second: int


class WeeklyPatternDocument(TypedDict):
    kind: Literal['weekly']
    weekdays: list[str]
    time: str


class MonthlyPatternDocument(TypedDict):
    kind: Literal['monthly']
    day_of_month: int
    time: str


type SchedulePatternDocument = (
    DailyPatternDocument
    | IntervalPatternDocument
    | HourlyPatternDocument
    | WeeklyPatternDocument
    | MonthlyPatternDocument
    | str
)
"""The pattern as the core reads it: one document per pattern kind, or the text of a cron expression."""


@final
class SchedulePattern:
    """When a schedule fires, in its IANA time zone."""

    __slots__ = ('_document', '_text_for_core')
    _document: SchedulePatternDocument
    _text_for_core: str

    def __init__(self, document: SchedulePatternDocument, text_for_core: str) -> None:
        self._document = document
        self._text_for_core = text_for_core

    @staticmethod
    def daily(*, hour: int, minute: int) -> SchedulePattern:
        """Daily at `hour` (0 to 23) and `minute` (0 to 59)."""
        doc: DailyPatternDocument = {'kind': 'daily', 'time': f'{hour:02d}:{minute:02d}:00'}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def interval(every: timedelta) -> SchedulePattern:
        """Every `every` (>= 1 s, no maximum), from the first registration or the last change of the pattern."""
        iso = _format_iso_interval(every)
        doc: IntervalPatternDocument = {'kind': 'interval', 'every': iso}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def hourly(*, minute: int, second: int = 0) -> SchedulePattern:
        """Hourly at `minute` (0 to 59) and `second` (0 to 59)."""
        doc: HourlyPatternDocument = {'kind': 'hourly', 'minute': minute, 'second': second}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def weekly(*, days: frozenset[Weekday], hour: int, minute: int) -> SchedulePattern:
        """Weekly on `days` (at least one) at `hour` (0 to 23) and `minute` (0 to 59)."""
        ordered = sorted(days, key=lambda d: _WEEKDAY_ORDER[d])
        doc: WeeklyPatternDocument = {
            'kind': 'weekly',
            'weekdays': [d.value.lower() for d in ordered],
            'time': f'{hour:02d}:{minute:02d}:00',
        }
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def monthly(*, day: int, hour: int, minute: int) -> SchedulePattern:
        """Monthly on `day` (1 to 31; a shorter month has no run on it) at `hour` (0 to 23) and `minute` (0 to 59)."""
        doc: MonthlyPatternDocument = {'kind': 'monthly', 'day_of_month': day, 'time': f'{hour:02d}:{minute:02d}:00'}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def cron(expression: str) -> SchedulePattern:
        """Five-field cron (at most 255 bytes)."""
        return SchedulePattern(expression, expression)

    def fire_times(
        self, timezone: ZoneInfo, start: datetime, end: datetime, limit: int
    ) -> Ok[list[datetime]] | Err[InvalidCall[FireTimesInvalid]]:
        """Fire times in `[start, end)`, at most `limit` (1 to 10,000). Pure."""
        zone_key = zone_key_of(timezone)
        if zone_key is None or has_lone_surrogate(zone_key):
            return _invalid_fire_times(
                InvalidCallCode.TIME_ZONE_MISSING,
                'timezone',
                f'the time zone {timezone!r} has no IANA name; pass a ZoneInfo such as ZoneInfo("UTC")',
            )
        start_us = _epoch_micros_of('start', start)
        if isinstance(start_us, Err):
            return start_us
        end_us = _epoch_micros_of('end', end)
        if isinstance(end_us, Err):
            return end_us
        from perennial.core.client_checks.bounds import WIRE_COUNT_MAXIMUM

        if not 0 <= limit <= WIRE_COUNT_MAXIMUM:
            return _invalid_fire_times(
                InvalidCallCode.COUNT_OUT_OF_RANGE, 'limit', f'fire_times limit {limit} is outside 0 to {WIRE_COUNT_MAXIMUM}'
            )
        if has_lone_surrogate(self._text_for_core):
            return _invalid_fire_times(
                InvalidCallCode.TEXT_FORM_MALFORMED,
                'pattern',
                'the pattern has a character that UTF-8 cannot encode (a lone surrogate)',
            )
        try:
            times_us = _core.schedule_fire_times(self._text_for_core, zone_key, start_us.value, end_us.value, limit)
        except ValueError as err:
            code_text, _, detail = str(err).partition('|')
            code = _fire_times_code_of(code_text)
            return _invalid_fire_times(code, _field_of_fire_times_code(code), detail)
        from datetime import timezone as _tz

        utc_epoch = datetime(1970, 1, 1, tzinfo=_tz.utc)
        return Ok([utc_epoch + timedelta(microseconds=us) for us in times_us])


@final
class Schedule:
    """A schedule owned by code, registered from the `ScheduleSet` of `Definitions.schedules`. `catch_up` 1 to 2,147,483,647; `retention`
    none: the target's; `priority` and `start_within` are for a task target only.
    """

    __slots__ = (
        '_name',
        '_target',
        '_input',
        '_pattern',
        '_timezone',
        '_catch_up',
        '_retention',
        '_priority',
        '_start_within',
        '_site',
    )
    _name: str
    _target: Task[Any, Any, Any] | WorkflowDefinition
    _input: object
    _pattern: SchedulePattern
    _timezone: ZoneInfo
    _catch_up: int
    _retention: Retention | None
    _priority: int | None
    _start_within: timedelta | None
    _site: SourceSite | None

    @overload
    def __init__[In, T, E](
        self,
        name: str,
        target: Task[In, T, E],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        retention: Retention | None = None,
        priority: int | None = None,
        start_within: timedelta | None = None,
    ) -> None: ...

    @overload
    def __init__[In, T, E](
        self,
        name: str,
        target: DurableFunction[In, T, E],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        retention: Retention | None = None,
    ) -> None: ...

    @overload
    def __init__[In, T](
        self,
        name: str,
        target: Graph[In, T],
        input: In,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        retention: Retention | None = None,
    ) -> None: ...

    def __init__(
        self,
        name: str,
        target: Task[Any, Any, Any] | WorkflowDefinition,
        # SAFETY: the input is any value that the codec of the target encodes; the codec refuses what it cannot encode.
        input: object,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        retention: Retention | None = None,
        priority: int | None = None,
        start_within: timedelta | None = None,
    ) -> None:
        if zone_key_of(timezone) is None:
            raise PerennialDefect(
                'Schedule', f'timezone is {timezone!r}, which has no IANA name; pass a ZoneInfo such as ZoneInfo("UTC")'
            )
        self._name = name
        self._target = target
        self._input = input
        self._pattern = pattern
        self._timezone = timezone
        self._catch_up = catch_up
        self._retention = retention
        self._priority = priority
        self._start_within = start_within
        self._site = caller_site()


@final
class ScheduleSet:
    """The code schedules that one service owns, under a name of its own (`name`: 1 to 255 bytes; at most 10,000
    schedules). A worker that starts writes the schedules of its set, and deletes the schedules of the same set that the
    set lists no more. It never touches a schedule of another set. `ScheduleSet(name, ())` removes every schedule of the
    set. A schedule name belongs to one set: a worker whose set lists a name of another set does not start
    (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`)."""

    __slots__ = ('_name', '_schedules', '_site')
    _name: str
    _schedules: tuple[Schedule, ...]
    _site: SourceSite | None

    def __init__(self, name: str, schedules: tuple[Schedule, ...]) -> None:
        self._name = name
        self._schedules = tuple(schedules)
        self._site = caller_site()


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
    and `incident_records` are whole days, 1 to 1,825 (`perennial check` refuses a part of a day); `batches_at_once` 0 to 10,000.
    """

    __slots__ = (
        '_stored_value_limit',
        '_repeat_records',
        '_worker_snapshots',
        '_incident_records',
        '_batches_at_once',
        '_lock_entries_for_other_apps',
        '_suspected_tasks',
        '_cluster_cap',
        '_site',
    )
    _stored_value_limit: StoredValueLimit
    _repeat_records: timedelta
    _worker_snapshots: timedelta
    _incident_records: timedelta
    _batches_at_once: int
    _lock_entries_for_other_apps: int
    _suspected_tasks: SuspectedTasks
    _cluster_cap: Cap
    _site: SourceSite | None

    def __init__(
        self,
        *,
        stored_value_limit: StoredValueLimit = _DEFAULT_STORED_VALUE_LIMIT,
        repeat_records: timedelta = _defaults.CLUSTER_REPEAT_RECORDS,
        worker_snapshots: timedelta = _defaults.CLUSTER_WORKER_SNAPSHOTS,
        incident_records: timedelta = _defaults.CLUSTER_INCIDENT_RECORDS,
        batches_at_once: int = _defaults.CLUSTER_BATCHES_AT_ONCE,
        lock_entries_for_other_apps: int = _defaults.CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS,
        suspected_tasks: SuspectedTasks = SuspectedTasks.TEST_ALONE,
        cluster_cap: Cap = Cap.UNLIMITED,
    ) -> None:
        self._stored_value_limit = stored_value_limit
        self._repeat_records = repeat_records
        self._worker_snapshots = worker_snapshots
        self._incident_records = incident_records
        self._batches_at_once = batches_at_once
        self._lock_entries_for_other_apps = lock_entries_for_other_apps
        self._suspected_tasks = suspected_tasks
        self._cluster_cap = cluster_cap
        self._site = caller_site()


_DEFAULT_CLUSTER: Final[Cluster] = Cluster()
_DEFAULT_CLUSTER._site = None


# SAFETY: a program without a type checker can put any object into the lists of `Definitions`; the function reads only its class and its name.
def _require_listed(parameter: str, listed: tuple[object, ...], classes: tuple[type, ...]) -> None:
    """Raises `PerennialDefect` for the first object of `listed` that is no instance of `classes`."""
    for place, definition in enumerate(listed):
        if isinstance(definition, classes):
            continue
        name = getattr(definition, 'name', None) or getattr(definition, '__name__', None) or repr(definition)
        kinds = ' or '.join(kind.__name__ for kind in classes)
        raise PerennialDefect(
            'Definitions', f'{parameter}[{place}] is {name!r}, of the type {type(definition).__name__}; `{parameter}` takes {kinds}'
        )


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

    __slots__ = ('_tasks', '_workflows', '_schedules', '_default_retention', '_cluster', '_site')
    _tasks: tuple[AnyTask, ...]
    _workflows: tuple[AnyWorkflow, ...]
    _schedules: ScheduleSet | None
    _default_retention: Retention | _BuiltInDefaultRetention
    _cluster: Cluster
    _site: SourceSite | None

    def __init__(
        self,
        *,
        tasks: tuple[AnyTask, ...] = (),
        workflows: tuple[AnyWorkflow, ...] = (),
        schedules: ScheduleSet | None = None,
        default_retention: Retention | _NotSetType = _NOT_SET,
        cluster: Cluster = _DEFAULT_CLUSTER,
    ) -> None:
        self._tasks = tuple(tasks)
        self._workflows = tuple(workflows)
        _require_listed('tasks', self._tasks, (Task, DatabaseStepTask))
        _require_listed('workflows', self._workflows, (DurableFunction, Graph))
        self._schedules = schedules
        self._cluster = cluster
        self._site = caller_site()
        self._default_retention = (
            _BuiltInDefaultRetention() if isinstance(default_retention, _NotSetType) else default_retention
        )


def code_schedules_of(definitions: Definitions) -> tuple[Schedule, ...]:
    """The schedules of the schedule set of `definitions`; none for definitions with no set. Pure."""
    schedule_set = definitions._schedules
    return () if schedule_set is None else schedule_set._schedules


def default_retention_of(definitions: Definitions) -> Retention:
    """The retention of a definition of `definitions` that names none: their `default_retention`, else 7 days."""
    declared = definitions._default_retention
    return declared if isinstance(declared, Retention) else declared._retention


__all__ = [
    'AnyPublishedValue',
    'AnySignal',
    'AnyTask',
    'AnyWorkflow',
    'Cap',
    'Cluster',
    'DatabaseStepTask',
    'DatabaseStepTaskDecorator',
    'EveryAttempt',
    'FirstAttempt',
    'StartBy',
    'Definitions',
    'DurableFunction',
    'DurableFunctionDecorator',
    'EndHook',
    'EndRequest',
    'Execution',
    'ExecutionKind',
    'Graph',
    'GraphDecorator',
    'KeyedRunLimit',
    'MatchKey',
    'OnStopRequest',
    'Once',
    'Patch',
    'PublishedValue',
    'Queue',
    'Retention',
    'Retry',
    'RunLimit',
    'SUPPORTED_EXECUTION_KINDS',
    'Schedule',
    'SchedulePattern',
    'ScheduleSet',
    'Signal',
    'Task',
    'TaskDecorator',
    'Weekday',
    'WhenFull',
    'database_step_task',
    'durable_function',
    'Error',
    'graph',
    'signal',
    'task',
]
