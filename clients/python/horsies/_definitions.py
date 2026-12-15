"""Task, workflow, signal, limit, and schedule definitions for the horsies Python client."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, ClassVar, Final, Never, Self, cast, final, overload
from zoneinfo import ZoneInfo

import horsies._core as _core
from horsies._catalog.catalog import (
    ExecutionKind as ExecutionKind,
    Weekday as Weekday,
    WhenFull as WhenFull,
)
from horsies._results import (
    CallName,
    HorsiesDefect,
    InvalidCall,
    KeyConflict,
    Ok,
    OutcomeUnknown,
    RefusalCode,
    RefusalSubject,
    RunLimitFull,
    TaskResult,
)
from horsies._runs import (
    BuiltInCode,
    Sent,
    Started,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
    WorkflowRunRef,
)
from horsies.core.codec import (
    ERROR_CODE_ATTR,
    SIGNAL_BUFFER_LIMIT_ATTR,
    SIGNAL_NAME_ATTR,
    extract_callable_types,
    extract_error_classes,
)

if TYPE_CHECKING:
    from horsies._app import AsyncCallerTransaction
    from horsies._blocking import CallerTransaction
    from horsies._context import (
        AsyncAttempt,
        AsyncWorkflowContext,
        Attempt,
        EndRequested,
        GraphBuilder,
        GraphEnd,
        SignalReceived,
        WorkflowContext,
        WorkflowResult,
        _SignalArrival,
    )

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)
_WEEKDAY_ORDER: Final[dict[Weekday, int]] = {
    Weekday.MONDAY: 0,
    Weekday.TUESDAY: 1,
    Weekday.WEDNESDAY: 2,
    Weekday.THURSDAY: 3,
    Weekday.FRIDAY: 4,
    Weekday.SATURDAY: 5,
    Weekday.SUNDAY: 6,
}


def _to_epoch_micros(dt: datetime) -> int | None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        return None
    delta = dt.astimezone(timezone.utc) - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _invalid_parse(code_text: str, field: str, call: CallName, detail: str) -> InvalidCall:
    try:
        code = RefusalCode(code_text)
    except ValueError:
        code = RefusalCode.TEXT_FORM_MALFORMED
    return InvalidCall(
        code=cast('Any', code),
        field=field,
        subject=RefusalSubject(call=call, target=None),
        detail=detail,
    )


def _format_iso_interval(every: timedelta) -> str:
    if every.microseconds != 0:
        return ''
    total = every.days * 86_400 + every.seconds
    if total <= 0:
        return ''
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


@final
class Cap:
    """Concurrency cap on concurrently claimed or running work: `Cap.UNLIMITED` or `Cap.at_most(limit)` (`limit >= 1`)."""

    __slots__ = ('_limit',)
    _limit: int | None
    UNLIMITED: ClassVar[Cap]

    def __init__(self, _limit: int | None) -> None:
        self._limit = _limit

    @staticmethod
    def at_most(limit: int) -> Cap:
        """At most `limit` (>= 1) attempts claimed or running at once."""
        return Cap(limit)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Cap) and self._limit == other._limit

    def __hash__(self) -> int:
        return hash(('Cap', self._limit))

    def __repr__(self) -> str:
        return 'Cap.UNLIMITED' if self._limit is None else f'Cap.at_most({self._limit!r})'


Cap.UNLIMITED = Cap(None)


@final
class Queue:
    """A queue where runs wait to be claimed. `priority` 1 is the highest (1 to 100)."""

    __slots__ = ('_name', '_priority', '_cap')
    _name: str
    _priority: int
    _cap: Cap

    def __init__(self, name: str, *, priority: int, cap: Cap = Cap.UNLIMITED) -> None:
        """`cap`: maximum task attempts and workflow wake-ups of this queue claimed or running at once (`Cap.UNLIMITED` by default)."""
        self._name = name
        self._priority = priority
        self._cap = cap

    @property
    def name(self) -> str:
        return self._name

    def __repr__(self) -> str:
        return f'Queue({self._name!r}, priority={self._priority!r}, cap={self._cap!r})'


@final
class Retention:
    """How long the record of an ended run is kept: whole days, or forever."""

    __slots__ = ('_days',)
    _days: int | None

    def __init__(self, _days: int | None) -> None:
        self._days = _days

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


@final
class AsyncBody:
    """Type marker for `async def` task and durable function bodies."""


@final
class BlockingBody:
    """Type marker for blocking `def` task and durable function bodies."""


class OnStopRequest(Enum):
    """What an isolated task does at a stop request: killed after `cancel_grace`, or left to the body."""

    KILL_AFTER_GRACE = 'KILL_AFTER_GRACE'
    LEAVE_TO_BODY = 'LEAVE_TO_BODY'


SUPPORTED_EXECUTION_KINDS: Final[frozenset[ExecutionKind]] = frozenset(
    {ExecutionKind.ISOLATED, ExecutionKind.SHARED_ASYNC, ExecutionKind.SHARED_THREAD}
)
"""Execution modes supported by this client (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`)."""


@final
class Execution[B]:
    """Where and how runs execute: their `queue` and the mode of the seat (one concurrent async task slot or thread
    in a worker child process) that runs them. Required on every task and workflow; `B` checks the body form."""

    __slots__ = ('_queue', '_kind', '_cancel_grace', '_on_stop_request')
    _queue: Queue
    _kind: ExecutionKind
    _cancel_grace: timedelta | None
    _on_stop_request: OnStopRequest | None

    def __init__(
        self,
        queue: Queue,
        kind: ExecutionKind,
        *,
        cancel_grace: timedelta | None = None,
        on_stop_request: OnStopRequest | None = None,
    ) -> None:
        self._queue = queue
        self._kind = kind
        self._cancel_grace = cancel_grace
        self._on_stop_request = on_stop_request

    @staticmethod
    def shared_async(queue: Queue, *, cancel_grace: timedelta) -> Execution[AsyncBody]:
        """Async seat in a shared child process. `cancel_grace`: time after a stop request before the child drains (> 0, no maximum)."""
        return Execution(queue, ExecutionKind.SHARED_ASYNC, cancel_grace=cancel_grace)

    @staticmethod
    def shared_thread(queue: Queue) -> Execution[BlockingBody]:
        """Thread seat in a shared child process (`def` body). A thread cannot be cancelled: it takes no `cancel_grace`; the worker's `SharedThreadProcesses.max_drain_time` bounds the drain."""
        return Execution(queue, ExecutionKind.SHARED_THREAD)

    @staticmethod
    def isolated(
        queue: Queue, *, cancel_grace: timedelta, on_stop_request: OnStopRequest
    ) -> Execution[AsyncBody | BlockingBody]:
        """Alone in its own child process (`def` or `async def`). `cancel_grace` (> 0, no maximum) applies when `KILL_AFTER_GRACE` is set."""
        return Execution(queue, ExecutionKind.ISOLATED, cancel_grace=cancel_grace, on_stop_request=on_stop_request)

    @property
    def queue(self) -> Queue:
        return self._queue

    @property
    def kind(self) -> ExecutionKind:
        return self._kind

    def _accepts(self, body: B) -> None:
        _ = body


@final
class WorkflowExecution[B]:
    """Where the wake-ups of a workflow (durable function or graph) run: their `queue` and the mode of the seat."""

    __slots__ = ('_queue', '_kind')
    _queue: Queue
    _kind: ExecutionKind

    def __init__(self, queue: Queue, kind: ExecutionKind) -> None:
        self._queue = queue
        self._kind = kind

    @staticmethod
    def shared_async(queue: Queue) -> WorkflowExecution[AsyncBody]:
        return WorkflowExecution(queue, ExecutionKind.SHARED_ASYNC)

    @staticmethod
    def shared_thread(queue: Queue) -> WorkflowExecution[BlockingBody]:
        return WorkflowExecution(queue, ExecutionKind.SHARED_THREAD)

    @staticmethod
    def isolated(queue: Queue) -> WorkflowExecution[AsyncBody | BlockingBody]:
        return WorkflowExecution(queue, ExecutionKind.ISOLATED)

    @property
    def queue(self) -> Queue:
        return self._queue

    @property
    def kind(self) -> ExecutionKind:
        return self._kind

    def _accepts(self, body: B) -> None:
        _ = body


@final
class Retry:
    """Retry policy: which failures start a new attempt, max attempts (2 to 32,767), and retry delay (>= 1 s floor)."""

    __slots__ = ('_kind', '_max_attempts', '_base', '_max_delay', '_delay', '_jitter_pct', '_on')
    _kind: str
    _max_attempts: int
    _base: timedelta | None
    _max_delay: timedelta | None
    _delay: timedelta | None
    _jitter_pct: int
    _on: tuple[type | BuiltInCode, ...]

    def __init__(
        self,
        *,
        kind: str,
        max_attempts: int = 1,
        base: timedelta | None = None,
        max_delay: timedelta | None = None,
        delay: timedelta | None = None,
        jitter_pct: int = 0,
        on: tuple[type | BuiltInCode, ...] = (),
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
        on: tuple[type | BuiltInCode, ...],
    ) -> Retry:
        """`max_attempts` 2 to 32,767 counts all attempts; delay before attempt n is `min(base * 2^(n-2), max_delay)` perturbed symmetrically by up to `±jitter_pct%`."""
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
        on: tuple[type | BuiltInCode, ...],
        jitter_pct: int = 0,
    ) -> Retry:
        """`max_attempts` 2 to 32,767 counts all attempts; constant `delay` (>= 1 s floor) perturbed symmetrically by up to `±jitter_pct%`."""
        return Retry(
            kind='FIXED',
            max_attempts=max_attempts,
            delay=delay,
            jitter_pct=jitter_pct,
            on=on,
        )

    @staticmethod
    def none() -> Retry:
        """No retry: the first failed attempt ends the task run."""
        return Retry(kind='NONE')


@final
class Deadline:
    """Latest time at which an attempt of a task run may begin (`timedelta` from due time, or aware `datetime`)."""

    __slots__ = ('_scope', '_start_by')
    _scope: str
    _start_by: timedelta | datetime

    def __init__(self, scope: str, start_by: timedelta | datetime) -> None:
        self._scope = scope
        self._start_by = start_by

    @staticmethod
    def first_attempt(start_by: timedelta | datetime) -> Deadline:
        """Only the first attempt must begin by then; retries may begin later."""
        return Deadline('FIRST_ATTEMPT', start_by)

    @staticmethod
    def every_attempt(start_by: timedelta | datetime) -> Deadline:
        """Every attempt, including retries, must begin by then."""
        return Deadline('EVERY_ATTEMPT', start_by)


@final
class Once:
    """Idempotency key for one send, start, or rerun."""

    __slots__ = ('_key', '_keep')
    _key: str
    _keep: timedelta | None

    def __init__(self, key: str, *, keep: timedelta) -> None:
        self._key = key
        self._keep = keep

    @staticmethod
    def forever(key: str) -> Once:
        """Keeps the idempotency key indefinitely after the run ends (no expiration)."""
        inst = object.__new__(Once)
        inst._key = key
        inst._keep = None
        return inst


class AnyPublishedValue:
    """Base of every published value declaration (for `published=` lists)."""

    __slots__ = ('_name', '_value_type')
    _name: str
    _value_type: object

    def __init__(self, name: str, value_type: object) -> None:
        self._name = name
        self._value_type = value_type

    @property
    def name(self) -> str:
        return self._name


@final
class PublishedValue[V](AnyPublishedValue):
    """Named value published by a task attempt or durable function; readers see the latest published value."""

    __slots__ = ()

    def __init__(self, name: str, value_type: type[V]) -> None:
        super().__init__(name, value_type)

    def _value(self, value: V) -> V:
        return value


@final
class KeyedRunLimit:
    """A run limit applied per key (computed from input by `per_key`, or keyed by creating run via `per_creating_run`)."""

    __slots__ = ('_limit', '_scope', '_field', '_key_fn')
    _limit: RunLimit
    _scope: str
    _field: str | None
    _key_fn: Callable[[Any], str | int] | None

    def __init__(
        self,
        limit: RunLimit,
        *,
        scope: str,
        field: str | None = None,
        key_fn: Callable[[Any], str | int] | None = None,
    ) -> None:
        self._limit = limit
        self._scope = scope
        self._field = field
        self._key_fn = key_fn


@final
class RunLimit:
    """Bound on open runs naming this limit."""

    __slots__ = ('_name', '_initial_max_open', '_when_full', '_place_reuse_delay')
    _name: str
    _initial_max_open: int
    _when_full: WhenFull
    _place_reuse_delay: timedelta | None

    def __init__(
        self,
        name: str,
        *,
        initial_max_open: int,
        when_full: WhenFull,
        place_reuse_delay: timedelta | None = None,
    ) -> None:
        self._name = name
        self._initial_max_open = initial_max_open
        self._when_full = when_full
        self._place_reuse_delay = place_reuse_delay

    def per_key[In](self, key: Callable[[In], str | int], *, field: str) -> KeyedRunLimit:
        """Applies per key computed from the run's input."""
        return KeyedRunLimit(self, scope='INPUT_FIELD', field=field, key_fn=key)

    def per_creating_run(self) -> KeyedRunLimit:
        """Applies per creating run (step, child, hook, or recorded call)."""
        return KeyedRunLimit(self, scope='CREATING_RUN')


# --- Signals and the end request


class AnySignal:
    """Base of every signal class (for `signals=` lists)."""


class Signal[R = Never](AnySignal):
    """Base of a signal payload dataclass."""

    @classmethod
    def arrival(cls, *, match_key: str | None = None) -> _SignalArrival[SignalReceived[Self]]:
        """Wait member for the next signal of this class."""
        from horsies._context import _SignalArrival

        return _SignalArrival(signal_cls=cls, match_key=match_key, is_end_request=False)

    def _reply(self, reply: R) -> R:
        return reply


def signal[S: AnySignal](name: str, *, buffer_limit: int) -> Callable[[type[S]], type[S]]:
    """Declares a signal name and its buffer limit (1 to 10,000)."""

    def _decorate(cls: type[S]) -> type[S]:
        setattr(cls, SIGNAL_NAME_ATTR, name)
        setattr(cls, SIGNAL_BUFFER_LIMIT_ATTR, buffer_limit)
        return cls

    return _decorate


@final
class EndRequest:
    """Built-in end request for durable function runs (`app.request_end`)."""

    @staticmethod
    def arrival() -> _SignalArrival[EndRequested]:
        from horsies._context import _SignalArrival

        return _SignalArrival(signal_cls=None, match_key=None, is_end_request=True)


@final
class Patch:
    """Named code change in a durable function."""

    __slots__ = ('_name',)
    _name: str

    def __init__(self, name: str) -> None:
        self._name = name

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Patch) and self._name == other._name

    def __hash__(self) -> int:
        return hash(('Patch', self._name))

    def __repr__(self) -> str:
        return f'Patch({self._name!r})'


def error[C](code: str) -> Callable[[type[C]], type[C]]:
    """Declares a task or workflow error dataclass: `code` (`A-Z`, `0-9`, `_`; 1 to 64 bytes) and payload fields."""

    def _decorate(cls: type[C]) -> type[C]:
        setattr(cls, ERROR_CODE_ATTR, code)
        return cls

    return _decorate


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


@final
class Task[In, T, E](AnyTask):
    """A task with input `In`, output `T`, and declared error union `E`."""

    __slots__ = (
        '_body',
        '_execution',
        '_timeout',
        '_retry',
        '_retention',
        '_published',
        '_run_limit',
        '_input_type',
        '_ok_type',
        '_err_type',
        '_error_map',
        '_is_async',
    )
    _body: Callable[..., Any]
    _execution: Execution[Any]
    _timeout: timedelta
    _retry: Retry
    _retention: Retention
    _published: tuple[AnyPublishedValue, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _input_type: object
    _ok_type: object
    _err_type: object
    _error_map: dict[str, type]
    _is_async: bool

    def __init__(
        self,
        *,
        name: str,
        body: Callable[..., Any],
        execution: Execution[Any],
        timeout: timedelta,
        retry: Retry,
        retention: Retention,
        published: tuple[AnyPublishedValue, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
    ) -> None:
        super().__init__(name)
        self._body = body
        self._execution = execution
        self._timeout = timeout
        self._retry = retry
        self._retention = retention
        self._published = tuple(published)
        self._run_limit = run_limit
        in_tp, ok_tp, err_tp, is_async = extract_callable_types(body)
        self._input_type = in_tp
        self._ok_type = ok_tp
        self._err_type = err_tp
        self._error_map = extract_error_classes(err_tp)
        self._is_async = is_async

    def ref(self, id: TaskRunId) -> TaskRunRef[In, T, E]:
        return TaskRunRef(id, self._name, self)

    def parse_lost_send(
        self, text: str
    ) -> Ok[OutcomeUnknown[Sent[TaskRunRef[In, T, E]], KeyConflict | RunLimitFull]] | InvalidCall:
        """Parses a stored `OutcomeUnknown.to_text()` of a send of this task, typed for `app.repeat`."""
        try:
            subtag = _core.lost_call_subtag(text)
        except ValueError as err:
            code_text, _, detail = str(err).partition('|')
            return _invalid_parse(code_text, 'text', CallName.PARSE, detail or str(err))
        if subtag != 'TASK_SEND':
            return _invalid_parse(
                RefusalCode.TEXT_OF_ANOTHER_KIND.value,
                'text',
                CallName.PARSE,
                f'expected TASK_SEND lost call, got {subtag}',
            )
        task_self = self

        def _decode_sent(raw: object) -> Sent[TaskRunRef[In, T, E]]:
            from horsies.core.wire_conv import decode_repeat_task_send

            return cast('Sent[TaskRunRef[In, T, E]]', decode_repeat_task_send(raw, task_self))

        return Ok(
            cast(
                'OutcomeUnknown[Sent[TaskRunRef[In, T, E]], KeyConflict | RunLimitFull]',
                OutcomeUnknown(
                    new_runs=(),
                    text=text,
                    subject=RefusalSubject(call=CallName.SEND, target=None),
                    detail='parsed lost task send',
                    decoder=_decode_sent,
                ),
            )
        )

    def _types(self, input: In) -> tuple[In, T, E]:
        _ = input
        raise HorsiesDefect('Task._types', 'type-check marker only')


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


class Workflow[In, T, E](AnyWorkflow):
    """A workflow (graph or durable function); both share `WorkflowRunRef`."""

    __slots__ = (
        '_execution',
        '_deadline',
        '_retention',
        '_signals',
        '_published',
        '_end_hooks',
        '_run_limit',
        '_waits_on',
        '_input_type',
        '_ok_type',
        '_err_type',
        '_error_map',
    )
    _execution: WorkflowExecution[Any]
    _deadline: timedelta | None
    _retention: Retention
    _signals: tuple[type[AnySignal], ...]
    _published: tuple[AnyPublishedValue, ...]
    _end_hooks: tuple[EndHook, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _waits_on: tuple[AnyTask | AnyWorkflow, ...]
    _input_type: object
    _ok_type: object
    _err_type: object
    _error_map: dict[str, type]

    def __init__(
        self,
        *,
        name: str,
        version: int,
        execution: WorkflowExecution[Any],
        deadline: timedelta | None,
        retention: Retention,
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        waits_on: tuple[AnyTask | AnyWorkflow, ...],
        input_type: object,
        ok_type: object,
        err_type: object,
    ) -> None:
        super().__init__(name, version)
        self._execution = execution
        self._deadline = deadline
        self._retention = retention
        self._signals = tuple(signals)
        self._published = tuple(published)
        self._end_hooks = tuple(end_hooks)
        self._run_limit = run_limit
        self._waits_on = tuple(waits_on)
        self._input_type = input_type
        self._ok_type = ok_type
        self._err_type = err_type
        self._error_map = extract_error_classes(err_type)

    def ref(self, id: WorkflowRunId) -> WorkflowRunRef[In, T, E]:
        return WorkflowRunRef(id, self._name, self._version, self)

    def parse_lost_start(
        self, text: str
    ) -> Ok[OutcomeUnknown[Started[WorkflowRunRef[In, T, E]], KeyConflict | RunLimitFull]] | InvalidCall:
        """Parses a stored `OutcomeUnknown.to_text()` of a start of this workflow, typed for `app.repeat`."""
        try:
            subtag = _core.lost_call_subtag(text)
        except ValueError as err:
            code_text, _, detail = str(err).partition('|')
            return _invalid_parse(code_text, 'text', CallName.PARSE, detail or str(err))
        if subtag != 'WORKFLOW_START':
            return _invalid_parse(
                RefusalCode.TEXT_OF_ANOTHER_KIND.value,
                'text',
                CallName.PARSE,
                f'expected WORKFLOW_START lost call, got {subtag}',
            )
        wf_self = self

        def _decode_started(raw: object) -> Started[WorkflowRunRef[In, T, E]]:
            from horsies.core.wire_conv import decode_repeat_workflow_start

            return cast('Started[WorkflowRunRef[In, T, E]]', decode_repeat_workflow_start(raw, wf_self))

        return Ok(
            cast(
                'OutcomeUnknown[Started[WorkflowRunRef[In, T, E]], KeyConflict | RunLimitFull]',
                OutcomeUnknown(
                    new_runs=(),
                    text=text,
                    subject=RefusalSubject(call=CallName.START, target=None),
                    detail='parsed lost workflow start',
                    decoder=_decode_started,
                ),
            )
        )

    def _types(self, input: In) -> tuple[In, T, E]:
        _ = input
        raise HorsiesDefect('Workflow._types', 'type-check marker only')


@final
class DurableFunction[In, T, E](Workflow[In, T, E]):
    """A durable function whose run suspends and resumes across wake-ups."""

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
        body: Callable[..., Any],
        execution: WorkflowExecution[Any],
        deadline: timedelta | None,
        retention: Retention,
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        patches: tuple[Patch, ...],
        max_steps_per_segment: int,
        waits_on: tuple[AnyTask | AnyWorkflow, ...],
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
            waits_on=waits_on,
            input_type=in_tp,
            ok_type=ok_tp,
            err_type=err_tp,
        )
        self._body = body
        self._patches = tuple(patches)
        self._max_steps_per_segment = max_steps_per_segment
        self._is_async = is_async


@final
class Graph[In, T](Workflow[In, T, Never]):
    """A graph of nodes built from the run's input at its first wake-up."""

    __slots__ = ('_builder', '_check_inputs')
    _builder: Callable[..., Any]
    _check_inputs: tuple[In, ...]

    def __init__(
        self,
        *,
        name: str,
        version: int,
        builder: Callable[..., Any],
        execution: WorkflowExecution[Any],
        deadline: timedelta | None,
        retention: Retention,
        check_inputs: tuple[In, ...],
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        waits_on: tuple[AnyTask | AnyWorkflow, ...],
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
            waits_on=waits_on,
            input_type=in_tp,
            ok_type=ok_tp,
            err_type=Never,
        )
        self._builder = builder
        self._check_inputs = tuple(check_inputs)


@final
class EndHook:
    """A task or workflow started when a workflow run or step ends."""

    __slots__ = ('_kind', '_target', '_deadline')
    _kind: str
    _target: AnyTask | AnyWorkflow
    _deadline: timedelta | None

    def __init__(self, kind: str, target: AnyTask | AnyWorkflow, deadline: timedelta | None = None) -> None:
        self._kind = kind
        self._target = target
        self._deadline = deadline

    @staticmethod
    def task[In, T, E](target: Task[In, T, E], *, deadline: timedelta | None = None) -> EndHook:
        """Task end-hook target. `deadline`: `None` (no deadline) or a positive duration."""
        return EndHook('TASK', target, deadline)

    @staticmethod
    def workflow[In, T, E](target: Workflow[In, T, E]) -> EndHook:
        """Workflow end-hook target (bounded by its own workflow deadline; takes no hook deadline)."""
        return EndHook('WORKFLOW_VERSION', target, None)


@final
class TaskDecorator[B]:
    """Decorator returned by `@horsies.task(...)`; accepts a body matching execution mode `B`."""

    __slots__ = ('_name', '_execution', '_timeout', '_retry', '_retention', '_published', '_run_limit')
    _name: str
    _execution: Execution[B]
    _timeout: timedelta
    _retry: Retry
    _retention: Retention
    _published: tuple[AnyPublishedValue, ...]
    _run_limit: RunLimit | KeyedRunLimit | None

    def __init__(
        self,
        name: str,
        *,
        execution: Execution[B],
        timeout: timedelta,
        retry: Retry,
        retention: Retention,
        published: tuple[AnyPublishedValue, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
    ) -> None:
        self._name = name
        self._execution = execution
        self._timeout = timeout
        self._retry = retry
        self._retention = retention
        self._published = published
        self._run_limit = run_limit

    @overload
    def __call__[In, T, E](
        self: TaskDecorator[AsyncBody], body: Callable[[AsyncAttempt, In], Awaitable[TaskResult[T, E]]]
    ) -> Task[In, T, E]: ...

    @overload
    def __call__[In, T, E](
        self: TaskDecorator[BlockingBody], body: Callable[[Attempt, In], TaskResult[T, E]]
    ) -> Task[In, T, E]: ...

    def __call__(self, body: Callable[..., Any]) -> Task[Any, Any, Any]:
        return Task(
            name=self._name,
            body=body,
            execution=self._execution,
            timeout=self._timeout,
            retry=self._retry,
            retention=self._retention,
            published=self._published,
            run_limit=self._run_limit,
        )

    def _accepts(self, body: B) -> None:
        _ = body


def task[B](
    name: str,
    *,
    execution: Execution[B],
    timeout: timedelta,
    retry: Retry,
    retention: Retention,
    published: tuple[AnyPublishedValue, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
) -> TaskDecorator[B]:
    """Declares a task."""
    return TaskDecorator(
        name,
        execution=execution,
        timeout=timeout,
        retry=retry,
        retention=retention,
        published=published,
        run_limit=run_limit,
    )


@final
class DurableFunctionDecorator[B]:
    __slots__ = (
        '_name',
        '_version',
        '_execution',
        '_deadline',
        '_retention',
        '_signals',
        '_published',
        '_end_hooks',
        '_run_limit',
        '_patches',
        '_max_steps_per_segment',
        '_waits_on',
    )
    _name: str
    _version: int
    _execution: WorkflowExecution[B]
    _deadline: timedelta | None
    _retention: Retention
    _signals: tuple[type[AnySignal], ...]
    _published: tuple[AnyPublishedValue, ...]
    _end_hooks: tuple[EndHook, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _patches: tuple[Patch, ...]
    _max_steps_per_segment: int
    _waits_on: tuple[AnyTask | AnyWorkflow, ...]

    def __init__(
        self,
        name: str,
        *,
        version: int,
        execution: WorkflowExecution[B],
        deadline: timedelta | None,
        retention: Retention,
        signals: tuple[type[AnySignal], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        patches: tuple[Patch, ...],
        max_steps_per_segment: int,
        waits_on: tuple[AnyTask | AnyWorkflow, ...],
    ) -> None:
        self._name = name
        self._version = version
        self._execution = execution
        self._deadline = deadline
        self._retention = retention
        self._signals = signals
        self._published = published
        self._end_hooks = end_hooks
        self._run_limit = run_limit
        self._patches = patches
        self._max_steps_per_segment = max_steps_per_segment
        self._waits_on = waits_on

    @overload
    def __call__[In, T, E](
        self: DurableFunctionDecorator[AsyncBody],
        body: Callable[[AsyncWorkflowContext, In], Awaitable[WorkflowResult[T, E]]],
    ) -> DurableFunction[In, T, E]: ...

    @overload
    def __call__[In, T, E](
        self: DurableFunctionDecorator[BlockingBody], body: Callable[[WorkflowContext, In], WorkflowResult[T, E]]
    ) -> DurableFunction[In, T, E]: ...

    def __call__(self, body: Callable[..., Any]) -> DurableFunction[Any, Any, Any]:
        return DurableFunction(
            name=self._name,
            version=self._version,
            body=body,
            execution=self._execution,
            deadline=self._deadline,
            retention=self._retention,
            signals=self._signals,
            published=self._published,
            end_hooks=self._end_hooks,
            run_limit=self._run_limit,
            patches=self._patches,
            max_steps_per_segment=self._max_steps_per_segment,
            waits_on=self._waits_on,
        )

    def _accepts(self, body: B) -> None:
        _ = body


@final
class DatabaseStepTask[In, T, E](AnyTask):
    """A task whose body runs inside the horsies database step transaction (`ctx.run_database_step`)."""

    __slots__ = (
        '_body',
        '_timeout',
        '_retry',
        '_input_type',
        '_ok_type',
        '_err_type',
        '_error_map',
        '_is_async',
    )
    _body: Callable[..., Any]
    _timeout: timedelta
    _retry: Retry | None
    _input_type: object
    _ok_type: object
    _err_type: object
    _error_map: dict[str, type]
    _is_async: bool

    def __init__(
        self,
        *,
        name: str,
        body: Callable[..., Any],
        timeout: timedelta,
        retry: Retry | None,
    ) -> None:
        super().__init__(name)
        self._body = body
        self._timeout = timeout
        self._retry = retry
        in_tp, ok_tp, err_tp, is_async = extract_callable_types(body)
        self._input_type = in_tp
        self._ok_type = ok_tp
        self._err_type = err_tp
        self._error_map = extract_error_classes(err_tp)
        self._is_async = is_async

    def _types(self, input: In) -> tuple[In, T, E]:
        _ = input
        raise HorsiesDefect('DatabaseStepTask._types', 'type-check marker only')


@final
class DatabaseStepTaskDecorator:
    __slots__ = ('_name', '_timeout', '_retry')
    _name: str
    _timeout: timedelta
    _retry: Retry | None

    def __init__(self, name: str, *, timeout: timedelta, retry: Retry | None) -> None:
        self._name = name
        self._timeout = timeout
        self._retry = retry

    @overload
    def __call__[In, T, E](
        self, body: Callable[[AsyncCallerTransaction, In], Awaitable[TaskResult[T, E]]]
    ) -> DatabaseStepTask[In, T, E]: ...

    @overload
    def __call__[In, T, E](
        self, body: Callable[[CallerTransaction, In], TaskResult[T, E]]
    ) -> DatabaseStepTask[In, T, E]: ...

    def __call__(self, body: Callable[..., Any]) -> DatabaseStepTask[Any, Any, Any]:
        return DatabaseStepTask(name=self._name, body=body, timeout=self._timeout, retry=self._retry)


def database_step_task(name: str, *, timeout: timedelta, retry: Retry | None = None) -> DatabaseStepTaskDecorator:
    """Declares a database step task."""
    return DatabaseStepTaskDecorator(name, timeout=timeout, retry=retry)


def durable_function[B](
    name: str,
    *,
    version: int,
    execution: WorkflowExecution[B],
    deadline: timedelta | None,
    retention: Retention,
    signals: tuple[type[AnySignal], ...] = (),
    published: tuple[AnyPublishedValue, ...] = (),
    end_hooks: tuple[EndHook, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
    patches: tuple[Patch, ...] = (),
    max_steps_per_segment: int = 1_000,
    waits_on: tuple[AnyTask | AnyWorkflow, ...] = (),
) -> DurableFunctionDecorator[B]:
    """Declares a durable function."""
    return DurableFunctionDecorator(
        name,
        version=version,
        execution=execution,
        deadline=deadline,
        retention=retention,
        signals=signals,
        published=published,
        end_hooks=end_hooks,
        run_limit=run_limit,
        patches=patches,
        max_steps_per_segment=max_steps_per_segment,
        waits_on=waits_on,
    )


@final
class GraphDecorator[In]:
    __slots__ = (
        '_name',
        '_version',
        '_execution',
        '_deadline',
        '_retention',
        '_check_inputs',
        '_signals',
        '_published',
        '_end_hooks',
        '_run_limit',
        '_waits_on',
    )
    _name: str
    _version: int
    _execution: WorkflowExecution[Any]
    _deadline: timedelta | None
    _retention: Retention
    _check_inputs: tuple[In, ...]
    _signals: tuple[type[Signal[Never]], ...]
    _published: tuple[AnyPublishedValue, ...]
    _end_hooks: tuple[EndHook, ...]
    _run_limit: RunLimit | KeyedRunLimit | None
    _waits_on: tuple[AnyTask | AnyWorkflow, ...]

    def __init__(
        self,
        name: str,
        *,
        version: int,
        execution: WorkflowExecution[Any],
        deadline: timedelta | None,
        retention: Retention,
        check_inputs: tuple[In, ...],
        signals: tuple[type[Signal[Never]], ...],
        published: tuple[AnyPublishedValue, ...],
        end_hooks: tuple[EndHook, ...],
        run_limit: RunLimit | KeyedRunLimit | None,
        waits_on: tuple[AnyTask | AnyWorkflow, ...],
    ) -> None:
        self._name = name
        self._version = version
        self._execution = execution
        self._deadline = deadline
        self._retention = retention
        self._check_inputs = check_inputs
        self._signals = signals
        self._published = published
        self._end_hooks = end_hooks
        self._run_limit = run_limit
        self._waits_on = waits_on

    def __call__[T](self, builder: Callable[[GraphBuilder, In], GraphEnd[T]]) -> Graph[In, T]:
        return Graph(
            name=self._name,
            version=self._version,
            builder=builder,
            execution=self._execution,
            deadline=self._deadline,
            retention=self._retention,
            check_inputs=self._check_inputs,
            signals=self._signals,
            published=self._published,
            end_hooks=self._end_hooks,
            run_limit=self._run_limit,
            waits_on=self._waits_on,
        )


def graph[In, B](
    name: str,
    *,
    version: int,
    execution: WorkflowExecution[B],
    deadline: timedelta | None,
    retention: Retention,
    check_inputs: tuple[In, *tuple[In, ...]],
    signals: tuple[type[Signal[Never]], ...] = (),
    published: tuple[AnyPublishedValue, ...] = (),
    end_hooks: tuple[EndHook, ...] = (),
    run_limit: RunLimit | KeyedRunLimit | None = None,
    waits_on: tuple[AnyTask | AnyWorkflow, ...] = (),
) -> GraphDecorator[In]:
    """Declares a graph."""
    return GraphDecorator(
        name,
        version=version,
        execution=execution,
        deadline=deadline,
        retention=retention,
        check_inputs=check_inputs,
        signals=signals,
        published=published,
        end_hooks=end_hooks,
        run_limit=run_limit,
        waits_on=waits_on,
    )


# --- Schedules and the registry


@final
class SchedulePattern:
    """When a schedule fires, evaluated in its IANA time zone."""

    __slots__ = ('_document', '_text_for_core')
    _document: object
    _text_for_core: str

    def __init__(self, document: object, text_for_core: str) -> None:
        self._document = document
        self._text_for_core = text_for_core

    @staticmethod
    def daily(*, hour: int, minute: int) -> SchedulePattern:
        """Daily at `hour` (0 to 23) and `minute` (0 to 59)."""
        doc: dict[str, object] = {'kind': 'daily', 'time': f'{hour:02d}:{minute:02d}:00'}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def interval(every: timedelta) -> SchedulePattern:
        """Every `every` (>= 1 second, no maximum)."""
        iso = _format_iso_interval(every)
        doc: dict[str, object] = {'kind': 'interval', 'every': iso}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def hourly(*, minute: int, second: int = 0) -> SchedulePattern:
        """Hourly at `minute` (0 to 59) and `second` (0 to 59)."""
        doc: dict[str, object] = {'kind': 'hourly', 'minute': minute, 'second': second}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def weekly(*, days: frozenset[Weekday], hour: int, minute: int) -> SchedulePattern:
        """Weekly on non-empty `days` at `hour` (0 to 23) and `minute` (0 to 59)."""
        ordered = sorted(days, key=lambda d: _WEEKDAY_ORDER[d])
        doc: dict[str, object] = {
            'kind': 'weekly',
            'weekdays': [d.value.lower() for d in ordered],
            'time': f'{hour:02d}:{minute:02d}:00',
        }
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def monthly(*, day: int, hour: int, minute: int) -> SchedulePattern:
        """Monthly on `day` (1 to 31; skipped in shorter months) at `hour` (0 to 23) and `minute` (0 to 59)."""
        doc: dict[str, object] = {'kind': 'monthly', 'day_of_month': day, 'time': f'{hour:02d}:{minute:02d}:00'}
        return SchedulePattern(doc, json.dumps(doc, separators=(',', ':')))

    @staticmethod
    def cron(expression: str) -> SchedulePattern:
        """Five-field cron expression, at most 255 bytes as stored."""
        return SchedulePattern(expression, expression)

    def fire_times(
        self, timezone: ZoneInfo, start: datetime, end: datetime, limit: int
    ) -> Ok[list[datetime]] | InvalidCall:
        """Fire times in `[start, end)`, at most `limit` (1 to 10,000). Pure."""
        start_us = _to_epoch_micros(start)
        if start_us is None:
            return _invalid_parse(
                RefusalCode.TIME_ZONE_MISSING.value, 'start', CallName.PARSE, 'start datetime must be timezone-aware'
            )
        end_us = _to_epoch_micros(end)
        if end_us is None:
            return _invalid_parse(
                RefusalCode.TIME_ZONE_MISSING.value, 'end', CallName.PARSE, 'end datetime must be timezone-aware'
            )
        try:
            times_us = _core.schedule_fire_times(self._text_for_core, timezone.key, start_us, end_us, limit)
        except ValueError as err:
            code_text, _, detail = str(err).partition('|')
            return _invalid_parse(code_text, 'pattern', CallName.PARSE, detail or str(err))
        from datetime import timezone as _tz

        utc_epoch = datetime(1970, 1, 1, tzinfo=_tz.utc)
        return Ok([utc_epoch + timedelta(microseconds=us) for us in times_us])


@final
class Schedule:
    """Code-owned schedule registered from `Definitions.schedules`."""

    __slots__ = (
        '_name',
        '_target',
        '_input',
        '_pattern',
        '_timezone',
        '_catch_up',
        '_retention',
        '_priority',
        '_deadline_after',
    )
    _name: str
    _target: Task[Any, Any, Any] | Workflow[Any, Any, Any]
    _input: object
    _pattern: SchedulePattern
    _timezone: ZoneInfo
    _catch_up: int
    _retention: Retention | None
    _priority: int | None
    _deadline_after: timedelta | None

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
        deadline_after: timedelta | None = None,
    ) -> None: ...

    @overload
    def __init__[In, T, E](
        self,
        name: str,
        target: Workflow[In, T, E],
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
        target: Task[Any, Any, Any] | Workflow[Any, Any, Any],
        input: object,
        *,
        pattern: SchedulePattern,
        timezone: ZoneInfo,
        catch_up: int,
        retention: Retention | None = None,
        priority: int | None = None,
        deadline_after: timedelta | None = None,
    ) -> None:
        self._name = name
        self._target = target
        self._input = input
        self._pattern = pattern
        self._timezone = timezone
        self._catch_up = catch_up
        self._retention = retention
        self._priority = priority
        self._deadline_after = deadline_after


@final
class Definitions:
    """Registry of every task, workflow, and code schedule."""

    __slots__ = ('_tasks', '_workflows', '_schedules')
    _tasks: tuple[AnyTask, ...]
    _workflows: tuple[AnyWorkflow, ...]
    _schedules: tuple[Schedule, ...]

    def __init__(
        self,
        *,
        tasks: tuple[AnyTask, ...] = (),
        workflows: tuple[AnyWorkflow, ...] = (),
        schedules: tuple[Schedule, ...] = (),
    ) -> None:
        self._tasks = tuple(tasks)
        self._workflows = tuple(workflows)
        self._schedules = tuple(schedules)


__all__ = [
    'AnyPublishedValue',
    'AnySignal',
    'AnyTask',
    'AnyWorkflow',
    'AsyncBody',
    'BlockingBody',
    'Cap',
    'DatabaseStepTask',
    'DatabaseStepTaskDecorator',
    'Deadline',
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
    'Signal',
    'Task',
    'TaskDecorator',
    'Weekday',
    'WhenFull',
    'Workflow',
    'WorkflowExecution',
    'database_step_task',
    'durable_function',
    'error',
    'graph',
    'signal',
    'task',
]
