"""The numeric bounds of the settings and of the definitions that the Python objects do not enforce when they are built.

Every bound is the one of the API model (`definitions.toml`). A value outside its bound is a `VALUE_OUT_OF_BOUND`
problem, a name or a url that UTF-8 cannot encode is a `NAME_INVALID` or a `DATABASE_URL_MALFORMED` problem. The core
cannot see these values: the wire conversion of a number outside its width stops before the core check. Every function
reads its arguments and does no I/O. The problems are public `ConfigProblem`s, not host problems: a host problem
carries a code of the client only.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Final, cast

from horsies._class_markers import error_code_mark_of
from horsies._reasons import CheckProblemCode, HorsiesDefect
from horsies.core.codec import declared_error_classes

if TYPE_CHECKING:
    from horsies._app import ConfigProblem
    from horsies._definitions import AnyWorkflow, DatabaseStepTask, Definitions, Queue, Retry, Task

TIMEOUT_MINIMUM: Final[timedelta] = timedelta(seconds=1)
"""The least task timeout (the API model: `1 s..49.7 days`)."""

TIMEOUT_MAXIMUM: Final[timedelta] = timedelta(milliseconds=4_294_967_295)
"""The most task timeout: the core stores it as a 32-bit count of milliseconds (about 49.7 days)."""

RETRY_ATTEMPTS_MINIMUM: Final[int] = 2
"""The least attempt count of a retry policy: the first attempt and one more. `Retry.none()` is no policy."""

RETRY_ATTEMPTS_MAXIMUM: Final[int] = 32_767
"""The most attempt count of a retry policy: the core stores it as a signed 16-bit count."""

QUEUE_PRIORITY_MINIMUM: Final[int] = 1
QUEUE_PRIORITY_MAXIMUM: Final[int] = 100

QUEUE_PRIORITY_WIRE_MAXIMUM: Final[int] = 32_767
"""The most that the bridge can hand to the core as a queue priority: the queue declarations hold a signed 16-bit
priority and the worker settings an unsigned 32-bit one, so both hold 0 to 32,767 (a negative priority fits neither). The core refuses the values of this range outside
1 to 100 itself."""

QUEUE_CAP_MINIMUM: Final[int] = 1
QUEUE_CAP_MAXIMUM: Final[int] = 2_147_483_647
"""The most a queue cap: the core stores it as a signed 32-bit count."""

METRICS_PORT_MINIMUM: Final[int] = 1
METRICS_PORT_MAXIMUM: Final[int] = 65_535

OTLP_ENDPOINT_MAXIMUM_BYTES: Final[int] = 2_048
OUTBOX_SCHEMA_MAXIMUM_BYTES: Final[int] = 63
RELAY_POLL_EVERY_MINIMUM_MICROS: Final[int] = 100_000

SCHEDULER_INTERVAL_MINIMUM: Final[timedelta] = timedelta(seconds=1)
SCHEDULER_INTERVAL_MAXIMUM: Final[timedelta] = timedelta(seconds=60)
"""The scheduler check interval is whole seconds from 1 to 60."""

WIRE_INTEGER_MAXIMUM: Final[int] = 18_446_744_073_709_551_615
"""The widest unsigned field of the core: no setting is above it, and no setting is negative."""

REGISTRY_NAME_MAX_BYTES: Final[int] = 255
"""The bound of every registered name in UTF-8 bytes (core `DEFINITION_NAME_MAX_BYTES`)."""

WORKFLOW_VERSION_MINIMUM: Final[int] = 1
WORKFLOW_VERSION_MAXIMUM: Final[int] = 32_767
"""The range of a workflow version (core `MIN_WORKFLOW_VERSION..=MAX_WORKFLOW_VERSION`)."""

MAX_STEPS_PER_SEGMENT_MINIMUM: Final[int] = 1
MAX_STEPS_PER_SEGMENT_MAXIMUM: Final[int] = 10_000
"""The range of `max_steps_per_segment` of a durable function (core `MAX_STEPS_PER_SEGMENT_MAXIMUM`)."""

_MICROSECONDS_PER_SECOND: Final[int] = 1_000_000



def _problem(code: CheckProblemCode, subject: str, detail: str) -> ConfigProblem:
    from horsies._app import CheckSubject, ConfigProblem

    return ConfigProblem(code=code, severity='PROBLEM', subject=CheckSubject(text=subject), detail=detail)


def _out_of_bound(subject: str, detail: str) -> ConfigProblem:
    return _problem(CheckProblemCode.VALUE_OUT_OF_BOUND, subject, detail)


def _timeout_problems(subject: str, timeout: timedelta) -> list[ConfigProblem]:
    if TIMEOUT_MINIMUM <= timeout <= TIMEOUT_MAXIMUM:
        return []
    return [_out_of_bound(subject, f'timeout is {timeout}; it is {TIMEOUT_MINIMUM} to {TIMEOUT_MAXIMUM}')]


def _retry_problems(subject: str, retry: Retry) -> list[ConfigProblem]:
    if retry._kind == 'NONE' or RETRY_ATTEMPTS_MINIMUM <= retry._max_attempts <= RETRY_ATTEMPTS_MAXIMUM:
        return []
    return [
        _out_of_bound(
            subject,
            f'max_attempts is {retry._max_attempts}; it is {RETRY_ATTEMPTS_MINIMUM} to {RETRY_ATTEMPTS_MAXIMUM}',
        )
    ]


def _queue_priority_problems(queue: Queue) -> list[ConfigProblem]:
    """A priority that the bridge cannot hand to the core stops in the wire conversion before the core check: it is
    refused here with the problem of the core (`VALUE_OUT_OF_BOUND` of the queue). A priority inside the wire range is
    left to the core."""
    if 0 <= queue._priority <= QUEUE_PRIORITY_WIRE_MAXIMUM:
        return []
    return [
        _out_of_bound(
            f'queue {queue._name}',
            f'`priority` is {queue._priority}; the bound is {QUEUE_PRIORITY_MINIMUM}..={QUEUE_PRIORITY_MAXIMUM}',
        )
    ]


def _queue_problems(queue: Queue) -> list[ConfigProblem]:
    subject = f'queue {queue._name}'
    problems: list[ConfigProblem] = []
    limit = queue._cap._limit
    if limit is not None and not QUEUE_CAP_MINIMUM <= limit <= QUEUE_CAP_MAXIMUM:
        problems.append(_out_of_bound(subject, f'cap is {limit}; it is {QUEUE_CAP_MINIMUM} to {QUEUE_CAP_MAXIMUM}'))
    problems.extend(_name_problems(subject, queue._name))
    return problems


def is_unencodable_text(text: str) -> bool:
    """`True` when UTF-8 cannot encode `text` (a lone surrogate)."""
    try:
        text.encode('utf-8')
    except UnicodeEncodeError:
        return True
    return False


def _name_problems(subject: str, name: str) -> list[ConfigProblem]:
    return [_unencodable_name(subject)] if is_unencodable_text(name) else []


def _unencodable_name(subject: str) -> ConfigProblem:
    return _problem(CheckProblemCode.NAME_INVALID, subject, 'the name has a lone surrogate that UTF-8 cannot encode')


def _name_out_of_bounds(name: str) -> bool:
    return name == '' or len(name.encode('utf-8')) > REGISTRY_NAME_MAX_BYTES


def _definition_name_problems(subject: str, name: str) -> list[ConfigProblem]:
    """`NAME_INVALID` for a definition name that the bridge cannot read: empty, above the byte bound, or unencodable."""
    if is_unencodable_text(name):
        return [_unencodable_name(subject)]
    if _name_out_of_bounds(name):
        size = len(name.encode('utf-8'))
        return [
            _problem(
                CheckProblemCode.NAME_INVALID,
                subject,
                f'a name is 1 to {REGISTRY_NAME_MAX_BYTES} bytes; the name `{name}` has {size} bytes',
            )
        ]
    return []


def _workflow_value_problems(workflow: AnyWorkflow) -> list[ConfigProblem]:
    from horsies._definitions import DurableFunction

    name = workflow.name
    version = workflow.version
    subject = f'workflow {name} version {version}'
    problems: list[ConfigProblem] = []
    if not WORKFLOW_VERSION_MINIMUM <= version <= WORKFLOW_VERSION_MAXIMUM:
        problems.append(
            _out_of_bound(
                subject,
                f'`version` is {version}; the bound is {WORKFLOW_VERSION_MINIMUM}..={WORKFLOW_VERSION_MAXIMUM}',
            )
        )
    if isinstance(workflow, DurableFunction):
        limit = workflow._max_steps_per_segment
        if not MAX_STEPS_PER_SEGMENT_MINIMUM <= limit <= MAX_STEPS_PER_SEGMENT_MAXIMUM:
            problems.append(
                _out_of_bound(
                    subject,
                    f'`max_steps_per_segment` is {limit}; the bound is {MAX_STEPS_PER_SEGMENT_MINIMUM}..={MAX_STEPS_PER_SEGMENT_MAXIMUM}',
                )
            )
    return problems


def _task_problems(task: Task[object, object, object]) -> list[ConfigProblem]:
    subject = f'task {task.name}'
    problems = _definition_name_problems(subject, task.name)
    problems.extend(_timeout_problems(subject, task._timeout))
    problems.extend(_retry_problems(subject, task._retry))
    problems.extend(_error_code_problems(subject, task._err_type))
    grace = task._execution._cancel_grace
    if grace is not None and grace <= timedelta(0):
        problems.append(_out_of_bound(subject, f'cancel_grace is {grace}; it is above 0'))
    return problems


def _database_step_problems(step: DatabaseStepTask[object, object, object]) -> list[ConfigProblem]:
    subject = f'task {step.name}'
    problems = _definition_name_problems(subject, step.name)
    problems.extend(_timeout_problems(subject, step._timeout))
    problems.extend(_error_code_problems(subject, step._err_type))
    if step._retry is not None:
        problems.extend(_retry_problems(subject, step._retry))
    return problems


@dataclasses.dataclass(frozen=True)
class DefinitionBounds:
    """The bound problems of the definitions, and whether the core can read the definitions at all. The core cannot
    read a name that UTF-8 cannot encode or that is outside the name bound, a workflow version or a
    `max_steps_per_segment` outside its range, or a queue priority outside the wire range: its check is not asked then
    (it would report the same cause again)."""

    problems: tuple[ConfigProblem, ...]
    core_can_read: bool


def definition_bounds(definitions: Definitions, *, queues_checked_by_core: bool = False) -> DefinitionBounds:
    """Every bound problem of the tasks and the queues of `definitions`: a task first, then each distinct queue.

    A queue priority outside the wire range is refused here (`_queue_priority_problems`); the core checks the rest. The
    core checks the cap of the queues of a worker when it builds the worker (`queues_checked_by_core`): the caps are then left to it.
    With no worker the core does not check them, and they are checked here.
    """
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    found: list[ConfigProblem] = []
    queues: list[Queue] = []
    core_unreadable = False
    for task in definitions._tasks:
        if isinstance(task, Task):
            typed_task = cast('Task[object, object, object]', task)
            found.extend(_task_problems(typed_task))
            queues.append(typed_task._execution._queue)
            if is_unencodable_text(task.name) or _name_out_of_bounds(task.name):
                core_unreadable = True
        elif isinstance(task, DatabaseStepTask):
            found.extend(_database_step_problems(cast('DatabaseStepTask[object, object, object]', task)))
            if is_unencodable_text(task.name) or _name_out_of_bounds(task.name):
                core_unreadable = True
    for workflow in definitions._workflows:
        if isinstance(workflow, (DurableFunction, Graph)):
            typed_workflow = cast('DurableFunction[object, object, object] | Graph[object, object]', workflow)
            found.extend(_definition_name_problems(f'workflow {workflow.name}', workflow.name))
            found.extend(_workflow_value_problems(typed_workflow))
            found.extend(_error_code_problems(f'workflow {workflow.name}', typed_workflow._err_type))
            queues.append(typed_workflow._execution._queue)
            if is_unencodable_text(workflow.name) or _name_out_of_bounds(workflow.name):
                core_unreadable = True
            if not WORKFLOW_VERSION_MINIMUM <= workflow.version <= WORKFLOW_VERSION_MAXIMUM:
                core_unreadable = True
            if isinstance(workflow, DurableFunction) and not (
                MAX_STEPS_PER_SEGMENT_MINIMUM <= workflow._max_steps_per_segment <= MAX_STEPS_PER_SEGMENT_MAXIMUM
            ):
                core_unreadable = True
    for schedule in definitions._schedules:
        found.extend(_name_problems(f'schedule {schedule._name}', schedule._name))
        if is_unencodable_text(schedule._name):
            core_unreadable = True
    seen: set[tuple[str, int, int | None]] = set()
    priority_refused = False
    for queue in queues:
        identity = (queue._name, queue._priority, queue._cap._limit)
        if identity in seen:
            continue
        seen.add(identity)
        priority_problems = _queue_priority_problems(queue)
        priority_refused = priority_refused or bool(priority_problems)
        found.extend(priority_problems)
        if not queues_checked_by_core:
            found.extend(_queue_problems(queue))
            if is_unencodable_text(queue._name):
                core_unreadable = True
    return DefinitionBounds(problems=tuple(found), core_can_read=not (core_unreadable or priority_refused))


def _error_code_problems(subject: str, error_type: object) -> list[ConfigProblem]:
    problems: list[ConfigProblem] = []
    for cls in declared_error_classes(error_type):
        mark = error_code_mark_of(cls)
        if mark is None:
            raise HorsiesDefect('check.error_code', f'{cls.__name__} is a declared error class without an error-code mark')
        code = mark.value
        if not isinstance(code, str):
            problems.append(
                _problem(
                    CheckProblemCode.ERROR_CODE_TEXT_INVALID,
                    f'error code {code}',
                    f'{subject}: the code of the declared error {cls.__name__} is {code!r}; a code is text',
                )
            )
    return problems


def _integer_problems(path: str, value: object, found: list[ConfigProblem]) -> None:
    """A whole number of the compiled settings below 0 or above `WIRE_INTEGER_MAXIMUM`, and the same in a nested list
    or mapping. A boolean is not a number here."""
    if isinstance(value, bool):
        return
    if isinstance(value, int):
        if not 0 <= value <= WIRE_INTEGER_MAXIMUM:
            found.append(_out_of_bound(f'config {path}', f'{path} is {value}; it is 0 to {WIRE_INTEGER_MAXIMUM}'))
        return
    if isinstance(value, Mapping):
        for key, item in cast('Mapping[str, object]', value).items():
            _integer_problems(f'{path}.{key}', item, found)
        return
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        for index, item in enumerate(cast('Sequence[object]', value)):
            _integer_problems(f'{path}[{index}]', item, found)


def _worker_without_queue_priorities(worker: object) -> object:
    """The compiled worker settings without the priorities of its queues. A priority is a fact of the definitions and
    `definition_bounds` refuses it once, as the queue; the worker queues carry the same value."""
    if not isinstance(worker, Mapping):
        return worker
    # SAFETY: `isinstance(worker, Mapping)` above; the compiled worker settings are a mapping with text keys.
    settings: dict[str, object] = dict(cast('Mapping[str, object]', worker))
    queues = settings.get('queues')
    if isinstance(queues, Sequence) and not isinstance(queues, (str, bytes)):
        # SAFETY: `queues` is the list of queue mappings that `_collect_queues` compiled.
        queue_list = cast('Sequence[Mapping[str, object]]', queues)
        settings['queues'] = [{key: value for key, value in queue.items() if key != 'priority'} for queue in queue_list]
    return settings


def config_bound_problems(
    config: Mapping[str, object], cluster_settings: Mapping[str, object]
) -> list[ConfigProblem]:
    """The bound problems of the compiled settings (`compile_client_config`) and of the compiled cluster settings: a
    number outside the width of its field, a metrics port outside 1 to 65535, a scheduler interval that is not whole
    seconds from 1 to 60, and a name or a url that UTF-8 cannot encode."""
    from horsies._app import LogFormat

    found: list[ConfigProblem] = []
    for key in ('database', 'scheduler', 'app_databases'):
        _integer_problems(key, config.get(key), found)
    _integer_problems('worker', _worker_without_queue_priorities(config.get('worker')), found)
    _integer_problems('cluster', cluster_settings, found)
    telemetry = cast('Mapping[str, object]', config['telemetry'])
    logs = telemetry['logs']
    if logs not in {log_format.value for log_format in LogFormat}:
        found.append(
            _out_of_bound(
                'config telemetry.logs', f'logs is {logs!r}; it is one of {", ".join(f.value for f in LogFormat)}'
            )
        )
    port = telemetry['metrics_port']
    if isinstance(port, int) and not isinstance(port, bool) and not METRICS_PORT_MINIMUM <= port <= METRICS_PORT_MAXIMUM:
        found.append(
            _out_of_bound(
                'config telemetry.metrics_port',
                f'metrics_port is {port}; it is {METRICS_PORT_MINIMUM} to {METRICS_PORT_MAXIMUM}',
            )
        )
    otlp = telemetry.get('otlp_trace')
    if isinstance(otlp, str) and not is_unencodable_text(otlp):
        size = len(otlp.encode('utf-8'))
        if size == 0 or size > OTLP_ENDPOINT_MAXIMUM_BYTES:
            found.append(
                _out_of_bound(
                    'config telemetry.otlp_trace',
                    f'otlp_trace is {size} bytes; it is 1 to {OTLP_ENDPOINT_MAXIMUM_BYTES} bytes',
                )
            )
    app_databases = config.get('app_databases')
    if isinstance(app_databases, Mapping):
        # SAFETY: `isinstance(app_databases, Mapping)` above; the compiled app databases map names to entry mappings.
        for name, entry in cast('Mapping[str, object]', app_databases).items():
            if not isinstance(entry, Mapping):
                continue
            # SAFETY: `isinstance(entry, Mapping)` above; the compiled app database entry is a mapping.
            entry_map = cast('Mapping[str, object]', entry)
            schema = entry_map.get('schema')
            if isinstance(schema, str) and not is_unencodable_text(schema):
                size = len(schema.encode('utf-8'))
                if size == 0 or size > OUTBOX_SCHEMA_MAXIMUM_BYTES or '\x00' in schema:
                    found.append(
                        _out_of_bound(
                            f'config app_databases.{name}.schema',
                            f'schema is {size} bytes; it is 1 to {OUTBOX_SCHEMA_MAXIMUM_BYTES} bytes with no NUL',
                        )
                    )
            relay = entry_map.get('relay_wake')
            if isinstance(relay, Mapping):
                # SAFETY: `isinstance(relay, Mapping)` above; the compiled relay wake is a mapping.
                relay_map = cast('Mapping[str, object]', relay)
                every = relay_map.get('every_micros')
                if (
                    relay_map.get('kind') == 'POLL'
                    and isinstance(every, int)
                    and not isinstance(every, bool)
                    and 0 <= every < RELAY_POLL_EVERY_MINIMUM_MICROS
                ):
                    found.append(
                        _out_of_bound(
                            f'config app_databases.{name}.relay_wake.every_micros',
                            f'every is {every} microseconds; it is at least {RELAY_POLL_EVERY_MINIMUM_MICROS}',
                        )
                    )
    scheduler = config.get('scheduler')
    if isinstance(scheduler, Mapping):
        interval_us = cast('int', cast('Mapping[str, object]', scheduler)['check_interval_us'])
        whole = interval_us % _MICROSECONDS_PER_SECOND == 0
        low = SCHEDULER_INTERVAL_MINIMUM // timedelta(microseconds=1)
        high = SCHEDULER_INTERVAL_MAXIMUM // timedelta(microseconds=1)
        if not whole or not low <= interval_us <= high:
            found.append(
                _out_of_bound(
                    'config scheduler.check_interval',
                    f'check_interval is {timedelta(microseconds=interval_us)}; it is whole seconds from 1 to 60',
                )
            )
    database = cast('Mapping[str, object]', config['database'])
    url = database['url']
    if isinstance(url, str) and is_unencodable_text(url):
        found.append(
            _problem(
                CheckProblemCode.DATABASE_URL_MALFORMED, 'config database.url', 'the url has a character that UTF-8 cannot encode'
            )
        )
    worker = config.get('worker')
    if isinstance(worker, Mapping):
        name = cast('Mapping[str, object]', worker)['name']
        if isinstance(name, str) and is_unencodable_text(name):
            found.append(_unencodable_name('config worker.name'))
    return found
