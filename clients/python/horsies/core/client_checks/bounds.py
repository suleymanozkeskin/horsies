"""The problems of the settings and of the definitions that the core check cannot see.

The core owns every bound of the definitions: the bridge reads each declared number wide and the check refuses a number
outside its bound (`VALUE_OUT_OF_BOUND`). Here are only the causes that stop before the core check: a text of the
definitions that UTF-8 cannot encode (`TEXT_NOT_UTF8`, the subject names which text), a url that UTF-8 cannot encode
(`DATABASE_URL_MALFORMED`), an error code that is not text (`ERROR_CODE_TEXT_INVALID`), an app database name listed
twice (`APP_DATABASE_NAME_REPEATED`), a length below zero (`DURATION_NOT_ABOVE_ZERO`), and the settings of the app
that the bridge reads in a fixed width (`VALUE_OUT_OF_BOUND` with the bound of the API model, `definitions.toml`).
Each number and each text of the settings that the bridge reads is checked here, so `create` answers `InvalidConfig` for
it and the bridge does not raise.
Every function reads its arguments and does no I/O. The problems are public `ConfigProblem`s, not host problems: a host
problem carries a code of the client only.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import re
from collections.abc import Mapping, Sequence
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Literal, TypedDict, cast

from horsies._class_markers import error_code_mark_of
from horsies._reasons import CheckProblemCode, HorsiesDefect
from horsies.core.codec import declared_error_classes

if TYPE_CHECKING:
    from horsies._app import ConfigProblem
    from horsies._definitions import DatabaseStepTask, Definitions, Graph, KeyedRunLimit, Retry, RunLimit, Task, WorkflowDefinition

METRICS_PORT_MINIMUM: Final[int] = 1
METRICS_PORT_MAXIMUM: Final[int] = 65_535
METRICS_HOST_MAXIMUM_BYTES: Final[int] = 253
"""The longest DNS name (RFC 1035, 253 characters without the final dot), as the core bounds it."""

OTLP_ENDPOINT_MAXIMUM_BYTES: Final[int] = 2_048
OUTBOX_SCHEMA_MAXIMUM_BYTES: Final[int] = 63
RELAY_POLL_EVERY_MINIMUM_MICROS: Final[int] = 100_000

SCHEDULER_INTERVAL_MINIMUM: Final[timedelta] = timedelta(seconds=1)
SCHEDULER_INTERVAL_MAXIMUM: Final[timedelta] = timedelta(seconds=60)
"""The scheduler check interval is whole seconds from 1 to 60."""

WIRE_INTEGER_MAXIMUM: Final[int] = 18_446_744_073_709_551_615
"""The widest unsigned field of the core: no setting is above it, and no setting is negative."""

WIRE_COUNT_MAXIMUM: Final[int] = 4_294_967_295
"""The largest count of the settings that the bridge reads: a number of 32 bits with no sign."""

WIRE_COUNT_FIELDS: Final[frozenset[str]] = frozenset(
    {
        'pool_size',
        'count',
        'seats_per_process',
        'database_step_connections',
        'recycle_after_count',
        'wake_up_crash_limit',
        'prefetch_buffer',
    }
)
"""The settings that the bridge reads as a count of 32 bits. It reads each other number with 64 bits."""

_URL_FIELDS: Final[frozenset[str]] = frozenset({'url', 'pooler_session_url', 'session_url'})
"""The settings that hold a database URL."""

_MICROSECONDS_PER_SECOND: Final[int] = 1_000_000


def _problem(code: CheckProblemCode, subject: str, detail: str) -> ConfigProblem:
    from horsies._app import CheckSubject, ConfigProblem, NoSourceCause, NoSourceLocation

    return ConfigProblem(
        code=code,
        severity='PROBLEM',
        subject=CheckSubject(text=subject),
        detail=detail,
        location=NoSourceLocation(cause=NoSourceCause.NOT_CAPTURED),
    )


def _out_of_bound(subject: str, detail: str) -> ConfigProblem:
    return _problem(CheckProblemCode.VALUE_OUT_OF_BOUND, subject, detail)


_LONE_SURROGATE: Final = re.compile(r'[\ud800-\udfff]')
"""A code point in the surrogate range: the only code points that UTF-8 cannot encode."""


def is_unencodable_text(text: str) -> bool:
    """`True` when UTF-8 cannot encode `text` (a lone surrogate)."""
    return _LONE_SURROGATE.search(text) is not None


def _unencodable_problem(subject: str, what: str) -> ConfigProblem:
    return _problem(
        CheckProblemCode.TEXT_NOT_UTF8,
        subject,
        f'the {what} has a lone surrogate that UTF-8 cannot encode',
    )


def unencodable_name(subject: str) -> ConfigProblem:
    """The `TEXT_NOT_UTF8` problem of a name that UTF-8 cannot encode, with its owner as subject."""
    return _unencodable_problem(subject, 'name')


type TextKind = Literal[
    'task name',
    'workflow name',
    'queue name',
    'run limit name',
    'published value name',
    'signal name',
    'key field',
    'wait target name',
    'end hook target name',
    'schedule set name',
    'schedule name',
    'schedule target name',
    'pattern text',
    'time zone',
    'error code text',
]
"""What a text of the definitions is, in words for the detail of its problem."""


@dataclasses.dataclass(frozen=True)
class HandedText:
    """One text of the definitions that the bridge reads as a Rust `String`, and the problem that names it when UTF-8
    cannot encode it: `TEXT_NOT_UTF8` for every text; the subject names its owner and the field of the text, or the
    field alone when the owner itself holds a surrogate."""

    text: str
    code: CheckProblemCode
    subject: str
    what: TextKind


def _name(text: str, subject: str, what: TextKind = 'task name') -> HandedText:
    return HandedText(text=text, code=CheckProblemCode.TEXT_NOT_UTF8, subject=subject, what=what)


def _code_text(owner: str, code: str) -> HandedText:
    return HandedText(
        text=code,
        code=CheckProblemCode.TEXT_NOT_UTF8,
        subject=owner,
        what='error code text',
    )


def _run_limit_texts(limit: RunLimit | KeyedRunLimit | None) -> list[HandedText]:
    """The name of the run limit `limit` and the input field that keys it, as the bridge reads them. Pure."""
    from horsies._definitions import KeyedRunLimit, RunLimit

    match limit:
        case None:
            return []
        case RunLimit():
            return [_name(limit._name, f'run limit {limit._name}', 'run limit name')]
        case KeyedRunLimit():
            owner = f'run limit {limit._limit._name}'
            field = [] if limit._field is None else [_name(limit._field, owner, 'key field')]
            return [_name(limit._limit._name, owner, 'run limit name'), *field]


def _retry_code_texts(retry: Retry | None, owner: str) -> list[HandedText]:
    """The code texts of `Retry.on` of `owner`, as the bridge reads them with the retry policy (`retry_declaration`);
    none for no policy. Pure."""
    from horsies._definitions import Retry
    from horsies.core.retry_wire import retry_code_strings

    match retry:
        case None:
            return []
        case Retry():
            return [_code_text(owner, code) for code in retry_code_strings(retry)]


def _task_texts(task: Task[object, object, object] | DatabaseStepTask[object, object, object]) -> list[HandedText]:
    from horsies._definitions import Task

    subject = f'task {task.name}'
    texts = [_name(task.name, subject, 'task name')]
    texts.extend(_code_text(subject, code) for code in task._error_map)
    texts.extend(_retry_code_texts(task._retry, subject))
    if isinstance(task, Task):
        texts.extend(_name(value.name, subject, 'published value name') for value in task._published)
        texts.extend(_run_limit_texts(task._run_limit))
    return texts


def _workflow_texts(workflow: WorkflowDefinition) -> list[HandedText]:
    from horsies.core.durable import _declared_signal

    owner = f'workflow {workflow.name}'
    version = f'{owner} version {workflow.version}'
    texts = [_name(workflow.name, owner, 'workflow name')]
    texts.extend(_code_text(owner, code) for code in workflow._error_map)
    texts.extend(_name(_declared_signal(s, 'check.signal').name, owner, 'signal name') for s in workflow._signals)
    texts.extend(_name(value.name, owner, 'published value name') for value in workflow._published)
    texts.extend(_run_limit_texts(workflow._run_limit))
    texts.extend(_name(target.name, version, 'wait target name') for target in workflow._other_targets)
    texts.extend(_name(hook._target.name, version, 'end hook target name') for hook in workflow._end_hooks)
    return texts


def definition_texts(definitions: Definitions) -> list[HandedText]:
    """Every text of `definitions` that the bridge reads as a Rust `String`, with its owner: the tasks (name, error
    codes, retry codes, published value names, run limit), the workflows (name, error codes, signal names, published
    value names, run limit, wait and end hook targets), the schedules (name and target name), then each distinct queue
    name. Pure."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task, code_schedules_of

    texts: list[HandedText] = []
    queue_names: list[str] = []
    for task in definitions._tasks:
        if isinstance(task, Task):
            # SAFETY: the isinstance above narrows to `Task` with unknown type arguments; this code reads no type argument.
            typed_task = cast('Task[object, object, object]', task)
            texts.extend(_task_texts(typed_task))
            queue_names.append(typed_task._execution._queue._name)
        elif isinstance(task, DatabaseStepTask):
            # SAFETY: the isinstance above narrows to `DatabaseStepTask` with unknown type arguments; this code reads no type argument.
            texts.extend(_task_texts(cast('DatabaseStepTask[object, object, object]', task)))
    for workflow in definitions._workflows:
        if isinstance(workflow, (DurableFunction, Graph)):
            # SAFETY: the isinstance above narrows to `DurableFunction` or `Graph`; `WorkflowDefinition` is that union.
            typed_workflow = cast('WorkflowDefinition', workflow)
            texts.extend(_workflow_texts(typed_workflow))
            queue_names.append(typed_workflow._execution._queue._name)
    if definitions._schedules is not None:
        set_name = definitions._schedules._name
        texts.append(_name(set_name, f'schedule set {set_name}', 'schedule set name'))
    for schedule in code_schedules_of(definitions):
        owner = f'schedule {schedule._name}'
        texts.append(_name(schedule._name, owner, 'schedule name'))
        texts.append(_name(schedule._target.name, owner, 'schedule target name'))
        texts.append(
            HandedText(
                text=schedule._pattern._text_for_core,
                code=CheckProblemCode.TEXT_NOT_UTF8,
                subject=owner,
                what='pattern text',
            )
        )
        texts.append(
            HandedText(
                text=schedule._timezone.key,
                code=CheckProblemCode.TEXT_NOT_UTF8,
                subject=owner,
                what='time zone',
            )
        )
    texts.extend(_name(queue_name, f'queue {queue_name}', 'queue name') for queue_name in dict.fromkeys(queue_names))
    return texts


@dataclasses.dataclass(frozen=True)
class DefinitionBounds:
    """The problems of the definitions that the core cannot see, and whether the core can read the definitions at all.
    The core cannot read a text that UTF-8 cannot encode: its check is not asked then (the bridge cannot hand the text
    over)."""

    problems: tuple[ConfigProblem, ...]
    core_can_read: bool


def definition_bounds(definitions: Definitions) -> DefinitionBounds:
    """The problems of `definitions` that the core cannot see: each text that the bridge reads and UTF-8 cannot encode
    (`definition_texts`; one problem for each owner, code and text kind), then each declared error code that is not
    text, then each graph node priority that a blueprint cannot carry. The core checks every other number of the
    definitions (priorities, caps, timeouts, cancel graces, retry policies) itself. Effects: runs the graph builders on
    their check inputs."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    unencodable: dict[tuple[CheckProblemCode, str, str], ConfigProblem] = {}
    for handed in definition_texts(definitions):
        if is_unencodable_text(handed.text):
            subject = (
                handed.what
                if is_unencodable_text(handed.subject)
                else f'{handed.subject} {handed.what}'
            )
            detail = f'the {handed.what} has a lone surrogate that UTF-8 cannot encode'
            key = (CheckProblemCode.TEXT_NOT_UTF8, subject, detail)
            unencodable.setdefault(key, _unencodable_problem(subject, handed.what))
    found: list[ConfigProblem] = list(unencodable.values())
    for task in definitions._tasks:
        if isinstance(task, (Task, DatabaseStepTask)):
            # SAFETY: the isinstance above narrows to `Task` or `DatabaseStepTask` with unknown type arguments; this code reads no type argument.
            typed = cast('Task[object, object, object] | DatabaseStepTask[object, object, object]', task)
            found.extend(_error_code_problems(f'task {typed.name}', typed._err_type))
    for workflow in definitions._workflows:
        if isinstance(workflow, (DurableFunction, Graph)):
            # SAFETY: the isinstance above narrows to `DurableFunction` or `Graph`; `WorkflowDefinition` is that union.
            typed_workflow = cast('WorkflowDefinition', workflow)
            found.extend(_error_code_problems(f'workflow {workflow.name}', typed_workflow._err_type))
        if isinstance(workflow, Graph):
            # SAFETY: the isinstance above narrows to `Graph` with unknown type arguments; `Any` names them, and this code reads no type argument.
            found.extend(_node_priority_problems(cast('Graph[Any, Any]', workflow)))
    return DefinitionBounds(problems=tuple(found), core_can_read=not unencodable)


def _node_priority_problems(graph: Graph[Any, Any]) -> list[ConfigProblem]:
    """`VALUE_OUT_OF_BOUND` for each check input on which the builder of `graph` gives a node a priority that a blueprint
    cannot carry (no int from 0 to 255); the core judges a priority that it can carry. Every other failure of the builder
    is left to `check_graph_workflow`. Effects: runs the builder."""
    from horsies._context import GraphBuilder
    from horsies.core.graph import GraphBuildState
    from horsies.core.graph_mistake import GraphBuildMistake, GraphBuildMistakeCode

    found: list[ConfigProblem] = []
    for index, check_input in enumerate(graph._check_inputs):
        try:
            graph._builder(GraphBuilder(GraphBuildState()), check_input)
        except GraphBuildMistake as mistake:
            if mistake.code is GraphBuildMistakeCode.VALUE_OUT_OF_BOUND:
                subject = f'workflow {graph.name} version {graph.version} check input {index}'
                found.append(_out_of_bound(subject, mistake.detail))
        # kein-slop: ignore[no-swallowed-failure] -- `check_graph_workflow` runs the builder again and reports this failure
        except Exception:
            continue
    return found


# SAFETY: `error_type` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `declared_error_classes`.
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


def _is_duration_micros_field(path: str) -> bool:
    """`True` when the compiled settings field at `path` holds microseconds of a duration."""
    key = path.rsplit('.', 1)[-1]
    return key.endswith('_us') or key == 'every_micros'


def _shown(text: str) -> str:
    """`text` with each lone surrogate as its escape, so that UTF-8 can encode a subject that holds it. Pure."""
    return text.encode('utf-8', 'backslashreplace').decode('utf-8')


def _integer_problem(path: str, value: int) -> ConfigProblem | None:
    """The problem of a whole number at `path` that is below 0 or above the width of its field, else `None`. A duration
    in microseconds below zero is `DURATION_NOT_ABOVE_ZERO`. Pure."""
    maximum = WIRE_COUNT_MAXIMUM if path.rsplit('.', 1)[-1] in WIRE_COUNT_FIELDS else WIRE_INTEGER_MAXIMUM
    if value < 0 and _is_duration_micros_field(path):
        return _problem(
            CheckProblemCode.DURATION_NOT_ABOVE_ZERO, f'config {path}', f'{path} is {value}; a duration is above zero'
        )
    if not 0 <= value <= maximum:
        return _out_of_bound(f'config {path}', f'{path} is {value}; it is 0 to {maximum}')
    return None


def _unencodable_setting(path: str) -> ConfigProblem:
    """The problem of the text at `path`, which UTF-8 cannot encode. Pure."""
    is_url = path.rsplit('.', 1)[-1] in _URL_FIELDS
    return _problem(
        CheckProblemCode.DATABASE_URL_MALFORMED if is_url else CheckProblemCode.TEXT_NOT_UTF8,
        f'config {path}',
        f'{path} has a lone surrogate that UTF-8 cannot encode',
    )


# SAFETY: `value` is a value of the compiled client settings (a number, text, list or mapping); the function reports a value that the bridge cannot read and walks into lists and mappings.
def _unreadable_values(path: str, value: object, found: list[ConfigProblem]) -> None:
    """Adds to `found` each number (`_integer_problem`), text and name at or below `path` that the bridge cannot read.
    A boolean is not a number here."""
    if isinstance(value, bool):
        return
    if isinstance(value, int):
        problem = _integer_problem(path, value)
        if problem is not None:
            found.append(problem)
        return
    if isinstance(value, str):
        if is_unencodable_text(value):
            found.append(_unencodable_setting(path))
        return
    if isinstance(value, Mapping):
        # SAFETY: the isinstance above proves a mapping; the compiled client settings have text keys.
        for key, item in cast('Mapping[str, object]', value).items():
            item_path = f'{path}.{_shown(key)}'
            if is_unencodable_text(key):
                found.append(unencodable_name(f'config {item_path}'))
            _unreadable_values(item_path, item, found)
        return
    if isinstance(value, Sequence) and not isinstance(value, bytes):
        # SAFETY: the isinstance above proves a sequence; the compiled client settings hold their lists as sequences.
        for index, item in enumerate(cast('Sequence[object]', value)):
            _unreadable_values(f'{path}[{index}]', item, found)


# SAFETY: `value` is a choice of the compiled client settings as an untyped caller can give it; the function compares it with the values of `choices`.
def _choice_problem(path: str, value: object, choices: type[Enum]) -> ConfigProblem | None:
    """The problem of the choice at `path` that is no value of the enum `choices`, else `None`. Pure."""
    values = [choice.value for choice in choices]
    if value in values:
        return None
    field = path.rsplit('.', 1)[-1]
    return _out_of_bound(f'config {path}', f'{field} is {value!r}; it is one of {", ".join(values)}')


class MetricsEndpointWire(TypedDict):
    """The compiled metrics endpoint: the TCP port and the host that a worker listens on."""

    port: int
    host: str


def _metrics_endpoint_problems(metrics: MetricsEndpointWire) -> list[ConfigProblem]:
    """The problems of the compiled metrics endpoint `metrics`: a port outside the TCP ports, and a host that is empty, too
    long or not UTF-8. Pure."""
    found: list[ConfigProblem] = []
    # SAFETY: an untyped caller can give a port that is no `int`; the bridge refuses its type, so only a number is measured here.
    port = cast('object', metrics['port'])
    if isinstance(port, int) and not isinstance(port, bool) and not METRICS_PORT_MINIMUM <= port <= METRICS_PORT_MAXIMUM:
        found.append(
            _out_of_bound(
                'config telemetry.metrics.port', f'port is {port}; it is {METRICS_PORT_MINIMUM} to {METRICS_PORT_MAXIMUM}'
            )
        )
    # SAFETY: an untyped caller can give a host that is no text; the bridge refuses its type, so only a text is measured here.
    host = cast('object', metrics['host'])
    if isinstance(host, str) and is_unencodable_text(host):
        found.append(_unencodable_setting('telemetry.metrics.host'))
    elif isinstance(host, str):
        size = len(host.encode('utf-8'))
        if size == 0 or size > METRICS_HOST_MAXIMUM_BYTES:
            found.append(
                _out_of_bound(
                    'config telemetry.metrics.host', f'host is {size} bytes; it is 1 to {METRICS_HOST_MAXIMUM_BYTES} bytes'
                )
            )
    return found


def config_bound_problems(
    # SAFETY: `config` is the compiled client settings from `compile_client_config`: a mapping from section name to a value that each section reads and checks by its own type.
    config: Mapping[str, object], duplicate_app_databases: tuple[str, ...] = ()
) -> list[ConfigProblem]:
    """The bound problems of the compiled settings (`compile_client_config`), which are not declarations and which the
    bridge reads in a fixed width: a number outside the width of its field, a duration below zero
    (`DURATION_NOT_ABOVE_ZERO`), a metrics endpoint outside its bounds, a choice outside its enum, an app database
    name listed twice (`APP_DATABASE_NAME_REPEATED`), and a text that UTF-8 cannot encode. The cluster settings are part
    of the definitions, whose numbers the core checks; every other positive setting goes to the core, which gives its
    cause code. The launch command of the children is a text of the operating system, which the bridge reads as it is."""
    from horsies._app import ChildPreload, LogFormat, ParentCpu

    found: list[ConfigProblem] = []
    # The scheduler section below owns `scheduler.check_interval` once for all its causes.
    for key in ('database', 'app_databases'):
        _unreadable_values(key, config.get(key), found)
    worker = config.get('worker')
    if isinstance(worker, Mapping):
        # SAFETY: the isinstance above proves a mapping; the compiled client settings have text keys.
        worker_settings = cast('Mapping[str, object]', worker)
        for key, choices in (('parent_cpu', ParentCpu), ('child_preload', ChildPreload)):
            problem = _choice_problem(f'worker.{key}', worker_settings[key], choices)
            if problem is not None:
                found.append(problem)
        for key, value in worker_settings.items():
            if key not in ('launch', 'parent_cpu', 'child_preload'):
                _unreadable_values(f'worker.{key}', value, found)
    for name in map(_shown, duplicate_app_databases):
        found.append(
            _problem(
                CheckProblemCode.APP_DATABASE_NAME_REPEATED,
                f'config app_databases.{name}',
                f'app database `{name}` is listed twice; each app database has one entry',
            )
        )
    # SAFETY: `compile_client_config` always writes the `telemetry` section as a mapping.
    telemetry = cast('Mapping[str, object]', config['telemetry'])
    logs = _choice_problem('telemetry.logs', telemetry['logs'], LogFormat)
    if logs is not None:
        found.append(logs)
    metrics = telemetry['metrics']
    if isinstance(metrics, Mapping):
        # SAFETY: the isinstance above proves a mapping; `compile_client_config` writes it as a `MetricsEndpointWire`.
        found.extend(_metrics_endpoint_problems(cast('MetricsEndpointWire', metrics)))
    otlp = telemetry.get('otlp_trace')
    if isinstance(otlp, str) and is_unencodable_text(otlp):
        found.append(_unencodable_setting('telemetry.otlp_trace'))
    elif isinstance(otlp, str):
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
        for given_name, entry in cast('Mapping[str, object]', app_databases).items():
            if not isinstance(entry, Mapping):
                continue
            name = _shown(given_name)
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
        # SAFETY: the isinstance above proves a mapping; `compile_client_config` writes `check_interval_us` as an integer in the scheduler section.
        interval_us = cast('int', cast('Mapping[str, object]', scheduler)['check_interval_us'])
        low = SCHEDULER_INTERVAL_MINIMUM // timedelta(microseconds=1)
        high = SCHEDULER_INTERVAL_MAXIMUM // timedelta(microseconds=1)
        if interval_us <= 0:
            found.append(
                _problem(
                    CheckProblemCode.DURATION_NOT_ABOVE_ZERO,
                    'config scheduler.check_interval',
                    f'check_interval is {timedelta(microseconds=interval_us)}; a duration is above zero',
                )
            )
        elif interval_us % _MICROSECONDS_PER_SECOND != 0:
            found.append(
                _problem(
                    CheckProblemCode.DURATION_NOT_WHOLE_SECONDS,
                    'config scheduler.check_interval',
                    f'check_interval is {timedelta(microseconds=interval_us)}; it is whole seconds from 1 to 60',
                )
            )
        elif not low <= interval_us <= high:
            found.append(
                _out_of_bound(
                    'config scheduler.check_interval',
                    f'check_interval is {timedelta(microseconds=interval_us)}; it is whole seconds from 1 to 60',
                )
            )
    return found
