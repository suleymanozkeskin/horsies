"""The problems of the settings and of the definitions that the core check cannot see.

The core owns every bound of the definitions: the bridge reads each declared number wide and the check refuses a number
outside its bound (`VALUE_OUT_OF_BOUND`). Here are only the causes that stop before the core check: a name or a url that
UTF-8 cannot encode (`NAME_INVALID`, `DATABASE_URL_MALFORMED`), an error code that is not text
(`ERROR_CODE_TEXT_INVALID`), and the settings of the app that the bridge reads in a fixed width (`VALUE_OUT_OF_BOUND`
with the bound of the API model, `definitions.toml`). Every function reads its arguments and does no I/O. The problems
are public `ConfigProblem`s, not host problems: a host problem carries a code of the client only.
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
    from horsies._definitions import DatabaseStepTask, Definitions, Task

METRICS_PORT_MINIMUM: Final[int] = 1
METRICS_PORT_MAXIMUM: Final[int] = 65_535

SCHEDULER_INTERVAL_MINIMUM: Final[timedelta] = timedelta(seconds=1)
SCHEDULER_INTERVAL_MAXIMUM: Final[timedelta] = timedelta(seconds=60)
"""The scheduler check interval is whole seconds from 1 to 60."""

WIRE_INTEGER_MAXIMUM: Final[int] = 18_446_744_073_709_551_615
"""The widest unsigned field of the core: no setting is above it, and no setting is negative."""

_MICROSECONDS_PER_SECOND: Final[int] = 1_000_000



def _problem(code: CheckProblemCode, subject: str, detail: str) -> ConfigProblem:
    from horsies._app import CheckSubject, ConfigProblem

    return ConfigProblem(code=code, severity='PROBLEM', subject=CheckSubject(text=subject), detail=detail)


def _out_of_bound(subject: str, detail: str) -> ConfigProblem:
    return _problem(CheckProblemCode.VALUE_OUT_OF_BOUND, subject, detail)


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


def _task_problems(task: Task[object, object, object] | DatabaseStepTask[object, object, object]) -> list[ConfigProblem]:
    subject = f'task {task.name}'
    problems = _name_problems(subject, task.name)
    problems.extend(_error_code_problems(subject, task._err_type))
    return problems


@dataclasses.dataclass(frozen=True)
class DefinitionBounds:
    """The problems of the definitions that the core cannot see, and whether the core can read the definitions at all.
    The core cannot read a name that UTF-8 cannot encode: its check is not asked then (the bridge cannot hand the name
    over)."""

    problems: tuple[ConfigProblem, ...]
    core_can_read: bool


def definition_bounds(definitions: Definitions) -> DefinitionBounds:
    """The problems of `definitions` that the core cannot see: each name that UTF-8 cannot encode (a task, a workflow, a
    schedule, then each distinct queue name) and each declared error code that is not text. The core checks every
    number of the definitions (priorities, caps, timeouts, cancel graces, retry policies) itself."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    found: list[ConfigProblem] = []
    queue_names: list[str] = []
    for task in definitions._tasks:
        if isinstance(task, Task):
            typed_task = cast('Task[object, object, object]', task)
            found.extend(_task_problems(typed_task))
            queue_names.append(typed_task._execution._queue._name)
        elif isinstance(task, DatabaseStepTask):
            found.extend(_task_problems(cast('DatabaseStepTask[object, object, object]', task)))
    for workflow in definitions._workflows:
        if isinstance(workflow, (DurableFunction, Graph)):
            typed_workflow = cast('DurableFunction[object, object, object] | Graph[object, object]', workflow)
            found.extend(_name_problems(f'workflow {workflow.name}', workflow.name))
            found.extend(_error_code_problems(f'workflow {workflow.name}', typed_workflow._err_type))
            queue_names.append(typed_workflow._execution._queue._name)
    for schedule in definitions._schedules:
        found.extend(_name_problems(f'schedule {schedule._name}', schedule._name))
    for queue_name in dict.fromkeys(queue_names):
        found.extend(_name_problems(f'queue {queue_name}', queue_name))
    name_unencodable = any(problem.code is CheckProblemCode.NAME_INVALID for problem in found)
    return DefinitionBounds(problems=tuple(found), core_can_read=not name_unencodable)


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


def config_bound_problems(config: Mapping[str, object]) -> list[ConfigProblem]:
    """The bound problems of the compiled settings (`compile_client_config`), which are not declarations and which the
    bridge reads in a fixed width: a number outside the width of its field, a metrics port outside 1 to 65535, a
    scheduler interval that is not whole seconds from 1 to 60, and a name or a url that UTF-8 cannot encode. The cluster
    settings are part of the definitions, whose numbers the core checks."""
    from horsies._app import LogFormat

    found: list[ConfigProblem] = []
    for key in ('database', 'scheduler', 'app_databases', 'worker'):
        _integer_problems(key, config.get(key), found)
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
