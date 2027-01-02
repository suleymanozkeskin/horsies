"""Host checks that read a definition: wire types, run limit keys, end hook inputs and schedule inputs."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import enum
import types
import typing
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast, get_args, get_origin

from perennial._catalog.catalog import CheckProblemCode
from perennial._reasons import PerennialDefect
from perennial._sites import SourceSite, source_site_of
from perennial.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject
from perennial.core.client_checks.union_forms import shared_json_forms
from perennial._outcomes import Err
from perennial.core.codec import (
    check_wire_type,
    decode_bytes,
    encode_value,
    extract_signal_reply_type,
    is_never_type,
    is_none_type,
    is_record_class,
    member_names_of_wire_type,
    member_type_of_record,
    unwrap_type,
)

if TYPE_CHECKING:
    from perennial._context import RunEndHookInput, StepEndHookInput
    from perennial._definitions import AnySignal, DatabaseStepTask, Definitions, DurableFunction, EndHook, Graph, KeyedRunLimit, RunLimit, Schedule, Task


def _check_wire_types_for(
    subject: HostSubject, types_list: Sequence[tuple[str, object]], site: SourceSite | None, problems: list[HostProblem]
) -> None:
    """Each declared type crosses the wire, and no union inside it changes a value on the way."""
    for label, tp in types_list:
        place = f'{subject}.{label}'
        without_wire_form = check_wire_type(tp, subject=place)
        problems.extend(
            host_problem(CheckProblemCode.TYPE_CANNOT_CROSS_WIRE, subject, f'{sub}: {detail}', site)
            for sub, detail in without_wire_form
        )
        if without_wire_form:
            continue
        problems.extend(
            host_problem(CheckProblemCode.UNION_MEMBERS_SHARE_JSON_FORM, subject, f'{shared.place}: {shared.detail}', site)
            for shared in shared_json_forms(tp, subject=place)
        )


# SAFETY: `input_type` is the declared input type of a definition, in any annotation form; `_input_that_lacks` reads the form and ignores one it cannot read.
def _check_run_limit_key(
    subject: HostSubject,
    run_limit: RunLimit | KeyedRunLimit | None,
    input_type: object,
    site: SourceSite | None,
    problems: list[HostProblem],
) -> None:
    from perennial._definitions import KeyedRunLimit

    if not isinstance(run_limit, KeyedRunLimit) or run_limit._scope != 'INPUT_FIELD':
        return
    field = run_limit._field
    if field is None:
        raise PerennialDefect('check.run_limit', 'core fact missing: a run limit keyed by input field names no field')
    lacking = _input_that_lacks(input_type, field)
    if lacking is not None:
        problems.append(
            host_problem(
                CheckProblemCode.RUN_LIMIT_KEY_OF_ANOTHER_INPUT,
                subject,
                f'the key of the run limit is the input field `{field}`, and the input does not have it: {lacking}',
                site,
            )
        )
        return
    no_key = _field_gives_no_key(input_type, field)
    if no_key is not None:
        problems.append(
            host_problem(
                CheckProblemCode.RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER,
                subject,
                f'the key of the run limit is the input field `{field}`, and {no_key}; a key is a text or an integer',
                site,
            )
        )


# SAFETY: `input_type` is the declared input type of a definition, in any annotation form.
def _input_that_lacks(input_type: object, field: str) -> str | None:
    """The input type that does not have the top-level field `field`, with the fields that it has. `None`: each type of the
    input has it, or a type names no closed list of fields (a mapping, the input of an end hook)."""
    pending = [input_type]
    while pending:
        part = unwrap_type(pending.pop())
        if get_origin(part) in (typing.Union, types.UnionType):
            pending.extend(member for member in get_args(part) if not is_none_type(member))
            continue
        names = member_names_of_wire_type(part)
        if names is not None and field not in names:
            name = part.__name__ if isinstance(part, type) else repr(part)
            return f'{name} has {", ".join(names)}' if names else f'{name} has no fields'
    return None


# SAFETY: `input_type` is the declared input type of a definition, in any annotation form.
def _field_gives_no_key(input_type: object, field: str) -> str | None:
    """Why a value of the top-level field `field` can be no text and no integer in the JSON form of the input. `None`:
    each value of it is one, or the type does not tell (`Any`, a type variable)."""
    pending = [input_type]
    while pending:
        part = unwrap_type(pending.pop())
        if get_origin(part) in (typing.Union, types.UnionType):
            pending.extend(member for member in get_args(part) if not is_none_type(member))
            continue
        declared = member_type_of_record(part, field)
        if declared is None:
            continue
        if get_origin(declared) is typing.NotRequired or field in getattr(part, '__optional_keys__', ()):
            return 'the input can leave it out'
        refused = _type_gives_no_key(declared)
        if refused is not None:
            return refused
    return None


_CONTAINER_TYPES: Final[tuple[object, ...]] = (
    list, tuple, set, frozenset, dict, Sequence, Mapping, typing.Sequence, typing.Mapping,
)


# SAFETY: `declared` is the type of a field, in any annotation form.
def _type_gives_no_key(declared: object) -> str | None:
    """Why a value of the type `declared` can be no text and no integer in JSON, or `None` as in `_field_gives_no_key`."""
    pending = [declared]
    while pending:
        part = unwrap_type(pending.pop())
        origin = get_origin(part)
        if is_none_type(part):
            return 'its value can be `None`'
        if origin in (typing.Union, types.UnionType):
            pending.extend(get_args(part))
        elif part is bool or part is float or is_record_class(origin or part):
            return f'its type is {_type_name(part)}'
        elif any(known in (part, origin) for known in _CONTAINER_TYPES):
            return f'its type is {_type_name(part)}'
        elif origin is Literal:
            pending.extend(_type_of_value(value) for value in get_args(part))
        elif isinstance(part, type) and issubclass(part, enum.Enum):
            pending.extend(_type_of_value(member.value) for member in part)
    return None


# SAFETY: `value` is a literal value or the value of an enum member, of any type.
def _type_of_value(value: object) -> object:
    return None if value is None else type(value)


# SAFETY: `part` is a type expression.
def _type_name(part: object) -> str:
    return part.__name__ if isinstance(part, type) and get_origin(part) is None else repr(part)


def end_hook_input_problems(
    subject: HostSubject,
    hooks: Sequence[EndHook],
    expected: type[RunEndHookInput[Any, Any, Any] | StepEndHookInput[Any, Any, Any]],
    site: SourceSite | None,
    node: str = '',
) -> list[HostProblem]:
    """`END_HOOK_INPUT_TYPE_MISMATCH`: a hook whose target does not take `expected`, the input that Perennial gives it.
    `node` names the graph node of the hooks; empty for the hooks of a run. `site`: the definition, or the node."""
    problems: list[HostProblem] = []
    for hook in hooks:
        target_in = unwrap_type(getattr(hook._target, '_input_type', object))
        if target_in is object or target_in is Any:
            continue
        origin = get_origin(target_in)
        if target_in is not expected and origin is not expected:
            problems.append(
                host_problem(
                    CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH,
                    subject,
                    f'{node}end hook target {hook._target.name!r} expects {target_in!r}, not {expected.__name__}',
                    site,
                )
            )
    return problems


# SAFETY: a signal class has a reply type of any annotation form (`Signal[R]`); a signal with no reply has none.
def _reply_types(signals: Sequence[type[AnySignal]]) -> list[tuple[str, object]]:
    """The reply type of each signal that has one, with its place."""
    replies = [(f'signal:{signal.__name__}.reply', extract_signal_reply_type(signal)) for signal in signals]
    return [(place, reply) for place, reply in replies if not is_never_type(reply)]


def _check_task_host(task: Task[Any, Any, Any], problems: list[HostProblem]) -> None:
    subject = HostSubject('TASK', name=task.name)
    site = source_site_of(task)
    _check_wire_types_for(
        subject,
        [
            ('input', task._input_type),
            ('output', task._ok_type),
            ('error', task._err_type),
            *((f'published:{p.name}', p._value_type) for p in task._published),
        ],
        site,
        problems,
    )
    _check_run_limit_key(subject, task._run_limit, task._input_type, site, problems)


def _check_db_step_host(task: DatabaseStepTask[Any, Any, Any], problems: list[HostProblem]) -> None:
    subject = HostSubject('TASK', name=task.name)
    _check_wire_types_for(
        subject,
        [('input', task._input_type), ('output', task._ok_type), ('error', task._err_type)],
        source_site_of(task),
        problems,
    )


def _check_durable_host(wf: DurableFunction[Any, Any, Any], problems: list[HostProblem]) -> None:
    from perennial._context import RunEndHookInput

    subject = workflow_subject(wf.name, wf.version)
    site = source_site_of(wf)
    _check_wire_types_for(
        subject,
        [
            ('input', wf._input_type),
            ('output', wf._ok_type),
            ('error', wf._err_type),
            *((f'published:{p.name}', p._value_type) for p in wf._published),
            *((f'signal:{s.__name__}', s) for s in wf._signals),
            *_reply_types(wf._signals),
        ],
        site,
        problems,
    )
    _check_run_limit_key(subject, wf._run_limit, wf._input_type, site, problems)
    problems.extend(end_hook_input_problems(subject, wf._end_hooks, RunEndHookInput, site))


def _check_graph_host_types(wf: Graph[Any, Any], problems: list[HostProblem]) -> None:
    from perennial._context import RunEndHookInput

    subject = workflow_subject(wf.name, wf.version)
    site = source_site_of(wf)
    _check_wire_types_for(
        subject,
        [
            ('input', wf._input_type),
            ('output', wf._ok_type),
            *((f'published:{p.name}', p._value_type) for p in wf._published),
            *((f'signal:{s.__name__}', s) for s in wf._signals),
            *_reply_types(wf._signals),
        ],
        site,
        problems,
    )
    _check_run_limit_key(subject, wf._run_limit, wf._input_type, site, problems)
    problems.extend(end_hook_input_problems(subject, wf._end_hooks, RunEndHookInput, site))


def _check_schedule_host(sched: Schedule, problems: list[HostProblem]) -> None:
    subject = HostSubject('SCHEDULE', name=sched._name)
    encoded = encode_value(sched._input)
    if isinstance(encoded, Err):
        problems.append(
            host_problem(
                CheckProblemCode.SCHEDULE_INPUT_DOES_NOT_FIT,
                subject,
                f'schedule input does not fit target {sched._target.name!r}: {encoded.error.message}',
                sched._site,
            )
        )
        return
    decoded = decode_bytes(encoded.value, sched._target._input_type)
    if isinstance(decoded, Err):
        problems.append(
            host_problem(
                CheckProblemCode.SCHEDULE_INPUT_DOES_NOT_FIT,
                subject,
                f'schedule input does not fit target {sched._target.name!r}: {decoded.error.message}',
                sched._site,
            )
        )


def read_definition_problems(definitions: Definitions) -> list[HostProblem]:
    """The host problems that a read of the definitions finds (wire types, run limit keys, end hook inputs, schedule
    inputs). Does not run a builder and does not scan a body."""
    from perennial._definitions import DatabaseStepTask, DurableFunction, Graph, Task, code_schedules_of

    problems: list[HostProblem] = []
    for task in definitions._tasks:
        if isinstance(task, Task):
            # SAFETY: the isinstance above narrows to `Task` with unknown type arguments; `Any` names them, and this code reads no type argument.
            _check_task_host(cast('Task[Any, Any, Any]', task), problems)
        elif isinstance(task, DatabaseStepTask):
            # SAFETY: the isinstance above narrows to `DatabaseStepTask` with unknown type arguments; `Any` names them, and this code reads no type argument.
            _check_db_step_host(cast('DatabaseStepTask[Any, Any, Any]', task), problems)
    for workflow in definitions._workflows:
        if isinstance(workflow, DurableFunction):
            # SAFETY: the isinstance above narrows to `DurableFunction` with unknown type arguments; `Any` names them, and this code reads no type argument.
            _check_durable_host(cast('DurableFunction[Any, Any, Any]', workflow), problems)
        elif isinstance(workflow, Graph):
            # SAFETY: the isinstance above narrows to `Graph` with unknown type arguments; `Any` names them, and this code reads no type argument.
            _check_graph_host_types(cast('Graph[Any, Any]', workflow), problems)
    for schedule in code_schedules_of(definitions):
        _check_schedule_host(schedule, problems)
    return problems
