"""Host checks that read a definition: wire types, run limit keys, end hook inputs and schedule inputs."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import inspect
import typing
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, cast, get_origin

from horsies._catalog.catalog import CheckProblemCode
from horsies._reasons import HorsiesDefect
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject
from horsies.core.client_checks.union_forms import shared_json_forms
from horsies._outcomes import Err
from horsies.core.codec import check_wire_type, decode_bytes, encode_value, unwrap_type

if TYPE_CHECKING:
    from horsies._definitions import DatabaseStepTask, Definitions, DurableFunction, EndHook, Graph, KeyedRunLimit, RunLimit, Schedule, Task


def _check_wire_types_for(subject: HostSubject, types_list: Sequence[tuple[str, object]], problems: list[HostProblem]) -> None:
    """Each declared type crosses the wire, and no union inside it changes a value on the way."""
    for label, tp in types_list:
        place = f'{subject}.{label}'
        without_wire_form = check_wire_type(tp, subject=place)
        for sub, detail in without_wire_form:
            problems.append(host_problem(CheckProblemCode.TYPE_CANNOT_CROSS_WIRE, subject, f'{sub}: {detail}'))
        if without_wire_form:
            continue
        for shared in shared_json_forms(tp, subject=place):
            problems.append(host_problem(CheckProblemCode.UNION_MEMBERS_SHARE_JSON_FORM, subject, f'{shared.place}: {shared.detail}'))


# SAFETY: `input_type` is the declared input type of a definition, in any annotation form; `unwrap_type` and the isinstance checks below read the form and ignore one they cannot read.
def _check_run_limit_key(subject: HostSubject, run_limit: RunLimit | KeyedRunLimit | None, input_type: object, problems: list[HostProblem]) -> None:
    from horsies._definitions import KeyedRunLimit

    if not isinstance(run_limit, KeyedRunLimit) or run_limit._scope != 'INPUT_FIELD':
        return
    field = run_limit._field
    if field is None:
        raise HorsiesDefect('check.run_limit', 'core fact missing: a run limit keyed by input field names no field')
    u = unwrap_type(input_type)
    if isinstance(u, type) and dataclasses.is_dataclass(u):
        names = {f.name for f in dataclasses.fields(u)}
        if field not in names:
            problems.append(
                host_problem(
                    CheckProblemCode.RUN_LIMIT_KEY_OF_ANOTHER_INPUT,
                    subject,
                    f'run_limit field {field!r} does not exist on input type {u.__name__}',
                )
            )
    if run_limit._key_fn is not None:
        try:
            hints = typing.get_type_hints(run_limit._key_fn)
            params = list(inspect.signature(run_limit._key_fn).parameters)
            if params and params[0] in hints:
                fn_in = unwrap_type(hints[params[0]])
                if (
                    isinstance(fn_in, type)
                    and isinstance(u, type)
                    and u is not object
                    and fn_in is not object
                    and not issubclass(u, fn_in)
                ):
                    problems.append(
                        host_problem(
                            CheckProblemCode.RUN_LIMIT_KEY_OF_ANOTHER_INPUT,
                            subject,
                            f'key function expects {fn_in.__name__}, but definition input is {u.__name__}',
                        )
                    )
        # kein-slop: ignore[no-swallowed-failure] -- a key function whose hints cannot be resolved (a forward reference to a name that is not importable here, a callable without a signature) has no input type to compare: the check has nothing to report
        except (NameError, AttributeError, TypeError, ValueError):
            pass


def _check_end_hooks_host(
    subject: HostSubject, hooks: Sequence[EndHook], *, is_run_hook: bool, problems: list[HostProblem]
) -> None:
    from horsies._context import RunEndHookInput, StepEndHookInput

    expected_origin = RunEndHookInput if is_run_hook else StepEndHookInput
    for hook in hooks:
        target_in = unwrap_type(getattr(hook._target, '_input_type', object))
        if target_in is object or target_in is Any:
            continue
        origin = get_origin(target_in)
        if target_in is not expected_origin and origin is not expected_origin:
            problems.append(
                host_problem(
                    CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH,
                    subject,
                    f'end hook target {hook._target.name!r} expects {target_in!r}, not {expected_origin.__name__}',
                )
            )


def _check_task_host(task: Task[Any, Any, Any], problems: list[HostProblem]) -> None:
    subject = HostSubject('TASK', name=task.name)
    _check_wire_types_for(
        subject,
        [
            ('input', task._input_type),
            ('output', task._ok_type),
            ('error', task._err_type),
            *((f'published:{p.name}', p._value_type) for p in task._published),
        ],
        problems,
    )
    _check_run_limit_key(subject, task._run_limit, task._input_type, problems)


def _check_db_step_host(task: DatabaseStepTask[Any, Any, Any], problems: list[HostProblem]) -> None:
    subject = HostSubject('TASK', name=task.name)
    _check_wire_types_for(
        subject,
        [('input', task._input_type), ('output', task._ok_type), ('error', task._err_type)],
        problems,
    )


def _check_durable_host(wf: DurableFunction[Any, Any, Any], problems: list[HostProblem]) -> None:
    subject = workflow_subject(wf.name, wf.version)
    _check_wire_types_for(
        subject,
        [
            ('input', wf._input_type),
            ('output', wf._ok_type),
            ('error', wf._err_type),
            *((f'published:{p.name}', p._value_type) for p in wf._published),
            *((f'signal:{s.__name__}', s) for s in wf._signals),
        ],
        problems,
    )
    _check_run_limit_key(subject, wf._run_limit, wf._input_type, problems)
    _check_end_hooks_host(subject, wf._end_hooks, is_run_hook=True, problems=problems)


def _check_graph_host_types(wf: Graph[Any, Any], problems: list[HostProblem]) -> None:
    subject = workflow_subject(wf.name, wf.version)
    _check_wire_types_for(
        subject,
        [
            ('input', wf._input_type),
            ('output', wf._ok_type),
            *((f'published:{p.name}', p._value_type) for p in wf._published),
            *((f'signal:{s.__name__}', s) for s in wf._signals),
        ],
        problems,
    )
    _check_run_limit_key(subject, wf._run_limit, wf._input_type, problems)
    _check_end_hooks_host(subject, wf._end_hooks, is_run_hook=True, problems=problems)


def _check_schedule_host(sched: Schedule, problems: list[HostProblem]) -> None:
    subject = HostSubject('SCHEDULE', name=sched._name)
    encoded = encode_value(sched._input)
    if isinstance(encoded, Err):
        problems.append(
            host_problem(
                CheckProblemCode.SCHEDULE_INPUT_DOES_NOT_FIT,
                subject,
                f'schedule input does not fit target {sched._target.name!r}: {encoded.error.message}',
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
            )
        )


def read_definition_problems(definitions: Definitions) -> list[HostProblem]:
    """The host problems that a read of the definitions finds (wire types, run limit keys, end hook inputs, schedule
    inputs). Does not run a builder and does not scan a body."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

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
    for schedule in definitions._schedules:
        _check_schedule_host(schedule, problems)
    return problems
