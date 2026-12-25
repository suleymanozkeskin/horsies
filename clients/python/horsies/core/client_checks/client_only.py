"""Host problems of the two codes that only a Python body can have.

`OUTCOME_DISCARDED_WITHOUT_IGNORE` and `DECLARED_ERROR_IS_FINAL` go to the core as host problems. The core gives the
severity. A discarded outcome is a finding: `check` names the line and `create` does not refuse the app. A final
declared error is a problem. This module does not give a severity. A cancel grace on a shared task with a `def` body is
a rule of the core (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`): the definitions send the seat kind and the grace as
declared.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast

from horsies._catalog.catalog import CheckProblemCode
from horsies._sites import class_site
from horsies.core.client_checks.body_read import body_place, parse_function_tree
from horsies.core.client_checks.names import dotted_name, resolve_name
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import Definitions


def _call_of_a_discard(value: ast.expr) -> ast.expr:
    """The call that gave the discarded value: with no `await` and no `.passed_up()`, which gives the same outcome."""
    match value:
        case ast.Await(value=awaited):
            return awaited
        case ast.Call(func=ast.Attribute(value=ast.Await(value=awaited), attr='passed_up')):
            return awaited
        case ast.Call(func=ast.Attribute(value=ast.Call() as call, attr='passed_up')):
            return call
        case _:
            return value


def scan_discarded_outcomes(function: Callable[..., object], subject: HostSubject) -> list[HostProblem]:
    """`OUTCOME_DISCARDED_WITHOUT_IGNORE`: a statement `_ = <call of horsies>` in the function.

    `_ = ...` is not a discard that horsies can see: `ignore(outcome)` is the one deliberate discard. A call is a call of
    horsies when its path starts at the first parameter of the function (the context, the attempt or the transaction) or
    at a name that resolves by identity to an app of horsies. A function with no readable source gives no problem here
    (`body_unreadable_problems` reports it). The tree is one that `read_body` already bounded.
    """
    from horsies._app import AsyncNoWaitApp
    from horsies._blocking import NoWaitApp

    fn_ast = parse_function_tree(function)
    if fn_ast is None:
        return []
    place = body_place(function)
    parameters = list(inspect.signature(function).parameters)
    roots: set[str] = {parameters[0]} if parameters else set[str]()
    findings: list[HostProblem] = []
    pending: list[ast.AST] = [fn_ast]
    while pending:
        node = pending.pop()
        pending.extend(ast.iter_child_nodes(node))
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if not (isinstance(target, ast.Name) and target.id == '_'):
            continue
        value = _call_of_a_discard(node.value)
        if not isinstance(value, ast.Call):
            continue
        path = dotted_name(value.func)
        if path is None or '.' not in path:
            continue
        root = path.split('.', 1)[0]
        resolved = resolve_name(root, function)
        if root in roots or isinstance(resolved, (AsyncNoWaitApp, NoWaitApp)):
            findings.append(
                host_problem(
                    CheckProblemCode.OUTCOME_DISCARDED_WITHOUT_IGNORE,
                    subject,
                    f'`_ = {path}(...)` drops the outcome; use `ignore(...)` to discard it on purpose',
                    None if place is None else place.site_of(node),
                )
            )
    return findings


def scan_declared_errors_final(error_map: Mapping[str, type], subject: HostSubject) -> list[HostProblem]:
    """`DECLARED_ERROR_IS_FINAL`: a declared error class marked `@final`. horsies gives the body an instance of a
    hidden subclass, to see whether the code looked at it; a final class has no subclass."""
    return [
        host_problem(
            CheckProblemCode.DECLARED_ERROR_IS_FINAL,
            subject,
            f'declared error {error_class.__name__} (code {code}) is marked final; remove `@final`',
            class_site(error_class),
        )
        for code, error_class in sorted(error_map.items())
        if getattr(error_class, '__final__', False) is True
    ]


_RESERVED_ERROR_MEMBERS: Mapping[str, str] = MappingProxyType(
    {'code': 'which tells the code of the error', 'passed_up': 'the method that passes the error up to the run'}
)
"""The members that every declared error has, so no data field has their names."""


def scan_reserved_error_fields(error_map: Mapping[str, type], subject: HostSubject) -> list[HostProblem]:
    """`ERROR_DATA_MEMBER_RESERVED`: a declared error with a data field that has the name of a member of every error."""
    return [
        host_problem(
            CheckProblemCode.ERROR_DATA_MEMBER_RESERVED,
            subject,
            f'declared error {error_class.__name__} (code {code}) has the data field `{field.name}`, {_RESERVED_ERROR_MEMBERS[field.name]}',
            class_site(error_class),
        )
        for code, error_class in sorted(error_map.items())
        if dataclasses.is_dataclass(error_class)
        for field in dataclasses.fields(error_class)
        if field.name in _RESERVED_ERROR_MEMBERS
    ]


def scan_declared_errors(error_map: Mapping[str, type], subject: HostSubject) -> list[HostProblem]:
    """The problems of the declared errors of one definition."""
    return [*scan_declared_errors_final(error_map, subject), *scan_reserved_error_fields(error_map, subject)]


def python_language_problems(definitions: Definitions) -> list[HostProblem]:
    """The two Python body checks, as host problems. The core gives the severity. A discarded outcome is a finding.

    It reads the source of each body and does no other I/O. A graph builder is not a body of these two checks.
    """
    from horsies._definitions import DatabaseStepTask, DurableFunction, Task

    found: list[HostProblem] = []
    for task in definitions._tasks:
        subject = HostSubject('TASK', name=task.name)
        if isinstance(task, Task):
            # SAFETY: the isinstance above narrows to `Task` with unknown type arguments; `Any` names them, and this code reads no type argument.
            typed_task = cast('Task[Any, Any, Any]', task)
            found.extend(scan_discarded_outcomes(typed_task._body, subject))
            found.extend(scan_declared_errors(typed_task._error_map, subject))
        elif isinstance(task, DatabaseStepTask):
            # SAFETY: the isinstance above narrows to `DatabaseStepTask` with unknown type arguments; `Any` names them, and this code reads no type argument.
            typed_step = cast('DatabaseStepTask[Any, Any, Any]', task)
            found.extend(scan_discarded_outcomes(typed_step._body, subject))
            found.extend(scan_declared_errors(typed_step._error_map, subject))
    for workflow in definitions._workflows:
        if isinstance(workflow, DurableFunction):
            # SAFETY: the isinstance above narrows to `DurableFunction` with unknown type arguments; `Any` names them, and this code reads no type argument.
            durable = cast('DurableFunction[Any, Any, Any]', workflow)
            subject = workflow_subject(durable.name, durable.version)
            found.extend(scan_declared_errors(durable._error_map, subject))
            found.extend(scan_discarded_outcomes(durable._body, subject))
    return found
