"""Host problems of the three codes that only a Python body can have.

`OUTCOME_DISCARDED_WITHOUT_IGNORE`, `DECLARED_ERROR_IS_FINAL` and `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK` go to the
core as host problems. The core gives the severity. A discarded outcome is a finding: `check` names the line and
`create` does not refuse the app. The other two codes are problems. This module does not give a severity.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import inspect
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

from horsies._catalog.catalog import CheckProblemCode
from horsies.core.client_checks.body_read import parse_function_tree
from horsies.core.client_checks.names import dotted_name, resolve_name
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import Definitions, Task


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
        value = node.value.value if isinstance(node.value, ast.Await) else node.value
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
                    f'line {node.lineno}: `_ = {path}(...)` drops the outcome; use `ignore(...)` to discard it on purpose',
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
        )
        for code, error_class in sorted(error_map.items())
        if getattr(error_class, '__final__', False) is True
    ]


def scan_cancel_grace_on_blocking_shared_task(task: Task[Any, Any, Any]) -> list[HostProblem]:
    """`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`: a shared task with a `def` body takes no `cancel_grace`: a thread seat
    cannot be cancelled."""
    from horsies._definitions import ExecutionKind

    execution = task._execution
    if execution.kind is ExecutionKind.SHARED_THREAD and execution._cancel_grace is not None:
        return [
            host_problem(
                CheckProblemCode.CANCEL_GRACE_ON_BLOCKING_SHARED_TASK,
                HostSubject('TASK', name=task.name),
                'a shared task with a `def` body runs on a thread seat that cannot be cancelled; remove `cancel_grace`',
            )
        ]
    return []


def python_language_problems(definitions: Definitions) -> list[HostProblem]:
    """The three Python body checks, as host problems. The core gives the severity. A discarded outcome is a finding.

    It reads the source of each body and does no other I/O. A graph builder is not a body of these three checks.
    """
    from horsies._definitions import DatabaseStepTask, DurableFunction, Task

    found: list[HostProblem] = []
    for task in definitions._tasks:
        subject = HostSubject('TASK', name=task.name)
        if isinstance(task, Task):
            # SAFETY: the isinstance above narrows to `Task` with unknown type arguments; `Any` names them, and this code reads no type argument.
            typed_task = cast('Task[Any, Any, Any]', task)
            found.extend(scan_discarded_outcomes(typed_task._body, subject))
            found.extend(scan_declared_errors_final(typed_task._error_map, subject))
            found.extend(scan_cancel_grace_on_blocking_shared_task(typed_task))
        elif isinstance(task, DatabaseStepTask):
            # SAFETY: the isinstance above narrows to `DatabaseStepTask` with unknown type arguments; `Any` names them, and this code reads no type argument.
            typed_step = cast('DatabaseStepTask[Any, Any, Any]', task)
            found.extend(scan_discarded_outcomes(typed_step._body, subject))
            found.extend(scan_declared_errors_final(typed_step._error_map, subject))
    for workflow in definitions._workflows:
        if isinstance(workflow, DurableFunction):
            # SAFETY: the isinstance above narrows to `DurableFunction` with unknown type arguments; `Any` names them, and this code reads no type argument.
            durable = cast('DurableFunction[Any, Any, Any]', workflow)
            subject = workflow_subject(durable.name, durable.version)
            found.extend(scan_declared_errors_final(durable._error_map, subject))
            found.extend(scan_discarded_outcomes(durable._body, subject))
    return found
