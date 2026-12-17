"""Problems of the codes that the core catalog does not hold yet (CLIENT-SIDE until a later core package adds them).

`OUTCOME_DISCARDED_WITHOUT_IGNORE`, `DECLARED_ERROR_IS_FINAL` and `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK` are not host
problems: the core refuses a code that is not a client check code. The client gives them their severity, `create`
refuses on a `PROBLEM` of them, and `check` lists all of them.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Literal, cast

from horsies.core.client_checks.body_read import parse_function_tree
from horsies.core.client_checks.names import dotted_name, resolve_name
from horsies.core.client_checks.subject import HostSubject, workflow_subject

if TYPE_CHECKING:
    from horsies._definitions import Definitions, Retry, Task


def scan_discarded_outcomes(function: Callable[..., Any], subject: HostSubject) -> list[ClientOnlyProblem]:
    """`OUTCOME_DISCARDED_WITHOUT_IGNORE`: a statement `_ = <call of horsies>` in the function.

    `_ = ...` is not a discard that horsies can see: `ignore(outcome)` is the one deliberate discard. A call is a call of
    horsies when its path starts at the first parameter of the function (the context, the attempt or the transaction) or
    at a name that resolves by identity to an app of horsies. A function with no readable source gives no finding here
    (`body_unreadable_problems` reports it).

    CLIENT-SIDE: the core catalog does not hold this code yet, so it is not sent to the core as a host problem.
    """
    from horsies._app import AsyncNoWaitApp
    from horsies._blocking import NoWaitApp

    fn_ast = parse_function_tree(function)
    if fn_ast is None:
        return []
    parameters = list(inspect.signature(function).parameters)
    roots: set[str] = {parameters[0]} if parameters else set[str]()
    findings: list[ClientOnlyProblem] = []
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
                ClientOnlyProblem(
                    code='OUTCOME_DISCARDED_WITHOUT_IGNORE',
                    severity='FINDING',
                    subject=subject,
                    detail=f'line {node.lineno}: `_ = {path}(...)` drops the outcome; use `ignore(...)` to discard it on purpose',
                )
            )
    return findings


# --- Codes that the core catalog does not hold yet (CLIENT-SIDE until a later core package adds them)

ClientOnlySeverity = Literal['PROBLEM', 'FINDING']


@dataclasses.dataclass(frozen=True)
class ClientOnlyProblem:
    """A problem of a code that the core catalog does not hold yet (`OUTCOME_DISCARDED_WITHOUT_IGNORE`,
    `DECLARED_ERROR_IS_FINAL`, `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). The client gives it its severity."""

    code: str
    severity: ClientOnlySeverity
    subject: HostSubject
    detail: str


def scan_declared_errors_final(error_map: Mapping[str, type], subject: HostSubject) -> list[ClientOnlyProblem]:
    """`DECLARED_ERROR_IS_FINAL`: a declared error class marked `@final`. horsies gives the body an instance of a
    hidden subclass, to see whether the code looked at it; a final class has no subclass."""
    return [
        ClientOnlyProblem(
            code='DECLARED_ERROR_IS_FINAL',
            severity='PROBLEM',
            subject=subject,
            detail=f'declared error {error_class.__name__} (code {code}) is marked final; remove `@final`',
        )
        for code, error_class in sorted(error_map.items())
        if getattr(error_class, '__final__', False) is True
    ]


def scan_cancel_grace_on_blocking_shared_task(task: Task[Any, Any, Any]) -> list[ClientOnlyProblem]:
    """`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`: a shared task with a `def` body takes no `cancel_grace`: a thread seat
    cannot be cancelled."""
    from horsies._definitions import ExecutionKind

    execution = task._execution
    if execution.kind is ExecutionKind.SHARED_THREAD and execution._cancel_grace is not None:
        return [
            ClientOnlyProblem(
                code='CANCEL_GRACE_ON_BLOCKING_SHARED_TASK',
                severity='PROBLEM',
                subject=HostSubject('TASK', name=task.name),
                detail='a shared task with a `def` body runs on a thread seat that cannot be cancelled; remove `cancel_grace`',
            )
        ]
    return []


def scan_retry_on_unhandled_maybe_outcome(retry: Retry | None, subject: HostSubject) -> list[ClientOnlyProblem]:
    """`RETRY_ON_UNHANDLED_MAYBE_OUTCOME`: a retry policy that names `BuiltInCode.UNHANDLED_MAYBE_OUTCOME`. A forgotten
    Maybe outcome may come from an unkeyed call, and a retry would write twice, so no retry takes this end.

    CLIENT-SIDE until the core has the code: then the core refuses the policy at `create` and this scan is deleted.
    """
    from horsies._reasons import BuiltInCode

    if retry is None or BuiltInCode.UNHANDLED_MAYBE_OUTCOME not in retry._on:
        return []
    return [
        ClientOnlyProblem(
            code='RETRY_ON_UNHANDLED_MAYBE_OUTCOME',
            severity='PROBLEM',
            subject=subject,
            detail='the retry policy names UNHANDLED_MAYBE_OUTCOME; a forgotten Maybe outcome may come from an unkeyed '
            'call, and a retry would write twice. Remove it from `on`',
        )
    ]


def client_only_problems(definitions: Definitions) -> list[ClientOnlyProblem]:
    """The problems of the four codes that only the client knows until a later core package adds them to the
    catalog. CLIENT-SIDE and marked: `create` refuses on a `PROBLEM` of this list, `check` lists all of them.
    When the core has the codes, this function goes into `check_definitions_host` and is deleted here."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Task

    found: list[ClientOnlyProblem] = []
    for task in definitions._tasks:
        subject = HostSubject('TASK', name=task.name)
        if isinstance(task, Task):
            typed_task = cast('Task[Any, Any, Any]', task)
            found.extend(scan_discarded_outcomes(typed_task._body, subject))
            found.extend(scan_declared_errors_final(typed_task._error_map, subject))
            found.extend(scan_cancel_grace_on_blocking_shared_task(typed_task))
            found.extend(scan_retry_on_unhandled_maybe_outcome(typed_task._retry, subject))
        elif isinstance(task, DatabaseStepTask):
            typed_step = cast('DatabaseStepTask[Any, Any, Any]', task)
            found.extend(scan_discarded_outcomes(typed_step._body, subject))
            found.extend(scan_declared_errors_final(typed_step._error_map, subject))
            found.extend(scan_retry_on_unhandled_maybe_outcome(typed_step._retry, subject))
    for workflow in definitions._workflows:
        if isinstance(workflow, DurableFunction):
            durable = cast('DurableFunction[Any, Any, Any]', workflow)
            subject = workflow_subject(durable.name, durable.version)
            found.extend(scan_declared_errors_final(durable._error_map, subject))
            found.extend(scan_discarded_outcomes(durable._body, subject))
    return found

