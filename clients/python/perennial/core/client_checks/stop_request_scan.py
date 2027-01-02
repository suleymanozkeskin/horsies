"""The scan of the body of a task that leaves a stop request to its body (`OnStopRequest.LEAVE_TO_BODY`).

Perennial does not kill such a body after a cancel. A body that never asks for the stop request runs to its end, so the check
names it. The finding refuses nothing: a body can give its attempt to code that the scan does not read.
"""

from __future__ import annotations

import ast
import dataclasses
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Final, Self

from perennial._catalog.catalog import CheckProblemCode
from perennial._sites import SourceSite, source_site_of
from perennial.core.client_checks.body_read import body_unreadable_problems, parse_function_tree
from perennial.core.client_checks.handle_scan import HandleScanner
from perennial.core.client_checks.subject import HostProblem, HostSubject, host_problem

if TYPE_CHECKING:
    from perennial._definitions import Task


_STOP_REQUEST_METHODS: Final[frozenset[str]] = frozenset({'stop_request', 'wait_stop_request'})
"""The methods of the attempt that give the stop request."""


@dataclasses.dataclass(slots=True)
class _AttemptUses:
    """What the scan saw of the attempt of a body."""

    reads_stop_request: bool = False
    passed_on: list[SourceSite | None] = dataclasses.field(default_factory=list[SourceSite | None])


def unread_stop_request_problems(task: Task[Any, Any, Any]) -> list[HostProblem]:
    """`STOP_REQUEST_NOT_READ` when `task` is isolated and leaves a stop request to its body, and the body and the
    functions that get its attempt never name a method of `_STOP_REQUEST_METHODS`. A body with no readable source is
    `BODY_SOURCE_NOT_AVAILABLE` or `BODY_SCAN_BOUND_REACHED`. No problem for a task of another kind: the core refuses the
    choice on a shared task."""
    from perennial._definitions import ExecutionKind, OnStopRequest

    body = task._body  # pyright: ignore[reportPrivateUsage]  # SAFETY: a scan of this package reads its own definition class; the API has no public reader for this member
    execution = task._execution  # pyright: ignore[reportPrivateUsage]  # SAFETY: a scan of this package reads its own definition class; the API has no public reader for this member
    on_stop_request = execution._on_stop_request  # pyright: ignore[reportPrivateUsage]  # SAFETY: a scan of this package reads its own definition class; the API has no public reader for this member
    if execution.kind is not ExecutionKind.ISOLATED or on_stop_request is not OnStopRequest.LEAVE_TO_BODY:
        return []
    subject = HostSubject('TASK', name=task.name)
    tree = parse_function_tree(body)
    if tree is None:
        return body_unreadable_problems(body, subject)
    uses = _AttemptUses()
    _AttemptScanner(body, tree, uses).scan(tree)
    if uses.reads_stop_request:
        return []
    if uses.passed_on:
        detail = (
            'the task leaves a stop request to its body, and the check finds no call of attempt.stop_request() or '
            'attempt.wait_stop_request(); the body gives its attempt to code that the check does not read, so make sure that '
            'this code asks for the stop request'
        )
        return [host_problem(CheckProblemCode.STOP_REQUEST_NOT_READ, subject, detail, uses.passed_on[0] or source_site_of(task))]
    detail = (
        'the task leaves a stop request to its body, and the body never calls attempt.stop_request() or '
        'attempt.wait_stop_request(): after a cancel the body runs to its end'
    )
    return [host_problem(CheckProblemCode.STOP_REQUEST_NOT_READ, subject, detail, source_site_of(task))]


class _AttemptScanner(HandleScanner):
    """The scan of the body, or of a plain function that gets its attempt."""

    __slots__ = ('_uses',)

    def __init__(self, function: Callable[..., object], function_tree: ast.AST, uses: _AttemptUses) -> None:
        super().__init__(function, function_tree)
        self._uses = uses

    def _scanner_of_helper(self, function: Callable[..., object], function_tree: ast.AST) -> Self:
        return type(self)(function, function_tree, self._uses)

    def _is_read_by_its_call(self, method: str) -> bool:
        return False  # The scan asks only whether the body names such a method: a method as a value counts too.

    def _handle_passed_on(self, node: ast.expr) -> None:
        self._uses.passed_on.append(self._site_of(node))

    def _scan_tree(self, root: ast.AST) -> None:
        pending: list[ast.AST] = [root]
        while pending:
            node = pending.pop()
            match node:
                case ast.Assign(targets=[ast.Name(id='_')], value=value):
                    self._note_discard(value)
                case ast.Attribute() | ast.Name(ctx=ast.Load()):
                    if isinstance(node, ast.Attribute) and node.attr in _STOP_REQUEST_METHODS and self._is_handle(node.value):
                        self._uses.reads_stop_request = True
                    self._check_handle_use(node)
                case ast.Call():
                    self._called_members.add(id(node.func))
                    if self._method_of_handle(node) is None:
                        self._follow_helper(node)
                case _:
                    pass
            pending.extend(reversed(list(ast.iter_child_nodes(node))))
