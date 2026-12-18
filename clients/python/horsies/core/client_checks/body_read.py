"""Reading and parsing the source of a body, with the bounds of one scan."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
import textwrap
from collections.abc import Callable
from typing import Final

from horsies._catalog.catalog import CheckProblemCode
from horsies.core.client_checks.subject import HostProblem, HostSubject, host_problem

BODY_SCAN_SOURCE_MAXIMUM_BYTES: Final[int] = 1_048_576
"""The largest body source that one scan reads (the memory and time of one scan)."""

BODY_SCAN_DEPTH_MAXIMUM: Final[int] = 256
"""The deepest nesting of the syntax tree that one scan walks."""


@dataclasses.dataclass(frozen=True, slots=True)
class BodyParsed:
    """The source of a body was read and parsed."""

    tree: ast.FunctionDef | ast.AsyncFunctionDef


@dataclasses.dataclass(frozen=True, slots=True)
class BodySourceNotAvailable:
    """The source of a body cannot be read (no `.py` file, a built-in, a body made at run time) or does not parse."""

    cause: str


@dataclasses.dataclass(frozen=True, slots=True)
class BodyScanBoundReached:
    """The source of a body is above `BODY_SCAN_SOURCE_MAXIMUM_BYTES`, or its tree is deeper than `BODY_SCAN_DEPTH_MAXIMUM`."""

    bound: str
    detail: str


type BodyRead = BodyParsed | BodySourceNotAvailable | BodyScanBoundReached


def _tree_depth_above(tree: ast.AST, limit: int) -> bool:
    """True when the tree is deeper than `limit`. The walk is iterative and stops at the first node above the limit."""
    pending: list[tuple[ast.AST, int]] = [(tree, 1)]
    while pending:
        node, depth = pending.pop()
        if depth > limit:
            return True
        pending.extend((child, depth + 1) for child in ast.iter_child_nodes(node))
    return False


def read_body(fn: Callable[..., object]) -> BodyRead:
    """Reads the source of `fn` and parses it. Does not scan it. Pure."""
    try:
        src = inspect.getsource(fn)
    except (OSError, TypeError) as exc:
        return BodySourceNotAvailable(cause=f'{type(exc).__name__}: {exc}')
    size = len(src.encode('utf-8'))
    if size > BODY_SCAN_SOURCE_MAXIMUM_BYTES:
        return BodyScanBoundReached(
            bound='BODY_SCAN_SOURCE_MAXIMUM_BYTES', detail=f'the source is {size} bytes; the maximum is {BODY_SCAN_SOURCE_MAXIMUM_BYTES}'
        )
    try:
        tree = ast.parse(textwrap.dedent(src))
    except SyntaxError as exc:
        return BodySourceNotAvailable(cause=f'SyntaxError: {exc}')
    if _tree_depth_above(tree, BODY_SCAN_DEPTH_MAXIMUM):
        return BodyScanBoundReached(
            bound='BODY_SCAN_DEPTH_MAXIMUM', detail=f'the syntax tree is deeper than {BODY_SCAN_DEPTH_MAXIMUM}'
        )
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return BodyParsed(tree=stmt)
    return BodySourceNotAvailable(cause='the source holds no function definition')


def parse_function_tree(fn: Callable[..., object]) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
    match read_body(fn):
        case BodyParsed(tree=tree):
            return tree
        case BodySourceNotAvailable() | BodyScanBoundReached():
            return None


# --- Body that the scan cannot read: a host problem that the core knows (`BODY_SOURCE_NOT_AVAILABLE`, `BODY_SCAN_BOUND_REACHED`)


def body_unreadable_problems(function: Callable[..., object], subject: HostSubject) -> list[HostProblem]:
    """A body (or a graph builder) that the check cannot read is a host problem. The core gives it the severity
    `FINDING`: `create` goes on, `check` lists what it did not scan."""
    match read_body(function):
        case BodyParsed():
            return []
        case BodySourceNotAvailable(cause=cause):
            return [host_problem(CheckProblemCode.BODY_SOURCE_NOT_AVAILABLE, subject, f'the body cannot be read: {cause}')]
        case BodyScanBoundReached(bound=bound, detail=detail):
            return [host_problem(CheckProblemCode.BODY_SCAN_BOUND_REACHED, subject, f'{bound}: {detail}')]


HOST_FINDING_CODES: Final[frozenset[str]] = frozenset(
    {CheckProblemCode.BODY_SOURCE_NOT_AVAILABLE.value, CheckProblemCode.BODY_SCAN_BOUND_REACHED.value}
)
"""The host codes that the core gives the severity `FINDING` (`ClientCheckCode::severity`). The core answer of a
passed `check` does not list findings, so `check` picks them from the host problems by this set."""
