"""Reading and parsing the source of a body, with the bounds of one scan."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import dataclasses
import inspect
import textwrap
import types
import weakref
from collections.abc import Callable
from typing import Final

from perennial._catalog.catalog import CheckProblemCode
from perennial._catalog.defaults import BODY_SCAN_DEPTH_MAXIMUM, BODY_SCAN_SOURCE_MAXIMUM_BYTES
from perennial._sites import SourceSite, function_site, normalize_file
from perennial.core.client_checks.subject import HostProblem, HostSubject, host_problem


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


@dataclasses.dataclass(frozen=True, slots=True)
class _KeptRead:
    """The read of a function under the two scan bounds that the read checked."""

    source_maximum_bytes: int
    depth_maximum: int
    read: BodyRead


# The read of each Python function, while the function lives. A function object has a weak reference and an identity
# hash; another callable (a bound method, an instance with `__call__`) is read again for each call.
_KEPT_READS: Final[weakref.WeakKeyDictionary[types.FunctionType, _KeptRead]] = weakref.WeakKeyDictionary()


def read_body(fn: Callable[..., object]) -> BodyRead:
    """Reads the source of `fn` and parses it. Does not scan it. Keeps the read of a Python function for its next
    call under the same scan bounds; reads every other callable again."""
    match fn:
        case types.FunctionType():
            kept = _KEPT_READS.get(fn)
            if (
                kept is not None
                and kept.source_maximum_bytes == BODY_SCAN_SOURCE_MAXIMUM_BYTES
                and kept.depth_maximum == BODY_SCAN_DEPTH_MAXIMUM
            ):
                return kept.read
            read = _read_body_uncached(fn)
            _KEPT_READS[fn] = _KeptRead(BODY_SCAN_SOURCE_MAXIMUM_BYTES, BODY_SCAN_DEPTH_MAXIMUM, read)
            return read
        case _:
            return _read_body_uncached(fn)


def _read_body_uncached(fn: Callable[..., object]) -> BodyRead:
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


@dataclasses.dataclass(frozen=True, slots=True)
class BodyPlace:
    """Where the source of a function stands in its file. A node of the tree of `read_body` gets its place from it: that
    tree starts at line 1 and has no indent."""

    file: str
    first_line: int
    lines: tuple[str, ...]
    indent: int

    def site_of(self, node: ast.expr | ast.stmt | ast.ExceptHandler) -> SourceSite:
        """The line and the column of the node in the file, both from 1. `ast` counts a column in bytes of UTF-8."""
        row = self.lines[node.lineno - 1] if node.lineno <= len(self.lines) else ''
        before = row[self.indent :].encode('utf-8')[: node.col_offset].decode('utf-8', errors='ignore')
        return self.file, self.first_line + node.lineno - 1, self.indent + len(before) + 1


def body_place(fn: Callable[..., object]) -> BodyPlace | None:
    """The place of the source of `fn`, or `None` when it cannot be read."""
    try:
        lines, first_line = inspect.getsourcelines(fn)
        file = inspect.getsourcefile(fn)
    # kein-slop: ignore[no-swallowed-failure] -- `None` is the named state "no readable source"; `read_body` reports the cause
    except (OSError, TypeError):
        return None
    if file is None or not lines:
        return None
    source = ''.join(lines)
    removed = len(lines[0]) - len(textwrap.dedent(source).split('\n', 1)[0] + '\n')
    return BodyPlace(file=normalize_file(file), first_line=first_line, lines=tuple(lines), indent=max(0, removed))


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
            detail = f'the body cannot be read: {cause}'
            return [host_problem(CheckProblemCode.BODY_SOURCE_NOT_AVAILABLE, subject, detail, function_site(function))]
        case BodyScanBoundReached(bound=bound, detail=detail):
            return [host_problem(CheckProblemCode.BODY_SCAN_BOUND_REACHED, subject, f'{bound}: {detail}', function_site(function))]


HOST_FINDING_CODES: Final[frozenset[str]] = frozenset(
    code.value
    for code in (
        CheckProblemCode.BODY_SOURCE_NOT_AVAILABLE,
        CheckProblemCode.BODY_SCAN_BOUND_REACHED,
        CheckProblemCode.WAIT_TARGET_NOT_NAMED,
        CheckProblemCode.STOP_REQUEST_NOT_READ,
    )
)
"""The host codes that the core gives the severity `FINDING` (`ClientCheckCode::severity`). The core answer of a
passed `check` does not list findings, so `check` picks them from the host problems by this set."""
