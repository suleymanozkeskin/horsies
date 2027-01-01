"""The walk of a scan over a function that gets a Perennial object, and over the plain functions that it gives the object to.

The object is the handle of the scan: the context of a durable body, the builder of a graph, or the attempt of a task. What
the function can do with Perennial, it does through its handle, so a scan reads the calls of the handle. A function that gets
the handle from the scanned one is a part of it, and is read too. The walk uses explicit stacks: no recursion follows the
depth of a tree or of the helpers.
"""

from __future__ import annotations

import ast
import inspect
import types
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Self

from perennial._sites import SourceSite
from perennial.core.client_checks.body_read import body_place, parse_function_tree
from perennial.core.client_checks.names import dotted_name, is_of_type, names_bound_in, resolve_dotted_name


def _first_parameter(function: Callable[..., object]) -> str | None:
    """The name of the first parameter, or `None` when the function has none or its signature cannot be read."""
    try:
        parameters = list(inspect.signature(function).parameters)
    # kein-slop: ignore[no-swallowed-failure] -- `None` is the named state "no readable first parameter": a builtin or extension function has no signature
    except (TypeError, ValueError):
        return None
    return parameters[0] if parameters else None


class HandleScanner(ABC):
    """The scan of one function whose parameter `handle` holds the Perennial object of the scan."""

    __slots__ = (
        '_called_members',
        '_followed_names',
        '_function',
        '_handle',
        '_helpers',
        '_local_names',
        '_source',
        '_visited',
    )

    def __init__(self, function: Callable[..., object], function_tree: ast.AST) -> None:
        self._function = function
        self._handle = _first_parameter(function)
        # Each function with the parameter that holds the handle: a cycle of helpers ends.
        self._visited: set[tuple[int, str | None]] = {(id(function), self._handle)}
        self._helpers: list[tuple[HandleScanner, ast.AST]] = []
        self._source = body_place(function)
        self._called_members: set[int] = set()
        self._followed_names: set[int] = set()
        self._local_names = names_bound_in(function_tree)

    @abstractmethod
    def _scan_tree(self, root: ast.AST) -> None:
        """Visits `root` and everything below it, in source order."""

    @abstractmethod
    def _scanner_of_helper(self, function: Callable[..., object], function_tree: ast.AST) -> Self:
        """The scanner of a function that gets the handle. It adds what it finds to the findings of this scanner."""

    @abstractmethod
    def _handle_passed_on(self, node: ast.expr) -> None:
        """Notes a use of the handle that the scan cannot follow."""

    @abstractmethod
    def _is_read_by_its_call(self, method: str) -> bool:
        """Whether the scan reads the method from its calls, so that the method as a value (`run = ctx.run_step`) hides
        calls."""

    def scan(self, root: ast.AST) -> None:
        """Visits `root`, every helper that it gives the handle to, and everything below them. A function is visited once
        for each parameter that takes the handle."""
        pending: list[tuple[HandleScanner, ast.AST]] = [(self, root)]
        while pending:
            scanner, tree_root = pending.pop()
            scanner._scan_tree(tree_root)
            pending.extend(scanner._helpers)
            scanner._helpers.clear()

    def _is_handle(self, node: ast.AST) -> bool:
        return isinstance(node, ast.Name) and node.id == self._handle

    def _site_of(self, node: ast.expr | ast.ExceptHandler) -> SourceSite | None:
        return None if self._source is None else self._source.site_of(node)

    def _method_of_handle(self, node: ast.Call) -> str | None:
        """The name of the method when the call is a call of a method of the handle."""
        if isinstance(node.func, ast.Attribute) and self._is_handle(node.func.value):
            return node.func.attr
        return None

    def _note_discard(self, value: ast.expr) -> None:
        """The value of `_ = ...`: the handle in it is not used and goes nowhere."""
        discarded = value.elts if isinstance(value, ast.Tuple) else [value]
        self._followed_names.update(id(member) for member in discarded if self._is_handle(member))

    def _check_handle_use(self, node: ast.Attribute | ast.Name) -> None:
        """A use of the handle that is no method call, no read of a fact and no argument that the scan follows: a call
        that the scan cannot see may exist (`context = ctx`, `run = ctx.run_step`, `{'ctx': ctx}`)."""
        if isinstance(node, ast.Attribute):
            hides_calls = self._is_read_by_its_call(node.attr) and id(node) not in self._called_members
            if self._is_handle(node.value) and not hides_calls:
                self._followed_names.add(id(node.value))
        elif self._is_handle(node) and id(node) not in self._followed_names:
            self._handle_passed_on(node)

    def _object_named(self, dotted: str | None) -> object | None:
        """The object that a written path means, or `None` when the scan cannot tell: a path from a name that the function
        binds itself, or a path that no object holds."""
        if dotted is None or dotted.partition('.')[0] in self._local_names:
            return None
        return resolve_dotted_name(dotted, self._function)

    def _targets_of[Kind](self, node: ast.Call, argument: ast.expr | None, kind: type[Kind]) -> list[Kind]:
        """The definitions of the type `kind` that the call can start: the one that `argument` writes, and each one that its
        `among` lists. Empty when the scan cannot name them all."""
        among = next((keyword.value for keyword in node.keywords if keyword.arg == 'among'), None)
        direct = None if argument is None else self._object_named(dotted_name(argument))
        named = [direct] if is_of_type(direct, kind) else []
        if among is None:
            return named
        if not isinstance(among, ast.List | ast.Tuple):
            return []
        listed = [self._object_named(dotted_name(member)) for member in among.elts]
        targets = [definition for definition in listed if is_of_type(definition, kind)]
        if not targets or len(targets) != len(listed):
            return []
        return targets + [definition for definition in named if all(definition is not target for target in targets)]

    def _handle_argument(self, node: ast.Call, callee: types.FunctionType) -> tuple[ast.expr, str] | None:
        """The argument that gives the handle to `callee`, with the parameter that takes it. `None` when the call gives
        no handle, or gives it to no one parameter (`*args`, an argument after a starred one)."""
        parameters = inspect.signature(callee).parameters
        by_position = [
            name
            for name, parameter in parameters.items()
            if parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        for argument, name in zip(node.args, by_position, strict=False):
            if isinstance(argument, ast.Starred):
                return None
            if self._is_handle(argument):
                return argument, name
        for keyword in node.keywords:
            if self._is_handle(keyword.value) and keyword.arg is not None and keyword.arg in parameters:
                return keyword.value, keyword.arg
        return None

    def _follow_helper(self, node: ast.Call) -> None:
        """A plain function that gets the handle runs inside the scanned function: its calls are calls of that function.

        The callee is found by identity (`_object_named`). Each function is visited once for each parameter that takes
        the handle (`_visited`), so a cycle ends; there is no depth limit. A callee that is no plain function or has no
        readable source is not followed: its argument stays a handle passed on (`_check_handle_use`).
        """
        callee = self._object_named(dotted_name(node.func))
        if not is_of_type(callee, types.FunctionType):
            return
        given = self._handle_argument(node, callee)
        if given is None:
            return
        argument, parameter = given
        if (id(callee), parameter) in self._visited:
            self._followed_names.add(id(argument))
            return
        callee_tree = parse_function_tree(callee)
        if callee_tree is None:
            return
        self._followed_names.add(id(argument))
        self._visited.add((id(callee), parameter))
        helper = self._scanner_of_helper(callee, callee_tree)
        helper._handle = parameter
        helper._visited = self._visited
        self._helpers.append((helper, callee_tree))
