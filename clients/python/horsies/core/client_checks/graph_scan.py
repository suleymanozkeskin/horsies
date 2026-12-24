"""The scan of a graph builder for the tasks and the child workflows that its nodes run.

The builder runs on the check inputs only, so a node on another branch is not in a checked graph. The scan names the targets
of every `g.task` and `g.child` call of the builder, on each branch, so they are in the step definitions of the version.
"""

from __future__ import annotations

import ast
import dataclasses
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, Self

from horsies._sites import source_site_of
from horsies.core.client_checks.body_read import parse_function_tree
from horsies.core.client_checks.handle_scan import HandleScanner
from horsies.core.client_checks.names import dotted_name, is_of_type
from horsies.core.client_checks.subject import HostProblem, workflow_subject
from horsies.core.client_checks.wait_targets import (
    HandlePassedOn,
    NamedTarget,
    SourceNotRead,
    TargetKind,
    UnnamedTarget,
    UnresolvedTargets,
    wait_target_problems,
)
from horsies.core.client_checks.written_calls import argument_of, written_call

if TYPE_CHECKING:
    from horsies._definitions import Graph


_TARGET_POSITION: Final = 1
"""The place of the task or the workflow among the arguments of a node call: the node id is before it."""

_NODE_METHODS: Final[Mapping[str, tuple[TargetKind, str]]] = {'task': ('TASK', 'task'), 'child': ('WORKFLOW', 'workflow')}
"""The builder methods that make a node with a target, each with the kind of the target and the name of its parameter."""


@dataclasses.dataclass(frozen=True, slots=True)
class GraphBuilderScan:
    """The targets of the node calls of a builder: the ones that the scan names, and what it cannot name."""

    named: list[NamedTarget] = dataclasses.field(default_factory=list[NamedTarget])
    unresolved: list[UnresolvedTargets] = dataclasses.field(default_factory=list[UnresolvedTargets])


def scan_graph_builder(wf: Graph[Any, Any]) -> tuple[GraphBuilderScan, list[HostProblem]]:
    """The scan of the builder of `wf`, and the problems of the targets that it cannot name."""
    builder = wf._builder  # pyright: ignore[reportPrivateUsage]  # SAFETY: a scan of this package reads its own definition class; the API has no public reader for this member
    waits_on = wf._waits_on  # pyright: ignore[reportPrivateUsage]  # SAFETY: a scan of this package reads its own definition class; the API has no public reader for this member
    found = GraphBuilderScan()
    site = source_site_of(wf)
    tree = parse_function_tree(builder)
    if tree is None:
        found.unresolved.append(SourceNotRead(site))
    else:
        _GraphBuilderScanner(builder, tree, found).scan(tree)
    problems = wait_target_problems(
        workflow_subject(wf.name, wf.version),
        found.unresolved,
        declares_waits_on=bool(waits_on),
        function_word='builder',
        site=site,
    )
    return found, problems


class _GraphBuilderScanner(HandleScanner):
    """The scan of the builder, or of a plain function that gets the `GraphBuilder` of it."""

    def __init__(self, function: Callable[..., object], function_tree: ast.AST, found: GraphBuilderScan) -> None:
        super().__init__(function, function_tree)
        self._found = found

    def _scanner_of_helper(self, function: Callable[..., object], function_tree: ast.AST) -> Self:
        return type(self)(function, function_tree, self._found)

    def _is_read_by_its_call(self, method: str) -> bool:
        return method in _NODE_METHODS

    def _handle_passed_on(self, node: ast.expr) -> None:
        self._found.unresolved.append(HandlePassedOn(str(self._handle), self._site_of(node)))

    def _scan_tree(self, root: ast.AST) -> None:
        pending: list[ast.AST] = [root]
        while pending:
            node = pending.pop()
            match node:
                case ast.Assign(targets=[ast.Name(id='_')], value=value):
                    self._note_discard(value)
                case ast.Attribute() | ast.Name(ctx=ast.Load()):
                    self._check_handle_use(node)
                case ast.Call():
                    self._visit_call(node)
                case _:
                    pass
            pending.extend(reversed(list(ast.iter_child_nodes(node))))

    def _visit_call(self, node: ast.Call) -> None:
        self._called_members.add(id(node.func))
        method = self._method_of_handle(node)
        if method is None:
            self._follow_helper(node)
        elif method in _NODE_METHODS:
            self._read_target(node, *_NODE_METHODS[method])

    def _read_target(self, node: ast.Call, kind: TargetKind, parameter: str) -> None:
        from horsies._definitions import AnyTask, AnyWorkflow

        argument = argument_of(node, _TARGET_POSITION, parameter)
        target = None if argument is None else self._object_named(dotted_name(argument))
        site = self._site_of(node)
        if kind == 'TASK' and is_of_type(target, AnyTask):
            self._found.named.append(NamedTarget('TASK', target.name, site))
        elif kind == 'WORKFLOW' and is_of_type(target, AnyWorkflow):
            self._found.named.append(NamedTarget('WORKFLOW', target.name, site))
        else:
            self._found.unresolved.append(UnnamedTarget(kind, written_call(node, argument), site))
