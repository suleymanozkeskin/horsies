"""Repr and equality of workflow nodes stay linear in the length of a chain.

A node holds its upstream nodes in `waits_for`, `args_from` and
`graph_context_from`. Reading those by value makes `repr` and `==` visit every
path of the graph: the work doubles with each chained node.
"""

from __future__ import annotations

import time
from typing import Any

import pytest

from horsies.core.models.workflow import GraphWorkflowNode, TaskNode, GraphWorkflowSpec

from .test_workflow_spec_isolation import (
    MockFnWithCtx,
    fn_a,
    fn_b,
)
from horsies.core.models.outcome import TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import GraphContext
from horsies.core.types.result import Ok, Result



def _context_target(
    *,
    data: TaskOutcome[Any, TaskError] | None = None,
    url: TaskOutcome[Any, TaskError] | None = None,
    graph_context: GraphContext | None = None,
) -> Result[Any, TaskError]:
    return Ok(None)


fn_ctx = MockFnWithCtx(task_name='task_ctx_data')  # pyright: ignore[reportAbstractUsage]
fn_ctx._original_function = _context_target  # type: ignore[attr-defined]

CHAIN_LENGTH = 24
MAX_REPR_CHARS = 100_000
"""Linear repr: about 1 KB per node. The exponential form is 100 MB at 20 nodes."""
MAX_EQUALITY_SECONDS = 1.0
"""Linear compare: milliseconds. The exponential form takes minutes at 24 nodes."""


def _chain(length: int, *, function: Any = fn_ctx) -> GraphWorkflowSpec[Any]:
    nodes: list[TaskNode[Any, Any]] = [TaskNode(function=function)]
    for _ in range(length - 1):
        upstream = nodes[-1]
        nodes.append(
            TaskNode(
                function=function,
                waits_for=[upstream],
                args_from={'data': upstream},
                graph_context_from=[upstream],
            ),
        )
    return GraphWorkflowSpec(name='chain', nodes=nodes)


@pytest.mark.unit
class TestNodeReprAndEquality:
    def test_chain_repr_is_linear(self) -> None:
        spec = _chain(CHAIN_LENGTH)
        assert len(repr(spec)) < MAX_REPR_CHARS

    def test_chain_equality_is_linear_in_time(self) -> None:
        left = _chain(CHAIN_LENGTH)
        right = _chain(CHAIN_LENGTH)
        started = time.perf_counter()
        assert left == right
        assert time.perf_counter() - started < MAX_EQUALITY_SECONDS

    def test_repr_names_the_linked_nodes(self) -> None:
        spec = _chain(3)
        text = repr(spec.nodes[1])
        assert 'waits_for=' in text
        assert spec.nodes[0].node_id is not None
        assert spec.nodes[0].node_id in text

    def test_specs_with_different_links_are_not_equal(self) -> None:
        def build(link_second_to: int) -> GraphWorkflowSpec[Any]:
            first = TaskNode(function=fn_a)
            second = TaskNode(function=fn_a)
            third = TaskNode(function=fn_a, waits_for=[[first, second][link_second_to]])
            return GraphWorkflowSpec(name='links', nodes=[first, second, third])

        assert build(0) != build(1)
        assert build(0) == build(0)

    def test_nodes_with_different_args_from_keys_are_not_equal(self) -> None:
        def build(key: str) -> GraphWorkflowSpec[Any]:
            first = TaskNode(function=fn_ctx)
            second = TaskNode(
                function=fn_ctx, waits_for=[first], args_from={key: first},
            )
            return GraphWorkflowSpec(name='keys', nodes=[first, second])

        assert build('data') != build('url')

    def test_nodes_with_different_context_links_are_not_equal(self) -> None:
        def build(with_context: bool) -> GraphWorkflowSpec[Any]:
            first = TaskNode(function=fn_ctx)
            second = TaskNode(
                function=fn_ctx,
                waits_for=[first],
                graph_context_from=[first] if with_context else None,
            )
            return GraphWorkflowSpec(name='context', nodes=[first, second])

        assert build(True) != build(False)

    def test_nodes_with_different_own_fields_are_not_equal(self) -> None:
        assert TaskNode(function=fn_a) != TaskNode(function=fn_b)

    def test_task_node_never_equals_other_type(self) -> None:
        assert TaskNode(function=fn_a) != 'node'
        assert TaskNode(function=fn_a) != GraphWorkflowNode.__name__

    def test_nodes_stay_unhashable(self) -> None:
        with pytest.raises(TypeError):
            hash(TaskNode(function=fn_a))
