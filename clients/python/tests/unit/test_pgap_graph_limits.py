# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The limits that `horsies.check` enforces on a graph: the node count, the byte length of a node id, the depth of
child graphs that start child graphs, and a node that belongs to another builder."""

from __future__ import annotations

from typing import Any

import pytest

import horsies
from horsies import AllOf, CheckPassed, GraphBuilder, GraphEnd
from horsies._catalog.defaults import CHILD_NESTING_WALK_DEPTH_MAXIMUM
from tests.unit.test_graph_builder import _StepIn, _g_child, _g_step
from tests.unit.test_pt_graph_check import _check, _graph, _problems

# `GRAPH_NODES_MAXIMUM` of the core (`graph_runtime.rs`, the node count a blueprint may hold) and
# `GRAPH_NODE_ID_MAX_BYTES` (the stored node id column): the values of the core, not of this client.
GRAPH_NODES_MAXIMUM = 10_000
GRAPH_NODE_ID_MAXIMUM_BYTES = 255


def _graph_of_nodes(count: int) -> horsies.AnyWorkflow:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        nodes = [g.task(f'n{index}', _g_step, data) for index in range(count)]
        return g.end(output=nodes[0], completes_when=AllOf(*nodes))

    return _graph(f'pgap_nodes_{count}', build)


def _graph_with_node_id(node_id: str) -> horsies.AnyWorkflow:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        only = g.task(node_id, _g_step, data)
        return g.end(output=only, completes_when=AllOf(only))

    return _graph(f'pgap_node_id_{len(node_id)}', build)


def _codes(result: horsies.Ok[horsies.CheckPassed] | horsies.Err[horsies.InvalidConfig]) -> list[str]:
    return [code for code, _subject, _detail in _problems(result)]


def test_a_graph_with_exactly_the_most_nodes_passes_the_check() -> None:
    result = _check(_graph_of_nodes(GRAPH_NODES_MAXIMUM))
    assert isinstance(result, horsies.Ok) and isinstance(result.value, CheckPassed), result


def test_a_graph_with_one_node_more_is_graph_too_many_nodes() -> None:
    assert _codes(_check(_graph_of_nodes(GRAPH_NODES_MAXIMUM + 1))) == ['GRAPH_TOO_MANY_NODES']


def test_a_node_id_of_the_most_bytes_passes_and_one_byte_more_is_node_id_invalid() -> None:
    at_the_limit = _check(_graph_with_node_id('a' * GRAPH_NODE_ID_MAXIMUM_BYTES))
    past_the_limit = _check(_graph_with_node_id('a' * (GRAPH_NODE_ID_MAXIMUM_BYTES + 1)))
    assert isinstance(at_the_limit, horsies.Ok) and isinstance(at_the_limit.value, CheckPassed), at_the_limit
    assert _codes(past_the_limit) == ['NODE_ID_INVALID']


def test_a_node_id_is_counted_in_bytes_so_128_two_byte_characters_are_refused() -> None:
    assert _codes(_check(_graph_with_node_id('é' * (GRAPH_NODE_ID_MAXIMUM_BYTES // 2 + 1)))) == ['NODE_ID_INVALID']


def test_an_end_that_names_the_output_node_of_another_builder_is_node_of_another_builder() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        own = g.task('own', _g_step, data)
        from horsies.core.graph import GraphBuildState

        foreign = GraphBuilder(GraphBuildState()).task('foreign', _g_step, data)
        return g.end(output=foreign, completes_when=AllOf(own))

    assert _codes(_check(_graph('pgap_foreign_output', build))) == ['NODE_OF_ANOTHER_BUILDER']


# --- child graphs that start child graphs --------------------------------------------------------------------------


def _chain(name: str, hops: int, *, gated: bool = False) -> horsies.AnyWorkflow:
    """A graph that starts itself with the next level as its input until `hops` children have been started in a row."""
    holder: dict[str, Any] = {}  # SAFETY: the graph of the test holds a reference to itself: a dict with a member of its own type

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        gate = g.task('gate', _g_step, data)
        if data.value >= hops:
            return g.end(output=gate, completes_when=AllOf(gate))
        next_input = _StepIn(label='next', value=data.value + 1)
        inner = (
            g.child('inner', holder['self'], next_input, waits_for=AllOf(gate))
            if gated
            else g.child('inner', holder['self'], next_input)
        )
        return g.end(output=inner, completes_when=AllOf(inner) if gated else AllOf(gate, inner))

    holder['self'] = _graph(name, build, check_inputs=(_StepIn(label='root', value=0),))
    return holder['self']


def test_the_nesting_limit_of_the_check_is_the_depth_that_a_run_can_reach() -> None:
    assert CHILD_NESTING_WALK_DEPTH_MAXIMUM == 32


def test_a_chain_of_child_graphs_as_deep_as_the_limit_passes_the_check() -> None:
    result = _check(_chain('pgap_chain_at_limit', CHILD_NESTING_WALK_DEPTH_MAXIMUM))
    assert isinstance(result, horsies.Ok) and isinstance(result.value, CheckPassed), result


def test_a_chain_that_ends_before_the_limit_passes_the_check() -> None:
    result = _check(_chain('pgap_chain_short', 3))
    assert isinstance(result, horsies.Ok) and isinstance(result.value, CheckPassed), result


@pytest.mark.parametrize('hops', [CHILD_NESTING_WALK_DEPTH_MAXIMUM + 1, 4 * CHILD_NESTING_WALK_DEPTH_MAXIMUM])
def test_a_chain_of_child_graphs_deeper_than_the_limit_is_reported_once(hops: int) -> None:
    problems = _problems(_check(_chain(f'pgap_chain_{hops}', hops)))
    assert [(code, subject) for code, subject, _detail in problems] == [
        ('CHILD_NESTING_CANNOT_END', f'workflow pgap_chain_{hops} version 1 check input 0'),
    ], problems
    assert 'unbounded child graph nesting at pgap_chain_' in problems[0][2]


def test_a_durable_function_that_the_deepest_graph_starts_is_a_level_of_the_chain() -> None:
    """A run refuses each child below the deepest level, a graph and a durable function."""
    holder: dict[str, Any] = {}  # SAFETY: the graph of the test holds a reference to itself: a dict with a member of its own type

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        gate = g.task('gate', _g_step, data)
        next_input = _StepIn(label='next', value=data.value + 1)
        is_deepest = data.value == CHILD_NESTING_WALK_DEPTH_MAXIMUM
        below = g.child('below', _g_child if is_deepest else holder['self'], next_input)
        return g.end(output=gate, completes_when=AllOf(gate, below))

    holder['self'] = _graph('pgap_durable_below', build, check_inputs=(_StepIn(label='root', value=0),))
    problems = _problems(_check(holder['self']))
    assert problems == [
        (
            'CHILD_NESTING_CANNOT_END',
            'workflow pgap_durable_below version 1 check input 0',
            'unbounded child graph nesting at g_child version 1',
        ),
    ]


def test_a_graph_that_starts_itself_for_the_input_of_its_parent_is_reported_at_the_parent() -> None:
    """The check input of the graph itself ends, so only the check input of its parent shows the nesting."""
    holder: dict[str, Any] = {}  # SAFETY: the graph of the test holds a reference to itself: a dict with a member of its own type

    def build_inner(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        work = g.task('work', _g_step, data)
        if data.label == 'ends':
            return g.end(output=work, completes_when=AllOf(work))
        again = g.child('again', holder['inner'], data)
        return g.end(output=work, completes_when=AllOf(work, again))

    def build_parent(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        inner = g.child('inner', holder['inner'], data)
        return g.end(output=inner, completes_when=AllOf(inner))

    holder['inner'] = _graph('pgap_inner', build_inner, check_inputs=(_StepIn(label='ends', value=1),))
    parent = _graph('pgap_parent', build_parent, check_inputs=(_StepIn(label='nests', value=1),))
    assert _problems(_check(holder['inner'], parent)) == [
        (
            'CHILD_NESTING_CANNOT_END',
            'workflow pgap_parent version 1 check input 0',
            'unbounded child graph nesting at pgap_inner version 1',
        ),
    ]


def test_the_builder_runs_one_time_for_each_level_when_each_level_starts_the_next_one_two_times() -> None:
    levels = 12
    levels_built: list[int] = []
    holder: dict[str, Any] = {}  # SAFETY: the graph of the test holds a reference to itself: a dict with a member of its own type

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        levels_built.append(data.value)
        gate = g.task('gate', _g_step, data)
        next_input = _StepIn(label='next', value=data.value + 1)
        node_ids = () if data.value == levels else ('left', 'right')
        twins = [g.child(node_id, holder['self'], next_input) for node_id in node_ids]
        return g.end(output=gate, completes_when=AllOf(gate, *twins))

    holder['self'] = _graph('pgap_twins', build, check_inputs=(_StepIn(label='root', value=0),))
    result = _check(holder['self'])
    assert isinstance(result, horsies.Ok) and isinstance(result.value, CheckPassed), result
    assert levels_built == list(range(levels + 1))


def test_a_chain_whose_children_wait_for_a_node_is_not_walked_because_the_depth_depends_on_the_result_of_that_node() -> None:
    result = _check(_chain('pgap_chain_gated', 4 * CHILD_NESTING_WALK_DEPTH_MAXIMUM, gated=True))
    assert isinstance(result, horsies.Ok) and isinstance(result.value, CheckPassed), result
