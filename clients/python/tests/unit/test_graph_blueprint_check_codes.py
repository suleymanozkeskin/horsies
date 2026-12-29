# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The blueprint mistakes that the Python builder can make and that `perennial.check` names with their own code: an empty
join, a join that names a node twice, an output node or a node value of a node that gives no value, and a node of an
earlier builder run (each was a panic of the core, `PerennialDefect: the core panicked`)."""

from __future__ import annotations

import inspect
from datetime import timedelta
from typing import Any, cast

import pytest

import perennial
from perennial import AllOf, GraphBuilder, GraphEnd, QuorumOf, values_of
from tests.unit.test_graph_builder import _ListIn, _StepIn, _g_step, _g_sum
from tests.unit.test_pt_graph_check import _check, _graph, _problems

SLEEP: timedelta = timedelta(seconds=1)


def _codes(result: perennial.Ok[perennial.CheckPassed] | perennial.Err[perennial.InvalidConfig]) -> list[str]:
    return [code for code, _subject, _detail in _problems(result)]


def test_a_graph_has_1_to_100_check_inputs() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        return g.end(output=a, completes_when=AllOf(a))

    sample = _StepIn(label='x', value=1)
    many = (sample, *(sample for _ in range(100)))
    # SAFETY: the type refuses an empty tuple; the test gives one to see the answer of the check
    none = cast('tuple[_StepIn, *tuple[_StepIn, ...]]', ())
    assert _codes(_check(_graph('ccc_no_check_input', build, none))) == ['VALUE_OUT_OF_BOUND']
    assert _codes(_check(_graph('ccc_many_check_inputs', build, many))) == ['DEFINITION_LIST_ABOVE_MAXIMUM']


def test_a_join_node_without_members_is_graph_join_without_members() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        empty = g.join('j', AllOf())  # pyright: ignore[reportCallIssue] -- the empty join that the type refuses  # SAFETY: the empty join that the type refuses, built on purpose
        return g.end(output=a, completes_when=AllOf(a, empty))

    assert _codes(_check(_graph('ccc_empty_join_node', build))) == ['GRAPH_JOIN_WITHOUT_MEMBERS']


def test_an_end_join_without_members_is_graph_join_without_members() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        members: list[Any] = []
        return g.end(output=a, completes_when=AllOf(*members))

    assert _codes(_check(_graph('ccc_empty_end_join', build))) == ['GRAPH_JOIN_WITHOUT_MEMBERS']


def test_a_dependency_named_twice_is_graph_join_member_repeated() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        b = g.task('b', _g_step, data, waits_for=AllOf(a, a))
        return g.end(output=b, completes_when=AllOf(b))

    assert _codes(_check(_graph('ccc_dependency_twice', build))) == ['GRAPH_JOIN_MEMBER_REPEATED']


def test_an_end_join_member_named_twice_is_graph_join_member_repeated() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        return g.end(output=a, completes_when=AllOf(a, a))

    assert _codes(_check(_graph('ccc_end_member_twice', build))) == ['GRAPH_JOIN_MEMBER_REPEATED']


def test_a_quorum_above_its_members_names_the_node_and_the_numbers_and_points_at_the_call_of_the_node() -> None:
    lines: list[int] = []

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        frame = inspect.currentframe()
        assert frame is not None
        lines.append(frame.f_lineno + 1)
        b = g.task('b', _g_step, data, waits_for=QuorumOf(2, a))
        return g.end(output=b, completes_when=AllOf(b))

    result = _check(_graph('ccc_quorum_detail', build))
    assert isinstance(result, perennial.Err), result
    [problem] = result.error.problems
    assert problem.code is perennial.CheckProblemCode.QUORUM_ABOVE_DEPENDENCY_COUNT
    assert problem.detail == 'the join that the node `b` waits for needs 2 members, and it has 1'
    assert isinstance(problem.location, perennial.SourceLocation), problem
    assert problem.location.line == lines[0]


@pytest.mark.parametrize(
    ('min_completed', 'code'),
    [
        (0, 'QUORUM_NOT_ABOVE_ZERO'),
        (-1, 'QUORUM_NOT_ABOVE_ZERO'),
        (3, 'QUORUM_ABOVE_DEPENDENCY_COUNT'),
        (70_000, 'QUORUM_ABOVE_DEPENDENCY_COUNT'),
    ],
)
def test_a_quorum_that_the_blueprint_cannot_hold_has_the_code_of_the_quorum(min_completed: int, code: str) -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        b = g.task('b', _g_step, data)
        last = g.task('last', _g_step, data, waits_for=QuorumOf(min_completed, a, b))
        return g.end(output=last, completes_when=AllOf(last))

    assert _codes(_check(_graph('ccc_quorum', build))) == [code]


def test_an_output_node_without_a_value_is_output_node_has_no_value() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        pause = g.sleep('s', SLEEP, waits_for=AllOf(a))
        return g.end(output=pause, completes_when=AllOf(pause))  # pyright: ignore[reportArgumentType,reportReturnType] -- a sleep as the output  # SAFETY: a sleep as the output of a graph, which the type refuses; built on purpose

    assert _codes(_check(_graph('ccc_output_sleep', build))) == ['OUTPUT_NODE_HAS_NO_VALUE']


def test_a_node_value_of_a_node_without_a_value_is_node_value_of_node_without_value() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        pause = g.sleep('s', SLEEP, waits_for=AllOf(a))
        # SAFETY: a sleep node is not a task node; the test passes it as a task node on purpose to pin the check code.
        sleep_node = cast('perennial.WorkNode[int, object]', pause)
        reader = g.task('r', _g_sum, _ListIn(items=values_of([sleep_node])), waits_for=AllOf(pause))
        return g.end(output=reader, completes_when=AllOf(reader))

    assert _codes(_check(_graph('ccc_value_of_sleep', build))) == ['NODE_VALUE_OF_NODE_WITHOUT_VALUE']


def test_a_node_of_an_earlier_builder_run_in_waits_for_is_node_of_another_builder() -> None:
    """The state of the earlier run is freed before the next run starts: its `id()` may be the id of the next state, so
    the identity of a run is a counter."""
    donated: list[Any] = []

    def donor(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('n', _g_step, data)
        donated.append(node)
        return g.end(output=node, completes_when=AllOf(node))

    def thief(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('m', _g_step, data, waits_for=AllOf(donated[0]))
        return g.end(output=node, completes_when=AllOf(node))

    result = _check(_graph('ccc_donor', donor), _graph('ccc_thief', thief))
    assert _codes(result) == ['NODE_OF_ANOTHER_BUILDER'], result


def test_the_identity_of_a_builder_run_is_never_the_identity_of_an_earlier_run() -> None:
    from perennial.core.graph import GraphBuildState

    seen = {GraphBuildState().builder_id for _ in range(1_000)}
    assert len(seen) == 1_000


def test_a_join_of_one_member_passes() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data)
        return g.end(output=a, completes_when=AllOf(a))

    result = _check(_graph('ccc_one_member', build))
    assert isinstance(result, perennial.Ok), result
