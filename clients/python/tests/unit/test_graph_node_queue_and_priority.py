# pyright: reportPrivateUsage=false
"""`queue` and `priority` of a graph task node, and `priority` of a child node."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from perennial import AllOf, CheckPassed, Err, GraphBuilder, GraphEnd, InvalidConfig, Ok, Queue
from tests.unit.test_graph_builder import _Q, _StepIn, _build_graph_json, _g_child, _g_step
from tests.unit.test_pt_graph_check import _check, _graph, _problems

_OTHER = Queue('g_other', priority=9)


# SAFETY: `build` is a builder of a graph of this file; the answer is blueprint JSON that the assertions of each test read.
def _nodes(build: Any) -> dict[str, Any]:
    blueprint = json.loads(_build_graph_json(_graph('node_options', build), _StepIn(label='x', value=1)))
    return {node['node_id']: node['body'] for node in blueprint['nodes']}


def test_a_node_carries_the_queue_and_the_priority_that_it_names() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        named = g.task('named', _g_step, data, queue=_OTHER, priority=1)
        child = g.child('child', _g_child, data, priority=100)
        return g.end(output=named, completes_when=AllOf(named, child))

    nodes = _nodes(build)
    assert (nodes['named']['TASK']['queue_override'], nodes['named']['TASK']['priority_override']) == ('g_other', 1)
    assert nodes['child']['CHILD_WORKFLOW']['priority_override'] == 100


def test_a_node_that_names_no_queue_and_no_priority_carries_neither() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        plain = g.task('plain', _g_step, data)
        child = g.child('child', _g_child, data)
        return g.end(output=plain, completes_when=AllOf(plain, child))

    nodes = _nodes(build)
    assert (nodes['plain']['TASK']['queue_override'], nodes['plain']['TASK']['priority_override']) == (None, None)
    assert nodes['child']['CHILD_WORKFLOW']['priority_override'] is None


def _problems_of_a_node_priority(priority: float) -> list[tuple[str, str, str]]:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        # SAFETY: the type refuses a float; a test gives one to see the answer of the check
        a = g.task('a', _g_step, data, priority=cast('int', priority))
        return g.end(output=a, completes_when=AllOf(a))

    return _problems(_check(_graph('node_priority_bound', build, (_StepIn(label='x', value=1),))))


@pytest.mark.parametrize('priority', [-32_768, -1, 0, 101, 256, 32_767])
def test_the_core_answers_value_out_of_bound_for_a_whole_priority_outside_1_to_100(priority: int) -> None:
    assert [code for code, _subject, _detail in _problems_of_a_node_priority(priority)] == ['VALUE_OUT_OF_BOUND']


@pytest.mark.parametrize('priority', [1.5, float('nan'), True, -32_769, 32_768, 40_000])
def test_a_priority_that_the_blueprint_cannot_carry_is_a_mistake_of_the_builder(priority: float) -> None:
    [(code, _subject, detail)] = _problems_of_a_node_priority(priority)
    assert code == 'GRAPH_BUILDER_RAISED_ON_CHECK_INPUT'
    assert f'is {priority!r}, not 1 to 100' in detail


def _check_of_a_node_on(queue: Queue) -> Ok[CheckPassed] | Err[InvalidConfig]:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        a = g.task('a', _g_step, data, queue=queue)
        return g.end(output=a, completes_when=AllOf(a))

    return _check(_graph('node_queue_names', build))


def test_a_node_queue_that_no_definition_names_is_refused_and_a_named_one_is_not() -> None:
    [(code, _subject, detail)] = _problems(_check_of_a_node_on(_OTHER))
    assert code == 'NODE_QUEUE_NOT_IN_DEFINITIONS'
    assert '`g_other`' in detail
    named = _check_of_a_node_on(_Q)
    assert isinstance(named, Ok), named
