# pyright: reportPrivateUsage=false
"""`queue` and `priority` of a graph task node, and `priority` of a child node."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from horsies import AllOf, GraphBuilder, GraphEnd, Queue
from tests.unit.test_graph_builder import _StepIn, _build_graph_json, _g_child, _g_step
from tests.unit.test_pt_graph_check import _check, _graph, _problems

_OTHER = Queue('g_other', priority=9)


# SAFETY: `build` is a builder of any graph of this file, and the answer is the JSON of a blueprint node, which the
# assertions of each test read.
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


@pytest.mark.parametrize('priority', [-1, 0, 101, 256, 1.5, True])
def test_a_node_priority_that_is_no_int_from_1_to_100_is_value_out_of_bound(priority: float) -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        # SAFETY: the type refuses a float; the test gives one to see the answer of the check
        a = g.task('a', _g_step, data, priority=cast('int', priority))
        return g.end(output=a, completes_when=AllOf(a))

    graph = _graph('node_priority_bound', build, (_StepIn(label='x', value=1),))
    assert [code for code, _subject, _detail in _problems(_check(graph))] == ['VALUE_OUT_OF_BOUND']
