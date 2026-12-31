"""Typing tests of graph nodes: the value of an upstream node is accepted where its type fits and refused by pyright
where it does not (a task input, a child input, the output type of a graph)."""

from __future__ import annotations

import pathlib

from tests.typing.test_spec_typecheck import _pyright_errors_of_probe  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it

_PROBE_HEAD = """\
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AllOf, AsyncAttempt, AsyncWorkflowContext, Execution, GraphBuilder, GraphEnd, Ok, Retention, RunDeadline, TaskResult, WorkflowResult


@dataclass(frozen=True)
class IntIn:
    n: int


@dataclass(frozen=True)
class TextIn:
    text: str


@perennial.task("make_text", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def make_text(attempt: AsyncAttempt, value: IntIn) -> TaskResult[str]:
    return Ok(str(value.n))


@perennial.task("make_int", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def make_int(attempt: AsyncAttempt, value: IntIn) -> TaskResult[int]:
    return Ok(value.n)


@perennial.task("take_int", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def take_int(attempt: AsyncAttempt, value: IntIn) -> TaskResult[int]:
    return Ok(value.n)


@perennial.durable_function("child_int", version=1, execution=Execution.SHARED, deadline=RunDeadline.after(timedelta(minutes=5)))
async def child_int(ctx: AsyncWorkflowContext, value: IntIn) -> WorkflowResult[int]:
    return Ok(value.n)

"""

_TASK_INPUT = """\
@perennial.graph("g", version=1, execution=Execution.SHARED, deadline=RunDeadline.after(timedelta(minutes=5)), retention=Retention.days(1), check_inputs=(IntIn(n=1),))
def g_task_input(g: GraphBuilder, data: IntIn) -> GraphEnd[int]:
    first = g.{producer}("first", {producer_task}, data)
    second = g.task("second", take_int, IntIn(n=first.value()), waits_for=AllOf(first))
    return g.end(output=second, completes_when=AllOf(second))
"""

_CHILD_INPUT = """\
@perennial.graph("g", version=1, execution=Execution.SHARED, deadline=RunDeadline.after(timedelta(minutes=5)), retention=Retention.days(1), check_inputs=(IntIn(n=1),))
def g_child_input(g: GraphBuilder, data: IntIn) -> GraphEnd[int]:
    first = g.task("first", {producer_task}, data)
    inner = g.child("inner", child_int, IntIn(n=first.value()), waits_for=AllOf(first))
    return g.end(output=inner, completes_when=AllOf(inner))
"""

_OUTPUT_TYPE = """\
@perennial.graph("g", version=1, execution=Execution.SHARED, deadline=RunDeadline.after(timedelta(minutes=5)), retention=Retention.days(1), check_inputs=(IntIn(n=1),))
def g_output(g: GraphBuilder, data: IntIn) -> GraphEnd[int]:
    only = g.task("only", {producer_task}, data)
    return g.end(output=only, completes_when=AllOf(only))
"""


def _errors(tmp_path: pathlib.Path, body: str) -> list[str]:
    errors = _pyright_errors_of_probe(tmp_path, _PROBE_HEAD + body)
    return [str(item.get('rule')) for item in errors]


def test_a_node_input_that_takes_the_value_of_an_upstream_node_of_the_same_type_is_accepted(tmp_path: pathlib.Path) -> None:
    assert _errors(tmp_path, _TASK_INPUT.format(producer='task', producer_task='make_int')) == []


def test_a_node_input_that_takes_the_value_of_an_upstream_node_of_another_type_is_refused(tmp_path: pathlib.Path) -> None:
    assert _errors(tmp_path, _TASK_INPUT.format(producer='task', producer_task='make_text')) == ['reportArgumentType']


def test_a_child_input_that_takes_the_value_of_an_upstream_node_of_the_same_type_is_accepted(tmp_path: pathlib.Path) -> None:
    assert _errors(tmp_path, _CHILD_INPUT.format(producer_task='make_int')) == []


def test_a_child_input_that_takes_the_value_of_an_upstream_node_of_another_type_is_refused(tmp_path: pathlib.Path) -> None:
    assert _errors(tmp_path, _CHILD_INPUT.format(producer_task='make_text')) == ['reportArgumentType']


def test_a_graph_that_ends_with_an_output_node_of_its_declared_type_is_accepted(tmp_path: pathlib.Path) -> None:
    assert _errors(tmp_path, _OUTPUT_TYPE.format(producer_task='make_int')) == []


def test_a_graph_that_declares_a_result_type_and_ends_with_an_output_node_of_another_type_is_refused(
    tmp_path: pathlib.Path,
) -> None:
    assert _errors(tmp_path, _OUTPUT_TYPE.format(producer_task='make_text')) == ['reportReturnType']
