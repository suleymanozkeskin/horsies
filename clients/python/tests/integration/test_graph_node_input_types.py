"""The builder of a graph gives a node an input that does not fit the declared input type of its task. The run is held at the
build, and the detail names the node: no run of the task reads a value that it cannot read. `check` cannot see it, because
the builder does it only for some inputs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import cast

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle, run_state_of, start_graph
from tests.task_support import WEEK, shared_graph, shared_task

_SHORT = timedelta(seconds=5)


@dataclass(frozen=True)
class Boxes:
    counts: tuple[int, ...]
    is_child: bool = False


@dataclass(frozen=True)
class Box:
    count: int


@shared_task('node_input_types_pack', retention=WEEK)
async def pack(attempt: perennial.AsyncAttempt, box: Box) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(box.count)


@shared_graph('node_input_types_inner', check_input=Box(count=1), retention=WEEK)
def inner(g: perennial.GraphBuilder, box: Box) -> perennial.GraphEnd[int]:
    only = g.task('only', pack, box)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('node_input_types_outer', check_input=Boxes(counts=(1,)), retention=WEEK)
def outer(g: perennial.GraphBuilder, boxes: Boxes) -> perennial.GraphEnd[int]:
    # SAFETY: with no box the builder gives a text for the count. The types refuse it, and the build must refuse it too.
    count = boxes.counts[0] if boxes.counts else cast('int', 'none')
    only = g.child('first', inner, Box(count=count)) if boxes.is_child else g.task('first', pack, Box(count=count))
    return g.end(output=only, completes_when=perennial.AllOf(only))


_DEFINITIONS = perennial.Definitions(tasks=(pack,), workflows=(inner, outer))


@pytest.mark.parametrize(
    ('is_child', 'target'),
    [pytest.param(False, "the task 'node_input_types_pack'", id='task'), pytest.param(True, "the workflow 'node_input_types_inner'", id='child')],
)
@pytest.mark.asyncio
async def test_a_node_input_of_another_type_holds_the_run_at_its_build_and_names_the_node(
    db_url: str, is_child: bool, target: str
) -> None:
    async with await open_runtime(_DEFINITIONS, db_url) as runtime:
        run = await start_graph(runtime, outer, Boxes(counts=(), is_child=is_child))
        await run_idle(runtime)
        state = await run_state_of(runtime, run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    assert state.quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, state.quarantine
    assert "the input of the node 'first' does not fit " + target in state.quarantine.detail, state.quarantine


@pytest.mark.asyncio
async def test_a_node_input_of_the_declared_type_builds_and_runs(db_url: str) -> None:
    async with await open_runtime(_DEFINITIONS, db_url) as runtime:
        run = await start_graph(runtime, outer, Boxes(counts=(3,)))
        await run_idle(runtime)
        ended = await runtime.app.wait(run, max_wait=_SHORT)
    assert ended == perennial.Completed(3)
