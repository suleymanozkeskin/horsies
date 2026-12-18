# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Child graphs on the test runtime: a parent task value as the child input, a typed input that the child sees field by
field, a later node that reads that a child failed, and the queue and priority of a task that a child graph starts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

import horsies
from tests.flow_support import (
    Num,
    end_of,
    fail_task,
    node_of,
    open_runtime,
    run_idle,
    start_graph,
)

SERIAL = horsies.Queue('ss1_serial', priority=30, cap=horsies.Cap.at_most(1))


@dataclass(frozen=True)
class Detail:
    kind: str
    loud: bool


@dataclass(frozen=True)
class Profile:
    name: str
    volume: int
    tags: tuple[str, ...]
    detail: Detail


@dataclass(frozen=True)
class Described:
    name: str
    volume: int
    tags: tuple[str, ...]
    kind: str
    loud: bool
    detail_is_typed: bool


@dataclass(frozen=True)
class ChildReport:
    outcome: horsies.GraphChildNodeOutcome[int]


@dataclass(frozen=True)
class ChildFacts:
    failed: bool
    not_completed: tuple[str, ...]
    total: int


def _task(name: str, **kwargs: Any) -> Any:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        **kwargs,
    )


@_task('ss1_cw_const')
async def _const(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@_task('ss1_cw_affine')
async def _affine(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n * 2 + 3)


@_task('ss1_cw_describe')
async def _describe(attempt: horsies.AsyncAttempt, value: Profile) -> horsies.TaskResult[Described]:
    _ = attempt
    return horsies.Ok(
        Described(
            name=value.name,
            volume=value.volume,
            tags=value.tags,
            kind=value.detail.kind,
            loud=value.detail.loud,
            detail_is_typed=isinstance(value.detail, Detail),  # pyright: ignore[reportUnnecessaryIsInstance]
        )
    )


@_task('ss1_cw_read_child')
async def _read_child(attempt: horsies.AsyncAttempt, value: ChildReport) -> horsies.TaskResult[ChildFacts]:
    _ = attempt
    outcome = value.outcome
    if isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.EndJoinNotMet):
        return horsies.Ok(
            ChildFacts(failed=True, not_completed=outcome.reason.not_completed, total=outcome.reason.total)
        )
    return horsies.Ok(ChildFacts(failed=False, not_completed=(), total=0))


@_task('ss1_cw_serial_scrape', queue=SERIAL)
async def _serial_scrape(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@_task('ss1_cw_serial_direct', queue=SERIAL)
async def _serial_direct(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


def _graph(name: str, checks: tuple[Any, ...]) -> Any:
    return horsies.graph(
        name,
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=timedelta(minutes=30),
        retention=horsies.Retention.days(7),
        check_inputs=checks,
    )


@_graph('ss1_cw_child_affine', (Num(n=1),))
def _child_affine(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    computed = g.task('computed', _affine, data)
    return g.end(output=computed, completes_when=horsies.AllOf(computed))


@_graph('ss1_cw_child_fails', (Num(n=1),))
def _child_fails(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    only = g.task('only', fail_task, data)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@_graph('ss1_cw_child_describes', (Profile(name='a', volume=1, tags=('x',), detail=Detail(kind='cat', loud=False)),))
def _child_describes(g: horsies.GraphBuilder, data: Profile) -> horsies.GraphEnd[Described]:
    # The builder sees the typed input: the node id is made from an int and a field of the nested record.
    node = g.task(f'describe_{data.detail.kind}_{data.volume}', _describe, data)
    return g.end(output=node, completes_when=horsies.AllOf(node))


@_graph('ss1_cw_child_serial', (Num(n=1),))
def _child_serial(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    scrape = g.task('scrape', _serial_scrape, data)
    return g.end(output=scrape, completes_when=horsies.AllOf(scrape))


@_graph('ss1_cw_parent_value_to_child', (Num(n=17),))
def _parent_value_to_child(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    producer = g.task('producer', _const, data)
    child = g.child('child', _child_affine, Num(n=producer.value()), waits_for=horsies.AllOf(producer))
    return g.end(output=child, completes_when=horsies.AllOf(child))


@_graph('ss1_cw_parent_typed_input', (Num(n=1),))
def _parent_typed_input(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[Described]:
    profile = Profile(name='rex', volume=data.n, tags=('a', 'b'), detail=Detail(kind='dog', loud=True))
    child = g.child('child', _child_describes, profile)
    return g.end(output=child, completes_when=horsies.AllOf(child))


@_graph('ss1_cw_parent_reads_failed_child', (Num(n=1),))
def _parent_reads_failed_child(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[ChildFacts]:
    failed = g.child('failed_child', _child_fails, data)
    reader = g.task(
        'reader', _read_child, ChildReport(outcome=failed.outcome()), waits_for=horsies.AllOf(failed.ended())
    )
    return g.end(output=reader, completes_when=horsies.AllOf(reader, failed.ended()))


@_graph('ss1_cw_parent_serial_child', (Num(n=1),))
def _parent_serial_child(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    child = g.child('child', _child_serial, data)
    return g.end(output=child, completes_when=horsies.AllOf(child))


DEFINITIONS = horsies.Definitions(
    tasks=(_const, _affine, _describe, _read_child, _serial_scrape, _serial_direct, fail_task),
    workflows=(
        _child_affine,
        _child_fails,
        _child_describes,
        _child_serial,
        _parent_value_to_child,
        _parent_typed_input,
        _parent_reads_failed_child,
        _parent_serial_child,
    ),
)


async def _run(db_url: str, graph: Any, value: Any) -> tuple[horsies.TestRuntime, Any]:
    runtime = await open_runtime(DEFINITIONS, db_url)
    run = await start_graph(runtime, graph, value)
    await run_idle(runtime)
    return runtime, run


async def _child_ref(runtime: horsies.TestRuntime, run: Any, node: str, definition: Any) -> Any:
    """The ref of the child run that a parent step made, read from the step."""
    step = await node_of(runtime, run, node, definition)
    assert isinstance(step.facts, horsies.StepEnded | horsies.StepOpen), step.facts
    assert isinstance(step.facts.run, horsies.StepHasRun), step.facts
    assert isinstance(step.facts.run.run, horsies.WorkflowRunId), step.facts
    found = await runtime.app.workflow_run(step.facts.run.run)
    assert isinstance(found, horsies.Found), found
    return found.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_graph_that_gets_the_value_of_a_parent_task_returns_a_computation_on_that_value(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_value_to_child, Num(n=17))
    async with runtime:
        end = await end_of(runtime, run)
        child_ref = await _child_ref(runtime, run, 'child', _child_affine)
        computed = await node_of(runtime, child_ref, 'computed', _affine)
    assert computed.outcome == horsies.Completed(37)
    assert end == horsies.Completed(37)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_graph_sees_every_field_of_the_typed_input_that_its_parent_gave(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_typed_input, Num(n=7))
    async with runtime:
        end = await end_of(runtime, run)
        child_ref = await _child_ref(runtime, run, 'child', _child_describes)
        node = await node_of(runtime, child_ref, 'describe_dog_7', _describe)
    expected = Described(name='rex', volume=7, tags=('a', 'b'), kind='dog', loud=True, detail_is_typed=True)
    assert node.outcome == horsies.Completed(expected)
    assert end == horsies.Completed(expected)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_task_reads_that_a_child_graph_failed_and_the_parent_completes(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_reads_failed_child, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await runtime.app.state(run)
        failed_child = await node_of(runtime, run, 'failed_child', _child_fails)
    assert isinstance(state, horsies.Found), state
    assert state.value.state == horsies.RunEnded(horsies.RunEndKind.COMPLETED)
    assert isinstance(failed_child.outcome, horsies.NotCompleted), failed_child.outcome
    assert isinstance(failed_child.outcome.reason, horsies.EndJoinNotMet), failed_child.outcome
    assert failed_child.outcome.reason.not_completed == ('only',)
    assert isinstance(end, horsies.Completed), end
    assert end.value.failed is True


@pytest.mark.xfail(
    strict=True,
    reason='a task that reads the outcome of a failed child graph gets the count of the nodes that did not complete: '
    'the input decoder reads the keys not_completed and total, the core writes not_completed_node_ids and '
    'total_not_completed, so the task sees an empty list and a total of 0',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_task_reads_which_node_of_a_failed_child_graph_did_not_complete_and_how_many(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_reads_failed_child, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
    assert end == horsies.Completed(ChildFacts(failed=True, not_completed=('only',), total=1))


async def _task_state(runtime: horsies.TestRuntime, ref: Any) -> horsies.TaskRunState:
    found = await runtime.app.state(ref)
    assert isinstance(found, horsies.Found), found
    return found.value


def _task_run_ref(step: Any, definition: Any) -> Any:
    assert isinstance(step.facts, horsies.StepEnded | horsies.StepOpen), step.facts
    assert isinstance(step.facts.run, horsies.StepHasRun), step.facts
    assert isinstance(step.facts.run.run, horsies.TaskRunId), step.facts
    return definition.ref(step.facts.run.run)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_a_child_graph_starts_takes_its_queue_and_priority_and_is_claimed_before_a_later_send(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss1_serial', reason='hold the queue'), horsies.Applied)
        run = await start_graph(runtime, _parent_serial_child, Num(n=1))
        await run_idle(runtime)
        child_ref = await _child_ref(runtime, run, 'child', _child_serial)
        scrape_step = await node_of(runtime, child_ref, 'scrape', _serial_scrape)
        scrape_ref = _task_run_ref(scrape_step, _serial_scrape)
        direct = await runtime.app.send(_serial_direct, Num(n=2))
        assert isinstance(direct, horsies.Sent), direct
        scrape_state = await _task_state(runtime, scrape_ref)
        direct_state = await _task_state(runtime, direct.run)
        assert isinstance(await runtime.app.queues.resume('ss1_serial', reason='go'), horsies.Applied)
        first_ended = None
        for _ in range(50):
            stepped = await runtime.step()
            assert isinstance(stepped, horsies.Ok), stepped
            scrape_now = await _task_state(runtime, scrape_ref)
            direct_now = await _task_state(runtime, direct.run)
            ended = [isinstance(s.state, horsies.RunEnded) for s in (scrape_now, direct_now)]
            if any(ended):
                first_ended = ended
                break
    for state in (scrape_state, direct_state):
        assert isinstance(state.queue, horsies.OnQueue) and state.queue.name == 'ss1_serial'
        assert state.priority == 30
    assert first_ended == [True, False], first_ended
