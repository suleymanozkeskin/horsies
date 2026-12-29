# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Child graphs on the test runtime: a parent task value as the child input, a typed input that the child sees field by
field, a later node that reads that a child failed, and the queue and priority of a task that a child graph starts."""

from __future__ import annotations

from dataclasses import dataclass

import pytest

import perennial

import perennial.sets
from tests.task_support import WEEK, shared_graph, shared_task
from tests.flow_support import (
    Num,
    end_of,
    fail_task,
    node_of,
    open_runtime,
    run_idle,
    start_graph,
)

SERIAL = perennial.Queue('ss1_serial', priority=30, cap=perennial.Cap.at_most(1))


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
    outcome: perennial.sets.GraphChildNodeOutcome[int]


@dataclass(frozen=True)
class ChildFacts:
    failed: bool
    not_completed: tuple[str, ...]
    total: int


@shared_task('ss1_cw_const', retention=WEEK)
async def _const(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss1_cw_affine', retention=WEEK)
async def _affine(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n * 2 + 3)


@shared_task('ss1_cw_describe', retention=WEEK)
async def _describe(attempt: perennial.AsyncAttempt, value: Profile) -> perennial.TaskResult[Described]:
    _ = attempt
    return perennial.Ok(
        Described(
            name=value.name,
            volume=value.volume,
            tags=value.tags,
            kind=value.detail.kind,
            loud=value.detail.loud,
            detail_is_typed=isinstance(value.detail, Detail),  # pyright: ignore[reportUnnecessaryIsInstance]  # SAFETY: the checker sees the isinstance as always true; the test records the class that the decoder gave
        )
    )


@shared_task('ss1_cw_read_child', retention=WEEK)
async def _read_child(attempt: perennial.AsyncAttempt, value: ChildReport) -> perennial.TaskResult[ChildFacts]:
    _ = attempt
    outcome = value.outcome
    if isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.EndJoinNotMet):
        return perennial.Ok(
            ChildFacts(failed=True, not_completed=outcome.reason.not_completed, total=outcome.reason.total)
        )
    return perennial.Ok(ChildFacts(failed=False, not_completed=(), total=0))


@shared_task('ss1_cw_serial_scrape', queue=SERIAL, retention=WEEK)
async def _serial_scrape(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_task('ss1_cw_serial_direct', queue=SERIAL, retention=WEEK)
async def _serial_direct(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@shared_graph('ss1_cw_child_affine', check_input=Num(n=1), retention=WEEK)
def _child_affine(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    computed = g.task('computed', _affine, data)
    return g.end(output=computed, completes_when=perennial.AllOf(computed))


@shared_graph('ss1_cw_child_fails', check_input=Num(n=1), retention=WEEK)
def _child_fails(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', fail_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@shared_graph('ss1_cw_child_describes', check_input=Profile(name='a', volume=1, tags=('x',), detail=Detail(kind='cat', loud=False)), retention=WEEK)
def _child_describes(g: perennial.GraphBuilder, data: Profile) -> perennial.GraphEnd[Described]:
    # The builder sees the typed input: the node id is made from an int and a field of the nested record.
    node = g.task(f'describe_{data.detail.kind}_{data.volume}', _describe, data)
    return g.end(output=node, completes_when=perennial.AllOf(node))


@shared_graph('ss1_cw_child_serial', check_input=Num(n=1), retention=WEEK)
def _child_serial(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    scrape = g.task('scrape', _serial_scrape, data)
    return g.end(output=scrape, completes_when=perennial.AllOf(scrape))


@shared_graph('ss1_cw_parent_value_to_child', check_input=Num(n=17), retention=WEEK)
def _parent_value_to_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    producer = g.task('producer', _const, data)
    child = g.child('child', _child_affine, Num(n=producer.value()), waits_for=perennial.AllOf(producer))
    return g.end(output=child, completes_when=perennial.AllOf(child))


@shared_graph('ss1_cw_parent_typed_input', check_input=Num(n=1), retention=WEEK)
def _parent_typed_input(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[Described]:
    profile = Profile(name='rex', volume=data.n, tags=('a', 'b'), detail=Detail(kind='dog', loud=True))
    child = g.child('child', _child_describes, profile)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@shared_graph('ss1_cw_parent_reads_failed_child', check_input=Num(n=1), retention=WEEK)
def _parent_reads_failed_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[ChildFacts]:
    failed = g.child('failed_child', _child_fails, data)
    reader = g.task(
        'reader', _read_child, ChildReport(outcome=failed.outcome()), waits_for=perennial.AllOf(failed.ended())
    )
    return g.end(output=reader, completes_when=perennial.AllOf(reader, failed.ended()))


@shared_graph('ss1_cw_parent_serial_child', check_input=Num(n=1), retention=WEEK)
def _parent_serial_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _child_serial, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


DEFINITIONS = perennial.Definitions(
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


async def _run[In, T](
    db_url: str, graph: perennial.Graph[In, T], value: In
) -> tuple[perennial.TestRuntime, perennial.GraphRunRef[In, T]]:
    runtime = await open_runtime(DEFINITIONS, db_url)
    run = await start_graph(runtime, graph, value)
    await run_idle(runtime)
    return runtime, run


async def _child_ref[In, T](
    runtime: perennial.TestRuntime,
    run: perennial.GraphRunRef[object, object],
    node: str,
    definition: perennial.Graph[In, T],
) -> perennial.GraphRunRef[perennial.EncodedValue, perennial.EncodedValue]:
    """The ref of the child run that a parent step made, read from the step."""
    step = await node_of(runtime, run, node, definition)
    assert isinstance(step.facts, perennial.StepEnded | perennial.StepOpen), step.facts
    assert isinstance(step.facts.run, perennial.StepHasRun), step.facts
    assert isinstance(step.facts.run.run_id, perennial.WorkflowRunId), step.facts
    found = await runtime.app.workflow_run(step.facts.run.run_id)
    assert isinstance(found, perennial.Found) and isinstance(found.value, perennial.GraphRunRef), found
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
    assert computed.outcome == perennial.Completed(37)
    assert end == perennial.Completed(37)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_graph_sees_every_field_of_the_typed_input_that_its_parent_gave(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_typed_input, Num(n=7))
    async with runtime:
        end = await end_of(runtime, run)
        child_ref = await _child_ref(runtime, run, 'child', _child_describes)
        node = await node_of(runtime, child_ref, 'describe_dog_7', _describe)
    expected = Described(name='rex', volume=7, tags=('a', 'b'), kind='dog', loud=True, detail_is_typed=True)
    assert node.outcome == perennial.Completed(expected)
    assert end == perennial.Completed(expected)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_task_reads_that_a_child_graph_failed_and_the_parent_completes(db_url: str) -> None:
    runtime, run = await _run(db_url, _parent_reads_failed_child, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
        state = await runtime.app.state(run)
        failed_child = await node_of(runtime, run, 'failed_child', _child_fails)
    assert isinstance(state, perennial.Found), state
    assert state.value.state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert isinstance(failed_child.outcome, perennial.NotCompleted), failed_child.outcome
    assert isinstance(failed_child.outcome.reason, perennial.EndJoinNotMet), failed_child.outcome
    assert failed_child.outcome.reason.not_completed == ('only',)
    assert isinstance(end, perennial.Completed), end
    assert end.value.failed is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_task_reads_which_node_of_a_failed_child_graph_did_not_complete_and_how_many(
    db_url: str,
) -> None:
    runtime, run = await _run(db_url, _parent_reads_failed_child, Num(n=1))
    async with runtime:
        end = await end_of(runtime, run)
    assert end == perennial.Completed(ChildFacts(failed=True, not_completed=('only',), total=1))


async def _task_state(runtime: perennial.TestRuntime, ref: perennial.AnyTaskRunRef) -> perennial.TaskRunFacts:
    found = await runtime.app.state(ref)
    assert isinstance(found, perennial.Found), found
    return found.value


def _task_run_ref[In, T, E](step: perennial.StepState[T, E], definition: perennial.Task[In, T, E]) -> perennial.TaskRunRef[In, T, E]:
    assert isinstance(step.facts, perennial.StepEnded | perennial.StepOpen), step.facts
    assert isinstance(step.facts.run, perennial.StepHasRun), step.facts
    assert isinstance(step.facts.run.run_id, perennial.TaskRunId), step.facts
    return definition.ref(step.facts.run.run_id)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_a_child_graph_starts_takes_its_queue_and_priority_and_is_claimed_before_a_later_send(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('ss1_serial', reason='hold the queue'), perennial.Applied)
        run = await start_graph(runtime, _parent_serial_child, Num(n=1))
        await run_idle(runtime)
        child_ref = await _child_ref(runtime, run, 'child', _child_serial)
        scrape_step = await node_of(runtime, child_ref, 'scrape', _serial_scrape)
        scrape_ref = _task_run_ref(scrape_step, _serial_scrape)
        direct = await runtime.app.send(_serial_direct, Num(n=2))
        assert isinstance(direct, perennial.Sent), direct
        scrape_state = await _task_state(runtime, scrape_ref)
        direct_state = await _task_state(runtime, direct.run)
        assert isinstance(await runtime.app.queues.resume('ss1_serial', reason='go'), perennial.Applied)
        first_ended = None
        for _ in range(50):
            stepped = await runtime.run_next()
            assert isinstance(stepped, perennial.Ok), stepped
            scrape_now = await _task_state(runtime, scrape_ref)
            direct_now = await _task_state(runtime, direct.run)
            ended = [isinstance(s.state, perennial.RunEnded) for s in (scrape_now, direct_now)]
            if any(ended):
                first_ended = ended
                break
    for state in (scrape_state, direct_state):
        assert isinstance(state.queue, perennial.OnQueue) and state.queue.name == 'ss1_serial'
        assert state.priority == 30
    assert first_ended == [True, False], first_ended
