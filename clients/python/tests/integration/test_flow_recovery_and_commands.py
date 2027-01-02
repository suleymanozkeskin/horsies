# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Graphs after a crash of the engine or the loss of a worker, and pause and cancel commands, on the test runtime.

`crash_at` makes the next pass that reaches the point die; the next step recovers as a fresh worker.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial

import perennial.sets
from tests.flow_support import (
    FLOW_TASKS,
    FlowError,
    Num,
    end_of,
    fail_task,
    is_completed_step,
    is_failed_step,
    is_skipped_step,
    node_of,
    ok_task,
    open_runtime,
    run_idle,
    run_state_of,
    start_graph,
    table_count,
)

_CRASH_AFTER_THE_LAST_WORK = [
    perennial.CrashPoint.AFTER_END_COMMIT,
    perennial.CrashPoint.AFTER_FRONTIER_COMMIT,
    perennial.CrashPoint.AFTER_WAKE_UP_SLICE_COMMIT,
    perennial.CrashPoint.AFTER_RUN_END_BEFORE_NOTICE,
]


@perennial.task(
    'rc_retry_on_loss',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=perennial.PROCESS_LOSS_CODES),
    retention=perennial.Retention.days(7),
)
async def _retry_on_loss(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n)


def _graph(name: str, deadline: timedelta = timedelta(hours=3)) -> perennial.GraphDecorator[Num]:
    return perennial.graph(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(deadline),
        retention=perennial.Retention.days(7),
        check_inputs=(Num(n=1),),
    )


@_graph('rc_chain')
def _chain(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', ok_task, Num(first.value()), waits_for=perennial.AllOf(first))
    third = g.task('third', ok_task, Num(second.value()), waits_for=perennial.AllOf(second))
    return g.end(output=third, completes_when=perennial.AllOf(third))


@_graph('rc_chain_fails_in_the_middle')
def _chain_fails_in_the_middle(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', fail_task, Num(first.value()), waits_for=perennial.AllOf(first))
    third = g.task('third', ok_task, Num(second.value()), waits_for=perennial.AllOf(second))
    return g.end(output=third, completes_when=perennial.AllOf(third))


@_graph('rc_pausable')
def _pausable(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    gate = g.sleep('gate', timedelta(hours=1), waits_for=perennial.AllOf(first))
    last = g.task('last', ok_task, Num(first.value()), waits_for=perennial.AllOf(first, gate))
    return g.end(output=last, completes_when=perennial.AllOf(last))


@_graph('rc_crash_of_an_optional_task')
def _crash_of_an_optional_task(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    optional = g.task('optional', ok_task, data)
    later = g.task('later', ok_task, Num(5), waits_for=perennial.AllOf(optional.ended()))
    return g.end(output=later, completes_when=perennial.AllOf(later))


@_graph('rc_draining_node_without_retry')
def _draining_node_without_retry(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@_graph('rc_draining_node_with_retry')
def _draining_node_with_retry(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _retry_on_loss, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@_graph('rc_parent_of_a_child')
def _parent_of_a_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _chain, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('rc_parent_of_a_failing_child')
def _parent_of_a_failing_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _chain_fails_in_the_middle, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


@_graph('rc_parent_of_a_sleeping_child')
def _parent_of_a_sleeping_child(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    child = g.child('child', _pausable, data)
    return g.end(output=child, completes_when=perennial.AllOf(child))


DEFINITIONS = perennial.Definitions(
    tasks=(*FLOW_TASKS, _retry_on_loss),
    workflows=(
        _chain, _chain_fails_in_the_middle, _pausable, _crash_of_an_optional_task, _draining_node_without_retry,
        _draining_node_with_retry, _parent_of_a_child, _parent_of_a_failing_child, _parent_of_a_sleeping_child,
    ),
)


def _is_failed_end(end: perennial.sets.GraphWaitOutcome[int]) -> bool:
    return isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.EndJoinNotMet)


# --- pause and cancel ---------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_paused_graph_can_be_cancelled_and_the_task_that_was_still_waiting_is_skipped(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _pausable, Num(n=2))
        await run_idle(runtime)
        paused = await runtime.app.pause(run, reason='hold')
        await run_idle(runtime)
        paused_state = await run_state_of(runtime, run)
        last_before = await node_of(runtime, run, 'last', ok_task)
        cancelled = await runtime.app.cancel(run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='stop')
        await run_idle(runtime)
        state = await run_state_of(runtime, run)
        last_after = await node_of(runtime, run, 'last', ok_task)
        first = await node_of(runtime, run, 'first', ok_task)
    assert isinstance(paused, perennial.Applied), paused
    assert isinstance(paused_state, perennial.WorkflowRunPaused), paused_state
    assert perennial.StepOpen is type(last_before.facts)
    assert isinstance(cancelled, perennial.Applied), cancelled
    assert state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert is_completed_step(first.facts)
    assert is_skipped_step(last_after.facts), last_after.facts


# --- a crash after the last work: the stored result is the result -------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('point', _CRASH_AFTER_THE_LAST_WORK, ids=lambda point: point.name)
async def test_a_crash_after_the_last_task_ended_still_completes_the_graph_with_its_result_and_runs_no_task_twice(
    db_url: str, point: perennial.CrashPoint
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _chain, Num(n=3))
        runtime.crash_at(point)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        steps = [await node_of(runtime, run, node, ok_task) for node in ('first', 'second', 'third')]
        task_runs = await table_count(db_url, 'perennial_task_runs')
    assert end == perennial.Completed(3)
    assert state == perennial.RunEnded(perennial.RunEndKind.COMPLETED)
    assert [step.outcome for step in steps] == [perennial.Completed(3)] * 3
    assert task_runs == 3


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('point', _CRASH_AFTER_THE_LAST_WORK, ids=lambda point: point.name)
async def test_a_crash_after_a_task_failed_still_fails_the_graph_with_the_stored_error_and_skips_the_rest(
    db_url: str, point: perennial.CrashPoint
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _chain_fails_in_the_middle, Num(n=3))
        runtime.crash_at(point)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        first = await node_of(runtime, run, 'first', ok_task)
        second = await node_of(runtime, run, 'second', fail_task)
        third = await node_of(runtime, run, 'third', ok_task)
        task_runs = await table_count(db_url, 'perennial_task_runs')
    assert _is_failed_end(end)
    assert state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_completed_step(first.facts)
    assert is_failed_step(second.facts) and second.outcome == FlowError(why='failed:3')
    assert is_skipped_step(third.facts)
    assert task_runs == 2


# --- a lost worker ------------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_that_ran_when_its_worker_died_fails_as_a_lost_attempt_and_a_later_task_that_needs_only_its_end_still_runs(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _crash_of_an_optional_task, Num(n=1))
        runtime.crash_at(perennial.CrashPoint.AFTER_BEGIN_COMMIT)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        optional = await node_of(runtime, run, 'optional', ok_task)
        later = await node_of(runtime, run, 'later', ok_task)
    assert end == perennial.Completed(5)
    assert is_failed_step(optional.facts)
    assert isinstance(optional.outcome, perennial.NotCompleted) and isinstance(optional.outcome.reason, perennial.BuiltInFailure)
    assert optional.outcome.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
    assert is_completed_step(later.facts)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_required_task_that_ran_when_its_worker_died_fails_the_graph(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _chain, Num(n=1))
        runtime.crash_at(perennial.CrashPoint.AFTER_BEGIN_COMMIT)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        first = await node_of(runtime, run, 'first', ok_task)
        second = await node_of(runtime, run, 'second', ok_task)
    assert _is_failed_end(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_failed_step(first.facts)
    assert is_skipped_step(second.facts)


async def _cancel_from_the_body_then_lose_the_worker(
    db_url: str, graph: perennial.Graph[Num, int], task: perennial.Task[Num, int, FlowError]
) -> tuple[perennial.WorkflowRunState, perennial.StepState[int, FlowError], perennial.Applied]:
    """The body of `task` cancels its own graph (running steps finish) and returns; the worker dies before the end commits."""
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, graph, Num(n=1))
        applied: list[object] = []

        async def stand_in(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, FlowError]:
            applied.append(
                await attempt.app.cancel(run, running_steps=perennial.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='drain')
            )
            return perennial.Ok(value.n)

        runtime.with_body(task, stand_in)
        runtime.crash_at(perennial.CrashPoint.BEFORE_END_COMMIT)
        await run_idle(runtime)
        assert isinstance(await runtime.clock.advance(timedelta(seconds=30)), perennial.Ok)
        await run_idle(runtime)
        state = await run_state_of(runtime, run)
        node = await node_of(runtime, run, 'only', task)
    assert len(applied) == 1, applied
    command = applied[0]
    assert isinstance(command, perennial.Applied), applied
    return state, node, command


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_that_runs_when_its_graph_is_cancelled_and_loses_its_worker_fails_when_the_loss_is_not_retried(
    db_url: str,
) -> None:
    state, only, _ = await _cancel_from_the_body_then_lose_the_worker(db_url, _draining_node_without_retry, ok_task)
    assert state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert is_failed_step(only.facts), only.facts
    assert isinstance(only.outcome, perennial.NotCompleted) and isinstance(only.outcome.reason, perennial.BuiltInFailure)
    assert only.outcome.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_node_that_loses_its_worker_while_its_graph_is_cancelled_fails_and_is_not_run_again_by_its_retry_policy(
    db_url: str,
) -> None:
    state, only, _ = await _cancel_from_the_body_then_lose_the_worker(
        db_url, _draining_node_with_retry, _retry_on_loss
    )
    assert state == perennial.RunEnded(perennial.RunEndKind.CANCELLED)
    assert is_failed_step(only.facts), only.facts
    assert isinstance(only.outcome, perennial.NotCompleted) and isinstance(only.outcome.reason, perennial.BuiltInFailure)
    assert only.outcome.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER


# --- a crash with a child -----------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'point',
    [
        perennial.CrashPoint.AFTER_FRONTIER_COMMIT,
        perennial.CrashPoint.AFTER_WAKE_UP_SLICE_COMMIT,
        perennial.CrashPoint.AFTER_END_COMMIT,
        perennial.CrashPoint.AFTER_RUN_END_BEFORE_NOTICE,
    ],
    ids=lambda point: point.name,
)
async def test_a_crash_while_a_parent_has_a_child_still_completes_the_child_and_the_parent_and_makes_one_child_run(
    db_url: str, point: perennial.CrashPoint
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _parent_of_a_child, Num(n=3))
        runtime.crash_at(point)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        child = await node_of(runtime, run, 'child', _chain)
        workflow_runs = await table_count(db_url, 'perennial_workflow_runs')
    assert end == perennial.Completed(3)
    assert is_completed_step(child.facts) and child.outcome == perennial.Completed(3)
    assert workflow_runs == 2


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'point',
    [
        perennial.CrashPoint.AFTER_FRONTIER_COMMIT,
        perennial.CrashPoint.AFTER_WAKE_UP_SLICE_COMMIT,
        perennial.CrashPoint.AFTER_END_COMMIT,
        perennial.CrashPoint.AFTER_RUN_END_BEFORE_NOTICE,
    ],
    ids=lambda point: point.name,
)
async def test_a_crash_while_a_parent_has_a_failing_child_still_fails_the_child_and_the_parent(
    db_url: str, point: perennial.CrashPoint
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _parent_of_a_failing_child, Num(n=3))
        runtime.crash_at(point)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        state = await run_state_of(runtime, run)
        child = await node_of(runtime, run, 'child', _chain_fails_in_the_middle)
    assert _is_failed_end(end) and state == perennial.RunEnded(perennial.RunEndKind.FAILED)
    assert is_failed_step(child.facts)
    assert isinstance(child.outcome, perennial.NotCompleted) and isinstance(child.outcome.reason, perennial.EndJoinNotMet)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_worker_while_a_child_is_open_lets_the_child_and_the_parent_complete_after_the_recovery(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        run = await start_graph(runtime, _parent_of_a_sleeping_child, Num(n=3))
        await run_idle(runtime)
        child_open = await node_of(runtime, run, 'child', _pausable)
        lost = await runtime.lose_worker()
        await run_idle(runtime)
        assert isinstance(await runtime.clock.advance(timedelta(hours=2)), perennial.Ok)
        await run_idle(runtime)
        end = await end_of(runtime, run)
        child = await node_of(runtime, run, 'child', _pausable)
    assert isinstance(child_open.facts, perennial.StepOpen), child_open.facts
    assert isinstance(lost, perennial.Ok), lost
    assert end == perennial.Completed(3)
    assert is_completed_step(child.facts)
