# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A graph that is paused between two steps, and the task runs that belong to a graph."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import FLOW_TASKS, Num, ok_task, open_runtime, run_idle, run_state_of, start_graph


@perennial.graph(
    'rs_two_steps',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _two_steps(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', ok_task, Num(first.value()), waits_for=perennial.AllOf(first))
    return g.end(output=second, completes_when=perennial.AllOf(second))


DEFS = perennial.Definitions(tasks=FLOW_TASKS, workflows=(_two_steps,))


async def _step_until_first_node_ended(rt: perennial.TestRuntime, run: perennial.GraphRunRef[Num, int]) -> None:
    for _ in range(50):
        found = await rt.app.step(run, 'first', ok_task)
        if isinstance(found, perennial.Found) and isinstance(found.value.facts, perennial.StepEnded):
            return
        assert isinstance(await rt.run_next(), perennial.Ok)
    raise AssertionError('the first node did not end')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_graph_paused_after_its_first_node_ended_starts_the_next_node_after_the_resume_with_the_real_value(
    db_url: str,
) -> None:
    rt = await open_runtime(DEFS, db_url)
    async with rt:
        run = await start_graph(rt, _two_steps, Num(n=42))
        await _step_until_first_node_ended(rt, run)
        paused = await rt.app.pause(run, reason='hold the second node')
        assert isinstance(paused, perennial.Applied), paused
        await run_idle(rt)
        while_paused = await rt.app.step(run, 'second', ok_task)
        paused_state = await run_state_of(rt, run)
        resumed = await rt.app.resume(run, reason='go on')
        assert isinstance(resumed, perennial.Applied), resumed
        await run_idle(rt)
        end = await rt.app.wait(run, max_wait=timedelta(seconds=5))
        second = await rt.app.step(run, 'second', ok_task)
    assert isinstance(paused_state, perennial.WorkflowRunPaused), paused_state
    assert isinstance(while_paused, perennial.Found) and not isinstance(while_paused.value.facts, perennial.StepEnded), while_paused
    assert end == perennial.Completed(42), end
    assert isinstance(second, perennial.Found) and second.value.outcome == perennial.Completed(42), second


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_an_open_task_run_that_belongs_to_a_graph_is_refused_as_a_step_of_a_workflow_run(
    db_url: str,
) -> None:
    rt = await open_runtime(DEFS, db_url)
    async with rt:
        run = await start_graph(rt, _two_steps, Num(n=7))
        step_run: perennial.TaskRunRef[perennial.EncodedValue, perennial.EncodedValue, perennial.EncodedError] | None = None
        for _ in range(50):
            found = await rt.app.step(run, 'first', ok_task)
            facts = found.value.facts if isinstance(found, perennial.Found) else None
            if isinstance(facts, perennial.StepOpen) and isinstance(facts.run, perennial.StepHasRun):
                assert isinstance(facts.run.run_id, perennial.TaskRunId), facts
                step_run = perennial.TaskRunRef.of_id(facts.run.run_id)
                break
            assert isinstance(await rt.run_next(), perennial.Ok)
        assert step_run is not None, 'the first node never had an open task run'
        refused = await rt.app.cancel(step_run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='a step')
    assert isinstance(refused, perennial.NotApplied) and isinstance(refused.reason, perennial.TaskRunIsStepOfWorkflowRun), refused
