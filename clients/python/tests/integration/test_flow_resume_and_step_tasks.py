# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A graph that is paused between two steps, and the task runs that belong to a graph."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies
from tests.flow_support import FLOW_TASKS, Num, ok_task, open_runtime, run_idle, run_state_of, start_graph


@horsies.graph(
    'rs_two_steps',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=30),
    retention=horsies.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _two_steps(g: horsies.GraphBuilder, data: Num) -> horsies.GraphEnd[int]:
    first = g.task('first', ok_task, data)
    second = g.task('second', ok_task, Num(first.value()), waits_for=horsies.AllOf(first))
    return g.end(output=second, completes_when=horsies.AllOf(second))


DEFS = horsies.Definitions(tasks=FLOW_TASKS, workflows=(_two_steps,))


async def _step_until_first_node_ended(rt: horsies.TestRuntime, run: horsies.GraphRunRef[Num, int]) -> None:
    for _ in range(50):
        found = await rt.app.step(run, 'first', ok_task)
        if isinstance(found, horsies.Found) and isinstance(found.value.facts, horsies.StepEnded):
            return
        assert isinstance(await rt.run_next(), horsies.Ok)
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
        assert isinstance(paused, horsies.Applied), paused
        await run_idle(rt)
        while_paused = await rt.app.step(run, 'second', ok_task)
        paused_state = await run_state_of(rt, run)
        resumed = await rt.app.resume(run, reason='go on')
        assert isinstance(resumed, horsies.Applied), resumed
        await run_idle(rt)
        end = await rt.app.wait(run, max_wait=timedelta(seconds=5))
        second = await rt.app.step(run, 'second', ok_task)
    assert isinstance(paused_state, horsies.WorkflowRunPaused), paused_state
    assert isinstance(while_paused, horsies.Found) and not isinstance(while_paused.value.facts, horsies.StepEnded), while_paused
    assert end == horsies.Completed(42), end
    assert isinstance(second, horsies.Found) and second.value.outcome == horsies.Completed(42), second


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_of_an_open_task_run_that_belongs_to_a_graph_is_refused_as_a_step_of_a_workflow_run(
    db_url: str,
) -> None:
    rt = await open_runtime(DEFS, db_url)
    async with rt:
        run = await start_graph(rt, _two_steps, Num(n=7))
        step_run: horsies.TaskRunRef[horsies.EncodedValue, horsies.EncodedValue, horsies.EncodedError] | None = None
        for _ in range(50):
            found = await rt.app.step(run, 'first', ok_task)
            facts = found.value.facts if isinstance(found, horsies.Found) else None
            if isinstance(facts, horsies.StepOpen) and isinstance(facts.run, horsies.StepHasRun):
                assert isinstance(facts.run.run_id, horsies.TaskRunId), facts
                step_run = horsies.TaskRunRef.of_id(facts.run.run_id)
                break
            assert isinstance(await rt.run_next(), horsies.Ok)
        assert step_run is not None, 'the first node never had an open task run'
        refused = await rt.app.cancel(step_run, scope=horsies.CancelScope.ONLY_IF_NOT_RUNNING, reason='a step')
    assert isinstance(refused, horsies.NotApplied) and isinstance(refused.reason, horsies.TaskRunIsStepOfWorkflowRun), refused
