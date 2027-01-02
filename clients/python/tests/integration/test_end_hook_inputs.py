"""What an end hook reads: the ref of the ended run by its form, and an end kind that agrees with the end."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Never

import pytest

import perennial
from tests.flow_support import FLOW_TASKS, FlowError, Num, fail_task, ok_task, open_runtime, run_idle
from tests.task_support import WEEK, shared_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)


RUN_HOOKS: list[perennial.RunEndHookInput[Num, int, Never]] = []
STEP_HOOKS: list[perennial.StepEndHookInput[Num, int, FlowError]] = []


@pytest.fixture(autouse=True)
def no_hook_ran() -> Iterator[None]:
    RUN_HOOKS.clear()
    STEP_HOOKS.clear()
    yield
    RUN_HOOKS.clear()
    STEP_HOOKS.clear()


@shared_task('hook_inputs_run', retention=WEEK)
async def run_hook(
    attempt: perennial.AsyncAttempt, value: perennial.RunEndHookInput[Num, int, Never]
) -> perennial.TaskResult[None]:
    _ = attempt
    RUN_HOOKS.append(value)
    return perennial.Ok(None)


@shared_task('hook_inputs_step', retention=WEEK)
async def step_hook(
    attempt: perennial.AsyncAttempt, value: perennial.StepEndHookInput[Num, int, FlowError]
) -> perennial.TaskResult[None]:
    _ = attempt
    STEP_HOOKS.append(value)
    return perennial.Ok(None)


@perennial.graph(
    'hook_inputs_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    check_inputs=(Num(n=1),),
    end_hooks=(perennial.EndHook.task(run_hook),),
)
def hooked_graph(g: perennial.GraphBuilder, value: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', ok_task, value)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.durable_function(
    'hook_inputs_durable',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    end_hooks=(perennial.EndHook.task(run_hook),),
)
async def hooked_durable(ctx: perennial.AsyncWorkflowContext, value: Num) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(value.n)


@perennial.durable_function(
    'hook_inputs_child', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def long_child(ctx: perennial.AsyncWorkflowContext, value: Num) -> perennial.WorkflowResult[int]:
    await ctx.sleep(timedelta(minutes=50))
    return perennial.Ok(value.n)


@perennial.durable_function(
    'hook_inputs_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=2)),
    retention=WEEK,
    other_targets=(long_child, fail_task),
)
async def parent(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[str]:
    hooks = (perennial.EndHook.task(step_hook),)
    match how:
        case 'failed_step':
            perennial.ignore(await ctx.run_step(fail_task, Num(n=1), end_hooks=hooks))
        case 'child_past_its_deadline':
            perennial.ignore(await ctx.run_child(long_child, Num(n=1), deadline=timedelta(minutes=1), end_hooks=hooks))
        case _:
            perennial.ignore(await ctx.run_child(long_child, Num(n=1), end_hooks=hooks))
    return perennial.Ok('done')


DEFINITIONS = perennial.Definitions(
    tasks=(*FLOW_TASKS, run_hook, step_hook), workflows=(hooked_graph, hooked_durable, long_child, parent)
)


async def test_the_end_hook_of_a_run_reads_a_ref_of_the_form_of_the_run(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        graph = await runtime.app.start(hooked_graph, Num(n=2))
        durable = await runtime.app.start(hooked_durable, Num(n=2))
        assert isinstance(graph, perennial.Started) and isinstance(durable, perennial.Started), (graph, durable)
        await run_idle(runtime)
    runs = {hook.run.id: hook.run for hook in RUN_HOOKS}
    assert set(runs) == {graph.run.id, durable.run.id}
    assert isinstance(runs[graph.run.id], perennial.GraphRunRef), runs
    assert isinstance(runs[durable.run.id], perennial.DurableRunRef), runs


async def test_the_step_hook_of_a_child_run_that_an_operator_cancelled_reads_a_cancelled_end(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(parent, 'cancelled_child')
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        step = await runtime.app.step(started.run, 1, long_child)
        assert isinstance(step, perennial.Found), step
        assert isinstance(step.value.facts, perennial.StepOpen), step
        assert isinstance(step.value.facts.run, perennial.StepHasRun), step
        child = step.value.facts.run.run_id
        assert isinstance(child, perennial.WorkflowRunId), step
        cancelled = await runtime.app.cancel(
            long_child.ref(child), running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='not needed'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        await run_idle(runtime)
    (hook,) = STEP_HOOKS
    assert isinstance(hook.end, perennial.NotCompleted), hook.end
    assert isinstance(hook.end.reason, perennial.Cancelled), hook.end
    assert hook.end.reason.code is perennial.CancelCause.CANCELLED_BY_OPERATOR, hook.end
    assert hook.end_kind is perennial.StepEndKind.CANCELLED


async def test_the_step_hook_of_a_child_run_past_its_deadline_reads_a_deadline_end(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(parent, 'child_past_its_deadline')
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        moved = await runtime.clock.advance(timedelta(minutes=2))
        assert isinstance(moved, perennial.Ok), moved
        await run_idle(runtime)
    (hook,) = STEP_HOOKS
    assert isinstance(hook.end, perennial.NotCompleted), hook.end
    assert isinstance(hook.end.reason, perennial.DeadlinePassed), hook.end
    assert hook.end_kind is perennial.StepEndKind.DEADLINE_PASSED


async def test_the_step_hook_of_a_step_with_a_declared_error_reads_a_failed_end(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(parent, 'failed_step')
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
    (hook,) = STEP_HOOKS
    assert hook.end == FlowError(why='failed:1')
    assert hook.end_kind is perennial.StepEndKind.FAILED
