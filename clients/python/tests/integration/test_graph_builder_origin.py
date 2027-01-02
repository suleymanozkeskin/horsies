"""A graph builder reads what made its run: a caller, the durable run that started it as a child, or a rerun."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
SHORT = timedelta(seconds=5)


@dataclass(frozen=True)
class Order:
    number: int


@dataclass(frozen=True)
class Origins:
    origin: str
    root_origin: str


def _origin_text(origin: perennial.Origin) -> str:
    match origin:
        case perennial.SentByCaller():
            return 'caller'
        case perennial.SentByRun(run_id=run, step=step):
            return f'run {run.to_text()} step {step}'
        case perennial.RerunOf(source=source):
            return f'rerun of {source.to_text()}'
        case other:
            return repr(other)


@shared_task('graph_origin_echo', retention=WEEK)
async def echo(attempt: perennial.AsyncAttempt, value: Origins) -> perennial.TaskResult[Origins]:
    _ = attempt
    return perennial.Ok(value)


@perennial.graph(
    'graph_origin_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    check_inputs=(Order(number=1),),
)
def origin_graph(g: perennial.GraphBuilder, order: Order) -> perennial.GraphEnd[Origins]:
    _ = order
    origins = Origins(origin=_origin_text(g.origin()), root_origin=_origin_text(g.root_origin()))
    only = g.task('only', echo, origins)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.durable_function(
    'graph_origin_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(HOUR),
    retention=WEEK,
    other_targets=(origin_graph,),
)
async def parent(ctx: perennial.AsyncWorkflowContext, order: Order) -> perennial.WorkflowResult[Origins]:
    match await ctx.run_child(origin_graph, order):
        case perennial.Completed(origins):
            return perennial.Ok(origins)
        case perennial.NotCompleted() as failed:
            return failed


DEFINITIONS = perennial.Definitions(tasks=(echo,), workflows=(origin_graph, parent))


async def test_the_builder_of_a_child_graph_reads_the_run_that_started_it(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(parent, Order(number=1))
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=SHORT)
    assert ended == perennial.Completed(
        Origins(origin=f'run {started.run.id.to_text()} step 1', root_origin='caller')
    )


async def test_the_builder_of_a_rerun_graph_reads_the_run_that_it_is_a_rerun_of(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        sent = await runtime.app.start(origin_graph, Order(number=1))
        assert isinstance(sent, perennial.Started), sent
        source = await runtime.app.start(origin_graph, Order(number=2))
        assert isinstance(source, perennial.Started), source
        # A rerun takes a source that failed or was cancelled, not one that completed.
        cancelled = await runtime.app.cancel(
            source.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='a source to rerun'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        await run_idle(runtime)
        first = await runtime.app.wait(sent.run, max_wait=SHORT)
        rerun = await runtime.app.rerun(source.run, reason='once more')
        assert isinstance(rerun, perennial.Rerun), rerun
        await run_idle(runtime)
        second = await runtime.app.wait(rerun.run, max_wait=SHORT)
    of_source = f'rerun of {source.run.id.to_text()}'
    assert first == perennial.Completed(Origins(origin='caller', root_origin='caller'))
    assert second == perennial.Completed(Origins(origin=of_source, root_origin=of_source))
