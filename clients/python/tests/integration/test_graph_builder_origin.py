"""A graph builder reads what made its run: a caller, the durable run that started it as a child, or a rerun."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pytest

import horsies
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


def _origin_text(origin: horsies.Origin) -> str:
    match origin:
        case horsies.SentByCaller():
            return 'caller'
        case horsies.SentByRun(run_id=run, step=step):
            return f'run {run.to_text()} step {step}'
        case horsies.RerunOf(source=source):
            return f'rerun of {source.to_text()}'
        case other:
            return repr(other)


@shared_task('graph_origin_echo', retention=WEEK)
async def echo(attempt: horsies.AsyncAttempt, value: Origins) -> horsies.TaskResult[Origins]:
    _ = attempt
    return horsies.Ok(value)


@horsies.graph(
    'graph_origin_child',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    check_inputs=(Order(number=1),),
)
def origin_graph(g: horsies.GraphBuilder, order: Order) -> horsies.GraphEnd[Origins]:
    _ = order
    origins = Origins(origin=_origin_text(g.origin()), root_origin=_origin_text(g.root_origin()))
    only = g.task('only', echo, origins)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@horsies.durable_function(
    'graph_origin_parent',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=HOUR,
    retention=WEEK,
    other_targets=(origin_graph,),
)
async def parent(ctx: horsies.AsyncWorkflowContext, order: Order) -> horsies.WorkflowResult[Origins]:
    match await ctx.run_child(origin_graph, order):
        case horsies.Completed(origins):
            return horsies.Ok(origins)
        case horsies.NotCompleted() as failed:
            return failed


DEFINITIONS = horsies.Definitions(tasks=(echo,), workflows=(origin_graph, parent))


async def test_the_builder_of_a_child_graph_reads_the_run_that_started_it(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(parent, Order(number=1))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=SHORT)
    assert ended == horsies.Completed(
        Origins(origin=f'run {started.run.id.to_text()} step 1', root_origin='caller')
    )


async def test_the_builder_of_a_rerun_graph_reads_the_run_that_it_is_a_rerun_of(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        sent = await runtime.app.start(origin_graph, Order(number=1))
        assert isinstance(sent, horsies.Started), sent
        source = await runtime.app.start(origin_graph, Order(number=2))
        assert isinstance(source, horsies.Started), source
        # A rerun takes a source that failed or was cancelled, not one that completed.
        cancelled = await runtime.app.cancel(
            source.run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='a source to rerun'
        )
        assert isinstance(cancelled, horsies.Applied), cancelled
        await run_idle(runtime)
        first = await runtime.app.wait(sent.run, max_wait=SHORT)
        rerun = await runtime.app.rerun(source.run, reason='once more')
        assert isinstance(rerun, horsies.Rerun), rerun
        await run_idle(runtime)
        second = await runtime.app.wait(rerun.run, max_wait=SHORT)
    of_source = f'rerun of {source.run.id.to_text()}'
    assert first == horsies.Completed(Origins(origin='caller', root_origin='caller'))
    assert second == horsies.Completed(Origins(origin=of_source, root_origin=of_source))
