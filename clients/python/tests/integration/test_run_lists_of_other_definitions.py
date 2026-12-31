"""A run list shows the runs of the database, not only the runs of the workflows that the app defines.

An operator tool, or a build that no longer has a workflow, lists its runs too: the core gives the form of each run.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial

_LIMIT_NAME = 'list_other_limit'
_LIMIT = perennial.RunLimit(_LIMIT_NAME, initial_max_open=10, when_full=perennial.WhenFull.REFUSE)


@perennial.task(
    'list_other_task',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _other_task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'list_other_durable',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(1),
    run_limit=_LIMIT,
)
async def _other_durable(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    await ctx.sleep(timedelta(minutes=30))
    return perennial.Ok(value)


@perennial.graph(
    'list_other_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    check_inputs=(1,),
    retention=perennial.Retention.days(1),
    run_limit=_LIMIT,
)
def _other_graph(g: perennial.GraphBuilder, value: int) -> perennial.GraphEnd[int]:
    node = g.task('node', _other_task, value)
    return g.end(output=node, completes_when=perennial.AllOf(node))


_ALL = perennial.Definitions(tasks=(_other_task,), workflows=(_other_durable, _other_graph))
_NO_WORKFLOW = perennial.Definitions(tasks=(_other_task,))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_run_lists_show_a_workflow_run_that_the_app_does_not_define(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_ALL, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        durable = await rt.app.start(_other_durable, 1)
        graph = await rt.app.start(_other_graph, 2)
        assert isinstance(durable, perennial.Started) and isinstance(graph, perennial.Started), (durable, graph)
        assert isinstance(await rt.run_until_idle(max_items=500), perennial.Ok)

        operator = perennial.AsyncPerennial.create(_NO_WORKFLOW, database=perennial.Database(url=db_url))
        assert isinstance(operator, perennial.Ok), operator
        async with operator.value as app:
            forms: dict[object, perennial.RunForm] = {}
            for run_filter in (
                perennial.RunFilter.open_workflow_runs(),
                perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED),
            ):
                listed = await app.ops.list_runs(run_filter, page_size=10)
                assert isinstance(listed, perennial.Found), listed
                forms.update({item.run_id: item.form for item in listed.value.items})
            assert forms == {
                durable.run.id: perennial.RunForm.DURABLE_FUNCTION,
                graph.run.id: perennial.RunForm.GRAPH,
            }

            holders = await app.limits.list_runs(_LIMIT_NAME, page_size=10)
            assert isinstance(holders, perennial.Found), holders
            assert {item.run_id: item.form for item in holders.value.items}[durable.run.id] is perennial.RunForm.DURABLE_FUNCTION
