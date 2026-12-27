"""A run list shows the runs of the database, not only the runs of the workflows that the app defines.

An operator tool, or a build that no longer has a workflow, lists its runs too: the core gives the form of each run.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies

_LIMIT_NAME = 'list_other_limit'
_LIMIT = horsies.RunLimit(_LIMIT_NAME, initial_max_open=10, when_full=horsies.WhenFull.REFUSE)


@horsies.task(
    'list_other_task',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _other_task(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@horsies.durable_function(
    'list_other_durable',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(1),
    run_limit=_LIMIT,
)
async def _other_durable(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[int]:
    await ctx.sleep(timedelta(minutes=30))
    return horsies.Ok(value)


@horsies.graph(
    'list_other_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(hours=1),
    check_inputs=(1,),
    retention=horsies.Retention.days(1),
    run_limit=_LIMIT,
)
def _other_graph(g: horsies.GraphBuilder, value: int) -> horsies.GraphEnd[int]:
    node = g.task('node', _other_task, value)
    return g.end(output=node, completes_when=horsies.AllOf(node))


_ALL = horsies.Definitions(tasks=(_other_task,), workflows=(_other_durable, _other_graph))
_NO_WORKFLOW = horsies.Definitions(tasks=(_other_task,))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_run_lists_show_a_workflow_run_that_the_app_does_not_define(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_ALL, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        durable = await rt.app.start(_other_durable, 1)
        graph = await rt.app.start(_other_graph, 2)
        assert isinstance(durable, horsies.Started) and isinstance(graph, horsies.Started), (durable, graph)
        assert isinstance(await rt.run_until_idle(max_items=500), horsies.Ok)

        operator = horsies.AsyncHorsies.create(_NO_WORKFLOW, database=horsies.Database(url=db_url))
        assert isinstance(operator, horsies.Ok), operator
        async with operator.value as app:
            forms: dict[object, horsies.RunForm] = {}
            for run_filter in (
                horsies.RunFilter.open_workflow_runs(),
                horsies.RunFilter.ended_workflow_runs(children=horsies.ChildRuns.INCLUDED),
            ):
                listed = await app.ops.list_runs(run_filter, page_size=10)
                assert isinstance(listed, horsies.Found), listed
                forms.update({item.run_id: item.form for item in listed.value.items})
            assert forms == {
                durable.run.id: horsies.RunForm.DURABLE_FUNCTION,
                graph.run.id: horsies.RunForm.GRAPH,
            }

            holders = await app.limits.list_runs(_LIMIT_NAME, page_size=10)
            assert isinstance(holders, horsies.Found), holders
            assert {item.run_id: item.form for item in holders.value.items}[durable.run.id] is horsies.RunForm.DURABLE_FUNCTION
