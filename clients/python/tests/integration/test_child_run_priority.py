"""The `priority` of a child run: `ctx.run_child` and `ctx.start_child`."""

from __future__ import annotations

from datetime import timedelta

import psycopg
import pytest

import horsies
from tests.flow_support import open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

HOUR = timedelta(hours=1)
CHILD_QUEUE = horsies.Queue('child_priority_flows', priority=20)


@horsies.durable_function(
    'child_priority_child', version=1, execution=horsies.Execution.SHARED, queue=CHILD_QUEUE, deadline=HOUR, retention=WEEK
)
async def child(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    return horsies.Ok(x)


@horsies.durable_function(
    'child_priority_parent', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
async def parent(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    horsies.ignore(await ctx.run_child(child, x, priority=1))
    horsies.ignore(await ctx.run_child(child, x))
    started = await ctx.start_child(child, x, when_parent_ends=horsies.ChildAtParentEnd.CANCEL, priority=100)
    _ = await ctx.wait_first(started, until=HOUR)
    return horsies.Ok(x)


async def _child_start_priorities(db_url: str) -> list[int | None]:
    """The priority that each child run of the database was started with, in step order. `None`: the call named none."""
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute(
            'SELECT start_priority FROM horsies.horsies_workflow_runs '
            'WHERE parent_workflow_run_id IS NOT NULL ORDER BY parent_step_seq'
        )
        return [row[0] for row in await cursor.fetchall()]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_run_starts_with_the_priority_of_its_call_and_a_call_that_names_none_stores_none(db_url: str) -> None:
    runtime = await open_runtime(horsies.Definitions(workflows=(child, parent)), db_url)
    async with runtime:
        started = await runtime.app.start(parent, 7)
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        priorities = await _child_start_priorities(db_url)
    assert isinstance(state, horsies.RunEnded), state
    assert priorities == [1, None, 100]
