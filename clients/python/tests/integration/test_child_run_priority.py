"""The `priority` of a child run: `ctx.run_child` and `ctx.start_child`."""

from __future__ import annotations

from datetime import timedelta

import psycopg
import pytest

import perennial
from tests.flow_support import open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

HOUR = timedelta(hours=1)
CHILD_QUEUE = perennial.Queue('child_priority_flows', priority=20)


@perennial.durable_function(
    'child_priority_child', version=1, execution=perennial.Execution.SHARED, queue=CHILD_QUEUE, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def child(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    return perennial.Ok(x)


@perennial.durable_function(
    'child_priority_parent', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(HOUR), retention=WEEK
)
async def parent(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    perennial.ignore(await ctx.run_child(child, x, priority=1))
    perennial.ignore(await ctx.run_child(child, x))
    started = await ctx.start_child(child, x, when_parent_ends=perennial.ChildAtParentEnd.CANCEL, priority=100)
    _ = await ctx.wait(started, until=HOUR)
    return perennial.Ok(x)


async def _child_start_priorities(db_url: str) -> list[int | None]:
    """The priority that each child run of the database was started with, in step order. `None`: the call named none."""
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cursor = await conn.execute(
            'SELECT start_priority FROM perennial.perennial_workflow_runs '
            'WHERE parent_workflow_run_id IS NOT NULL ORDER BY parent_step_seq'
        )
        return [row[0] for row in await cursor.fetchall()]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_child_run_starts_with_the_priority_of_its_call_and_a_call_that_names_none_stores_none(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(workflows=(child, parent)), db_url)
    async with runtime:
        started = await runtime.app.start(parent, 7)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
        priorities = await _child_start_priorities(db_url)
    assert isinstance(state, perennial.RunEnded), state
    assert priorities == [1, None, 100]
