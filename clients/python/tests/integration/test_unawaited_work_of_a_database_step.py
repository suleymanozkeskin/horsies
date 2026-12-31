"""A statement and a call of a database step that the body started and did not await are a part of the step: they end
before the step does, and the step commits with them. One that starts after the body returned is refused."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import psycopg
import pytest

import perennial
from tests.task_support import WEEK, shared_task

_QUEUE = perennial.Queue('uw_flows', priority=10)


@shared_task('uw_work', retention=WEEK)
async def _work(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


_LEFT: list[asyncio.Future[Any]] = []


@perennial.database_step_task('uw_step', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
async def _hurried_step(tx: perennial.AsyncCallerTransaction, how: str) -> perennial.DatabaseStepResult[str]:
    """Starts a statement and a send, and returns while they run. Its late statement starts after its return."""

    async def late() -> str:
        await asyncio.sleep(0.2)
        try:
            await tx.connection.execute("INSERT INTO app_orders (id) VALUES ('late')", ())
        except perennial.DatabaseStatementFailed as refused:
            return repr(refused.cause)
        return 'the late statement ran'

    _LEFT.append(asyncio.ensure_future(tx.connection.execute("INSERT INTO app_orders (id) VALUES ('hurried')", ())))
    _LEFT.append(asyncio.ensure_future(tx.now.send(_work, 1)))
    _LEFT.append(asyncio.ensure_future(late()))
    if how == 'AFTER_A_TURN':
        await asyncio.sleep(0)
    return perennial.Ok('returned')


@perennial.durable_function(
    'uw_flow', version=1, execution=perennial.Execution.SHARED, queue=_QUEUE, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
)
async def _flow(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[str]:
    match await ctx.run_database_step(_hurried_step, how):
        case perennial.Completed(value):
            return perennial.Ok(value)
        case perennial.NotCompleted(reason):
            return perennial.Ok(f'NOT_COMPLETED {reason.code.value}')


_DEFS = perennial.Definitions(tasks=(_work, _hurried_step), workflows=(_flow,))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['AT_ONCE', 'AFTER_A_TURN'])
async def test_a_statement_and_a_call_that_a_step_body_did_not_await_are_a_part_of_the_step(db_url: str, how: str) -> None:
    _LEFT.clear()
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt, await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        await connection.execute('CREATE TABLE app_orders (id text PRIMARY KEY)')
        started = await rt.app.start(_flow, how)
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed) and ended.value == 'returned', ended
        rows = await (await connection.execute('SELECT id FROM app_orders ORDER BY id')).fetchall()
        runs = await (
            await connection.execute('SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id IS NULL')
        ).fetchone()
        late = await asyncio.wait_for(_LEFT[2], timeout=5)
        assert (rows, runs, late) == ([('hurried',)], (1,), repr(perennial.StatementRefusedByEngine(perennial.StatementRefusalCode.NO_OPEN_STEP)))
