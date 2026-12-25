"""A statement and a call of a database step that the body started and did not await are a part of the step: they end
before the step does, and the step commits with them. One that starts after the body returned is refused."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import psycopg
import pytest

import horsies
from tests.task_support import WEEK, shared_task

_QUEUE = horsies.Queue('uw_flows', priority=10)


@shared_task('uw_work', retention=WEEK)
async def _work(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


_LEFT: list[asyncio.Future[Any]] = []


@horsies.database_step_task('uw_step', timeout=timedelta(seconds=10), retry=horsies.Retry.none())
async def _hurried_step(tx: horsies.AsyncCallerTransaction, how: str) -> horsies.DatabaseStepResult[str]:
    """Starts a statement and a send, and returns while they run. Its late statement starts after its return."""

    async def late() -> str:
        await asyncio.sleep(0.2)
        try:
            await tx.connection.execute("INSERT INTO app_orders (id) VALUES ('late')", ())
        except horsies.DatabaseStatementFailed as refused:
            return repr(refused.cause)
        return 'the late statement ran'

    _LEFT.append(asyncio.ensure_future(tx.connection.execute("INSERT INTO app_orders (id) VALUES ('hurried')", ())))
    _LEFT.append(asyncio.ensure_future(tx.now.send(_work, 1)))
    _LEFT.append(asyncio.ensure_future(late()))
    if how == 'AFTER_A_TURN':
        await asyncio.sleep(0)
    return horsies.Ok('returned')


@horsies.durable_function(
    'uw_flow', version=1, execution=horsies.Execution.SHARED, queue=_QUEUE, deadline=timedelta(hours=1), retention=WEEK
)
async def _flow(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[str]:
    match await ctx.run_database_step(_hurried_step, how):
        case horsies.Completed(value):
            return horsies.Ok(value)
        case horsies.NotCompleted(reason):
            return horsies.Ok(f'NOT_COMPLETED {reason.code.value}')


_DEFS = horsies.Definitions(tasks=(_work, _hurried_step), workflows=(_flow,))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['AT_ONCE', 'AFTER_A_TURN'])
async def test_a_statement_and_a_call_that_a_step_body_did_not_await_are_a_part_of_the_step(db_url: str, how: str) -> None:
    _LEFT.clear()
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt, await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        await connection.execute('CREATE TABLE app_orders (id text PRIMARY KEY)')
        started = await rt.app.start(_flow, how)
        assert isinstance(started, horsies.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, horsies.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, horsies.Completed) and ended.value == 'returned', ended
        rows = await (await connection.execute('SELECT id FROM app_orders ORDER BY id')).fetchall()
        runs = await (
            await connection.execute('SELECT count(*) FROM horsies.horsies_task_runs WHERE workflow_run_id IS NULL')
        ).fetchone()
        late = await asyncio.wait_for(_LEFT[2], timeout=5)
        assert (rows, runs, late) == ([('hurried',)], (1,), repr(horsies.StatementRefusedByHorsies(horsies.StatementRefusalCode.NO_OPEN_STEP)))
