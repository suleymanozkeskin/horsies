"""A failed statement of a database step raises `DatabaseStatementFailed`, whose `cause` is one of three kinds. A function
that returns nothing answers `None`."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

import perennial
from tests.task_support import WEEK

_QUEUE = perennial.Queue('fs_flows', priority=10)

_CAUSES: list[perennial.StatementFailureCause] = []
"""The cause of each failed statement, in order."""


async def _run(tx: perennial.AsyncCallerTransaction, sql: str) -> None:
    try:
        await tx.connection.execute(sql, ())
    except perennial.DatabaseStatementFailed as failed:
        _CAUSES.append(failed.cause)


@perennial.database_step_task('fs_step', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
async def _step(tx: perennial.AsyncCallerTransaction, statements: list[str]) -> perennial.DatabaseStepResult[str]:
    """Runs each statement. A body that already met a failure in an earlier run of the step does nothing."""
    if _CAUSES:
        return perennial.Ok('ran again')
    for sql in statements:
        await _run(tx, sql)
    return perennial.Ok('ran once')


@perennial.database_step_task('fs_late', timeout=timedelta(seconds=1), retry=perennial.Retry.none())
async def _late(tx: perennial.AsyncCallerTransaction, sql: str) -> perennial.DatabaseStepResult[str]:
    """Runs its statement after the timeout of the step."""
    await asyncio.sleep(1.5)
    await _run(tx, sql)
    return perennial.Ok('ran late')


@perennial.database_step_task('fs_notify', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
async def _notify(tx: perennial.AsyncCallerTransaction, channel: str) -> perennial.DatabaseStepResult[str]:
    answer = await tx.connection.execute("SELECT pg_notify($1, 'x')", (channel,))
    return perennial.Ok(repr((answer.rows, answer.row_count)))


@perennial.durable_function(
    'fs_flow', version=1, execution=perennial.Execution.SHARED, queue=_QUEUE, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
)
async def _flow(ctx: perennial.AsyncWorkflowContext, statements: list[str]) -> perennial.WorkflowResult[str]:
    match statements:
        case []:
            end = await ctx.run_database_step(_notify, 'fs_channel')
        case ['after the timeout', late]:
            end = await ctx.run_database_step(_late, late)
        case _:
            end = await ctx.run_database_step(_step, statements)
    match end:
        case perennial.Completed(value):
            return perennial.Ok(value)
        case perennial.NotCompleted(reason):
            return perennial.Ok(f'NOT_COMPLETED {reason.code.value}')


_DEFS = perennial.Definitions(tasks=(_step, _late, _notify), workflows=(_flow,))


async def _step_end(db_url: str, statements: list[str]) -> str:
    _CAUSES.clear()
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_flow, statements)
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed), ended
        return ended.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_statement_that_the_database_refuses_has_its_sqlstate_and_a_later_one_is_not_sent(db_url: str) -> None:
    end = await _step_end(db_url, ['SELECT 1 / 0', 'SELECT 1'])
    assert _CAUSES == [
        perennial.StatementRefusedByDatabase('22012'),
        perennial.StatementRefusedByEngine(perennial.StatementRefusalCode.TRANSACTION_ABORTED),
    ]
    assert end == 'NOT_COMPLETED STEP_TRANSACTION_ABORTED'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_statement_that_perennial_refuses_has_the_code_of_the_rule(db_url: str) -> None:
    end = await _step_end(db_url, ['COMMIT', 'SELECT 1.5::numeric'])
    assert _CAUSES == [
        perennial.StatementRefusedByEngine(perennial.StatementRefusalCode.TRANSACTION_CONTROL),
        perennial.StatementRefusedByEngine(perennial.StatementRefusalCode.COLUMN_TYPE_NOT_SUPPORTED),
    ]
    assert end == 'ran once'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_statement_after_the_timeout_of_the_step_names_the_timeout(db_url: str) -> None:
    end = await _step_end(db_url, ['after the timeout', 'SELECT 1'])
    assert _CAUSES == [perennial.StatementRefusedByEngine(perennial.StatementRefusalCode.STEP_TIMEOUT_PASSED)]
    assert end == 'NOT_COMPLETED TASK_TIMEOUT'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_connection_commits_nothing_and_the_next_wake_up_runs_the_body_again(db_url: str) -> None:
    end = await _step_end(db_url, ['SELECT pg_terminate_backend(pg_backend_pid())'])
    assert _CAUSES == [perennial.StatementConnectionLost()]
    assert end == 'ran again', 'the step has no retry policy, and its value is that of the second run'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_function_that_returns_nothing_answers_none(db_url: str) -> None:
    assert await _step_end(db_url, []) == '(((None,),), 1)'
