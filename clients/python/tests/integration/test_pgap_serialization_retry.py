# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportArgumentType=false, reportCallIssue=false
"""Two serializable caller transactions that read what the other writes: the send that meets the serialization failure
is refused with the retry condition `AFTER_CALLER_TRANSACTION_RESTART`, and the retry of the whole transaction sends."""

from __future__ import annotations

from datetime import timedelta

import psycopg
import pytest
from psycopg.rows import TupleRow

import perennial
from tests.transaction_support import ConnectionCanOnlyRollBack, connection_state

RETRY_AFTER_RESTART = perennial.RetryCondition.AFTER_CALLER_TRANSACTION_RESTART


@perennial.task(
    'pgap_ser_double',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


DEFS = perennial.Definitions(tasks=(_double,))


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _serializable(db_url: str) -> psycopg.AsyncConnection[TupleRow]:
    connection = await psycopg.AsyncConnection.connect(db_url)
    await connection.execute('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE')
    return connection


async def _run_count(db_url: str) -> int:
    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_meets_a_serialization_failure_is_refused_with_the_restart_of_the_whole_transaction_and_the_restart_sends(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        winner = await _serializable(db_url)
        loser = await _serializable(db_url)
        retry: psycopg.AsyncConnection[TupleRow] | None = None
        try:
            await winner.execute('SELECT count(*) FROM perennial.perennial_task_runs')
            await loser.execute('SELECT count(*) FROM perennial.perennial_task_runs')
            sent_winner = await rt.app.transaction(winner).now.send(_double, 1)
            await winner.commit()
            sent_loser = await rt.app.transaction(loser).now.send(_double, 2)
            loser_state = await connection_state(loser)
            await loser.rollback()
            runs_after_conflict = await _run_count(db_url)
            retry = await _serializable(db_url)
            await retry.execute('SELECT count(*) FROM perennial.perennial_task_runs')
            sent_retry = await rt.app.transaction(retry).now.send(_double, 2)
            await retry.commit()
        finally:
            for connection in (winner, loser, retry):
                if connection is not None:
                    await connection.close()
        runs_after_retry = await _run_count(db_url)
    assert isinstance(sent_winner, perennial.SentOnCommit), sent_winner
    assert isinstance(sent_loser, perennial.NotSent) and isinstance(sent_loser.reason, perennial.CallerTransactionFailed), sent_loser
    assert sent_loser.reason.cause is perennial.TransientCode.DATABASE_TRANSACTION_CONFLICT, sent_loser
    assert sent_loser.reason.retry is RETRY_AFTER_RESTART
    assert 'could not serialize access' in sent_loser.reason.detail, sent_loser.reason.detail
    assert isinstance(loser_state, ConnectionCanOnlyRollBack), loser_state
    assert runs_after_conflict == 1, 'the refused send wrote nothing'
    assert isinstance(sent_retry, perennial.SentOnCommit), sent_retry
    assert runs_after_retry == 2
