# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportArgumentType=false, reportCallIssue=false
"""Two serializable caller transactions that read what the other writes: the send that meets the serialization failure
is refused with the retry condition `AFTER_CALLER_TRANSACTION_RESTART`, and the retry of the whole transaction sends."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import psycopg
import pytest

import horsies

RETRY_AFTER_RESTART = horsies.RetryCondition.AFTER_CALLER_TRANSACTION_RESTART


@horsies.task(
    'pgap_ser_double',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(7),
)
async def _double(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value * 2)


DEFS = horsies.Definitions(tasks=(_double,))


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _serializable(db_url: str) -> psycopg.AsyncConnection[Any]:
    connection = await psycopg.AsyncConnection.connect(db_url)
    await connection.execute('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE')
    return connection


async def _run_count(db_url: str) -> int:
    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute('SELECT count(*) FROM horsies.horsies_task_runs')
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
        retry: psycopg.AsyncConnection[Any] | None = None
        try:
            await winner.execute('SELECT count(*) FROM horsies.horsies_task_runs')
            await loser.execute('SELECT count(*) FROM horsies.horsies_task_runs')
            sent_winner = await rt.app.transaction(winner).send(_double, 1)
            await winner.commit()
            sent_loser = await rt.app.transaction(loser).send(_double, 2)
            try:
                await loser.execute('SELECT 1')
                loser_can_only_roll_back = False
            except psycopg.errors.InFailedSqlTransaction:
                loser_can_only_roll_back = True
            await loser.rollback()
            runs_after_conflict = await _run_count(db_url)
            retry = await _serializable(db_url)
            await retry.execute('SELECT count(*) FROM horsies.horsies_task_runs')
            sent_retry = await rt.app.transaction(retry).send(_double, 2)
            await retry.commit()
        finally:
            for connection in (winner, loser, retry):
                if connection is not None:
                    await connection.close()
        runs_after_retry = await _run_count(db_url)
    assert isinstance(sent_winner, horsies.SentOnCommit), sent_winner
    assert isinstance(sent_loser, horsies.NotSent) and isinstance(sent_loser.reason, horsies.CallerTransactionFailed), sent_loser
    assert sent_loser.reason.cause is horsies.TransientCode.DATABASE_TRANSACTION_CONFLICT, sent_loser
    assert sent_loser.reason.retry is RETRY_AFTER_RESTART
    assert 'could not serialize access' in sent_loser.reason.detail, sent_loser.reason.detail
    assert loser_can_only_roll_back
    assert runs_after_conflict == 1, 'the refused send wrote nothing'
    assert isinstance(sent_retry, horsies.SentOnCommit), sent_retry
    assert runs_after_retry == 2
