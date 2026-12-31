"""A caller-transaction call on a connection with no open transaction is refused before anything is written.

A call on a connection in autocommit (psycopg) or outside a transaction block (asyncpg) would commit the Perennial write
at once, while the answer says that the run exists only if the caller commits. A rollback of the caller could not take
it back. So the adapter asks the driver for its transaction state and answers `InvalidCall(CALLER_TRANSACTION_NOT_OPEN)`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

# SAFETY: asyncpg has no type stubs in this environment.
import asyncpg  # pyright: ignore[reportMissingTypeStubs] -- asyncpg has no type stubs in this environment
import psycopg
import pytest
from sqlalchemy import URL, create_engine, make_url, text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.orm import Session

import perennial
from perennial import sets
from perennial.core.caller_tx import (
    TransactionNotOpen,
    TransactionOpen,
    TransactionStateUnknown,
    transaction_state_of,
)

_QUEUE = perennial.Queue('nt_q', priority=1)


@perennial.task(
    'nt_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


_DEFS = perennial.Definitions(tasks=(_task,))


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _task_run_count(db_url: str) -> int:
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        cursor = await conn.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


def _refused(result: sets.TxSendOutcome[perennial.AnyTaskRunRef]) -> None:
    assert isinstance(result, perennial.NotSent), result
    assert isinstance(result.reason, perennial.InvalidCall), result
    assert result.reason.code is perennial.InvalidCallCode.CALLER_TRANSACTION_NOT_OPEN
    assert result.reason.field == 'connection'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_on_a_psycopg_connection_in_autocommit_with_no_transaction_is_refused_and_writes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
            _refused(await rt.app.transaction(conn).now.send(_task, 1))
        assert await _task_run_count(db_url) == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_on_a_psycopg_connection_in_autocommit_inside_a_transaction_block_is_sent_on_commit(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
            async with conn.transaction():
                sent = await rt.app.transaction(conn).now.send(_task, 1)
        assert isinstance(sent, perennial.SentOnCommit), sent
        assert await _task_run_count(db_url) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_on_a_psycopg_connection_without_autocommit_is_sent_on_commit_and_a_rollback_takes_it_back(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            sent = await rt.app.transaction(conn).now.send(_task, 1)
            assert isinstance(sent, perennial.SentOnCommit), sent
            await conn.rollback()
        assert await _task_run_count(db_url) == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_on_an_asyncpg_connection_outside_a_transaction_block_is_refused_and_writes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        # SAFETY: the asyncpg package has no type stubs; the real connection is passed to the adapter
        conn: Any = await cast('Any', asyncpg).connect(db_url)
        try:
            _refused(await rt.app.transaction(conn).now.send(_task, 1))  # pyright: ignore[reportArgumentType]  # SAFETY: the test passes a bare asyncpg connection on purpose; the send refuses it at run time
            assert await _task_run_count(db_url) == 0
            async with conn.transaction():
                sent = await rt.app.transaction(conn).now.send(_task, 1)  # pyright: ignore[reportArgumentType]  # SAFETY: the test passes a bare asyncpg connection on purpose; the send refuses it at run time
            assert isinstance(sent, perennial.SentOnCommit), sent
        finally:
            await conn.close()
        assert await _task_run_count(db_url) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_state_of_the_real_connections_is_read_from_the_driver(db_url: str) -> None:
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        assert isinstance(transaction_state_of(conn), TransactionNotOpen)
        async with conn.transaction():
            assert isinstance(transaction_state_of(conn), TransactionOpen)
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        assert isinstance(transaction_state_of(conn), TransactionOpen)
    sync_conn = psycopg.connect(db_url, autocommit=True)
    try:
        assert isinstance(transaction_state_of(sync_conn), TransactionNotOpen)
        with sync_conn.transaction():
            assert isinstance(transaction_state_of(sync_conn), TransactionOpen)
    finally:
        sync_conn.close()


def test_a_connection_of_a_driver_that_cannot_tell_is_not_checked() -> None:
    class Unknown:
        pass

    state = transaction_state_of(Unknown())
    assert isinstance(state, TransactionStateUnknown) and state.driver == 'generic'


# --- SQLAlchemy: a connection in autocommit is refused, over each driver


def _sqlalchemy_url(db_url: str, driver: str) -> URL:
    return make_url(db_url).set(drivername=f'postgresql+{driver}', query={})


async def _send_on_sqlalchemy(rt: perennial.TestRuntime, conn: AsyncConnection) -> sets.TxSendOutcome[perennial.AnyTaskRunRef]:
    # SAFETY: the page names SQLAlchemy 2 connections as a driver, and the call adapts them at run time; the declared protocol has the positional form of psycopg and asyncpg only.
    return await rt.app.transaction(cast('Any', conn)).now.send(_task, 1)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('driver', ['psycopg', 'asyncpg'])
@pytest.mark.parametrize('set_on', ['engine', 'connection'])
async def test_a_send_on_an_async_sqlalchemy_connection_in_autocommit_is_refused_and_writes_nothing(
    db_url: str, driver: str, set_on: str
) -> None:
    url = _sqlalchemy_url(db_url, driver)
    engine = create_async_engine(url, isolation_level='AUTOCOMMIT') if set_on == 'engine' else create_async_engine(url)
    try:
        async with await _open(db_url) as rt:
            async with engine.connect() as conn:
                if set_on == 'connection':
                    await conn.execution_options(isolation_level='AUTOCOMMIT')
                _refused(await _send_on_sqlalchemy(rt, conn))
                # SQLAlchemy opens no transaction in the database here: `begin()` changes nothing in autocommit.
                async with conn.begin():
                    _refused(await _send_on_sqlalchemy(rt, conn))
            assert await _task_run_count(db_url) == 0
    finally:
        await engine.dispose()


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('driver', ['psycopg', 'asyncpg'])
async def test_an_async_sqlalchemy_connection_without_autocommit_sends_on_commit_and_a_rollback_takes_it_back(
    db_url: str, driver: str
) -> None:
    engine = create_async_engine(_sqlalchemy_url(db_url, driver))
    try:
        async with await _open(db_url) as rt:
            async with engine.connect() as conn:
                # No statement ran yet: the first one of the send begins the transaction.
                sent = await _send_on_sqlalchemy(rt, conn)
                assert isinstance(sent, perennial.SentOnCommit), sent
                await conn.rollback()
                assert await _task_run_count(db_url) == 0
                sent = await _send_on_sqlalchemy(rt, conn)
                assert isinstance(sent, perennial.SentOnCommit), sent
                await conn.commit()
            assert await _task_run_count(db_url) == 1
    finally:
        await engine.dispose()


@pytest.mark.integration
def test_the_state_of_a_blocking_sqlalchemy_connection_is_read_from_its_driver(db_url: str) -> None:
    engine = create_engine(_sqlalchemy_url(db_url, 'psycopg'))
    try:
        with engine.connect() as conn:
            assert isinstance(transaction_state_of(conn), TransactionOpen)
        with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as conn:
            assert isinstance(transaction_state_of(conn), TransactionNotOpen)
            conn.execute(text('BEGIN'))
            assert isinstance(transaction_state_of(conn), TransactionOpen), 'the caller began a transaction by a statement'
            conn.execute(text('ROLLBACK'))
            assert isinstance(transaction_state_of(conn), TransactionNotOpen)
        with engine.connect() as conn:
            conn.invalidate()
            assert isinstance(transaction_state_of(conn), TransactionNotOpen)
            assert conn.invalidated, 'the check opened no new connection'
        assert isinstance(transaction_state_of(conn), TransactionStateUnknown), 'a closed connection refuses its statement itself'
        with Session(engine) as session:
            assert isinstance(transaction_state_of(session), TransactionStateUnknown), 'an ORM session is not checked'
    finally:
        engine.dispose()
