"""A caller that leaves a call in its transaction (a cancel, a signal): no statement of Perennial runs on the connection
after the caller left, and the exception of the caller reaches the caller."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any, cast

# SAFETY: asyncpg has no type stubs in this environment.
import asyncpg  # pyright: ignore[reportMissingTypeStubs] -- asyncpg has no type stubs in this environment
import psycopg
import pytest

import perennial
from tests.flow_support import open_runtime
from tests.task_support import WEEK, shared_task


@shared_task('leave_double', retention=WEEK)
async def _double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


DEFINITIONS = perennial.Definitions(tasks=(_double,))


async def _runs_written(db_url: str) -> int:
    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute('SELECT count(*) FROM perennial.perennial_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


class _HeldConnection:
    """An asyncpg connection that lists the statements of the caller, and holds each one until `release` is set."""

    def __init__(self, inner: Any) -> None:  # SAFETY: asyncpg has no type stubs in this environment
        self._inner = inner
        self.asked = asyncio.Event()
        self.release = asyncio.Event()
        self.ran: list[str] = []

    def is_in_transaction(self) -> bool:
        return bool(self._inner.is_in_transaction())

    async def _hold(self, query: str) -> None:
        self.asked.set()
        await self.release.wait()
        self.ran.append(query)

    async def execute(self, query: str, *params: object) -> object:
        await self._hold(query)
        return await self._inner.execute(query, *params)

    async def fetch(self, query: str, *params: object) -> Sequence[Sequence[object]]:
        await self._hold(query)
        return await self._inner.fetch(query, *params)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancelled_send_runs_no_statement_on_the_connection_after_the_caller_rolled_back(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        inner: Any = await cast('Any', asyncpg).connect(db_url)  # SAFETY: asyncpg has no type stubs in this environment
        try:
            held = _HeldConnection(inner)
            transaction = inner.transaction()
            await transaction.start()
            connection: Any = held  # SAFETY: the wrapper has the methods of an asyncpg connection that the adapter uses
            call = asyncio.create_task(runtime.app.transaction(connection).now.send(_double, 1))
            await asyncio.wait_for(held.asked.wait(), timeout=20)
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call
            await transaction.rollback()
            held.release.set()  # the connection serves other work now
            await asyncio.sleep(1.0)
            written = await _runs_written(db_url)
        finally:
            await inner.close()
    assert held.ran == [], f'Perennial ran {len(held.ran)} statements on the connection after its caller had left'
    assert written == 0, 'a send of a rolled back transaction was committed'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_is_cancelled_while_the_client_connects_writes_nothing_after_the_caller_rolled_back(
    db_url: str,
) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        assert isinstance(await runtime.app.send(_double, 0), perennial.Sent)  # the id range is open from here on
        before = await _runs_written(db_url)
        created = perennial.AsyncPerennial.create(DEFINITIONS, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        blocker = await psycopg.AsyncConnection.connect(db_url)
        connection: Any = await cast('Any', asyncpg).connect(db_url)  # SAFETY: asyncpg has no type stubs in this environment
        try:
            async with created.value as app:
                await blocker.execute('LOCK TABLE perennial.perennial_migrations, perennial.perennial_installation IN ACCESS EXCLUSIVE MODE')
                transaction = connection.transaction()
                await transaction.start()
                call = asyncio.create_task(app.transaction(connection).now.send(_double, 1))
                _, waiting = await asyncio.wait({call}, timeout=1.0)
                assert waiting, f'the first call of the client did not wait for the connect: {call}'
                call.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await call
                await transaction.rollback()
                await blocker.rollback()  # the connect of the client goes on now
                assert isinstance(await app.ops.database_time(), perennial.Found)
                await asyncio.sleep(1.0)
                after = await _runs_written(db_url)
        finally:
            await blocker.close()
            await connection.close()
    assert after == before, 'a send of a rolled back transaction was committed'


class _InterruptedConnection:
    """A blocking connection whose first statement is interrupted, as Ctrl-C interrupts the driver."""

    def __init__(self) -> None:
        self.statements = 0

    def execute(self, query: str, params: Sequence[object], /) -> object:
        _ = (query, params)
        self.statements += 1
        raise KeyboardInterrupt('the operator interrupts the statement')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyboard_interrupt_in_a_statement_of_a_blocking_caller_transaction_reaches_the_caller(
    db_url: str,
) -> None:
    connection = _InterruptedConnection()
    outcomes: list[object] = []

    def work() -> None:
        created = perennial.Perennial.create(DEFINITIONS, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        with created.value as app:
            given: Any = connection  # SAFETY: the connection has the one method that the adapter calls
            outcomes.append(app.transaction(given).now.send(_double, 1))

    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        assert isinstance(await runtime.app.send(_double, 0), perennial.Sent)
        with pytest.raises(KeyboardInterrupt):
            await asyncio.to_thread(work)
    assert outcomes == [], f'the interrupt became the outcome {outcomes}'
    assert connection.statements == 1
