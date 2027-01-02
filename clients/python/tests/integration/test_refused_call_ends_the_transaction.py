"""A refused call of `tx` leaves the transaction able only to roll back, also when the client refuses the call itself, and
so does a call that ends with a defect.

The rows of the caller and the runs of its calls are stored together, or not at all, also when the caller forgets the
refusal and commits. The rule is the same on a connection of the caller and in the transaction of a database step. A
batch names the item that fails a check, also when the client makes the check.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Protocol, cast

# SAFETY: asyncpg has no type stubs in this environment.
import asyncpg  # pyright: ignore[reportMissingTypeStubs] -- asyncpg has no type stubs in this environment
import psycopg
import pytest

import perennial
from tests.task_support import WEEK, shared_task
from tests.transaction_support import ConnectionCanOnlyRollBack, connection_state

_QUEUE = perennial.Queue('rc_flows', priority=10)


@shared_task('rc_work', retention=WEEK)
async def _work(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@dataclass(frozen=True)
class RefusedStep:
    by_the_core: bool
    declares: bool


class StepGaveUp(perennial.Error, code='RC_STEP_GAVE_UP'):
    seen: list[str]


# SAFETY: a value of another type than the declared `int`; the types refuse it, and the client must refuse it too.
_MISFIT = cast('int', 'not a number')
# SAFETY: as `_MISFIT`, for the input of the flow.
_NO_STEP = cast('RefusedStep', 'not a step')


async def _refused_send(tx: perennial.AsyncCallerTransaction[Any], *, by_the_core: bool) -> str:
    """One refused send: the core refuses a priority of 0, the client refuses an input of another type."""
    sent = await (tx.now.send(_work, 1, priority=0) if by_the_core else tx.now.send(_work, _MISFIT))
    assert isinstance(sent, perennial.NotSent), sent
    assert isinstance(sent.reason, perennial.InvalidCall), sent.reason
    return sent.reason.code.value


@perennial.database_step_task('rc_step', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
async def _step(tx: perennial.AsyncCallerTransaction, how: RefusedStep) -> perennial.DatabaseStepResult[list[str], StepGaveUp]:
    await tx.connection.execute("INSERT INTO app_orders (id) VALUES ('before')", ())
    seen = [await _refused_send(tx, by_the_core=how.by_the_core)]
    try:
        await tx.connection.execute("INSERT INTO app_orders (id) VALUES ('after')", ())
        seen.append('the statement ran')
    except Exception as refused:
        seen.append(type(refused).__name__)
    later = await tx.now.send(_work, 2)
    if isinstance(later, perennial.NotSent) and isinstance(later.reason, perennial.CallerTransactionFailed):
        seen.append(later.reason.cause.value)
    else:
        seen.append(type(later).__name__)
    return perennial.Err(StepGaveUp(seen=seen)) if how.declares else perennial.Ok(seen)


@perennial.durable_function(
    'rc_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=WEEK,
)
async def _flow(ctx: perennial.AsyncWorkflowContext, how: RefusedStep) -> perennial.WorkflowResult[list[str]]:
    match await ctx.run_database_step(_step, how):
        case perennial.Completed(value):
            return perennial.Ok(['COMPLETED', *value])
        case StepGaveUp(seen=seen):
            return perennial.Ok(seen)
        case perennial.NotCompleted(reason):
            return perennial.Ok(['NOT_COMPLETED', reason.code.value])


_DEFS = perennial.Definitions(tasks=(_work, _step), workflows=(_flow,))


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        await connection.execute('CREATE TABLE app_orders (id text PRIMARY KEY)')
    return created.value


async def _stored(db_url: str) -> tuple[int, int]:
    """The count of the rows of the caller, and of the runs that its calls made."""
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        cursor = await connection.execute(
            'SELECT (SELECT count(*) FROM app_orders), '
            '(SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id IS NULL)'
        )
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0]), int(row[1])


class _RefusedCall(Protocol):
    """A call in a caller transaction with an input that the client refuses. Its outcome has the type of its verb."""

    def __call__(self, tx: perennial.AsyncCallerTransaction[Any], /) -> Awaitable[object]: ...


_REFUSED_BY_THE_CLIENT: dict[str, _RefusedCall] = {
    'send': lambda tx: tx.now.send(_work, _MISFIT),
    'send_batch': lambda tx: tx.now.send_batch(_work, [perennial.SendItem(1), perennial.SendItem(_MISFIT)]),
    'start': lambda tx: tx.now.start(_flow, _NO_STEP),
    'send_keyed': lambda tx: tx.after_commit.send_keyed(_work, 1, key=perennial.Once('a\ud800b', keep=timedelta(minutes=1))),
}


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('call', _REFUSED_BY_THE_CLIENT)
async def test_a_call_that_the_client_refuses_leaves_a_psycopg_transaction_able_only_to_roll_back(
    db_url: str, call: str
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            await connection.execute("INSERT INTO app_orders (id) VALUES ('row')")
            refused = await _REFUSED_BY_THE_CLIENT[call](rt.app.transaction(connection))
            assert isinstance(refused, (perennial.NotSent, perennial.NotStarted)), refused
            state = await connection_state(connection)
            # The caller forgets the refusal: PostgreSQL turns the commit of an aborted transaction into a rollback.
            await connection.commit()
        assert isinstance(state, ConnectionCanOnlyRollBack), state
        assert await _stored(db_url) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_while_another_statement_runs_on_an_asyncpg_connection_is_no_lost_connection(db_url: str) -> None:
    """asyncpg refuses the second statement and keeps the connection: the call names what the driver said."""
    async with await _open(db_url) as rt:
        # SAFETY: the asyncpg package has no type stubs; the real connection is passed to the adapter
        connection: Any = await cast('Any', asyncpg).connect(db_url)
        try:
            transaction = connection.transaction()
            await transaction.start()
            running = asyncio.ensure_future(connection.execute('SELECT pg_sleep(1)'))
            await asyncio.sleep(0.1)
            assert not running.done(), 'the first statement ended before the send'
            with pytest.raises(perennial.PerennialDefect, match='another operation is in progress'):
                _ = await rt.app.transaction(connection).now.send(_work, 1)
            await running
            assert not connection.is_closed()
            await transaction.rollback()
            assert await connection.fetchval('SELECT 1') == 1
        finally:
            await connection.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_call_that_the_client_refuses_leaves_an_asyncpg_transaction_able_only_to_roll_back(db_url: str) -> None:
    async with await _open(db_url) as rt:
        # SAFETY: the asyncpg package has no type stubs; the real connection is passed to the adapter
        connection: Any = await cast('Any', asyncpg).connect(db_url)
        try:
            transaction = connection.transaction()
            await transaction.start()
            await connection.execute("INSERT INTO app_orders (id) VALUES ('row')")
            assert await _refused_send(rt.app.transaction(connection), by_the_core=False) == 'INPUT_REFUSED'
            with pytest.raises(Exception, match='current transaction is aborted'):
                await connection.execute('SELECT 1')
            await transaction.commit()
        finally:
            await connection.close()
        assert await _stored(db_url) == (0, 0)


class _ClockRowTwice:
    """An asyncpg connection whose answer to the clock statement of a call has its row twice: a statement of one row that
    every call in the transaction runs. The client reads it as an asyncpg connection: it has `fetch` and an async
    `execute`."""

    # SAFETY: the asyncpg package has no type stubs; the real connection is kept as it is.
    def __init__(self, connection: Any) -> None:
        self._connection = connection

    async def execute(self, sql: str, *params: object) -> object:
        return await self._connection.execute(sql, *params)

    async def fetch(self, sql: str, *params: object) -> list[object]:
        rows: list[object] = await self._connection.fetch(sql, *params)
        return [*rows, *rows] if 'perennial_clock_timestamp' in sql else rows

    def is_in_transaction(self) -> bool:
        return bool(self._connection.is_in_transaction())

    def is_closed(self) -> bool:
        return bool(self._connection.is_closed())


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_call_that_ends_with_a_defect_leaves_the_transaction_able_only_to_roll_back(db_url: str) -> None:
    async with await _open(db_url) as rt:
        # SAFETY: the asyncpg package has no type stubs; the real connection is passed to the wrapper
        connection: Any = await cast('Any', asyncpg).connect(db_url)
        try:
            transaction = connection.transaction()
            await transaction.start()
            await connection.execute("INSERT INTO app_orders (id) VALUES ('row')")
            # A batch: a send of one item runs one statement of another shape.
            items = [perennial.SendItem(1), perennial.SendItem(2)]
            with pytest.raises(perennial.PerennialDefect, match='OneRowStatementGaveRows'):
                _ = await rt.app.transaction(_ClockRowTwice(connection)).now.send_batch(_work, items)
            with pytest.raises(Exception, match='current transaction is aborted'):
                await connection.execute('SELECT 1')
            await transaction.commit()
        finally:
            await connection.close()
        assert await _stored(db_url) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_blocking_call_that_the_client_refuses_leaves_the_transaction_able_only_to_roll_back(db_url: str) -> None:
    async with await _open(db_url):

        def blocking() -> None:
            created = perennial.Perennial.create(_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            with created.value as app, psycopg.connect(db_url) as connection:
                connection.execute("INSERT INTO app_orders (id) VALUES ('row')")
                sent = app.transaction(connection).now.send(_work, _MISFIT)
                assert isinstance(sent, perennial.NotSent), sent
                with pytest.raises(psycopg.errors.InFailedSqlTransaction):
                    connection.execute('SELECT 1')
                connection.commit()

        await asyncio.to_thread(blocking)
        assert await _stored(db_url) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_refused_call_on_a_connection_with_no_open_transaction_changes_nothing_on_it(db_url: str) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
            assert await _refused_send(rt.app.transaction(connection), by_the_core=False) == 'INPUT_REFUSED'
            cursor = await connection.execute('SELECT 1')
            assert await cursor.fetchone() == (1,)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('by_the_core', [True, False])
async def test_a_step_that_goes_on_after_a_refused_call_ends_with_its_declared_error_and_stores_nothing(
    db_url: str, by_the_core: bool
) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_flow, RefusedStep(by_the_core=by_the_core, declares=True))
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        code = 'COUNT_OUT_OF_RANGE' if by_the_core else 'INPUT_REFUSED'
        assert isinstance(ended, perennial.Completed), ended
        assert ended.value[0] == code and ended.value[2] == 'TRANSACTION_ALREADY_ABORTED', ended
        assert ended.value[1] != 'the statement ran', ended
        assert await _stored(db_url) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('by_the_core', [True, False])
async def test_a_step_that_returns_a_value_after_a_refused_call_ends_as_a_failure_of_its_body_and_stores_nothing(
    db_url: str, by_the_core: bool
) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_flow, RefusedStep(by_the_core=by_the_core, declares=False))
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed), ended
        assert ended.value == ['NOT_COMPLETED', 'STEP_TRANSACTION_ABORTED'], ended
        assert await _stored(db_url) == (0, 0)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_batch_names_the_item_that_fails_a_check_of_the_client_or_of_the_core(db_url: str) -> None:
    good, misfit = perennial.SendItem(1), perennial.SendItem(_MISFIT)
    of_the_core = perennial.SendItem(1, priority=0)
    async with await _open(db_url) as rt:
        outcomes = {
            ('INPUT_REFUSED', 'input'): await rt.app.send_batch(_work, [good, misfit]),
            ('COUNT_OUT_OF_RANGE', 'priority'): await rt.app.send_batch(_work, [good, of_the_core]),
        }
        for expected, outcome in outcomes.items():
            assert isinstance(outcome, perennial.NotSent), outcome
            assert isinstance(outcome.reason, perennial.BatchItemRefused), outcome.reason
            assert outcome.reason.item == 1, outcome.reason
            assert (outcome.reason.cause.code.value, outcome.reason.cause.field) == expected, outcome.reason
        assert await _stored(db_url) == (0, 0)
