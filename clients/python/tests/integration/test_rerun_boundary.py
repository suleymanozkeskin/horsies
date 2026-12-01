"""The caller's connection of ``rerun_task_in`` and ``rerun_task_in_async``.

The rerun commits or rolls back with the caller's own writes only on a
connection with an open transaction. A connection with no open transaction,
and a connection in ``AUTOCOMMIT`` mode (each statement commits at once),
break that, so the rerun runs nothing on them and writes nothing. The check
of the connection comes before any statement and before the app's handle is
used: the error is ``RerunInTransactionNotUsable``.

Each shape runs through the blocking and the async call of the app.
"""

from __future__ import annotations

import asyncio
from typing import Final

import pytest
import pytest_asyncio
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from horsies import (
    AppTransaction,
    CallerTransactionAfter,
    RerunInError,
    RerunInTransactionNotUsable,
    RerunQueued,
    SendInRetry,
    TransactionNotUsableReason,
)
from horsies.core.app import Horsies
from horsies.core.types.result import Err, Result

from tests.integration.rerun_in_support import DATABASE, suite_app
from tests.integration.task_history_harness import (
    HistorySchema,
    prepare_move_storage,
    terminalization_schema_fixture,
)
from tests.integration.test_rerun_trace_carrier import command
from tests.integration.test_task_history_rerun import (
    CLASS_DAYS,
    CLASS_KEY,
    policy,
    seed_failed_source,
)
from horsies.core.models.tracing import NoTracing

pytestmark = [pytest.mark.integration]

AUTOCOMMIT: Final = 'AUTOCOMMIT'

terminalization_schema = terminalization_schema_fixture('task_history_it_rerun_boundary')

_COUNT_TASKS_SQL: Final = text('SELECT count(*) FROM horsies_tasks')


@pytest_asyncio.fixture()
async def python_family(terminalization_schema: HistorySchema) -> None:
    """The family row that the install of a Python broker records."""
    async with terminalization_schema.engine.begin() as connection:
        _ = await connection.execute(
            text(
                'INSERT INTO horsies_client_family (only_row, family, recorded_at) '
                "VALUES (TRUE, 'PYTHON', now())"
            )
        )


@pytest_asyncio.fixture()
async def source(terminalization_schema: HistorySchema, python_family: None) -> str:
    """A failed source whose move retained its input, committed."""
    async with terminalization_schema.engine.begin() as connection:
        await prepare_move_storage(connection, CLASS_KEY, duration_days=CLASS_DAYS)
        return await seed_failed_source(connection)


def async_engine_of(schema: HistorySchema, *, isolation_level: str | None) -> AsyncEngine:
    options: dict[str, str] = {} if isolation_level is None else {'isolation_level': isolation_level}
    return create_async_engine(
        schema.engine.url,
        connect_args={'options': f'-csearch_path={schema.schema_name}'},
        **options,
    )


def blocking_engine_of(schema: HistorySchema, *, isolation_level: str | None) -> Engine:
    options: dict[str, str] = {} if isolation_level is None else {'isolation_level': isolation_level}
    return create_engine(
        schema.engine.url,
        connect_args={'options': f'-csearch_path={schema.schema_name}'},
        **options,
    )


async def task_count(schema: HistorySchema) -> int:
    async with schema.engine.connect() as connection:
        return (await connection.execute(_COUNT_TASKS_SQL)).scalar_one()


def assert_refused(
    result: Result[RerunQueued, RerunInError], reason: TransactionNotUsableReason
) -> None:
    match result:
        case Err(
            RerunInTransactionNotUsable(
                database='core',
                reason=refused,
                message=message,
                transaction_after=CallerTransactionAfter.UNCHANGED,
                retry=SendInRetry.NEVER,
            )
        ):
            assert refused is reason
            assert message
        case other:
            raise AssertionError(f'expected TransactionNotUsable({reason}), got {other!r}')


@pytest.fixture()
def app() -> Horsies:
    return suite_app(tracing=NoTracing())


@pytest.mark.asyncio
class TestAsyncRerunBoundary:
    async def test_no_open_transaction(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = async_engine_of(terminalization_schema, isolation_level=None)
        try:
            async with engine.connect() as connection:
                outcome = await app.rerun_task_in_async(
                    AppTransaction(connection, database=DATABASE), command(source), policy()
                )
                await connection.rollback()
        finally:
            await engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.NO_OPEN_TRANSACTION)
        assert await task_count(terminalization_schema) == 0

    async def test_autocommit_option_of_the_connection(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = async_engine_of(terminalization_schema, isolation_level=None)
        try:
            async with engine.connect() as connection:
                connection = await connection.execution_options(isolation_level=AUTOCOMMIT)
                outcome = await app.rerun_task_in_async(
                    AppTransaction(connection, database=DATABASE), command(source), policy()
                )
        finally:
            await engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.AUTOCOMMIT)
        assert await task_count(terminalization_schema) == 0

    async def test_autocommit_option_of_the_engine(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = async_engine_of(terminalization_schema, isolation_level=AUTOCOMMIT)
        try:
            async with engine.connect() as connection:
                outcome = await app.rerun_task_in_async(
                    AppTransaction(connection, database=DATABASE), command(source), policy()
                )
        finally:
            await engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.AUTOCOMMIT)
        assert await task_count(terminalization_schema) == 0


def _blocking_rerun(
    schema: HistorySchema,
    app: Horsies,
    source: str,
    *,
    isolation_level: str | None,
    autocommit_option: bool,
    close: bool,
) -> Result[RerunQueued, RerunInError]:
    """One blocking rerun on a connection of the shape that the flags name.
    It runs on a thread with no event loop: the blocking form refuses a
    thread that runs one."""
    engine = blocking_engine_of(schema, isolation_level=isolation_level)
    try:
        connection = engine.connect()
        try:
            if autocommit_option:
                connection = connection.execution_options(isolation_level=AUTOCOMMIT)
            if close:
                connection.close()
            outcome = app.rerun_task_in(
                AppTransaction(connection, database=DATABASE), command(source), policy()
            )
            if not close:
                connection.rollback()
        finally:
            connection.close()
    finally:
        engine.dispose()
    return outcome


@pytest.mark.asyncio
class TestBlockingRerunBoundary:
    async def test_no_open_transaction(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        outcome = await asyncio.to_thread(
            _blocking_rerun,
            terminalization_schema,
            app,
            source,
            isolation_level=None,
            autocommit_option=False,
            close=False,
        )
        assert_refused(outcome, TransactionNotUsableReason.NO_OPEN_TRANSACTION)
        assert await task_count(terminalization_schema) == 0

    async def test_autocommit_option_of_the_connection(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        outcome = await asyncio.to_thread(
            _blocking_rerun,
            terminalization_schema,
            app,
            source,
            isolation_level=None,
            autocommit_option=True,
            close=False,
        )
        assert_refused(outcome, TransactionNotUsableReason.AUTOCOMMIT)
        assert await task_count(terminalization_schema) == 0

    async def test_autocommit_option_of_the_engine(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        outcome = await asyncio.to_thread(
            _blocking_rerun,
            terminalization_schema,
            app,
            source,
            isolation_level=AUTOCOMMIT,
            autocommit_option=False,
            close=False,
        )
        assert_refused(outcome, TransactionNotUsableReason.AUTOCOMMIT)
        assert await task_count(terminalization_schema) == 0


@pytest.mark.asyncio
class TestClosedConnection:
    async def test_async_closed_connection(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = async_engine_of(terminalization_schema, isolation_level=None)
        try:
            connection = await engine.connect()
            await connection.close()
            outcome = await app.rerun_task_in_async(
                    AppTransaction(connection, database=DATABASE), command(source), policy()
                )
        finally:
            await engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.NOT_CONNECTED)
        assert await task_count(terminalization_schema) == 0

    async def test_blocking_closed_connection(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        outcome = await asyncio.to_thread(
            _blocking_rerun,
            terminalization_schema,
            app,
            source,
            isolation_level=None,
            autocommit_option=False,
            close=True,
        )
        assert_refused(outcome, TransactionNotUsableReason.NOT_CONNECTED)
        assert await task_count(terminalization_schema) == 0
