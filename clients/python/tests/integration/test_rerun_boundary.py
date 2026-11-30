"""The caller's connection of ``rerun_task_in`` and ``rerun_task_in_async``.

The rerun commits or rolls back with the caller's own writes only on a
connection with an open transaction. A connection with no open transaction,
and a connection in ``AUTOCOMMIT`` mode (each statement commits at once),
break that, so the rerun runs nothing on them and writes nothing.

Each shape runs through the blocking and the async call of the app.
"""

from __future__ import annotations

from typing import Final

import pytest
import pytest_asyncio
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from horsies.core.app import Horsies
from horsies.core.history.rerun.operations import (
    TransactionNotUsableReason,
    RerunOutcome,
    TransactionNotUsable,
)

from tests.integration.task_history_harness import (
    HistorySchema,
    prepare_move_storage,
    terminalization_schema_fixture,
)
from tests.integration.test_rerun_trace_carrier import app_with, command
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


def assert_refused(outcome: RerunOutcome, reason: TransactionNotUsableReason) -> None:
    assert isinstance(outcome, TransactionNotUsable), outcome
    assert outcome.reason is reason
    assert outcome.subject
    assert outcome.cause


@pytest.fixture()
def app() -> Horsies:
    return app_with(NoTracing())


@pytest.mark.asyncio
class TestAsyncRerunBoundary:
    async def test_no_open_transaction(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = async_engine_of(terminalization_schema, isolation_level=None)
        try:
            async with engine.connect() as connection:
                outcome = await app.rerun_task_in_async(connection, command(source), policy())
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
                outcome = await app.rerun_task_in_async(connection, command(source), policy())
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
                outcome = await app.rerun_task_in_async(connection, command(source), policy())
        finally:
            await engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.AUTOCOMMIT)
        assert await task_count(terminalization_schema) == 0


@pytest.mark.asyncio
class TestBlockingRerunBoundary:
    async def test_no_open_transaction(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = blocking_engine_of(terminalization_schema, isolation_level=None)
        try:
            with engine.connect() as connection:
                outcome = app.rerun_task_in(connection, command(source), policy())
                connection.rollback()
        finally:
            engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.NO_OPEN_TRANSACTION)
        assert await task_count(terminalization_schema) == 0

    async def test_autocommit_option_of_the_connection(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = blocking_engine_of(terminalization_schema, isolation_level=None)
        try:
            with engine.connect().execution_options(isolation_level=AUTOCOMMIT) as connection:
                outcome = app.rerun_task_in(connection, command(source), policy())
        finally:
            engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.AUTOCOMMIT)
        assert await task_count(terminalization_schema) == 0

    async def test_autocommit_option_of_the_engine(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = blocking_engine_of(terminalization_schema, isolation_level=AUTOCOMMIT)
        try:
            with engine.connect() as connection:
                outcome = app.rerun_task_in(connection, command(source), policy())
        finally:
            engine.dispose()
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
            outcome = await app.rerun_task_in_async(connection, command(source), policy())
        finally:
            await engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.NOT_CONNECTED)
        assert await task_count(terminalization_schema) == 0

    async def test_blocking_closed_connection(
        self, terminalization_schema: HistorySchema, source: str, app: Horsies
    ) -> None:
        engine = blocking_engine_of(terminalization_schema, isolation_level=None)
        try:
            connection = engine.connect()
            connection.close()
            outcome = app.rerun_task_in(connection, command(source), policy())
        finally:
            engine.dispose()
        assert_refused(outcome, TransactionNotUsableReason.NOT_CONNECTED)
        assert await task_count(terminalization_schema) == 0
