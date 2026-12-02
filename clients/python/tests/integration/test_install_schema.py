"""The schema install of the app (``Horsies.install_schema_async`` and
``Horsies.install_schema``): one test per answer.

Each test builds its own empty database (``isolated_test_database``). A
test that needs an installed database installs it through the call first.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Final, LiteralString

import psycopg
import pytest
import pytest_asyncio
from pydantic import SecretStr

from horsies import (
    DatabaseReleaseLineNewer,
    DatabaseReleaseLineNotYetAdvanced,
    DatabaseReleaseLineSuperseded,
    SchemaInstalled,
    SchemaInstallNotRun,
)
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.schema_mode import SchemaMode
from horsies.core.types.result import Err, Ok
from horsies.core.utils.url import to_psycopg_url
from tests.baseline_sql import migration_versions
from tests.integration.conftest import DB_URL
from tests.integration.isolated_database import isolated_test_database
from tests.release_line import RELEASE_LINE

pytestmark = [pytest.mark.integration]

Connection = psycopg.AsyncConnection[tuple[object, ...]]

_STORED_LINE_SQL: Final[LiteralString] = (
    'SELECT state, settled_line FROM horsies_release_line'
)
_HORSIES_OBJECTS_SQL: Final[LiteralString] = """
    SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema() AND c.relname LIKE 'horsies%%'
"""
_TRANSITION_LOCK_WAIT_SQL: Final[LiteralString] = "SET LOCAL lock_timeout = '10s'"
"""The lock wait of the start of an advance in a test: no other session holds
the line here, and a longer wait fails the test."""


@pytest_asyncio.fixture
async def database_url() -> AsyncGenerator[str]:
    """A fresh, empty database."""
    async with isolated_test_database(DB_URL) as url:
        yield url


def _app_on(url: str, schema_mode: SchemaMode) -> Horsies:
    """A new app on the database of ``url`` in ``schema_mode``. No I/O."""
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(database_url=SecretStr(url)),
        ),
        schema_mode=schema_mode,
    )


async def _install_once(url: str, schema_mode: SchemaMode) -> object:
    """The answer of ``install_schema_async`` of a new app on ``url``; the
    app's broker is closed after it."""
    app = _app_on(url, schema_mode)
    try:
        return await app.install_schema_async()
    finally:
        _ = await app.get_broker().close_async()


async def _connect(url: str) -> Connection:
    return await psycopg.AsyncConnection.connect(to_psycopg_url(url), autocommit=True)


async def _fetch_one(url: str, query: LiteralString) -> tuple[object, ...]:
    connection = await _connect(url)
    try:
        cursor = await connection.execute(query)
        row = await cursor.fetchone()
        assert row is not None
        return row
    finally:
        await connection.close()


async def _settle_at(url: str, line: int) -> None:
    """Settle the stored release line of ``url`` at ``line``."""
    connection = await _connect(url)
    try:
        _ = await connection.execute(
            'UPDATE horsies_release_line SET settled_line = %(line)s', {'line': line},
        )
    finally:
        await connection.close()


async def _begin_advance_past_this_build(url: str) -> int:
    """Move the database of ``url`` from this build's line to the next one
    through ``MIGRATING``: the request, then the start of the advance
    migrations. Returns the next line."""
    next_line = RELEASE_LINE + 1
    connection = await _connect(url)
    try:
        cursor = await connection.execute(
            "SELECT outcome FROM horsies_request_line_advance(%(own)s, %(to)s, 'install test')",
            {'own': RELEASE_LINE, 'to': next_line},
        )
        assert await cursor.fetchone() == ('REQUESTED',)
        async with connection.transaction():
            _ = await connection.execute(_TRANSITION_LOCK_WAIT_SQL)
            began = await connection.execute(
                'SELECT horsies_begin_line_migration(%(to)s)', {'to': next_line},
            )
            assert await began.fetchone() == ('MIGRATING',)
    finally:
        await connection.close()
    return next_line


@pytest.mark.asyncio(loop_scope='function')
async def test_an_install_on_an_empty_database_is_installed_at_the_build_line(
    database_url: str,
) -> None:
    """The first call installs the chain and settles this build's release
    line; a second call on the same app, through the sync form, runs nothing
    and answers the same."""
    app = _app_on(database_url, SchemaMode.MIGRATE_AND_VALIDATE)
    try:
        first = await app.install_schema_async()
        second = await asyncio.to_thread(app.install_schema)
    finally:
        _ = await app.get_broker().close_async()

    installed = Ok(SchemaInstalled(version=max(migration_versions())))
    assert first == installed
    assert second == installed
    assert await _fetch_one(database_url, _STORED_LINE_SQL) == ('SETTLED', RELEASE_LINE)


@pytest.mark.asyncio(loop_scope='function')
@pytest.mark.parametrize(
    'schema_mode', [SchemaMode.OBSERVE_ONLY, SchemaMode.ASSUME_INITIALIZED],
)
async def test_an_observing_install_on_an_installed_database_is_not_run(
    database_url: str, schema_mode: SchemaMode,
) -> None:
    installed = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)
    assert isinstance(installed, Ok), installed

    assert await _install_once(database_url, schema_mode) == Ok(SchemaInstallNotRun())


@pytest.mark.asyncio(loop_scope='function')
async def test_an_observing_install_on_an_empty_database_is_not_yet_advanced(
    database_url: str,
) -> None:
    """A mode that does not install runs no schema statement: the release
    line read finds no schema, and the database stays empty."""
    answered = await _install_once(database_url, SchemaMode.OBSERVE_ONLY)

    match answered:
        case Err(DatabaseReleaseLineNotYetAdvanced(stored=stored, own_line=own_line) as refused):
            assert stored == 'no horsies schema'
            assert own_line == RELEASE_LINE
            assert refused.retryable is True
        case other:
            pytest.fail(f'expected RELEASE_LINE_NOT_YET_ADVANCED, got {other!r}')
    assert await _fetch_one(database_url, _HORSIES_OBJECTS_SQL) == (0,)


@pytest.mark.asyncio(loop_scope='function')
async def test_an_install_on_an_older_line_is_not_yet_advanced(database_url: str) -> None:
    installed = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)
    assert isinstance(installed, Ok), installed
    await _settle_at(database_url, RELEASE_LINE - 1)

    answered = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)

    match answered:
        case Err(DatabaseReleaseLineNotYetAdvanced(own_line=own_line) as refused):
            assert own_line == RELEASE_LINE
            assert refused.retryable is True
        case other:
            pytest.fail(f'expected RELEASE_LINE_NOT_YET_ADVANCED, got {other!r}')


@pytest.mark.asyncio(loop_scope='function')
async def test_an_install_on_a_newer_line_is_newer(database_url: str) -> None:
    installed = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)
    assert isinstance(installed, Ok), installed
    await _settle_at(database_url, RELEASE_LINE + 1)

    answered = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)

    match answered:
        case Err(DatabaseReleaseLineNewer(own_line=own_line) as refused):
            assert own_line == RELEASE_LINE
            assert refused.retryable is False
        case other:
            pytest.fail(f'expected RELEASE_LINE_NEWER, got {other!r}')
    assert await _fetch_one(database_url, _STORED_LINE_SQL) == ('SETTLED', RELEASE_LINE + 1)


@pytest.mark.asyncio(loop_scope='function')
async def test_an_install_during_an_advance_away_from_the_build_line_is_superseded(
    database_url: str,
) -> None:
    installed = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)
    assert isinstance(installed, Ok), installed
    next_line = await _begin_advance_past_this_build(database_url)

    answered = await _install_once(database_url, SchemaMode.MIGRATE_AND_VALIDATE)

    match answered:
        case Err(DatabaseReleaseLineSuperseded(own_line=own_line, to_line=to_line) as refused):
            assert (own_line, to_line) == (RELEASE_LINE, next_line)
            assert refused.retryable is False
        case other:
            pytest.fail(f'expected RELEASE_LINE_SUPERSEDED, got {other!r}')
