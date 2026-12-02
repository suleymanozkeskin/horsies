"""The installation id against a real server: ``Horsies.check_live`` reads
the id that the install wrote, a database with no horsies schema has no
installation table, ``reset_installation`` answers each outcome, and the
command ``horsies installation reset`` and ``horsies check --live`` run end to
end in a child process.

The blocking calls run off the event loop (``asyncio.to_thread``): on a loop
thread the live check refuses with ``CHECK_LIVE_ASYNC_CONTEXT``.
"""

from __future__ import annotations
from datetime import timedelta

import asyncio
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from horsies.core.app import Horsies, LiveCheckPassed
from horsies.core.installation import reset_installation
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies._core import (
    InstallationCurrentDiffers,
    InstallationRecorded,
    InstallationReset,
    NoInstallationTable,
)
from tests.integration.isolated_database import (
    MakeDatabase,
    make_database,
)
from tests.sqlalchemy_url import sqlalchemy_url
from tests.schema_install_support import app_on

__all__ = ['make_database']

pytestmark = [pytest.mark.integration]

CLI_TIMEOUT_SECONDS = 120
"""Bound on one CLI child process: app import, one connect, one statement."""

ANOTHER_ID = uuid.UUID('00000000-0000-4000-8000-000000000001')


def _app(url: str) -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(database_url=SecretStr(url)),
        )
    )


async def _installed(make_database: MakeDatabase) -> str:
    """A new database with the schema of this build; its URL."""
    url = await make_database()
    installing_app = app_on(PostgresConfig(database_url=SecretStr(url)))
    broker = installing_app.get_broker()
    try:
        installed = await installing_app.install_schema_async()
        assert installed.is_ok(), installed
    finally:
        await broker.close_async()
    return url


async def _stored_id(url: str) -> uuid.UUID:
    engine = create_async_engine(sqlalchemy_url(url))
    try:
        async with engine.connect() as connection:
            stored = (
                await connection.execute(
                    text('SELECT installation_id FROM horsies_installation')
                )
            ).scalar_one()
    finally:
        await engine.dispose()
    return uuid.UUID(str(stored))


@pytest.mark.asyncio(loop_scope='function')
async def test_the_live_check_reads_the_id_that_the_install_wrote(
    make_database: MakeDatabase,
) -> None:
    url = await _installed(make_database)
    stored = await _stored_id(url)

    outcome = await asyncio.to_thread(_app(url).check_live)

    match outcome:
        case LiveCheckPassed(installation=InstallationRecorded(installation_id=read)):
            assert read == stored
        case other:
            pytest.fail(f'expected a recorded installation, got {other!r}')


@pytest.mark.asyncio(loop_scope='function')
async def test_a_database_without_the_schema_has_no_installation_table(
    make_database: MakeDatabase,
) -> None:
    url = await make_database()

    outcome = await asyncio.to_thread(_app(url).check_live)

    match outcome:
        case LiveCheckPassed(installation=NoInstallationTable()):
            pass
        case other:
            pytest.fail(f'expected no installation table, got {other!r}')


@pytest.mark.asyncio(loop_scope='function')
async def test_a_reset_writes_a_new_id_once_and_refuses_another_id(
    make_database: MakeDatabase,
) -> None:
    url = await _installed(make_database)
    stored = await _stored_id(url)
    database = PostgresConfig(database_url=SecretStr(url))

    refused = await asyncio.to_thread(reset_installation, database, ANOTHER_ID)
    match refused:
        case InstallationCurrentDiffers(stored=answered):
            assert answered == stored
        case other:
            pytest.fail(f'expected CurrentDiffers, got {other!r}')
    assert await _stored_id(url) == stored

    reset = await asyncio.to_thread(reset_installation, database, stored)
    match reset:
        case InstallationReset(previous=previous, current=current):
            assert previous == stored
            assert current != stored
            assert await _stored_id(url) == current
        case other:
            pytest.fail(f'expected Reset, got {other!r}')

    repeat = await asyncio.to_thread(reset_installation, database, stored)
    assert isinstance(repeat, InstallationCurrentDiffers)
    assert repeat.stored == current


def _write_app_module(directory: Path, url: str) -> None:
    (directory / 'installation_app.py').write_text(
        'from horsies.core.app import Horsies\n'
        'from horsies.core.models.app import AppConfig\n'
        'from horsies.core.models.broker import PostgresConfig\n'
        'from datetime import timedelta\n'
        'from horsies.core.models.outage_tolerance import OutageTolerance\n'
        'app = Horsies(AppConfig(\n'
        '    database_outage_tolerance=OutageTolerance.none(),\n'
        '    idempotency_key_horizon=timedelta(days=1),\n'
        f'    database=PostgresConfig(database_url={url!r}),\n'
        '))\n'
    )


def _horsies(directory: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    """Run ``horsies <arguments>`` in a child process in ``directory``."""
    environment = {**os.environ, 'PYTHONPATH': str(directory)}
    return subprocess.run(
        [sys.executable, '-c', 'from horsies.core.cli import main; main()', *arguments],
        cwd=directory,
        env=environment,
        capture_output=True,
        text=True,
        timeout=CLI_TIMEOUT_SECONDS,
        check=False,
    )


@pytest.mark.asyncio(loop_scope='function')
async def test_the_commands_print_and_reset_the_id_end_to_end(
    make_database: MakeDatabase,
    tmp_path: Path,
) -> None:
    url = await _installed(make_database)
    stored = await _stored_id(url)
    _write_app_module(tmp_path, url)

    checked = await asyncio.to_thread(
        _horsies, tmp_path, 'check', 'installation_app:app', '--live'
    )
    assert checked.returncode == 0, checked.stderr
    assert f'\n  installation id: {stored}\n' in checked.stdout, checked.stdout

    refused = await asyncio.to_thread(
        _horsies,
        tmp_path,
        'installation',
        'reset',
        'installation_app:app',
        '--current',
        str(ANOTHER_ID),
    )
    assert refused.returncode == 1
    assert refused.stderr.strip() == (
        f'error: the database stores the installation id {stored}, not {ANOTHER_ID}; '
        'nothing was changed'
    )

    reset = await asyncio.to_thread(
        _horsies,
        tmp_path,
        'installation',
        'reset',
        'installation_app:app',
        '--current',
        str(stored),
    )
    assert reset.returncode == 0, reset.stderr
    current = await _stored_id(url)
    assert current != stored
    assert reset.stdout == (
        f'installation id reset: {stored} -> {current}\n'
        "  a process that read the installation id keeps it until a send in a caller's "
        'transaction finds the new id\n'
    )
