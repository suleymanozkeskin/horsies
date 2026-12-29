"""Scenario OBS-02: the app database installation-id check refuses the Perennial database itself, and an unreachable app database does not refuse the boot."""

from __future__ import annotations

import urllib.parse
from datetime import datetime
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    WORKER_STOP_BOUND,
    WorkerProcess,
    exit_code_of_start,
    open_app,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs import app_database_identity as identity

LOCATOR: Final = 'tests.e2e.scenarios.programs.app_database_identity:app'
DEPLOYMENT_PROBLEM_EXIT_CODE: Final = 3
UNREACHABLE_URL: Final = 'postgresql://postgres:unused@127.0.0.1:1/perennial_identity_missing'


def _client_app(definitions: perennial.Definitions, url: str, app_db_url: str) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=url),
        app_databases=(identity.app_database(app_db_url),),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _poll_or_none(worker: WorkerProcess) -> bool | None:
    return True if worker.process.poll() is not None else None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_02_the_installation_id_check_refuses_the_perennial_database_as_an_app_database(
    scenario: Scenario,
) -> None:
    prog = identity.program()
    url = scenario.url
    unreachable = scenario.workers.start(
        LOCATOR, name='unreachable', env={identity.APP_DATABASE_URL_VARIABLE: UNREACHABLE_URL}
    )
    async with open_app(prog.definitions, url) as client:
        await live_worker_id(client, unreachable.pid)
        sent = await when_range_open(lambda: client.send(prog.ping, identity.IdIn(label='unreachable')))
        # guarantee: O03p
        assert isinstance(sent, perennial.Sent), sent
        end = await wait_for_end(client, sent.run, bound=STEP_BOUND)
        # guarantee: O03p
        assert end == perennial.Completed(identity.IdOut(label='unreachable')), end

    app = _client_app(prog.definitions, url, url)
    async with app:
        installed = await app.ops.install_outbox(identity.APP_DATABASE_NAME)
        # guarantee: O03p
        assert isinstance(installed, perennial.OutboxNotInstalled), installed
        # guarantee: O03p
        assert isinstance(installed.reason, perennial.DeployError) and installed.reason.code is perennial.DeployCode.APP_DATABASE_IS_ENGINE_DATABASE, installed

        checked = await app.ops.check_live()
        assert isinstance(checked, perennial.LiveCheckReport), checked
        same_problems = [
            problem for problem in (*checked.problems, *checked.findings)
            if problem.code is perennial.CheckProblemCode.APP_DATABASE_IS_ENGINE_DATABASE
        ]
        # guarantee: O03p
        assert len(same_problems) == 1 and same_problems[0].subject.text == identity.APP_DATABASE_NAME, checked

    same_worker = scenario.workers.start(LOCATOR, name='same', env={identity.APP_DATABASE_URL_VARIABLE: url})
    await wait_until(
        lambda: _poll_or_none(same_worker), bound=WORKER_STOP_BOUND, what='the worker with the Perennial database as its app database to refuse'
    )
    exit_code = same_worker.process.poll()
    # guarantee: O03p
    assert exit_code == DEPLOYMENT_PROBLEM_EXIT_CODE, (exit_code, same_worker.log_tail())
    lines = same_worker.log_tail().splitlines()
    # guarantee: O03p
    assert any(line.startswith('worker refused (APP_DATABASE_IS_ENGINE_DATABASE)') for line in lines), lines
    assert same_worker.leaked_children() == [], f'same left child processes: {same_worker.leaked_children()}'

    exit_code = unreachable.terminate()
    assert exit_code == 0, (exit_code, unreachable.log_tail())
    assert unreachable.leaked_children() == [], f'unreachable left child processes: {unreachable.leaked_children()}'


OTHER_LOOPBACK_NAME: Final = {'127.0.0.1': 'localhost', 'localhost': '127.0.0.1'}
"""The two names of the host of the scenario server, which listens on the loopback address."""


def _url_by_another_host_name(url: str) -> str:
    """The URL of the same database with the other name of the host: a comparison of the two URLs, as text or by host,
    port and database name, finds two databases."""
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname
    assert host in OTHER_LOOPBACK_NAME, f'the scenario server is not on the loopback address: {host}'
    user, at, address = parts.netloc.rpartition('@')
    other = address.replace(host, OTHER_LOOPBACK_NAME[host], 1)
    return urllib.parse.urlunsplit(parts._replace(netloc=f'{user}{at}{other}'))


def _database_behind(url: str) -> tuple[datetime, int]:
    """What the database behind `url` is for the server: the start of the server process and the id of the database."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT pg_postmaster_start_time(), oid::bigint FROM pg_database WHERE datname = current_database()'
        ).fetchone()
    assert row is not None
    return row[0], int(row[1])


def _has_outbox_table(url: str) -> bool:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute("SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL").fetchone()
    assert row is not None
    return bool(row[0])


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_02_the_perennial_database_under_another_url_is_refused_as_an_app_database(scenario: Scenario) -> None:
    """The app database URL differs from the Perennial URL in its text and reaches the same database. The two databases
    are compared by the installation ids that they hold, so the install of the outbox, the live check and the start of
    a worker refuse it, and no outbox is written into the Perennial database."""
    prog = identity.program()
    url = scenario.url
    other_url = _url_by_another_host_name(url)
    assert urllib.parse.urlsplit(other_url).hostname != urllib.parse.urlsplit(url).hostname, other_url
    assert _database_behind(other_url) == _database_behind(url)

    # A worker installs the Perennial schema, with the installation id of the database.
    setup = scenario.workers.start(LOCATOR, name='setup', env={identity.APP_DATABASE_URL_VARIABLE: UNREACHABLE_URL})
    async with _client_app(prog.definitions, url, other_url) as app:
        await live_worker_id(app, setup.pid)
        setup.terminate()
        installed = await app.ops.install_outbox(identity.APP_DATABASE_NAME)
        # guarantee: O03p
        assert (
            isinstance(installed, perennial.OutboxNotInstalled) and isinstance(installed.reason, perennial.DeployError)
            and installed.reason.code is perennial.DeployCode.APP_DATABASE_IS_ENGINE_DATABASE
        ), f'install_outbox on the Perennial database under {other_url}: {installed}'
        assert not _has_outbox_table(url)

        checked = await app.ops.check_live()
        assert isinstance(checked, perennial.LiveCheckReport), checked
        same = [p.subject.text for p in (*checked.problems, *checked.findings) if p.code is perennial.CheckProblemCode.APP_DATABASE_IS_ENGINE_DATABASE]
        # guarantee: O03p
        assert same == [identity.APP_DATABASE_NAME], f'check_live with the Perennial database under {other_url}: {checked}'

        worker = scenario.workers.start(LOCATOR, name='other-url', env={identity.APP_DATABASE_URL_VARIABLE: other_url})
        started = await exit_code_of_start(worker)
        # guarantee: O03p
        assert started == DEPLOYMENT_PROBLEM_EXIT_CODE, (
            f'a worker with the Perennial database under {other_url}: {started}; {worker.log_tail()}'
        )
        lines = worker.log_tail().splitlines()
        # guarantee: O03p
        assert any(line.startswith('worker refused (APP_DATABASE_IS_ENGINE_DATABASE)') for line in lines), lines
        assert worker.leaked_children() == []
