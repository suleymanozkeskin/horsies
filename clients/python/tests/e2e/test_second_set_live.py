# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of the second set: a worker behind a transaction pooler, and a worker whose database does not
answer at start.

The pooler test needs a PgBouncer in transaction mode in front of the test server. It reads the url of that pooler
from `HORSIES_TEST_DATABASE_URL_TRANSACTION` (any database name of the server is reachable through it) and is skipped
when that variable is not set.
"""

from __future__ import annotations

import asyncio
import os
import pathlib
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
from datetime import timedelta
from typing import IO

import psycopg
import pytest

import horsies
from tests.e2e import second_set_apps as apps
from tests.e2e.test_six_programs_live_worker import (
    _running_worker,
    _start_ready,
    _wait_for_live_worker,
)
from tests.flow_support import Num
from tests import environment

_PY_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_APP = 'tests.e2e.second_set_apps:second_set_worker_app'
_POOLER_VARIABLE = 'HORSIES_TEST_DATABASE_URL_TRANSACTION'


def _pooler_url_for(pooler_url: str, database_url: str) -> str:
    """The url of the pooler with the database name of `database_url`."""
    database = urllib.parse.urlparse(database_url).path
    return urllib.parse.urlunparse(urllib.parse.urlparse(pooler_url)._replace(path=database))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_behind_a_transaction_pooler_with_a_direct_session_url_runs_a_task_and_a_graph_to_their_results(
    db_url: str,
) -> None:
    pooler_url = environment.optional_variable(_POOLER_VARIABLE)
    if not pooler_url:
        pytest.skip(f'{_POOLER_VARIABLE} is not set')
    through_pooler = _pooler_url_for(pooler_url, db_url)
    producer = horsies.AsyncHorsies.create(
        apps.DEFINITIONS, database=horsies.Database(url=through_pooler, pooler_session_url=db_url)
    )
    # guarantee: O20p
    assert isinstance(producer, horsies.Ok), producer
    async with _running_worker(_APP, through_pooler, extra_env={'DATABASE_URL_SESSION': db_url}):
        async with producer.value as app:
            await _wait_for_live_worker(app)
            sent = await app.send(apps.double_task, Num(n=21))
            started = await _start_ready(app, apps.double_graph, Num(n=21))
            assert isinstance(sent, horsies.Sent), sent
            assert isinstance(started, horsies.Started), started
            task_end = await app.wait(sent.run, max_wait=timedelta(seconds=30))
            graph_end = await app.wait(started.run, max_wait=timedelta(seconds=30))
    assert task_end == horsies.Completed(42)
    assert graph_end == horsies.Completed(42)

# Waits of the test for a state of a worker process: the worker start-up and the drain of its stop. A worker under a loaded machine
# is slow, so the waits end at the state and not at the clock; these are only the longest the test waits.
_WORKER_STATE_WAIT_SECONDS = 120
_WORKER_EXIT_WAIT_SECONDS = 60


def _run_worker_command(database_url: str, *, timeout_seconds: int) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env['DATABASE_URL'] = database_url
    env['HORSIES_APP_LOCATOR'] = _APP
    env['PYTHONPATH'] = _PY_ROOT
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    return subprocess.run(
        [sys.executable, '-m', 'horsies.core.cli', 'worker', _APP],
        cwd=_PY_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout_seconds,
        check=False,
    )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_that_the_database_refuses_at_start_exits_with_an_error_that_names_the_family_of_the_database(
    db_url: str,
) -> None:
    async with _running_worker(_APP, db_url):
        producer = horsies.AsyncHorsies.create(apps.DEFINITIONS, database=horsies.Database(url=db_url))
        assert isinstance(producer, horsies.Ok), producer
        async with producer.value as app:
            await _wait_for_live_worker(app)
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        await conn.execute("UPDATE horsies.horsies_client_family SET family = 'RUST'")
    result = _run_worker_command(db_url, timeout_seconds=60)
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert 'DATABASE_OF_OTHER_CLIENT_FAMILY' in output or ('RUST' in output and 'PYTHON' in output), output


@pytest.mark.e2e
def test_a_worker_whose_database_does_not_answer_keeps_running_logs_that_it_tries_again_and_stops_at_sigterm() -> None:
    env = dict(os.environ)
    env['DATABASE_URL'] = 'postgresql://postgres@127.0.0.1:1/horsies_closed?connect_timeout=1'
    env['HORSIES_APP_LOCATOR'] = _APP
    env['PYTHONPATH'] = _PY_ROOT
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    process = subprocess.Popen(
        [sys.executable, '-m', 'horsies.core.cli', 'worker', _APP],
        cwd=_PY_ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    lines: list[str] = []

    def _collect(stream: IO[str]) -> None:
        for line in stream:
            lines.append(line)

    assert process.stdout is not None and process.stderr is not None
    readers = [threading.Thread(target=_collect, args=(stream,), daemon=True) for stream in (process.stdout, process.stderr)]
    for reader in readers:
        reader.start()
    retry_logged = False
    still_running = False
    returncode: int | None = None
    try:
        # wait for the state that the test needs: the worker has logged that it tries again
        deadline = time.monotonic() + _WORKER_STATE_WAIT_SECONDS
        while time.monotonic() < deadline and process.poll() is None:
            if any('tries again' in line for line in lines):
                retry_logged = True
                break
            time.sleep(0.1)
        still_running = process.poll() is None
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
        try:
            returncode = process.wait(timeout=_WORKER_EXIT_WAIT_SECONDS)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
        for reader in readers:
            reader.join(timeout=10)
    out = ''.join(lines)
    err = ''
    assert retry_logged, (out, err)
    assert returncode == 0, ('the worker did not exit with code 0 after SIGTERM', returncode, out)
    assert still_running, (out, err)
    assert 'Connection refused' in out + err or 'could not' in out + err, (out, err)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_notice_handlers_each_get_every_event_in_order_off_the_main_thread_and_a_handler_that_raises_stops_neither_its_neighbours_nor_the_task(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    first_file = tmp_path / 'first.log'
    last_file = tmp_path / 'last.log'
    extra_env = {'HORSIES_NOTICE_FIRST_FILE': str(first_file), 'HORSIES_NOTICE_LAST_FILE': str(last_file)}
    producer = horsies.AsyncHorsies.create(apps.DEFINITIONS, database=horsies.Database(url=db_url))
    assert isinstance(producer, horsies.Ok), producer
    async with _running_worker('tests.e2e.second_set_apps:second_set_notice_app', db_url, extra_env=extra_env):
        async with producer.value as app:
            await _wait_for_live_worker(app)
            sent = await app.send(apps.double_task, Num(n=4))
            assert isinstance(sent, horsies.Sent), sent
            end = await app.wait(sent.run, max_wait=timedelta(seconds=30))
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and not (first_file.exists() and last_file.exists()):
                await asyncio.sleep(0.2)
            await asyncio.sleep(1.0)
    assert end == horsies.Completed(8)
    first_lines = [line.split('|') for line in first_file.read_text().splitlines()]
    last_lines = last_file.read_text().splitlines()
    assert first_lines, 'the first handler got no event'
    assert [line[0] for line in first_lines] == last_lines, 'both handlers get every event in the same order'
    assert all(line[2] == 'False' and line[1] != 'MainThread' for line in first_lines), first_lines
