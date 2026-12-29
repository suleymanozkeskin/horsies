"""A cancel of a run cancels the statement of its running database step, on a shared and on an isolated child."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Never

import psycopg
import pytest

import perennial
from tests.e2e import stopped_database_step_app as program
from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker

_STOPPED_WITHIN = timedelta(seconds=15)
"""Far below the 50 seconds of the statement."""


async def _statements_that_run(connection: psycopg.AsyncConnection) -> int:
    answer = await connection.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'active' AND query = %s",
        (program.LONG_STATEMENT,),
    )
    row = await answer.fetchone()
    assert row is not None
    return int(row[0])


async def _until_the_statement_runs(connection: psycopg.AsyncConnection) -> None:
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        if await _statements_that_run(connection) == 1:
            return
        await asyncio.sleep(0.05)
    raise AssertionError('the statement of the database step did not start')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('flow', [program.on_a_shared_child, program.on_an_isolated_child], ids=['shared', 'isolated'])
async def test_a_cancel_of_a_run_stops_the_statement_of_its_database_step_and_rolls_its_writes_back(
    db_url: str, flow: perennial.DurableFunction[int, int, Never]
) -> None:
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
        await connection.execute('CREATE TABLE stopped_step_writes (number integer)')
        async with running_worker('tests.e2e.stopped_database_step_app:app', db_url):
            async with producer(program.DEFINITIONS, db_url) as app:
                await wait_for_live_worker(app)
                started = await app.start(flow, 1)
                assert isinstance(started, perennial.Started), started
                await _until_the_statement_runs(connection)
                applied = await app.cancel(
                    started.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='stop the step'
                )
                assert isinstance(applied, perennial.Applied), applied
                ended = await app.wait(started.run, max_wait=_STOPPED_WITHIN)
                still_runs = await _statements_that_run(connection)
        writes = await (await connection.execute('SELECT count(*) FROM stopped_step_writes')).fetchone()
    assert isinstance(ended, perennial.NotCompleted), ended
    assert isinstance(ended.reason, perennial.Cancelled), ended
    assert still_runs == 0
    assert writes == (0,)
