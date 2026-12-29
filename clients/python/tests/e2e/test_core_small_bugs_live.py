# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live tests of small core bugs that a client user sees: the origin of a rerun chain on a live worker."""

from __future__ import annotations

import pathlib

import pytest

import perennial
from tests.e2e import integration_behaviour_apps as apps
from tests.e2e.test_cluster_live import _locator, _sent, _wait_for_workers
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker
from tests.e2e.test_task_processes_live import _end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_rerun_of_a_rerun_runs_on_a_live_worker_and_its_body_sees_the_rerun_it_reruns_as_its_origin(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'origins'
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            first = await _sent(app, apps.fail_reporting_origin, apps.Token(path=str(path), token='first', seconds=0))
            first_end = await _end(app, first)
            second = await app.rerun(first, reason='again')
            # guarantee: C22
            assert isinstance(second, perennial.Rerun), second
            second_end = await _end(app, second.run)
            third = await app.rerun(second.run, reason='and again')
            assert isinstance(third, perennial.Rerun), third
            third_end = await _end(app, third.run)
    for end in (first_end, second_end, third_end):
        assert isinstance(end, apps.Boom), end
    lines = path.read_text(encoding='utf-8').splitlines()
    assert len(lines) == 3, lines
    assert lines[0] == 'first:SentByCaller:SentByCaller:None', lines
    # A rerun starts a tree of its own, so it is the origin of the root run too.
    assert lines[1].startswith('first:RerunOf:RerunOf:') and str(first.id) in lines[1], lines
    assert lines[2].startswith('first:RerunOf:RerunOf:') and str(second.run.id) in lines[2], lines


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_run_sent_to_the_default_queue_is_stored_with_the_default_queue_priority_and_ends_on_a_live_worker(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    import psycopg

    path = tmp_path / 'priority'
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.fail_reporting_origin, apps.Token(path=str(path), token='p', seconds=0))
            await _end(app, run)
    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute(
            'SELECT priority FROM perennial.perennial_task_runs WHERE id = %s', (run.id._uuid,)
        )
        row = await cursor.fetchone()
    assert row is not None
    assert row[0] == perennial.Queue.DEFAULT._priority == 50
