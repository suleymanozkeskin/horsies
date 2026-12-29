"""A send through `attempt.app` of an attempt that lost its claim writes nothing and answers `AttemptLostClaim`."""

from __future__ import annotations

import pathlib

import psycopg
import pytest

import perennial
from tests.e2e import late_call_app
from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import until

_RUNNING = 3
"""The stored state of an entry whose attempt runs."""


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_send_of_an_attempt_that_lost_its_claim_writes_nothing_and_answers_the_lost_claim(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with running_worker('tests.e2e.late_call_app:app', db_url):
        async with producer(late_call_app.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app)
            sent = await app.send(late_call_app.sender, late_call_app.Folder(str(tmp_path)))
            assert isinstance(sent, perennial.Sent), sent
            await until(lambda: (tmp_path / 'started').exists(), seconds=30, what='the body started')
            async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
                taken = await connection.execute(
                    'UPDATE perennial.perennial_attempt_queue'
                    " SET claim_generation = nextval('perennial.perennial_claim_generation') WHERE state = %s",
                    (_RUNNING,),
                )
                assert taken.rowcount == 1
                (tmp_path / 'send_now').touch()
                await until(lambda: (tmp_path / 'answered').exists(), seconds=30, what='the send answered')
                entries = await connection.execute('SELECT count(*) FROM perennial.perennial_attempt_queue')
                written = await entries.fetchone()
    assert (tmp_path / 'answered').read_text(encoding='utf-8') == 'ATTEMPT_LOST_CLAIM NEVER'
    assert written == (1,), 'only the entry of the sender itself'
