# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of a call of the client inside a worker child: the process of a task child is marked before its start
hook runs, and every call of the client there is refused as a defect, also a wait with a limit that is itself refused."""

from __future__ import annotations

import pathlib
from datetime import timedelta

import pytest

import perennial
from tests.e2e import pt_apps as apps
from tests.e2e.test_six_programs_live_worker import _running_worker, _wait_for_live_worker
from tests.flow_support import Num

_DEFECT_TEXT = 'the app was called inside a worker child process; a body uses its attempt or its context'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_call_of_the_client_in_the_start_hook_and_in_a_body_is_refused_as_a_defect_and_the_task_still_ends(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    calls_file = tmp_path / 'calls.log'
    producer = perennial.AsyncPerennial.create(apps.DEFINITIONS, database=perennial.Database(url=db_url))
    # guarantee: S17
    assert isinstance(producer, perennial.Ok), producer
    async with _running_worker(
        'tests.e2e.pt_apps:calling_app', db_url, extra_env={'PERENNIAL_CALLS_FILE': str(calls_file)}
    ):
        async with producer.value as app:
            await _wait_for_live_worker(app)
            sent = await app.send(apps.calls_the_client, Num(n=5))
            # guarantee: C23
            assert isinstance(sent, perennial.Sent), sent
            ended = await app.wait(sent.run, max_wait=timedelta(seconds=30))
    assert ended == perennial.Completed(5)
    lines = [line.split('|', 3) for line in calls_file.read_text().splitlines()]
    assert [(label, how, kind) for label, how, kind, _ in lines] == [
        ('hook_send', 'raised', 'PerennialDefect'),
        ('body_send', 'raised', 'PerennialDefect'),
        ('body_wait', 'raised', 'PerennialDefect'),
        ('body_wait_zero_limit', 'raised', 'PerennialDefect'),
    ]
    assert [text for *_, text in lines] == [
        f'SEND: {_DEFECT_TEXT}',
        f'SEND: {_DEFECT_TEXT}',
        f'WAIT: {_DEFECT_TEXT}',
        f'WAIT: {_DEFECT_TEXT}',
    ]
