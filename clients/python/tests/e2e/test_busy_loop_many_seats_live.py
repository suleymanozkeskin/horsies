"""A shared async child may have up to 1,000 seats. The runs that the core starts while its event loop is busy each run their
body, and the time of all bodies together does not count as one block of the loop."""

from __future__ import annotations

import asyncio
import pathlib
from collections import Counter
from datetime import timedelta
from typing import Never

import pytest

import perennial
from tests.e2e import busy_loop_apps as apps
from tests.e2e.test_six_programs_live_worker import (
    producer,
    running_worker,
    wait_for_live_worker,
)
from tests.e2e.test_task_processes_live import sent, until

BATCH = 500
WAITS_AT_ONCE = 25


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_child_with_many_seats_runs_the_body_of_every_run_that_starts_while_its_loop_is_busy(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    ends: Counter[str] = Counter()
    async with (
        running_worker('tests.e2e.busy_loop_apps:many_seats_app', db_url),
        producer(apps.DEFINITIONS, db_url) as app,
    ):
        await wait_for_live_worker(app)
        # The first send waits until the worker has opened the ranges of the day.
        _ = await app.wait(
            await sent(app, apps.spin, 0), max_wait=timedelta(seconds=30)
        )
        marker = tmp_path / 'held'
        held = await sent(app, apps.hold_the_loop, str(marker))
        await until(marker.exists, seconds=30, what='the first body holds the loop')
        runs: list[perennial.TaskRunRef[int, int, Never]] = []
        for start in range(0, apps.SEATS, BATCH):
            batch = await app.send_batch(
                apps.spin, [perennial.SendItem(start + index) for index in range(BATCH)]
            )
            assert isinstance(batch, perennial.BatchSent), batch
            runs.extend(answer.run for answer in batch.answers)
        for start in range(0, len(runs), WAITS_AT_ONCE):
            some = runs[start : start + WAITS_AT_ONCE]
            for end in await asyncio.gather(
                *(app.wait(run, max_wait=timedelta(seconds=60)) for run in some)
            ):
                ends[
                    f'{end.reason.code}: {end.reason.detail}'
                    if isinstance(end, perennial.NotCompleted)
                    else type(end).__name__
                ] += 1
        assert await app.wait(
            held, max_wait=timedelta(seconds=60)
        ) == perennial.Completed(None)
    assert ends == {'Completed': apps.SEATS}, ends
