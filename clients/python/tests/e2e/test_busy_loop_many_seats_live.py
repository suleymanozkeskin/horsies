"""A shared async child may have up to 1,000 seats. The runs that the core starts while its event loop is busy each run their
body, and the time of all bodies together does not count as one block of the loop."""

from __future__ import annotations

import asyncio
import os
import pathlib
import signal
import time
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


def _written(marker: pathlib.Path) -> bool:
    return marker.exists() and marker.read_text(encoding='utf-8') != ''


async def _ends[In, Out](
    app: perennial.AsyncPerennial, runs: list[perennial.TaskRunRef[In, Out, Never]]
) -> Counter[str]:
    """How many of `runs` completed, and how many ended with each reason."""
    ends: Counter[str] = Counter()
    for start in range(0, len(runs), WAITS_AT_ONCE):
        some = runs[start : start + WAITS_AT_ONCE]
        for end in await asyncio.gather(
            *(app.wait(run, max_wait=timedelta(seconds=90)) for run in some)
        ):
            ends[
                f'{end.reason.code}: {end.reason.detail}'
                if isinstance(end, perennial.NotCompleted)
                else type(end).__name__
            ] += 1
    return ends


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_child_with_many_seats_runs_the_body_of_every_run_that_starts_while_its_loop_is_busy(
    db_url: str, tmp_path: pathlib.Path
) -> None:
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
        await until(
            lambda: _written(marker), seconds=30, what='the first body holds the loop'
        )
        runs: list[perennial.TaskRunRef[int, int, Never]] = []
        for start in range(0, apps.SEATS, BATCH):
            batch = await app.send_batch(
                apps.spin, [perennial.SendItem(start + index) for index in range(BATCH)]
            )
            assert isinstance(batch, perennial.BatchSent), batch
            runs.extend(answer.run for answer in batch.answers)
        ends = await _ends(app, runs)
        assert await app.wait(
            held, max_wait=timedelta(seconds=60)
        ) == perennial.Completed(None)
    assert ends == {'Completed': apps.SEATS}, ends


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_child_with_many_seats_keeps_its_runs_when_the_answers_of_their_calls_come_together(
    db_url: str,
) -> None:
    async with (
        running_worker('tests.e2e.busy_loop_apps:many_seats_app', db_url),
        producer(apps.DEFINITIONS, db_url) as app,
    ):
        await wait_for_live_worker(app)
        # The first send waits until the worker has opened the ranges of the day.
        _ = await app.wait(
            await sent(app, apps.spin, 0), max_wait=timedelta(seconds=30)
        )
        # Every body runs before this moment.
        moment = time.time() + 15
        runs: list[perennial.TaskRunRef[apps.CallAt, None, Never]] = []
        for start in range(0, apps.SEATS, BATCH):
            batch = await app.send_batch(
                apps.call_and_spin,
                [
                    perennial.SendItem(apps.CallAt(moment, holds=start + index == 0))
                    for index in range(BATCH)
                ],
            )
            assert isinstance(batch, perennial.BatchSent), batch
            runs.extend(answer.run for answer in batch.answers)
        ends = await _ends(app, runs)
    assert ends == {'Completed': apps.SEATS}, ends


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('holder', 'waiting'),
    [
        (apps.hold_the_loop, 5),
        # One run leaves threads of the child free, so its timer goes on. Many runs leave none.
        (apps.hold_the_interpreter, 1),
        (apps.hold_the_interpreter, 20),
    ],
    ids=['holds_the_loop', 'holds_the_interpreter', 'holds_the_interpreter_for_many'],
)
async def test_a_body_that_waits_for_a_busy_loop_does_not_time_out_before_it_begins(
    db_url: str,
    tmp_path: pathlib.Path,
    holder: perennial.Task[str, None, Never],
    waiting: int,
) -> None:
    async with (
        running_worker('tests.e2e.busy_loop_apps:many_seats_app', db_url),
        producer(apps.DEFINITIONS, db_url) as app,
    ):
        await wait_for_live_worker(app)
        marker = tmp_path / 'held'
        held = await sent(app, holder, str(marker))
        await until(
            lambda: _written(marker), seconds=30, what='the first body holds the loop'
        )
        # The loop is held for longer than the timeout and the cancel grace of these runs.
        runs = [await sent(app, apps.short, number) for number in range(waiting)]
        ends = [await app.wait(run, max_wait=timedelta(seconds=30)) for run in runs]
        attempts = [await app.attempts(run) for run in runs]
        _ = await app.wait(held, max_wait=timedelta(seconds=30))
    assert ends == [perennial.Completed(number) for number in range(waiting)], ends
    assert [
        len(found.value) if isinstance(found, perennial.Found) else found
        for found in attempts
    ] == [1] * waiting


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_frozen_child_with_a_body_that_waits_for_its_begin_is_killed_on_time(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with (
        running_worker('tests.e2e.busy_loop_apps:many_seats_app', db_url),
        producer(apps.DEFINITIONS, db_url) as app,
    ):
        await wait_for_live_worker(app)
        marker = tmp_path / 'held'
        held = await sent(app, apps.hold_the_loop, str(marker))
        await until(
            lambda: _written(marker), seconds=30, what='the first body holds the loop'
        )
        waits = await sent(app, apps.short, 1)
        # The timeout of the run was due, and the child said that its deadline moved.
        await asyncio.sleep(apps.SHORT_TIMEOUT.total_seconds() * 1.5)
        os.kill(int(marker.read_text(encoding='utf-8')), signal.SIGSTOP)
        frozen_at = time.monotonic()
        end = await app.wait(waits, max_wait=timedelta(seconds=60))
        found_after = time.monotonic() - frozen_at
        beside = await app.wait(held, max_wait=timedelta(seconds=30))
    assert isinstance(end, perennial.NotCompleted), end
    # The first check of the worker comes the timeout, the cancel grace and its margin after the last word.
    assert found_after < 20, f'the frozen child was found after {found_after:.1f} s'
    assert isinstance(beside, perennial.NotCompleted), beside


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_database_step_and_a_busy_body_beside_it_each_have_their_own_timeout(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with (
        running_worker('tests.e2e.busy_loop_apps:many_seats_app', db_url),
        producer(apps.DEFINITIONS, db_url) as app,
    ):
        await wait_for_live_worker(app)
        marker = tmp_path / 'step'
        ready = tmp_path / 'step.ready'
        busy = await sent(app, apps.busy_beside_a_step, str(marker))
        await until(ready.exists, seconds=30, what='the busy body runs')
        started = await app.start(apps.flow_beside_a_busy_body, str(marker))
        assert isinstance(started, perennial.Started), started
        flow_end = await app.wait(started.run, max_wait=timedelta(seconds=30))
        busy_end = await app.wait(busy, max_wait=timedelta(seconds=30))
    # The step completes, although its body began later than its timeout after the core handed it over.
    assert isinstance(flow_end, perennial.Completed), flow_end
    assert flow_end.value > apps.SHORT_TIMEOUT.total_seconds(), flow_end
    # The wait of the step gives no time to the busy body.
    assert isinstance(busy_end, perennial.NotCompleted), busy_end
    assert isinstance(busy_end.reason, perennial.BuiltInFailure), busy_end
    assert busy_end.reason.code is perennial.BuiltInCode.TASK_TIMEOUT, busy_end
