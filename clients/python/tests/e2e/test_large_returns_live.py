# pyright: reportPrivateUsage=false
"""A body returned, and its value takes long to encode: the run keeps its end, and the runs beside it go on.

The work after a return belongs to Perennial. It must not count as a blocked loop, and no bound of the body may end the run."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Never

import pytest

import perennial

import perennial.sets
from tests.e2e import large_return_programs as programs
from tests.e2e.large_return_programs import RETURNS_AT_ONCE, ROWS_OF_EACH, ROWS_PAST_EVERY_BOUND, ROWS_PAST_THE_BLOCK_LIMIT, Rows
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker, _send_ready, _wait_for_live_worker

APP = 'tests.e2e.large_return_programs:app'
WAIT = timedelta(seconds=90)
SMALL_LABEL = 1
LABEL_PAST_THE_LIMIT = 4_096
"""Bytes. The rows of `ROWS_PAST_THE_BLOCK_LIMIT` then hold 32 MiB, above the default limit of a stored value (8 MiB)."""


async def _sent[In, T, E](app: perennial.AsyncPerennial, task: perennial.Task[In, T, E], value: In) -> perennial.TaskRunRef[In, T, E]:
    sent = await _send_ready(app, task, value)
    assert isinstance(sent, perennial.Sent), sent
    return sent.run


async def _until_it_runs(app: perennial.AsyncPerennial, run: perennial.TaskRunRef[None, int, Never]) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        found = await app.state(run)
        if isinstance(found, perennial.Found):
            state = found.value.state
            if isinstance(state, perennial.TaskRunOpen) and state.code is perennial.TaskRunStateCode.RUNNING:
                return
        await asyncio.sleep(0.05)
    raise AssertionError('the small task did not start within 30 s')


async def _attempts_of(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> int:
    found = await app.attempts(run)
    assert isinstance(found, perennial.Found), found
    return len(found.value)


async def _end_beside_the_small_task(db_url: str, label_bytes: int) -> perennial.sets.TaskWaitOutcome[list[programs.SlowRow], Never]:
    """The end of a run whose value takes long to encode. The small task in the same child process completes in its first
    attempt, and the large run has one attempt too."""
    async with _running_worker(APP, db_url):
        async with _producer(programs.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            small = await _sent(app, programs.neighbour, None)
            await _until_it_runs(app, small)
            large = await _sent(app, programs.shared_rows, Rows(ROWS_PAST_THE_BLOCK_LIMIT, label_bytes))
            large_end, small_end = await asyncio.gather(app.wait(large, max_wait=WAIT), app.wait(small, max_wait=WAIT))
            large_attempts = await _attempts_of(app, large)
    assert small_end == perennial.Completed(1), f'the small task: {small_end}'
    assert large_attempts == 1
    return large_end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_return_that_takes_long_to_encode_completes_and_so_does_the_small_task_beside_it(db_url: str) -> None:
    end = await _end_beside_the_small_task(db_url, SMALL_LABEL)
    assert isinstance(end, perennial.Completed), str(end)[:400]
    assert len(end.value) == ROWS_PAST_THE_BLOCK_LIMIT


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_return_above_the_value_limit_ends_result_too_large_and_the_small_task_beside_it_completes(db_url: str) -> None:
    end = await _end_beside_the_small_task(db_url, LABEL_PAST_THE_LIMIT)
    assert isinstance(end, perennial.NotCompleted), str(end)[:400]
    assert end.reason.code is perennial.BuiltInCode.RESULT_TOO_LARGE, end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_each_of_the_runs_that_return_at_once_in_one_shared_child_completes(db_url: str) -> None:
    async with _running_worker(APP, db_url):
        async with _producer(programs.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            rows = Rows(ROWS_OF_EACH, SMALL_LABEL)
            runs = await asyncio.gather(*(_sent(app, programs.many_rows, rows) for _ in range(RETURNS_AT_ONCE)))
            ends = await asyncio.gather(*(app.wait(run, max_wait=WAIT) for run in runs))
            attempts = [await _attempts_of(app, run) for run in runs]
    assert [str(end)[:200] for end in ends if not isinstance(end, perennial.Completed)] == []
    assert attempts == [1] * RETURNS_AT_ONCE


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [programs.isolated_rows, programs.thread_rows], ids=['isolated', 'shared_thread'])
async def test_a_return_before_the_timeout_completes_when_its_encode_passes_every_bound_of_the_body(
    db_url: str, task: perennial.Task[Rows, list[programs.SlowRow], Never]
) -> None:
    async with _running_worker(APP, db_url):
        async with _producer(programs.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, task, Rows(ROWS_PAST_EVERY_BOUND, SMALL_LABEL))
            end = await app.wait(run, max_wait=WAIT)
            attempts = await _attempts_of(app, run)
    assert isinstance(end, perennial.Completed), str(end)[:400]
    assert len(end.value) == ROWS_PAST_EVERY_BOUND
    assert attempts == 1
