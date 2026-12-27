"""`attempt.output.write` and `attempt.publish` on the test runtime: writes that run at once, and writes that the core
refuses as a defect of the body."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from typing import Never

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task, thread_task

WRITERS = 8
PARTS = tuple(f'part {number};'.encode() for number in range(WRITERS))
LAST = b'last'
CHUNK_BYTES_MAXIMUM = 65_536
NOT_DECLARED = perennial.PublishedValue('progress_not_declared', int)
NO_DEFECT = 'no defect'


@shared_task('progress_async_writers', retention=WEEK)
async def _async_writers(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    await asyncio.gather(*(attempt.output.write(part) for part in PARTS))
    await attempt.output.write(LAST)
    return perennial.Ok(value)


@thread_task('progress_thread_writers', retention=WEEK)
def _thread_writers(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    with ThreadPoolExecutor(max_workers=WRITERS) as pool:
        list(pool.map(attempt.output.write, PARTS))
    attempt.output.write(LAST)
    return perennial.Ok(value)


@shared_task('progress_async_chunk_size', retention=WEEK)
async def _async_chunk_size(attempt: perennial.AsyncAttempt, size: int) -> perennial.TaskResult[str]:
    try:
        await attempt.output.write(b'x' * size)
    except perennial.PerennialDefect as defect:  # kein-slop: ignore[no-swallowed-failure] -- the defect is the fact that the test reads
        return perennial.Ok(str(defect))
    return perennial.Ok(NO_DEFECT)


@thread_task('progress_thread_chunk_size', retention=WEEK)
def _thread_chunk_size(attempt: perennial.Attempt, size: int) -> perennial.TaskResult[str]:
    try:
        attempt.output.write(b'x' * size)
    except perennial.PerennialDefect as defect:  # kein-slop: ignore[no-swallowed-failure] -- the defect is the fact that the test reads
        return perennial.Ok(str(defect))
    return perennial.Ok(NO_DEFECT)


@shared_task('progress_async_not_declared', retention=WEEK)
async def _async_not_declared(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[str]:
    try:
        await attempt.publish(NOT_DECLARED, value)
    except perennial.PerennialDefect as defect:  # kein-slop: ignore[no-swallowed-failure] -- the defect is the fact that the test reads
        return perennial.Ok(str(defect))
    return perennial.Ok(NO_DEFECT)


@thread_task('progress_thread_not_declared', retention=WEEK)
def _thread_not_declared(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[str]:
    try:
        attempt.publish(NOT_DECLARED, value)
    except perennial.PerennialDefect as defect:  # kein-slop: ignore[no-swallowed-failure] -- the defect is the fact that the test reads
        return perennial.Ok(str(defect))
    return perennial.Ok(NO_DEFECT)


DEFINITIONS = perennial.Definitions(
    tasks=(
        _async_writers,
        _thread_writers,
        _async_chunk_size,
        _thread_chunk_size,
        _async_not_declared,
        _thread_not_declared,
    )
)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [_async_writers, _thread_writers], ids=['async', 'def'])
async def test_every_chunk_that_a_body_writes_at_once_from_several_places_is_read_back_and_the_later_chunk_comes_last(
    db_url: str, task: perennial.Task[int, int, Never]
) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        sent = await runtime.app.send(task, 7)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        read = await runtime.app.wait_output(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(read, perennial.OutputRead), read
    data = [chunk.data for chunk in read.chunks]
    assert sorted(data[:-1]) == sorted(PARTS) and data[-1] == LAST, data
    assert [chunk.number for chunk in read.chunks] == list(range(1, WRITERS + 2))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('size', [0, CHUNK_BYTES_MAXIMUM + 1], ids=['empty', 'one_byte_over_the_maximum'])
@pytest.mark.parametrize('task', [_async_chunk_size, _thread_chunk_size], ids=['async', 'def'])
async def test_an_output_chunk_of_a_size_outside_1_to_65536_bytes_is_a_defect_of_the_body(
    db_url: str, task: perennial.Task[int, str, Never], size: int
) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        sent = await runtime.app.send(task, size)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended, perennial.Completed), ended
    assert ended.value != NO_DEFECT and 'output.write' in ended.value, ended.value


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [_async_not_declared, _thread_not_declared], ids=['async', 'def'])
async def test_a_publish_of_a_value_that_the_task_does_not_declare_is_a_defect_of_the_body(
    db_url: str, task: perennial.Task[int, str, Never]
) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        sent = await runtime.app.send(task, 1)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended, perennial.Completed), ended
    assert ended.value != NO_DEFECT and 'PUBLISHED_VALUE_NOT_DECLARED' in ended.value, ended.value
