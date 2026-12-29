"""`await app.serve()` that is cancelled ends after its worker ended. The end of the worker is a future that each test sets,
so no worker and no database is needed."""

from __future__ import annotations

import asyncio

import pytest

from perennial.core.worker.serve_end import end_of_the_worker


class _Stop:
    def __init__(self) -> None:
        self.count = 0

    def trigger(self) -> None:
        self.count += 1


async def _turns() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def _waits(ended: asyncio.Future[str], stop: _Stop) -> asyncio.Task[str]:
    return asyncio.create_task(end_of_the_worker(ended, stop))


@pytest.mark.asyncio
async def test_a_worker_that_ends_gives_its_answer() -> None:
    ended, stop = asyncio.get_running_loop().create_future(), _Stop()
    serve = _waits(ended, stop)
    await _turns()
    ended.set_result('stopped')
    assert (await serve, stop.count) == ('stopped', 0)


@pytest.mark.asyncio
async def test_an_exception_of_the_worker_is_raised() -> None:
    ended, stop = asyncio.get_running_loop().create_future(), _Stop()
    serve = _waits(ended, stop)
    await _turns()
    ended.set_exception(RuntimeError('the service loop ended'))
    with pytest.raises(RuntimeError, match='the service loop ended'):
        await serve


@pytest.mark.asyncio
async def test_a_cancel_asks_for_the_stop_and_is_raised_after_the_worker_ended() -> None:
    ended, stop = asyncio.get_running_loop().create_future(), _Stop()
    serve = _waits(ended, stop)
    await _turns()
    serve.cancel()
    await _turns()
    assert (serve.done(), stop.count) == (False, 1)
    # A second cancel does not cut the drain.
    serve.cancel()
    await _turns()
    assert not serve.done()
    ended.set_result('stopped')
    with pytest.raises(asyncio.CancelledError):
        await serve
    assert serve.cancelled()


@pytest.mark.asyncio
async def test_the_cancel_has_the_exception_of_the_worker_as_its_cause() -> None:
    ended, stop = asyncio.get_running_loop().create_future(), _Stop()
    serve = _waits(ended, stop)
    await _turns()
    serve.cancel()
    await _turns()
    broken = RuntimeError('the drain broke')
    ended.set_exception(broken)
    with pytest.raises(asyncio.CancelledError) as raised:
        await serve
    assert raised.value.__cause__ is broken


@pytest.mark.asyncio
async def test_a_timeout_around_the_serve_ends_after_the_worker_ended() -> None:
    ended, stop = asyncio.get_running_loop().create_future(), _Stop()

    async def serve_within_a_moment() -> str:
        async with asyncio.timeout(0.01):
            return await end_of_the_worker(ended, stop)

    serve = asyncio.create_task(serve_within_a_moment())
    await asyncio.sleep(0.05)
    assert (serve.done(), stop.count) == (False, 1)
    ended.set_result('stopped')
    with pytest.raises(TimeoutError):
        await serve
