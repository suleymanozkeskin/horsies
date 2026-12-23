"""A cancel of `await app.serve()` is a stop request: the call ends after the worker ended. A future stands for the
worker, so no worker and no database is needed."""

from __future__ import annotations

import asyncio

import pytest

import horsies._core as _core
from horsies._app import end_of_serve

ANSWER: dict[str, object] = {'ok': True}


async def _turns() -> None:
    """Lets every task that can run run."""
    for _ in range(5):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_a_worker_that_ends_gives_its_answer() -> None:
    ended: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
    stop_signal = _core.CoreStopSignal()
    waits = asyncio.create_task(end_of_serve(ended, stop_signal))
    await _turns()
    ended.set_result(ANSWER)

    assert await waits == ANSWER
    assert not stop_signal.is_triggered()


@pytest.mark.asyncio
async def test_a_cancel_asks_the_worker_to_stop_and_goes_on_after_its_drain() -> None:
    ended: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
    stop_signal = _core.CoreStopSignal()
    waits = asyncio.create_task(end_of_serve(ended, stop_signal))
    await _turns()
    waits.cancel()
    await _turns()
    waits.cancel()
    await _turns()

    assert stop_signal.is_triggered()
    assert not waits.done(), 'the worker still drains'
    ended.set_result(ANSWER)
    with pytest.raises(asyncio.CancelledError):
        await waits


@pytest.mark.asyncio
async def test_a_worker_that_breaks_during_the_drain_shows_its_error_and_not_the_cancel() -> None:
    ended: asyncio.Future[dict[str, object]] = asyncio.get_running_loop().create_future()
    waits = asyncio.create_task(end_of_serve(ended, _core.CoreStopSignal()))
    await _turns()
    waits.cancel()
    await _turns()
    ended.set_exception(RuntimeError('the worker broke'))

    with pytest.raises(RuntimeError, match='the worker broke'):
        await waits
