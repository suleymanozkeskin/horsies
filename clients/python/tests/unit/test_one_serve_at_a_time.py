"""One program serves one worker at a time: a child of a worker runs the program again, and each `serve` in it would read
the one socket to the worker. The first step of `serve` is replaced by one that waits, so no worker and no database is
needed."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import pytest

import perennial
from perennial._codes import ServeInvalid
from perennial.core.worker import child_entry

DATABASE = perennial.Database(url='postgresql://user@127.0.0.1:1/none')
REFUSAL: perennial.InvalidCall[ServeInvalid] = perennial.InvalidCall(
    code=perennial.InvalidCallCode.WORKER_CONFIG_MISSING,
    field='worker',
    subject=perennial.ReasonSubject(call=perennial.CallName.SERVE, target=None),
    detail='the first serve ends here',
)
DEFECT = 'a worker of this program runs already: serve one app for each process'


class FirstServe:
    """The first step of `serve`. The first call waits until the test ends it, then refuses the worker or raises. Each
    later call refuses the worker at once."""

    def __init__(self) -> None:
        self.runs = asyncio.Event()
        self.may_end = asyncio.Event()
        self.raises = False

    async def enter(self, app: perennial.AsyncPerennial, *, has_worker: bool) -> perennial.InvalidCall[ServeInvalid]:
        _ = (app, has_worker)
        if self.runs.is_set():
            return REFUSAL
        self.runs.set()
        await self.may_end.wait()
        if self.raises:
            raise RuntimeError('the first serve breaks')
        return REFUSAL


def _refuse_at_once(app: perennial.Perennial, *, has_worker: bool) -> perennial.InvalidCall[ServeInvalid]:
    _ = (app, has_worker)
    return REFUSAL


def _async_app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(perennial.Definitions(), database=DATABASE)
    assert isinstance(created, perennial.Ok), created
    return created.value


def _blocking_app() -> perennial.Perennial:
    created = perennial.Perennial.create(perennial.Definitions(), database=DATABASE)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _returns(first: asyncio.Task[object], entered: FirstServe) -> None:
    entered.may_end.set()
    assert await first == perennial.Err(REFUSAL)


async def _raises(first: asyncio.Task[object], entered: FirstServe) -> None:
    entered.raises = True
    entered.may_end.set()
    with pytest.raises(RuntimeError, match='the first serve breaks'):
        await first


async def _is_cancelled(first: asyncio.Task[object], entered: FirstServe) -> None:
    _ = entered
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first


type EndOfServe = Callable[[asyncio.Task[object], FirstServe], Awaitable[None]]


@pytest.mark.asyncio
@pytest.mark.parametrize('end', [_returns, _raises, _is_cancelled], ids=['returns', 'raises', 'is-cancelled'])
async def test_a_second_serve_is_a_defect_until_the_first_one_ended_and_then_serve_runs_again(
    end: EndOfServe, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = FirstServe()
    monkeypatch.setattr(child_entry, 'enter_serve_async', entered.enter)
    monkeypatch.setattr(child_entry, 'enter_serve_blocking', _refuse_at_once)
    first: asyncio.Task[object] = asyncio.create_task(_async_app().serve())
    await entered.runs.wait()

    with pytest.raises(perennial.PerennialDefect, match=DEFECT):
        await _async_app().serve()
    with pytest.raises(perennial.PerennialDefect, match=DEFECT):
        await asyncio.to_thread(_blocking_app().serve)

    await end(first, entered)
    assert await asyncio.to_thread(_blocking_app().serve) == perennial.Err(REFUSAL)
