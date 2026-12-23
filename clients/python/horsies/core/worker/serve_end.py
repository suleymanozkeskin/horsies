"""The wait of `await app.serve()` for the end of its worker."""

from __future__ import annotations

import asyncio
from typing import Protocol


class StopSignal(Protocol):
    """The part of `CoreStopSignal` that the wait uses."""

    def trigger(self) -> None: ...


async def end_of_the_worker[Answer](ended: asyncio.Future[Answer], stop: StopSignal) -> Answer:
    """The answer of the worker whose end `ended` holds.

    A cancel of the caller asks the worker for its stop and waits for its end, which `shutdown_wait_limit` bounds.
    Then the cancel is raised. So a program that is cancelled does not end while its worker runs, which would cut the
    running attempts. A later cancel does not end the wait. When the worker ended by an exception, the cancel has it as its
    cause.
    """
    cancelled: asyncio.CancelledError | None = None
    while not ended.done():
        try:
            await asyncio.wait({ended})
        except asyncio.CancelledError as raised:
            cancelled = raised
            stop.trigger()
    if cancelled is None:
        return ended.result()
    raise cancelled from (None if ended.cancelled() else ended.exception())
