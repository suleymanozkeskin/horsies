"""The tasks and the worker app of the live test of a shared async child with many seats and short bodies that hold its loop."""

from __future__ import annotations

import pathlib
import time
from datetime import timedelta
from typing import Final

import perennial

from tests import environment

SPIN_SECONDS: Final[float] = 0.01
"""How long a body holds the event loop. The limit of a blocked loop is 5 s: far above one body, and below all of them together."""
HOLD_SECONDS: Final[float] = 3.5
"""How long the first body holds the loop, so that the starts of the others collect. It is below the limit too."""
SEATS: Final[int] = 1_000


def _hold_the_loop(seconds: float) -> None:
    until = time.perf_counter() + seconds
    while time.perf_counter() < until:
        pass


@perennial.task(
    'spin',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=60),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def spin(
    attempt: perennial.AsyncAttempt, number: int
) -> perennial.TaskResult[int]:
    _hold_the_loop(SPIN_SECONDS)
    return perennial.Ok(number)


@perennial.task(
    'hold_the_loop',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=60),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def hold_the_loop(
    attempt: perennial.AsyncAttempt, marker: str
) -> perennial.TaskResult[None]:
    """Writes the file `marker`, and then holds the loop."""
    pathlib.Path(marker).touch()
    _hold_the_loop(HOLD_SECONDS)
    return perennial.Ok(None)


DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(
    tasks=(spin, hold_the_loop)
)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name != 'many_seats_app':
        raise AttributeError(name)
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'many-seats',
            shared_async=perennial.SharedAsyncProcesses(
                count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=30)
            ),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
