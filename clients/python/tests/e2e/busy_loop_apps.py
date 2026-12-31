"""The tasks and the worker app of the live test of a shared async child with many seats and short bodies that hold its loop."""

from __future__ import annotations

import os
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
    """Writes the number of its process to the file `marker`, and then holds the loop."""
    pathlib.Path(marker).write_text(str(os.getpid()), encoding='utf-8')
    _hold_the_loop(HOLD_SECONDS)
    return perennial.Ok(None)


def _hold_the_interpreter(seconds: float) -> None:
    """One call in C code: no other thread of the process runs Python code until it ends."""
    probe = 5_000_000
    before = time.perf_counter()
    _ = sum(range(probe))
    _ = sum(range(int(probe * seconds / (time.perf_counter() - before))))


@perennial.task(
    'hold_the_interpreter',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=60),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def hold_the_interpreter(
    attempt: perennial.AsyncAttempt, marker: str
) -> perennial.TaskResult[None]:
    """Writes the file `marker`, and then holds the interpreter and with it the loop."""
    pathlib.Path(marker).write_text('held', encoding='utf-8')
    _hold_the_interpreter(HOLD_SECONDS)
    return perennial.Ok(None)


SHORT_TIMEOUT: Final[timedelta] = timedelta(seconds=1)
SHORT_GRACE: Final[timedelta] = timedelta(milliseconds=500)


@perennial.task(
    'short',
    execution=perennial.Execution.SHARED,
    timeout=SHORT_TIMEOUT,
    cancel_grace=SHORT_GRACE,
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def short(
    attempt: perennial.AsyncAttempt, number: int
) -> perennial.TaskResult[int]:
    return perennial.Ok(number)


DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(
    tasks=(spin, hold_the_loop, hold_the_interpreter, short)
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
