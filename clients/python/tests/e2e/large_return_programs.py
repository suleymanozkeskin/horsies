"""The tasks of `test_large_returns_live.py`: a body that returns a value which takes long to encode, and a small task that
runs beside it in the same child process.

The time of the encode does not come from the speed of the machine: each row takes `ROW_TIME` when a field of it is read."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial

from tests import environment

ROW_TIME: Final[float] = 0.001
"""Seconds that the read of a row takes."""
ROWS_PAST_THE_BLOCK_LIMIT: Final[int] = 8_000
"""At least 8 s of encode in one step: a loop that does not turn for 5 s counts as blocked."""
ROWS_PAST_EVERY_BOUND: Final[int] = 14_000
"""At least 14 s: more than `SHORT_TIMEOUT` and the 10 s that a child has to show progress after a return."""
RETURNS_AT_ONCE: Final[int] = 16
"""The seats of the shared child, and the runs that return at the same time."""
ROWS_OF_EACH: Final[int] = 1_000
"""At least 1 s for each of the runs, and 16 s for all of them: the last one passes `SHORT_TIMEOUT` and the 10 s that a child has
to show progress, when it waits for the encode of every other run."""
SHORT_TIMEOUT: Final[timedelta] = timedelta(seconds=1)
LONG_TIMEOUT: Final[timedelta] = timedelta(minutes=2)
NEIGHBOUR_RUNS: Final[float] = 12.0
"""Seconds that the small task runs: it is in flight for the whole encode."""
DAY: Final[perennial.Retention] = perennial.Retention.days(1)


@dataclass(frozen=True)
class SlowRow:
    label: str

    def __getattribute__(self, name: str) -> object:
        if name == 'label':
            time.sleep(ROW_TIME)
        return object.__getattribute__(self, name)


@dataclass(frozen=True)
class Rows:
    """`count` rows with a label of `label_bytes` bytes."""

    count: int
    label_bytes: int


def _made(rows: Rows) -> perennial.TaskResult[list[SlowRow]]:
    return perennial.Ok([SlowRow('x' * rows.label_bytes)] * rows.count)


@perennial.task('lr_shared', execution=perennial.Execution.SHARED, timeout=LONG_TIMEOUT, retention=DAY)
async def shared_rows(attempt: perennial.AsyncAttempt, rows: Rows) -> perennial.TaskResult[list[SlowRow]]:
    return _made(rows)


@perennial.task('lr_many', execution=perennial.Execution.SHARED, timeout=SHORT_TIMEOUT, retention=DAY)
async def many_rows(attempt: perennial.AsyncAttempt, rows: Rows) -> perennial.TaskResult[list[SlowRow]]:
    return _made(rows)


@perennial.task('lr_thread', execution=perennial.Execution.SHARED, timeout=SHORT_TIMEOUT, retention=DAY)
def thread_rows(attempt: perennial.Attempt, rows: Rows) -> perennial.TaskResult[list[SlowRow]]:
    return _made(rows)


@perennial.task('lr_isolated', execution=perennial.Execution.ISOLATED, timeout=SHORT_TIMEOUT, retention=DAY)
async def isolated_rows(attempt: perennial.AsyncAttempt, rows: Rows) -> perennial.TaskResult[list[SlowRow]]:
    return _made(rows)


@perennial.task('lr_neighbour', execution=perennial.Execution.SHARED, timeout=LONG_TIMEOUT, retention=DAY)
async def neighbour(attempt: perennial.AsyncAttempt, input: None) -> perennial.TaskResult[int]:
    """Waits, and returns the number of its attempt."""
    await asyncio.sleep(NEIGHBOUR_RUNS)
    return perennial.Ok(attempt.number)


DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(tasks=(shared_rows, many_rows, thread_rows, isolated_rows, neighbour))


def _app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'large-returns',
            shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=RETURNS_AT_ONCE, max_drain_time=timedelta(seconds=5)),
            shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
            isolated=perennial.IsolatedProcesses(count=1),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app':
        return _app()
    raise AttributeError(name)
