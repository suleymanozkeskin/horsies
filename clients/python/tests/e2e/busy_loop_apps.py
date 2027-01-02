"""The tasks and the worker app of the live test of a shared async child with many seats and short bodies that hold its loop."""

from __future__ import annotations

import asyncio
import os
import pathlib
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial

from tests import environment

SPIN_SECONDS: Final[float] = 0.01
"""How long a body holds the event loop. The limit of a blocked loop is 5 s: far above one body, and below all of them together."""
SPIN_AFTER_AN_ANSWER_SECONDS: Final[float] = 0.015
"""Longer than `SPIN_SECONDS`: the answers need the database, so fewer of them collect."""
HOLD_SECONDS: Final[float] = 3.5
"""How long the first body holds the loop, so that the starts, or the answers, of the others collect. It is below the limit."""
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


@dataclass(frozen=True)
class CallAt:
    """The bodies of a test call at the same moment. `holds` marks the one that then holds the loop while the answers collect."""

    unix_seconds: float
    holds: bool


@perennial.task(
    'call_and_spin',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=100),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def call_and_spin(
    attempt: perennial.AsyncAttempt, call: CallAt
) -> perennial.TaskResult[None]:
    """Holds the loop only after the answer of its call."""
    await asyncio.sleep(max(0.0, call.unix_seconds - time.time()))
    answer = asyncio.create_task(attempt.output.write(b'x'))
    if call.holds:
        # The calls of the other bodies go out first.
        await asyncio.sleep(0.05)
        _hold_the_loop(HOLD_SECONDS)
    await answer
    _hold_the_loop(SPIN_AFTER_AN_ANSWER_SECONDS)
    return perennial.Ok(None)


BUSY_TIMEOUT: Final[timedelta] = timedelta(seconds=3)
"""Shorter than `HOLD_SECONDS`: a body that holds the loop for that long passes its timeout."""


@perennial.task(
    'busy_beside_a_step',
    execution=perennial.Execution.SHARED,
    timeout=BUSY_TIMEOUT,
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def busy_beside_a_step(
    attempt: perennial.AsyncAttempt, marker: str
) -> perennial.TaskResult[None]:
    """Holds the loop from the moment when the file `marker` is there."""
    pathlib.Path(f'{marker}.ready').touch()
    while not pathlib.Path(marker).exists():
        await asyncio.sleep(0)
    _hold_the_loop(HOLD_SECONDS)
    return perennial.Ok(None)


@perennial.database_step_task('step_beside_a_busy_body', timeout=SHORT_TIMEOUT)
async def step_beside_a_busy_body(
    tx: perennial.AsyncCallerTransaction, marker: str
) -> perennial.DatabaseStepResult[float]:
    """Gives the seconds from the write of the file `marker` to its begin."""
    began = time.time()
    _ = await tx.connection.execute('SELECT 1', ())
    return perennial.Ok(began - pathlib.Path(marker).stat().st_mtime)


@perennial.durable_function(
    'flow_beside_a_busy_body',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=2)),
    retention=perennial.Retention.days(1),
    other_targets=(step_beside_a_busy_body,),
)
async def flow_beside_a_busy_body(
    ctx: perennial.AsyncWorkflowContext, marker: str
) -> perennial.WorkflowResult[float]:
    """Writes the file `marker` and calls the step. The loop is held when the transaction of the step is open."""
    pathlib.Path(marker).touch()
    match await ctx.run_database_step(step_beside_a_busy_body, marker):
        case perennial.Completed(seconds):
            return perennial.Ok(seconds)
        case perennial.NotCompleted() as failure:
            return failure


DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(
    tasks=(
        spin,
        hold_the_loop,
        hold_the_interpreter,
        short,
        call_and_spin,
        busy_beside_a_step,
        step_beside_a_busy_body,
    ),
    workflows=(flow_beside_a_busy_body,),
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
            workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
