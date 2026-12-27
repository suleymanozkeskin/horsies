"""A worker app with a queue of one permit, whose tasks run in two execution modes, beside a queue without a cap."""

from __future__ import annotations

import asyncio
import time
from typing import Final

import perennial
from tests.e2e.statement_costs import programs

BODY_SECONDS: Final = 0.2
ONE_AT_A_TIME: Final = perennial.Queue('cost_one_at_a_time', priority=10, cap=perennial.Cap.at_most(1))


@perennial.task(
    'cost_capped', execution=perennial.Execution.SHARED, queue=ONE_AT_A_TIME, timeout=programs.BODY_TIMEOUT,
    retry=perennial.Retry.none(),
)
async def capped(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(BODY_SECONDS)
    return perennial.Ok(value)


@perennial.task(
    'cost_capped_isolated', execution=perennial.Execution.ISOLATED, queue=ONE_AT_A_TIME, timeout=programs.BODY_TIMEOUT,
    retry=perennial.Retry.none(),
)
def capped_isolated(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    time.sleep(BODY_SECONDS)
    return perennial.Ok(value)


DEFINITIONS: Final = perennial.Definitions(tasks=(capped, capped_isolated, programs.echo), workflows=())


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """The worker app `app`, made at its first use: only a worker process has a database in its environment."""
    if name != 'app':
        raise AttributeError(name)
    return programs.shared_worker_app(DEFINITIONS)
