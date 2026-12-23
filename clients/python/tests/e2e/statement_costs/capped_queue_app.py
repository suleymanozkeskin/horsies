"""A worker app with a queue of one permit, whose tasks run in two execution modes, beside a queue without a cap."""

from __future__ import annotations

import asyncio
import time
from typing import Final

import horsies
from tests.e2e.statement_costs import programs

BODY_SECONDS: Final = 0.2
ONE_AT_A_TIME: Final = horsies.Queue('cost_one_at_a_time', priority=10, cap=horsies.Cap.at_most(1))


@horsies.task(
    'cost_capped', execution=horsies.Execution.SHARED, queue=ONE_AT_A_TIME, timeout=programs.BODY_TIMEOUT,
    retry=horsies.Retry.none(),
)
async def capped(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(BODY_SECONDS)
    return horsies.Ok(value)


@horsies.task(
    'cost_capped_isolated', execution=horsies.Execution.ISOLATED, queue=ONE_AT_A_TIME, timeout=programs.BODY_TIMEOUT,
    retry=horsies.Retry.none(),
)
def capped_isolated(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    time.sleep(BODY_SECONDS)
    return horsies.Ok(value)


DEFINITIONS: Final = horsies.Definitions(tasks=(capped, capped_isolated, programs.echo), workflows=())


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """The worker app `app`, made at its first use: only a worker process has a database in its environment."""
    if name != 'app':
        raise AttributeError(name)
    return programs.shared_worker_app(DEFINITIONS)
