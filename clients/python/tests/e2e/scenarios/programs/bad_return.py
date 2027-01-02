"""Scenario VER-05: a durable function whose build returns something that the run cannot end with.

The function `ver05_quote` runs the step `ver05_price` one time and returns the price. The build that the variable
`PERENNIAL_E2E_BAD_RETURN` names returns NaN, a text, no result, or a value whose class changes it when it is made; a worker with no variable is the corrected build.
"""

from __future__ import annotations

import enum
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
STEP_TIMEOUT: Final = timedelta(seconds=45)
RETURN_VARIABLE: Final = 'PERENNIAL_E2E_BAD_RETURN'
PRICE: Final = 12.5


class BadReturn(enum.StrEnum):
    """What a build with the defect returns."""

    NOT_FINITE = 'not_finite'
    ANOTHER_TYPE = 'another_type'
    NO_RESULT = 'no_result'
    CHANGED_WHEN_MADE = 'changed_when_made'


@dataclass(frozen=True)
class Item:
    sku: str


@dataclass(frozen=True)
class Quote:
    price: float

    def __post_init__(self) -> None:
        if environment.optional_variable(RETURN_VARIABLE) == BadReturn.CHANGED_WHEN_MADE:
            object.__setattr__(self, 'price', self.price * 2)


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    quote: perennial.DurableFunction[Item, Quote, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution

    @perennial.task('ver05_price', execution=execution, timeout=STEP_TIMEOUT)
    async def price(attempt: perennial.AsyncAttempt, value: Item) -> perennial.TaskResult[float]:
        await ledger.record_start_async('ver05_price', value.sku, facts_of(attempt))
        return perennial.Ok(PRICE)

    @perennial.durable_function('ver05_quote', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def quote(ctx: perennial.AsyncWorkflowContext, value: Item) -> perennial.WorkflowResult[Quote]:
        match await ctx.run_step(price, value):
            case perennial.Completed(found):
                pass
            case perennial.NotCompleted() as failure:
                return failure
        match environment.optional_variable(RETURN_VARIABLE):
            case BadReturn.NOT_FINITE:
                return perennial.Ok(Quote(float('nan')))
            case BadReturn.ANOTHER_TYPE:
                # SAFETY: the build has the wrong type on purpose: the scenario checks how the run is held.
                return perennial.Ok(cast('Quote', 'twelve'))
            case BadReturn.NO_RESULT:
                # SAFETY: the build returns no result on purpose: the scenario checks how the run is held.
                return cast('perennial.WorkflowResult[Quote]', found)
            case _:
                return perennial.Ok(Quote(found))

    return Program(definitions=perennial.Definitions(tasks=(price,), workflows=(quote,)), quote=quote)


def _worker(mode: Mode) -> perennial.Worker:
    return perennial.Worker(
        f'bad-return-{mode.value}',
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return worker_app(program(mode).definitions, _worker(mode))
    raise AttributeError(name)
