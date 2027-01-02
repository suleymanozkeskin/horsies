# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MOD-04: durable runs on a worker with one seat of their mode.

The worker has exactly one seat of the mode under test (one isolated child, or one shared child with one seat). The
durable function `chain3` runs three queued steps in a row; each step works 1 s and has a timeout of 2 s. A wake-up that
waits for its step lingers on its seat for `LINGER` (30 s, far above a step): the step can start only because the
lingering wake-up gives its seat to it (linger preemption). Two runs of `chain3` compete for the one seat.
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, facts_of, worker_app
from tests.e2e.scenarios.programs.seats import SharedSeats, build_worker

STEPS_PER_RUN: Final = 3
STEP_WORK: Final = timedelta(seconds=1)
STEP_TIMEOUT: Final = timedelta(seconds=2)
LINGER: Final = timedelta(seconds=30)
"""How long an idle wake-up keeps its seat waiting for a quick completion: far above the time of a step, so a step that
shares the only seat with its lingering wake-up starts within `LINGER` only by preemption."""
WAKE_UP_TIME_LIMIT: Final = timedelta(seconds=60)
WAKE_UP_TIME_SLICE: Final = timedelta(seconds=10)
"""Slice and linger sum to 40 s, below the limit (the check `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`)."""
WAKE_UP_CRASH_LIMIT: Final = 3
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)


@dataclass(frozen=True)
class ChainIn:
    run: str


@dataclass(frozen=True)
class Chained:
    run: str
    steps: int


@dataclass(frozen=True)
class StepIn:
    run: str
    number: int


@dataclass(frozen=True)
class Stepped:
    run: str
    number: int


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    chain3: perennial.DurableFunction[ChainIn, Chained, None]
    work: perennial.Task[StepIn, Stepped, None]


def step_key(run: str, number: int) -> str:
    return f'{run}:{number}'


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    if mode.blocking:

        @perennial.task('mod04_work', execution=execution, timeout=STEP_TIMEOUT)
        def work(attempt: perennial.Attempt, value: StepIn) -> perennial.TaskResult[Stepped]:
            key = step_key(value.run, value.number)
            ledger.record_start('step', key, facts_of(attempt))
            time.sleep(STEP_WORK.total_seconds())
            ledger.apply_effect('step', key, facts_of(attempt))
            return perennial.Ok(Stepped(run=value.run, number=value.number))

        @perennial.durable_function('mod04_chain3', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def chain3(ctx: perennial.WorkflowContext, value: ChainIn) -> perennial.WorkflowResult[Chained]:
            for number in range(1, STEPS_PER_RUN + 1):
                match ctx.run_step(work, StepIn(run=value.run, number=number)):
                    case perennial.Completed():
                        pass
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(Chained(run=value.run, steps=STEPS_PER_RUN))

    else:

        @perennial.task('mod04_work', execution=execution, timeout=STEP_TIMEOUT)
        async def work(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[Stepped]:
            key = step_key(value.run, value.number)
            await ledger.record_start_async('step', key, facts_of(attempt))
            await asyncio.sleep(STEP_WORK.total_seconds())
            await ledger.apply_effect_async('step', key, facts_of(attempt))
            return perennial.Ok(Stepped(run=value.run, number=value.number))

        @perennial.durable_function('mod04_chain3', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def chain3(ctx: perennial.AsyncWorkflowContext, value: ChainIn) -> perennial.WorkflowResult[Chained]:
            for number in range(1, STEPS_PER_RUN + 1):
                match await ctx.run_step(work, StepIn(run=value.run, number=number)):
                    case perennial.Completed():
                        pass
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(Chained(run=value.run, steps=STEPS_PER_RUN))

    definitions = perennial.Definitions(tasks=(work,), workflows=(chain3,))
    return Program(mode=mode, definitions=definitions, chain3=chain3, work=work)


def one_seat_worker(mode: Mode) -> perennial.Worker:
    """A worker with exactly one seat, of the kind that `mode` names."""
    policy = perennial.WorkflowPolicy(
        wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_limit=WAKE_UP_TIME_LIMIT,
        wake_up_time_slice=WAKE_UP_TIME_SLICE, linger=LINGER,
    )
    match mode:
        case Mode.ISOLATED:
            return build_worker('mod04-isolated', isolated=1, shared_async=None, shared_thread=None, workflows=policy)
        case Mode.SHARED_ASYNC:
            return build_worker(
                'mod04-shared-async', isolated=None, shared_async=SharedSeats(processes=1, seats=1),
                shared_thread=None, workflows=policy,
            )
        case Mode.SHARED_THREAD:
            return build_worker(
                'mod04-shared-thread', isolated=None, shared_async=None,
                shared_thread=SharedSeats(processes=1, seats=1), workflows=policy,
            )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the worker app of one mode with one seat (locator `...programs.one_seat:app_isolated`)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return worker_app(program(mode).definitions, one_seat_worker(mode))
    raise AttributeError(name)
