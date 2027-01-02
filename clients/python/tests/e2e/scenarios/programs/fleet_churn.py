"""Scenario FLT-10 fleet churn: ten durable runs, each starts twenty queued steps under a per-creating-run limit and a
queue cap, then waits for two signals while the fleet loses workers."""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

RUNS: Final = 10
STEPS_PER_RUN: Final = 20
SIGNALS_PER_RUN: Final = 2
TOTAL_STEPS: Final = RUNS * STEPS_PER_RUN
STEP_TASK_NAME: Final = 'flt10_step'
STEP_LIMIT_NAME: Final = 'flt10_churn_steps'
STEP_LIMIT_MAX_OPEN: Final = 4
STEP_ATTEMPTS: Final = 5
"""Enough attempts for the step to survive a loss on each of the three killed workers."""
STEP_WORK: Final = timedelta(seconds=6)
WORKFLOW_DEADLINE: Final = timedelta(minutes=20)
WAIT_WINDOW: Final = timedelta(minutes=10)
SHARED_SEATS: Final = 2
MIXED_ISOLATED: Final = 3
ISOLATED_ONLY_CHILDREN: Final = 3
STEP_QUEUE_CAP: Final = 2 * SHARED_SEATS + ISOLATED_ONLY_CHILDREN + 1
"""One more than the seats that any three of the four workers have for the steps. A worker with a shared group has its async
seats, and the worker with isolated children alone takes shared runs into its isolated seats. So each worker holds a step
when the queue is full, also a worker that came later: a worker whose step ends can take the next one before the others. The
steps of a killed worker keep their places until recovery ends them, and only for that time a live worker can hold none."""

STEP_LIMIT: Final = perennial.RunLimit(
    STEP_LIMIT_NAME, initial_max_open=STEP_LIMIT_MAX_OPEN, when_full=perennial.WhenFull.WAIT
)
STEP_QUEUE: Final = perennial.Queue('flt10_churn_steps', priority=5, cap=perennial.Cap.at_most(STEP_QUEUE_CAP))


@perennial.signal('flt10_churn_signal', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class FleetSignal(perennial.Signal):
    amount: int


@dataclass(frozen=True)
class ChurnIn:
    label: str


@dataclass(frozen=True)
class ChurnOut:
    label: str
    steps: int
    signals: int


@dataclass(frozen=True)
class StepIn:
    label: str
    number: int


@dataclass(frozen=True)
class StepDone:
    label: str
    number: int


def step_key(label: str, number: int) -> str:
    return f'{label}:{number}'


def expected_steps_sum() -> int:
    return sum(number for number in range(1, STEPS_PER_RUN + 1))


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    churn: perennial.DurableFunction[ChurnIn, ChurnOut, Any]
    step: perennial.Task[StepIn, StepDone, Any]


@functools.cache
def program() -> Program:
    step_retry = perennial.Retry.fixed(max_attempts=STEP_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)
    per_creating_run = STEP_LIMIT.per_creating_run()

    @perennial.task(
        STEP_TASK_NAME, execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT, retry=step_retry,
        run_limit=per_creating_run, queue=STEP_QUEUE,
    )
    async def step(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[StepDone]:
        key = step_key(value.label, value.number)
        await ledger.record_start_async('step', key, facts_of(attempt))
        await asyncio.sleep(STEP_WORK.total_seconds())
        await ledger.apply_effect_async('step', key, facts_of(attempt))
        return perennial.Ok(StepDone(label=value.label, number=value.number))

    @perennial.durable_function(
        'flt10_churn', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        signals=(FleetSignal,), other_targets=(step,),
    )
    async def churn(ctx: perennial.AsyncWorkflowContext, value: ChurnIn) -> perennial.WorkflowResult[ChurnOut]:
        pending = [
            await ctx.start_step(step, StepIn(label=value.label, number=number))
            for number in range(1, STEPS_PER_RUN + 1)
        ]
        signal_total = 0
        for _ in range(SIGNALS_PER_RUN):
            match await ctx.wait(FleetSignal.arrival(match_key=value.label), until=WAIT_WINDOW):
                case perennial.SignalReceived(payload=FleetSignal(amount=amount)):
                    signal_total += amount
                case perennial.TimeReached():
                    raise AssertionError(f'{value.label}: no fleet signal within the wait window')
        step_total = 0
        outcomes = await ctx.wait_all_list(pending)
        for outcome in outcomes:
            match outcome:
                case perennial.Completed(StepDone(number=number)):
                    step_total += number
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(ChurnOut(label=value.label, steps=step_total, signals=signal_total))

    definitions = perennial.Definitions(tasks=(step,), workflows=(churn,))
    return Program(definitions=definitions, churn=churn, step=step)


def _worker(name: str, *, isolated: int | None, shared: bool) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=isolated) if isolated is not None else None,
        shared_async=perennial.SharedAsyncProcesses(
            count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME
        ) if shared else None,
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME
        ) if shared else None,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_mixed':
            return worker_app(program().definitions, _worker('flt10-mixed', isolated=MIXED_ISOLATED, shared=True))
        case 'app_isolated_only':
            return worker_app(
                program().definitions, _worker('flt10-isolated-only', isolated=ISOLATED_ONLY_CHILDREN, shared=False)
            )
        case 'app_shared_only':
            return worker_app(program().definitions, _worker('flt10-shared-only', isolated=None, shared=True))
        case _:
            raise AttributeError(name)
