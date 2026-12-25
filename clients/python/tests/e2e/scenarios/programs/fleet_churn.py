"""Scenario FLT-10 fleet churn: ten durable runs, each starts twenty queued steps under a per-creating-run limit and a
queue cap, then waits for two signals while the fleet loses workers."""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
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
STEP_LIMIT_NAME: Final = 'flt10_churn_steps'
STEP_LIMIT_MAX_OPEN: Final = 4
STEP_QUEUE_CAP: Final = 4
STEP_ATTEMPTS: Final = 5
"""Enough attempts for the step to survive a loss on each of the three killed workers."""
STEP_WORK: Final = timedelta(seconds=4)
WORKFLOW_DEADLINE: Final = timedelta(minutes=20)
WAIT_WINDOW: Final = timedelta(minutes=10)
SHARED_SEATS: Final = 4
MIXED_ISOLATED: Final = 3
ISOLATED_ONLY_CHILDREN: Final = 3

STEP_LIMIT: Final = horsies.RunLimit(
    STEP_LIMIT_NAME, initial_max_open=STEP_LIMIT_MAX_OPEN, when_full=horsies.WhenFull.WAIT
)
STEP_QUEUE: Final = horsies.Queue('flt10_churn_steps', priority=5, cap=horsies.Cap.at_most(STEP_QUEUE_CAP))


@horsies.signal('flt10_churn_signal', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class FleetSignal(horsies.Signal):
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
    definitions: horsies.Definitions
    churn: horsies.DurableFunction[ChurnIn, ChurnOut, Any]
    step: horsies.Task[StepIn, StepDone, Any]


@functools.cache
def program() -> Program:
    step_retry = horsies.Retry.fixed(max_attempts=STEP_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)
    per_creating_run = STEP_LIMIT.per_creating_run()

    @horsies.task(
        'flt10_step', execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT, retry=step_retry,
        run_limit=per_creating_run, queue=STEP_QUEUE,
    )
    async def step(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[StepDone]:
        key = step_key(value.label, value.number)
        await ledger.record_start_async('step', key, facts_of(attempt))
        await asyncio.sleep(STEP_WORK.total_seconds())
        await ledger.apply_effect_async('step', key, facts_of(attempt))
        return horsies.Ok(StepDone(label=value.label, number=value.number))

    @horsies.durable_function(
        'flt10_churn', version=1, execution=horsies.Execution.SHARED, deadline=WORKFLOW_DEADLINE,
        signals=(FleetSignal,), other_targets=(step,),
    )
    async def churn(ctx: horsies.AsyncWorkflowContext, value: ChurnIn) -> horsies.WorkflowResult[ChurnOut]:
        pending = [
            await ctx.start_step(step, StepIn(label=value.label, number=number))
            for number in range(1, STEPS_PER_RUN + 1)
        ]
        signal_total = 0
        for _ in range(SIGNALS_PER_RUN):
            match await ctx.wait_first(FleetSignal.arrival(match_key=value.label), until=WAIT_WINDOW):
                case horsies.First(horsies.SignalReceived(payload=FleetSignal(amount=amount))):
                    signal_total += amount
                case horsies.TimeReached():
                    raise AssertionError(f'{value.label}: no fleet signal within the wait window')
        step_total = 0
        outcomes = await ctx.wait_all_list(pending)
        for outcome in outcomes:
            match outcome:
                case horsies.Completed(StepDone(number=number)):
                    step_total += number
                case horsies.NotCompleted() as failure:
                    return failure
        return horsies.Ok(ChurnOut(label=value.label, steps=step_total, signals=signal_total))

    definitions = horsies.Definitions(tasks=(step,), workflows=(churn,))
    return Program(definitions=definitions, churn=churn, step=step)


def _worker(name: str, *, isolated: int | None, shared: bool) -> horsies.Worker:
    return horsies.Worker(
        name,
        isolated=horsies.IsolatedProcesses(count=isolated) if isolated is not None else None,
        shared_async=horsies.SharedAsyncProcesses(
            count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME
        ) if shared else None,
        shared_thread=horsies.SharedThreadProcesses(
            count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME
        ) if shared else None,
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> horsies.AsyncHorsies:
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
