"""Scenario CTL-05 parked steps: a claimed step and a retry-due step across a pause and resume."""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
RETRY_DELAY: Final = timedelta(seconds=3)
BLOCKER_GATE: Final = 'parked_blocker'
PREFETCH_BUFFER: Final = 1


class Busy(perennial.Error, code='PARKED_BUSY'):
    key: str


@dataclass(frozen=True)
class ClaimIn:
    key: str


@dataclass(frozen=True)
class StepDone:
    key: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    parked: perennial.DurableFunction[ClaimIn, StepDone, Any]
    due_retry: perennial.DurableFunction[ClaimIn, StepDone, Any]
    blocker: perennial.Task[ClaimIn, StepDone, Never]
    step: perennial.Task[ClaimIn, StepDone, Never]
    retry_step: perennial.Task[ClaimIn, StepDone, Busy]


@functools.cache
def program() -> Program:
    isolated = perennial.Execution.ISOLATED

    @perennial.task('parked_blocker', execution=isolated, timeout=GATED_BODY_TIMEOUT)
    async def blocker(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[StepDone]:
        await ledger.record_start_async('blocker', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(BLOCKER_GATE)
        if closed is not None:
            raise RuntimeError(f'blocker {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('blocker', value.key, facts_of(attempt))
        return perennial.Ok(StepDone(key=value.key))

    @perennial.task('parked_step', execution=isolated, timeout=BODY_TIMEOUT)
    async def step(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[StepDone]:
        await ledger.record_start_async('step', value.key, facts_of(attempt))
        await ledger.apply_effect_async('step', value.key, facts_of(attempt))
        return perennial.Ok(StepDone(key=value.key))

    retry_policy = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(Busy,))

    @perennial.task('parked_retry_step', execution=isolated, timeout=BODY_TIMEOUT, retry=retry_policy)
    async def retry_step(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[StepDone, Busy]:
        await ledger.record_start_async('retry_step', value.key, facts_of(attempt))
        if attempt.number == 1:
            return perennial.Err(Busy(key=value.key))
        await ledger.apply_effect_async('retry_step', value.key, facts_of(attempt))
        return perennial.Ok(StepDone(key=value.key))

    @perennial.durable_function(
        'parked_run', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(step,)
    )
    async def parked(ctx: perennial.AsyncWorkflowContext, value: ClaimIn) -> perennial.WorkflowResult[StepDone]:
        outcome = await ctx.start_step(step, value)
        outcomes = await ctx.wait_all_list([outcome])
        match outcomes:
            case (perennial.Completed(done),):
                return perennial.Ok(done)
            case (perennial.NotCompleted() as failure,):
                return failure
            case _:
                raise AssertionError(f'unexpected wait_all_list result: {outcomes}')

    @perennial.durable_function(
        'parked_due_retry', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        other_targets=(retry_step,),
    )
    async def due_retry(ctx: perennial.AsyncWorkflowContext, value: ClaimIn) -> perennial.WorkflowResult[StepDone]:
        match await ctx.run_step(retry_step, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure
            case Busy() as busy:
                raise AssertionError(f'parked_due_retry {value.key}: the second attempt of the step gave {busy}')

    definitions = perennial.Definitions(
        tasks=(blocker, step, retry_step), workflows=(parked, due_retry)
    )
    return Program(
        definitions=definitions, parked=parked, due_retry=due_retry, blocker=blocker, step=step, retry_step=retry_step
    )


def _worker(name: str, *, prefetch: bool) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        prefetch_buffer=PREFETCH_BUFFER if prefetch else None,
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_prefetch':
            return worker_app(program().definitions, _worker('parked-prefetch', prefetch=True))
        case 'app_no_prefetch':
            return worker_app(program().definitions, _worker('parked-no-prefetch', prefetch=False))
        case _:
            raise AttributeError(name)
