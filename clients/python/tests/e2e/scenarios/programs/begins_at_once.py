"""Program for concurrent wake-up begin live tests.

The worker has 80 shared async seats in one child process. That derives a
parent pool of 8 connections (4 places for concurrent begins) and opens 4
connections at once in the child. All wake-ups share one queue so a test can
pause the queue, enqueue runs together, lock one run, and resume the queue.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

SHARED_SEATS: Final = 80
"""Derives parent pool size 8 (4 begin places) and opens 4 child connections at once."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
STEP_BODY: Final = 'begins_at_once_step'
QUEUE: Final = perennial.Queue('begins_at_once_queue', priority=20)


@dataclass(frozen=True)
class RunIn:
    key: str


@dataclass(frozen=True)
class Done:
    key: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    record_step: perennial.Task[RunIn, Done, None]
    quick: perennial.DurableFunction[RunIn, Done, None]
    one_step: perennial.DurableFunction[RunIn, Done, None]


@functools.cache
def program() -> Program:
    @perennial.task('begins_at_once_record_step', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def record_step(attempt: perennial.AsyncAttempt, value: RunIn) -> perennial.TaskResult[Done]:
        await ledger.record_start_async(STEP_BODY, value.key, facts_of(attempt))
        await ledger.apply_effect_async(STEP_BODY, value.key, facts_of(attempt))
        return perennial.Ok(Done(key=value.key))

    @perennial.durable_function(
        'begins_at_once_quick',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        queue=QUEUE,
    )
    async def quick(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> perennial.WorkflowResult[Done]:
        return perennial.Ok(Done(key=value.key))

    @perennial.durable_function(
        'begins_at_once_one_step',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        queue=QUEUE,
    )
    async def one_step(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(record_step, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(tasks=(record_step,), workflows=(quick, one_step))
    return Program(definitions=definitions, record_step=record_step, quick=quick, one_step=one_step)


def _worker() -> perennial.Worker:
    return perennial.Worker(
        'begins-at-once',
        shared_async=perennial.SharedAsyncProcesses(
            count=1,
            seats_per_process=SHARED_SEATS,
            max_drain_time=MAX_DRAIN_TIME,
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_many_seats':
            return worker_app(program().definitions, _worker())
        case _:
            raise AttributeError(name)
