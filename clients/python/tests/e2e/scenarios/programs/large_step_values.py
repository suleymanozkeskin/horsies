"""A durable function whose steps take and give a text that is above the default stored value limit, on a worker that
declares a larger limit: in bytes (`app_at_most_bytes`), or the largest storable value (`app_largest_storable`)."""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Literal

import perennial
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
DECLARED_LIMIT_BYTES: Final = 32 * 1024 * 1024
TEXT_BYTES: Final = 12 * 1024 * 1024
"""Above the limit of a worker that declares none (8 MiB), and below the declared one."""
STEP_TIMEOUT: Final = timedelta(seconds=30)
"""Below the time limit of a wake-up, in which an inline step runs."""


type DeclaredLimit = Literal['at_most_bytes', 'largest_storable']


def limit_of(declared: DeclaredLimit) -> perennial.StoredValueLimit:
    match declared:
        case 'at_most_bytes':
            return perennial.StoredValueLimit.at_most_bytes(DECLARED_LIMIT_BYTES)
        case 'largest_storable':
            return perennial.StoredValueLimit.LARGEST_STORABLE


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    large_steps: perennial.DurableFunction[str, int, Any]


@functools.cache
def program(declared: DeclaredLimit) -> Program:
    shared = perennial.Execution.SHARED

    @perennial.task('large_echo', execution=shared, timeout=STEP_TIMEOUT, cancel_grace=timedelta(seconds=1))
    async def echo(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str]:
        _ = attempt
        return perennial.Ok(text)

    @perennial.database_step_task('large_echo_in_transaction', timeout=STEP_TIMEOUT)
    async def echo_in_transaction(tx: perennial.AsyncCallerTransaction, text: str) -> perennial.DatabaseStepResult[str]:
        _ = tx
        return perennial.Ok(text)

    @perennial.durable_function(
        'large_steps', version=1, execution=shared, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(echo, echo_in_transaction)
    )
    async def large_steps(ctx: perennial.AsyncWorkflowContext, how: str) -> perennial.WorkflowResult[int]:
        """Gives the text to one kind of step, and gives the length of the text that comes back."""
        text = 'x' * TEXT_BYTES
        match how:
            case 'queued':
                echoed = await ctx.run_step(echo, text)
            case 'inline':
                echoed = await ctx.run_inline_step(echo, text)
            case _:
                echoed = await ctx.run_database_step(echo_in_transaction, text)
        match echoed:
            case perennial.Completed(back):
                return perennial.Ok(len(back))
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(
        tasks=(echo, echo_in_transaction),
        workflows=(large_steps,),
        cluster=perennial.Cluster(stored_value_limit=limit_of(declared)),
    )
    return Program(definitions=definitions, large_steps=large_steps)


def _worker() -> perennial.Worker:
    return perennial.Worker(
        'large-step-values',
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_at_most_bytes':
            return worker_app(program('at_most_bytes').definitions, _worker())
        case 'app_largest_storable':
            return worker_app(program('largest_storable').definitions, _worker())
        case _:
            raise AttributeError(name)
