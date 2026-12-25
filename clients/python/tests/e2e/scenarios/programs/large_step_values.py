"""A durable function whose steps take and give a text that is above the default stored value limit, on a worker that
declares a larger limit."""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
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


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    large_steps: horsies.DurableFunction[str, int, Any]


@functools.cache
def program() -> Program:
    shared = horsies.Execution.SHARED

    @horsies.task('large_echo', execution=shared, timeout=STEP_TIMEOUT, cancel_grace=timedelta(seconds=1))
    async def echo(attempt: horsies.AsyncAttempt, text: str) -> horsies.TaskResult[str]:
        _ = attempt
        return horsies.Ok(text)

    @horsies.database_step_task('large_echo_in_transaction', timeout=STEP_TIMEOUT)
    async def echo_in_transaction(tx: horsies.AsyncCallerTransaction, text: str) -> horsies.DatabaseStepResult[str]:
        _ = tx
        return horsies.Ok(text)

    @horsies.durable_function(
        'large_steps', version=1, execution=shared, deadline=WORKFLOW_DEADLINE, other_targets=(echo, echo_in_transaction)
    )
    async def large_steps(ctx: horsies.AsyncWorkflowContext, how: str) -> horsies.WorkflowResult[int]:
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
            case horsies.Completed(back):
                return horsies.Ok(len(back))
            case horsies.NotCompleted() as failure:
                return failure

    definitions = horsies.Definitions(
        tasks=(echo, echo_in_transaction),
        workflows=(large_steps,),
        cluster=horsies.Cluster(stored_value_limit_bytes=DECLARED_LIMIT_BYTES),
    )
    return Program(definitions=definitions, large_steps=large_steps)


def _worker() -> horsies.Worker:
    return horsies.Worker(
        'large-step-values',
        isolated=horsies.IsolatedProcesses(count=1),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=4, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app':
        return worker_app(program().definitions, _worker())
    raise AttributeError(name)
