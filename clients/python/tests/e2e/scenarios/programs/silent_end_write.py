"""Scenario MOD-07: the database gives no answer to the end write of an inline step.

`write_in_silence` runs the inline step `answer` once. The first attempt of the step makes every open database connection of
its process silent, and returns. So the write of its end stands on a dead connection past the wake-up time limit (3 s) and
the cancel grace of the wake-up (5 s): one database call of the engine may take 30 s here (the default beat interval of a
worker). The body of the step is over all this time. New connections work, so the next wake-up can run the step again.
"""

from __future__ import annotations

import asyncio
import functools
import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import LOSS_CODES, MAX_DRAIN_TIME, RETRY_DELAY, Mode, facts_of, worker_app
from tests.e2e.scenarios.silent_proxy import silence_own_connections

CONTROL_PORT_VARIABLE: Final = 'SILENT_PROXY_CONTROL_PORT'
WAKE_UP_TIME_LIMIT: Final = timedelta(seconds=3)
WAKE_UP_TIME_SLICE: Final = timedelta(seconds=1)
WAKE_UP_LINGER: Final = timedelta(seconds=1)
"""Slice and linger: their sum is below the limit (the check `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`)."""
STEP_TIMEOUT: Final = timedelta(seconds=2.5)
"""Below `WAKE_UP_TIME_LIMIT` (the check `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`)."""
STEP_ATTEMPTS: Final = 3
WAKE_UP_CRASH_LIMIT: Final = 3
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
STEP_RETRY: Final = perennial.Retry.fixed(
    max_attempts=STEP_ATTEMPTS,
    delay=RETRY_DELAY,
    on=(
        *LOSS_CODES,
        perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_DATABASE_FAILURE,
        perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT,
    ),
)
"""Every end that a loss, a database failure or the wake-up time limit gives the step. `TASK_STUCK` is not in it: it says
that the body did not stop."""


@dataclass(frozen=True)
class SilenceIn:
    key: str


@dataclass(frozen=True)
class Answered:
    key: str
    attempt: int


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    write_in_silence: perennial.DurableFunction[SilenceIn, Answered, None]
    answer: perennial.Task[SilenceIn, Answered, None]


@functools.cache
def program(mode: Mode) -> Program:
    @perennial.task('mod07_answer', execution=perennial.Execution.SHARED, timeout=STEP_TIMEOUT, retry=STEP_RETRY)
    async def answer(attempt: perennial.AsyncAttempt, value: SilenceIn) -> perennial.TaskResult[Answered]:
        await ledger.record_start_async('answer', value.key, facts_of(attempt))
        if attempt.number == 1:
            control_port = int(environment.required_variable(CONTROL_PORT_VARIABLE))
            await asyncio.to_thread(silence_own_connections, control_port, os.getpid())
        return perennial.Ok(Answered(key=value.key, attempt=attempt.number))

    @perennial.durable_function('mod07_write_in_silence', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def write_in_silence(
        ctx: perennial.AsyncWorkflowContext, value: SilenceIn
    ) -> perennial.WorkflowResult[Answered]:
        match await ctx.run_inline_step(answer, value):
            case perennial.Completed(answered):
                return perennial.Ok(answered)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(tasks=(answer,), workflows=(write_in_silence,))
    return Program(definitions=definitions, write_in_silence=write_in_silence, answer=answer)


def _worker(mode: Mode) -> perennial.Worker:
    """The liveness of the worker is the default one: a scenario worker with a beat each second gives a database call 1 s."""
    workflows = perennial.WorkflowPolicy(
        wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_limit=WAKE_UP_TIME_LIMIT,
        wake_up_time_slice=WAKE_UP_TIME_SLICE, linger=WAKE_UP_LINGER,
    )
    match mode:
        case Mode.ISOLATED:
            return perennial.Worker('mod07-isolated', isolated=perennial.IsolatedProcesses(count=1), workflows=workflows)
        case Mode.SHARED_ASYNC:
            return perennial.Worker(
                'mod07-shared-async',
                shared_async=perennial.SharedAsyncProcesses(
                    count=1, seats_per_process=2, max_drain_time=MAX_DRAIN_TIME,
                ),
                workflows=workflows,
            )
        case Mode.SHARED_THREAD:
            raise ValueError('MOD-07 runs on isolated and shared async seats')


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the worker app of `isolated` or `shared_async`."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return worker_app(program(mode).definitions, _worker(mode))
    raise AttributeError(name)
