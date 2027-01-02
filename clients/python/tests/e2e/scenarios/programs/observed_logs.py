"""Scenario OBS-01: durable runs on a live worker that writes JSON log lines to stderr.

The durable function `e13p_duty` runs the shared task `e13p_slow`, whose body sleeps past its one-second timeout. The
deadline log line names the task run, its attempt and its step in the API text form.

The durable function `e13p_held` blocks its isolated child past the wake-up time limit and the cancel grace, so the worker
kills the child. Its worker has a wake-up crash limit of 1: the run is quarantined after that one wake-up, and the log
line names the run and that wake-up.

The worker apps set `Telemetry(logs=JSON)`. `app_statement_log` also sets `Database(log_statements=True)`.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, mixed_worker
from tests.e2e.scenarios.programs.seats import build_worker

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
STEP_TIMEOUT: Final = timedelta(seconds=1)
SLOW_SLEEP: Final = timedelta(seconds=5)
HELD_TIME_LIMIT: Final = timedelta(seconds=2)
"""The wake-up time limit of the worker that serves `e13p_held`."""
HELD_TIME_SLICE: Final = timedelta(seconds=1)
HELD_LINGER: Final = timedelta(milliseconds=500)
HELD_SLEEP: Final = timedelta(minutes=2)
"""The body of `e13p_held` blocks its child for longer than the limit and the cancel grace: the worker ends it."""


@dataclass(frozen=True)
class LogIn:
    label: str


@dataclass(frozen=True)
class LogOut:
    label: str
    timed_out: bool


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    duty: perennial.DurableFunction[LogIn, LogOut, None]
    slow: perennial.Task[LogIn, LogOut, None]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @perennial.task('e13p_slow', execution=execution, timeout=STEP_TIMEOUT)
    async def slow(attempt: perennial.AsyncAttempt, value: LogIn) -> perennial.TaskResult[LogOut]:
        _ = attempt
        await asyncio.sleep(SLOW_SLEEP.total_seconds())
        return perennial.Ok(LogOut(label=value.label, timed_out=False))

    @perennial.durable_function('e13p_duty', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def duty(ctx: perennial.AsyncWorkflowContext, value: LogIn) -> perennial.WorkflowResult[LogOut]:
        match await ctx.run_step(slow, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted():
                return perennial.Ok(LogOut(label=value.label, timed_out=True))

    definitions = perennial.Definitions(tasks=(slow,), workflows=(duty,))
    return Program(definitions=definitions, duty=duty, slow=slow)


@dataclass(frozen=True)
class HeldProgram:
    definitions: perennial.Definitions
    held: perennial.DurableFunction[LogIn, LogOut, None]


@functools.cache
def held_program() -> HeldProgram:
    @perennial.durable_function(
        'e13p_held', version=1, execution=Mode.ISOLATED.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    async def held(ctx: perennial.AsyncWorkflowContext, value: LogIn) -> perennial.WorkflowResult[LogOut]:
        _ = ctx
        time.sleep(HELD_SLEEP.total_seconds())  # noqa: ASYNC251 -- the program under test blocks its child on purpose
        return perennial.Ok(LogOut(label=value.label, timed_out=False))

    return HeldProgram(definitions=perennial.Definitions(tasks=(), workflows=(held,)), held=held)


def _held_worker() -> perennial.Worker:
    return build_worker(
        'e13p-held-worker',
        isolated=1,
        shared_async=None,
        shared_thread=None,
        workflows=perennial.WorkflowPolicy(
            wake_up_crash_limit=1, wake_up_time_limit=HELD_TIME_LIMIT, wake_up_time_slice=HELD_TIME_SLICE, linger=HELD_LINGER
        ),
    )


def _app(
    definitions: perennial.Definitions, worker: perennial.Worker, *, log_statements: bool = False
) -> perennial.AsyncPerennial:
    logging.getLogger().setLevel(logging.INFO)
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(
            url=environment.required_variable(ledger.DATABASE_URL_VARIABLE), log_statements=log_statements
        ),
        worker=worker,
        telemetry=perennial.Telemetry(logs=perennial.LogFormat.JSON),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_shared_async':
            return _app(program().definitions, mixed_worker('e13p-worker', isolated=1, shared_seats=2))
        case 'app_statement_log':
            worker = mixed_worker('e13p-worker', isolated=1, shared_seats=2)
            return _app(program().definitions, worker, log_statements=True)
        case 'app_isolated':
            return _app(held_program().definitions, _held_worker())
        case _:
            raise AttributeError(name)
