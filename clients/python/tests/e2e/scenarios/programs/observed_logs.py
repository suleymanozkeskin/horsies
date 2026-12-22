"""Scenario OBS-01: durable runs on a live worker that writes JSON log lines to stderr.

The durable function `e13p_duty` runs the shared task `e13p_slow`, whose body sleeps past its one-second timeout. The
deadline log line names the task run, its attempt and its step in the API text form.

The durable function `e13p_held` blocks its isolated child past the wake-up time limit and the cancel grace, so the worker
kills the child. Its worker has a wake-up crash limit of 1: the run is quarantined after that one wake-up, and the log
line names the run and that wake-up.

The worker apps set `Telemetry(logs=JSON)`.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, mixed_worker
from tests.e2e.scenarios.programs.seats import build_worker

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
STEP_TIMEOUT: Final = timedelta(seconds=1)
SLOW_SLEEP: Final = timedelta(seconds=5)
HELD_TIME_LIMIT: Final = timedelta(seconds=2)
"""The wake-up time limit of the worker that serves `e13p_held`."""
HELD_TIME_SLICE: Final = timedelta(milliseconds=500)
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
    definitions: horsies.Definitions
    duty: horsies.DurableFunction[LogIn, LogOut, None]
    slow: horsies.Task[LogIn, LogOut, None]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @horsies.task('e13p_slow', execution=execution, timeout=STEP_TIMEOUT)
    async def slow(attempt: horsies.AsyncAttempt, value: LogIn) -> horsies.TaskResult[LogOut]:
        _ = attempt
        await asyncio.sleep(SLOW_SLEEP.total_seconds())
        return horsies.Ok(LogOut(label=value.label, timed_out=False))

    @horsies.durable_function('e13p_duty', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def duty(ctx: horsies.AsyncWorkflowContext, value: LogIn) -> horsies.WorkflowResult[LogOut]:
        match await ctx.run_step(slow, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted():
                return horsies.Ok(LogOut(label=value.label, timed_out=True))
            case other:
                raise AssertionError(f'e13p_duty step gave {other}')

    definitions = horsies.Definitions(tasks=(slow,), workflows=(duty,))
    return Program(definitions=definitions, duty=duty, slow=slow)


@dataclass(frozen=True)
class HeldProgram:
    definitions: horsies.Definitions
    held: horsies.DurableFunction[LogIn, LogOut, None]


@functools.cache
def held_program() -> HeldProgram:
    @horsies.durable_function(
        'e13p_held', version=1, execution=Mode.ISOLATED.execution, deadline=WORKFLOW_DEADLINE
    )
    async def held(ctx: horsies.AsyncWorkflowContext, value: LogIn) -> horsies.WorkflowResult[LogOut]:
        _ = ctx
        time.sleep(HELD_SLEEP.total_seconds())  # noqa: ASYNC251 -- the program under test blocks its child on purpose
        return horsies.Ok(LogOut(label=value.label, timed_out=False))

    return HeldProgram(definitions=horsies.Definitions(tasks=(), workflows=(held,)), held=held)


def _held_worker() -> horsies.Worker:
    return build_worker(
        'e13p-held-worker',
        isolated=1,
        shared_async=None,
        shared_thread=None,
        workflows=horsies.WorkflowPolicy(
            wake_up_crash_limit=1, wake_up_time_limit=HELD_TIME_LIMIT, wake_up_time_slice=HELD_TIME_SLICE, linger=HELD_LINGER
        ),
    )


def _app(definitions: horsies.Definitions, worker: horsies.Worker) -> horsies.AsyncHorsies:
    logging.getLogger().setLevel(logging.INFO)
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=worker,
        telemetry=horsies.Telemetry(logs=horsies.LogFormat.JSON),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app(program().definitions, mixed_worker('e13p-worker', isolated=1, shared_seats=2))
        case 'app_isolated':
            return _app(held_program().definitions, _held_worker())
        case _:
            raise AttributeError(name)
