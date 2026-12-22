"""Scenario OBS-01: a durable run on a live worker that writes JSON log lines to stderr.

The durable function `e13p_duty` runs the shared task `e13p_slow`, whose body sleeps past its one-second timeout. The
deadline log line names the task run and its attempt in the API text form. The worker app sets `Telemetry(logs=JSON)`.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, mixed_worker

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
STEP_TIMEOUT: Final = timedelta(seconds=1)
SLOW_SLEEP: Final = timedelta(seconds=5)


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


def _app() -> horsies.AsyncHorsies:
    logging.getLogger().setLevel(logging.INFO)
    created = horsies.AsyncHorsies.create(
        program().definitions,
        database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=mixed_worker('e13p-worker', isolated=1, shared_seats=2),
        telemetry=horsies.Telemetry(logs=horsies.LogFormat.JSON),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
