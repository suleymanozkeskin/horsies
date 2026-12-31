"""Scenario MOD-04, the linger and the suspend: a wake-up that waits for its queued steps beside a free seat.

- `run_held_step` runs the queued step `held_step`. The step waits on its own queue `mod04_held_steps`, and its body stands at
  the gate `mod04_held_step:<run>`: a scenario holds the step at the queue (a pause) or in its body (the gate).
- `run_quick_steps` runs `QUICK_STEPS` queued steps one after the other. Each body works `QUICK_WORK`.

The worker has two seats of the mode, so a step runs beside its lingering wake-up and never asks for its seat. The worker
apps are `app_short_linger_<mode>` and `app_long_linger_<mode>`.

The workers keep the default liveness of Perennial. A statement of a worker may wait one `beat_interval` for a lock (30 s,
core/db/src/db/deadline.rs), and a silent worker is declared dead only after the death span of 185 s (core/worker/src/worker/liveness.rs:
self_stop_after 120 s + beat_interval 30 s + child kill wait 5 s + liveness_margin 30 s). Both are far above the holds and
the bounds of the scenario.
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    MAX_DRAIN_TIME,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

QUICK_STEPS: Final = 3
QUICK_WORK: Final = timedelta(milliseconds=500)
"""The work of a quick step. A step begins only after the commit that made it, and its wake-up goes straight to the wait after
that commit; so each end comes during a wait."""
SHORT_LINGER: Final = timedelta(seconds=8)
"""The time that a scenario has to lock a row while the wake-up lingers. The step body begins 0.15 to 0.25 s after its wake-up
(Python client, 16 cores, three test processes at once), and one poll of the harness is 0.2 s."""
LONG_LINGER: Final = timedelta(seconds=20)
"""Far above the time from one step end to the next, 0.7 to 0.9 s (Python client, 16 cores, three test processes at once)."""
TIME_SLICE: Final = timedelta(seconds=30)
"""A wake-up lingers only inside its time slice. The three quick steps have ended 2.2 to 2.4 s after its begin (Python client,
16 cores, three test processes at once). The slice and the longest linger stay below the wake-up time limit of 60 s
(WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT)."""
SEATS: Final = 2
"""One seat for the wake-up and one for its step."""

HELD_STEPS: Final = perennial.Queue('mod04_held_steps', priority=50)


def held_gate(run: str) -> str:
    return f'mod04_held_step:{run}'


@dataclass(frozen=True)
class RunIn:
    run: str


@dataclass(frozen=True)
class Ran:
    run: str
    steps: int


@dataclass(frozen=True)
class StepIn:
    key: str


@dataclass(frozen=True)
class Stepped:
    key: str


def quick_key(run: str, number: int) -> str:
    return f'{run}:{number}'


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    held_step: perennial.Task[StepIn, Stepped, Never]
    quick_step: perennial.Task[StepIn, Stepped, Never]
    run_held_step: perennial.DurableFunction[RunIn, Ran, Never]
    run_quick_steps: perennial.DurableFunction[RunIn, Ran, Never]


def _blocking_program(execution: perennial.Execution) -> Program:
    @perennial.task('mod04_held_step', execution=execution, timeout=GATED_BODY_TIMEOUT, queue=HELD_STEPS)
    def held_step(attempt: perennial.Attempt, value: StepIn) -> perennial.TaskResult[Stepped]:
        ledger.record_start('held_step', value.key, facts_of(attempt))
        closed = ledger.wait_gate(held_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'held_step {value.key}: the gate {closed.gate} was never opened')
        ledger.apply_effect('held_step', value.key, facts_of(attempt))
        return perennial.Ok(Stepped(key=value.key))

    @perennial.task('mod04_quick_step', execution=execution, timeout=BODY_TIMEOUT)
    def quick_step(attempt: perennial.Attempt, value: StepIn) -> perennial.TaskResult[Stepped]:
        ledger.record_start('quick_step', value.key, facts_of(attempt))
        time.sleep(QUICK_WORK.total_seconds())
        ledger.apply_effect('quick_step', value.key, facts_of(attempt))
        return perennial.Ok(Stepped(key=value.key))

    @perennial.durable_function('mod04_run_held_step', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
    def run_held_step(ctx: perennial.WorkflowContext, value: RunIn) -> perennial.WorkflowResult[Ran]:
        match ctx.run_step(held_step, StepIn(key=value.run)):
            case perennial.Completed():
                return perennial.Ok(Ran(run=value.run, steps=1))
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function('mod04_run_quick_steps', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
    def run_quick_steps(ctx: perennial.WorkflowContext, value: RunIn) -> perennial.WorkflowResult[Ran]:
        for number in range(1, QUICK_STEPS + 1):
            match ctx.run_step(quick_step, StepIn(key=quick_key(value.run, number))):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(Ran(run=value.run, steps=QUICK_STEPS))

    return Program(
        definitions=perennial.Definitions(tasks=(held_step, quick_step), workflows=(run_held_step, run_quick_steps)),
        held_step=held_step, quick_step=quick_step, run_held_step=run_held_step, run_quick_steps=run_quick_steps,
    )


def _async_program(execution: perennial.Execution) -> Program:
    @perennial.task('mod04_held_step', execution=execution, timeout=GATED_BODY_TIMEOUT, queue=HELD_STEPS)
    async def held_step(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[Stepped]:
        await ledger.record_start_async('held_step', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(held_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'held_step {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('held_step', value.key, facts_of(attempt))
        return perennial.Ok(Stepped(key=value.key))

    @perennial.task('mod04_quick_step', execution=execution, timeout=BODY_TIMEOUT)
    async def quick_step(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[Stepped]:
        await ledger.record_start_async('quick_step', value.key, facts_of(attempt))
        await asyncio.sleep(QUICK_WORK.total_seconds())
        await ledger.apply_effect_async('quick_step', value.key, facts_of(attempt))
        return perennial.Ok(Stepped(key=value.key))

    @perennial.durable_function('mod04_run_held_step', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
    async def run_held_step(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> perennial.WorkflowResult[Ran]:
        match await ctx.run_step(held_step, StepIn(key=value.run)):
            case perennial.Completed():
                return perennial.Ok(Ran(run=value.run, steps=1))
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function('mod04_run_quick_steps', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
    async def run_quick_steps(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> perennial.WorkflowResult[Ran]:
        for number in range(1, QUICK_STEPS + 1):
            match await ctx.run_step(quick_step, StepIn(key=quick_key(value.run, number))):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(Ran(run=value.run, steps=QUICK_STEPS))

    return Program(
        definitions=perennial.Definitions(tasks=(held_step, quick_step), workflows=(run_held_step, run_quick_steps)),
        held_step=held_step, quick_step=quick_step, run_held_step=run_held_step, run_quick_steps=run_quick_steps,
    )


@functools.cache
def program(mode: Mode) -> Program:
    return _blocking_program(mode.execution) if mode.blocking else _async_program(mode.execution)


def two_seat_worker(mode: Mode, linger: timedelta) -> perennial.Worker:
    """A worker with `SEATS` seats of `mode` and the default liveness."""
    name = f'mod04-two-seats-{mode.value.replace("_", "-")}'
    workflows = perennial.WorkflowPolicy(
        wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_slice=TIME_SLICE, linger=linger
    )
    match mode:
        case Mode.ISOLATED:
            return perennial.Worker(
                name, isolated=perennial.IsolatedProcesses(count=SEATS), workflows=workflows,
                shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
            )
        case Mode.SHARED_ASYNC:
            seats = perennial.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=MAX_DRAIN_TIME)
            return perennial.Worker(name, shared_async=seats, workflows=workflows, shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT)
        case Mode.SHARED_THREAD:
            seats = perennial.SharedThreadProcesses(count=1, seats_per_process=SEATS, max_drain_time=MAX_DRAIN_TIME)
            return perennial.Worker(name, shared_thread=seats, workflows=workflows, shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_short_linger_<mode>` and `app_long_linger_<mode>`: the worker apps of one mode."""
    for mode in Mode:
        for label, linger in (('short', SHORT_LINGER), ('long', LONG_LINGER)):
            if name == f'app_{label}_linger_{mode.value}':
                return worker_app(program(mode).definitions, two_seat_worker(mode, linger))
    raise AttributeError(name)
