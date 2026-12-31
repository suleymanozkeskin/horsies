# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-05: a rolling restart under a durable run.

Durable `onboarding_batch` runs eight task steps one after the other:
`k1`, `k2` (quick), `h-drain` (held at the gate `hold:h-drain`), `k4`, `k5` (quick), `h-long` (held at the gate
`hold:h-long`), `k7`, `k8` (quick). A quick step records its start and applies its effect. A held step does so after
its gate opens. Every step retries once on the process-loss codes, so a step that a worker shutdown ends is run again.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.rolling_restart:app_<mode>`); on
`shared_thread` the task bodies and the durable body are `def` functions on thread seats.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4
STEP_ATTEMPTS: Final = 2
"""The attempts of a step: the one that a shutdown may end, and its retry."""

QUICK_KEYS: Final = ('k1', 'k2', 'k4', 'k5', 'k7', 'k8')
DRAIN_KEY: Final = 'h-drain'
LONG_KEY: Final = 'h-long'
STEP_ORDER: Final = ('k1', 'k2', DRAIN_KEY, 'k4', 'k5', LONG_KEY, 'k7', 'k8')
"""The eight steps of the run, in the order of its code."""
HELD_KEYS: Final = (DRAIN_KEY, LONG_KEY)


def hold_gate(key: str) -> str:
    return f'hold:{key}'


@dataclass(frozen=True)
class BatchIn:
    batch_id: str


@dataclass(frozen=True)
class StepIn:
    batch_id: str
    key: str


@dataclass(frozen=True)
class StepDone:
    key: str


@dataclass(frozen=True)
class BatchDone:
    batch_id: str
    keys: tuple[str, ...]


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    onboarding_batch: perennial.DurableFunction[BatchIn, BatchDone, Any]
    quick: perennial.Task[StepIn, StepDone, Any]
    held: perennial.Task[StepIn, StepDone, Any]


def _tasks(mode: Mode) -> tuple[perennial.Task[StepIn, StepDone, Never], perennial.Task[StepIn, StepDone, Never]]:
    execution = mode.execution
    retry = perennial.Retry.fixed(max_attempts=STEP_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)
    if mode.blocking:

        @perennial.task('flt05_quick', execution=execution, timeout=BODY_TIMEOUT, retry=retry)
        def quick(attempt: perennial.Attempt, value: StepIn) -> perennial.TaskResult[StepDone]:
            ledger.record_start('quick', value.key, facts_of(attempt))
            ledger.apply_effect('quick', value.key, facts_of(attempt))
            return perennial.Ok(StepDone(key=value.key))

        @perennial.task('flt05_held', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
        def held(attempt: perennial.Attempt, value: StepIn) -> perennial.TaskResult[StepDone]:
            ledger.record_start('held', value.key, facts_of(attempt))
            closed = ledger.wait_gate(hold_gate(value.key))
            if closed is not None:
                raise RuntimeError(f'held {value.key}: the gate {closed.gate} was never opened')
            ledger.apply_effect('held', value.key, facts_of(attempt))
            return perennial.Ok(StepDone(key=value.key))

        return quick, held

    @perennial.task('flt05_quick', execution=execution, timeout=BODY_TIMEOUT, retry=retry)
    async def quick_async(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[StepDone]:
        await ledger.record_start_async('quick', value.key, facts_of(attempt))
        await ledger.apply_effect_async('quick', value.key, facts_of(attempt))
        return perennial.Ok(StepDone(key=value.key))

    @perennial.task('flt05_held', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
    async def held_async(attempt: perennial.AsyncAttempt, value: StepIn) -> perennial.TaskResult[StepDone]:
        await ledger.record_start_async('held', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(hold_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'held {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('held', value.key, facts_of(attempt))
        return perennial.Ok(StepDone(key=value.key))

    return quick_async, held_async


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    quick, held = _tasks(mode)
    task_of = {key: (held if key in HELD_KEYS else quick) for key in STEP_ORDER}

    if mode.blocking:

        @perennial.durable_function(
            'flt05_onboarding_batch',
            version=1,
            execution=execution,
            deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        )
        def onboarding_batch(ctx: perennial.WorkflowContext, value: BatchIn) -> perennial.WorkflowResult[BatchDone]:
            done: list[str] = []
            for key in STEP_ORDER:
                match ctx.run_step(task_of[key], StepIn(batch_id=value.batch_id, key=key), among=(quick, held)):
                    case perennial.Completed(step):
                        done.append(step.key)
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(BatchDone(batch_id=value.batch_id, keys=tuple(done)))

    else:

        @perennial.durable_function(
            'flt05_onboarding_batch',
            version=1,
            execution=execution,
            deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        )
        async def onboarding_batch(
            ctx: perennial.AsyncWorkflowContext, value: BatchIn
        ) -> perennial.WorkflowResult[BatchDone]:
            done: list[str] = []
            for key in STEP_ORDER:
                match await ctx.run_step(task_of[key], StepIn(batch_id=value.batch_id, key=key), among=(quick, held)):
                    case perennial.Completed(step):
                        done.append(step.key)
                    case perennial.NotCompleted() as failure:
                        return failure
            return perennial.Ok(BatchDone(batch_id=value.batch_id, keys=tuple(done)))

    definitions = perennial.Definitions(tasks=(quick, held), workflows=(onboarding_batch,))
    return Program(mode=mode, definitions=definitions, onboarding_batch=onboarding_batch, quick=quick, held=held)


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'flt05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
