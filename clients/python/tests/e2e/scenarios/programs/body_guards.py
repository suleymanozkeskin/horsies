"""Scenario VER-02, body guards: concurrent journal calls, a swallowed suspend and an undeclared step target.

- `concurrent`: the body starts `ctx.now()` and `ctx.new_id()` at the same time with `asyncio.gather` taken through a
  bound name, so the static scan sees no concurrency call; the second context call meets the in-flight latch and the
  run quarantines.
- `swallow`: the body catches the suspend token with `contextlib.suppress(BaseException)` and returns; the core sees
  a body that returned after its suspend was armed and quarantines `DURABLE_SUSPEND_SWALLOWED`.
- `undeclared`: the body calls `ctx.run_step` through a plain helper with an alias of the context, and its `other_targets`
  names another definition, so the task is not in the version's `step_definitions`; the call quarantines
  `STEP_NOT_IN_DEFINITIONS` before a step row is written.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies

import horsies.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SUSPEND_SLEEP: Final = timedelta(seconds=1)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4


@dataclass(frozen=True)
class GuardIn:
    label: str


@dataclass(frozen=True)
class GuardDone:
    label: str


async def _run_step_through_alias(
    ctx_like: horsies.AsyncWorkflowContext, task: horsies.Task[GuardIn, GuardDone, Never], value: GuardIn
) -> horsies.sets.StepOutcome[GuardDone, Never]:
    return await ctx_like.run_step(task, value)


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    concurrent: horsies.DurableFunction[GuardIn, GuardDone, Any]
    swallow: horsies.DurableFunction[GuardIn, GuardDone, Any]
    undeclared: horsies.DurableFunction[GuardIn, GuardDone, Any]
    guard_step: horsies.Task[GuardIn, GuardDone, Any]


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'body guards run on async bodies (isolated and shared_async)'
    execution = mode.execution

    @horsies.task('ver02_guard_step', execution=execution, timeout=BODY_TIMEOUT)
    async def guard_step(attempt: horsies.AsyncAttempt, value: GuardIn) -> horsies.TaskResult[GuardDone]:
        await ledger.record_start_async('guard_step', value.label, facts_of(attempt))
        await ledger.apply_effect_async('guard_step', value.label, facts_of(attempt))
        return horsies.Ok(GuardDone(label=value.label))

    @horsies.durable_function('ver02_guard_concurrent', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def concurrent(ctx: horsies.AsyncWorkflowContext, value: GuardIn) -> horsies.WorkflowResult[GuardDone]:
        gather = asyncio.gather
        await gather(ctx.now(), ctx.new_id())
        return horsies.Ok(GuardDone(label=value.label))

    @horsies.durable_function('ver02_guard_swallow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def swallow(ctx: horsies.AsyncWorkflowContext, value: GuardIn) -> horsies.WorkflowResult[GuardDone]:
        suppress = contextlib.suppress
        with suppress(BaseException):
            await ctx.sleep(SUSPEND_SLEEP)
        return horsies.Ok(GuardDone(label=value.label))

    @horsies.durable_function(
        'ver02_guard_undeclared', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, other_targets=(concurrent,)
    )
    async def undeclared(ctx: horsies.AsyncWorkflowContext, value: GuardIn) -> horsies.WorkflowResult[GuardDone]:
        ctx_alias = ctx
        match await _run_step_through_alias(ctx_alias, guard_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    definitions = horsies.Definitions(tasks=(guard_step,), workflows=(concurrent, swallow, undeclared))
    return Program(
        mode=mode, definitions=definitions, concurrent=concurrent, swallow=swallow, undeclared=undeclared,
        guard_step=guard_step,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'body-guards-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
