"""Scenario OBS-01, a refused version move: the durable function `obs01_refused_move` in two versions that record
different first steps, so a run that recorded the step of version 1 cannot move to version 2.

Version 1 runs `obs01_first`, waits for the signal `obs01_move_go` and completes. Version 2 runs `obs01_other` first.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial

import perennial.sets
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SIGNAL_WINDOW: Final = timedelta(minutes=10)
"""Far above the scenario: only a missing signal reaches it."""


@perennial.signal('obs01_move_go', buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class MoveGo(perennial.Signal):
    label: str


@dataclass(frozen=True)
class MoveIn:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    version_one: perennial.DurableFunction[MoveIn, MoveIn, Never]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @perennial.task('obs01_first', execution=execution, timeout=BODY_TIMEOUT)
    async def first(attempt: perennial.AsyncAttempt, value: MoveIn) -> perennial.TaskResult[MoveIn]:
        _ = attempt
        return perennial.Ok(value)

    @perennial.task('obs01_other', execution=execution, timeout=BODY_TIMEOUT)
    async def other(attempt: perennial.AsyncAttempt, value: MoveIn) -> perennial.TaskResult[MoveIn]:
        _ = attempt
        return perennial.Ok(value)

    async def rest_of(
        ctx: perennial.AsyncWorkflowContext, ran: perennial.sets.StepOutcome[MoveIn, Never], value: MoveIn
    ) -> perennial.WorkflowResult[MoveIn]:
        if isinstance(ran, perennial.NotCompleted):
            return ran
        match await ctx.wait(MoveGo.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case perennial.SignalReceived():
                return perennial.Ok(value)
            case perennial.TimeReached():
                raise RuntimeError(f'obs01_refused_move {value.label}: no signal')

    @perennial.durable_function(
        'obs01_refused_move', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(MoveGo,),
    )
    async def version_one(ctx: perennial.AsyncWorkflowContext, value: MoveIn) -> perennial.WorkflowResult[MoveIn]:
        return await rest_of(ctx, await ctx.run_step(first, value), value)

    @perennial.durable_function(
        'obs01_refused_move', version=2, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(MoveGo,),
    )
    async def version_two(ctx: perennial.AsyncWorkflowContext, value: MoveIn) -> perennial.WorkflowResult[MoveIn]:
        return await rest_of(ctx, await ctx.run_step(other, value), value)

    definitions = perennial.Definitions(tasks=(first, other), workflows=(version_one, version_two))
    return Program(definitions=definitions, version_one=version_one)


def _app() -> perennial.AsyncPerennial:
    return worker_app(program().definitions, mixed_worker('obs01-refused-move', isolated=1, shared_seats=4))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
