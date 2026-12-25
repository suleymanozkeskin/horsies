"""Scenario OBS-01, a refused version move: the durable function `obs01_refused_move` in two versions that record
different first steps, so a run that recorded the step of version 1 cannot move to version 2.

Version 1 runs `obs01_first`, waits for the signal `obs01_move_go` and completes. Version 2 runs `obs01_other` first.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import horsies
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SIGNAL_WINDOW: Final = timedelta(minutes=10)
"""Far above the scenario: only a missing signal reaches it."""


@horsies.signal('obs01_move_go', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class MoveGo(horsies.Signal):
    label: str


@dataclass(frozen=True)
class MoveIn:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    version_one: horsies.DurableFunction[MoveIn, MoveIn, Never]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @horsies.task('obs01_first', execution=execution, timeout=BODY_TIMEOUT)
    async def first(attempt: horsies.AsyncAttempt, value: MoveIn) -> horsies.TaskResult[MoveIn]:
        _ = attempt
        return horsies.Ok(value)

    @horsies.task('obs01_other', execution=execution, timeout=BODY_TIMEOUT)
    async def other(attempt: horsies.AsyncAttempt, value: MoveIn) -> horsies.TaskResult[MoveIn]:
        _ = attempt
        return horsies.Ok(value)

    async def steps_of(
        ctx: horsies.AsyncWorkflowContext, step: horsies.Task[MoveIn, MoveIn, Never], value: MoveIn
    ) -> horsies.WorkflowResult[MoveIn]:
        ran = await ctx.run_step(step, value)
        if isinstance(ran, horsies.NotCompleted):
            return ran
        match await ctx.wait_first(MoveGo.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case horsies.First(horsies.SignalReceived()):
                return horsies.Ok(value)
            case horsies.TimeReached():
                raise RuntimeError(f'obs01_refused_move {value.label}: no signal')

    @horsies.durable_function(
        'obs01_refused_move', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(MoveGo,),
        waits_on=(first,),
    )
    async def version_one(ctx: horsies.AsyncWorkflowContext, value: MoveIn) -> horsies.WorkflowResult[MoveIn]:
        return await steps_of(ctx, first, value)

    @horsies.durable_function(
        'obs01_refused_move', version=2, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(MoveGo,),
        waits_on=(other,),
    )
    async def version_two(ctx: horsies.AsyncWorkflowContext, value: MoveIn) -> horsies.WorkflowResult[MoveIn]:
        return await steps_of(ctx, other, value)

    definitions = horsies.Definitions(tasks=(first, other), workflows=(version_one, version_two))
    return Program(definitions=definitions, version_one=version_one)


def _app() -> horsies.AsyncHorsies:
    return worker_app(program().definitions, mixed_worker('obs01-refused-move', isolated=1, shared_seats=4))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
