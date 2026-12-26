# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-03: a pricing engine in three versions, and a family that starts it as a child.

Durable `price_run`, three versions (the code of a version never changes; a deploy adds versions):
- version 1: step `quote`, wait for `Go`, step `finalize`;
- version 2: the same journal up to the wait, then `finalize` and a new step `audit`;
- version 3: another first step (`screen`), then `quote`, the wait and `finalize`.
Every version answers `Priced(label, code_version)`, with the version of the code that ended the run.
Durable `price_family` (version 1) waits for `Begin`, then runs `price_run` as a child and answers the child's `Priced`.
A child starts on the version that its parent's code calls: the family of a build calls the newest version that the
build registers.

`program(mode, versions)` builds the definitions of a worker that registers the versions `versions`. The worker reads
them from the environment variable `HORSIES_E2E_VER03_VERSIONS` (`1`, `1,2`, `1,2,3`) when its module loads.
`app_<mode>` is the worker app (shared_async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

VERSIONS_VARIABLE: Final = 'HORSIES_E2E_VER03_VERSIONS'
ALL_VERSIONS: Final = (1, 2, 3)
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
GO_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the wait: far above the scenario; only a missing signal reaches it."""
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 6


@horsies.signal('ver03_go', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(horsies.Signal):
    by: str


@horsies.signal('ver03_begin', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Begin(horsies.Signal):
    by: str


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Step:
    label: str
    step: str


@dataclass(frozen=True)
class Priced:
    label: str
    code_version: int


@dataclass(frozen=True)
class Program:
    mode: Mode
    versions: tuple[int, ...]
    definitions: horsies.Definitions
    price_runs: dict[int, horsies.DurableFunction[Label, Priced, Any]]
    price_family: horsies.DurableFunction[Label, Priced, Any]
    tasks: dict[str, Any]  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key


def _step_task(name: str, effect: str, execution: horsies.Execution) -> horsies.Task[Label, Step, Never]:
    @horsies.task(name, execution=execution, timeout=BODY_TIMEOUT)
    async def body(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Step]:
        await ledger.record_start_async(effect, value.label, facts_of(attempt))
        await ledger.apply_effect_async(effect, value.label, facts_of(attempt))
        return horsies.Ok(Step(label=value.label, step=effect))

    return body


@functools.cache
def program(mode: Mode, versions: tuple[int, ...]) -> Program:
    assert not mode.blocking, 'VER-03 runs on async bodies'
    assert versions == tuple(sorted(set(versions))) and set(versions) <= set(ALL_VERSIONS), versions
    execution = mode.execution
    tasks = {effect: _step_task(f'ver03_{effect}', effect, execution) for effect in ('quote', 'finalize', 'audit', 'screen')}
    quote, finalize, audit, screen = tasks['quote'], tasks['finalize'], tasks['audit'], tasks['screen']
    async def await_go(ctx: horsies.AsyncWorkflowContext, value: Label) -> None:
        match await ctx.wait(Go.arrival(match_key=value.label), until=GO_WINDOW):
            case horsies.SignalReceived():
                return
            case horsies.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')

    price_runs: dict[int, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    if 1 in versions:

        @horsies.durable_function('ver03_price_run', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Go,))
        async def price_run_1(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Priced]:
            match await ctx.run_step(quote, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    pass
            await await_go(ctx, value)
            match await ctx.run_step(finalize, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    return horsies.Ok(Priced(label=value.label, code_version=1))

        price_runs[1] = price_run_1
    if 2 in versions:

        @horsies.durable_function('ver03_price_run', version=2, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Go,))
        async def price_run_2(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Priced]:
            match await ctx.run_step(quote, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    pass
            await await_go(ctx, value)
            match await ctx.run_step(finalize, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    pass
            match await ctx.run_step(audit, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    return horsies.Ok(Priced(label=value.label, code_version=2))

        price_runs[2] = price_run_2
    if 3 in versions:

        @horsies.durable_function('ver03_price_run', version=3, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Go,))
        async def price_run_3(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Priced]:
            match await ctx.run_step(screen, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    pass
            match await ctx.run_step(quote, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    pass
            await await_go(ctx, value)
            match await ctx.run_step(finalize, value):
                case horsies.NotCompleted() as failure:
                    return failure
                case horsies.Completed():
                    return horsies.Ok(Priced(label=value.label, code_version=3))

        price_runs[3] = price_run_3
    assert price_runs, 'every worker of VER-03 registers at least version 1'
    child_definition = price_runs[max(price_runs)]

    @horsies.durable_function(
        'ver03_price_family', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Begin,)
    )
    async def price_family(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Priced]:
        match await ctx.wait(Begin.arrival(match_key=value.label), until=GO_WINDOW):
            case horsies.SignalReceived():
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'{value.label}: no Begin within the window')
        match await ctx.run_child(child_definition, Label(label=f'{value.label}-child')):
            case horsies.Completed(priced):
                return horsies.Ok(priced)
            case horsies.NotCompleted() as failure:
                return failure
            case other:
                raise AssertionError(f'unexpected child outcome: {other!r}')

    definitions = horsies.Definitions(
        tasks=tuple(tasks.values()), workflows=(*price_runs.values(), price_family)
    )
    return Program(
        mode=mode, versions=versions, definitions=definitions, price_runs=price_runs, price_family=price_family,
        tasks=tasks,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    versions = tuple(int(v) for v in environment.required_variable(VERSIONS_VARIABLE).split(','))
    worker = mixed_worker(f'ver03-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, versions).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode, of the versions that the environment names."""
    for mode in (Mode.SHARED_ASYNC,):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
