# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-05: the claims desk, a durable function that is paused while it waits.

Durable `claim(ClaimIn)` starts the step `assess` (gate `assess:<label>`) and the child durable function `verify`
(its step stands at the gate `verify:<label>`), sleeps `sleep_seconds`, waits for an `Evidence` signal of its label
(`wait_first`, with a bound that only a missing signal reaches), waits for the step and the child (`wait_all`), and
runs the step `settle`. Every step and the child are started before the run is paused; `settle` is the work that a
paused run must not start.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app of that mode. The bodies end at
the first stop request; `stubborn_app_<mode>` (the same program, bodies that never look at it) serves the bug test.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast

import horsies
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

EVIDENCE_WINDOW: Final = timedelta(minutes=5)
"""The bound of the Evidence wait: far above the scenario's run time, so only a signal ends the wait."""
ISOLATED_PROCESSES: Final = 10
"""Seats of the isolated group: two gated bodies of each of three runs at once, and the wake-ups."""
SEATS_PER_SHARED_PROCESS: Final = 8


@dataclass(frozen=True)
class ClaimIn:
    label: str
    sleep_seconds: int


@dataclass(frozen=True)
class Settled:
    label: str
    evidence: str


@horsies.signal('evidence', buffer_limit=4)
@dataclass(frozen=True)
class Evidence(horsies.Signal):
    note: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    claim: horsies.DurableFunction[ClaimIn, Settled, Any]
    verify: horsies.DurableFunction[Label, Done, Any]
    assess: horsies.Task[Label, Done, Any]
    verify_step: horsies.Task[Label, Done, Any]
    settle: horsies.Task[Label, Done, Any]


@functools.cache
def program(mode: Mode, *, cooperative: bool = True) -> Program:
    execution = mode.execution
    assess = gated_task('ctl05_assess', 'assess', mode, cooperative=cooperative)
    verify_step = gated_task('ctl05_verify_step', 'verify', mode, cooperative=cooperative)
    settle = gated_task('ctl05_settle', 'settle', mode, cooperative=cooperative)

    if mode.blocking:

        @horsies.durable_function('ctl05_verify', version=1, execution=execution, deadline=None)
        def verify(ctx: horsies.WorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            match ctx.run_step(verify_step, value):
                case horsies.Completed(done):
                    return horsies.Ok(done)
                case horsies.NotCompleted() as failure:
                    return failure

        @horsies.durable_function(
            'ctl05_claim', version=1, execution=execution, deadline=None, signals=(Evidence,),
        )
        def claim(ctx: horsies.WorkflowContext, value: ClaimIn) -> horsies.WorkflowResult[Settled, Any]:
            label = Label(label=value.label)
            assessing = ctx.start_step(assess, label)
            verifying = ctx.start_child(verify, label, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
            ctx.sleep(timedelta(seconds=value.sleep_seconds))
            match ctx.wait_first(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case horsies.First(horsies.SignalReceived(payload=Evidence(note=note))):
                    pass
                case horsies.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')
            # SAFETY: `wait_all` on pending steps returns the tuple of their outcomes; the line above checks the wait result
            outcomes = cast('tuple[horsies.StepOutcome[object, object], ...]', ctx.wait_all(assessing, verifying))
            for outcome in outcomes:
                if isinstance(outcome, horsies.NotCompleted):
                    return outcome
            match ctx.run_step(settle, label):
                case horsies.Completed():
                    return horsies.Ok(Settled(label=value.label, evidence=note))
                case horsies.NotCompleted() as failure:
                    return failure

    else:

        @horsies.durable_function('ctl05_verify', version=1, execution=execution, deadline=None)
        async def verify(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            match await ctx.run_step(verify_step, value):
                case horsies.Completed(done):
                    return horsies.Ok(done)
                case horsies.NotCompleted() as failure:
                    return failure

        @horsies.durable_function(
            'ctl05_claim', version=1, execution=execution, deadline=None, signals=(Evidence,),
        )
        async def claim(ctx: horsies.AsyncWorkflowContext, value: ClaimIn) -> horsies.WorkflowResult[Settled, Any]:
            label = Label(label=value.label)
            assessing = await ctx.start_step(assess, label)
            verifying = await ctx.start_child(verify, label, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
            await ctx.sleep(timedelta(seconds=value.sleep_seconds))
            match await ctx.wait_first(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case horsies.First(horsies.SignalReceived(payload=Evidence(note=note))):
                    pass
                case horsies.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')
            for outcome in await ctx.wait_all(assessing, verifying):
                if isinstance(outcome, horsies.NotCompleted):
                    return outcome
            match await ctx.run_step(settle, label):
                case horsies.Completed():
                    return horsies.Ok(Settled(label=value.label, evidence=note))
                case horsies.NotCompleted() as failure:
                    return failure

    definitions = horsies.Definitions(tasks=(assess, verify_step, settle), workflows=(claim, verify))
    return Program(
        mode=mode, definitions=definitions, claim=claim, verify=verify, assess=assess, verify_step=verify_step,
        settle=settle,
    )


def _app(mode: Mode, *, cooperative: bool) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'ctl05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, cooperative=cooperative).definitions, worker)


def _blocking_app(mode: Mode) -> horsies.Horsies:
    from tests.e2e.scenarios.programs.common import blocking_worker_app

    worker = mixed_worker(f'ctl05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies | horsies.Horsies:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode, cooperative=True)
        if name == f'stubborn_app_{mode.value}':
            return _app(mode, cooperative=False)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)
