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

import horsies.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name, gated_task, stop_requested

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


@horsies.signal('evidence', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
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
    idle_wait: horsies.DurableFunction[Label, Done, Any]
    watch_task: horsies.Task[Label, Done, Any]
    watch: horsies.DurableFunction[Label, Done, Any]
    inline_assess: horsies.Task[Label, Done, Any]
    inline_then_settle: horsies.DurableFunction[Label, Done, Any]


@functools.cache
def program(mode: Mode, *, cooperative: bool = True) -> Program:
    execution = mode.execution
    assess = gated_task('ctl05_assess', 'assess', mode, cooperative=cooperative)
    verify_step = gated_task('ctl05_verify_step', 'verify', mode, cooperative=cooperative)
    settle = gated_task('ctl05_settle', 'settle', mode, cooperative=cooperative)
    watch_task = gated_task('ctl05_watch_task', 'watch_task', mode, cooperative=cooperative)
    inline_timeout = timedelta(seconds=30)
    # An isolated task never runs inline (check code INLINE_STEP_ISOLATION_REFUSED); a shared task runs inline
    # on the wake-up seat of every mode.

    if mode.blocking:

        @horsies.task('ctl05_inline_assess', execution=horsies.Execution.SHARED, timeout=inline_timeout)
        def inline_assess(attempt: horsies.Attempt, value: Label) -> horsies.TaskResult[Done]:
            ledger.record_start('inline_assess', value.label, facts_of(attempt))
            closed = ledger.wait_gate_or_stop(
                gate_name('inline_assess', value.label), lambda: cooperative and stop_requested(attempt)
            )
            match closed:
                case ledger.GateStopped():
                    return horsies.Ok(Done(stage='inline_assess', label=value.label))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'inline_assess {value.label}: the gate {closed.gate} was never opened')
                case None:
                    ledger.apply_effect('inline_assess', value.label, facts_of(attempt))
                    return horsies.Ok(Done(stage='inline_assess', label=value.label))

    else:

        @horsies.task('ctl05_inline_assess', execution=horsies.Execution.SHARED, timeout=inline_timeout)
        async def inline_assess(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
            await ledger.record_start_async('inline_assess', value.label, facts_of(attempt))
            closed = await ledger.wait_gate_or_stop_async(
                gate_name('inline_assess', value.label), lambda: cooperative and stop_requested(attempt)
            )
            match closed:
                case ledger.GateStopped():
                    return horsies.Ok(Done(stage='inline_assess', label=value.label))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'inline_assess {value.label}: the gate {closed.gate} was never opened')
                case None:
                    await ledger.apply_effect_async('inline_assess', value.label, facts_of(attempt))
                    return horsies.Ok(Done(stage='inline_assess', label=value.label))

    if mode.blocking:

        @horsies.durable_function(
            'ctl05_idle_wait', version=1, execution=execution, deadline=None, signals=(Evidence,),
        )
        def idle_wait(ctx: horsies.WorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            match ctx.wait_first(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case horsies.First():
                    return horsies.Ok(Done(stage='idle', label=value.label))
                case horsies.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')

        @horsies.durable_function(
            'ctl05_watch', version=1, execution=execution, deadline=None, other_targets=(watch_task,),
        )
        def watch(ctx: horsies.WorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            sent = ctx.send(watch_task, value)
            match sent:
                case horsies.Sent(run=target):
                    pass
                case other:
                    raise AssertionError(f'watch send refused: {other!r}')
            match ctx.wait_first(horsies.ChangeOf.end(target), until=EVIDENCE_WINDOW):
                case horsies.First(value=horsies.Completed(value=done)):
                    return horsies.Ok(done)
                case other:
                    raise AssertionError(f'watch wait ended unexpectedly: {other!r}')

        @horsies.durable_function(
            'ctl05_inline_then_settle',
            version=1,
            execution=execution,
            deadline=None,
            other_targets=(inline_assess, settle),
        )
        def inline_then_settle(ctx: horsies.WorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            match ctx.run_inline_step(inline_assess, value):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
            match ctx.run_step(settle, value):
                case horsies.Completed(done):
                    return horsies.Ok(done)
                case horsies.NotCompleted() as failure:
                    return failure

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
            outcomes = cast('tuple[horsies.sets.StepOutcome[object, object], ...]', ctx.wait_all(assessing, verifying))
            for outcome in outcomes:
                if isinstance(outcome, horsies.NotCompleted):
                    return outcome
            match ctx.run_step(settle, label):
                case horsies.Completed():
                    return horsies.Ok(Settled(label=value.label, evidence=note))
                case horsies.NotCompleted() as failure:
                    return failure

    else:

        @horsies.durable_function(
            'ctl05_idle_wait', version=1, execution=execution, deadline=None, signals=(Evidence,),
        )
        async def idle_wait(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            match await ctx.wait_first(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case horsies.First():
                    return horsies.Ok(Done(stage='idle', label=value.label))
                case horsies.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')

        @horsies.durable_function(
            'ctl05_watch', version=1, execution=execution, deadline=None, other_targets=(watch_task,),
        )
        async def watch(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done, Any]:
            sent = await ctx.send(watch_task, value)
            match sent:
                case horsies.Sent(run=target):
                    pass
                case other:
                    raise AssertionError(f'watch send refused: {other!r}')
            match await ctx.wait_first(horsies.ChangeOf.end(target), until=EVIDENCE_WINDOW):
                case horsies.First(value=horsies.Completed(value=done)):
                    return horsies.Ok(done)
                case other:
                    raise AssertionError(f'watch wait ended unexpectedly: {other!r}')

        @horsies.durable_function(
            'ctl05_inline_then_settle',
            version=1,
            execution=execution,
            deadline=None,
            other_targets=(inline_assess, settle),
        )
        async def inline_then_settle(
            ctx: horsies.AsyncWorkflowContext, value: Label
        ) -> horsies.WorkflowResult[Done, Any]:
            match await ctx.run_inline_step(inline_assess, value):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
            match await ctx.run_step(settle, value):
                case horsies.Completed(done):
                    return horsies.Ok(done)
                case horsies.NotCompleted() as failure:
                    return failure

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

    definitions = horsies.Definitions(
        tasks=(assess, verify_step, settle, watch_task, inline_assess),
        workflows=(claim, verify, idle_wait, watch, inline_then_settle),
    )
    return Program(
        mode=mode, definitions=definitions, claim=claim, verify=verify, assess=assess, verify_step=verify_step,
        settle=settle, idle_wait=idle_wait, watch_task=watch_task, watch=watch,
        inline_assess=inline_assess, inline_then_settle=inline_then_settle,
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
