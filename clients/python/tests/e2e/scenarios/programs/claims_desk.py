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

import perennial

import perennial.sets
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


@perennial.signal('evidence', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Evidence(perennial.Signal):
    note: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    claim: perennial.DurableFunction[ClaimIn, Settled, Any]
    verify: perennial.DurableFunction[Label, Done, Any]
    assess: perennial.Task[Label, Done, Any]
    verify_step: perennial.Task[Label, Done, Any]
    settle: perennial.Task[Label, Done, Any]
    idle_wait: perennial.DurableFunction[Label, Done, Any]
    watch_task: perennial.Task[Label, Done, Any]
    watch: perennial.DurableFunction[Label, Done, Any]
    inline_assess: perennial.Task[Label, Done, Any]
    inline_then_settle: perennial.DurableFunction[Label, Done, Any]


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

        @perennial.task('ctl05_inline_assess', execution=perennial.Execution.SHARED, timeout=inline_timeout)
        def inline_assess(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            ledger.record_start('inline_assess', value.label, facts_of(attempt))
            closed = ledger.wait_gate_or_stop(
                gate_name('inline_assess', value.label), lambda: cooperative and stop_requested(attempt)
            )
            match closed:
                case ledger.GateStopped():
                    return perennial.Ok(Done(stage='inline_assess', label=value.label))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'inline_assess {value.label}: the gate {closed.gate} was never opened')
                case None:
                    ledger.apply_effect('inline_assess', value.label, facts_of(attempt))
                    return perennial.Ok(Done(stage='inline_assess', label=value.label))

    else:

        @perennial.task('ctl05_inline_assess', execution=perennial.Execution.SHARED, timeout=inline_timeout)
        async def inline_assess(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('inline_assess', value.label, facts_of(attempt))
            closed = await ledger.wait_gate_or_stop_async(
                gate_name('inline_assess', value.label), lambda: cooperative and stop_requested(attempt)
            )
            match closed:
                case ledger.GateStopped():
                    return perennial.Ok(Done(stage='inline_assess', label=value.label))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'inline_assess {value.label}: the gate {closed.gate} was never opened')
                case None:
                    await ledger.apply_effect_async('inline_assess', value.label, facts_of(attempt))
                    return perennial.Ok(Done(stage='inline_assess', label=value.label))

    if mode.blocking:

        @perennial.durable_function(
            'ctl05_idle_wait', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(Evidence,),
        )
        def idle_wait(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match ctx.wait(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case perennial.SignalReceived():
                    return perennial.Ok(Done(stage='idle', label=value.label))
                case perennial.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')

        @perennial.durable_function(
            'ctl05_watch', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE, other_targets=(watch_task,),
        )
        def watch(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            sent = ctx.send(watch_task, value)
            match sent:
                case perennial.Sent(run=target):
                    pass
                case other:
                    raise AssertionError(f'watch send refused: {other!r}')
            match ctx.wait(perennial.ChangeOf.end(target), until=EVIDENCE_WINDOW):
                case perennial.Completed(value=done):
                    return perennial.Ok(done)
                case other:
                    raise AssertionError(f'watch wait ended unexpectedly: {other!r}')

        @perennial.durable_function(
            'ctl05_inline_then_settle',
            version=1,
            execution=execution,
            deadline=perennial.RunDeadline.NO_DEADLINE,
            other_targets=(inline_assess, settle),
        )
        def inline_then_settle(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match ctx.run_inline_step(inline_assess, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match ctx.run_step(settle, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function('ctl05_verify', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
        def verify(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match ctx.run_step(verify_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function(
            'ctl05_claim', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(Evidence,),
        )
        def claim(ctx: perennial.WorkflowContext, value: ClaimIn) -> perennial.WorkflowResult[Settled, Any]:
            label = Label(label=value.label)
            assessing = ctx.start_step(assess, label)
            verifying = ctx.start_child(verify, label, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
            ctx.sleep(timedelta(seconds=value.sleep_seconds))
            match ctx.wait(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case perennial.SignalReceived(payload=Evidence(note=note)):
                    pass
                case perennial.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')
            # SAFETY: `wait_all` on pending steps returns the tuple of their outcomes; the line above checks the wait result
            outcomes = cast('tuple[perennial.sets.StepOutcome[object, object], ...]', ctx.wait_all(assessing, verifying))
            for outcome in outcomes:
                if isinstance(outcome, perennial.NotCompleted):
                    return outcome
            match ctx.run_step(settle, label):
                case perennial.Completed():
                    return perennial.Ok(Settled(label=value.label, evidence=note))
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.durable_function(
            'ctl05_idle_wait', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(Evidence,),
        )
        async def idle_wait(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match await ctx.wait(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case perennial.SignalReceived():
                    return perennial.Ok(Done(stage='idle', label=value.label))
                case perennial.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')

        @perennial.durable_function(
            'ctl05_watch', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE, other_targets=(watch_task,),
        )
        async def watch(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            sent = await ctx.send(watch_task, value)
            match sent:
                case perennial.Sent(run=target):
                    pass
                case other:
                    raise AssertionError(f'watch send refused: {other!r}')
            match await ctx.wait(perennial.ChangeOf.end(target), until=EVIDENCE_WINDOW):
                case perennial.Completed(value=done):
                    return perennial.Ok(done)
                case other:
                    raise AssertionError(f'watch wait ended unexpectedly: {other!r}')

        @perennial.durable_function(
            'ctl05_inline_then_settle',
            version=1,
            execution=execution,
            deadline=perennial.RunDeadline.NO_DEADLINE,
            other_targets=(inline_assess, settle),
        )
        async def inline_then_settle(
            ctx: perennial.AsyncWorkflowContext, value: Label
        ) -> perennial.WorkflowResult[Done, Any]:
            match await ctx.run_inline_step(inline_assess, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.run_step(settle, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function('ctl05_verify', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE)
        async def verify(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match await ctx.run_step(verify_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function(
            'ctl05_claim', version=1, execution=execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(Evidence,),
        )
        async def claim(ctx: perennial.AsyncWorkflowContext, value: ClaimIn) -> perennial.WorkflowResult[Settled, Any]:
            label = Label(label=value.label)
            assessing = await ctx.start_step(assess, label)
            verifying = await ctx.start_child(verify, label, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
            await ctx.sleep(timedelta(seconds=value.sleep_seconds))
            match await ctx.wait(Evidence.arrival(match_key=value.label), until=EVIDENCE_WINDOW):
                case perennial.SignalReceived(payload=Evidence(note=note)):
                    pass
                case perennial.TimeReached():
                    raise RuntimeError(f'{value.label}: no Evidence within the bound')
            for outcome in await ctx.wait_all(assessing, verifying):
                if isinstance(outcome, perennial.NotCompleted):
                    return outcome
            match await ctx.run_step(settle, label):
                case perennial.Completed():
                    return perennial.Ok(Settled(label=value.label, evidence=note))
                case perennial.NotCompleted() as failure:
                    return failure

    definitions = perennial.Definitions(
        tasks=(assess, verify_step, settle, watch_task, inline_assess),
        workflows=(claim, verify, idle_wait, watch, inline_then_settle),
    )
    return Program(
        mode=mode, definitions=definitions, claim=claim, verify=verify, assess=assess, verify_step=verify_step,
        settle=settle, idle_wait=idle_wait, watch_task=watch_task, watch=watch,
        inline_assess=inline_assess, inline_then_settle=inline_then_settle,
    )


def _app(mode: Mode, *, cooperative: bool) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ctl05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, cooperative=cooperative).definitions, worker)


def _blocking_app(mode: Mode) -> perennial.Perennial:
    from tests.e2e.scenarios.programs.common import blocking_worker_app

    worker = mixed_worker(f'ctl05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial | perennial.Perennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode, cooperative=True)
        if name == f'stubborn_app_{mode.value}':
            return _app(mode, cooperative=False)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)
