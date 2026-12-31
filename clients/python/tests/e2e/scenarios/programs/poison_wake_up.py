# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-06: a poison wake-up and its neighbour.

Durable `poison` runs one inline step `kill_self`: the body records its start and then kills its own process with
SIGKILL, so every wake-up of the run ends in a process death. Durable `neighbour` runs the inline step `hold_inline`
(it records its start, waits at the gate `neighbour`, applies its effect; the body runs it again when a process loss ended
it) and then the queued step `finish`. Both
durable functions run their wake-ups on the seat kind of the mode; on the shared modes they share one child process.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.poison_wake_up:app_<mode>`).
"""

from __future__ import annotations

import functools
import os
import signal
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
INLINE_HOLD_TIMEOUT: Final = timedelta(seconds=50)
"""The timeout of the inline step that waits at a gate: `perennial check` needs it below the wake-up time limit (60 s)."""
INLINE_TIMEOUT: Final = timedelta(seconds=30)
"""The timeout of the inline step that kills its process: below the wake-up time limit, as `perennial check` needs."""
POISON_TRIES: Final = 8
"""How often the poison body runs its inline step again after the step failed: above the crash limit, so the limit and not the body ends the run."""
NEIGHBOUR_TRIES: Final = 4
"""How often the neighbour runs its inline step again after a process loss ended it: above the one loss that the poison
run's first wake-up causes in a shared child."""
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4
NEIGHBOUR_GATE: Final = 'neighbour'
POISON_LABEL: Final = 'poison'
NEIGHBOUR_LABEL: Final = 'neighbour'


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    poison: perennial.DurableFunction[Label, Done, Any]
    neighbour: perennial.DurableFunction[Label, Done, Any]
    kill_self: perennial.Task[Label, Done, Any]
    hold_inline: perennial.Task[Label, Done, Any]
    finish: perennial.Task[Label, Done, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution

    if mode.blocking:

        @perennial.task('flt06_kill_self', execution=perennial.Execution.SHARED, timeout=INLINE_TIMEOUT)
        def kill_self(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            ledger.record_start('poison', value.label, facts_of(attempt))
            os.kill(os.getpid(), signal.SIGKILL)
            raise RuntimeError('kill_self: the process outlived its own SIGKILL')

        @perennial.task('flt06_hold_inline', execution=perennial.Execution.SHARED, timeout=INLINE_HOLD_TIMEOUT)
        def hold_inline(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            ledger.record_start('neighbour', value.label, facts_of(attempt))
            closed = ledger.wait_gate(NEIGHBOUR_GATE)
            if closed is not None:
                raise RuntimeError(f'hold_inline {value.label}: the gate {closed.gate} was never opened')
            ledger.apply_effect('neighbour', value.label, facts_of(attempt))
            return perennial.Ok(Done(label=value.label))

        @perennial.task('flt06_finish', execution=execution, timeout=BODY_TIMEOUT)
        def finish(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            ledger.record_start('finish', value.label, facts_of(attempt))
            ledger.apply_effect('finish', value.label, facts_of(attempt))
            return perennial.Ok(Done(label=value.label))

        @perennial.durable_function('flt06_poison', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def poison(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
            failure: Any = None
            for _ in range(POISON_TRIES):
                match ctx.run_inline_step(kill_self, value):
                    case perennial.Completed(done):
                        return perennial.Ok(done)
                    case perennial.NotCompleted() as failed:
                        failure = failed
            return failure

        @perennial.durable_function('flt06_neighbour', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def neighbour(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
            held: Any = None
            for _ in range(NEIGHBOUR_TRIES):
                match ctx.run_inline_step(hold_inline, value):
                    case perennial.Completed() as completed:
                        held = completed
                        break
                    case perennial.NotCompleted() as lost:
                        held = lost
            if not isinstance(held, perennial.Completed):
                return held
            match ctx.run_step(finish, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.task('flt06_kill_self', execution=perennial.Execution.SHARED, timeout=INLINE_TIMEOUT)
        async def kill_self(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('poison', value.label, facts_of(attempt))
            os.kill(os.getpid(), signal.SIGKILL)
            raise RuntimeError('kill_self: the process outlived its own SIGKILL')

        @perennial.task('flt06_hold_inline', execution=perennial.Execution.SHARED, timeout=INLINE_HOLD_TIMEOUT)
        async def hold_inline(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('neighbour', value.label, facts_of(attempt))
            closed = await ledger.wait_gate_async(NEIGHBOUR_GATE)
            if closed is not None:
                raise RuntimeError(f'hold_inline {value.label}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async('neighbour', value.label, facts_of(attempt))
            return perennial.Ok(Done(label=value.label))

        @perennial.task('flt06_finish', execution=execution, timeout=BODY_TIMEOUT)
        async def finish(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('finish', value.label, facts_of(attempt))
            await ledger.apply_effect_async('finish', value.label, facts_of(attempt))
            return perennial.Ok(Done(label=value.label))

        @perennial.durable_function('flt06_poison', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def poison(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
            failure: Any = None
            for _ in range(POISON_TRIES):
                match await ctx.run_inline_step(kill_self, value):
                    case perennial.Completed(done):
                        return perennial.Ok(done)
                    case perennial.NotCompleted() as failed:
                        failure = failed
            return failure

        @perennial.durable_function('flt06_neighbour', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def neighbour(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
            held: Any = None
            for _ in range(NEIGHBOUR_TRIES):
                match await ctx.run_inline_step(hold_inline, value):
                    case perennial.Completed() as completed:
                        held = completed
                        break
                    case perennial.NotCompleted() as lost:
                        held = lost
            if not isinstance(held, perennial.Completed):
                return held
            match await ctx.run_step(finish, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

    definitions = perennial.Definitions(tasks=(kill_self, hold_inline, finish), workflows=(poison, neighbour))
    return Program(
        mode=mode, definitions=definitions, poison=poison, neighbour=neighbour, kill_self=kill_self,
        hold_inline=hold_inline, finish=finish,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'flt06-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
