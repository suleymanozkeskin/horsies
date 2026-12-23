"""Scenario VER-02, R29p: a run cancelled with LET_RUNNING_STEPS_FINISH while its wake-up crashes in its inline step.

A worker whose `wake_up_crash_limit` is 1 serves the durable function `ver02_ending_poison`. The body runs the inline
step `ver02_ending_poison_step`, which records its start, waits at the gate `ending_poison`, then kills its own child
process with SIGKILL. The test cancels the run with LET_RUNNING_STEPS_FINISH while the step waits at the gate, opens
the gate, and expects the run to end: the crash of a body that a cancel met does not count. The run end hook `ver02_ending_hook` starts only
at the final end.
"""

from __future__ import annotations

import functools
import os
import signal
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
INLINE_TIMEOUT: Final = timedelta(seconds=45)
"""The inline step's timeout: below the wake-up time limit (60 s)."""
ENDING_CRASH_LIMIT: Final = 1
"""One crash reaches the limit. It quarantines an active run, and not a run that a cancel ends."""
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4
GATE: Final = 'ending_poison'
LABEL: Final = 'ending'
FIX_VARIABLE: Final = 'HORSIES_E2E_ENDING_POISON_FIX'


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


@horsies.signal('ver02_ending_note', buffer_limit=1)
@dataclass(frozen=True)
class EndingNote(horsies.Signal):
    text: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    poison: horsies.DurableFunction[Label, Done, Any]
    poison_step: horsies.Task[Label, Done, Any]
    hook: horsies.Task[horsies.RunEndHookInput[Label, Done, Any], Done, Any]


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'R29p runs on async bodies (isolated and shared_async)'
    execution = mode.execution

    @horsies.task('ver02_ending_poison_step', execution=horsies.Execution.SHARED, timeout=INLINE_TIMEOUT)
    async def poison_step(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('ending_poison', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(GATE)
        if closed is not None:
            raise RuntimeError(f'ending_poison {value.label}: the gate {closed.gate} was never opened')
        if environment.optional_variable(FIX_VARIABLE) == '1':
            return horsies.Ok(Done(label=value.label))
        os.kill(os.getpid(), signal.SIGKILL)
        raise RuntimeError('ending_poison: the process outlived its own SIGKILL')

    @horsies.task('ver02_ending_hook', execution=execution, timeout=timedelta(seconds=60))
    async def hook(attempt: horsies.AsyncAttempt, value: horsies.RunEndHookInput[Label, Done, Any]) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('ending_hook', value.input.label, facts_of(attempt))
        await ledger.apply_effect_async('ending_hook', value.input.label, facts_of(attempt))
        return horsies.Ok(Done(label=value.input.label))

    @horsies.durable_function(
        'ver02_ending_poison', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        end_hooks=(horsies.EndHook.task(hook),), signals=(EndingNote,),
    )
    async def poison(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        match await ctx.run_inline_step(poison_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    definitions = horsies.Definitions(tasks=(poison_step, hook), workflows=(poison,))
    return Program(mode=mode, definitions=definitions, poison=poison, poison_step=poison_step, hook=hook)


def _worker(mode: Mode) -> horsies.Worker:
    return horsies.Worker(
        f'ending-poison-{mode.value}',
        isolated=horsies.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=ENDING_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    return worker_app(program(mode).definitions, _worker(mode))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
