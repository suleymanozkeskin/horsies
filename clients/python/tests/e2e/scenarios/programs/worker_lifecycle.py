# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario WRK-02: a durable function served by every worker entry under a worker kill and a SIGTERM drain.

The durable function `run` runs two queued steps: `hold` records its start, waits at the gate `hold:<key>` and returns,
and `step` records its start and applies the effect `step` under the key. `hold` retries on the process-loss codes, so a
worker killed or drained while `hold` stands at the gate loses that attempt and completes it on the next start of the
program.

`app_<mode>` is the async worker app (the command and `app.serve()` entries); `blocking_app_<mode>` is the blocking
worker app (`Horsies.serve()`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    blocking_worker_app,
    facts_of,
    worker_app,
)

SHUTDOWN_WAIT_LIMIT: Final = timedelta(seconds=2)
"""The shutdown wait limit of the program's workers: shorter than the gate wait, so a drain ends the held attempt."""
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
HOLD_ATTEMPTS: Final = 2


@dataclass(frozen=True)
class RunIn:
    key: str


@dataclass(frozen=True)
class Done:
    key: str


def hold_gate(key: str) -> str:
    return f'hold:{key}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    run: horsies.DurableFunction[RunIn, Done, None]
    hold: horsies.Task[RunIn, Done, None]
    step: horsies.Task[RunIn, Done, None]


@functools.cache
def program(mode: Mode) -> Program:
    match mode:
        case Mode.ISOLATED | Mode.SHARED_ASYNC:
            pass
        case Mode.SHARED_THREAD:
            raise ValueError('WRK-02 runs on isolated and shared async seats')
    execution = mode.execution
    hold_retry = horsies.Retry.fixed(max_attempts=HOLD_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)

    @horsies.task('wrk02_hold', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=hold_retry)
    async def hold(attempt: horsies.AsyncAttempt, value: RunIn) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('hold', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(hold_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'hold {value.key}: the gate {closed.gate} was never opened')
        return horsies.Ok(Done(key=value.key))

    @horsies.task('wrk02_step', execution=execution, timeout=BODY_TIMEOUT)
    async def step(attempt: horsies.AsyncAttempt, value: RunIn) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('step', value.key, facts_of(attempt))
        await ledger.apply_effect_async('step', value.key, facts_of(attempt))
        return horsies.Ok(Done(key=value.key))

    @horsies.durable_function(
        'wrk02_run', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
    )
    async def run(ctx: horsies.AsyncWorkflowContext, value: RunIn) -> horsies.WorkflowResult[Done]:
        match await ctx.run_step(hold, value):
            case horsies.Completed():
                pass
            case horsies.NotCompleted() as failure:
                return failure
        match await ctx.run_step(step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    definitions = horsies.Definitions(tasks=(hold, step), workflows=(run,))
    return Program(mode=mode, definitions=definitions, run=run, hold=hold, step=step)


def _worker(mode: Mode) -> horsies.Worker:
    return horsies.Worker(
        f'wrk02-{mode.value}',
        isolated=horsies.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=horsies.SharedAsyncProcesses(
            count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME
        ),
        shared_thread=horsies.SharedThreadProcesses(
            count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME
        ),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    return worker_app(program(mode).definitions, _worker(mode))


def _blocking_app(mode: Mode) -> horsies.Horsies:
    return blocking_worker_app(program(mode).definitions, _worker(mode))


def __getattr__(name: str) -> horsies.AsyncHorsies | horsies.Horsies:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)
