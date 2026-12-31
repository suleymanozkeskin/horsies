# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-04: a durable batch import with six queued steps at the gate `import`.

The durable function `batch_import` starts six `import_item` steps at once and waits for all of them. Each step
records its body start, waits at the gate `import` and applies the effect `import` under its key. The step retries on
the process-loss codes, so an attempt lost with its worker retries on the next worker.

`app_<mode>` is the async worker app of the isolated and shared_async modes.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

IMPORT_GATE: Final = 'import'
BATCH_ID: Final = 'flt04-b1'
ITEMS: Final = ('i1', 'i2', 'i3', 'i4', 'i5', 'i6')
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
IMPORT_ATTEMPTS: Final = 2
ISOLATED_PROCESSES: Final = 8
"""Isolated children: six at the gate plus the durable wake-up that starts them."""
SEATS_PER_SHARED_PROCESS: Final = 8
"""Shared async seats: six steps at the gate plus the durable wake-up."""


@dataclass(frozen=True)
class BatchIn:
    batch_id: str
    items: tuple[str, ...]


@dataclass(frozen=True)
class ImportIn:
    key: str


@dataclass(frozen=True)
class Imported:
    key: str


@dataclass(frozen=True)
class Batched:
    count: int


def item_key(item: str) -> str:
    return f'{BATCH_ID}:{item}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    batch_import: perennial.DurableFunction[BatchIn, Batched, Any]
    import_item: perennial.Task[ImportIn, Imported, Any]


@functools.cache
def program(mode: Mode) -> Program:
    match mode:
        case Mode.ISOLATED | Mode.SHARED_ASYNC:
            pass
        case Mode.SHARED_THREAD:
            raise ValueError('FLT-04 runs on isolated and shared async seats')
    execution = mode.execution
    import_retry = perennial.Retry.fixed(max_attempts=IMPORT_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)

    @perennial.task('flt04_import_item', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=import_retry)
    async def import_item(attempt: perennial.AsyncAttempt, value: ImportIn) -> perennial.TaskResult[Imported]:
        await ledger.record_start_async('import', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(IMPORT_GATE)
        if closed is not None:
            raise RuntimeError(f'import {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('import', value.key, facts_of(attempt))
        return perennial.Ok(Imported(key=value.key))

    @perennial.durable_function('flt04_batch_import', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def batch_import(ctx: perennial.AsyncWorkflowContext, value: BatchIn) -> perennial.WorkflowResult[Batched]:
        pending = [await ctx.start_step(import_item, ImportIn(key=f'{value.batch_id}:{item}')) for item in value.items]
        outcomes = await ctx.wait_all_list(pending)
        for outcome in outcomes:
            if not isinstance(outcome, perennial.Completed):
                return outcome
        return perennial.Ok(Batched(count=len(value.items)))

    definitions = perennial.Definitions(tasks=(import_item,), workflows=(batch_import,))
    return Program(mode=mode, definitions=definitions, batch_import=batch_import, import_item=import_item)


def _worker(mode: Mode) -> perennial.Worker:
    name = f'flt04-{mode.value}'
    match mode:
        case Mode.ISOLATED:
            isolated = perennial.IsolatedProcesses(count=ISOLATED_PROCESSES)
            shared_async = None
        case Mode.SHARED_ASYNC:
            isolated = None
            shared_async = perennial.SharedAsyncProcesses(
                count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME
            )
        case Mode.SHARED_THREAD:
            raise ValueError('FLT-04 runs on isolated and shared async seats')
    return perennial.Worker(
        name,
        isolated=isolated,
        shared_async=shared_async,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    return worker_app(program(mode).definitions, _worker(mode))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
