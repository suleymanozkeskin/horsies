"""Scenario QUE-01 queue wakes: a capped queue with one gated and one quick task on one worker seat.

Tasks record body starts and effects in the ledger under body names `wake_hold` and `wake_quick`. The queue
`que01_wake_queue` has a cap of one attempt.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    facts_of,
    worker_app,
)

QUEUE: Final = perennial.Queue('que01_wake_queue', priority=1, cap=perennial.Cap.at_most(1))
WAKE_GATE: Final = 'que01_wake_hold'


@dataclass(frozen=True)
class WakeIn:
    key: str


@dataclass(frozen=True)
class Woke:
    key: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    hold: perennial.Task[WakeIn, Woke, None]
    quick: perennial.Task[WakeIn, Woke, None]


@functools.cache
def program() -> Program:
    execution = perennial.Execution.ISOLATED

    @perennial.task('que01_wake_hold', execution=execution, timeout=GATED_BODY_TIMEOUT, queue=QUEUE)
    async def hold(attempt: perennial.AsyncAttempt, value: WakeIn) -> perennial.TaskResult[Woke]:
        await ledger.record_start_async('wake_hold', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(WAKE_GATE)
        if closed is not None:
            raise RuntimeError(f'wake_hold {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('wake_hold', value.key, facts_of(attempt))
        return perennial.Ok(Woke(key=value.key))

    @perennial.task('que01_wake_quick', execution=execution, timeout=BODY_TIMEOUT, queue=QUEUE)
    async def quick(attempt: perennial.AsyncAttempt, value: WakeIn) -> perennial.TaskResult[Woke]:
        await ledger.record_start_async('wake_quick', value.key, facts_of(attempt))
        await ledger.apply_effect_async('wake_quick', value.key, facts_of(attempt))
        return perennial.Ok(Woke(key=value.key))

    definitions = perennial.Definitions(tasks=(hold, quick), workflows=())
    return Program(definitions=definitions, hold=hold, quick=quick)


def _worker() -> perennial.Worker:
    return perennial.Worker(
        'que01-wake',
        isolated=perennial.IsolatedProcesses(count=1),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app() -> perennial.AsyncPerennial:
    return worker_app(program().definitions, _worker())


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_one_seat':
            return _app()
        case _:
            raise AttributeError(name)
