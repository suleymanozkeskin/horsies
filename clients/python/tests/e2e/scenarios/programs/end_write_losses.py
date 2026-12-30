# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-11: a task whose end write meets losses of the database.

Task `write` records its start and waits at the gate of its key and its start number. Then it returns `Written`, with its
attempt number. It has two attempts and retries on the process-loss codes only. Its queue `flt11_one` has the cap 1, so a permit
that an end does not give back would stop every later run.

`app_patient` stops itself only after minutes, so an outage of some seconds ends no attempt. `app_short` has the liveness of the
scenario workers: it stops itself after `SELF_STOP_AFTER`.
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
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    facts_of,
    worker_app,
)

ATTEMPTS: Final = 2
PATIENT_SELF_STOP_AFTER: Final = timedelta(minutes=2)
ONE: Final = perennial.Queue('flt11_one', priority=50, cap=perennial.Cap.at_most(1))


def write_gate(key: str, start: int) -> str:
    return f'flt11_write:{key}:{start}'


@dataclass(frozen=True)
class WriteIn:
    key: str


@dataclass(frozen=True)
class Written:
    key: str
    attempt: int


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    write: perennial.Task[WriteIn, Written, Any]


@functools.cache
def program() -> Program:
    retry = perennial.Retry.fixed(max_attempts=ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)

    @perennial.task('flt11_write', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT, retry=retry, queue=ONE)
    async def write(attempt: perennial.AsyncAttempt, value: WriteIn) -> perennial.TaskResult[Written]:
        start = await ledger.record_counted_start_async('write', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(write_gate(value.key, start))
        if closed is not None:
            raise RuntimeError(f'write {value.key}: the gate {closed.gate} was never opened')
        return perennial.Ok(Written(key=value.key, attempt=attempt.number))

    return Program(definitions=perennial.Definitions(tasks=(write,)), write=write)


def _worker(name: str, self_stop_after: timedelta) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=1),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=self_stop_after,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_patient':
            return worker_app(program().definitions, _worker('flt11-patient', PATIENT_SELF_STOP_AFTER))
        case 'app_short':
            return worker_app(program().definitions, _worker('flt11-short', SELF_STOP_AFTER))
        case _:
            raise AttributeError(name)
