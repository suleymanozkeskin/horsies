# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TOK-01: the fencing token across the reruns of one task.

Task `charge` fails with the declared error `ChargeBusy` on its first `FAILED_STARTS` body starts of a key and completes on
the next one. One run has `CHARGE_ATTEMPTS` attempts, so a sent run and its first rerun fail, and the rerun of that rerun
completes. Each start is recorded with its attempt, token and operation key; the start that completes applies the effect
`charge` under the fence of the operation key.

Task `settle` has one attempt. Its first body start of a key waits at the gate `tok01_settle`, which no test opens: the test
freezes the worker there. A later start applies the effect `settle` at once.

`app_<mode>` is the worker app of the isolated and shared_async modes.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import GATED_BODY_TIMEOUT, RETRY_DELAY, Mode, facts_of, mixed_worker, worker_app

CHARGE_ATTEMPTS: Final = 2
FAILED_RUNS: Final = 2
"""The sent run and its first rerun."""
FAILED_STARTS: Final = CHARGE_ATTEMPTS * FAILED_RUNS
SETTLE_GATE: Final = 'tok01_settle'
SEATS: Final = 2


class ChargeBusy(perennial.Error, code='TOK01_CHARGE_BUSY'):
    start: int


@dataclass(frozen=True)
class ChargeIn:
    ref: str


@dataclass(frozen=True)
class Charged:
    ref: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    charge: perennial.Task[ChargeIn, Charged, Any]
    settle: perennial.Task[ChargeIn, Charged, Any]


@functools.cache
def program(mode: Mode) -> Program:
    charge_retry = perennial.Retry.fixed(max_attempts=CHARGE_ATTEMPTS, delay=RETRY_DELAY, on=(ChargeBusy,))

    @perennial.task('tok01_charge', execution=mode.execution, timeout=GATED_BODY_TIMEOUT, retry=charge_retry)
    async def charge(attempt: perennial.AsyncAttempt, value: ChargeIn) -> perennial.TaskResult[Charged, ChargeBusy]:
        facts = facts_of(attempt)
        start = await ledger.record_counted_start_async('charge', value.ref, facts)
        if start <= FAILED_STARTS:
            return perennial.Err(ChargeBusy(start=start))
        await ledger.apply_effect_async('charge', value.ref, facts)
        return perennial.Ok(Charged(ref=value.ref))

    @perennial.task('tok01_settle', execution=mode.execution, timeout=GATED_BODY_TIMEOUT)
    async def settle(attempt: perennial.AsyncAttempt, value: ChargeIn) -> perennial.TaskResult[Charged]:
        facts = facts_of(attempt)
        start = await ledger.record_counted_start_async('settle', value.ref, facts)
        if start == 1:
            closed = await ledger.wait_gate_async(SETTLE_GATE)
            if closed is not None:
                raise RuntimeError(f'settle {value.ref}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('settle', value.ref, facts)
        return perennial.Ok(Charged(ref=value.ref))

    return Program(definitions=perennial.Definitions(tasks=(charge, settle)), charge=charge, settle=settle)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return worker_app(program(mode).definitions, mixed_worker(f'tok01-{mode.value}', isolated=SEATS, shared_seats=SEATS))
    raise AttributeError(name)
