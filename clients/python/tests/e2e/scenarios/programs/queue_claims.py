# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario QUE-01 extra tasks: claim order of a retried run, a claim ahead during child death, and a stale release.

The tasks record their starts and effects in the ledger under body names `claim_order`, `hold` and `quick`.

- `ordered_retry` fails with `RetryLater` on its first attempt after the gate `queue_claims_retry` opens.
- `ordered_ok` completes at once.
- `hold` waits at the gate `queue_claims_hold:<key>` and retries on the process-loss codes.
- `quick` completes at once.

`app_one_seat` is a worker with one isolated child and no claim ahead; `app_prefetch` has one isolated child and a
prefetch buffer of one claimed task.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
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

RETRY_GATE: Final = 'queue_claims_retry'
PREFETCH_BUFFER: Final = 1


def hold_gate(key: str) -> str:
    return f'queue_claims_hold:{key}'


class RetryLater(horsies.Error, code='QUEUE_CLAIM_RETRY_LATER'):
    key: str


@dataclass(frozen=True)
class ClaimIn:
    key: str


@dataclass(frozen=True)
class Claimed:
    key: str


@dataclass(frozen=True)
class HoldIn:
    key: str


@dataclass(frozen=True)
class Held:
    key: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    ordered_retry: horsies.Task[ClaimIn, Claimed, RetryLater]
    ordered_ok: horsies.Task[ClaimIn, Claimed, Never]
    hold: horsies.Task[HoldIn, Held, Never]
    quick: horsies.Task[ClaimIn, Claimed, Never]


@functools.cache
def program() -> Program:
    execution = horsies.Execution.ISOLATED
    retry_policy = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(RetryLater,))
    hold_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)

    @horsies.task('qc_ordered_retry', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry_policy)
    async def ordered_retry(attempt: horsies.AsyncAttempt, value: ClaimIn) -> horsies.TaskResult[Claimed, RetryLater]:
        await ledger.record_start_async('claim_order', value.key, facts_of(attempt))
        if attempt.number == 1:
            closed = await ledger.wait_gate_async(RETRY_GATE)
            if closed is not None:
                raise RuntimeError(f'ordered_retry {value.key}: the gate {closed.gate} was never opened')
            return horsies.Err(RetryLater(key=value.key))
        await ledger.apply_effect_async('claim_order', value.key, facts_of(attempt))
        return horsies.Ok(Claimed(key=value.key))

    @horsies.task('qc_ordered_ok', execution=execution, timeout=BODY_TIMEOUT)
    async def ordered_ok(attempt: horsies.AsyncAttempt, value: ClaimIn) -> horsies.TaskResult[Claimed]:
        await ledger.record_start_async('claim_order', value.key, facts_of(attempt))
        await ledger.apply_effect_async('claim_order', value.key, facts_of(attempt))
        return horsies.Ok(Claimed(key=value.key))

    @horsies.task('qc_hold', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=hold_retry)
    async def hold(attempt: horsies.AsyncAttempt, value: HoldIn) -> horsies.TaskResult[Held]:
        await ledger.record_start_async('hold', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(hold_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'hold {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('hold', value.key, facts_of(attempt))
        return horsies.Ok(Held(key=value.key))

    @horsies.task('qc_quick', execution=execution, timeout=BODY_TIMEOUT)
    async def quick(attempt: horsies.AsyncAttempt, value: ClaimIn) -> horsies.TaskResult[Claimed]:
        await ledger.record_start_async('quick', value.key, facts_of(attempt))
        await ledger.apply_effect_async('quick', value.key, facts_of(attempt))
        return horsies.Ok(Claimed(key=value.key))

    definitions = horsies.Definitions(
        tasks=(ordered_retry, ordered_ok, hold, quick), workflows=()
    )
    return Program(
        definitions=definitions, ordered_retry=ordered_retry, ordered_ok=ordered_ok, hold=hold, quick=quick
    )


def _worker(name: str, *, prefetch: bool) -> horsies.Worker:
    return horsies.Worker(
        name,
        isolated=horsies.IsolatedProcesses(count=1),
        prefetch_buffer=PREFETCH_BUFFER if prefetch else None,
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_one_seat':
            return worker_app(program().definitions, _worker('qc-one-seat', prefetch=False))
        case 'app_prefetch':
            return worker_app(program().definitions, _worker('qc-prefetch', prefetch=True))
        case _:
            raise AttributeError(name)
