"""Tasks of the scenarios QUE-01 and FLT-04 about the claims of a worker: the claim order of a retried run, a claim that no
seat began, a claim that its worker lost, and an end that a worker sends late.

The tasks record their starts and effects in the ledger under body names `claim_order`, `hold`, `quick`, `quick_gated` and
`gated_retry`.

- `ordered_retry` fails with `RetryLater` on its first attempt after the gate `queue_claims_retry` opens.
- `ordered_ok` completes at once.
- `hold` waits at the gate `queue_claims_hold:<key>`, also through a database outage, and retries on the process-loss
  codes.
- `quick` completes at once.
- `quick_gated` waits at the gate `queue_claims_quick:<key>`.
- `gated_retry` fails with `RetryLater` on its first attempt and completes on its second. Each attempt waits at a gate of its
  own, `queue_claims_attempt:<key>:<number>`.

The durable function `run_quick` runs `quick` as a queued step.

The tasks run on isolated seats, the wake-ups on shared async seats. The worker apps:

- `app_one_seat`: one seat for a task and no claim ahead.
- `app_prefetch`: one seat, and one task claimed ahead of it.
- `app_prefetch_long_lease`: the same, with a claim lease that does not end during a scenario.
- `app_peer`: it recovers the work of other workers and takes none of these tasks, because it has no isolated seat. (A worker
  with a seat for a task also claims it when it does not define it, and gives it back.)

Two workers are patient: they stop themselves, and declare a silent worker dead, only after minutes. So a claim lease ends,
and a recovery pass gives the task back, while its worker lives on:

- `app_peer_patient`: the peer that takes no work.
- `app_prefetch_two_patient`: one seat, and two tasks claimed ahead of it.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_i import wait_gate_through_outages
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
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

RETRY_GATE: Final = 'queue_claims_retry'
WAKE_UP_SEATS: Final = 4
LONG_CLAIM_LEASE: Final = timedelta(minutes=10)
"""Above every bound of these scenarios: while it runs, a claimed task comes back only by the stop or the death of its
worker."""
PATIENT_SELF_STOP_AFTER: Final = timedelta(minutes=2)
"""Above the time between two full recovery passes of a worker (30 s, the default `check_interval` of
core/model/src/core/config/recovery.rs) and the claim lease together. The death span is above it."""
PATIENT_SHUTDOWN_WAIT_LIMIT: Final = timedelta(seconds=2)
"""Shorter than the gate wait of `hold`: a patient worker that stops ends the held attempt soon."""


def hold_gate(key: str) -> str:
    return f'queue_claims_hold:{key}'


def quick_gate(key: str) -> str:
    return f'queue_claims_quick:{key}'


def attempt_gate(key: str, number: int) -> str:
    return f'queue_claims_attempt:{key}:{number}'


class RetryLater(perennial.Error, code='QUEUE_CLAIM_RETRY_LATER'):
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
    definitions: perennial.Definitions
    ordered_retry: perennial.Task[ClaimIn, Claimed, RetryLater]
    ordered_ok: perennial.Task[ClaimIn, Claimed, Never]
    hold: perennial.Task[HoldIn, Held, Never]
    quick: perennial.Task[ClaimIn, Claimed, Never]
    quick_gated: perennial.Task[ClaimIn, Claimed, Never]
    gated_retry: perennial.Task[ClaimIn, Claimed, RetryLater]
    run_quick: perennial.DurableFunction[ClaimIn, Claimed, Never]


@functools.cache
def program() -> Program:
    execution = perennial.Execution.ISOLATED
    retry_policy = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(RetryLater,))
    hold_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)

    @perennial.task('qc_ordered_retry', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry_policy)
    async def ordered_retry(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[Claimed, RetryLater]:
        await ledger.record_start_async('claim_order', value.key, facts_of(attempt))
        if attempt.number == 1:
            closed = await ledger.wait_gate_async(RETRY_GATE)
            if closed is not None:
                raise RuntimeError(f'ordered_retry {value.key}: the gate {closed.gate} was never opened')
            return perennial.Err(RetryLater(key=value.key))
        await ledger.apply_effect_async('claim_order', value.key, facts_of(attempt))
        return perennial.Ok(Claimed(key=value.key))

    @perennial.task('qc_ordered_ok', execution=execution, timeout=BODY_TIMEOUT)
    async def ordered_ok(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[Claimed]:
        await ledger.record_start_async('claim_order', value.key, facts_of(attempt))
        await ledger.apply_effect_async('claim_order', value.key, facts_of(attempt))
        return perennial.Ok(Claimed(key=value.key))

    @perennial.task('qc_hold', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=hold_retry)
    async def hold(attempt: perennial.AsyncAttempt, value: HoldIn) -> perennial.TaskResult[Held]:
        await ledger.record_start_async('hold', value.key, facts_of(attempt))
        closed = await wait_gate_through_outages(hold_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'hold {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('hold', value.key, facts_of(attempt))
        return perennial.Ok(Held(key=value.key))

    @perennial.task('qc_quick', execution=execution, timeout=BODY_TIMEOUT)
    async def quick(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[Claimed]:
        await ledger.record_start_async('quick', value.key, facts_of(attempt))
        await ledger.apply_effect_async('quick', value.key, facts_of(attempt))
        return perennial.Ok(Claimed(key=value.key))

    @perennial.task('qc_quick_gated', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def quick_gated(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[Claimed]:
        await ledger.record_start_async('quick_gated', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(quick_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'quick_gated {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('quick_gated', value.key, facts_of(attempt))
        return perennial.Ok(Claimed(key=value.key))

    @perennial.task('qc_gated_retry', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry_policy)
    async def gated_retry(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[Claimed, RetryLater]:
        await ledger.record_start_async('gated_retry', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(attempt_gate(value.key, attempt.number))
        if closed is not None:
            raise RuntimeError(f'gated_retry {value.key}: the gate {closed.gate} was never opened')
        if attempt.number == 1:
            return perennial.Err(RetryLater(key=value.key))
        await ledger.apply_effect_async('gated_retry', value.key, facts_of(attempt))
        return perennial.Ok(Claimed(key=value.key))

    @perennial.durable_function('qc_run_quick', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(GATED_BODY_TIMEOUT))
    async def run_quick(ctx: perennial.AsyncWorkflowContext, value: ClaimIn) -> perennial.WorkflowResult[Claimed]:
        match await ctx.run_step(quick, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(
        tasks=(ordered_retry, ordered_ok, hold, quick, quick_gated, gated_retry), workflows=(run_quick,)
    )
    return Program(
        definitions=definitions,
        ordered_retry=ordered_retry,
        ordered_ok=ordered_ok,
        hold=hold,
        quick=quick,
        quick_gated=quick_gated,
        gated_retry=gated_retry,
        run_quick=run_quick,
    )


@functools.cache
def peer_definitions() -> perennial.Definitions:
    """The definitions of a peer that takes no work of the scenarios: a worker needs at least one definition, and a seat
    for the execution of each."""

    @perennial.task('qc_never_sent', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def never_sent(attempt: perennial.AsyncAttempt, value: ClaimIn) -> perennial.TaskResult[Claimed]:
        raise RuntimeError(f'no test sends this task: {value.key}, attempt {attempt.number}')

    return perennial.Definitions(tasks=(never_sent,), workflows=())


def _peer(name: str, *, self_stop_after: timedelta) -> perennial.Worker:
    return perennial.Worker(
        name,
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=MAX_DRAIN_TIME),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=self_stop_after,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


class TaskPlaces(Enum):
    """The places of a worker for the tasks of this program."""

    ONE_SEAT = 'ONE_SEAT'
    ONE_SEAT_AND_ONE_AHEAD = 'ONE_SEAT_AND_ONE_AHEAD'
    ONE_SEAT_AND_TWO_AHEAD = 'ONE_SEAT_AND_TWO_AHEAD'


def _worker(
    name: str,
    places: TaskPlaces,
    *,
    claim_lease: timedelta = CLAIM_LEASE,
    self_stop_after: timedelta = SELF_STOP_AFTER,
    shutdown_wait_limit: timedelta = SHUTDOWN_WAIT_LIMIT,
) -> perennial.Worker:
    match places:
        case TaskPlaces.ONE_SEAT:
            prefetch_buffer = None
        case TaskPlaces.ONE_SEAT_AND_ONE_AHEAD:
            prefetch_buffer = 1
        case TaskPlaces.ONE_SEAT_AND_TWO_AHEAD:
            prefetch_buffer = 2
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(
            count=1, seats_per_process=WAKE_UP_SEATS, max_drain_time=MAX_DRAIN_TIME
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        prefetch_buffer=prefetch_buffer,
        claim_lease=claim_lease,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=self_stop_after,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=shutdown_wait_limit,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_one_seat':
            worker = _worker('qc-one-seat', TaskPlaces.ONE_SEAT)
        case 'app_prefetch':
            worker = _worker('qc-prefetch', TaskPlaces.ONE_SEAT_AND_ONE_AHEAD)
        case 'app_prefetch_long_lease':
            worker = _worker(
                'qc-prefetch-long-lease', TaskPlaces.ONE_SEAT_AND_ONE_AHEAD, claim_lease=LONG_CLAIM_LEASE
            )
        case 'app_peer':
            return worker_app(peer_definitions(), _peer('qc-peer', self_stop_after=SELF_STOP_AFTER))
        case 'app_peer_patient':
            return worker_app(peer_definitions(), _peer('qc-peer-patient', self_stop_after=PATIENT_SELF_STOP_AFTER))
        case 'app_prefetch_two_patient':
            worker = _worker(
                'qc-prefetch-two-patient',
                TaskPlaces.ONE_SEAT_AND_TWO_AHEAD,
                self_stop_after=PATIENT_SELF_STOP_AFTER,
                shutdown_wait_limit=PATIENT_SHUTDOWN_WAIT_LIMIT,
            )
        case _:
            raise AttributeError(name)
    return worker_app(program().definitions, worker)
