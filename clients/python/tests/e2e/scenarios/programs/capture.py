# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario TSK-01: payment capture.

Task `capture` retries by `Retry.exponential` (4 attempts, base 1 s, no jitter) on the declared error `GatewayBusy`.
Each attempt reads its fencing token twice, writes the output chunks `attempt <n> step <k>` (k = 1, 2), reads the value
that an earlier attempt published, publishes `PROGRESS` as `<n><<value read, or none>`, and then ends by its case:
- `recovers`: `GatewayBusy` on attempts 1 and 2, completes on attempt 3;
- `exhausts`: `GatewayBusy` on every attempt;
- `not_listed`: the declared error `CardDeclined`, which the retry policy does not list;
- `blocked`: the task `capture_wide` (base delay 4 s): `GatewayBusy` on every attempt, sent with
  `EveryAttempt(3 s)`: its first retry would be scheduled after the deadline, so it is refused;
- `outlives`: sleeps `OUTLIVES_FOR`, sent with `FirstAttempt(5 s)`: the deadline limits the start only.
Tasks `capture_jitter` (base 2 s, 50 % jitter), `capture_capped` (base 1 s, maximum delay 2 s, 5 attempts) and
`capture_capped_jitter` (the same maximum with 50 % jitter, 6 attempts) run the same body with their own retry policy. Task `stream` writes output chunk 1, waits at the gate `tsk01_stream`, writes
chunk 2 and completes.
Task `hold` waits at the gate `tsk01_hold` (a run that stays open). Task `slow_hold` and task `late_capture` share the
queue `tsk01_capped` (`Cap.at_most(1)`): `slow_hold` takes the only place for `SLOW_FOR`, so `late_capture`, sent with
`FirstAttempt(1 s)`, cannot begin in time.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.capture:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

RETRY_ATTEMPTS: Final = 4
RETRY_BASE: Final = timedelta(seconds=1)
RETRY_MAX_DELAY: Final = timedelta(seconds=10)
RECOVERS_ON: Final = 3
WIDE_RETRY_BASE: Final = timedelta(seconds=4)
"""The base delay of `capture_wide`: its first retry is scheduled 4 s after attempt 1 ended."""
EVERY_ATTEMPT_START_BY: Final = timedelta(seconds=3)
"""Attempt 1 of `capture_wide` begins at once; its retry would be scheduled at `WIDE_RETRY_BASE` from the due time or
later, which is after this deadline, so the retry is refused. (A retry of `capture` that is due before a deadline is
claimed at the next claim poll, up to `CLAIM_POLL_INTERVAL` of 5 s later, so a deadline that blocks a later attempt of
`capture` would depend on that poll.)"""
FIRST_ATTEMPT_START_BY: Final = timedelta(seconds=1)
OUTLIVES_START_BY: Final = timedelta(seconds=5)
"""`outlives`: its attempt has time to wait for one of the few seats, and its body lasts longer than this deadline."""
OUTLIVES_FOR: Final = timedelta(seconds=6)
SLOW_FOR: Final = timedelta(seconds=3)
BODY_TIMEOUT_LONG: Final = timedelta(seconds=30)
JITTER_RETRY_BASE: Final = timedelta(seconds=2)
JITTER_PERCENT: Final = 50
CAPPED_ATTEMPTS: Final = 5
CAPPED_MAX_DELAY: Final = timedelta(seconds=2)
CAPPED_JITTER_ATTEMPTS: Final = 6
"""With `RETRY_BASE` 1 s the delays without a maximum would be 1, 2, 4 and 8 s: the last two are above it."""
HOLD_GATE: Final = 'tsk01_hold'
STREAM_GATE: Final = 'tsk01_stream'
CAPPED: Final = perennial.Queue('tsk01_capped', priority=50, cap=perennial.Cap.at_most(1))
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4

PROGRESS: Final = perennial.PublishedValue('tsk01_progress', str)


class GatewayBusy(perennial.Error, code='TSK01_GATEWAY_BUSY'):
    attempt: int


class CardDeclined(perennial.Error, code='TSK01_CARD_DECLINED'):
    attempt: int


type CaptureError = GatewayBusy | CardDeclined


@dataclass(frozen=True)
class CaptureIn:
    ref: str
    case: str


@dataclass(frozen=True)
class Captured:
    ref: str
    attempt: int


@dataclass(frozen=True)
class HoldIn:
    ref: str


@dataclass(frozen=True)
class Held:
    ref: str


def progress_text(attempt: int, earlier: str) -> str:
    """The published value of attempt `attempt` that read `earlier` (the text of the earlier value, or `none`)."""
    return f'{attempt}<{earlier}'


def chunk_text(attempt: int, step: int) -> bytes:
    return f'attempt {attempt} step {step}'.encode()


def ending(value: CaptureIn, attempt: int) -> CaptureError | None:
    """The declared error that the case ends attempt `attempt` with, or None when the attempt completes."""
    match value.case:
        case 'recovers':
            return GatewayBusy(attempt=attempt) if attempt < RECOVERS_ON else None
        case 'exhausts' | 'blocked':
            return GatewayBusy(attempt=attempt)
        case 'not_listed':
            return CardDeclined(attempt=attempt)
        case 'outlives':
            return None
        case unknown:
            raise AssertionError(f'no such case {unknown}')


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    capture: perennial.Task[CaptureIn, Captured, Any]
    capture_wide: perennial.Task[CaptureIn, Captured, Any]
    hold: perennial.Task[HoldIn, Held, Any]
    slow_hold: perennial.Task[HoldIn, Held, Any]
    late_capture: perennial.Task[HoldIn, Held, Any]
    capture_jitter: perennial.Task[CaptureIn, Captured, Any]
    capture_capped: perennial.Task[CaptureIn, Captured, Any]
    stream: perennial.Task[HoldIn, Held, Any]
    capture_capped_jitter: perennial.Task[CaptureIn, Captured, Any]


def _make_capture_blocking(name: str, policy: perennial.Retry, execution: perennial.Execution) -> perennial.Task[CaptureIn, Captured, CaptureError]:
    @perennial.task(name, execution=execution, timeout=BODY_TIMEOUT_LONG, retry=policy, published=(PROGRESS,))
    def capture(attempt: perennial.Attempt, value: CaptureIn) -> perennial.TaskResult[Captured, CaptureError]:
        facts = facts_of(attempt)
        first, second = attempt.fencing_token, attempt.fencing_token
        if first != second:
            raise RuntimeError(f'two reads of the fencing token in one attempt: {first}, {second}')
        ledger.record_start('capture', value.ref, facts)
        for step in (1, 2):
            attempt.output.write(chunk_text(attempt.number, step))
        match attempt.read_published(PROGRESS):
            case perennial.Published(earlier):
                earlier_text = str(earlier)
            case _:
                earlier_text = 'none'
        attempt.publish(PROGRESS, progress_text(attempt.number, earlier_text))
        if value.case == 'outlives':
            time.sleep(OUTLIVES_FOR.total_seconds())
        failure = ending(value, attempt.number)
        if failure is not None:
            return perennial.Err(failure)
        ledger.apply_effect('capture', value.ref, facts)
        return perennial.Ok(Captured(ref=value.ref, attempt=attempt.number))

    return capture


def _make_capture_async(name: str, policy: perennial.Retry, execution: perennial.Execution) -> perennial.Task[CaptureIn, Captured, CaptureError]:
    @perennial.task(name, execution=execution, timeout=BODY_TIMEOUT_LONG, retry=policy, published=(PROGRESS,))
    async def capture(attempt: perennial.AsyncAttempt, value: CaptureIn) -> perennial.TaskResult[Captured, CaptureError]:
        facts = facts_of(attempt)
        first, second = attempt.fencing_token, attempt.fencing_token
        if first != second:
            raise RuntimeError(f'two reads of the fencing token in one attempt: {first}, {second}')
        await ledger.record_start_async('capture', value.ref, facts)
        for step in (1, 2):
            await attempt.output.write(chunk_text(attempt.number, step))
        match await attempt.read_published(PROGRESS):
            case perennial.Published(earlier):
                earlier_text = str(earlier)
            case _:
                earlier_text = 'none'
        await attempt.publish(PROGRESS, progress_text(attempt.number, earlier_text))
        if value.case == 'outlives':
            await asyncio.sleep(OUTLIVES_FOR.total_seconds())
        failure = ending(value, attempt.number)
        if failure is not None:
            return perennial.Err(failure)
        await ledger.apply_effect_async('capture', value.ref, facts)
        return perennial.Ok(Captured(ref=value.ref, attempt=attempt.number))

    return capture


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    retry = perennial.Retry.exponential(
        max_attempts=RETRY_ATTEMPTS, base=RETRY_BASE, max_delay=RETRY_MAX_DELAY, jitter_pct=0, on=(GatewayBusy,)
    )
    wide_retry = perennial.Retry.exponential(
        max_attempts=RETRY_ATTEMPTS, base=WIDE_RETRY_BASE, max_delay=RETRY_MAX_DELAY, jitter_pct=0, on=(GatewayBusy,)
    )
    jitter_retry = perennial.Retry.exponential(
        max_attempts=RETRY_ATTEMPTS, base=JITTER_RETRY_BASE, max_delay=RETRY_MAX_DELAY, jitter_pct=JITTER_PERCENT,
        on=(GatewayBusy,),
    )
    capped_retry = perennial.Retry.exponential(
        max_attempts=CAPPED_ATTEMPTS, base=RETRY_BASE, max_delay=CAPPED_MAX_DELAY, jitter_pct=0, on=(GatewayBusy,)
    )
    capped_jitter_retry = perennial.Retry.exponential(
        max_attempts=CAPPED_JITTER_ATTEMPTS, base=RETRY_BASE, max_delay=CAPPED_MAX_DELAY, jitter_pct=JITTER_PERCENT,
        on=(GatewayBusy,),
    )
    if mode.blocking:
        capture_capped_jitter = _make_capture_blocking('tsk01_capture_capped_jitter', capped_jitter_retry, execution)
        capture = _make_capture_blocking('tsk01_capture', retry, execution)
        capture_jitter = _make_capture_blocking('tsk01_capture_jitter', jitter_retry, execution)
        capture_capped = _make_capture_blocking('tsk01_capture_capped', capped_retry, execution)

        @perennial.task('tsk01_stream', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def stream(attempt: perennial.Attempt, value: HoldIn) -> perennial.TaskResult[Held]:
            attempt.output.write(chunk_text(attempt.number, 1))
            ledger.record_start('stream', value.ref, facts_of(attempt))
            closed = ledger.wait_gate(STREAM_GATE)
            if closed is not None:
                raise RuntimeError(f'stream {value.ref}: the gate {closed.gate} was never opened')
            attempt.output.write(chunk_text(attempt.number, 2))
            return perennial.Ok(Held(ref=value.ref))
        capture_wide = _make_capture_blocking('tsk01_capture_wide', wide_retry, execution)

        @perennial.task('tsk01_hold', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def hold(attempt: perennial.Attempt, value: HoldIn) -> perennial.TaskResult[Held]:
            ledger.record_start('hold', value.ref, facts_of(attempt))
            closed = ledger.wait_gate(HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'hold {value.ref}: the gate {closed.gate} was never opened')
            return perennial.Ok(Held(ref=value.ref))

        @perennial.task('tsk01_slow_hold', execution=execution, timeout=BODY_TIMEOUT_LONG, queue=CAPPED)
        def slow_hold(attempt: perennial.Attempt, value: HoldIn) -> perennial.TaskResult[Held]:
            ledger.record_start('slow_hold', value.ref, facts_of(attempt))
            time.sleep(SLOW_FOR.total_seconds())
            return perennial.Ok(Held(ref=value.ref))

        @perennial.task('tsk01_late_capture', execution=execution, timeout=BODY_TIMEOUT_LONG, queue=CAPPED)
        def late_capture(attempt: perennial.Attempt, value: HoldIn) -> perennial.TaskResult[Held]:
            ledger.record_start('late_capture', value.ref, facts_of(attempt))
            ledger.apply_effect('late_capture', value.ref, facts_of(attempt))
            return perennial.Ok(Held(ref=value.ref))

    else:
        capture_capped_jitter = _make_capture_async('tsk01_capture_capped_jitter', capped_jitter_retry, execution)
        capture = _make_capture_async('tsk01_capture', retry, execution)
        capture_jitter = _make_capture_async('tsk01_capture_jitter', jitter_retry, execution)
        capture_capped = _make_capture_async('tsk01_capture_capped', capped_retry, execution)

        @perennial.task('tsk01_stream', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def stream(attempt: perennial.AsyncAttempt, value: HoldIn) -> perennial.TaskResult[Held]:
            await attempt.output.write(chunk_text(attempt.number, 1))
            await ledger.record_start_async('stream', value.ref, facts_of(attempt))
            closed = await ledger.wait_gate_async(STREAM_GATE)
            if closed is not None:
                raise RuntimeError(f'stream {value.ref}: the gate {closed.gate} was never opened')
            await attempt.output.write(chunk_text(attempt.number, 2))
            return perennial.Ok(Held(ref=value.ref))
        capture_wide = _make_capture_async('tsk01_capture_wide', wide_retry, execution)

        @perennial.task('tsk01_hold', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def hold(attempt: perennial.AsyncAttempt, value: HoldIn) -> perennial.TaskResult[Held]:
            await ledger.record_start_async('hold', value.ref, facts_of(attempt))
            closed = await ledger.wait_gate_async(HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'hold {value.ref}: the gate {closed.gate} was never opened')
            return perennial.Ok(Held(ref=value.ref))

        @perennial.task('tsk01_slow_hold', execution=execution, timeout=BODY_TIMEOUT_LONG, queue=CAPPED)
        async def slow_hold(attempt: perennial.AsyncAttempt, value: HoldIn) -> perennial.TaskResult[Held]:
            await ledger.record_start_async('slow_hold', value.ref, facts_of(attempt))
            await asyncio.sleep(SLOW_FOR.total_seconds())
            return perennial.Ok(Held(ref=value.ref))

        @perennial.task('tsk01_late_capture', execution=execution, timeout=BODY_TIMEOUT_LONG, queue=CAPPED)
        async def late_capture(attempt: perennial.AsyncAttempt, value: HoldIn) -> perennial.TaskResult[Held]:
            await ledger.record_start_async('late_capture', value.ref, facts_of(attempt))
            await ledger.apply_effect_async('late_capture', value.ref, facts_of(attempt))
            return perennial.Ok(Held(ref=value.ref))

    definitions = perennial.Definitions(
        tasks=(capture, capture_wide, hold, slow_hold, late_capture, capture_jitter, capture_capped, stream,
               capture_capped_jitter)
    )
    return Program(
        mode=mode, definitions=definitions, capture=capture, capture_wide=capture_wide, hold=hold,
        slow_hold=slow_hold, late_capture=late_capture, capture_jitter=capture_jitter, capture_capped=capture_capped,
        stream=stream, capture_capped_jitter=capture_capped_jitter,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'tsk01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
