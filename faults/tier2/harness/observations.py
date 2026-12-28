"""Shared Tier 2 observation, event-file, metrics, and bounded public-API helpers."""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Final
from uuid import UUID

import perennial

from faults.tier1.harness.compat_api import (
    Err,
    Ok,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    TaskError,
    TaskHandle,
)
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    parse_held_ends,
    parse_prometheus_counter_sum,
)
from faults.tier1.harness.public_api import (
    TERMINAL_TASK_STATUSES,
    MonitoringReadError,
    MonitoringReadErrorKind,
    TaskDetail,
    read_task_detail,
)

FINALIZE_RETRIES_METRIC: Final = 'perennial_end_path_retries_total'
FINALIZE_RESEND_CAUSE: Final = 'send_failed'
FINALIZE_SPAN_ENDED_METRIC: Final = 'perennial_end_path_span_ended_total'

DEFAULT_READ_RETRY_TIMEOUT_S: Final = 15.0
DEFAULT_READ_RETRY_SLEEP_S: Final = 0.25
DEFAULT_WAIT_SLICE_MAX_MS: Final = 1_000
DEFAULT_WAIT_SLICE_MIN_MS: Final = 100
DEFAULT_EVENT_FINAL_RETRIES: Final = 3
DEFAULT_EVENT_FINAL_RETRY_SLEEP_S: Final = 0.05
DEFAULT_POLL_SLICE_S: Final = 0.05
ZERO_SECONDS_S: Final = 0.0

_METRICS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
)


# --------------------------------------------------------------------------- #
# Bounded task-result read returning timeout as data (not operational TimeoutError)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class BoundedTaskRead:
    """Result of waiting boundedly for a task to reach terminal status."""

    read: ReadResult[Any, TaskError[Any]] | None
    detail: TaskDetail | None
    timed_out: bool
    last_status: str


async def read_task_detail_retry(
    target_app: perennial.AsyncPerennial,
    task_id: UUID,
    *,
    timeout_s: float = DEFAULT_READ_RETRY_TIMEOUT_S,
    retry_sleep_s: float = DEFAULT_READ_RETRY_SLEEP_S,
) -> TaskDetail | None:
    """Retry transient ``MonitoringReadError(DATABASE_OPERATION_FAILED)`` while pool cycles."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return await read_task_detail(target_app, task_id)
        except MonitoringReadError as exc:
            if (
                exc.kind is not MonitoringReadErrorKind.DATABASE_OPERATION_FAILED
                or time.monotonic() >= deadline
            ):
                raise
            await asyncio.sleep(retry_sleep_s)


async def wait_task_read_bounded(
    target_app: perennial.AsyncPerennial,
    handle: TaskHandle,
    *,
    timeout_s: float,
    read_retry_timeout_s: float = DEFAULT_READ_RETRY_TIMEOUT_S,
    slice_max_ms: int = DEFAULT_WAIT_SLICE_MAX_MS,
    min_slice_ms: int = DEFAULT_WAIT_SLICE_MIN_MS,
    retry_sleep_s: float = DEFAULT_READ_RETRY_SLEEP_S,
) -> BoundedTaskRead:
    """Wait boundedly via public ``TaskHandle.get_async`` and ``read_task_detail``.

    A task that does not reach terminal status within ``timeout_s`` is returned as data
    (``timed_out=True``, ``last_status=...``) rather than raising ``TimeoutError`` so callers
    classify an unstored result as a product defect (RED), while genuine operational failures
    from ``read_task_detail_retry`` still propagate.
    """
    deadline = time.monotonic() + timeout_s
    last_read: ReadResult[Any, TaskError[Any]] | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= ZERO_SECONDS_S:
            detail = await read_task_detail_retry(
                target_app,
                handle.task_id,
                timeout_s=read_retry_timeout_s,
                retry_sleep_s=retry_sleep_s,
            )
            status = detail.task_row.status if detail is not None else 'NOT_FOUND'
            if detail is not None and status in TERMINAL_TASK_STATUSES:
                return BoundedTaskRead(last_read, detail, False, status)
            return BoundedTaskRead(last_read, detail, True, status)
        wait_ms = min(slice_max_ms, max(min_slice_ms, int(remaining_s * 1_000)))
        read = await handle.get_async(wait_ms=wait_ms)
        last_read = read
        match read:
            case Ok():
                detail = await read_task_detail_retry(
                    target_app,
                    handle.task_id,
                    timeout_s=read_retry_timeout_s,
                    retry_sleep_s=retry_sleep_s,
                )
                status = detail.task_row.status if detail is not None else 'NOT_FOUND'
                return BoundedTaskRead(read, detail, False, status)
            case Err(err_value=ReadWaitTimeout()):
                detail = await read_task_detail_retry(
                    target_app,
                    handle.task_id,
                    timeout_s=read_retry_timeout_s,
                    retry_sleep_s=retry_sleep_s,
                )
                status = detail.task_row.status if detail is not None else 'NOT_FOUND'
                if detail is not None and status in TERMINAL_TASK_STATUSES:
                    return BoundedTaskRead(read, detail, False, status)
            case Err(err_value=ReadDatabaseError()):
                await asyncio.sleep(
                    min(retry_sleep_s, max(ZERO_SECONDS_S, deadline - time.monotonic())),
                )
            case Err():
                detail = await read_task_detail_retry(
                    target_app,
                    handle.task_id,
                    timeout_s=read_retry_timeout_s,
                    retry_sleep_s=retry_sleep_s,
                )
                status = detail.task_row.status if detail is not None else 'NOT_FOUND'
                if detail is not None and status in TERMINAL_TASK_STATUSES:
                    return BoundedTaskRead(read, detail, False, status)
                return BoundedTaskRead(read, detail, True, status)


# --------------------------------------------------------------------------- #
# AttemptRecordCompleted event-file reader (closed union: Seen | NotSeen | ReadFailed)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class AttemptEventSeen:
    """``AttemptRecordCompleted`` event for ``task_id`` was decoded cleanly."""

    task_id: str


@dataclass(frozen=True, slots=True)
class AttemptEventNotSeen:
    """Event file was absent or decoded cleanly without ``task_id``."""

    task_id: str
    partial_last_line_ignored: bool = False


@dataclass(frozen=True, slots=True)
class AttemptEventReadFailed:
    """Event file could not be read or contained invalid JSON."""

    task_id: str
    reason: str


type AttemptEventRead = AttemptEventSeen | AttemptEventNotSeen | AttemptEventReadFailed


def parse_attempt_completed_events_text(
    text: str,
    *,
    task_id: str,
    allow_partial_last_line: bool,
) -> AttemptEventRead:
    """Parse JSONL ``AttemptRecordCompleted`` text into a closed ``AttemptEventRead``. Pure.

    When ``allow_partial_last_line`` is True (mid-window poll while the worker appends), an
    unterminated last line that fails JSON decoding is treated as ``NotSeen`` for that poll.
    Any malformed interior line, non-object JSON line, or incomplete final read returns
    ``AttemptEventReadFailed``.
    """
    raw_lines = text.splitlines(keepends=True)
    partial_ignored = False
    total = len(raw_lines)
    for idx, raw_line in enumerate(raw_lines):
        stripped = raw_line.strip()
        if not stripped:
            continue
        is_last = idx == total - 1
        ends_with_newline = raw_line.endswith('\n')
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError as exc:
            if allow_partial_last_line and is_last and not ends_with_newline:
                partial_ignored = True
                continue
            return AttemptEventReadFailed(
                task_id=task_id,
                reason=f'malformed JSON on line {idx + 1}: {exc.msg}',
            )
        if not isinstance(payload, dict):
            return AttemptEventReadFailed(
                task_id=task_id,
                reason=f'non-object JSON payload on line {idx + 1}',
            )
        if payload.get('task_id') == task_id:
            return AttemptEventSeen(task_id=task_id)
    return AttemptEventNotSeen(
        task_id=task_id,
        partial_last_line_ignored=partial_ignored,
    )


def read_attempt_completed_event(
    events_path: Path,
    *,
    task_id: str,
    allow_partial_last_line: bool,
    final_retries: int = DEFAULT_EVENT_FINAL_RETRIES,
    retry_sleep_s: float = DEFAULT_EVENT_FINAL_RETRY_SLEEP_S,
) -> AttemptEventRead:
    """Read ``events_path`` and classify ``task_id`` as ``Seen | NotSeen | ReadFailed``.

    When the file does not exist yet (no task has emitted an event yet), returns
    ``AttemptEventNotSeen`` unless stat/open itself fails with ``OSError`` (``ReadFailed``).
    On a strict final read (``allow_partial_last_line=False``), retries briefly if a concurrent
    append left an unterminated tail line at the exact instant of reading.
    """
    attempts = 1 if allow_partial_last_line else max(1, final_retries)
    last_result: AttemptEventRead = AttemptEventNotSeen(task_id=task_id)
    for attempt in range(attempts):
        try:
            if not events_path.exists():
                return AttemptEventNotSeen(task_id=task_id)
            text = events_path.read_text(encoding='utf-8')
        except (OSError, UnicodeDecodeError) as exc:
            return AttemptEventReadFailed(
                task_id=task_id,
                reason=f'{type(exc).__name__}: {exc}',
            )
        result = parse_attempt_completed_events_text(
            text,
            task_id=task_id,
            allow_partial_last_line=allow_partial_last_line,
        )
        if not isinstance(result, AttemptEventReadFailed):
            return result
        last_result = result
        if attempt + 1 < attempts:
            time.sleep(retry_sleep_s)
    return last_result


# --------------------------------------------------------------------------- #
# Worker /metrics finalize counter scraper & held-ends-zero waiter
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class FinalizeCountersSample:
    """Successful scrape of worker finalize Prometheus metrics."""

    phase1_retries: int
    held_ends: int
    span_ended: int


@dataclass(frozen=True, slots=True)
class FinalizeCountersReadFailed:
    """Failed scrape or parse of worker ``/metrics``."""

    reason: str


type FinalizeCountersRead = FinalizeCountersSample | FinalizeCountersReadFailed


def parse_finalize_counters_text(text: str) -> FinalizeCountersRead:
    """Parse worker ``/metrics`` text into ``FinalizeCountersSample | FinalizeCountersReadFailed``. Pure."""
    if not text.strip():
        return FinalizeCountersReadFailed(reason='empty /metrics response')
    try:
        retries = int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    FINALIZE_RETRIES_METRIC,
                    labels={'cause': FINALIZE_RESEND_CAUSE},
                ),
            ),
        )
        span_ended = int(round(parse_prometheus_counter_sum(text, FINALIZE_SPAN_ENDED_METRIC)))
        held_ends = parse_held_ends(text)
    except ValueError as exc:
        return FinalizeCountersReadFailed(reason=f'ValueError: {exc}')
    return FinalizeCountersSample(
        phase1_retries=retries,
        held_ends=held_ends,
        span_ended=span_ended,
    )


def scrape_finalize_counters(client: WorkerMetricsClient) -> FinalizeCountersRead:
    """Scrape worker ``/metrics`` and return a closed ``FinalizeCountersRead``."""
    try:
        text = client.get_metrics_text()
    except _METRICS_SCRAPE_ERRORS as exc:
        return FinalizeCountersReadFailed(reason=f'{type(exc).__name__}: {exc}')
    return parse_finalize_counters_text(text)


@dataclass(frozen=True, slots=True)
class HeldEndsZeroWaitResult:
    """Result of polling worker ``/metrics`` for ``held_ends == 0``."""

    held_ends: int | None
    last_span_ended: int | None
    sample_count: int
    scrape_failures: int
    last_error: str | None


async def wait_held_ends_zero(
    metrics_client: WorkerMetricsClient,
    *,
    timeout_s: float,
    poll_s: float = DEFAULT_POLL_SLICE_S,
) -> HeldEndsZeroWaitResult:
    """Poll worker ``/metrics`` until ``held_ends == 0`` or ``timeout_s`` expires.

    Returns ``held_ends=None`` when zero scrapes succeeded so callers classify missing
    metrics as ``INCONCLUSIVE`` rather than ``RED``.
    """
    deadline = time.monotonic() + timeout_s
    last_held: int | None = None
    last_span: int | None = None
    sample_count = 0
    scrape_failures = 0
    last_error: str | None = None
    while True:
        sample = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
        match sample:
            case FinalizeCountersSample(held_ends=held, span_ended=span):
                sample_count += 1
                last_held = held
                last_span = span
                if held == 0:
                    return HeldEndsZeroWaitResult(
                        held_ends=0,
                        last_span_ended=last_span,
                        sample_count=sample_count,
                        scrape_failures=scrape_failures,
                        last_error=last_error,
                    )
            case FinalizeCountersReadFailed(reason=reason):
                scrape_failures += 1
                last_error = reason
        if time.monotonic() >= deadline:
            return HeldEndsZeroWaitResult(
                held_ends=last_held,
                last_span_ended=last_span,
                sample_count=sample_count,
                scrape_failures=scrape_failures,
                last_error=last_error,
            )
        await asyncio.sleep(poll_s)


# --------------------------------------------------------------------------- #
# Closed producer TaskSendResult classifier (no getattr escape hatch)
# --------------------------------------------------------------------------- #


class ProducerSendOutcomeKind(str, Enum):
    """Closed classification of a producer ``send_async`` outcome."""

    SUCCEEDED = 'succeeded'
    RETRYABLE_ENQUEUE_FAILED = 'retryable_enqueue_failed'
    NON_RETRYABLE_ENQUEUE_FAILED = 'non_retryable_enqueue_failed'
    OTHER_SEND_ERROR = 'other_send_error'


@dataclass(frozen=True, slots=True)
class ProducerSendClassification:
    """Typed classification of one ``TaskSendResult`` without dynamic attribute lookup."""

    kind: ProducerSendOutcomeKind
    error_type: str | None = None
    cause_class: str | None = None


def classify_producer_send_result(
    result: object,
) -> ProducerSendClassification:
    """Classify a producer send outcome against the redesigned public outcome union. Pure."""
    match result:
        case perennial.Sent():
            return ProducerSendClassification(kind=ProducerSendOutcomeKind.SUCCEEDED)
        case Ok():
            return ProducerSendClassification(kind=ProducerSendOutcomeKind.SUCCEEDED)
        case perennial.NotSent(reason=perennial.TransientError() as reason):
            return ProducerSendClassification(
                kind=ProducerSendOutcomeKind.RETRYABLE_ENQUEUE_FAILED,
                error_type=type(reason).__name__,
                cause_class=str(reason.code),
            )
        case perennial.NotSent(reason=perennial.DeployError() as reason):
            return ProducerSendClassification(
                kind=ProducerSendOutcomeKind.NON_RETRYABLE_ENQUEUE_FAILED,
                error_type=type(reason).__name__,
                cause_class=str(reason.code),
            )
        case perennial.MaybeSent(reason=perennial.LostReply() as reason):
            return ProducerSendClassification(
                kind=ProducerSendOutcomeKind.RETRYABLE_ENQUEUE_FAILED,
                error_type=type(reason).__name__,
                cause_class=str(reason.retry),
            )
        case perennial.NotSent(reason=reason):
            return ProducerSendClassification(
                kind=ProducerSendOutcomeKind.OTHER_SEND_ERROR,
                error_type=type(reason).__name__,
                cause_class=None,
            )
        case Err(err_value=other):
            return ProducerSendClassification(
                kind=ProducerSendOutcomeKind.OTHER_SEND_ERROR,
                error_type=type(other).__name__,
                cause_class=None,
            )
        case other:
            return ProducerSendClassification(
                kind=ProducerSendOutcomeKind.OTHER_SEND_ERROR,
                error_type=type(other).__name__,
                cause_class=None,
            )
