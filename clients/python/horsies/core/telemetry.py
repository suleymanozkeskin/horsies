"""Optional OpenTelemetry producer metrics using the core metric catalog."""

from __future__ import annotations

import functools
import importlib
import itertools
import json
import logging
import time
import uuid
from dataclasses import dataclass
from types import ModuleType
from typing import TYPE_CHECKING, Any, Final, Protocol, TypeVar, assert_never

from horsies._catalog import producer_metrics as pm
from horsies._outcomes import (
    BatchSent,
    BatchStarted,
    KeyConflict,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeSent,
    MaybeStarted,
    NotSent,
    NotStarted,
    Sent,
    Started,
)
from horsies._reasons import (
    AttemptLostClaim,
    BatchItemKeyConflict,
    BatchItemRefused,
    BatchItemRunLimitFull,
    DeployError,
    InvalidCall,
    RunLimitFull,
    TransientError,
)
from horsies.core.logging import HORSIES_LOGGER_NAME

if TYPE_CHECKING:
    from horsies._outcomes import (
        NoWaitBatchSendOutcome,
        NoWaitBatchStartOutcome,
        NoWaitKeyedBatchSendOutcome,
        NoWaitKeyedBatchStartOutcome,
        NoWaitKeyedSendOutcome,
        NoWaitKeyedStartOutcome,
        NoWaitSendOutcome,
        NoWaitStartOutcome,
    )

type _CountedSend = NoWaitSendOutcome[Any] | NoWaitKeyedSendOutcome[Any] | NoWaitBatchSendOutcome[Any] | NoWaitKeyedBatchSendOutcome[Any]
"""The outcomes of the sends that the producer metrics count."""

type _CountedStart = NoWaitStartOutcome[Any] | NoWaitKeyedStartOutcome[Any] | NoWaitBatchStartOutcome[Any] | NoWaitKeyedBatchStartOutcome[Any]
"""The outcomes of the starts that the producer metrics count."""

type _NotSentReason = (
    InvalidCall
    | RunLimitFull
    | DeployError
    | TransientError
    | AttemptLostClaim
    | BatchItemRefused
    | BatchItemRunLimitFull
    | BatchItemKeyConflict
)
"""The reasons of a counted send or start that wrote nothing."""

_PROPAGATOR_FAILURES_PER_REPORT: Final[int] = 1_000
"""One report of a failing propagator stands for this many failures: a program that sends often must not fill its log.
The worker reports a failing notice handler in the same steps."""

_propagator_failures = itertools.count()


def _report_propagator_failure(error: Exception) -> None:
    """Logs that the propagator of the program raised, at the first failure and then once for each 1,000 failures."""
    if next(_propagator_failures) % _PROPAGATOR_FAILURES_PER_REPORT == 0:
        logging.getLogger(HORSIES_LOGGER_NAME).error(
            'the OpenTelemetry propagator failed, so the call goes on with no trace', exc_info=error
        )


class _WireTrace(Protocol):
    """A wire `...Trace` type: the trace id of a send and the carrier of its context."""

    def __init__(self, *, trace_id: uuid.UUID, carrier: bytes) -> None: ...


_TraceT = TypeVar('_TraceT', bound=_WireTrace)


class _ContextWireTrace(Protocol):
    """A durable context wire `...Trace` type: the trace id and the carrier text."""

    def __init__(self, *, trace_id: uuid.UUID, trace_carrier: str) -> None: ...


_ContextTraceT = TypeVar('_ContextTraceT', bound=_ContextWireTrace)


@dataclass(frozen=True, slots=True)
class _OpenTelemetryNotInstalled:
    """OpenTelemetry cannot be imported: `cause` is the text of the import error."""

    cause: str


@dataclass(frozen=True, slots=True)
class _OpenTelemetryModules:
    """The modules of the OpenTelemetry API that a send reads."""

    trace: ModuleType
    propagate: ModuleType
    metrics: ModuleType


@functools.cache
def _load_opentelemetry() -> _OpenTelemetryModules | _OpenTelemetryNotInstalled:
    """The OpenTelemetry modules of this process, or `_OpenTelemetryNotInstalled`.

    The first call of a process imports them, and each later call gets the same answer: Python does not keep a failed
    import, so without this each send would search the import path again. An app build does not call it, so a process
    that sends nothing loads no OpenTelemetry module.
    """
    try:
        return _OpenTelemetryModules(
            trace=importlib.import_module('opentelemetry.trace'),
            propagate=importlib.import_module('opentelemetry.propagate'),
            metrics=importlib.import_module('opentelemetry.metrics'),
        )
    except ImportError as error:
        return _OpenTelemetryNotInstalled(str(error))


def _active_trace() -> tuple[uuid.UUID, str] | None:
    """The trace id and the carrier text of the active OpenTelemetry span, or None when there is none.

    None: OpenTelemetry is not installed, no span is active, or the propagator writes nothing or raises: a trace never
    stops a send. The carrier is one JSON object of texts with sorted keys, as the core stores it.
    """
    loaded = _load_opentelemetry()
    if isinstance(loaded, _OpenTelemetryNotInstalled):
        return None
    span_context = loaded.trace.get_current_span().get_span_context()
    if not span_context.is_valid:
        return None
    carrier: dict[str, str] = {}
    try:
        loaded.propagate.inject(carrier)
    except Exception as error:
        _report_propagator_failure(error)
        return None
    if not carrier:
        return None
    text = json.dumps(carrier, sort_keys=True, separators=(',', ':'))
    return uuid.UUID(int=span_context.trace_id), text


def active_trace_wire() -> tuple[uuid.UUID, bytes] | None:
    """The context of the active OpenTelemetry span as `(trace_id, carrier_ascii_bytes)`, or None."""
    active = _active_trace()
    if active is None:
        return None
    trace_id, text = active
    return trace_id, text.encode('ascii')


def trace_of(trace_type: type[_TraceT]) -> _TraceT | None:
    """The context of the active OpenTelemetry span as the send wire type `trace_type` (`trace_id`, `carrier` bytes), or None."""
    active = _active_trace()
    if active is None:
        return None
    trace_id, text = active
    return trace_type(trace_id=trace_id, carrier=text.encode('ascii'))


def context_trace_of(trace_type: type[_ContextTraceT]) -> _ContextTraceT | None:
    """The context of the active OpenTelemetry span as the durable context wire type `trace_type` (`trace_id`, `trace_carrier` text), or None."""
    active = _active_trace()
    if active is None:
        return None
    trace_id, text = active
    return trace_type(trace_id=trace_id, trace_carrier=text)


def _result_label(outcome: _CountedSend | _CountedStart) -> str:
    """The metric label of the outcome of a send, a start or a batch: one value of `pm.CALL_RESULT_VALUES`."""
    match outcome:
        case Sent() | Started() | BatchSent() | BatchStarted():
            return pm.SEND_OK_RESULT
        case KeyConflict():
            return 'KEY_CONFLICT'
        case MaybeSent() | MaybeStarted() | MaybeBatchSent() | MaybeBatchStarted():
            return 'LOST_REPLY'
        case NotSent(reason=reason) | NotStarted(reason=reason):
            return _reason_label(reason)
        case _:
            assert_never(outcome)


def _reason_label(reason: _NotSentReason) -> str:
    """The metric label of the reason of a refused send or start: one value of `pm.CALL_RESULT_VALUES`."""
    match reason:
        case RunLimitFull() | BatchItemRunLimitFull():
            return 'RUN_LIMIT_FULL'
        case DeployError():
            return 'DEPLOY_ERROR'
        case TransientError():
            return 'TRANSIENT_ERROR'
        case AttemptLostClaim():
            return 'ATTEMPT_LOST_CLAIM'
        case InvalidCall() | BatchItemRefused():
            return 'INVALID_CALL'
        case BatchItemKeyConflict():
            return 'KEY_CONFLICT'
        case _:
            assert_never(reason)


class ProducerMetrics:
    """Best-effort OpenTelemetry producer metrics recorder (no-op without otel)."""

    __slots__ = (
        '_enabled',
        '_provider',
        '_task_sent',
        '_task_send_duration',
        '_workflow_started',
        '_workflow_start_duration',
    )
    _enabled: bool
    _provider: object
    _task_sent: Any
    _task_send_duration: Any
    _workflow_started: Any
    _workflow_start_duration: Any

    def __init__(self) -> None:
        self._enabled = False
        self._provider = None
        self._task_sent = None
        self._task_send_duration = None
        self._workflow_started = None
        self._workflow_start_duration = None
        _ = self._ensure_instruments()

    def _ensure_instruments(self) -> bool:
        loaded = _load_opentelemetry()
        if isinstance(loaded, _OpenTelemetryNotInstalled):
            return False
        try:
            metrics: Any = loaded.metrics
            get_provider: Any = getattr(metrics, 'get_meter_provider', None)
            provider: object = get_provider() if callable(get_provider) else None
            if self._enabled and (provider is None or provider is self._provider):
                return True

            meter: Any = metrics.get_meter('horsies')
            self._task_sent = meter.create_counter(
                pm.TASK_SENT_NAME,
                unit=pm.TASK_SENT_UNIT,
                description=pm.TASK_SENT_DESCRIPTION,
            )
            self._task_send_duration = meter.create_histogram(
                pm.TASK_SEND_DURATION_NAME,
                unit=pm.TASK_SEND_DURATION_UNIT,
                description=pm.TASK_SEND_DURATION_DESCRIPTION,
                explicit_bucket_boundaries_advisory=list(pm.TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS),
            )
            self._workflow_started = meter.create_counter(
                pm.WORKFLOW_STARTED_NAME,
                unit=pm.WORKFLOW_STARTED_UNIT,
                description=pm.WORKFLOW_STARTED_DESCRIPTION,
            )
            self._workflow_start_duration = meter.create_histogram(
                pm.WORKFLOW_START_DURATION_NAME,
                unit=pm.WORKFLOW_START_DURATION_UNIT,
                description=pm.WORKFLOW_START_DURATION_DESCRIPTION,
                explicit_bucket_boundaries_advisory=list(pm.WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS),
            )
            self._provider = provider
            self._enabled = True
            return True
        except Exception:
            self._enabled = False
            self._provider = None
            return False

    def start_timer(self) -> float:
        return time.perf_counter()

    def record_task_send(self, task_name: str, queue_name: str, outcome: _CountedSend, started_at: float) -> None:
        if not self._ensure_instruments():
            return
        counter_attrs = {
            pm.TASK_ATTRIBUTE: task_name,
            pm.QUEUE_ATTRIBUTE: queue_name,
            pm.RESULT_ATTRIBUTE: _result_label(outcome),
        }
        duration_attrs = {
            pm.QUEUE_ATTRIBUTE: queue_name,
        }
        elapsed = max(0.0, time.perf_counter() - started_at)
        try:
            self._task_sent.add(1, counter_attrs)
            self._task_send_duration.record(elapsed, duration_attrs)
        # kein-slop: ignore[no-swallowed-failure] -- the OpenTelemetry SDK of the user must never fail a send; the instruments belong to the user's exporter
        except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
            pass

    def record_workflow_start(self, workflow_name: str, outcome: _CountedStart, started_at: float) -> None:
        if not self._ensure_instruments():
            return
        counter_attrs = {
            pm.WORKFLOW_ATTRIBUTE: workflow_name,
            pm.RESULT_ATTRIBUTE: _result_label(outcome),
        }
        duration_attrs = {
            pm.WORKFLOW_ATTRIBUTE: workflow_name,
        }
        elapsed = max(0.0, time.perf_counter() - started_at)
        try:
            self._workflow_started.add(1, counter_attrs)
            self._workflow_start_duration.record(elapsed, duration_attrs)
        # kein-slop: ignore[no-swallowed-failure] -- the OpenTelemetry SDK of the user must never fail a workflow start; the instruments belong to the user's exporter
        except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
            pass


_producer_metrics_slot: list[ProducerMetrics] = []


def opentelemetry_available() -> bool:
    """True when the optional `opentelemetry` package is importable and has a configured meter provider."""
    loaded = _load_opentelemetry()
    if isinstance(loaded, _OpenTelemetryNotInstalled):
        return False
    get_provider: Any = getattr(loaded.metrics, 'get_meter_provider', None)
    if callable(get_provider):
        provider: object = get_provider()
        cls_name = type(provider).__name__
        if cls_name == 'NoOpMeterProvider':
            return False
        if cls_name == '_ProxyMeterProvider' and getattr(provider, '_real_meter_provider', None) is None:
            return False
    return True


def get_producer_metrics() -> ProducerMetrics:
    """Returns the process-wide lazy producer metrics recorder."""
    if not _producer_metrics_slot:
        _producer_metrics_slot.append(ProducerMetrics())
    return _producer_metrics_slot[0]
