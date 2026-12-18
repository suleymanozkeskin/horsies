"""Optional OpenTelemetry producer metrics using the core metric catalog."""

from __future__ import annotations

import importlib
import time
from typing import Any

from horsies._catalog import producer_metrics as pm
from horsies._outcomes import (
    BatchSent,
    BatchSentOnCommit,
    BatchStarted,
    KeyConflict,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeSent,
    MaybeStarted,
    NotSent,
    NotStarted,
    Sent,
    SentOnCommit,
    Started,
)
from horsies._reasons import BatchItemRunLimitFull, DeployError, RunLimitFull, TransientError


# SAFETY: `outcome` is the result of a send, a start or a batch, in any of its variants; the match below tests each variant and the default is `INVALID_CALL`.
def _result_label(outcome: object) -> str:
    """The metric label of the outcome of a send, a start or a batch."""
    match outcome:
        case Sent() | Started() | BatchSent() | BatchStarted() | SentOnCommit() | BatchSentOnCommit():
            return pm.SEND_OK_RESULT
        case KeyConflict():
            return 'KEY_CONFLICT'
        case MaybeSent() | MaybeStarted() | MaybeBatchSent() | MaybeBatchStarted():
            return 'OUTCOME_UNKNOWN'
        case NotSent(reason=reason) | NotStarted(reason=reason):
            return _reason_label(reason)
        case _:
            return 'INVALID_CALL'


# SAFETY: `reason` is the reason of a refused send or start, in any of its variants; the match below tests each variant and the default is `INVALID_CALL`.
def _reason_label(reason: object) -> str:
    match reason:
        case RunLimitFull() | BatchItemRunLimitFull():
            return 'RUN_LIMIT_FULL'
        case DeployError():
            return 'DEPLOY_ERROR'
        case TransientError():
            return 'TRANSIENT_ERROR'
        case _:
            return 'INVALID_CALL'


class ProducerMetrics:
    """Best-effort OpenTelemetry producer metrics recorder (no-op without otel)."""

    __slots__ = (
        '_enabled',
        '_task_sent',
        '_task_send_duration',
        '_workflow_started',
        '_workflow_start_duration',
    )
    _enabled: bool
    _task_sent: Any
    _task_send_duration: Any
    _workflow_started: Any
    _workflow_start_duration: Any

    def __init__(self) -> None:
        self._enabled = False
        self._task_sent = None
        self._task_send_duration = None
        self._workflow_started = None
        self._workflow_start_duration = None
        try:
            metrics: Any = importlib.import_module('opentelemetry.metrics')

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
            self._enabled = True
        except Exception:
            self._enabled = False

    def start_timer(self) -> float:
        return time.perf_counter()

    # SAFETY: `outcome` is the result of a send, in any of its variants; `_result_label` tests each variant.
    def record_task_send(self, task_name: str, queue_name: str, outcome: object, started_at: float) -> None:
        if not self._enabled:
            return
        attrs = {
            pm.TASK_ATTRIBUTE: task_name,
            pm.QUEUE_ATTRIBUTE: queue_name,
            pm.RESULT_ATTRIBUTE: _result_label(outcome),
        }
        elapsed = max(0.0, time.perf_counter() - started_at)
        try:
            self._task_sent.add(1, attrs)
            self._task_send_duration.record(elapsed, attrs)
        # kein-slop: ignore[no-swallowed-failure] -- the OpenTelemetry SDK of the user must never fail a send; the instruments belong to the user's exporter
        except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
            pass

    # SAFETY: `outcome` is the result of a start, in any of its variants; `_result_label` tests each variant.
    def record_workflow_start(self, workflow_name: str, outcome: object, started_at: float) -> None:
        if not self._enabled:
            return
        attrs = {
            pm.WORKFLOW_ATTRIBUTE: workflow_name,
            pm.RESULT_ATTRIBUTE: _result_label(outcome),
        }
        elapsed = max(0.0, time.perf_counter() - started_at)
        try:
            self._workflow_started.add(1, attrs)
            self._workflow_start_duration.record(elapsed, attrs)
        # kein-slop: ignore[no-swallowed-failure] -- the OpenTelemetry SDK of the user must never fail a workflow start; the instruments belong to the user's exporter
        except Exception:  # noqa: S110 -- the reason is on the kein-slop suppression line above
            pass
