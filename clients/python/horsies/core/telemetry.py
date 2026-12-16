"""Optional OpenTelemetry producer metrics using the core metric catalog."""

from __future__ import annotations

import importlib
import time
from typing import Any

from horsies._catalog import producer_metrics as pm
from horsies._reasons import DeployError, InvalidCall, RunLimitFull, TransientError
from horsies._outcomes import KeyConflict, Ok
# TODO(v10): removed names OutcomeUnknown


def _result_label(outcome: object) -> str:
    if isinstance(outcome, Ok):
        return pm.SEND_OK_RESULT
    if isinstance(outcome, KeyConflict):
        return 'KEY_CONFLICT'
    if isinstance(outcome, RunLimitFull):
        return 'RUN_LIMIT_FULL'
    if isinstance(outcome, OutcomeUnknown):
        return 'OUTCOME_UNKNOWN'
    if isinstance(outcome, InvalidCall):
        return 'INVALID_CALL'
    if isinstance(outcome, DeployError):
        return 'DEPLOY_ERROR'
    if isinstance(outcome, TransientError):
        return 'TRANSIENT_ERROR'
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
        except Exception:
            pass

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
        except Exception:
            pass
