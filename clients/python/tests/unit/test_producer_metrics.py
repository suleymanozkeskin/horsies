"""Unit tests pinning producer metrics against the core metric catalog."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import timedelta
from typing import Never, cast

import opentelemetry.metrics as otel_metrics
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    HistogramDataPoint,
    InMemoryMetricReader,
    Metric,
    NumberDataPoint,
)

import perennial
from perennial import (
    AlreadySent,
    AlreadyStarted,
    AsyncAttempt,
    AsyncWorkflowContext,
    Execution,
    KeyConflict,
    KeyedBatchSent,
    KeyedBatchStarted,
    MaybeSent,
    MaybeStarted,
    NotSent,
    NotStarted,
    Ok,
    Once,
    Queue,
    Retention,
    Retry,
    Sent,
    Started,
    TaskResult,
    WorkflowResult,
)
from perennial._app_calls import AsyncNoWaitApp
from perennial._blocking_calls import NoWaitApp
from perennial._catalog import producer_metrics as cat_pm
from perennial.core import telemetry as tel_mod


def _make_defs() -> tuple[perennial.Task[int, int, Never], perennial.DurableFunction[int, int, Never]]:
    q = Queue('payments', priority=1)

    @perennial.task(
        'charge',
        execution=Execution.SHARED,
        queue=q,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=Retention.days(1),
    )
    async def charge(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
        _ = attempt
        return Ok(x)

    @perennial.durable_function(
        'order',
        version=1,
        execution=Execution.SHARED,
        queue=q,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=Retention.days(1),
    )
    async def order(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(x)

    return charge, order


def _send_replayed_reply(run_id: uuid.UUID) -> tuple[bool, bytes, bytes]:
    payload = {'answer': {'item': {'kind': 'replayed', 'run': str(run_id), 'end': None, 'kept_until': None}}}
    return True, json.dumps(payload).encode('utf-8'), b''


def _send_batch_replayed_reply(run_ids: list[uuid.UUID]) -> tuple[bool, bytes, bytes]:
    payload = {
        'answer': {
            'items': [{'kind': 'replayed', 'run': str(rid), 'end': None, 'kept_until': None} for rid in run_ids]
        }
    }
    return True, json.dumps(payload).encode('utf-8'), b''


def _start_replayed_reply(run_id: uuid.UUID) -> tuple[bool, bytes, bytes]:
    payload = {
        'answer': {
            'answer': {'item': {'kind': 'replayed', 'run': str(run_id), 'end': None, 'kept_until': None}},
            'copy': {'kind': 'first_copy'},
        }
    }
    return True, json.dumps(payload).encode('utf-8'), b''


def _start_batch_replayed_reply(run_ids: list[uuid.UUID]) -> tuple[bool, bytes, bytes]:
    payload = {
        'answer': {
            'answer': {
                'items': [{'kind': 'replayed', 'run': str(rid), 'end': None, 'kept_until': None} for rid in run_ids]
            },
            'copy': {'kind': 'first_copy'},
        }
    }
    return True, json.dumps(payload).encode('utf-8'), b''


def _run_limit_full_reply(call: str = 'SEND') -> tuple[bool, bytes, bytes]:
    payload = {
        'class': 'RunLimitFull',
        'code': 'RUN_LIMIT_FULL',
        'retry': 'NO_RETRY',
        'subject': {'call': call, 'target': None},
        'detail': 'limit full',
        'limit': 'payments',
        'max_open': 1,
    }
    return False, json.dumps(payload).encode('utf-8'), b''


def _key_conflict_reply(existing: uuid.UUID, call: str = 'SEND') -> tuple[bool, bytes, bytes]:
    payload = {
        'class': 'KeyConflict',
        'code': 'KEY_CONFLICT',
        'retry': 'NO_RETRY',
        'subject': {'call': call, 'target': None},
        'detail': 'key already used',
        'existing': {'kind': 'task', 'id': str(existing)},
    }
    return False, json.dumps(payload).encode('utf-8'), b''


def _lost_reply(run_id: uuid.UUID, call: str = 'SEND') -> tuple[bool, bytes, bytes]:
    payload = {
        'class': 'OutcomeUnknown',
        'code': 'OUTCOME_UNKNOWN',
        'retry': 'ONLY_AS_REPEAT',
        'subject': {'call': call, 'target': None},
        'detail': 'connection dropped',
        'why': {'kind': 'REPLY_LOST'},
        'lost_call': {
            'call': 'SEND',
            'keying': 'UNKEYED',
            'text': 'lost-call-token',
            'new_runs': [{'kind': 'task', 'id': str(run_id)}],
        },
    }
    return False, json.dumps(payload).encode('utf-8'), b''


def _lost_start_reply(run_id: uuid.UUID) -> tuple[bool, bytes, bytes]:
    payload = {
        'class': 'OutcomeUnknown',
        'code': 'OUTCOME_UNKNOWN',
        'retry': 'ONLY_AS_REPEAT',
        'subject': {'call': 'START', 'target': None},
        'detail': 'connection dropped',
        'why': {'kind': 'REPLY_LOST'},
        'lost_call': {
            'call': 'START',
            'keying': 'UNKEYED',
            'text': 'lost-start-token',
            'new_runs': [{'kind': 'workflow', 'id': str(run_id)}],
        },
    }
    return False, json.dumps(payload).encode('utf-8'), b''


class _FakeAsyncWire:
    def __init__(self, reply: tuple[bool, bytes, bytes]) -> None:
        self._reply = reply

    async def run_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        _ = meta, values
        return self._reply


class _FakeBlockingWire:
    def __init__(self, reply: tuple[bool, bytes, bytes]) -> None:
        self._reply = reply

    def run_wire_blocking(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        _ = meta, values
        return self._reply


def _install_reader(monkeypatch: pytest.MonkeyPatch) -> tuple[InMemoryMetricReader, MeterProvider]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(otel_metrics, 'get_meter_provider', lambda: provider)
    monkeypatch.setattr(otel_metrics, 'get_meter', provider.get_meter)
    return reader, provider


type _MetricAttributes = dict[str, object]  # SAFETY: OTel attribute maps have text keys and scalar attribute values that the helper reads


def _metrics_by_name(reader: InMemoryMetricReader) -> dict[str, Metric]:
    data = reader.get_metrics_data()
    if data is None:
        return {}
    out: dict[str, Metric] = {}
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                out[metric.name] = metric
    return out


def _counter_points(metrics: dict[str, Metric], name: str) -> list[tuple[_MetricAttributes, int | float]]:
    metric = metrics[name]
    points: list[tuple[_MetricAttributes, int | float]] = []
    for dp in metric.data.data_points:
        assert isinstance(dp, NumberDataPoint)
        attrs: _MetricAttributes = {str(key): value for key, value in (dp.attributes or {}).items()}
        points.append((attrs, dp.value))
    return points


def _hist_points(metrics: dict[str, Metric], name: str) -> list[tuple[_MetricAttributes, HistogramDataPoint]]:
    metric = metrics[name]
    points: list[tuple[_MetricAttributes, HistogramDataPoint]] = []
    for dp in metric.data.data_points:
        assert isinstance(dp, HistogramDataPoint)
        attrs: _MetricAttributes = {str(key): value for key, value in (dp.attributes or {}).items()}
        points.append((attrs, dp))
    return points


def test_direct_producer_metrics_uses_catalog_label_sets(monkeypatch: pytest.MonkeyPatch) -> None:
    reader, provider = _install_reader(monkeypatch)
    try:
        pm = tel_mod.ProducerMetrics()
        t0 = pm.start_timer()
        pm.record_task_send(
            'charge',
            'payments',
            Sent(run=perennial.TaskRunRef.of_id(perennial.TaskRunId(uuid.uuid4()))),
            t0,
        )
        pm.record_workflow_start(
            'order',
            Started(run=perennial.DurableRunRef.of_id(perennial.WorkflowRunId(uuid.uuid4()))),
            t0,
        )

        metrics = _metrics_by_name(reader)
        assert _counter_points(metrics, cat_pm.TASK_SENT_NAME) == [
            (
                {
                    cat_pm.TASK_ATTRIBUTE: 'charge',
                    cat_pm.QUEUE_ATTRIBUTE: 'payments',
                    cat_pm.RESULT_ATTRIBUTE: 'ok',
                },
                1,
            )
        ]
        send_hists = _hist_points(metrics, cat_pm.TASK_SEND_DURATION_NAME)
        assert len(send_hists) == 1
        assert send_hists[0][0] == {cat_pm.QUEUE_ATTRIBUTE: 'payments'}
        assert send_hists[0][1].count == 1
        assert tuple(send_hists[0][1].explicit_bounds) == cat_pm.TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS

        assert _counter_points(metrics, cat_pm.WORKFLOW_STARTED_NAME) == [
            (
                {
                    cat_pm.WORKFLOW_ATTRIBUTE: 'order',
                    cat_pm.RESULT_ATTRIBUTE: 'ok',
                },
                1,
            )
        ]
        start_hists = _hist_points(metrics, cat_pm.WORKFLOW_START_DURATION_NAME)
        assert len(start_hists) == 1
        assert start_hists[0][0] == {cat_pm.WORKFLOW_ATTRIBUTE: 'order'}
        assert start_hists[0][1].count == 1
        assert tuple(start_hists[0][1].explicit_bounds) == cat_pm.WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS
    finally:
        provider.shutdown()


def test_async_send_and_start_record_ok_refused_conflict_and_lost_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    reader, provider = _install_reader(monkeypatch)
    charge, order = _make_defs()
    run_id = uuid.uuid4()
    try:
        async def scenario() -> None:
            ok_app = AsyncNoWaitApp(_FakeAsyncWire(_send_replayed_reply(run_id)))
            assert isinstance(await ok_app.send_keyed(charge, 1, key=Once.forever('k')), AlreadySent)

            # Queue override appears in both counter and histogram labels.
            assert isinstance(await ok_app.send_keyed(charge, 2, key=Once.forever('k'), queue=Queue('express', priority=1)), AlreadySent)

            # Refused before DB (non-serializable input).
            # SAFETY: the test passes a non-serializable object as the task's int input on purpose; the call refuses it before encoding.
            assert isinstance(await ok_app.send(charge, cast('int', object())), NotSent)

            # Refused by core (RUN_LIMIT_FULL).
            limit_app = AsyncNoWaitApp(_FakeAsyncWire(_run_limit_full_reply()))
            assert isinstance(await limit_app.send(charge, 4), NotSent)

            # Key conflict on keyed send.
            conflict_app = AsyncNoWaitApp(_FakeAsyncWire(_key_conflict_reply(run_id)))
            assert isinstance(await conflict_app.send_keyed(charge, 5, key=Once.forever('k1')), KeyConflict)

            # Lost reply on send.
            lost_app = AsyncNoWaitApp(_FakeAsyncWire(_lost_reply(run_id)))
            assert isinstance(await lost_app.send(charge, 6), MaybeSent)

            # Batch send.
            batch_app = AsyncNoWaitApp(_FakeAsyncWire(_send_batch_replayed_reply([run_id])))
            assert isinstance(await batch_app.send_batch_keyed(charge, [perennial.KeyedSendItem(1, key=Once.forever('k'))]), KeyedBatchSent)

            # Start ok, refused, lost reply, batch start.
            start_ok_app = AsyncNoWaitApp(_FakeAsyncWire(_start_replayed_reply(run_id)))
            assert isinstance(await start_ok_app.start_keyed(order, 1, key=Once.forever('k')), AlreadyStarted)

            start_refused_app = AsyncNoWaitApp(_FakeAsyncWire(_run_limit_full_reply('START')))
            assert isinstance(await start_refused_app.start(order, 2), NotStarted)

            start_lost_app = AsyncNoWaitApp(_FakeAsyncWire(_lost_start_reply(run_id)))
            assert isinstance(await start_lost_app.start(order, 3), MaybeStarted)

            start_batch_app = AsyncNoWaitApp(_FakeAsyncWire(_start_batch_replayed_reply([run_id])))
            assert isinstance(await start_batch_app.start_batch_keyed(order, [perennial.KeyedStartItem(1, key=Once.forever('k'))]), KeyedBatchStarted)

        asyncio.run(scenario())

        metrics = _metrics_by_name(reader)
        sent_counts = {(tuple(sorted(a.items())), v) for a, v in _counter_points(metrics, cat_pm.TASK_SENT_NAME)}
        assert sent_counts == {
            ((('perennial.queue', 'payments'), ('perennial.result', 'ok'), ('perennial.task.name', 'charge')), 2),
            ((('perennial.queue', 'express'), ('perennial.result', 'ok'), ('perennial.task.name', 'charge')), 1),
            ((('perennial.queue', 'payments'), ('perennial.result', 'INVALID_CALL'), ('perennial.task.name', 'charge')), 1),
            ((('perennial.queue', 'payments'), ('perennial.result', 'RUN_LIMIT_FULL'), ('perennial.task.name', 'charge')), 1),
            ((('perennial.queue', 'payments'), ('perennial.result', 'KEY_CONFLICT'), ('perennial.task.name', 'charge')), 1),
            ((('perennial.queue', 'payments'), ('perennial.result', 'LOST_REPLY'), ('perennial.task.name', 'charge')), 1),
        }

        send_dur = {tuple(sorted(a.items())): dp.count for a, dp in _hist_points(metrics, cat_pm.TASK_SEND_DURATION_NAME)}
        assert send_dur == {
            (('perennial.queue', 'payments'),): 6,
            (('perennial.queue', 'express'),): 1,
        }

        start_counts = {(tuple(sorted(a.items())), v) for a, v in _counter_points(metrics, cat_pm.WORKFLOW_STARTED_NAME)}
        assert start_counts == {
            ((('perennial.result', 'ok'), ('perennial.workflow.name', 'order')), 2),
            ((('perennial.result', 'RUN_LIMIT_FULL'), ('perennial.workflow.name', 'order')), 1),
            ((('perennial.result', 'LOST_REPLY'), ('perennial.workflow.name', 'order')), 1),
        }

        start_dur = {tuple(sorted(a.items())): dp.count for a, dp in _hist_points(metrics, cat_pm.WORKFLOW_START_DURATION_NAME)}
        assert start_dur == {
            (('perennial.workflow.name', 'order'),): 4,
        }
    finally:
        provider.shutdown()


def test_blocking_send_and_start_record_producer_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    reader, provider = _install_reader(monkeypatch)
    charge, order = _make_defs()
    run_id = uuid.uuid4()
    try:
        send_app = NoWaitApp(_FakeBlockingWire(_send_replayed_reply(run_id)))
        assert isinstance(send_app.send_keyed(charge, 1, key=Once.forever('k')), AlreadySent)
        # SAFETY: the test passes a non-serializable object as the task's int input on purpose; the call refuses it before encoding.
        assert isinstance(send_app.send(charge, cast('int', object())), NotSent)

        start_app = NoWaitApp(_FakeBlockingWire(_start_replayed_reply(run_id)))
        assert isinstance(start_app.start_keyed(order, 1, key=Once.forever('k')), AlreadyStarted)

        metrics = _metrics_by_name(reader)
        sent_counts = {(tuple(sorted(a.items())), v) for a, v in _counter_points(metrics, cat_pm.TASK_SENT_NAME)}
        assert sent_counts == {
            ((('perennial.queue', 'payments'), ('perennial.result', 'ok'), ('perennial.task.name', 'charge')), 1),
            ((('perennial.queue', 'payments'), ('perennial.result', 'INVALID_CALL'), ('perennial.task.name', 'charge')), 1),
        }
        start_counts = {(tuple(sorted(a.items())), v) for a, v in _counter_points(metrics, cat_pm.WORKFLOW_STARTED_NAME)}
        assert start_counts == {
            ((('perennial.result', 'ok'), ('perennial.workflow.name', 'order')), 1),
        }
    finally:
        provider.shutdown()
