"""The trace that a send made inside a durable body carries: the context of the active OpenTelemetry span."""

from __future__ import annotations

import itertools
import json
import logging
import uuid

import pytest
from opentelemetry import propagate, trace

from perennial._catalog import wire_context as wc
from perennial._catalog import wire_ops as wo
from perennial.core import telemetry
from perennial.core.telemetry import context_trace_of, trace_of

_TRACE_ID = 0x4BF92F3577B34DA6A3CE929D0E0E4736
_SPAN_ID = 0x00F067AA0BA902B7


def test_a_durable_send_without_an_active_span_has_no_trace() -> None:
    assert context_trace_of(wc.CtxSendReqTrace) is None


def _span() -> trace.Span:
    return trace.NonRecordingSpan(
        trace.SpanContext(
            trace_id=_TRACE_ID,
            span_id=_SPAN_ID,
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    )


def test_a_durable_send_inside_a_span_carries_its_trace_id_and_its_carrier() -> None:
    with trace.use_span(_span()):
        found = {
            'send': context_trace_of(wc.CtxSendReqTrace),
            'start': context_trace_of(wc.CtxStartReqTrace),
            'signal_or_start': context_trace_of(wc.CtxSignalOrStartReqStartTrace),
        }
    for name, carried in found.items():
        assert carried is not None, name
        assert carried.trace_id == uuid.UUID(int=_TRACE_ID), name
        carrier = json.loads(carried.trace_carrier)
        assert carrier['traceparent'] == f'00-{_TRACE_ID:032x}-{_SPAN_ID:016x}-01', name


def test_a_propagator_that_raises_gives_no_trace_and_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def failing_inject(carrier: dict[str, str]) -> None:
        carrier['traceparent'] = 'half'
        raise RuntimeError('the propagator of the program failed')

    monkeypatch.setattr(propagate, 'inject', failing_inject)
    monkeypatch.setattr(telemetry, '_propagator_failures', itertools.count())
    with caplog.at_level(logging.ERROR, logger='perennial'), trace.use_span(_span()):
        assert trace_of(wo.SendTaskReqTrace) is None
        assert context_trace_of(wc.CtxSendReqTrace) is None
    # The second failure is not logged: a program that sends often must not fill its log.
    [record] = [record for record in caplog.records if record.name == 'perennial']
    assert record.exc_info is not None
    assert 'the propagator of the program failed' in str(record.exc_info[1])
