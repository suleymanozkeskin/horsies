"""The trace that a send made inside a durable body carries: the context of the active OpenTelemetry span."""

from __future__ import annotations

import json
import uuid

from opentelemetry import trace

from horsies._catalog import wire_context as wc
from horsies.core.telemetry import context_trace_of

_TRACE_ID = 0x4BF92F3577B34DA6A3CE929D0E0E4736
_SPAN_ID = 0x00F067AA0BA902B7


def test_a_durable_send_without_an_active_span_has_no_trace() -> None:
    assert context_trace_of(wc.CtxSendReqTrace) is None


def test_a_durable_send_inside_a_span_carries_its_trace_id_and_its_carrier() -> None:
    span = trace.NonRecordingSpan(
        trace.SpanContext(
            trace_id=_TRACE_ID,
            span_id=_SPAN_ID,
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    )
    with trace.use_span(span):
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
