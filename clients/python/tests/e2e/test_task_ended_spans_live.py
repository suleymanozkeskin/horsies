# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of the spans that a worker makes for attempts that it ended (OTLP/HTTP protobuf, read by hand)."""

from __future__ import annotations

import asyncio
import http.server
import pathlib
import threading
import time
from dataclasses import dataclass, field
from typing import Any

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider

import horsies
from tests.e2e import task_behaviour_apps as apps
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _start_ready,
    _wait_for_live_worker,
)
from tests.e2e.test_task_processes_live import _end, _failure_code, _locator, _sent


@dataclass
class SpanFacts:
    trace_id: str
    name: str
    parent_span_id: str
    attributes: dict[str, str | int]
    status_code: int


def _varint(data: bytes, at: int) -> tuple[int, int]:
    shift, value = 0, 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, at
        shift += 7


def _fields(data: bytes) -> list[tuple[int, int, Any]]:
    """The (field number, wire type, value) triples of one protobuf message."""
    at, found = 0, []
    while at < len(data):
        key, at = _varint(data, at)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, at = _varint(data, at)
        elif wire == 2:
            length, at = _varint(data, at)
            value, at = data[at : at + length], at + length
        elif wire == 1:
            value, at = data[at : at + 8], at + 8
        elif wire == 5:
            value, at = data[at : at + 4], at + 4
        else:
            raise AssertionError(f'wire type {wire}')
        found.append((number, wire, value))
    return found


def _attribute(entry: bytes) -> tuple[str, str | int]:
    key, value = '', ''
    for number, _, content in _fields(entry):
        if number == 1:
            key = content.decode()
        if number == 2:
            for vnumber, _, vcontent in _fields(content):
                value = vcontent.decode() if vnumber == 1 else vcontent
    return key, value


def spans_of(body: bytes) -> list[SpanFacts]:
    spans: list[SpanFacts] = []
    for number, _, resource in _fields(body):
        if number != 1:
            continue
        for rnumber, _, scope in _fields(resource):
            if rnumber != 2:
                continue
            for snumber, _, span in _fields(scope):
                if snumber != 2:
                    continue
                facts = SpanFacts('', '', '', {}, 0)
                for fnumber, _, content in _fields(span):
                    match fnumber:
                        case 1:
                            facts.trace_id = content.hex()
                        case 4:
                            facts.parent_span_id = content.hex()
                        case 5:
                            facts.name = content.decode()
                        case 9:
                            key, value = _attribute(content)
                            facts.attributes[key] = value
                        case 15:
                            facts.status_code = next((c for n, _, c in _fields(content) if n == 3), 0)
                        case _:  # kein-slop: ignore[no-silent-wildcard-case] -- the protobuf span has fields that the test does not read: they are skipped
                            pass
                spans.append(facts)
    return spans


@dataclass
class Collector:
    bodies: list[bytes] = field(default_factory=list[bytes])

    def spans(self) -> list[SpanFacts]:
        return [span for body in list(self.bodies) for span in spans_of(body)]


def _start_collector() -> tuple[http.server.ThreadingHTTPServer, Collector]:
    collector = Collector()

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - the name the server calls
            length = int(self.headers.get('Content-Length', '0'))
            collector.bodies.append(self.rfile.read(length))
            self.send_response(200)
            self.send_header('Content-Type', 'application/x-protobuf')
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, collector


async def _spans_named(collector: Collector, task_name: str, *, wait_s: float = 12.0) -> list[SpanFacts]:
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        found = [s for s in collector.spans() if s.attributes.get('horsies.task.name') == task_name]
        if found:
            await asyncio.sleep(3.0)  # a second span for the same attempt would arrive within the flush interval
            return [s for s in collector.spans() if s.attributes.get('horsies.task.name') == task_name]
        await asyncio.sleep(0.2)
    raise AssertionError(f'no span for {task_name}: {len(collector.bodies)} POST bodies, spans={collector.spans()}')


def _tracer() -> trace.Tracer:
    provider = TracerProvider()
    return provider.get_tracer('horsies-test')


@pytest.mark.xfail(strict=True, reason='a worker that exports traces makes one span for an attempt that it ended: the collector receives no span at all (the Python handler child is built with EndedSpanScope::NoSpans, bridge/src/child.rs)')
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_isolated_task_killed_at_its_timeout_gets_one_worker_made_span_in_the_trace_of_its_send(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'HORSIES_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-send') as sending:
                    run = await _sent(app, apps.hold_isolated_timeout_1s, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
                    sent_trace = f'{sending.get_span_context().trace_id:032x}'
                out = await _end(app, run)
                spans = await _spans_named(collector, 'lv_hold_isolated')
    finally:
        server.shutdown()
    assert _failure_code(out) is horsies.BuiltInCode.TASK_TIMEOUT
    assert len(spans) == 1, spans
    span = spans[0]
    assert span.attributes['error.type'] == 'TASK_TIMEOUT'
    assert span.attributes['horsies.attempt'] == 1
    assert span.trace_id == sent_trace
    assert span.status_code == 2  # STATUS_CODE_ERROR


@pytest.mark.xfail(strict=True, reason='a worker that exports traces makes one span for an attempt that it ended: the collector receives no span at all (the Python handler child is built with EndedSpanScope::NoSpans, bridge/src/child.rs)')
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_workflow_task_killed_at_its_timeout_gets_one_span_that_names_its_node_and_root_run(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'HORSIES_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-start') as starting:
                    started = await _start_ready(app, apps.timeout_graph, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
                    assert isinstance(started, horsies.Started), started
                    start_trace = f'{starting.get_span_context().trace_id:032x}'
                await _end(app, started.run)
                spans = await _spans_named(collector, 'lv_hold_isolated')
    finally:
        server.shutdown()
    assert len(spans) == 1, spans
    span = spans[0]
    assert span.attributes['error.type'] == 'TASK_TIMEOUT'
    assert 'horsies.workflow.node_index' in span.attributes, span.attributes
    assert span.attributes['horsies.workflow.root_id'] == started.run.id.to_text().removeprefix('wf_'), span.attributes
    assert span.trace_id == start_trace


@pytest.mark.xfail(strict=True, reason='a worker that exports traces makes one span for an attempt that it ended: the collector receives no span at all (the Python handler child is built with EndedSpanScope::NoSpans, bridge/src/child.rs)')
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_shared_task_that_its_child_ended_at_its_deadline_has_one_span_with_its_timeout(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'HORSIES_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                run = await _sent(app, apps.shared_timeout_2s, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
                out = await _end(app, run)
                spans = await _spans_named(collector, 'lv_shared_timeout_2s')
    finally:
        server.shutdown()
    assert _failure_code(out) is horsies.BuiltInCode.TASK_TIMEOUT
    assert len(spans) == 1, spans
    assert spans[0].attributes['error.type'] == 'TASK_TIMEOUT'
    assert spans[0].attributes['horsies.execution'] in {'SHARED_ASYNC', 'shared_async'}
