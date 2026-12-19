# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Collector stand-in and OTLP/HTTP protobuf span reads for OBS-03.

The collector listens on 127.0.0.1 with an ephemeral port, reads each POST body and answers 200. The span parser reads
the OTLP protobuf fields the scenario asserts: trace id, span id, parent span id, name and string/integer attributes.
"""

from __future__ import annotations

import http.server
import threading
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Final

from tests.e2e.scenarios.harness import wait_until


@dataclass(frozen=True)
class CollectedEvent:
    name: str
    time_unix_nano: int
    attributes: dict[str, str | int]


@dataclass(frozen=True)
class CollectedSpan:
    trace_id: str
    span_id: str
    parent_span_id: str
    name: str
    attributes: dict[str, str | int]
    events: tuple[CollectedEvent, ...] = ()


def _varint(data: bytes, at: int) -> tuple[int, int]:
    shift = 0
    value = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, at
        shift += 7


def _fields(data: bytes) -> list[tuple[int, int, Any]]:
    at = 0
    found: list[tuple[int, int, Any]] = []
    while at < len(data):
        key, at = _varint(data, at)
        number, wire = key >> 3, key & 7
        match wire:
            case 0:
                value, at = _varint(data, at)
            case 2:
                length, at = _varint(data, at)
                value, at = data[at : at + length], at + length
            case 1:
                value, at = data[at : at + 8], at + 8
            case 5:
                value, at = data[at : at + 4], at + 4
            case _:
                raise AssertionError(f'protobuf wire type {wire}')
        found.append((number, wire, value))
    return found


def _attribute(entry: bytes) -> tuple[str, str | int]:
    key: str = ''
    value: str | int = ''
    for number, _, content in _fields(entry):
        if number == 1:
            key = content.decode()
        if number == 2:
            for vnumber, _, vcontent in _fields(content):
                if vnumber == 1:
                    value = vcontent.decode()
                elif vnumber == 3:
                    value = vcontent
    return key, value


def _event_of(event: bytes) -> CollectedEvent:
    name = ''
    time_unix_nano = 0
    attributes: dict[str, str | int] = {}
    for number, wire, content in _fields(event):
        match number:
            case 1:
                time_unix_nano = int.from_bytes(content, 'little') if wire == 1 else int(content)
            case 2:
                name = content.decode()
            case 3:
                key, value = _attribute(content)
                attributes[key] = value
            case _:
                pass
    return CollectedEvent(name=name, time_unix_nano=time_unix_nano, attributes=attributes)


def _span_of(span: bytes) -> CollectedSpan:
    trace_id, span_id, parent_span_id, name = '', '', '', ''
    attributes: dict[str, str | int] = {}
    events: list[CollectedEvent] = []
    for number, _, content in _fields(span):
        match number:
            case 1:
                trace_id = content.hex()
            case 2:
                span_id = content.hex()
            case 4:
                parent_span_id = content.hex()
            case 5:
                name = content.decode()
            case 9:
                key, value = _attribute(content)
                attributes[key] = value
            case 11:
                events.append(_event_of(content))
            case _:
                pass
    return CollectedSpan(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent_span_id,
        name=name,
        attributes=attributes,
        events=tuple(events),
    )


def spans_of(body: bytes) -> list[CollectedSpan]:
    """Every span of one OTLP ExportTraceServiceRequest body."""
    spans: list[CollectedSpan] = []
    for number, _, resource in _fields(body):
        if number != 1:
            continue
        for rnumber, _, scope in _fields(resource):
            if rnumber != 2:
                continue
            for snumber, _, span in _fields(scope):
                if snumber == 2:
                    spans.append(_span_of(span))
    return spans


@dataclass
class Collector:
    """A local collector stand-in on 127.0.0.1 with appended POST bodies."""

    endpoint: str
    _bodies: list[bytes] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def add(self, body: bytes) -> None:
        with self._lock:
            self._bodies.append(body)

    def spans(self) -> list[CollectedSpan]:
        with self._lock:
            bodies = list(self._bodies)
        return [span for body in bodies for span in spans_of(body)]


class _CollectorServer(http.server.ThreadingHTTPServer):
    daemon_threads = True


def start_collector() -> tuple[_CollectorServer, Collector]:
    holder: list[Collector] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - the name the server calls
            length = int(self.headers.get('Content-Length', '0'))
            holder[0].add(self.rfile.read(length))
            self.send_response(200)
            self.send_header('Content-Type', 'application/x-protobuf')
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = _CollectorServer(('127.0.0.1', 0), Handler)
    port = server.server_address[1]
    collector = Collector(endpoint=f'http://127.0.0.1:{port}/v1/traces')
    holder.append(collector)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, collector


def close_collector(server: _CollectorServer) -> None:
    server.shutdown()
    server.server_close()


async def wait_for_spans(collector: Collector, count: int, *, bound: timedelta) -> list[CollectedSpan]:
    async def read() -> list[CollectedSpan] | None:
        spans = collector.spans()
        return spans if len(spans) >= count else None

    return await wait_until(read, bound=bound, what=f'{count} exported spans at the collector')


PAYLOAD_LIKE_KEYS: Final = ('input', 'output', 'result', 'payload', 'value', 'approver')
"""Attribute key words that would carry user data: a span carries only ids, names, numbers and codes."""


def check_no_payload_attributes(spans: list[CollectedSpan], sentinels: tuple[str, ...]) -> None:
    """No span or event attribute has a payload-like key or carries a sentinel text of the scenario input."""
    for span in spans:
        for key, value in span.attributes.items():
            assert not any(word in key.lower() for word in PAYLOAD_LIKE_KEYS), (span.name, key, value)
            text = str(value)
            for sentinel in sentinels:
                assert sentinel not in text, (span.name, key, text)
        assert not any(sentinel in span.name for sentinel in sentinels), span.name
        for event in span.events:
            assert not any(sentinel in event.name for sentinel in sentinels), event.name
            for key, value in event.attributes.items():
                assert not any(word in key.lower() for word in PAYLOAD_LIKE_KEYS), (span.name, event.name, key, value)
                text = str(value)
                for sentinel in sentinels:
                    assert sentinel not in text, (span.name, event.name, key, text)
