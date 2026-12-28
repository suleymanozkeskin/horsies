"""The apps of the telemetry levels with tracing, the OpenTelemetry SDK
providers that discard what they get, and a local discarding OTLP/HTTP trace
receiver for worker span export.

Only a level with tracing imports this module: the level ``off`` imports
neither OpenTelemetry nor this module (``telemetry_levels.py``).
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from functools import cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import assert_never

from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SpanExporter,
    SpanExportResult,
)

from perennial import (
    Database,
    Err,
    FeedEvent,
    Perennial,
    MetricsEndpoint,
    Ok,
    Telemetry,
)

from crossclient.perf.public_calls import public_call_definitions
from crossclient.perf.telemetry_levels import (
    AppTelemetry,
    ListenOn,
    otlp_trace_endpoint_from_environment,
)
from crossclient.perf.worker_drain import (
    DrainApp,
    DrainSender,
    drain_definitions,
    drain_worker_config,
)


class DiscardingSpanExporter(SpanExporter):
    """A span exporter that takes every batch and keeps nothing."""

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        _ = spans
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        return None

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        _ = timeout_millis
        return True


class _DiscardingOtlpHandler(BaseHTTPRequestHandler):
    """Accepts every OTLP/HTTP trace batch with 200 OK and discards its body."""

    def do_POST(self) -> None:
        length = int(self.headers.get('Content-Length', '0'))
        if length > 0:
            _ = self.rfile.read(length)
        self.send_response(200)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        _ = (format, args)


class DiscardingOtlpReceiver:
    """A local HTTP server on ``127.0.0.1`` that accepts OTLP/HTTP trace posts
    and discards them, so worker span export pays its serialization and local
    HTTP cost without an external collector."""

    def __init__(self, host: str = '127.0.0.1', port: int = 0) -> None:
        self._server = ThreadingHTTPServer((host, port), _DiscardingOtlpHandler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name='perf-otlp-receiver',
            daemon=True,
        )
        self.url = f'http://{host}:{self._server.server_port}/v1/traces'

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(5.0)


@cache
def install_discarding_providers() -> None:
    """Set the global tracer provider and meter provider of this process to
    the SDK providers that discard. Once per process: a second call does
    nothing."""
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(BatchSpanProcessor(DiscardingSpanExporter()))
    trace.set_tracer_provider(tracer_provider)
    metrics.set_meter_provider(MeterProvider(metric_readers=[InMemoryMetricReader()]))


def producer_span_factory(span_name: str) -> Callable[[], AbstractContextManager[object]]:
    """A context manager factory that opens an active span for each producer
    call, so ``perennial.core.telemetry`` stores its W3C trace carrier."""
    install_discarding_providers()
    tracer = trace.get_tracer('perennial.perf')

    def _open() -> AbstractContextManager[object]:
        return tracer.start_as_current_span(span_name)

    return _open


def perf_notice_handler(event: FeedEvent) -> None:
    """The notice handler of the ``handler`` level: it returns at once, so a
    cell measures the delivery of events, not the work of a handler."""
    _ = event


def telemetry_drain_app(
    dsn: str,
    app_telemetry: AppTelemetry,
    *,
    with_worker: bool = True,
    metrics_listen: ListenOn | None = None,
    otlp_endpoint: str | None = None,
) -> DrainApp:
    """The app of a drain with ``app_telemetry``. No I/O until ``serve()`` or
    the first send."""
    match app_telemetry:
        case AppTelemetry.NONE:
            raise AssertionError('an app with no telemetry is not built here')
        case (
            AppTelemetry.TRACING
            | AppTelemetry.TRACING_AND_HANDLER
            | AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS
        ):
            endpoint = (
                otlp_endpoint
                if otlp_endpoint is not None
                else otlp_trace_endpoint_from_environment()
            )
            metrics_cfg = (
                MetricsEndpoint(host=metrics_listen.host, port=metrics_listen.port)
                if metrics_listen is not None
                else None
            )
            created = Perennial.create(
                drain_definitions(),
                database=Database(url=dsn),
                worker=drain_worker_config() if with_worker else None,
                telemetry=Telemetry(
                    metrics=metrics_cfg,
                    otlp_trace_endpoint=endpoint if with_worker else None,
                ),
            )
            match created:
                case Ok(value=app):
                    pass
                case Err(error=invalid):
                    raise RuntimeError(f'Perennial.create refused: {invalid}')
            if with_worker and app_telemetry in (
                AppTelemetry.TRACING_AND_HANDLER,
                AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS,
            ):
                app.ops.on_notice(perf_notice_handler)
            return DrainApp(
                app=app,
                span_factory=producer_span_factory('perf.drain.send'),
            )
        case _ as unreachable:
            assert_never(unreachable)


def open_telemetry_drain_sender(dsn: str, app_telemetry: AppTelemetry) -> DrainSender:
    """The sender of the drains of ``app_telemetry``, in the harness process.
    Sets the discarding providers of this process, so each send makes its
    span and stores its trace carrier, as the producer of a traced app does.
    No I/O."""
    install_discarding_providers()
    return DrainSender(telemetry_drain_app(dsn, app_telemetry, with_worker=False))


def telemetry_public_app(dsn: str, app_telemetry: AppTelemetry) -> Perennial:
    """The app of a public call with ``app_telemetry``, in the harness
    process. Sets the discarding providers of this process. No I/O."""
    match app_telemetry:
        case AppTelemetry.NONE:
            raise AssertionError('an app with no telemetry is not built here')
        case (
            AppTelemetry.TRACING
            | AppTelemetry.TRACING_AND_HANDLER
            | AppTelemetry.TRACING_HANDLER_AND_WORKER_ENDED_SPANS
        ):
            install_discarding_providers()
            created = Perennial.create(
                public_call_definitions(),
                database=Database(url=dsn),
            )
            match created:
                case Ok(value=app):
                    return app
                case Err(error=invalid):
                    raise RuntimeError(f'Perennial.create refused: {invalid}')
        case _ as unreachable:
            assert_never(unreachable)
