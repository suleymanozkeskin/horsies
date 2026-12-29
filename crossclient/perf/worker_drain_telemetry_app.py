"""The app module that ``perennial worker`` loads in a drain with tracing: the
levels ``tracing``, ``handler`` and ``worker-ended-spans``.

The worker process and each of its children import this module
(``TELEMETRY_APP_LOCATOR`` in ``telemetry_levels.py``). It builds the app of
the drain from the environment variables that the harness sets. The harness
does not import it.
"""

from __future__ import annotations

from crossclient.perf.telemetry_apps import telemetry_drain_app
from crossclient.perf.telemetry_levels import (
    app_telemetry_from_environment,
    metrics_listen_from_environment,
    otlp_trace_endpoint_from_environment,
)
from crossclient.perf.worker_drain import (
    configure_worker_logging,
    drain_dsn_from_environment,
)

configure_worker_logging()
app = telemetry_drain_app(
    drain_dsn_from_environment(),
    app_telemetry_from_environment(),
    with_worker=True,
    metrics_listen=metrics_listen_from_environment(),
    otlp_endpoint=otlp_trace_endpoint_from_environment(),
).app
