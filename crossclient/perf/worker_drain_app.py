"""The app module that ``perennial worker`` loads in the ``claim-finish`` scenario
at levels without tracing (``off``, ``metrics``, ``scraped``).

The worker process and each of its children import this module
(``OFF_APP_LOCATOR`` in ``telemetry_levels.py``). It builds the app of the
drain from the environment variables that the harness sets. The harness does
not import it.
"""

from __future__ import annotations

from crossclient.perf.telemetry_levels import metrics_listen_from_environment
from crossclient.perf.worker_drain import (
    configure_worker_logging,
    drain_app,
    drain_dsn_from_environment,
)

configure_worker_logging()
app = drain_app(
    drain_dsn_from_environment(),
    with_worker=True,
    metrics=metrics_listen_from_environment(),
).app
