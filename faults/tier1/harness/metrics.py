"""HTTP client and pure Prometheus parser for the worker public metrics/probe endpoint.

Connects to the worker container's ``--metrics-listen`` address on the private Docker
network (e.g. ``http://worker:9100``) to read public ``/livez``, ``/readyz``, and
``/metrics`` responses without touching container logs or internal database tables.
"""

from __future__ import annotations

import re
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from faults.tier1.harness.http_error_body import read_error_body

DEFAULT_METRICS_TIMEOUT_S: Final = 3.0
FLEET_QUERY_NAMES: Final[tuple[str, ...]] = (
    'queue_tasks',
    'oldest_waiting',
    'wake_up_backlog',
    'workers',
    'class_coverage',
    'workflows',
    'open_waits',
    'schedules',
)
# The gauges that the fleet collector writes from the answers of its queries: the metrics with the recorder "fleet collector"
# of core/telemetry/src/telemetry/catalog_snapshot.txt, less the three about the queries themselves. Pinned in the unit tests.
# A query that fails writes none of its gauges (core/src/cluster_gauges/fleet.rs).
FLEET_STATE_GAUGES: Final[frozenset[str]] = frozenset({
    'perennial_queue_tasks',
    'perennial_queue_waiting_more_than',
    'perennial_queue_oldest_waiting_age_seconds',
    'perennial_workflow_wake_ups_waiting',
    'perennial_workflow_wake_ups_oldest_waiting_age_seconds',
    'perennial_fleet_workers',
    'perennial_fleet_workers_telemetry_down',
    'perennial_fleet_seats',
    'perennial_fleet_seats_in_use',
    'perennial_fleet_unserved_classes',
    'perennial_workflows',
    'perennial_workflow_open_waits',
    'perennial_schedule_last_run_age_seconds',
})
# The state gauges that an answered query always writes, also on an empty database: one series for each worker state and for
# each kind of wait.
FLEET_STATE_GAUGES_ALWAYS_WRITTEN: Final[frozenset[str]] = frozenset({
    'perennial_fleet_workers',
    'perennial_workflow_open_waits',
})

_SAMPLE_LINE_RE: Final = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)'
    r'(?:\{([^}]*)\})?'
    r'\s+([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|[+-]?Inf|NaN)'
    r'(?:\s+\d+)?\s*$',
)
_LABEL_PAIR_RE: Final = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


@dataclass(frozen=True, slots=True)
class WorkerProbeResponse:
    """HTTP response from a worker ``/livez`` or ``/readyz`` endpoint."""

    status: int
    body: str


def _unescape_label_value(raw: str) -> str:
    return raw.replace('\\n', '\n').replace('\\"', '"').replace('\\\\', '\\')


def _parse_labels(raw_labels: str | None) -> dict[str, str]:
    if not raw_labels:
        return {}
    return {
        match.group(1): _unescape_label_value(match.group(2))
        for match in _LABEL_PAIR_RE.finditer(raw_labels)
    }


def parse_prometheus_counter_sum(
    text: str,
    metric_name: str,
    *,
    labels: Mapping[str, str] | None = None,
) -> float:
    """Return the sum of Prometheus sample values for ``metric_name`` matching ``labels``. Pure."""
    required = dict(labels) if labels else {}
    total = 0.0
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith('#'):
            continue
        match = _SAMPLE_LINE_RE.match(line)
        if match is None or match.group(1) != metric_name:
            continue
        sample_labels = _parse_labels(match.group(2))
        if any(sample_labels.get(k) != v for k, v in required.items()):
            continue
        total += float(match.group(3))
    return total


def parse_claim_passes(text: str) -> dict[str, int]:
    """Parse ``perennial_worker_claim_passes_total`` counts by result label. Pure."""
    return {
        result: int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'perennial_worker_claim_passes_total',
                    labels={'result': result},
                ),
            ),
        )
        for result in ('claimed', 'empty', 'failed')
    }


def parse_unstarted_released(text: str) -> dict[str, int]:
    """Parse ``perennial_finalize_unstarted_released_total`` counts by ``from`` label. Pure."""
    return {
        src: int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'perennial_finalize_unstarted_released_total',
                    labels={'from': src},
                ),
            ),
        )
        for src in ('claimed', 'running')
    }


@dataclass(frozen=True, slots=True)
class FleetMetricsSnapshot:
    """Parsed fleet collector Prometheus metrics from ``GET /metrics``."""

    failed_by_query: Mapping[str, int]
    errors_by_query: Mapping[str, int]
    state_gauges: frozenset[str]

    @property
    def failed_queries_count(self) -> int:
        return sum(1 for v in self.failed_by_query.values() if v == 1)

    @property
    def healthy_queries_count(self) -> int:
        return sum(1 for v in self.failed_by_query.values() if v == 0)

    @property
    def total_errors(self) -> int:
        return sum(self.errors_by_query.values())


def parse_fleet_metrics(text: str) -> FleetMetricsSnapshot:
    """Parse fleet collector failure gauges and error counters, and the names of its state gauges. Pure."""
    failed: dict[str, int] = {}
    errors: dict[str, int] = {}
    state_gauges: set[str] = set()

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith('#'):
            continue
        match = _SAMPLE_LINE_RE.match(line)
        if match is None:
            continue
        name = match.group(1)
        sample_labels = _parse_labels(match.group(2))
        val = float(match.group(3))
        if name == 'perennial_fleet_query_failed':
            query = sample_labels.get('query')
            if query:
                failed[query] = int(round(val))
        elif name == 'perennial_fleet_query_errors_total':
            query = sample_labels.get('query')
            if query:
                errors[query] = int(round(val))
        elif name in FLEET_STATE_GAUGES:
            state_gauges.add(name)

    return FleetMetricsSnapshot(
        failed_by_query=failed,
        errors_by_query=errors,
        state_gauges=frozenset(state_gauges),
    )


def parse_recovery_pass_failures(text: str, *, step: str) -> int:
    """Parse ``perennial_recovery_pass_failures_total`` for one recovery ``step``. Pure."""
    return int(
        round(
            parse_prometheus_counter_sum(
                text,
                'perennial_recovery_pass_failures_total',
                labels={'step': step},
            ),
        ),
    )


def parse_recovery_tasks(text: str, *, action: str) -> int:
    """Parse ``perennial_recovery_rows_total`` for one recovery ``action``. Pure."""
    return int(
        round(
            parse_prometheus_counter_sum(
                text,
                'perennial_recovery_rows_total',
                labels={'action': action},
            ),
        ),
    )


def parse_held_ends(text: str) -> int:
    """Parse ``perennial_end_path_held_ends`` gauge value from worker ``/metrics``. Pure."""
    return int(round(parse_prometheus_counter_sum(text, 'perennial_end_path_held_ends')))


def parse_finalize_span_ended_total(text: str) -> int:
    """Parse ``perennial_end_path_span_ended_total`` counter value from worker ``/metrics``. Pure."""
    return int(round(parse_prometheus_counter_sum(text, 'perennial_end_path_span_ended_total')))


def parse_task_run_duration_count(text: str, *, task_name: str) -> int:
    """Parse ``perennial_task_run_duration_seconds_count`` for one ``task`` label from worker ``/metrics``. Pure."""
    return int(
        round(
            parse_prometheus_counter_sum(
                text,
                'perennial_task_run_duration_seconds_count',
                labels={'task': task_name},
            ),
        ),
    )


def parse_children_replaced(text: str, *, execution: str) -> int:
    """Parse ``perennial_worker_children_replaced_total`` sum for one ``execution`` class. Pure."""
    return int(
        round(
            parse_prometheus_counter_sum(
                text,
                'perennial_worker_children_replaced_total',
                labels={'execution': execution},
            ),
        ),
    )


class WorkerMetricsClient:
    """Thin stdlib HTTP client for a worker's public ``/livez``, ``/readyz``, and ``/metrics``."""

    def __init__(self, base_url: str, *, timeout_s: float = DEFAULT_METRICS_TIMEOUT_S) -> None:
        self._base_url = base_url.rstrip('/')
        self._timeout_s = timeout_s

    def _get(self, path: str) -> WorkerProbeResponse:
        url = f'{self._base_url}{path}'
        req = urllib.request.Request(url, method='GET')
        try:
            with urllib.request.urlopen(req, timeout=self._timeout_s) as resp:
                body = resp.read().decode('utf-8', errors='replace')
                return WorkerProbeResponse(status=int(resp.status), body=body)
        except urllib.error.HTTPError as exc:
            body = read_error_body(exc, method='GET', url=url).decode('utf-8', errors='replace')
            return WorkerProbeResponse(status=int(exc.code), body=body)

    def get_livez(self) -> WorkerProbeResponse:
        return self._get('/livez')

    def get_readyz(self) -> WorkerProbeResponse:
        return self._get('/readyz')

    def get_metrics_text(self) -> str:
        resp = self._get('/metrics')
        if resp.status != 200:
            raise RuntimeError(
                f'GET {self._base_url}/metrics returned HTTP {resp.status}: {resp.body[:200]}',
            )
        return resp.body
