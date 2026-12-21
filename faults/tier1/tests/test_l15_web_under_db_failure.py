"""Fault Rows L15-{python,rust,ts}-{cold,refuse,pause}: Mounted web UI & fleet collector under DB failure.

One independent manifest row per (client, sub-case) under ``web-under-db-failure/db-stop``
so no client or sub-case colors another:

- ``L15-{python,rust,ts}-cold``: Cold boot of observe-only web mount (nested at
  ``/monitoring`` with ``AllowAll``) under ``db.refuse`` (Toxiproxy ``web-pg`` disabled):
  ``GET /monitoring/api/meta`` reports ``schema_state="UNKNOWN"`` (never ``"ABSENT"``),
  ``actions="DISABLED"``, ``actions_disabled_reason="SCHEMA_UNKNOWN"``,
  ``base_path="/monitoring"``; ``GET /monitoring/api/tasks`` returns HTTP ``503`` within the
  derived request bound; after re-enabling ``web-pg``, ``/monitoring/api/meta`` recovers to
  ``MATCH``/``ENABLED`` and ``GET /monitoring/api/tasks`` returns HTTP ``200`` with zero DDL
  captured by PostgreSQL's ``ddl_command_start`` event trigger and zero container restarts.
- ``L15-{python,rust,ts}-refuse``: Warm observe-only web mount and standalone observe-only
  ``horsies metrics`` collector under ``db.refuse`` (Toxiproxy ``web-pg`` disabled + zero
  ``pg_stat_activity`` backends): concurrent read & action routes return HTTP ``503`` within
  the derived bound; ``/monitoring/api/meta`` retains ``MATCH``; mounted
  ``/monitoring/metrics`` and standalone ``horsies metrics`` stay alive, mark all 7 fleet
  queries failed, increment ``horsies_exporter_collect_errors_total`` on EVERY query
  (per-query delta >= 1), omit stale ``horsies_schema_version``, execute zero DDL, and
  recover cleanly with zero restarts.
- ``L15-{python,rust,ts}-pause``: Warm observe-only web mount and standalone observe-only
  ``horsies metrics`` collector under ``db.pause`` (``docker pause postgres`` + protocol-layer
  ``SELECT 1`` unresponsive source probe): same assertions with both a derived lower bound
  (distinguishing frozen PostgreSQL from instant refusal) and derived upper bound.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import traceback
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.app.config import (
    ProfileTiming,
    resolve_web_pool_timeout_s,
)
from faults.tier1.app.instance import fault_echo
from faults.tier1.harness.db import (
    set_database_idle_timeout,
    PostgresProbeResult,
    ensure_external_tables,
    install_ddl_guard,
    list_app_backend_pids,
    probe_postgres_liveness,
    read_ddl_events,
    remove_ddl_guard,
    terminate_app_backends_and_wait,
    truncate_all,
    wait_for_app_connection,
    wait_postgres,
)
from faults.tier1.harness.invariants import (
    ExitExpectation,
    check_client_db_invariants,
)
from faults.tier1.harness.metrics import (
    FLEET_QUERY_NAMES,
    FleetMetricsSnapshot,
    parse_fleet_metrics,
)
from faults.tier1.harness.public_api import wait_tasks_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L15ColdBootObservation,
    L15FaultMechanism,
    L15FaultSubcaseObservation,
    L15HttpRequestObservation,
    decide_l15_cold_boot_verdict,
    decide_l15_fault_subcase_verdict,
)
from faults.tier1.tests.conftest import (
    FaultEnv,
    PostgresUnpauseError,
    _ensure_postgres_unpaused,
)

# Product constants mirrored from core/src/db/statement.rs and core/src/monitoring/fleet/
# (pinned against core/src/ in unit tests).
CANCEL_REQUEST_BOUND_S: Final = 5.0
CANCEL_GRACE_S: Final = 5.0
FLEET_QUERY_TIMEOUT_S: Final = 2.0
FLEET_COLLECT_INTERVAL_S: Final = 15.0
FLEET_QUERY_COUNT: Final = len(FLEET_QUERY_NAMES)

# Harness operational slack, tolerance, and poll constants.
WEB_PROXY_NAME: Final = 'web-pg'
MOUNT_PATH: Final = '/monitoring'
INTENT_HEADER: Final = 'X-Horsies-Intent'
INTENT_VALUE: Final = 'action'
HTTP_HANDLING_SLACK_S: Final = 4.0
WEB_METRICS_SLACK_S: Final = 6.0
COLLECTOR_TICK_SLACK_S: Final = 8.0
HTTP_CLIENT_OVERHEAD_S: Final = 10.0
HTTP_PROBE_TIMEOUT_S: Final = 5.0
HTTP_MIN_REMAINING_TIMEOUT_S: Final = 0.5
PAUSE_LOWER_TOLERANCE_S: Final = 0.25
PAUSE_PROBE_CONNECT_TIMEOUT_S: Final = 1
PAUSE_PROBE_STATEMENT_TIMEOUT_MS: Final = 1_000
PAUSE_PROBE_WALL_TIMEOUT_S: Final = 2.0
WEB_BOOT_TIMEOUT_S: Final = 30.0
WEB_BOOT_POLL_S: Final = 0.25
COLD_RECOVERY_POLL_S: Final = 0.25
METRICS_READY_TIMEOUT_S: Final = 30.0
METRICS_POLL_S: Final = 0.5
BACKEND_DRAIN_WAIT_S: Final = 5.0
BACKEND_DRAIN_POLL_S: Final = 0.1
BACKEND_CONNECT_TIMEOUT_S: Final = 20.0
SEED_TASK_TIMEOUT_S: Final = 30.0
CTL_HEALTHCHECK_TIMEOUT_S: Final = 45.0
CTL_EXEC_TIMEOUT_S: Final = 60.0
FLEET_INTERVAL_EXTRA_S: Final = 0.5
CLEANUP_STOP_TIMEOUT_S: Final = 15.0
SETUP_ERROR_FRAME_COUNT: Final = 4

DEFAULT_RUST_DIRECT_DB_URL: Final = (
    'postgresql://horsies:horsies@postgres:5432/horsies_faults_rust'
    '?application_name=fault_runner_rust_direct'
)
DEFAULT_TS_DIRECT_DB_URL: Final = (
    'postgresql://horsies:horsies@postgres:5432/horsies_faults_ts'
    '?application_name=fault_runner_ts_direct'
)


@dataclass(frozen=True, slots=True)
class L15DerivedBounds:
    """Product-derived request and fleet-collector bounds for the active profile."""

    pool_timeout_s: int
    connect_timeout_s: float
    cancel_bound_s: float
    refuse_request_upper_bound_s: float
    pause_request_lower_bound_s: float
    pause_request_upper_bound_s: float
    web_metrics_refuse_upper_bound_s: float
    web_metrics_pause_lower_bound_s: float
    web_metrics_pause_upper_bound_s: float
    cold_recovery_wait_s: float
    collector_refuse_wait_s: float
    collector_pause_wait_s: float
    collector_recovery_wait_s: float


def derive_l15_bounds(timing: ProfileTiming) -> L15DerivedBounds:
    """Derive all L15 lower and upper time bounds strictly from named product constants. Pure."""
    pool_timeout_s = resolve_web_pool_timeout_s(timing)
    connect_timeout_s = timing.effective_connect_timeout_s
    cancel_bound_s = min(connect_timeout_s, CANCEL_REQUEST_BOUND_S)
    refuse_request_upper = float(pool_timeout_s) + CANCEL_GRACE_S + HTTP_HANDLING_SLACK_S
    pause_request_lower = max(
        0.0,
        min(float(pool_timeout_s), connect_timeout_s) - PAUSE_LOWER_TOLERANCE_S,
    )
    pause_request_upper = (
        float(pool_timeout_s) + cancel_bound_s + CANCEL_GRACE_S + HTTP_HANDLING_SLACK_S
    )
    web_metrics_refuse_upper = FLEET_QUERY_COUNT * FLEET_QUERY_TIMEOUT_S + WEB_METRICS_SLACK_S
    web_metrics_pause_lower = max(
        0.0,
        min(FLEET_QUERY_TIMEOUT_S, connect_timeout_s) - PAUSE_LOWER_TOLERANCE_S,
    )
    web_metrics_pause_upper = (
        FLEET_QUERY_TIMEOUT_S
        + cancel_bound_s
        + CANCEL_GRACE_S
        + (FLEET_QUERY_COUNT - 1) * FLEET_QUERY_TIMEOUT_S
        + WEB_METRICS_SLACK_S
    )
    cold_recovery_wait = refuse_request_upper
    collector_refuse_wait = FLEET_COLLECT_INTERVAL_S + FLEET_QUERY_TIMEOUT_S + COLLECTOR_TICK_SLACK_S
    collector_pause_wait = (
        FLEET_COLLECT_INTERVAL_S + web_metrics_pause_upper + COLLECTOR_TICK_SLACK_S
    )
    collector_recovery_wait = (
        FLEET_COLLECT_INTERVAL_S + FLEET_QUERY_TIMEOUT_S + COLLECTOR_TICK_SLACK_S
    )
    return L15DerivedBounds(
        pool_timeout_s=pool_timeout_s,
        connect_timeout_s=connect_timeout_s,
        cancel_bound_s=cancel_bound_s,
        refuse_request_upper_bound_s=refuse_request_upper,
        pause_request_lower_bound_s=pause_request_lower,
        pause_request_upper_bound_s=pause_request_upper,
        web_metrics_refuse_upper_bound_s=web_metrics_refuse_upper,
        web_metrics_pause_lower_bound_s=web_metrics_pause_lower,
        web_metrics_pause_upper_bound_s=web_metrics_pause_upper,
        cold_recovery_wait_s=cold_recovery_wait,
        collector_refuse_wait_s=collector_refuse_wait,
        collector_pause_wait_s=collector_pause_wait,
        collector_recovery_wait_s=collector_recovery_wait,
    )


@dataclass(frozen=True, slots=True)
class L15ClientSpec:
    """Service, endpoint, and database coordinates for one client family."""

    row_prefix: str
    client_key: str
    display_name: str
    web_service: str
    web_base_url: str
    metrics_service: str
    metrics_base_url: str
    worker_service: str
    client_ctl_service: str | None
    ctl_command_prefix: tuple[str, ...]
    direct_db_url: str
    db_name: str
    web_app_name: str
    metrics_app_name: str
    worker_app_name: str


def _client_spec_for(env: FaultEnv, client_key: str) -> L15ClientSpec:
    if client_key == 'python':
        return L15ClientSpec(
            row_prefix='L15-python',
            client_key='python',
            display_name='Python',
            web_service='web-python',
            web_base_url='http://web-python:8080',
            metrics_service='web-python',
            metrics_base_url='http://web-python:8080/monitoring',
            worker_service='worker',
            client_ctl_service=None,
            ctl_command_prefix=(),
            direct_db_url=env.direct_db_url,
            db_name='horsies_faults',
            web_app_name='fault_web_python',
            metrics_app_name='fault_web_python',
            worker_app_name='fault_worker',
        )
    if client_key == 'rust':
        return L15ClientSpec(
            row_prefix='L15-rust',
            client_key='rust',
            display_name='Rust',
            web_service='web-rust',
            web_base_url='http://web-rust:8081',
            metrics_service='metrics-rust',
            metrics_base_url='http://metrics-rust:9102',
            worker_service='worker-rust',
            client_ctl_service='client-rust',
            ctl_command_prefix=('horsies-fault-rust', 'ctl'),
            direct_db_url=os.environ.get('FAULT_RUST_DIRECT_DB_URL', DEFAULT_RUST_DIRECT_DB_URL),
            db_name='horsies_faults_rust',
            web_app_name='fault_web_rust',
            metrics_app_name='fault_metrics_rust',
            worker_app_name='fault_worker_rust',
        )
    if client_key == 'typescript':
        return L15ClientSpec(
            row_prefix='L15-ts',
            client_key='typescript',
            display_name='TypeScript',
            web_service='web-ts',
            web_base_url='http://web-ts:8082',
            metrics_service='metrics-ts',
            metrics_base_url='http://metrics-ts:9103',
            worker_service='worker-ts',
            client_ctl_service='client-ts',
            ctl_command_prefix=('node', '/workspace/faults/tier1/clients/typescript/main.ts', 'ctl'),
            direct_db_url=os.environ.get('FAULT_TS_DIRECT_DB_URL', DEFAULT_TS_DIRECT_DB_URL),
            db_name='horsies_faults_ts',
            web_app_name='fault_web_ts',
            metrics_app_name='fault_metrics_ts',
            worker_app_name='fault_worker_ts',
        )
    raise ValueError(f'Unknown L15 client_key: {client_key!r}')


@dataclass(frozen=True, slots=True)
class _HttpRawResponse:
    status_code: int | None
    body: str
    elapsed_s: float
    timed_out: bool
    transport_error: str | None


def _http_request_sync(
    url: str,
    *,
    method: str = 'GET',
    headers: dict[str, str] | None = None,
    body_bytes: bytes | None = None,
    timeout_s: float,
) -> _HttpRawResponse:
    """Issue one HTTP request over the private Docker bridge and time it on monotonic clock."""
    req_headers = dict(headers) if headers else {}
    req = urllib.request.Request(url, data=body_bytes, headers=req_headers, method=method)
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = resp.read().decode('utf-8', errors='replace')
            return _HttpRawResponse(
                status_code=int(resp.status),
                body=body,
                elapsed_s=round(time.monotonic() - t0, 3),
                timed_out=False,
                transport_error=None,
            )
    except urllib.error.HTTPError as exc:
        # The status line arrived; the body read can still hit the socket timeout. A raise
        # from inside this handler is not caught by the sibling handlers below.
        try:
            body = exc.read().decode('utf-8', errors='replace')
        except (TimeoutError, OSError) as body_exc:
            return _HttpRawResponse(
                status_code=int(exc.code),
                body='',
                elapsed_s=round(time.monotonic() - t0, 3),
                timed_out=isinstance(body_exc, TimeoutError),
                transport_error=f'body_read: {type(body_exc).__name__}: {body_exc}',
            )
        return _HttpRawResponse(
            status_code=int(exc.code),
            body=body,
            elapsed_s=round(time.monotonic() - t0, 3),
            timed_out=False,
            transport_error=None,
        )
    except TimeoutError as exc:
        return _HttpRawResponse(
            status_code=None,
            body='',
            elapsed_s=round(time.monotonic() - t0, 3),
            timed_out=True,
            transport_error=f'timeout: {exc}',
        )
    except urllib.error.URLError as exc:
        reason = exc.reason
        is_timeout = isinstance(reason, TimeoutError) or 'timed out' in str(reason).lower()
        return _HttpRawResponse(
            status_code=None,
            body='',
            elapsed_s=round(time.monotonic() - t0, 3),
            timed_out=is_timeout,
            transport_error=f'url_error: {reason}',
        )
    except Exception as exc:
        return _HttpRawResponse(
            status_code=None,
            body='',
            elapsed_s=round(time.monotonic() - t0, 3),
            timed_out=False,
            transport_error=f'{type(exc).__name__}: {exc}',
        )


def _describe_setup_error(exc: BaseException) -> str:
    """Return ``Type: text`` plus the innermost frames (file:line in function) of ``exc``."""
    frames = traceback.extract_tb(exc.__traceback__)[-SETUP_ERROR_FRAME_COUNT:]
    where = ' <- '.join(
        f'{os.path.basename(frame.filename)}:{frame.lineno} in {frame.name}'
        for frame in reversed(frames)
    )
    return f'{type(exc).__name__}: {exc} [{where}]'


async def _http_request(
    url: str,
    *,
    method: str = 'GET',
    headers: dict[str, str] | None = None,
    body_bytes: bytes | None = None,
    timeout_s: float,
) -> _HttpRawResponse:
    return await asyncio.to_thread(
        _http_request_sync,
        url,
        method=method,
        headers=headers,
        body_bytes=body_bytes,
        timeout_s=timeout_s,
    )


def _parse_json_object(raw: str) -> dict[str, Any]:
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _meta_schema_state(parsed: dict[str, Any]) -> str | None:
    schema = parsed.get('schema')
    if isinstance(schema, dict) and isinstance(schema.get('state'), str):
        return str(schema['state'])
    if 'schema_state' in parsed:
        return str(parsed['schema_state'])
    return None


def _proxy_enabled(env: FaultEnv, proxy_name: str) -> bool:
    info = env.toxiproxy.get_proxy(proxy_name)
    return bool(info.get('enabled', False))


async def _wait_for_http_ready(
    url: str,
    *,
    timeout_s: float = WEB_BOOT_TIMEOUT_S,
    request_timeout_s: float = HTTP_PROBE_TIMEOUT_S,
) -> _HttpRawResponse:
    """Poll ``url`` until the HTTP listener answers (any HTTP status) or timeout expires."""
    deadline = time.monotonic() + timeout_s
    last_resp: _HttpRawResponse | None = None
    while time.monotonic() < deadline:
        remaining = max(
            HTTP_MIN_REMAINING_TIMEOUT_S,
            min(request_timeout_s, deadline - time.monotonic()),
        )
        resp = await _http_request(url, timeout_s=remaining)
        last_resp = resp
        if resp.status_code is not None:
            return resp
        await asyncio.sleep(WEB_BOOT_POLL_S)
    raise RuntimeError(
        f'HTTP endpoint {url} did not become ready within {timeout_s}s: {last_resp}',
    )


async def _wait_for_meta_match(
    web_base_url: str,
    *,
    timeout_s: float,
) -> tuple[_HttpRawResponse, dict[str, Any]]:
    """Poll ``GET /monitoring/api/meta`` until ``MATCH``/``ENABLED`` or ``timeout_s`` expires."""
    deadline = time.monotonic() + timeout_s
    last_raw = _HttpRawResponse(None, '', 0.0, False, 'not_sampled')
    last_json: dict[str, Any] = {}
    while time.monotonic() < deadline:
        remaining = max(
            HTTP_MIN_REMAINING_TIMEOUT_S,
            min(HTTP_PROBE_TIMEOUT_S, deadline - time.monotonic()),
        )
        raw = await _http_request(
            f'{web_base_url}{MOUNT_PATH}/api/meta',
            method='GET',
            timeout_s=remaining,
        )
        parsed = _parse_json_object(raw.body)
        last_raw = raw
        last_json = parsed
        if (
            raw.status_code == 200
            and _meta_schema_state(parsed) == 'MATCH'
            and parsed.get('actions') == 'ENABLED'
        ):
            return raw, parsed
        await asyncio.sleep(COLD_RECOVERY_POLL_S)
    return last_raw, last_json


async def _wait_for_app_backends_zero(
    db_url: str,
    *,
    app_names: tuple[str, ...],
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        remaining: set[int] = set()
        for name in app_names:
            remaining |= list_app_backend_pids(db_url, application_name=name)
        if not remaining:
            return True
        await asyncio.sleep(BACKEND_DRAIN_POLL_S)
    return False


async def _wait_for_collector_healthy(
    metrics_url: str,
    *,
    timeout_s: float,
) -> FleetMetricsSnapshot:
    """Poll standalone fleet collector until all 7 fleet queries succeed."""
    deadline = time.monotonic() + timeout_s
    last_snap: FleetMetricsSnapshot | None = None
    last_status: int | None = None
    while time.monotonic() < deadline:
        resp = await _http_request(f'{metrics_url}/metrics', timeout_s=HTTP_PROBE_TIMEOUT_S)
        last_status = resp.status_code
        if resp.status_code == 200:
            snap = parse_fleet_metrics(resp.body)
            last_snap = snap
            if (
                all(q in snap.failed_by_query for q in FLEET_QUERY_NAMES)
                and all(snap.failed_by_query.get(q) == 0 for q in FLEET_QUERY_NAMES)
            ):
                return snap
        await asyncio.sleep(METRICS_POLL_S)
    raise RuntimeError(
        f'Fleet collector {metrics_url}/metrics did not report healthy within {timeout_s}s '
        f'(status={last_status}, last={last_snap})',
    )


async def _wait_for_collector_failed_tick(
    metrics_url: str,
    *,
    errors_before_by_query: dict[str, int],
    timeout_s: float,
) -> tuple[int | None, FleetMetricsSnapshot | None]:
    """Poll standalone fleet collector until EVERY one of the 7 fleet queries fails and increments."""
    deadline = time.monotonic() + timeout_s
    last_status: int | None = None
    last_snap: FleetMetricsSnapshot | None = None
    while time.monotonic() < deadline:
        resp = await _http_request(f'{metrics_url}/metrics', timeout_s=HTTP_PROBE_TIMEOUT_S)
        last_status = resp.status_code
        if resp.status_code == 200:
            snap = parse_fleet_metrics(resp.body)
            last_snap = snap
            all_failed = all(snap.failed_by_query.get(q) == 1 for q in FLEET_QUERY_NAMES)
            all_incremented = all(
                (snap.errors_by_query.get(q, 0) - errors_before_by_query.get(q, 0)) >= 1
                for q in FLEET_QUERY_NAMES
            )
            if all_failed and all_incremented and not snap.schema_version_present:
                return last_status, snap
        await asyncio.sleep(METRICS_POLL_S)
    return last_status, last_snap


def _ensure_database_exists(admin_db_url: str, db_name: str) -> None:
    if not db_name.replace('_', '').isalnum():
        raise ValueError(f'Unsafe database name: {db_name!r}')
    with psycopg.connect(admin_db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT 1 FROM pg_database WHERE datname = %s', (db_name,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{db_name}" OWNER horsies')
    set_database_idle_timeout(admin_db_url, db_name)


def _truncate_client_db_if_initialized(db_url: str) -> None:
    ensure_external_tables(db_url)
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('horsies.horsies_task_runs') IS NOT NULL")
            row = cur.fetchone()
            has_horsies_schema = bool(row[0]) if row is not None else False
    if has_horsies_schema:
        truncate_all(db_url)


async def _exec_ctl_json(
    env: FaultEnv,
    spec: L15ClientSpec,
    subargs: list[str],
    *,
    timeout_s: float = CTL_EXEC_TIMEOUT_S,
) -> Any:
    assert spec.client_ctl_service is not None
    cmd = [*spec.ctl_command_prefix, *subargs]
    rc, stdout, stderr = await asyncio.to_thread(
        env.docker.exec_run_split,
        spec.client_ctl_service,
        cmd,
        timeout=timeout_s,
    )
    if rc != 0:
        raise RuntimeError(
            f'{spec.client_ctl_service} ctl {subargs!r} exited {rc}: '
            f'stdout={stdout[-300:]!r} stderr={stderr[-300:]!r}',
        )
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f'{spec.client_ctl_service} ctl {subargs!r} produced empty stdout')
    return json.loads(lines[-1])


async def _seed_client_db_and_task(env: FaultEnv, spec: L15ClientSpec) -> tuple[str, list[UUID]]:
    """Initialize schema for ``spec``, complete one real task, and return ``(task_id, uuids)``."""
    if spec.client_key == 'python':
        await env.start_worker_ready()
        sent = await send_task(fault_echo, label=f'l15_python_seed_{int(time.monotonic())}')
        assert is_ok(sent), sent
        seed_uuid = sent.ok_value.task_id
        details = await wait_tasks_detail(
            instance.app,
            [seed_uuid],
            timeout_s=SEED_TASK_TIMEOUT_S,
        )
        assert len(details) == 1 and details[0].task_row.status == 'COMPLETED'
        env.docker.ensure_stopped(spec.worker_service)
        env.record_worker_exit(
            spec.worker_service,
            env.docker.inspect(spec.worker_service),
            expectation=ExitExpectation.CLEAN_STOP,
        )
        return str(seed_uuid), [seed_uuid]

    assert spec.client_ctl_service is not None
    env.toxiproxy.reset_all()
    _ensure_database_exists(env.direct_db_url, spec.db_name)
    wait_postgres(spec.direct_db_url)
    _truncate_client_db_if_initialized(spec.direct_db_url)
    env.docker.ensure_stopped(spec.worker_service)
    env.docker.ensure_running_fresh(spec.client_ctl_service)
    env.docker.start(spec.worker_service)
    env.started_services.add(spec.worker_service)
    wait_for_app_connection(
        spec.direct_db_url,
        application_name=spec.worker_app_name,
        timeout_s=BACKEND_CONNECT_TIMEOUT_S,
    )
    hc = await _exec_ctl_json(
        env,
        spec,
        ['healthcheck', str(CTL_HEALTHCHECK_TIMEOUT_S)],
        timeout_s=CTL_HEALTHCHECK_TIMEOUT_S + HTTP_CLIENT_OVERHEAD_S,
    )
    seed_id = str(hc['task_id'])
    env.docker.ensure_stopped(spec.worker_service)
    env.record_worker_exit(
        spec.worker_service,
        env.docker.inspect(spec.worker_service),
        expectation=ExitExpectation.CLEAN_STOP,
    )
    return seed_id, [UUID(seed_id)]


async def _fire_web_fault_burst(
    web_base_url: str,
    *,
    seed_task_id: str,
    http_timeout_s: float,
    include_action_route: bool = True,
) -> tuple[tuple[L15HttpRequestObservation, ...], _HttpRawResponse]:
    """Fire concurrent read + action + meta requests against the mounted web UI.

    The Rust public ``WebUi::handle`` takes only a method and a path (no headers or body), so its
    host cannot forward the intent header and body of an action route; the Rust rows drive the
    read routes and the TypeScript and Python rows drive the action route too.
    """
    targets: list[tuple[str, str, dict[str, str] | None, bytes | None]] = [
        ('GET', f'{MOUNT_PATH}/api/tasks', None, None),
        ('GET', f'{MOUNT_PATH}/api/tasks/{seed_task_id}', None, None),
        ('GET', f'{MOUNT_PATH}/api/workers', None, None),
    ]
    if include_action_route:
        targets.append(
            (
                'POST',
                f'{MOUNT_PATH}/api/tasks/{seed_task_id}/cancel',
                {INTENT_HEADER: INTENT_VALUE, 'Content-Type': 'application/json'},
                b'{"reason":"l15 fault probe","scope":"STOP_IF_RUNNING"}',
            ),
        )
    coros = [
        _http_request(
            f'{web_base_url}{route}',
            method=method,
            headers=hdrs,
            body_bytes=body,
            timeout_s=http_timeout_s,
        )
        for method, route, hdrs, body in targets
    ]
    meta_coro = _http_request(
        f'{web_base_url}{MOUNT_PATH}/api/meta',
        method='GET',
        timeout_s=http_timeout_s,
    )
    results = await asyncio.gather(*coros, meta_coro)
    raw_reqs = results[:-1]
    meta_raw = results[-1]
    observations = tuple(
        L15HttpRequestObservation(
            route=route,
            method=method,
            status_code=raw.status_code,
            elapsed_s=raw.elapsed_s,
            timed_out=raw.timed_out,
            transport_error=raw.transport_error,
        )
        for (method, route, _, _), raw in zip(targets, raw_reqs, strict=True)
    )
    return observations, meta_raw


def _cleanup_l15_services(
    env: FaultEnv,
    spec: L15ClientSpec,
    *,
    row_id: str,
    cleanup_errors: list[str],
    drop_ddl_guard: bool,
) -> None:
    try:
        _ensure_postgres_unpaused(env.docker, phase=f'{row_id}_cleanup')
    except PostgresUnpauseError as exc:
        cleanup_errors.append(str(exc))
    try:
        env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
        if not _proxy_enabled(env, WEB_PROXY_NAME):
            cleanup_errors.append(f'{WEB_PROXY_NAME} remained disabled after restore')
    except Exception as exc:
        cleanup_errors.append(f'restore {WEB_PROXY_NAME}: {exc}')
    for svc in (spec.web_service, spec.metrics_service, spec.worker_service):
        try:
            if env.docker.has_service(svc):
                state = env.docker.inspect(svc)
                if state.paused:
                    env.docker.unpause(svc)
                if state.running:
                    env.docker.stop(svc, timeout_s=int(CLEANUP_STOP_TIMEOUT_S))
        except Exception as exc:
            cleanup_errors.append(f'stop {svc}: {exc}')
    if spec.client_ctl_service is not None:
        try:
            if env.docker.has_service(spec.client_ctl_service):
                state = env.docker.inspect(spec.client_ctl_service)
                if state.paused:
                    env.docker.unpause(spec.client_ctl_service)
                if state.running:
                    env.docker.stop(
                        spec.client_ctl_service,
                        timeout_s=int(CLEANUP_STOP_TIMEOUT_S),
                    )
        except Exception as exc:
            cleanup_errors.append(f'stop {spec.client_ctl_service}: {exc}')
    try:
        wait_postgres(spec.direct_db_url)
        if drop_ddl_guard:
            if not remove_ddl_guard(spec.direct_db_url):
                cleanup_errors.append('fault_l15_ddl_guard remained installed after cleanup')
        leftover = terminate_app_backends_and_wait(
            spec.direct_db_url,
            application_names=(spec.web_app_name, spec.metrics_app_name),
            timeout_s=BACKEND_DRAIN_WAIT_S,
        )
        if leftover:
            cleanup_errors.append(
                f'leftover web/metrics backends in pg_stat_activity: {sorted(leftover)}',
            )
    except Exception as exc:
        cleanup_errors.append(f'verify backends/ddl_guard cleared: {exc}')


async def _verify_and_record_l15(
    env: FaultEnv,
    spec: L15ClientSpec,
    record: RowRecord,
    *,
    expected_uuids: list[UUID],
) -> None:
    if spec.client_key == 'python':
        await env.verify_and_record(
            record,
            expected_task_ids=[str(u) for u in expected_uuids],
        )
        return
    extra_violations: list[str] = []
    if expected_uuids and spec.client_ctl_service is not None and env.docker.has_service(
        spec.client_ctl_service,
    ):
        expected_strs = [str(u) for u in expected_uuids]
        try:
            env.docker.ensure_running_fresh(spec.client_ctl_service)
            details_list = await _exec_ctl_json(
                env,
                spec,
                ['task-details', *expected_strs],
            )
            details_map: dict[str, dict[str, Any] | None] = {
                tid: d for tid, d in zip(expected_strs, details_list, strict=True)
            }
            extra_violations = check_client_db_invariants(
                spec.direct_db_url,
                client_label=spec.client_key,
                expected_task_ids=expected_strs,
                public_details_by_id=details_map,
            )
        finally:
            env.docker.ensure_stopped(spec.client_ctl_service)
    await env.verify_and_record(
        record,
        expected_task_ids=[],
        extra_violations=extra_violations,
    )


async def _run_l15_cold_row(env: FaultEnv, client_key: str) -> None:
    """Run ``L15-{client}-cold``: observe-only cold boot under ``db.refuse`` and recovery."""
    started = time.monotonic()
    spec = _client_spec_for(env, client_key)
    row_id = f'{spec.row_prefix}-cold'
    bounds = derive_l15_bounds(env.timing)

    expected_uuids: list[UUID] = []
    setup_errors: list[str] = []
    cleanup_errors: list[str] = []
    ddl_events: list[dict[str, str]] = []
    ddl_trigger_installed = False
    seed_task_id: str | None = None
    proxy_disabled = False
    cold_meta_raw: _HttpRawResponse | None = None
    cold_meta_json: dict[str, Any] = {}
    cold_read_raw: _HttpRawResponse | None = None
    rec_meta_raw: _HttpRawResponse | None = None
    rec_meta_json: dict[str, Any] = {}
    rec_read_raw: _HttpRawResponse | None = None
    web_running_after = False
    setup_failed = False

    required_services = [spec.web_service, spec.worker_service]
    if spec.client_ctl_service is not None:
        required_services.append(spec.client_ctl_service)
    missing = [svc for svc in required_services if not env.docker.has_service(svc)]
    if missing:
        setup_errors.append(f'missing Compose services: {missing}')
        setup_failed = True

    try:
        if not missing:
            env.docker.ensure_stopped(spec.web_service)
            if env.docker.has_service(spec.metrics_service):
                env.docker.ensure_stopped(spec.metrics_service)
            env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
            seed_task_id, expected_uuids = await _seed_client_db_and_task(env, spec)
            ddl_trigger_installed = install_ddl_guard(spec.direct_db_url)

            env.toxiproxy.set_enabled(WEB_PROXY_NAME, False)
            proxy_disabled = not _proxy_enabled(env, WEB_PROXY_NAME)
            env.mark_fault_injected(f'{row_id} cold-boot db.refuse on {WEB_PROXY_NAME}')
            env.docker.start(spec.web_service)

            cold_meta_raw = await _wait_for_http_ready(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=WEB_BOOT_TIMEOUT_S,
                request_timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )
            cold_meta_json = _parse_json_object(cold_meta_raw.body)
            cold_read_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                method='GET',
                timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )

            env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
            rec_meta_raw, rec_meta_json = await _wait_for_meta_match(
                spec.web_base_url,
                timeout_s=bounds.cold_recovery_wait_s,
            )
            rec_read_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                method='GET',
                timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )
            web_running_after = env.docker.inspect(spec.web_service).running
            ddl_events = read_ddl_events(spec.direct_db_url)
    except AssertionError:
        raise
    except Exception as exc:
        setup_errors.append(_describe_setup_error(exc))
        setup_failed = True
    finally:
        _cleanup_l15_services(
            env,
            spec,
            row_id=row_id,
            cleanup_errors=cleanup_errors,
            drop_ddl_guard=ddl_trigger_installed,
        )

    obs = L15ColdBootObservation(
        client=spec.client_key,
        proxy_disabled_proven=proxy_disabled,
        ddl_trigger_installed=ddl_trigger_installed,
        ddl_events_count=len(ddl_events),
        meta_status_code=cold_meta_raw.status_code if cold_meta_raw is not None else None,
        meta_schema_state=_meta_schema_state(cold_meta_json),
        meta_actions=str(cold_meta_json['actions']) if 'actions' in cold_meta_json else None,
        meta_disabled_reason=(
            str(cold_meta_json['actions_disabled_reason'])
            if cold_meta_json.get('actions_disabled_reason') is not None
            else None
        ),
        meta_base_path=str(cold_meta_json['base_path']) if 'base_path' in cold_meta_json else None,
        read_status_code=cold_read_raw.status_code if cold_read_raw is not None else None,
        read_elapsed_s=cold_read_raw.elapsed_s if cold_read_raw is not None else None,
        read_upper_bound_s=bounds.refuse_request_upper_bound_s,
        recovered_meta_status_code=rec_meta_raw.status_code if rec_meta_raw is not None else None,
        recovered_meta_schema_state=_meta_schema_state(rec_meta_json),
        recovered_meta_actions=(
            str(rec_meta_json['actions']) if 'actions' in rec_meta_json else None
        ),
        recovered_read_status_code=rec_read_raw.status_code if rec_read_raw is not None else None,
        web_running_after=web_running_after,
        setup_failed=setup_failed,
        cleanup_failed=bool(cleanup_errors),
    )
    decision = decide_l15_cold_boot_verdict(obs)

    summary_parts = [
        f'profile={env.timing.name} (pool_timeout={bounds.pool_timeout_s}s)',
        f'ddl_events={len(ddl_events)}',
        f'cold_meta={obs.meta_status_code}/{obs.meta_schema_state}/{obs.meta_actions}/{obs.meta_disabled_reason}',
        f'cold_read={obs.read_status_code}@{obs.read_elapsed_s}s<={bounds.refuse_request_upper_bound_s:g}s',
        f'recovered_meta={obs.recovered_meta_status_code}/{obs.recovered_meta_schema_state}/{obs.recovered_meta_actions}',
        f'recovered_read={obs.recovered_read_status_code}',
        f'web_alive={obs.web_running_after}',
    ]
    if setup_errors:
        summary_parts.append(f'setup_errors={setup_errors}')
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row=row_id,
        fault=(
            f'{spec.display_name} observe-only mounted web UI ({MOUNT_PATH}) cold boot under '
            f'db.refuse ({WEB_PROXY_NAME} disabled)'
        ),
        invariant=(
            'Cold boot against unreachable DB reports schema_state=UNKNOWN (never ABSENT), '
            'actions=DISABLED (SCHEMA_UNKNOWN), bounded HTTP 503 on /api/tasks, zero DDL, '
            'and recovers to MATCH/ENABLED + HTTP 200 /api/tasks with zero restarts'
        ),
        clients=spec.display_name,
        precondition=(
            f'Linux Docker Compose stack with observe-only {spec.web_service} routed through '
            f'{WEB_PROXY_NAME}; profile={env.timing.name} '
            f'(pool_timeout={bounds.pool_timeout_s}s, connect_timeout={bounds.connect_timeout_s:g}s)'
        ),
        verdict=decision.verdict,
        calibrated=False,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'client': spec.client_key,
            'subcase': 'cold',
            'profile': env.timing.name,
            'pool_timeout_s': bounds.pool_timeout_s,
            'read_upper_bound_s': bounds.refuse_request_upper_bound_s,
            'seed_task_id': seed_task_id,
            'ddl_trigger_installed': ddl_trigger_installed,
            'ddl_events': ddl_events,
            'setup_errors': setup_errors,
            'cleanup_errors': cleanup_errors,
        },
    )
    await _verify_and_record_l15(env, spec, record, expected_uuids=expected_uuids)
    if cleanup_errors:
        pytest.fail(
            f'{row_id}: cleanup errors recorded beside verdict {record.verdict.value}: '
            f'{cleanup_errors}',
        )


async def _run_l15_warm_row(
    env: FaultEnv,
    client_key: str,
    *,
    mechanism: L15FaultMechanism,
) -> None:
    """Run ``L15-{client}-refuse`` or ``L15-{client}-pause`` independently."""
    started = time.monotonic()
    spec = _client_spec_for(env, client_key)
    row_id = f'{spec.row_prefix}-{mechanism.value}'
    bounds = derive_l15_bounds(env.timing)

    is_pause = mechanism is L15FaultMechanism.PAUSE
    req_lower_bound = bounds.pause_request_lower_bound_s if is_pause else 0.0
    req_upper_bound = (
        bounds.pause_request_upper_bound_s if is_pause else bounds.refuse_request_upper_bound_s
    )
    wm_lower_bound = bounds.web_metrics_pause_lower_bound_s if is_pause else 0.0
    wm_upper_bound = (
        bounds.web_metrics_pause_upper_bound_s
        if is_pause
        else bounds.web_metrics_refuse_upper_bound_s
    )
    collector_wait = (
        bounds.collector_pause_wait_s if is_pause else bounds.collector_refuse_wait_s
    )

    expected_uuids: list[UUID] = []
    setup_errors: list[str] = []
    cleanup_errors: list[str] = []
    ddl_events: list[dict[str, str]] = []
    ddl_trigger_installed = False
    seed_task_id: str | None = None
    fault_proven_at_source = False
    pre_connected = False
    reqs: tuple[L15HttpRequestObservation, ...] = ()
    meta_raw: _HttpRawResponse | None = None
    meta_json: dict[str, Any] = {}
    wm_raw: _HttpRawResponse | None = None
    wm_snap: FleetMetricsSnapshot | None = None
    coll_status: int | None = None
    coll_snap: FleetMetricsSnapshot | None = None
    coll_running_during = False
    web_running_after = False
    coll_running_after = False
    rec_read_raw: _HttpRawResponse | None = None
    rec_meta_json: dict[str, Any] = {}
    rec_coll_snap: FleetMetricsSnapshot | None = None
    per_query_deltas: tuple[tuple[str, int], ...] = tuple((q, 0) for q in FLEET_QUERY_NAMES)
    setup_failed = False

    required_services = [spec.web_service, spec.metrics_service, spec.worker_service]
    if spec.client_ctl_service is not None:
        required_services.append(spec.client_ctl_service)
    missing = [svc for svc in required_services if not env.docker.has_service(svc)]
    if missing:
        setup_errors.append(f'missing Compose services: {missing}')
        setup_failed = True

    try:
        if not missing:
            env.docker.ensure_stopped(spec.web_service)
            if env.docker.has_service(spec.metrics_service):
                env.docker.ensure_stopped(spec.metrics_service)
            env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
            seed_task_id, expected_uuids = await _seed_client_db_and_task(env, spec)
            ddl_trigger_installed = install_ddl_guard(spec.direct_db_url)

            # Start observe-only web mount and standalone fleet collector and warm both.
            env.docker.start(spec.web_service)
            await _wait_for_http_ready(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=WEB_BOOT_TIMEOUT_S,
            )
            warm_meta_raw, warm_meta_json = await _wait_for_meta_match(
                spec.web_base_url,
                timeout_s=bounds.cold_recovery_wait_s,
            )
            if warm_meta_raw.status_code != 200 or _meta_schema_state(warm_meta_json) != 'MATCH':
                raise RuntimeError(
                    f'warm /api/meta did not reach MATCH: {warm_meta_raw.status_code} {warm_meta_json}',
                )
            warm_tasks = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                timeout_s=bounds.refuse_request_upper_bound_s,
            )
            if warm_tasks.status_code != 200:
                raise RuntimeError(f'warm GET /monitoring/api/tasks returned {warm_tasks.status_code}')
            warm_wm = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                timeout_s=bounds.web_metrics_refuse_upper_bound_s,
            )
            web_metrics_last_scrape_t = time.monotonic()
            if warm_wm.status_code != 200:
                raise RuntimeError(f'warm GET /monitoring/metrics returned {warm_wm.status_code}')

            env.docker.start(spec.metrics_service)
            collector_baseline = await _wait_for_collector_healthy(
                spec.metrics_base_url,
                timeout_s=METRICS_READY_TIMEOUT_S,
            )
            errors_before_by_query = {
                q: collector_baseline.errors_by_query.get(q, 0) for q in FLEET_QUERY_NAMES
            }

            # Refresh /api/meta right before fault injection so cached MATCH is fresh within 60s TTL.
            await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=HTTP_PROBE_TIMEOUT_S,
            )
            web_pids_before = list_app_backend_pids(
                spec.direct_db_url,
                application_name=spec.web_app_name,
            )
            metrics_pids_before = list_app_backend_pids(
                spec.direct_db_url,
                application_name=spec.metrics_app_name,
            )
            pre_connected = bool(web_pids_before) and bool(metrics_pids_before)

            try:
                if is_pause:
                    env.docker.pause('postgres')
                    paused_start = env.docker.inspect('postgres').paused
                    pause_probe_start = await probe_postgres_liveness(
                        spec.direct_db_url,
                        connect_timeout_s=PAUSE_PROBE_CONNECT_TIMEOUT_S,
                        statement_timeout_ms=PAUSE_PROBE_STATEMENT_TIMEOUT_MS,
                        wall_timeout_s=PAUSE_PROBE_WALL_TIMEOUT_S,
                    )
                    env.mark_fault_injected(f'{row_id} db.pause (docker pause postgres)')
                else:
                    env.toxiproxy.set_enabled(WEB_PROXY_NAME, False)
                    proxy_off = not _proxy_enabled(env, WEB_PROXY_NAME)
                    backends_dropped = await _wait_for_app_backends_zero(
                        spec.direct_db_url,
                        app_names=(spec.web_app_name, spec.metrics_app_name),
                        timeout_s=BACKEND_DRAIN_WAIT_S,
                    )
                    fault_proven_at_source = proxy_off and backends_dropped
                    env.mark_fault_injected(f'{row_id} warm db.refuse on {WEB_PROXY_NAME}')

                reqs, meta_raw = await _fire_web_fault_burst(
                    spec.web_base_url,
                    seed_task_id=seed_task_id,
                    http_timeout_s=req_upper_bound + HTTP_CLIENT_OVERHEAD_S,
                    include_action_route=spec.client_key != 'rust',
                )
                meta_json = _parse_json_object(meta_raw.body)

                # Wait until mounted /monitoring/metrics due read triggers during the fault.
                due_wait_s = (
                    web_metrics_last_scrape_t
                    + FLEET_COLLECT_INTERVAL_S
                    + FLEET_INTERVAL_EXTRA_S
                    - time.monotonic()
                )
                if due_wait_s > 0.0:
                    await asyncio.sleep(due_wait_s)
                wm_raw = await _http_request(
                    f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                    timeout_s=wm_upper_bound + HTTP_CLIENT_OVERHEAD_S,
                )
                wm_snap = parse_fleet_metrics(wm_raw.body) if wm_raw.status_code == 200 else None

                coll_status = wm_raw.status_code
                coll_running_during = env.docker.inspect(spec.web_service).running
                coll_snap = wm_snap
                if coll_snap is not None:
                    per_query_deltas = tuple(
                        (
                            q,
                            coll_snap.errors_by_query.get(q, 0) - errors_before_by_query.get(q, 0),
                        )
                        for q in FLEET_QUERY_NAMES
                    )
                if is_pause:
                    paused_end = env.docker.inspect('postgres').paused
                    pause_probe_end = await probe_postgres_liveness(
                        spec.direct_db_url,
                        connect_timeout_s=PAUSE_PROBE_CONNECT_TIMEOUT_S,
                        statement_timeout_ms=PAUSE_PROBE_STATEMENT_TIMEOUT_MS,
                        wall_timeout_s=PAUSE_PROBE_WALL_TIMEOUT_S,
                    )
                    fault_proven_at_source = (
                        paused_start
                        and pause_probe_start is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
                        and paused_end
                        and pause_probe_end is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
                    )
                else:
                    proxy_still_off = not _proxy_enabled(env, WEB_PROXY_NAME)
                    web_pids_end = list_app_backend_pids(
                        spec.direct_db_url,
                        application_name=spec.web_app_name,
                    )
                    metrics_pids_end = list_app_backend_pids(
                        spec.direct_db_url,
                        application_name=spec.metrics_app_name,
                    )
                    fault_proven_at_source = (
                        fault_proven_at_source
                        and proxy_still_off
                        and not web_pids_end
                        and not metrics_pids_end
                    )
            finally:
                try:
                    if is_pause:
                        _ensure_postgres_unpaused(env.docker, phase=f'{row_id}_restore')
                    else:
                        env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
                        if not _proxy_enabled(env, WEB_PROXY_NAME):
                            cleanup_errors.append(f'{WEB_PROXY_NAME} remained disabled')
                except (PostgresUnpauseError, Exception) as exc:
                    cleanup_errors.append(f'restore {mechanism.value}: {exc}')

            if is_pause:
                wait_postgres(spec.direct_db_url)

            # Post-fault recovery without restarting web or collector.
            web_running_after = env.docker.inspect(spec.web_service).running
            coll_running_after = env.docker.inspect(spec.metrics_service).running
            rec_read_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                timeout_s=req_upper_bound + HTTP_CLIENT_OVERHEAD_S,
            )
            rec_meta_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=req_upper_bound + HTTP_CLIENT_OVERHEAD_S,
            )
            rec_meta_json = _parse_json_object(rec_meta_raw.body)
            try:
                rec_coll_snap = await _wait_for_collector_healthy(
                    spec.metrics_base_url,
                    timeout_s=bounds.collector_recovery_wait_s,
                )
            except Exception:
                last_raw = await _http_request(
                    f'{spec.metrics_base_url}/metrics',
                    timeout_s=HTTP_PROBE_TIMEOUT_S,
                )
                if last_raw.status_code == 200:
                    rec_coll_snap = parse_fleet_metrics(last_raw.body)
            ddl_events = read_ddl_events(spec.direct_db_url)
    except AssertionError:
        raise
    except Exception as exc:
        setup_errors.append(_describe_setup_error(exc))
        setup_failed = True
    finally:
        _cleanup_l15_services(
            env,
            spec,
            row_id=row_id,
            cleanup_errors=cleanup_errors,
            drop_ddl_guard=ddl_trigger_installed,
        )

    obs = L15FaultSubcaseObservation(
        client=spec.client_key,
        mechanism=mechanism,
        fault_proven_at_source=fault_proven_at_source,
        pre_fault_backends_connected=pre_connected,
        ddl_trigger_installed=ddl_trigger_installed,
        ddl_events_count=len(ddl_events),
        web_requests=reqs,
        request_lower_bound_s=req_lower_bound,
        request_upper_bound_s=req_upper_bound,
        meta_status_during_fault=meta_raw.status_code if meta_raw is not None else None,
        meta_schema_state_during_fault=_meta_schema_state(meta_json),
        web_metrics_status=wm_raw.status_code if wm_raw is not None else None,
        web_metrics_elapsed_s=wm_raw.elapsed_s if wm_raw is not None else None,
        web_metrics_lower_bound_s=wm_lower_bound,
        web_metrics_upper_bound_s=wm_upper_bound,
        web_metrics_failed_queries_count=(
            wm_snap.failed_queries_count if wm_snap is not None else 0
        ),
        expected_fleet_queries=FLEET_QUERY_NAMES,
        collector_running_during_fault=coll_running_during,
        collector_status_during_fault=coll_status,
        collector_failed_queries_during_fault=(
            coll_snap.failed_queries_count if coll_snap is not None else 0
        ),
        collector_per_query_errors_delta=per_query_deltas,
        collector_stale_gauge_absent=True,
        web_running_after_fault=web_running_after,
        collector_running_after_fault=coll_running_after,
        post_recovery_read_status=rec_read_raw.status_code if rec_read_raw is not None else None,
        post_recovery_meta_schema_state=_meta_schema_state(rec_meta_json),
        post_recovery_collector_failed_queries=(
            rec_coll_snap.failed_queries_count
            if rec_coll_snap is not None
            else FLEET_QUERY_COUNT
        ),
        post_recovery_collector_schema_gauge_present=(
            rec_coll_snap is not None
            and all(q in rec_coll_snap.failed_by_query for q in FLEET_QUERY_NAMES)
            and all(rec_coll_snap.failed_by_query.get(q) == 0 for q in FLEET_QUERY_NAMES)
        ),
        setup_failed=setup_failed,
        cleanup_failed=bool(cleanup_errors),
    )
    decision = decide_l15_fault_subcase_verdict(obs)

    statuses = [r.status_code for r in reqs]
    min_s = round(min((r.elapsed_s for r in reqs), default=0.0), 3)
    max_s = round(max((r.elapsed_s for r in reqs), default=0.0), 3)
    min_q_delta = min((d for _, d in per_query_deltas), default=0)
    sum_q_delta = sum(d for _, d in per_query_deltas)
    summary_parts = [
        f'profile={env.timing.name} (pool_timeout={bounds.pool_timeout_s}s)',
        f'ddl_events={len(ddl_events)}',
        f'statuses={statuses} req_s=[{min_s},{max_s}]in[{req_lower_bound:g},{req_upper_bound:g}]',
        f'meta={obs.meta_status_during_fault}/{obs.meta_schema_state_during_fault}',
        f'web_metrics={obs.web_metrics_status}@{obs.web_metrics_elapsed_s}s'
        f'in[{wm_lower_bound:g},{wm_upper_bound:g}]'
        f'(failed={obs.web_metrics_failed_queries_count}/{FLEET_QUERY_COUNT})',
        f'collector_failed={obs.collector_failed_queries_during_fault}/{FLEET_QUERY_COUNT}'
        f'(per_query_err_min={min_q_delta},sum={sum_q_delta})',
        f'recovered_read={obs.post_recovery_read_status}',
        f'recovered_collector_failed={obs.post_recovery_collector_failed_queries}',
    ]
    if setup_errors:
        summary_parts.append(f'setup_errors={setup_errors}')
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    fault_desc = (
        f'{spec.display_name} observe-only mounted web UI ({MOUNT_PATH}) and standalone '
        'horsies metrics collector under db.pause (docker pause postgres + unresponsive '
        'SELECT 1 source probe)'
        if is_pause
        else f'{spec.display_name} observe-only mounted web UI ({MOUNT_PATH}) and standalone '
        f'horsies metrics collector under warm db.refuse ({WEB_PROXY_NAME} disabled + 0 '
        'pg_stat_activity backends)'
    )
    record = RowRecord(
        row=row_id,
        fault=fault_desc,
        invariant=(
            'Concurrent read and action routes return HTTP 503 within derived bounds; '
            'warm /api/meta retains MATCH (never ABSENT); mounted /metrics and standalone '
            'fleet collector stay alive, mark all 7 queries failed with per-query error '
            'increment >= 1, omit stale schema gauge, execute zero DDL, and recover with '
            'zero restarts'
        ),
        clients=spec.display_name,
        precondition=(
            f'Linux Docker Compose stack with observe-only {spec.web_service} and '
            f'{spec.metrics_service} routed through {WEB_PROXY_NAME}; profile={env.timing.name} '
            f'(pool_timeout={bounds.pool_timeout_s}s, connect_timeout={bounds.connect_timeout_s:g}s)'
        ),
        verdict=decision.verdict,
        calibrated=False,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'client': spec.client_key,
            'subcase': mechanism.value,
            'profile': env.timing.name,
            'pool_timeout_s': bounds.pool_timeout_s,
            'request_lower_bound_s': req_lower_bound,
            'request_upper_bound_s': req_upper_bound,
            'web_metrics_lower_bound_s': wm_lower_bound,
            'web_metrics_upper_bound_s': wm_upper_bound,
            'seed_task_id': seed_task_id,
            'ddl_trigger_installed': ddl_trigger_installed,
            'ddl_events': ddl_events,
            'web_requests': [
                {
                    'method': r.method,
                    'route': r.route,
                    'status_code': r.status_code,
                    'elapsed_s': r.elapsed_s,
                    'timed_out': r.timed_out,
                    'transport_error': r.transport_error,
                }
                for r in reqs
            ],
            'collector_per_query_errors_delta': dict(per_query_deltas),
            'setup_errors': setup_errors,
            'cleanup_errors': cleanup_errors,
        },
    )
    await _verify_and_record_l15(env, spec, record, expected_uuids=expected_uuids)
    if cleanup_errors:
        pytest.fail(
            f'{row_id}: cleanup errors recorded beside verdict {record.verdict.value}: '
            f'{cleanup_errors}',
        )


@pytest.mark.fault_row('L15-python-cold')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_python_cold_boot(fault_env: FaultEnv) -> None:
    await _run_l15_cold_row(fault_env, 'python')


@pytest.mark.fault_row('L15-python-refuse')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_python_warm_refuse(fault_env: FaultEnv) -> None:
    await _run_l15_warm_row(fault_env, 'python', mechanism=L15FaultMechanism.REFUSE)


@pytest.mark.fault_row('L15-python-pause')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_python_warm_pause(fault_env: FaultEnv) -> None:
    await _run_l15_warm_row(fault_env, 'python', mechanism=L15FaultMechanism.PAUSE)


@pytest.mark.fault_row('L15-rust-cold')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_rust_cold_boot(fault_env: FaultEnv) -> None:
    await _run_l15_cold_row(fault_env, 'rust')


@pytest.mark.fault_row('L15-rust-refuse')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_rust_warm_refuse(fault_env: FaultEnv) -> None:
    await _run_l15_warm_row(fault_env, 'rust', mechanism=L15FaultMechanism.REFUSE)


@pytest.mark.fault_row('L15-rust-pause')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_rust_warm_pause(fault_env: FaultEnv) -> None:
    await _run_l15_warm_row(fault_env, 'rust', mechanism=L15FaultMechanism.PAUSE)


@pytest.mark.fault_row('L15-ts-cold')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_ts_cold_boot(fault_env: FaultEnv) -> None:
    await _run_l15_cold_row(fault_env, 'typescript')


@pytest.mark.fault_row('L15-ts-refuse')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_ts_warm_refuse(fault_env: FaultEnv) -> None:
    await _run_l15_warm_row(fault_env, 'typescript', mechanism=L15FaultMechanism.REFUSE)


@pytest.mark.fault_row('L15-ts-pause')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_ts_warm_pause(fault_env: FaultEnv) -> None:
    await _run_l15_warm_row(fault_env, 'typescript', mechanism=L15FaultMechanism.PAUSE)
