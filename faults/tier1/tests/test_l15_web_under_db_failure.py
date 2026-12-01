"""Fault Row L15: Mounted monitoring web UI & fleet collector under DB stop and pause.

Tests Python (``L15-python``), Rust (``L15-rust``), and TypeScript (``L15-ts``)
web mounts (each nested at ``/monitoring`` with ``AllowAll``) and standalone
``horsies metrics`` fleet collectors independently across three clauses:

1. Cold boot under ``db.refuse`` (Toxiproxy ``web-pg`` disabled):
   ``GET /monitoring/api/meta`` reports ``schema_state="UNKNOWN"`` (never
   ``"ABSENT"``), ``actions="DISABLED"``, ``actions_disabled_reason="SCHEMA_UNKNOWN"``,
   and ``GET /monitoring/api/tasks`` returns HTTP ``503`` within the derived
   request bound; after re-enabling ``web-pg``, ``/monitoring/api/meta``
   recovers to ``"MATCH"`` / ``"ENABLED"``.
2. Warm ``db.refuse`` (Toxiproxy ``web-pg`` disabled; verified via Toxiproxy API
   and zero ``pg_stat_activity`` backends):
   Concurrent read and action routes (``GET /monitoring/api/tasks``,
   ``GET /monitoring/api/tasks/{id}``, ``GET /monitoring/api/workers``,
   ``POST /monitoring/api/tasks/{id}/cancel`` with ``X-Horsies-Intent: action``)
   all return HTTP ``503`` within the derived bound; ``/monitoring/api/meta``
   never reports ``"ABSENT"``; mounted ``GET /monitoring/metrics`` and the
   standalone ``horsies metrics`` collector stay alive, report
   ``horsies_exporter_collect_failed{query=...} 1`` across all 7 fleet queries,
   increment ``horsies_exporter_collect_errors_total``, omit stale
   ``horsies_schema_version``, and recover with zero restarts after restore.
3. Warm ``db.pause`` (``docker pause postgres``; TCP alive, server frozen):
   Same read, action, meta, mounted ``/monitoring/metrics``, and standalone
   fleet collector assertions with every request bounded by
   ``pool_timeout_seconds + min(connect_timeout, CANCEL_REQUEST_BOUND) +
   CANCEL_GRACE + slack`` (never hanging indefinitely) and clean zero-restart
   recovery after unpause.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Final
from uuid import UUID

import pytest
import psycopg

from horsies import is_ok

from faults.tier1.app import instance
from faults.tier1.app.config import (
    ProfileTiming,
    resolve_web_pool_timeout_s,
)
from faults.tier1.app.instance import fault_echo
from faults.tier1.harness.db import (
    ensure_external_tables,
    list_app_backend_pids,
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
    L15Observation,
    decide_l15_verdict,
)
from faults.tier1.tests.conftest import (
    FaultEnv,
    PostgresUnpauseError,
    _ensure_postgres_unpaused,
)

# Product constants mirrored from core/src/db/statement.rs and core/src/monitoring/fleet/.
CANCEL_REQUEST_BOUND_S: Final = 5.0
CANCEL_GRACE_S: Final = 5.0
FLEET_QUERY_TIMEOUT_S: Final = 2.0
FLEET_COLLECT_INTERVAL_S: Final = 15.0
FLEET_QUERY_COUNT: Final = len(FLEET_QUERY_NAMES)

# Harness operational slack and poll constants.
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
WEB_BOOT_TIMEOUT_S: Final = 30.0
WEB_BOOT_POLL_S: Final = 0.25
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
    pause_request_upper_bound_s: float
    web_metrics_refuse_upper_bound_s: float
    web_metrics_pause_upper_bound_s: float
    collector_refuse_wait_s: float
    collector_pause_wait_s: float
    collector_recovery_wait_s: float


def derive_l15_bounds(timing: ProfileTiming) -> L15DerivedBounds:
    """Derive all L15 time bounds strictly from named product constants and ``timing``. Pure."""
    pool_timeout_s = resolve_web_pool_timeout_s(timing)
    connect_timeout_s = timing.effective_connect_timeout_s
    cancel_bound_s = min(connect_timeout_s, CANCEL_REQUEST_BOUND_S)
    refuse_request_upper = float(pool_timeout_s) + CANCEL_GRACE_S + HTTP_HANDLING_SLACK_S
    pause_request_upper = (
        float(pool_timeout_s) + cancel_bound_s + CANCEL_GRACE_S + HTTP_HANDLING_SLACK_S
    )
    web_metrics_refuse_upper = FLEET_QUERY_COUNT * FLEET_QUERY_TIMEOUT_S + WEB_METRICS_SLACK_S
    web_metrics_pause_upper = (
        FLEET_QUERY_TIMEOUT_S
        + cancel_bound_s
        + CANCEL_GRACE_S
        + (FLEET_QUERY_COUNT - 1) * FLEET_QUERY_TIMEOUT_S
        + WEB_METRICS_SLACK_S
    )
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
        pause_request_upper_bound_s=pause_request_upper,
        web_metrics_refuse_upper_bound_s=web_metrics_refuse_upper,
        web_metrics_pause_upper_bound_s=web_metrics_pause_upper,
        collector_refuse_wait_s=collector_refuse_wait,
        collector_pause_wait_s=collector_pause_wait,
        collector_recovery_wait_s=collector_recovery_wait,
    )


@dataclass(frozen=True, slots=True)
class L15ClientSpec:
    """Service, endpoint, and database coordinates for one client family."""

    row_id: str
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
            row_id='L15-python',
            client_key='python',
            display_name='Python',
            web_service='web-python',
            web_base_url='http://web-python:8080',
            metrics_service='metrics-python',
            metrics_base_url='http://metrics-python:9101',
            worker_service='worker',
            client_ctl_service=None,
            ctl_command_prefix=(),
            direct_db_url=env.direct_db_url,
            db_name='horsies_faults',
            web_app_name='fault_web_python',
            metrics_app_name='fault_metrics_python',
            worker_app_name='fault_worker',
        )
    if client_key == 'rust':
        return L15ClientSpec(
            row_id='L15-rust',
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
            row_id='L15-ts',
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
        body = exc.read().decode('utf-8', errors='replace')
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


async def _wait_for_app_backends_zero(
    db_url: str,
    *,
    app_names: tuple[str, ...],
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        remaining = set()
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
                snap.healthy_queries_count == FLEET_QUERY_COUNT
                and snap.failed_queries_count == 0
                and snap.schema_version_present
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
    errors_before: int,
    timeout_s: float,
) -> tuple[int | None, FleetMetricsSnapshot | None]:
    """Poll standalone fleet collector until a failed sweep records all 7 query failures."""
    deadline = time.monotonic() + timeout_s
    last_status: int | None = None
    last_snap: FleetMetricsSnapshot | None = None
    while time.monotonic() < deadline:
        resp = await _http_request(f'{metrics_url}/metrics', timeout_s=HTTP_PROBE_TIMEOUT_S)
        last_status = resp.status_code
        if resp.status_code == 200:
            snap = parse_fleet_metrics(resp.body)
            last_snap = snap
            if (
                snap.failed_queries_count == FLEET_QUERY_COUNT
                and (snap.total_errors - errors_before) >= FLEET_QUERY_COUNT
                and not snap.schema_version_present
            ):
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


def _truncate_client_db_if_initialized(db_url: str) -> None:
    ensure_external_tables(db_url)
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('horsies_tasks') IS NOT NULL")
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
        sent = await fault_echo.send_async(label='l15_python_seed')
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
) -> tuple[tuple[L15HttpRequestObservation, ...], _HttpRawResponse]:
    """Fire concurrent read + action + meta requests against the mounted web UI."""
    targets: list[tuple[str, str, dict[str, str] | None, bytes | None]] = [
        ('GET', f'{MOUNT_PATH}/api/tasks', None, None),
        ('GET', f'{MOUNT_PATH}/api/tasks/{seed_task_id}', None, None),
        ('GET', f'{MOUNT_PATH}/api/workers', None, None),
        (
            'POST',
            f'{MOUNT_PATH}/api/tasks/{seed_task_id}/cancel',
            {INTENT_HEADER: INTENT_VALUE, 'Content-Type': 'application/json'},
            b'{}',
        ),
    ]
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


async def _run_l15_for_client(env: FaultEnv, client_key: str) -> None:
    started = time.monotonic()
    spec = _client_spec_for(env, client_key)
    bounds = derive_l15_bounds(env.timing)

    cold_obs: L15ColdBootObservation | None = None
    refuse_obs: L15FaultSubcaseObservation | None = None
    pause_obs: L15FaultSubcaseObservation | None = None
    expected_uuids: list[UUID] = []
    setup_errors: list[str] = []
    cleanup_errors: list[str] = []
    seed_task_id: str | None = None
    web_metrics_last_scrape_t = 0.0
    t_fault_injected = False

    required_services = [spec.web_service, spec.metrics_service, spec.worker_service]
    if spec.client_ctl_service is not None:
        required_services.append(spec.client_ctl_service)
    missing_services = [svc for svc in required_services if not env.docker.has_service(svc)]
    if missing_services:
        setup_errors.append(f'missing Compose services: {missing_services}')

    try:
        if not missing_services:
            # ---------------------------------------------------------------
            # Setup: seed DB schema + 1 real task, ensure web & metrics stopped
            # ---------------------------------------------------------------
            try:
                env.docker.ensure_stopped(spec.web_service)
                env.docker.ensure_stopped(spec.metrics_service)
                env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
                seed_task_id, expected_uuids = await _seed_client_db_and_task(env, spec)
            except AssertionError:
                raise
            except Exception as exc:
                setup_errors.append(f'seed: {type(exc).__name__}: {exc}')

            # ---------------------------------------------------------------
            # Clause 1: Cold boot against unreachable DB (db.refuse on web-pg)
            # ---------------------------------------------------------------
            if seed_task_id is not None:
                try:
                    env.toxiproxy.set_enabled(WEB_PROXY_NAME, False)
                    proxy_disabled = not _proxy_enabled(env, WEB_PROXY_NAME)
                    env.mark_fault_injected(f'{spec.row_id} cold-boot db.refuse on {WEB_PROXY_NAME}')
                    t_fault_injected = True
                    env.docker.start(spec.web_service)

                    cold_meta_raw = await _wait_for_http_ready(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                        timeout_s=WEB_BOOT_TIMEOUT_S,
                        request_timeout_s=bounds.refuse_request_upper_bound_s
                        + HTTP_CLIENT_OVERHEAD_S,
                    )
                    cold_meta_json = _parse_json_object(cold_meta_raw.body)
                    cold_read_raw = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                        method='GET',
                        timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                    )

                    env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
                    recovered_meta_raw = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                        method='GET',
                        timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                    )
                    recovered_meta_json = _parse_json_object(recovered_meta_raw.body)

                    cold_obs = L15ColdBootObservation(
                        proxy_disabled_proven=proxy_disabled,
                        meta_status_code=cold_meta_raw.status_code,
                        meta_schema_state=(
                            str(cold_meta_json['schema_state'])
                            if 'schema_state' in cold_meta_json
                            else None
                        ),
                        meta_actions=(
                            str(cold_meta_json['actions'])
                            if 'actions' in cold_meta_json
                            else None
                        ),
                        meta_disabled_reason=(
                            str(cold_meta_json['actions_disabled_reason'])
                            if cold_meta_json.get('actions_disabled_reason') is not None
                            else None
                        ),
                        meta_base_path=(
                            str(cold_meta_json['base_path'])
                            if 'base_path' in cold_meta_json
                            else None
                        ),
                        read_status_code=cold_read_raw.status_code,
                        read_elapsed_s=cold_read_raw.elapsed_s,
                        read_upper_bound_s=bounds.refuse_request_upper_bound_s,
                        recovered_meta_schema_state=(
                            str(recovered_meta_json['schema_state'])
                            if 'schema_state' in recovered_meta_json
                            else None
                        ),
                        recovered_meta_actions=(
                            str(recovered_meta_json['actions'])
                            if 'actions' in recovered_meta_json
                            else None
                        ),
                    )
                except AssertionError:
                    raise
                except Exception as exc:
                    setup_errors.append(f'cold_boot: {type(exc).__name__}: {exc}')
                    cold_obs = L15ColdBootObservation(
                        proxy_disabled_proven=False,
                        meta_status_code=None,
                        meta_schema_state=None,
                        meta_actions=None,
                        meta_disabled_reason=None,
                        meta_base_path=None,
                        read_status_code=None,
                        read_elapsed_s=None,
                        read_upper_bound_s=bounds.refuse_request_upper_bound_s,
                        recovered_meta_schema_state=None,
                        recovered_meta_actions=None,
                        setup_failed=True,
                    )
                finally:
                    try:
                        env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
                    except Exception as exc:
                        cleanup_errors.append(f'cold_boot restore proxy: {exc}')

            # ---------------------------------------------------------------
            # Warm web mount + start standalone fleet collector (healthy baseline)
            # ---------------------------------------------------------------
            collector_baseline: FleetMetricsSnapshot | None = None
            if seed_task_id is not None:
                try:
                    env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
                    if not env.docker.inspect(spec.web_service).running:
                        env.docker.start(spec.web_service)
                    await _wait_for_http_ready(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                        timeout_s=WEB_BOOT_TIMEOUT_S,
                    )
                    warm_tasks = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                        timeout_s=bounds.refuse_request_upper_bound_s,
                    )
                    if warm_tasks.status_code != 200:
                        raise RuntimeError(
                            f'warm GET /monitoring/api/tasks returned {warm_tasks.status_code}',
                        )
                    warm_web_metrics = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                        timeout_s=bounds.web_metrics_refuse_upper_bound_s,
                    )
                    web_metrics_last_scrape_t = time.monotonic()
                    if warm_web_metrics.status_code != 200:
                        raise RuntimeError(
                            f'warm GET /monitoring/metrics returned {warm_web_metrics.status_code}',
                        )
                    env.docker.start(spec.metrics_service)
                    collector_baseline = await _wait_for_collector_healthy(
                        spec.metrics_base_url,
                        timeout_s=METRICS_READY_TIMEOUT_S,
                    )
                except AssertionError:
                    raise
                except Exception as exc:
                    setup_errors.append(f'warm_setup: {type(exc).__name__}: {exc}')

            # ---------------------------------------------------------------
            # Clause 2: Warm db.refuse (web-pg disabled)
            # ---------------------------------------------------------------
            if seed_task_id is not None and collector_baseline is not None:
                try:
                    try:
                        web_pids_before = list_app_backend_pids(
                            spec.direct_db_url,
                            application_name=spec.web_app_name,
                        )
                        metrics_pids_before = list_app_backend_pids(
                            spec.direct_db_url,
                            application_name=spec.metrics_app_name,
                        )
                        pre_connected_refuse = bool(web_pids_before) and bool(metrics_pids_before)
                        errors_before_refuse = collector_baseline.total_errors

                        env.toxiproxy.set_enabled(WEB_PROXY_NAME, False)
                        proxy_off = not _proxy_enabled(env, WEB_PROXY_NAME)
                        backends_dropped = await _wait_for_app_backends_zero(
                            spec.direct_db_url,
                            app_names=(spec.web_app_name, spec.metrics_app_name),
                            timeout_s=BACKEND_DRAIN_WAIT_S,
                        )
                        fault_proven_refuse = proxy_off and backends_dropped
                        env.mark_fault_injected(f'{spec.row_id} warm db.refuse on {WEB_PROXY_NAME}')
                        t_fault_injected = True

                        reqs_refuse, meta_refuse_raw = await _fire_web_fault_burst(
                            spec.web_base_url,
                            seed_task_id=seed_task_id,
                            http_timeout_s=bounds.refuse_request_upper_bound_s
                            + HTTP_CLIENT_OVERHEAD_S,
                        )
                        meta_refuse_json = _parse_json_object(meta_refuse_raw.body)

                        # Wait until mounted /monitoring/metrics due read triggers during db.refuse.
                        due_wait_s = (
                            web_metrics_last_scrape_t
                            + FLEET_COLLECT_INTERVAL_S
                            + FLEET_INTERVAL_EXTRA_S
                            - time.monotonic()
                        )
                        if due_wait_s > 0.0:
                            await asyncio.sleep(due_wait_s)
                        web_metrics_refuse_raw = await _http_request(
                            f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                            timeout_s=bounds.web_metrics_refuse_upper_bound_s
                            + HTTP_CLIENT_OVERHEAD_S,
                        )
                        web_metrics_last_scrape_t = time.monotonic()
                        web_metrics_refuse_snap = (
                            parse_fleet_metrics(web_metrics_refuse_raw.body)
                            if web_metrics_refuse_raw.status_code == 200
                            else None
                        )

                        coll_status_refuse, coll_snap_refuse = (
                            await _wait_for_collector_failed_tick(
                                spec.metrics_base_url,
                                errors_before=errors_before_refuse,
                                timeout_s=bounds.collector_refuse_wait_s,
                            )
                        )
                        collector_running_during_refuse = env.docker.inspect(
                            spec.metrics_service,
                        ).running
                    finally:
                        try:
                            env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
                        except Exception as exc:
                            cleanup_errors.append(f'refuse restore proxy: {exc}')

                    # Post-refuse recovery without restarting web or collector.
                    web_running_after_refuse = env.docker.inspect(spec.web_service).running
                    collector_running_after_refuse = env.docker.inspect(
                        spec.metrics_service,
                    ).running
                    rec_read_refuse = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                        timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                    )
                    rec_meta_refuse = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                        timeout_s=bounds.refuse_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                    )
                    rec_meta_refuse_json = _parse_json_object(rec_meta_refuse.body)
                    rec_coll_refuse_snap: FleetMetricsSnapshot | None = None
                    try:
                        rec_coll_refuse_snap = await _wait_for_collector_healthy(
                            spec.metrics_base_url,
                            timeout_s=bounds.collector_recovery_wait_s,
                        )
                    except Exception:
                        last_raw = await _http_request(
                            f'{spec.metrics_base_url}/metrics',
                            timeout_s=HTTP_PROBE_TIMEOUT_S,
                        )
                        if last_raw.status_code == 200:
                            rec_coll_refuse_snap = parse_fleet_metrics(last_raw.body)

                    refuse_obs = L15FaultSubcaseObservation(
                        mechanism=L15FaultMechanism.REFUSE,
                        fault_proven_at_source=fault_proven_refuse,
                        pre_fault_backends_connected=pre_connected_refuse,
                        web_requests=reqs_refuse,
                        request_upper_bound_s=bounds.refuse_request_upper_bound_s,
                        meta_status_during_fault=meta_refuse_raw.status_code,
                        meta_schema_state_during_fault=(
                            str(meta_refuse_json['schema_state'])
                            if 'schema_state' in meta_refuse_json
                            else None
                        ),
                        web_metrics_status=web_metrics_refuse_raw.status_code,
                        web_metrics_elapsed_s=web_metrics_refuse_raw.elapsed_s,
                        web_metrics_upper_bound_s=bounds.web_metrics_refuse_upper_bound_s,
                        web_metrics_failed_queries_count=(
                            web_metrics_refuse_snap.failed_queries_count
                            if web_metrics_refuse_snap is not None
                            else 0
                        ),
                        expected_fleet_queries=FLEET_QUERY_COUNT,
                        collector_running_during_fault=collector_running_during_refuse,
                        collector_status_during_fault=coll_status_refuse,
                        collector_failed_queries_during_fault=(
                            coll_snap_refuse.failed_queries_count
                            if coll_snap_refuse is not None
                            else 0
                        ),
                        collector_errors_delta=(
                            coll_snap_refuse.total_errors - errors_before_refuse
                            if coll_snap_refuse is not None
                            else 0
                        ),
                        collector_stale_gauge_absent=(
                            not coll_snap_refuse.schema_version_present
                            if coll_snap_refuse is not None
                            else False
                        ),
                        web_running_after_fault=web_running_after_refuse,
                        collector_running_after_fault=collector_running_after_refuse,
                        post_recovery_read_status=rec_read_refuse.status_code,
                        post_recovery_meta_schema_state=(
                            str(rec_meta_refuse_json['schema_state'])
                            if 'schema_state' in rec_meta_refuse_json
                            else None
                        ),
                        post_recovery_collector_failed_queries=(
                            rec_coll_refuse_snap.failed_queries_count
                            if rec_coll_refuse_snap is not None
                            else FLEET_QUERY_COUNT
                        ),
                        post_recovery_collector_schema_gauge_present=(
                            rec_coll_refuse_snap.schema_version_present
                            if rec_coll_refuse_snap is not None
                            else False
                        ),
                    )
                except AssertionError:
                    raise
                except Exception as exc:
                    setup_errors.append(f'refuse: {type(exc).__name__}: {exc}')
                    refuse_obs = L15FaultSubcaseObservation(
                        mechanism=L15FaultMechanism.REFUSE,
                        fault_proven_at_source=False,
                        pre_fault_backends_connected=False,
                        web_requests=(),
                        request_upper_bound_s=bounds.refuse_request_upper_bound_s,
                        meta_status_during_fault=None,
                        meta_schema_state_during_fault=None,
                        web_metrics_status=None,
                        web_metrics_elapsed_s=None,
                        web_metrics_upper_bound_s=bounds.web_metrics_refuse_upper_bound_s,
                        web_metrics_failed_queries_count=0,
                        expected_fleet_queries=FLEET_QUERY_COUNT,
                        collector_running_during_fault=False,
                        collector_status_during_fault=None,
                        collector_failed_queries_during_fault=0,
                        collector_errors_delta=0,
                        collector_stale_gauge_absent=False,
                        web_running_after_fault=False,
                        collector_running_after_fault=False,
                        post_recovery_read_status=None,
                        post_recovery_meta_schema_state=None,
                        post_recovery_collector_failed_queries=FLEET_QUERY_COUNT,
                        post_recovery_collector_schema_gauge_present=False,
                        setup_failed=True,
                    )

            # ---------------------------------------------------------------
            # Clause 3: Warm db.pause (docker pause postgres; TCP alive, frozen)
            # ---------------------------------------------------------------
            if seed_task_id is not None and collector_baseline is not None:
                try:
                    # Re-confirm warm connections right before pausing PostgreSQL.
                    pre_pause_read = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                        timeout_s=bounds.refuse_request_upper_bound_s,
                    )
                    pre_pause_coll_raw = await _http_request(
                        f'{spec.metrics_base_url}/metrics',
                        timeout_s=HTTP_PROBE_TIMEOUT_S,
                    )
                    pre_pause_coll_snap = (
                        parse_fleet_metrics(pre_pause_coll_raw.body)
                        if pre_pause_coll_raw.status_code == 200
                        else collector_baseline
                    )
                    errors_before_pause = pre_pause_coll_snap.total_errors
                    web_pids_pre_pause = list_app_backend_pids(
                        spec.direct_db_url,
                        application_name=spec.web_app_name,
                    )
                    metrics_pids_pre_pause = list_app_backend_pids(
                        spec.direct_db_url,
                        application_name=spec.metrics_app_name,
                    )
                    pre_connected_pause = (
                        pre_pause_read.status_code == 200
                        and bool(web_pids_pre_pause)
                        and bool(metrics_pids_pre_pause)
                    )

                    paused_start = False
                    paused_end = False
                    reqs_pause: tuple[L15HttpRequestObservation, ...] = ()
                    meta_pause_raw: _HttpRawResponse | None = None
                    web_metrics_pause_raw: _HttpRawResponse | None = None
                    web_metrics_pause_snap: FleetMetricsSnapshot | None = None
                    coll_status_pause: int | None = None
                    coll_snap_pause: FleetMetricsSnapshot | None = None
                    collector_running_during_pause = False

                    try:
                        env.docker.pause('postgres')
                        paused_start = env.docker.inspect('postgres').paused
                        env.mark_fault_injected(f'{spec.row_id} db.pause (docker pause postgres)')
                        t_fault_injected = True

                        reqs_pause, meta_pause_raw = await _fire_web_fault_burst(
                            spec.web_base_url,
                            seed_task_id=seed_task_id,
                            http_timeout_s=bounds.pause_request_upper_bound_s
                            + HTTP_CLIENT_OVERHEAD_S,
                        )

                        # Wait until mounted /monitoring/metrics due read triggers while paused.
                        due_pause_s = (
                            web_metrics_last_scrape_t
                            + FLEET_COLLECT_INTERVAL_S
                            + FLEET_INTERVAL_EXTRA_S
                            - time.monotonic()
                        )
                        if due_pause_s > 0.0:
                            await asyncio.sleep(due_pause_s)
                        web_metrics_pause_raw = await _http_request(
                            f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                            timeout_s=bounds.web_metrics_pause_upper_bound_s
                            + HTTP_CLIENT_OVERHEAD_S,
                        )
                        web_metrics_last_scrape_t = time.monotonic()
                        web_metrics_pause_snap = (
                            parse_fleet_metrics(web_metrics_pause_raw.body)
                            if web_metrics_pause_raw.status_code == 200
                            else None
                        )

                        coll_status_pause, coll_snap_pause = (
                            await _wait_for_collector_failed_tick(
                                spec.metrics_base_url,
                                errors_before=errors_before_pause,
                                timeout_s=bounds.collector_pause_wait_s,
                            )
                        )
                        collector_running_during_pause = env.docker.inspect(
                            spec.metrics_service,
                        ).running
                        paused_end = env.docker.inspect('postgres').paused
                    finally:
                        try:
                            _ensure_postgres_unpaused(env.docker, phase=f'{spec.row_id}_db_pause')
                        except PostgresUnpauseError as exc:
                            cleanup_errors.append(f'pause unpause postgres: {exc}')

                    # Post-pause recovery without restarting web or collector.
                    wait_postgres(spec.direct_db_url)
                    web_running_after_pause = env.docker.inspect(spec.web_service).running
                    collector_running_after_pause = env.docker.inspect(
                        spec.metrics_service,
                    ).running
                    rec_read_pause = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                        timeout_s=bounds.pause_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                    )
                    rec_meta_pause = await _http_request(
                        f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                        timeout_s=bounds.pause_request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                    )
                    rec_meta_pause_json = _parse_json_object(rec_meta_pause.body)
                    rec_coll_pause_snap: FleetMetricsSnapshot | None = None
                    try:
                        rec_coll_pause_snap = await _wait_for_collector_healthy(
                            spec.metrics_base_url,
                            timeout_s=bounds.collector_recovery_wait_s,
                        )
                    except Exception:
                        last_raw = await _http_request(
                            f'{spec.metrics_base_url}/metrics',
                            timeout_s=HTTP_PROBE_TIMEOUT_S,
                        )
                        if last_raw.status_code == 200:
                            rec_coll_pause_snap = parse_fleet_metrics(last_raw.body)

                    meta_pause_json = (
                        _parse_json_object(meta_pause_raw.body)
                        if meta_pause_raw is not None
                        else {}
                    )
                    pause_obs = L15FaultSubcaseObservation(
                        mechanism=L15FaultMechanism.PAUSE,
                        fault_proven_at_source=paused_start and paused_end,
                        pre_fault_backends_connected=pre_connected_pause,
                        web_requests=reqs_pause,
                        request_upper_bound_s=bounds.pause_request_upper_bound_s,
                        meta_status_during_fault=(
                            meta_pause_raw.status_code if meta_pause_raw is not None else None
                        ),
                        meta_schema_state_during_fault=(
                            str(meta_pause_json['schema_state'])
                            if 'schema_state' in meta_pause_json
                            else None
                        ),
                        web_metrics_status=(
                            web_metrics_pause_raw.status_code
                            if web_metrics_pause_raw is not None
                            else None
                        ),
                        web_metrics_elapsed_s=(
                            web_metrics_pause_raw.elapsed_s
                            if web_metrics_pause_raw is not None
                            else None
                        ),
                        web_metrics_upper_bound_s=bounds.web_metrics_pause_upper_bound_s,
                        web_metrics_failed_queries_count=(
                            web_metrics_pause_snap.failed_queries_count
                            if web_metrics_pause_snap is not None
                            else 0
                        ),
                        expected_fleet_queries=FLEET_QUERY_COUNT,
                        collector_running_during_fault=collector_running_during_pause,
                        collector_status_during_fault=coll_status_pause,
                        collector_failed_queries_during_fault=(
                            coll_snap_pause.failed_queries_count
                            if coll_snap_pause is not None
                            else 0
                        ),
                        collector_errors_delta=(
                            coll_snap_pause.total_errors - errors_before_pause
                            if coll_snap_pause is not None
                            else 0
                        ),
                        collector_stale_gauge_absent=(
                            not coll_snap_pause.schema_version_present
                            if coll_snap_pause is not None
                            else False
                        ),
                        web_running_after_fault=web_running_after_pause,
                        collector_running_after_fault=collector_running_after_pause,
                        post_recovery_read_status=rec_read_pause.status_code,
                        post_recovery_meta_schema_state=(
                            str(rec_meta_pause_json['schema_state'])
                            if 'schema_state' in rec_meta_pause_json
                            else None
                        ),
                        post_recovery_collector_failed_queries=(
                            rec_coll_pause_snap.failed_queries_count
                            if rec_coll_pause_snap is not None
                            else FLEET_QUERY_COUNT
                        ),
                        post_recovery_collector_schema_gauge_present=(
                            rec_coll_pause_snap.schema_version_present
                            if rec_coll_pause_snap is not None
                            else False
                        ),
                    )
                except AssertionError:
                    raise
                except Exception as exc:
                    setup_errors.append(f'pause: {type(exc).__name__}: {exc}')
                    pause_obs = L15FaultSubcaseObservation(
                        mechanism=L15FaultMechanism.PAUSE,
                        fault_proven_at_source=False,
                        pre_fault_backends_connected=False,
                        web_requests=(),
                        request_upper_bound_s=bounds.pause_request_upper_bound_s,
                        meta_status_during_fault=None,
                        meta_schema_state_during_fault=None,
                        web_metrics_status=None,
                        web_metrics_elapsed_s=None,
                        web_metrics_upper_bound_s=bounds.web_metrics_pause_upper_bound_s,
                        web_metrics_failed_queries_count=0,
                        expected_fleet_queries=FLEET_QUERY_COUNT,
                        collector_running_during_fault=False,
                        collector_status_during_fault=None,
                        collector_failed_queries_during_fault=0,
                        collector_errors_delta=0,
                        collector_stale_gauge_absent=False,
                        web_running_after_fault=False,
                        collector_running_after_fault=False,
                        post_recovery_read_status=None,
                        post_recovery_meta_schema_state=None,
                        post_recovery_collector_failed_queries=FLEET_QUERY_COUNT,
                        post_recovery_collector_schema_gauge_present=False,
                        setup_failed=True,
                    )
    except AssertionError:
        raise
    except Exception as exc:
        setup_errors.append(f'unhandled: {type(exc).__name__}: {exc}')
    finally:
        try:
            _ensure_postgres_unpaused(env.docker, phase=f'{spec.row_id}_cleanup')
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
            cleanup_errors.append(f'verify backends cleared: {exc}')

    obs = L15Observation(
        client=spec.client_key,
        cold_boot=cold_obs,
        refuse=refuse_obs,
        pause=pause_obs,
        cleanup_failed=bool(cleanup_errors),
    )
    decision = decide_l15_verdict(obs)

    def _subcase_summary(sub: L15FaultSubcaseObservation | None) -> str:
        if sub is None:
            return 'not_run'
        statuses = [r.status_code for r in sub.web_requests]
        max_s = round(max((r.elapsed_s for r in sub.web_requests), default=0.0), 3)
        return (
            f'statuses={statuses} max_req={max_s}s<={sub.request_upper_bound_s:g}s '
            f'meta={sub.meta_status_during_fault}/{sub.meta_schema_state_during_fault} '
            f'web_metrics={sub.web_metrics_status}@{sub.web_metrics_elapsed_s}s'
            f'(failed={sub.web_metrics_failed_queries_count}/{sub.expected_fleet_queries}) '
            f'collector_failed={sub.collector_failed_queries_during_fault}/'
            f'{sub.expected_fleet_queries}(err_delta={sub.collector_errors_delta}) '
            f'recovered_read={sub.post_recovery_read_status} '
            f'recovered_collector_failed={sub.post_recovery_collector_failed_queries}'
        )

    cold_summary = (
        f'meta={cold_obs.meta_status_code}/{cold_obs.meta_schema_state}/'
        f'{cold_obs.meta_actions}/{cold_obs.meta_disabled_reason}, '
        f'read={cold_obs.read_status_code}@{cold_obs.read_elapsed_s}s, '
        f'recovered={cold_obs.recovered_meta_schema_state}/{cold_obs.recovered_meta_actions}'
        if cold_obs is not None
        else 'not_run'
    )
    summary_parts = [
        f'profile={env.timing.name} (pool_timeout={bounds.pool_timeout_s}s)',
        f'cold_boot: {cold_summary}',
        f'db.refuse: {_subcase_summary(refuse_obs)}',
        f'db.pause: {_subcase_summary(pause_obs)}',
    ]
    if setup_errors:
        summary_parts.append(f'setup_errors={setup_errors}')
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row=spec.row_id,
        fault=(
            f'{spec.display_name} mounted web UI ({MOUNT_PATH}) and standalone horsies metrics '
            f'fleet collector under cold-boot db.refuse, warm db.refuse ({WEB_PROXY_NAME} '
            'disabled), and db.pause (docker pause postgres)'
        ),
        invariant=(
            'Retryable DB failures return HTTP 503 on read and action routes within '
            'pool_timeout + cancel bounds; /api/meta never reports ABSENT on unreachable DB '
            '(UNKNOWN when cold, retained MATCH when warm); mounted /metrics and standalone '
            'fleet collector stay alive with zero restarts, mark all 7 queries failed without '
            'stale gauges, and recover cleanly'
        ),
        clients=spec.display_name,
        precondition=(
            f'Linux Docker Compose stack with {spec.web_service} and {spec.metrics_service} '
            f'routed through {WEB_PROXY_NAME}; profile={env.timing.name} '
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
            'profile': env.timing.name,
            'pool_timeout_s': bounds.pool_timeout_s,
            'refuse_request_upper_bound_s': bounds.refuse_request_upper_bound_s,
            'pause_request_upper_bound_s': bounds.pause_request_upper_bound_s,
            'web_metrics_refuse_upper_bound_s': bounds.web_metrics_refuse_upper_bound_s,
            'web_metrics_pause_upper_bound_s': bounds.web_metrics_pause_upper_bound_s,
            'seed_task_id': seed_task_id,
            'fault_injected': t_fault_injected,
            'setup_errors': setup_errors,
            'cleanup_errors': cleanup_errors,
        },
    )

    if spec.client_key == 'python':
        await env.verify_and_record(
            record,
            expected_task_ids=[str(u) for u in expected_uuids],
        )
    else:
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


@pytest.mark.fault_row('L15-python')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_python_web_under_db_failure(fault_env: FaultEnv) -> None:
    await _run_l15_for_client(fault_env, 'python')


@pytest.mark.fault_row('L15-rust')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_rust_web_under_db_failure(fault_env: FaultEnv) -> None:
    await _run_l15_for_client(fault_env, 'rust')


@pytest.mark.fault_row('L15-ts')
@pytest.mark.asyncio(loop_scope='session')
async def test_l15_ts_web_under_db_failure(fault_env: FaultEnv) -> None:
    await _run_l15_for_client(fault_env, 'typescript')
