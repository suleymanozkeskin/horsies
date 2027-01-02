"""Fault Rows L15-{python,rust,ts}-{cold,refuse,pause}: the mounted web UI and its fleet metrics under DB failure.

One independent manifest row per (client, sub-case) under ``O13/db-stop``
so no client or sub-case colors another:

- ``L15-{python,rust,ts}-cold``: Cold boot of observe-only web mount (nested at
  ``/monitoring`` with ``AllowAll``) under ``db.refuse`` (Toxiproxy ``web-pg`` disabled):
  ``GET /monitoring/api/meta`` reports ``schema_state="UNKNOWN"`` (never ``"ABSENT"``),
  ``actions="DISABLED"``, ``actions_disabled_reason="SCHEMA_UNKNOWN"``,
  ``base_path="/monitoring"``; ``GET /monitoring/api/tasks`` returns HTTP ``503`` within the
  derived request bound; after re-enabling ``web-pg``, ``/monitoring/api/meta`` recovers to
  ``MATCH``/``ENABLED`` and ``GET /monitoring/api/tasks`` returns HTTP ``200`` with zero DDL
  captured by PostgreSQL's ``ddl_command_start`` event trigger and zero container restarts.
- ``L15-{python,rust,ts}-refuse``: Warm web mount under ``db.refuse`` (Toxiproxy ``web-pg``
  disabled + zero ``pg_stat_activity`` backends): concurrent read & action routes return HTTP
  ``503`` within the derived bound; ``/monitoring/api/meta`` retains ``MATCH``; the fleet
  collector, which is the route ``/monitoring/metrics`` of the same process, answers ``200``, marks
  every fleet query failed, increments ``perennial_fleet_query_errors_total`` of EVERY query
  (per-query delta >= 1), and shows no state gauge of the reading before the fault; the row
  executes zero DDL and recovers with zero restarts, and the state gauges come back.
- ``L15-{python,rust,ts}-pause``: Warm web mount under ``db.pause`` (``docker pause postgres`` +
  protocol-layer ``SELECT 1`` unresponsive source probe): same assertions with both a derived
  lower bound (distinguishing frozen PostgreSQL from instant refusal) and derived upper bound.

The fleet metrics are read three times, always at ``/monitoring/metrics`` of the web service: before the
fault, in it, and after it. No client has a collector process of its own
(``core/src/cluster_gauges/fleet.rs``).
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
    CALLER_WORK_BOUND_MS,
    WORST_END_AFTER_DEADLINE_MS,
    ProfileTiming,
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
    FLEET_STATE_GAUGES_ALWAYS_WRITTEN,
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

# One read or command of the web UI is one unit of work for a caller, with its wait for a connection (CALLER_WORK_BOUND_MS: the
# declared wait of each client here is not longer), then the cancel of a statement with no answer. A reading of the fleet
# takes one unit too when the database does not answer: its first read fails, and then no other query runs.
READ_UNIT_END_S: Final = (CALLER_WORK_BOUND_MS + WORST_END_AFTER_DEADLINE_MS) / 1_000.0
# core/src/cluster_gauges/fleet.rs FLEET_READ_INTERVAL, pinned in the unit tests.
FLEET_COLLECT_INTERVAL_S: Final = 15.0
FLEET_QUERY_COUNT: Final = len(FLEET_QUERY_NAMES)

# Harness operational slack, tolerance, and poll constants.
WEB_PROXY_NAME: Final = 'web-pg'
MOUNT_PATH: Final = '/monitoring'
INTENT_HEADER: Final = 'X-Perennial-Intent'
INTENT_VALUE: Final = 'action'
HTTP_HANDLING_SLACK_S: Final = 4.0
FLEET_RECOVERY_SLACK_S: Final = 8.0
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
    'postgresql://perennial:perennial@postgres:5432/perennial_faults_rust'
    '?application_name=fault_runner_rust_direct'
)
DEFAULT_TS_DIRECT_DB_URL: Final = (
    'postgresql://perennial:perennial@postgres:5432/perennial_faults_ts'
    '?application_name=fault_runner_ts_direct'
)


@dataclass(frozen=True, slots=True)
class L15DerivedBounds:
    """Product-derived time bounds of the web UI under a database that does not answer."""

    request_upper_bound_s: float
    pause_lower_bound_s: float
    fleet_recovery_wait_s: float


def derive_l15_bounds(timing: ProfileTiming) -> L15DerivedBounds:
    """Derive the L15 time bounds from named product constants. Pure.

    A paused server answers no connect, so an answer of the web UI before the connect timeout is a refusal and not a
    pause: ``pause_lower_bound_s``.
    """
    request_upper_bound_s = READ_UNIT_END_S + HTTP_HANDLING_SLACK_S
    return L15DerivedBounds(
        request_upper_bound_s=request_upper_bound_s,
        pause_lower_bound_s=timing.effective_connect_timeout_s - PAUSE_LOWER_TOLERANCE_S,
        fleet_recovery_wait_s=FLEET_COLLECT_INTERVAL_S + request_upper_bound_s + FLEET_RECOVERY_SLACK_S,
    )


@dataclass(frozen=True, slots=True)
class L15ClientSpec:
    """Service, endpoint, and database coordinates for one client family."""

    row_prefix: str
    client_key: str
    display_name: str
    web_service: str
    web_base_url: str
    worker_service: str
    client_ctl_service: str | None
    ctl_command_prefix: tuple[str, ...]
    direct_db_url: str
    db_name: str
    web_app_name: str
    worker_app_name: str


def _client_spec_for(env: FaultEnv, client_key: str) -> L15ClientSpec:
    if client_key == 'python':
        return L15ClientSpec(
            row_prefix='L15-python',
            client_key='python',
            display_name='Python',
            web_service='web-python',
            web_base_url='http://web-python:8080',
            worker_service='worker',
            client_ctl_service=None,
            ctl_command_prefix=(),
            direct_db_url=env.direct_db_url,
            db_name='perennial_faults',
            web_app_name='fault_web_python',
            worker_app_name='fault_worker',
        )
    if client_key == 'rust':
        return L15ClientSpec(
            row_prefix='L15-rust',
            client_key='rust',
            display_name='Rust',
            web_service='web-rust',
            web_base_url='http://web-rust:8081',
            worker_service='worker-rust',
            client_ctl_service='client-rust',
            ctl_command_prefix=('perennial-fault-rust', 'ctl'),
            direct_db_url=os.environ.get('FAULT_RUST_DIRECT_DB_URL', DEFAULT_RUST_DIRECT_DB_URL),
            db_name='perennial_faults_rust',
            web_app_name='fault_web_rust',
            worker_app_name='fault_worker_rust',
        )
    if client_key == 'typescript':
        return L15ClientSpec(
            row_prefix='L15-ts',
            client_key='typescript',
            display_name='TypeScript',
            web_service='web-ts',
            web_base_url='http://web-ts:8082',
            worker_service='worker-ts',
            client_ctl_service='client-ts',
            ctl_command_prefix=('node', '/workspace/faults/tier1/clients/typescript/main.ts', 'ctl'),
            direct_db_url=os.environ.get('FAULT_TS_DIRECT_DB_URL', DEFAULT_TS_DIRECT_DB_URL),
            db_name='perennial_faults_ts',
            web_app_name='fault_web_ts',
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


async def _wait_for_healthy_fleet_metrics(web_base_url: str, *, timeout_s: float) -> FleetMetricsSnapshot:
    """Read the fleet metrics of the web UI until every query answered and their state gauges are there.

    Raises ``RuntimeError`` with the last status and reading when that does not come within ``timeout_s``.
    """
    deadline = time.monotonic() + timeout_s
    last_status: int | None = None
    last_snap: FleetMetricsSnapshot | None = None
    while time.monotonic() < deadline:
        resp = await _http_request(f'{web_base_url}{MOUNT_PATH}/metrics', timeout_s=HTTP_PROBE_TIMEOUT_S)
        last_status = resp.status_code
        if resp.status_code == 200:
            last_snap = parse_fleet_metrics(resp.body)
            if (
                all(last_snap.failed_by_query.get(q) == 0 for q in FLEET_QUERY_NAMES)
                and FLEET_STATE_GAUGES_ALWAYS_WRITTEN <= last_snap.state_gauges
            ):
                return last_snap
        await asyncio.sleep(METRICS_POLL_S)
    raise RuntimeError(
        f'{web_base_url}{MOUNT_PATH}/metrics showed no healthy fleet reading within {timeout_s}s '
        f'(status={last_status}, last={last_snap})',
    )


def _ensure_database_exists(admin_db_url: str, db_name: str) -> None:
    if not db_name.replace('_', '').isalnum():
        raise ValueError(f'Unsafe database name: {db_name!r}')
    with psycopg.connect(admin_db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT 1 FROM pg_database WHERE datname = %s', (db_name,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{db_name}" OWNER perennial')
    set_database_idle_timeout(admin_db_url, db_name)


def _truncate_client_db_if_initialized(db_url: str) -> None:
    ensure_external_tables(db_url)
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('perennial.perennial_task_runs') IS NOT NULL")
            row = cur.fetchone()
            has_perennial_schema = bool(row[0]) if row is not None else False
    if has_perennial_schema:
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
) -> tuple[tuple[L15HttpRequestObservation, ...], _HttpRawResponse]:
    """Fire concurrent read, action and meta requests against the mounted web UI."""
    targets: list[tuple[str, str, dict[str, str] | None, bytes | None]] = [
        ('GET', f'{MOUNT_PATH}/api/tasks', None, None),
        ('GET', f'{MOUNT_PATH}/api/tasks/{seed_task_id}', None, None),
        ('GET', f'{MOUNT_PATH}/api/workers', None, None),
        (
            'POST',
            f'{MOUNT_PATH}/api/tasks/{seed_task_id}/cancel',
            {INTENT_HEADER: INTENT_VALUE, 'Content-Type': 'application/json'},
            b'{"reason":"l15 fault probe","scope":"STOP_IF_RUNNING"}',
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
    for svc in (spec.web_service, spec.worker_service):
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
            application_names=(spec.web_app_name,),
            timeout_s=BACKEND_DRAIN_WAIT_S,
        )
        if leftover:
            cleanup_errors.append(
                f'leftover web backends in pg_stat_activity: {sorted(leftover)}',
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
    await env.record_client_with_invariants(record, violations=extra_violations)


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
                request_timeout_s=bounds.request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )
            cold_meta_json = _parse_json_object(cold_meta_raw.body)
            cold_read_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                method='GET',
                timeout_s=bounds.request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )

            env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
            rec_meta_raw, rec_meta_json = await _wait_for_meta_match(
                spec.web_base_url,
                timeout_s=bounds.request_upper_bound_s,
            )
            rec_read_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                method='GET',
                timeout_s=bounds.request_upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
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
        read_upper_bound_s=bounds.request_upper_bound_s,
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
        f'profile={env.timing.name}',
        f'ddl_events={len(ddl_events)}',
        f'cold_meta={obs.meta_status_code}/{obs.meta_schema_state}/{obs.meta_actions}/{obs.meta_disabled_reason}',
        f'cold_read={obs.read_status_code}@{obs.read_elapsed_s}s<={bounds.request_upper_bound_s:g}s',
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
            f'(read unit end {READ_UNIT_END_S:g}s, connect_timeout={env.timing.effective_connect_timeout_s:g}s)'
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
            'read_upper_bound_s': bounds.request_upper_bound_s,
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
    lower_bound_s = bounds.pause_lower_bound_s if is_pause else 0.0
    upper_bound_s = bounds.request_upper_bound_s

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
    fleet_before: FleetMetricsSnapshot | None = None
    web_running_during = False
    web_running_after = False
    rec_read_raw: _HttpRawResponse | None = None
    rec_meta_json: dict[str, Any] = {}
    rec_fleet: FleetMetricsSnapshot | None = None
    per_query_deltas: tuple[tuple[str, int], ...] = tuple((q, 0) for q in FLEET_QUERY_NAMES)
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
            env.toxiproxy.set_enabled(WEB_PROXY_NAME, True)
            seed_task_id, expected_uuids = await _seed_client_db_and_task(env, spec)
            ddl_trigger_installed = install_ddl_guard(spec.direct_db_url)

            # Start the web mount and warm it.
            env.docker.start(spec.web_service)
            await _wait_for_http_ready(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=WEB_BOOT_TIMEOUT_S,
            )
            warm_meta_raw, warm_meta_json = await _wait_for_meta_match(
                spec.web_base_url,
                timeout_s=bounds.request_upper_bound_s,
            )
            if warm_meta_raw.status_code != 200 or _meta_schema_state(warm_meta_json) != 'MATCH':
                raise RuntimeError(
                    f'warm /api/meta did not reach MATCH: {warm_meta_raw.status_code} {warm_meta_json}',
                )
            warm_tasks = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                timeout_s=bounds.request_upper_bound_s,
            )
            if warm_tasks.status_code != 200:
                raise RuntimeError(f'warm GET /monitoring/api/tasks returned {warm_tasks.status_code}')
            fleet_before = await _wait_for_healthy_fleet_metrics(
                spec.web_base_url,
                timeout_s=METRICS_READY_TIMEOUT_S,
            )
            fleet_read_before_mono = time.monotonic()

            # Refresh /api/meta right before fault injection so cached MATCH is fresh within 60s TTL.
            await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=HTTP_PROBE_TIMEOUT_S,
            )
            web_pids_before = list_app_backend_pids(
                spec.direct_db_url,
                application_name=spec.web_app_name,
            )
            pre_connected = bool(web_pids_before)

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
                        app_names=(spec.web_app_name,),
                        timeout_s=BACKEND_DRAIN_WAIT_S,
                    )
                    fault_proven_at_source = proxy_off and backends_dropped
                    env.mark_fault_injected(f'{row_id} warm db.refuse on {WEB_PROXY_NAME}')

                reqs, meta_raw = await _fire_web_fault_burst(
                    spec.web_base_url,
                    seed_task_id=seed_task_id,
                    http_timeout_s=upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                )
                meta_json = _parse_json_object(meta_raw.body)

                # The web UI keeps a reading for FLEET_COLLECT_INTERVAL_S. A scrape after that time reads the database
                # itself, so this one reads it in the fault.
                due_wait_s = (
                    fleet_read_before_mono
                    + FLEET_COLLECT_INTERVAL_S
                    + FLEET_INTERVAL_EXTRA_S
                    - time.monotonic()
                )
                if due_wait_s > 0.0:
                    await asyncio.sleep(due_wait_s)
                wm_raw = await _http_request(
                    f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                    timeout_s=upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
                )
                wm_snap = parse_fleet_metrics(wm_raw.body) if wm_raw.status_code == 200 else None

                web_running_during = env.docker.inspect(spec.web_service).running
                if wm_snap is not None:
                    per_query_deltas = tuple(
                        (q, wm_snap.errors_by_query.get(q, 0) - fleet_before.errors_by_query.get(q, 0))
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
                    fault_proven_at_source = (
                        fault_proven_at_source
                        and proxy_still_off
                        and not web_pids_end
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

            # Post-fault recovery without restarting the web process.
            web_running_after = env.docker.inspect(spec.web_service).running
            rec_read_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/tasks',
                timeout_s=upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )
            rec_meta_raw = await _http_request(
                f'{spec.web_base_url}{MOUNT_PATH}/api/meta',
                timeout_s=upper_bound_s + HTTP_CLIENT_OVERHEAD_S,
            )
            rec_meta_json = _parse_json_object(rec_meta_raw.body)
            try:
                rec_fleet = await _wait_for_healthy_fleet_metrics(
                    spec.web_base_url,
                    timeout_s=bounds.fleet_recovery_wait_s,
                )
            except RuntimeError:
                # Not recovered in time: the last reading goes to the verdict, which turns red on it.
                last_raw = await _http_request(
                    f'{spec.web_base_url}{MOUNT_PATH}/metrics',
                    timeout_s=HTTP_PROBE_TIMEOUT_S,
                )
                if last_raw.status_code == 200:
                    rec_fleet = parse_fleet_metrics(last_raw.body)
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
        request_lower_bound_s=lower_bound_s,
        request_upper_bound_s=upper_bound_s,
        meta_status_during_fault=meta_raw.status_code if meta_raw is not None else None,
        meta_schema_state_during_fault=_meta_schema_state(meta_json),
        web_metrics_status=wm_raw.status_code if wm_raw is not None else None,
        web_metrics_elapsed_s=wm_raw.elapsed_s if wm_raw is not None else None,
        web_metrics_lower_bound_s=lower_bound_s,
        web_metrics_upper_bound_s=upper_bound_s,
        web_metrics_failed_queries_count=(
            wm_snap.failed_queries_count if wm_snap is not None else 0
        ),
        expected_fleet_queries=FLEET_QUERY_NAMES,
        per_query_errors_delta=per_query_deltas,
        state_gauges_before_fault=fleet_before.state_gauges if fleet_before is not None else frozenset(),
        state_gauges_during_fault=wm_snap.state_gauges if wm_snap is not None else frozenset(),
        web_running_during_fault=web_running_during,
        web_running_after_fault=web_running_after,
        post_recovery_read_status=rec_read_raw.status_code if rec_read_raw is not None else None,
        post_recovery_meta_schema_state=_meta_schema_state(rec_meta_json),
        post_recovery_failed_queries=(
            rec_fleet.failed_queries_count if rec_fleet is not None else FLEET_QUERY_COUNT
        ),
        post_recovery_state_gauges=rec_fleet.state_gauges if rec_fleet is not None else frozenset(),
        setup_failed=setup_failed,
        cleanup_failed=bool(cleanup_errors),
    )
    decision = decide_l15_fault_subcase_verdict(obs)

    statuses = [r.status_code for r in reqs]
    min_s = round(min((r.elapsed_s for r in reqs), default=0.0), 3)
    max_s = round(max((r.elapsed_s for r in reqs), default=0.0), 3)
    # class_coverage runs no query of its own, so its error counter stays 0.
    min_q_delta = min((d for q, d in per_query_deltas if q != 'class_coverage'), default=0)
    sum_q_delta = sum(d for _, d in per_query_deltas)
    summary_parts = [
        f'profile={env.timing.name}',
        f'ddl_events={len(ddl_events)}',
        f'statuses={statuses} req_s=[{min_s},{max_s}]in[{lower_bound_s:g},{upper_bound_s:g}]',
        f'meta={obs.meta_status_during_fault}/{obs.meta_schema_state_during_fault}',
        f'web_metrics={obs.web_metrics_status}@{obs.web_metrics_elapsed_s}s'
        f'in[{lower_bound_s:g},{upper_bound_s:g}]'
        f'(failed={obs.web_metrics_failed_queries_count}/{FLEET_QUERY_COUNT})',
        f'per_query_err_min={min_q_delta},sum={sum_q_delta}',
        f'state_gauges_in_fault={sorted(obs.state_gauges_during_fault)}',
        f'recovered_read={obs.post_recovery_read_status}',
        f'recovered_failed={obs.post_recovery_failed_queries}',
    ]
    if setup_errors:
        summary_parts.append(f'setup_errors={setup_errors}')
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    fault_desc = (
        f'{spec.display_name} mounted web UI ({MOUNT_PATH}) and its fleet metrics under db.pause '
        '(docker pause postgres + unresponsive SELECT 1 source probe)'
        if is_pause
        else f'{spec.display_name} mounted web UI ({MOUNT_PATH}) and its fleet metrics under warm '
        f'db.refuse ({WEB_PROXY_NAME} disabled + 0 pg_stat_activity backends)'
    )
    record = RowRecord(
        row=row_id,
        fault=fault_desc,
        invariant=(
            'Concurrent read and action routes return HTTP 503 within derived bounds; '
            'warm /api/meta retains MATCH (never ABSENT); the fleet metrics of the same process mark '
            'every query failed with an error increment >= 1 each, show no state gauge of the reading '
            'before the fault, and come back; zero DDL and zero restarts'
        ),
        clients=spec.display_name,
        precondition=(
            f'Linux Docker Compose stack with {spec.web_service} routed through {WEB_PROXY_NAME}; '
            f'profile={env.timing.name} (read unit end {READ_UNIT_END_S:g}s, '
            f'connect_timeout={env.timing.effective_connect_timeout_s:g}s)'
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
            'request_lower_bound_s': lower_bound_s,
            'request_upper_bound_s': upper_bound_s,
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
            'per_query_errors_delta': dict(per_query_deltas),
            'state_gauges_before_fault': sorted(obs.state_gauges_before_fault),
            'state_gauges_during_fault': sorted(obs.state_gauges_during_fault),
            'post_recovery_state_gauges': sorted(obs.post_recovery_state_gauges),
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
