"""Tier 2 Fault Row L12: revoked CREATE and the database clock past the leaf horizon.

Promise: revoke CREATE and move the database clock past the leaf horizon; the health alarm
fires before lapse; writers return ``TransientError(ID_RANGE_NOT_OPEN)`` cleanly without
corrupting state.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Final

import psycopg
import pytest

import perennial
from faults.tier1.app import instance
from faults.tier1.app.instance import app, fault_echo
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import (
    ensure_external_tables,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.public_api import (
    db_uuid_of,
    wait_task_detail,
    wait_worker_state_published,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.faketime import (
    LEAVES_AHEAD,
    LEAVES_AHEAD_REQUIRED,
    ONE_DAY_S,
    REINIT_FAKETIME_MARKER,
    fetch_pg_clock_epoch,
    fetch_pg_postmaster_start_time,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L12Observation,
    decide_l12_partition_lapse_verdict,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    PRIMARY_UPSTREAM,
    Tier2FaultEnv,
    _write_atomic_marker,
)

FAKETIME_UPSTREAM: Final = 'pg-faketime:5432'
CLIENT_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
    'producer-pg',
)
DEFAULT_FAKETIME_DIRECT_DB_URL: Final = (
    'postgresql://perennial:perennial@pg-faketime:5432/perennial_faults'
    '?application_name=fault_faketime_admin'
)
# With daily leaves and no coverage, one leaf fewer than required is ahead after this time.
ALARM_OFFSET_S: Final = (LEAVES_AHEAD - LEAVES_AHEAD_REQUIRED + 1) * ONE_DAY_S
# With daily leaves and no coverage, no leaf holds the current day after this time.
LAPSE_OFFSET_S: Final = (LEAVES_AHEAD + 1) * ONE_DAY_S
TASK_TIMEOUT_S: Final = 45.0
CLOCK_JUMP_TIMEOUT_S: Final = 5.0
WORKER_READY_TIMEOUT_S: Final = 45.0
CLOCK_SLACK_S: Final = 2.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
    json.JSONDecodeError,
)

ROLE_SQL: Final = (
    "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'l12_app') THEN "
    "CREATE ROLE l12_app LOGIN PASSWORD 'l12_app'; END IF; END $$",
    'GRANT CONNECT, TEMP ON DATABASE perennial_faults TO l12_app',
    'GRANT USAGE ON SCHEMA perennial, public TO l12_app',
    'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA perennial TO l12_app',
    'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA perennial TO l12_app',
    'GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA perennial TO l12_app',
    'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO l12_app',
)


async def _wait_clock_offset(
    db_url: str,
    *,
    baseline_epoch: float,
    offset_s: int,
    timeout_s: float = CLOCK_JUMP_TIMEOUT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        now_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, db_url)
        if now_epoch >= baseline_epoch + offset_s - CLOCK_SLACK_S:
            return True
        await asyncio.sleep(0.05)
    return False


def _ranges_ahead_min(db_url: str) -> int | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT MIN(cnt)::int FROM (
                    SELECT c.retention_class_id,
                           COUNT(p.range_id) FILTER (
                               WHERE perennial.perennial_uuid_time(p.lower_id) > perennial.perennial_now()
                                 AND p.state = 1
                           )::int AS cnt
                    FROM perennial.perennial_retention_classes c
                    LEFT JOIN perennial.perennial_partition_ranges p
                      ON p.retention_class_id = c.retention_class_id
                    WHERE c.kind = 1
                    GROUP BY c.retention_class_id
                ) q
                """,
            )
            row = cur.fetchone()
    return None if row is None or row[0] is None else int(row[0])


def _task_end_outcome(db_url: str, task_id: str) -> int | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT outcome FROM perennial.perennial_task_run_ends WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else None


def _task_run_count(db_url: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT COUNT(*)::int FROM perennial.perennial_task_runs')
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _create_l12_role(db_url: str) -> None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            for statement in ROLE_SQL:
                cur.execute(statement)
            cur.execute(
                "SELECT has_schema_privilege('l12_app', 'perennial', 'CREATE')",
            )
            row = cur.fetchone()
            if row is None or bool(row[0]):
                raise RuntimeError('l12_app unexpectedly has CREATE on schema perennial')


def _worker_row_alive(db_url: str, *, hostname: str, since_utc: datetime) -> bool:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*)::int FROM perennial.perennial_workers '
                'WHERE hostname = %s AND booted_at >= %s AND dead_at IS NULL AND stopped_at IS NULL',
                (hostname, since_utc),
            )
            row = cur.fetchone()
    return bool(row is not None and int(row[0]) >= 1)


async def _skew_send(offset_s: int, request: dict[str, Any]) -> dict[str, Any]:
    env = dict(os.environ)
    env['LD_PRELOAD'] = '/usr/local/lib/libfaketime.so.1'
    env['FAKETIME'] = f'+{offset_s}s' if offset_s >= 0 else f'{offset_s}s'
    env['FAKETIME_DONT_FAKE_MONOTONIC'] = '1'
    env['FAKETIME_NO_CACHE'] = '1'
    env['SKEW_REQUEST'] = json.dumps(request)
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        '-m',
        'faults.tier2.harness.skew_producer',
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=60.0)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        raise RuntimeError('skew producer timed out')
    text = stdout.decode('utf-8', 'replace')
    err_text = stderr.decode('utf-8', 'replace')
    lines = [line for line in text.splitlines() if line.strip()]
    if proc.returncode != 0 or not lines:
        raise RuntimeError(
            f'skew producer failed rc={proc.returncode} stdout={text[-500:]!r} stderr={err_text[-500:]!r}',
        )
    return json.loads(lines[-1])


async def _health_future_ranges_failing(db_url: str) -> tuple[bool, str]:
    outcome = await app.ops.health()
    if not isinstance(outcome, perennial.Found):
        return False, f'health read failed: {outcome!r}'
    for check in outcome.value.checks:
        if check.name is perennial.HealthCheckName.FUTURE_ID_RANGES:
            return check.status is perennial.HealthCheckStatus.FAILING, check.detail
    return False, 'FUTURE_ID_RANGES check missing'


@pytest.mark.fault_row('L12')
@pytest.mark.asyncio(loop_scope='session')
async def test_l12_partition_lapse(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('l12')
    faketime_db_url = os.environ.get('FAULT_FAKETIME_DIRECT_DB_URL', DEFAULT_FAKETIME_DIRECT_DB_URL)
    tier2_env.reset_fault_state()

    setup_failed = False
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    create_revoked_role_worker = False
    ranges_ahead_before: int | None = None
    health_alarm_before_lapse = False
    alarm_detail = ''
    work_before_lapse_completed_exact = False
    ranges_ahead_after: int | None = None
    send_refused_id_range_not_open = False
    send_error_code: str | None = None
    committed_tasks_before = 0
    committed_tasks_after_exact = 0
    task_run_count_unchanged = False
    worker_alive_zero_restarts = False
    pg_no_restart = False

    expected_task_ids: list[str] = []
    committed_handles: list[tuple[Any, str]] = []
    pg_start_state: Any = None
    pg_start_postmaster = ''
    worker_l12_state: Any = None
    alarm_task_id: str | None = None
    alarm_label: str | None = None

    try:
        try:
            for svc in ('scheduler-l19', 'worker', 'reaper', 'worker-l12', 'pg-faketime'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            write_faketime_offset(tier2_env.shared_dir, 0)
            _write_atomic_marker(tier2_env.shared_dir / REINIT_FAKETIME_MARKER)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-faketime')
            await asyncio.to_thread(wait_postgres, faketime_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(set_current_database_idle_timeout, faketime_db_url)
            pg_start_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
            pg_start_postmaster = await asyncio.to_thread(fetch_pg_postmaster_start_time, faketime_db_url)
            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=FAKETIME_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise RuntimeError('Failed to repoint proxies to pg-faketime')
            tier2_env.active_direct_db_url = faketime_db_url
            await asyncio.to_thread(ensure_external_tables, faketime_db_url)

            await tier2_env.start_worker_ready()
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'worker')
            await asyncio.to_thread(_create_l12_role, faketime_db_url)

            since_utc = datetime.now(timezone.utc) - timedelta(seconds=2)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'worker-l12')
            worker_l12_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker-l12')
            deadline = time.monotonic() + WORKER_READY_TIMEOUT_S
            ready = False
            while time.monotonic() < deadline:
                ready = await asyncio.to_thread(
                    _worker_row_alive,
                    faketime_db_url,
                    hostname=worker_l12_state.hostname,
                    since_utc=since_utc,
                )
                if ready:
                    break
                await asyncio.sleep(0.2)
            if not ready:
                raise RuntimeError('worker-l12 did not register a live worker row')
            await wait_worker_state_published(
                app,
                hostname=worker_l12_state.hostname,
                since_utc=since_utc,
                timeout_s=WORKER_READY_TIMEOUT_S,
            )
            create_revoked_role_worker = True

            for index in range(3):
                label = f'{run_id}_pre_{index}'
                sent = await send_task(fault_echo, label=label)
                if not is_ok(sent):
                    raise RuntimeError(f'Pre-fault send failed: {sent}')
                handle = sent.ok_value
                committed_handles.append((handle, label))
                expected_task_ids.append(str(handle.task_id))
            for handle, label in committed_handles:
                detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                read = await handle.get_async(wait_ms=1_000)
                if (
                    detail.task_row.status != 'COMPLETED'
                    or not (is_ok(read) and isinstance(read.ok_value, Succeeded))
                    or read.ok_value.value != label
                ):
                    raise RuntimeError(f'Pre-fault task {label} did not complete exact')
        except _OPERATIONAL_ERRORS as exc:
            setup_failed = True
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if not setup_failed:
            tier2_env.mark_fault_injected(
                f'L12 revoked CREATE on l12_app role; DB clock +{ALARM_OFFSET_S}s then +{LAPSE_OFFSET_S}s',
            )
            try:
                baseline_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                write_faketime_offset(tier2_env.shared_dir, ALARM_OFFSET_S)
                jumped = await _wait_clock_offset(
                    faketime_db_url,
                    baseline_epoch=baseline_epoch,
                    offset_s=ALARM_OFFSET_S,
                )
                if not jumped:
                    raise RuntimeError('clock did not reach the alarm offset')
                ranges_ahead_before = await asyncio.to_thread(_ranges_ahead_min, faketime_db_url)
                health_alarm_before_lapse, alarm_detail = await _health_future_ranges_failing(faketime_db_url)

                label = f'{run_id}_alarm_{len(committed_handles)}'
                alarm_result = await _skew_send(
                    ALARM_OFFSET_S,
                    {'action': 'send', 'label': label, 'wait': True},
                )
                work_before_lapse_completed_exact = (
                    alarm_result.get('kind') == 'Sent'
                    and alarm_result.get('detail_status') == 'COMPLETED'
                    and alarm_result.get('result') == label
                )
                if alarm_result.get('kind') == 'Sent' and isinstance(alarm_result.get('task_id'), str):
                    alarm_task_id = str(alarm_result['task_id'])
                    alarm_label = label
                    expected_task_ids.append(alarm_task_id)
                committed_tasks_before = len(committed_handles) + (1 if work_before_lapse_completed_exact else 0)

                write_faketime_offset(tier2_env.shared_dir, LAPSE_OFFSET_S)
                jumped = await _wait_clock_offset(
                    faketime_db_url,
                    baseline_epoch=baseline_epoch,
                    offset_s=LAPSE_OFFSET_S,
                )
                if not jumped:
                    raise RuntimeError('clock did not reach the lapse offset')
                ranges_ahead_after = await asyncio.to_thread(_ranges_ahead_min, faketime_db_url)
                before_count = await asyncio.to_thread(_task_run_count, faketime_db_url)
                lapse_result = await _skew_send(
                    LAPSE_OFFSET_S,
                    {'action': 'send', 'label': f'{run_id}_lapsed'},
                )
                if lapse_result.get('kind') == 'NotSent' and lapse_result.get('reason') == 'TransientError':
                    send_error_code = str(lapse_result.get('code', ''))
                else:
                    send_error_code = f"{lapse_result.get('kind')}:{lapse_result.get('reason', '')}:{lapse_result.get('code', '')}"
                send_refused_id_range_not_open = (
                    lapse_result.get('kind') == 'NotSent'
                    and lapse_result.get('reason') == 'TransientError'
                    and lapse_result.get('code') == 'ID_RANGE_NOT_OPEN'
                )
                after_count = await asyncio.to_thread(_task_run_count, faketime_db_url)
                task_run_count_unchanged = before_count == after_count

                for handle, label in committed_handles:
                    try:
                        detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                        read = await handle.get_async(wait_ms=1_000)
                    except _OPERATIONAL_ERRORS:
                        continue
                    if (
                        detail.task_row.status == 'COMPLETED'
                        and is_ok(read)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == label
                    ):
                        committed_tasks_after_exact += 1
                if alarm_task_id is not None and work_before_lapse_completed_exact:
                    try:
                        alarm_outcome = await asyncio.to_thread(
                            _task_end_outcome,
                            faketime_db_url,
                            alarm_task_id,
                        )
                    except _OPERATIONAL_ERRORS:
                        alarm_outcome = None
                    if alarm_outcome == 1:
                        committed_tasks_after_exact += 1

                worker_end = await asyncio.to_thread(tier2_env.docker.inspect, 'worker-l12')
                worker_alive_zero_restarts = (
                    worker_end.running
                    and worker_end.started_at == worker_l12_state.started_at
                    and worker_end.restart_count == 0
                )
                pg_end = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
                pg_end_postmaster = await asyncio.to_thread(fetch_pg_postmaster_start_time, faketime_db_url)
                pg_no_restart = (
                    pg_end.running
                    and pg_end.started_at == pg_start_state.started_at
                    and pg_end.restart_count == 0
                    and pg_end_postmaster == pg_start_postmaster
                )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'fault: {type(exc).__name__}: {exc}'
    finally:
        try:
            write_faketime_offset(tier2_env.shared_dir, 0)
        except OSError as exc:
            cleanup_errors.append(f'reset faketime offset: {type(exc).__name__}: {exc}')

    obs = L12Observation(
        create_revoked_role_worker=create_revoked_role_worker,
        ranges_ahead_before=ranges_ahead_before,
        health_alarm_before_lapse=health_alarm_before_lapse,
        alarm_detail=alarm_detail,
        work_before_lapse_completed_exact=work_before_lapse_completed_exact,
        ranges_ahead_after=ranges_ahead_after,
        send_refused_id_range_not_open=send_refused_id_range_not_open,
        send_error_code=send_error_code,
        committed_tasks_before=committed_tasks_before,
        committed_tasks_after_exact=committed_tasks_after_exact,
        task_run_count_unchanged=task_run_count_unchanged,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        pg_no_restart=pg_no_restart,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (setup_error or post_fault_error),
    )
    dec = decide_l12_partition_lapse_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L12',
        fault='revoked CREATE and database clock past the leaf horizon',
        invariant='Health alarm fires before lapse; writers return TransientError(ID_RANGE_NOT_OPEN) without corrupting state',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL with libfaketime; worker connecting as role l12_app without CREATE on schema perennial',
        verdict=dec.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{dec.verdict.value} ({dec.reason}): {dec.fault_proof or setup_error or post_fault_error or ""}',
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec.fault_proof,
        metrics={
            'profile': timing.name,
            'cell_error': setup_error or post_fault_error,
            'cleanup_errors': cleanup_errors,
            'alarm_detail': alarm_detail,
            'send_error_code': send_error_code,
        },
    )

    try:
        if setup_failed:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='L12',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in ('worker-l12', 'worker', 'reaper', 'pg-faketime'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        try:
            restored = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=PRIMARY_UPSTREAM,
                enabled=True,
            )
            if not restored:
                teardown_errs.append('repoint proxies to primary readback mismatch')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            teardown_errs.append(f'repoint proxies: {type(exc).__name__}: {exc}')
        tier2_env.active_direct_db_url = tier2_env.primary_direct_db_url
        if teardown_errs:
            tier2_env.teardown_errors.extend(teardown_errs)
            pytest.fail(f'L12 cleanup failed: {teardown_errs}')
