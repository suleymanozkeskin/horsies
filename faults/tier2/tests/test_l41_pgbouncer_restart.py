"""Tier 2 Fault Row L41: PgBouncer restart under load with a split session URL.

Promise: restart PgBouncer while the worker writes task ends through its transaction-mode URL
with a direct split session URL; zero ends are lost below ``T_self``, the worker reconnects and
resumes.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Final

import psycopg
import pytest

import perennial
from faults.tier1.app.instance import app, fault_echo, fault_l36_end_shared_async
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import fetch_worker_beat_state, wait_postgres
from faults.tier1.harness.public_api import db_uuid_of, read_task_detail, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.pgbouncer import (
    PgBouncerAdminSnapshot,
    fetch_pgbouncer_admin_snapshot,
    wait_pgbouncer_ready,
)
from faults.tier2.harness.replication import fetch_app_backend_pids
from faults.tier2.harness.verdicts import L41Observation, decide_l41_pgbouncer_restart_verdict
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    Tier2FaultEnv,
)

PGBOUNCER_SERVICE: Final = 'pgbouncer-l41'
PGBOUNCER_HOST: Final = 'pgbouncer-l41'
PGBOUNCER_PORT: Final = 6432
WORKER_SERVICE: Final = 'worker-l41'
WORKER_SESSION_APP: Final = 'fault_l41_worker_session'
LOAD_TASK_COUNT: Final = 16
PGBOUNCER_DOWN_HOLD_S: Final = 4.0
END_HELD_OBSERVE_S: Final = 2.0
WORKER_READY_TIMEOUT_S: Final = 45.0
PGBOUNCER_READY_TIMEOUT_S: Final = 30.0
TASK_TIMEOUT_S: Final = 60.0
BEAT_TIMEOUT_S: Final = 20.0
CLIENT_TIMEOUT_S: Final = 10.0
MARKER_TIMEOUT_S: Final = 45.0
POLL_S: Final = 0.25

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
    json.JSONDecodeError,
)


def _pgbouncer_client_count() -> int:
    conninfo = (
        f'host={PGBOUNCER_HOST} port={PGBOUNCER_PORT} dbname=pgbouncer '
        'user=perennial password=perennial sslmode=disable connect_timeout=2'
    )
    with psycopg.connect(conninfo, autocommit=True, cursor_factory=psycopg.ClientCursor) as conn:
        with conn.cursor() as cur:
            cur.execute('SHOW CLIENTS')
            columns = [str(d.name).lower() for d in (cur.description or ())]
            rows = cur.fetchall()
    db_index = columns.index('database')
    return sum(1 for row in rows if str(row[db_index]).strip() == 'perennial_faults')


def _worker_row_alive(db_url: str, *, hostname: str, since_utc: datetime) -> bool:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*) FROM perennial.perennial_workers '
                'WHERE hostname = %s AND booted_at >= %s AND dead_at IS NULL AND stopped_at IS NULL',
                (hostname, since_utc),
            )
            row = cur.fetchone()
    return bool(row is not None and int(row[0]) > 0)


def _worker_uses_split_session_url(env: dict[str, str]) -> bool:
    main_url = env.get('FAULT_DB_URL', '')
    session_url = env.get('FAULT_SESSION_DB_URL', '')
    if not main_url or not session_url:
        return False
    main_authority = main_url.split('://', 1)[-1].split('/', 1)[0]
    session_authority = session_url.split('://', 1)[-1].split('/', 1)[0]
    return (
        PGBOUNCER_HOST in main_authority
        and 'pg-primary' in session_authority
        and main_authority != session_authority
    )


@pytest.mark.fault_row('L41')
@pytest.mark.asyncio(loop_scope='session')
async def test_l41_pgbouncer_restart(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('l41')
    db_url = tier2_env.primary_direct_db_url
    tier2_env.active_direct_db_url = db_url
    tier2_env.reset_fault_state()
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []
    expected_task_ids: list[str] = []

    split_session_url_configured = False
    session_listener_connected = False
    pgbouncer_transaction_mode = False
    pgbouncer_clients_before = 0
    load_task_count = LOAD_TASK_COUNT
    load_tasks_running_before = False
    pgbouncer_stopped_during_fault = False
    tasks_still_open_during_outage = False
    downtime_s: float | None = None
    below_tself = False
    pgbouncer_restarted = False
    load_tasks_completed_exact = 0
    worker_alive_zero_restarts = False
    worker_beats_advanced = False
    pgbouncer_clients_after = 0
    followup_completed_exact = False

    worker_state: Any = None
    worker_hostname = ''
    pgbouncer_state: Any = None
    pgbouncer_snapshot: PgBouncerAdminSnapshot | None = None
    beat_before = 0
    load_handles: list[tuple[Any, int]] = []

    try:
        try:
            for svc in (
                'worker',
                'reaper',
                'scheduler-l19',
                'worker-l12',
                WORKER_SERVICE,
                PGBOUNCER_SERVICE,
            ):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            await asyncio.to_thread(wait_postgres, db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)

            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, PGBOUNCER_SERVICE)
            pgbouncer_snapshot = await asyncio.to_thread(
                wait_pgbouncer_ready,
                PGBOUNCER_HOST,
                PGBOUNCER_PORT,
                timeout_s=PGBOUNCER_READY_TIMEOUT_S,
            )
            pgbouncer_transaction_mode = pgbouncer_snapshot.pool_mode == 'transaction'
            pgbouncer_state = await asyncio.to_thread(
                tier2_env.docker.inspect,
                PGBOUNCER_SERVICE,
            )

            env = await asyncio.to_thread(
                tier2_env.docker.container_env,
                WORKER_SERVICE,
            )
            split_session_url_configured = _worker_uses_split_session_url(env)

            since_utc = datetime.now(timezone.utc) - timedelta(seconds=2)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, WORKER_SERVICE)
            tier2_env.started_services.add(WORKER_SERVICE)
            worker_state = await asyncio.to_thread(tier2_env.docker.inspect, WORKER_SERVICE)
            worker_hostname = worker_state.hostname
            ready_deadline = time.monotonic() + WORKER_READY_TIMEOUT_S
            worker_ready = False
            while time.monotonic() < ready_deadline:
                if await asyncio.to_thread(
                    _worker_row_alive,
                    db_url,
                    hostname=worker_hostname,
                    since_utc=since_utc,
                ):
                    worker_ready = True
                    break
                await asyncio.sleep(POLL_S)
            if not worker_ready:
                raise RuntimeError('worker-l41 did not register a live worker row')

            pre_label = f'{run_id}_pre'
            pre_sent = await send_task(fault_echo, label=pre_label)
            if not is_ok(pre_sent):
                raise RuntimeError(f'Pre-fault echo send failed: {pre_sent}')
            pre_handle = pre_sent.ok_value
            expected_task_ids.append(str(pre_handle.task_id))
            pre_detail = await wait_task_detail(app, pre_handle.ref, timeout_s=TASK_TIMEOUT_S)
            pre_read = await pre_handle.get_async(wait_ms=1_000)
            if (
                pre_detail.task_row.status != 'COMPLETED'
                or not is_ok(pre_read)
                or not isinstance(pre_read.ok_value, Succeeded)
                or pre_read.ok_value.value != pre_label
            ):
                raise RuntimeError('Pre-fault echo did not complete exact through PgBouncer')

            session_backends = await asyncio.to_thread(
                fetch_app_backend_pids,
                db_url,
                app_names=(WORKER_SESSION_APP,),
            )
            session_listener_connected = len(session_backends) > 0
            pgbouncer_clients_before = await asyncio.to_thread(_pgbouncer_client_count)
            beat_state = await asyncio.to_thread(
                fetch_worker_beat_state,
                db_url,
                hostname=worker_hostname,
            )
            beat_before = int(beat_state['beat_count'])

            for index in range(LOAD_TASK_COUNT):
                sent = await send_task(
                    fault_l36_end_shared_async,
                    run_id=run_id,
                    case_id='l41',
                    item_idx=index,
                    hold_timeout_s=120.0,
                )
                if not is_ok(sent):
                    raise RuntimeError(f'Load task {index} send failed: {sent}')
                handle = sent.ok_value
                expected_task_ids.append(str(handle.task_id))
                load_handles.append((handle, index))
            for index in range(LOAD_TASK_COUNT):
                await tier2_env.wait_marker_async(
                    run_id,
                    f'l41_{index:02d}_ready.json',
                    timeout_s=MARKER_TIMEOUT_S,
                )
            running_ok = True
            for handle, _index in load_handles:
                detail = await read_task_detail(app, handle.ref)
                if (
                    detail is None
                    or detail.task_row.status != 'RUNNING'
                    or len(detail.attempts) != 1
                ):
                    running_ok = False
            load_tasks_running_before = running_ok
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                'L41 PgBouncer restart under load with direct split session URL',
            )
            try:
                await asyncio.to_thread(
                    tier2_env.docker.stop,
                    PGBOUNCER_SERVICE,
                    timeout_s=1,
                )
                down_started = time.monotonic()
                stopped_state = await asyncio.to_thread(
                    tier2_env.docker.inspect,
                    PGBOUNCER_SERVICE,
                )
                pgbouncer_stopped_during_fault = not stopped_state.running

                tier2_env.write_gate(run_id, 'l41_go')
                for index in range(LOAD_TASK_COUNT):
                    await tier2_env.wait_marker_async(
                        run_id,
                        f'l41_{index:02d}_returning.json',
                        timeout_s=MARKER_TIMEOUT_S,
                    )
                await asyncio.sleep(END_HELD_OBSERVE_S)
                still_open = True
                for handle, _index in load_handles:
                    detail = await read_task_detail(app, handle.ref)
                    if (
                        detail is None
                        or detail.task_row.status != 'RUNNING'
                        or len(detail.attempts) != 1
                    ):
                        still_open = False
                tasks_still_open_during_outage = still_open
                remaining_down = PGBOUNCER_DOWN_HOLD_S - (time.monotonic() - down_started)
                if remaining_down > 0:
                    await asyncio.sleep(remaining_down)

                await asyncio.to_thread(tier2_env.docker.start, PGBOUNCER_SERVICE)
                downtime_s = round(time.monotonic() - down_started, 3)
                below_tself = downtime_s < timing.self_stop_after_s
                await asyncio.to_thread(
                    wait_pgbouncer_ready,
                    PGBOUNCER_HOST,
                    PGBOUNCER_PORT,
                    timeout_s=PGBOUNCER_READY_TIMEOUT_S,
                )
                restarted_state = await asyncio.to_thread(
                    tier2_env.docker.inspect,
                    PGBOUNCER_SERVICE,
                )
                pgbouncer_restarted = (
                    restarted_state.running
                    and pgbouncer_state is not None
                    and restarted_state.started_at != pgbouncer_state.started_at
                )

                completed_exact = 0
                for handle, index in load_handles:
                    expected_value = f'l36_ok:l41:{index}'
                    detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                    read = await handle.get_async(wait_ms=1_000)
                    if (
                        detail.task_row.status == 'COMPLETED'
                        and len(detail.attempts) == 1
                        and is_ok(read)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_value
                    ):
                        completed_exact += 1
                load_tasks_completed_exact = completed_exact

                beat_deadline = time.monotonic() + BEAT_TIMEOUT_S
                while time.monotonic() < beat_deadline:
                    beat_after = await asyncio.to_thread(
                        fetch_worker_beat_state,
                        db_url,
                        hostname=worker_hostname,
                    )
                    if int(beat_after['beat_count']) > beat_before:
                        worker_beats_advanced = True
                        break
                    await asyncio.sleep(POLL_S)

                client_deadline = time.monotonic() + CLIENT_TIMEOUT_S
                while time.monotonic() < client_deadline:
                    pgbouncer_clients_after = await asyncio.to_thread(_pgbouncer_client_count)
                    if pgbouncer_clients_after > 0:
                        break
                    await asyncio.sleep(POLL_S)

                for index in range(2):
                    label = f'{run_id}_post_{index}'
                    sent = await send_task(fault_echo, label=label)
                    if not is_ok(sent):
                        raise RuntimeError(f'Follow-up send {index} failed: {sent}')
                    handle = sent.ok_value
                    expected_task_ids.append(str(handle.task_id))
                    detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                    read = await handle.get_async(wait_ms=1_000)
                    if (
                        detail.task_row.status != 'COMPLETED'
                        or not is_ok(read)
                        or not isinstance(read.ok_value, Succeeded)
                        or read.ok_value.value != label
                    ):
                        raise RuntimeError(f'Follow-up task {index} did not complete exact')

                post_worker = await asyncio.to_thread(
                    tier2_env.docker.inspect,
                    WORKER_SERVICE,
                )
                worker_alive_zero_restarts = (
                    post_worker.running
                    and worker_state is not None
                    and post_worker.started_at == worker_state.started_at
                    and post_worker.restart_count == 0
                )
                followup_completed_exact = True
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'fault: {type(exc).__name__}: {exc}'
    finally:
        try:
            tier2_env.write_gate(run_id, 'l41_go')
        except OSError as exc:
            cleanup_errors.append(f'write gate: {type(exc).__name__}: {exc}')

    obs = L41Observation(
        split_session_url_configured=split_session_url_configured,
        session_listener_connected=session_listener_connected,
        pgbouncer_transaction_mode=pgbouncer_transaction_mode,
        pgbouncer_clients_before=pgbouncer_clients_before,
        load_task_count=load_task_count,
        load_tasks_running_before=load_tasks_running_before,
        pgbouncer_stopped_during_fault=pgbouncer_stopped_during_fault,
        tasks_still_open_during_outage=tasks_still_open_during_outage,
        downtime_s=downtime_s,
        below_tself=below_tself,
        pgbouncer_restarted=pgbouncer_restarted,
        load_tasks_completed_exact=load_tasks_completed_exact,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        worker_beats_advanced=worker_beats_advanced,
        pgbouncer_clients_after=pgbouncer_clients_after,
        followup_completed_exact=followup_completed_exact,
        setup_failed=setup_error is not None,
        post_fault_error=None if setup_error is not None else (setup_error or post_fault_error),
    )
    dec = decide_l41_pgbouncer_restart_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L41',
        fault='PgBouncer restart under load with split session URL',
        invariant='Zero lost ends below T_self; workers reconnect through PgBouncer and resume',
        clients='Python',
        precondition='Linux Docker host; PgBouncer v1.24.1 transaction mode for the worker main URL, direct PostgreSQL session URL for listeners',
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
            'downtime_s': downtime_s,
            'self_stop_after_s': timing.self_stop_after_s,
            'pgbouncer_pool_mode': pgbouncer_snapshot.pool_mode if pgbouncer_snapshot is not None else None,
            'pgbouncer_clients_before': pgbouncer_clients_before,
            'pgbouncer_clients_after': pgbouncer_clients_after,
        },
    )

    try:
        if setup_error is not None:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='L41',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in (
            WORKER_SERVICE,
            PGBOUNCER_SERVICE,
            'worker',
            'reaper',
            'scheduler-l19',
            'worker-l12',
        ):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        if teardown_errs:
            tier2_env.teardown_errors.extend(teardown_errs)
            pytest.fail(f'L41 cleanup failed: {teardown_errs}')
