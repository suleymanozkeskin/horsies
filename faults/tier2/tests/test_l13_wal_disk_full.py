"""Tier 2 Fault Row L13: a full ``pg_wal`` tmpfs under load.

Promise: a small tmpfs for ``pg_wal`` fills under load; workers self-stop cleanly;
sends return ``DeployError(DATABASE_SERVER_DISK_FULL)``; zero committed state is lost
after space is restored.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import secrets
import time
import urllib.error
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import horsies
from faults.tier1.app import instance
from faults.tier1.app.instance import app, fault_echo
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import (
    ensure_external_tables,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import db_uuid_of, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.verdicts import (
    L13DataDiskObservation,
    L13Observation,
    decide_l13_data_disk_verdict,
    decide_l13_disk_full_verdict,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    PRIMARY_UPSTREAM,
    Tier2FaultEnv,
)

WAL_UPSTREAM: Final = 'pg-wal:5432'
CLIENT_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
    'producer-pg',
)
DEFAULT_WAL_DIRECT_DB_URL: Final = (
    'postgresql://horsies:horsies@pg-wal:5432/horsies_faults?application_name=fault_wal_admin'
)
BALLAST_PATH: Final = '/pg_wal/oc6_ballast'
BALLAST_RESERVE_KB: Final = 6144
LOAD_ROW_BYTES: Final = 512 * 1024
LOAD_TARGET_FREE_KB: Final = 2048
LOAD_MAX_ITERATIONS: Final = 400
SEND_PAYLOAD_CHARS: Final = 512 * 1024
SEND_ATTEMPTS_MAX: Final = 30
PRE_TASKS: Final = 5
FOLLOWUP_TASKS: Final = 3
WAIT_STOP_EXTRA_S: Final = 20.0
RECOVERY_TIMEOUT_S: Final = 60.0
TASK_TIMEOUT_S: Final = 45.0
PROBE_POLL_S: Final = 0.2
DATA_FULL_SERVICE: Final = 'pg-data-full'
DATA_FULL_UPSTREAM: Final = 'pg-data-full:5432'
DEFAULT_DATA_FULL_DIRECT_DB_URL: Final = (
    'postgresql://horsies:horsies@pg-data-full:5432/horsies_faults?application_name=fault_data_full_admin'
)
DATA_BALLAST_PATH: Final = '/var/lib/postgresql/data/oc6_data_ballast'
DATA_BALLAST_RESERVE_KB: Final = 128

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    urllib.error.URLError,
    RuntimeError,
    json.JSONDecodeError,
)


def instance_db_uuid(run: object) -> str:
    return db_uuid_of(run)


def _task_run_count(db_url: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT COUNT(*)::int FROM horsies.horsies_task_runs')
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _data_free_kb(env: Tier2FaultEnv) -> int:
    rc, out = env.docker.exec_run(
        DATA_FULL_SERVICE,
        ['sh', '-c', 'df --output=avail -k /var/lib/postgresql/data | tail -1'],
    )
    if rc != 0:
        raise RuntimeError(f'df data dir failed rc={rc}: {out!r}')
    return int(out.strip().splitlines()[-1])


def _remove_file_on(env: Tier2FaultEnv, service: str, path: str) -> None:
    rc, out = env.docker.exec_run(service, ['rm', '-f', path])
    if rc != 0:
        raise RuntimeError(f'rm -f {path} on {service} failed rc={rc}: {out!r}')


def _wal_free_kb(env: Tier2FaultEnv) -> int:
    rc, out = env.docker.exec_run(
        'pg-wal',
        ['sh', '-c', 'df --output=avail -k /pg_wal | tail -1'],
    )
    if rc != 0:
        raise RuntimeError(f'df /pg_wal failed rc={rc}: {out!r}')
    return int(out.strip().splitlines()[-1])


def _remove_named_file(env: Tier2FaultEnv, path: str) -> None:
    rc, out = env.docker.exec_run('pg-wal', ['rm', '-f', path])
    if rc != 0:
        raise RuntimeError(f'rm -f {path} failed rc={rc}: {out!r}')


def _reset_pgwal_schema(wal_db_url: str) -> None:
    with psycopg.connect(wal_db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('DROP SCHEMA IF EXISTS horsies CASCADE')
            for table in (
                'fault_fenced_state',
                'fault_fenced_committed',
                'fault_fenced_refusals',
                'fault_unfenced_writes',
                'fault_send_in_orders',
                'l13_wal_load',
            ):
                cur.execute(f'DROP TABLE IF EXISTS public.{table} CASCADE')


def _wait_setting(db_url: str, name: str, expected: str, *, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(f'SHOW {name}')
                row = cur.fetchone()
        if row is not None and str(row[0]) == expected:
            return
        time.sleep(0.1)
    raise RuntimeError(f'PostgreSQL setting {name} did not reach {expected!r} within {timeout_s}s')


def _reclaim_wal_space(db_url: str) -> None:
    """Recycle old WAL files: lower sizes, checkpoint under the lowered cap, restore the test cap."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("ALTER SYSTEM SET max_wal_size = '8MB'")
            cur.execute("ALTER SYSTEM SET min_wal_size = '2MB'")
            cur.execute("ALTER SYSTEM SET wal_recycle = 'off'")
            cur.execute('SELECT pg_reload_conf()')
    _wait_setting(db_url, 'max_wal_size', '8MB')
    _wait_setting(db_url, 'wal_recycle', 'off')
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('CHECKPOINT')
            cur.execute('DROP TABLE IF EXISTS public.l13_wal_load')
            cur.execute("ALTER SYSTEM SET max_wal_size = '64MB'")
            cur.execute("ALTER SYSTEM SET min_wal_size = '32MB'")
            cur.execute('SELECT pg_reload_conf()')
    _wait_setting(db_url, 'max_wal_size', '64MB')


async def _wait_pg_ready(wal_db_url: str, *, timeout_s: float = RECOVERY_TIMEOUT_S) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            def probe() -> bool:
                with psycopg.connect(wal_db_url, autocommit=True, connect_timeout=2) as conn:
                    with conn.cursor() as cur:
                        cur.execute('SELECT 1')
                        row = cur.fetchone()
                        return row is not None and int(row[0]) == 1
            if await asyncio.to_thread(probe):
                return True
        except psycopg.Error:
            pass
        await asyncio.sleep(PROBE_POLL_S)
    return False


async def _wait_container_stopped(
    env: Tier2FaultEnv,
    service: str,
    *,
    timeout_s: float,
) -> tuple[bool, int | None]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        state = await asyncio.to_thread(env.docker.inspect, service)
        if not state.running:
            return True, state.exit_code
        await asyncio.sleep(PROBE_POLL_S)
    state = await asyncio.to_thread(env.docker.inspect, service)
    if not state.running:
        return True, state.exit_code
    return False, state.exit_code


async def _run_data_disk_subrow(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
) -> tuple[L13DataDiskObservation, int, list[str]]:
    started = time.monotonic()
    data_db_url = os.environ.get('FAULT_DATA_FULL_DIRECT_DB_URL', DEFAULT_DATA_FULL_DIRECT_DB_URL)
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []
    full_proven = False
    free_kb_before = 0
    send_deploy_disk_full = False
    send_error_code: str | None = None
    task_runs_unchanged = False
    injected = False
    try:
        try:
            for svc in ('worker', 'reaper'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, DATA_FULL_SERVICE)
            await asyncio.to_thread(wait_postgres, data_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(set_current_database_idle_timeout, data_db_url)
            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=DATA_FULL_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise RuntimeError('Failed to repoint client proxies to pg-data-full')
            tier2_env.active_direct_db_url = data_db_url
            await tier2_env.start_worker_ready()
            tier2_env.stop_service_recorded(
                'worker',
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
            rc, out = await asyncio.to_thread(
                tier2_env.docker.exec_run,
                DATA_FULL_SERVICE,
                [
                    'sh',
                    '-c',
                    'avail=$(df --output=avail -k /var/lib/postgresql/data | tail -1); '
                    f'dd if=/dev/zero of={DATA_BALLAST_PATH} bs=1024 '
                    f'count=$((avail - {DATA_BALLAST_RESERVE_KB})) status=none',
                ],
            )
            if rc != 0:
                raise RuntimeError(f'Data ballast write failed rc={rc}: {out!r}')
            free_kb_before = await asyncio.to_thread(_data_free_kb, tier2_env)
            full_proven = free_kb_before <= 4096
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'data-disk setup: {type(exc).__name__}: {exc}'
        if setup_error is None:
            injected = True
            try:
                count_before = await asyncio.to_thread(_task_run_count, data_db_url)
                label = secrets.token_hex(SEND_PAYLOAD_CHARS // 2)
                outcome = await app.send(instance.fault_echo, {'label': label})
                match outcome:
                    case horsies.NotSent(reason=horsies.DeployError(code=code)):
                        send_error_code = f'DeployError:{code.value}'
                        send_deploy_disk_full = str(code.value) == 'DATABASE_SERVER_DISK_FULL'
                    case horsies.NotSent(reason=horsies.TransientError(code=code)):
                        send_error_code = f'TransientError:{code.value}'
                    case horsies.Sent(run=run):
                        send_error_code = f'SENT:{instance_db_uuid(run)}'
                    case horsies.MaybeSent(reason=reason):
                        send_error_code = f'MaybeSent:{type(reason).__name__}'
                    case other:
                        send_error_code = type(other).__name__
                count_after = await asyncio.to_thread(_task_run_count, data_db_url)
                task_runs_unchanged = count_before == count_after
            except _OPERATIONAL_ERRORS as exc:
                if injected:
                    post_fault_error = f'data-disk fault: {type(exc).__name__}: {exc}'
    finally:
        try:
            state = await asyncio.to_thread(tier2_env.docker.inspect, DATA_FULL_SERVICE)
            if state.running:
                await asyncio.to_thread(_remove_file_on, tier2_env, DATA_FULL_SERVICE, DATA_BALLAST_PATH)
        except (OSError, RuntimeError, psycopg.Error) as exc:
            cleanup_errors.append(f'remove data ballast: {type(exc).__name__}: {exc}')
        try:
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, DATA_FULL_SERVICE)
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'stop {DATA_FULL_SERVICE}: {type(exc).__name__}: {exc}')
        try:
            await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=PRIMARY_UPSTREAM,
                enabled=True,
            )
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'repoint proxies to primary: {type(exc).__name__}: {exc}')
        tier2_env.active_direct_db_url = tier2_env.primary_direct_db_url
    obs = L13DataDiskObservation(
        data_tmpfs_full_proven=full_proven,
        data_free_kb_before_fault=free_kb_before,
        send_deploy_disk_full=send_deploy_disk_full,
        send_error_code=send_error_code,
        task_runs_unchanged=task_runs_unchanged,
        setup_failed=setup_error is not None,
        post_fault_error=None if setup_error is not None else (setup_error or post_fault_error),
    )
    return obs, round(time.monotonic() - started, 2), cleanup_errors


@pytest.mark.fault_row('L13')
@pytest.mark.asyncio(loop_scope='session')
async def test_l13_wal_disk_full(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    wal_db_url = os.environ.get('FAULT_WAL_DIRECT_DB_URL', DEFAULT_WAL_DIRECT_DB_URL)
    run_id = tier2_env.new_run_id('l13')
    tier2_env.reset_fault_state()

    setup_failed = False
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    wal_tmpfs_full_proven = False
    wal_free_kb_before_fault = 0
    send_deploy_disk_full = False
    send_error_code: str | None = None
    send_outcome_accepted = False
    repeat_resolved_exact_once = False
    repeat_run_count_delta = 0
    producer_fault_key: str | None = None
    fault_label: str | None = None
    fault_maybe_run_id: str | None = None
    resolved_run: Any = None
    task_runs_before_loop = 0
    worker_self_stopped = False
    worker_exit_code: int | None = None
    reaper_self_stopped = False
    reaper_exit_code: int | None = None
    space_restored = False
    wal_free_kb_after_restore = 0
    postgres_recovered = False
    committed_before_count = 0
    committed_after_exact_count = 0
    followup_completed_exact = False
    expected_task_ids: list[str] = []
    pre_handles: list[tuple[Any, str]] = []
    sent_handles: list[Any] = []

    try:
        try:
            for svc in ('scheduler-l19', 'worker', 'reaper'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            pg_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-wal')
            if not pg_state.running:
                raise RuntimeError('pg-wal container is not running; it must be started before the row')
            await asyncio.to_thread(wait_postgres, wal_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(set_current_database_idle_timeout, wal_db_url)
            await asyncio.to_thread(_remove_named_file, tier2_env, BALLAST_PATH)
            await asyncio.to_thread(_reset_pgwal_schema, wal_db_url)
            await asyncio.to_thread(_reclaim_wal_space, wal_db_url)

            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=WAL_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise RuntimeError('Failed to repoint client proxies to pg-wal:5432')
            tier2_env.active_direct_db_url = wal_db_url
            await asyncio.to_thread(ensure_external_tables, wal_db_url)

            await tier2_env.start_worker_ready()
            await tier2_env.start_reaper_ready()

            for index in range(PRE_TASKS):
                label = f'{run_id}_pre_{index}'
                sent = await send_task(fault_echo, label=label)
                if not is_ok(sent):
                    raise RuntimeError(f'Pre-fault send failed: {sent}')
                handle = sent.ok_value
                pre_handles.append((handle, label))
                expected_task_ids.append(str(handle.task_id))
            for handle, label in pre_handles:
                detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                read = await handle.get_async(wait_ms=1_000)
                if (
                    detail.task_row.status != 'COMPLETED'
                    or not (is_ok(read) and isinstance(read.ok_value, Succeeded))
                    or read.ok_value.value != label
                ):
                    raise RuntimeError(f'Pre-fault task {label} did not complete exact')
            committed_before_count = len(pre_handles)

            rc, out = await asyncio.to_thread(
                tier2_env.docker.exec_run,
                'pg-wal',
                [
                    'sh',
                    '-c',
                    'avail=$(df --output=avail -k /pg_wal | tail -1); '
                    f'dd if=/dev/zero of={BALLAST_PATH} bs=1024 '
                    f'count=$((avail - {BALLAST_RESERVE_KB})) status=none',
                ],
            )
            if rc != 0:
                raise RuntimeError(f'Ballast write failed rc={rc}: {out!r}')

            with psycopg.connect(wal_db_url, autocommit=True, connect_timeout=5) as load_conn:
                with load_conn.cursor() as cur:
                    cur.execute(
                        'CREATE TABLE IF NOT EXISTS public.l13_wal_load (id bigserial primary key, pad text)',
                    )
            load_iterations = 0
            while load_iterations < LOAD_MAX_ITERATIONS:
                free_kb = await asyncio.to_thread(_wal_free_kb, tier2_env)
                if free_kb <= LOAD_TARGET_FREE_KB:
                    break
                payload = secrets.token_hex(LOAD_ROW_BYTES // 2)
                def insert_row(text: str) -> None:
                    with psycopg.connect(wal_db_url, autocommit=True, connect_timeout=5) as conn:
                        with conn.cursor() as cur:
                            cur.execute('INSERT INTO public.l13_wal_load (pad) VALUES (%s)', (text,))
                try:
                    await asyncio.to_thread(insert_row, payload)
                except psycopg.Error:
                    break
                load_iterations += 1
            wal_free_kb_before_fault = await asyncio.to_thread(_wal_free_kb, tier2_env)
            wal_tmpfs_full_proven = wal_free_kb_before_fault <= 4096
        except (_OPERATIONAL_ERRORS) as exc:
            setup_failed = True
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if not setup_failed:
            tier2_env.mark_fault_injected(
                f'L13 pg_wal tmpfs full under load (free_kb={wal_free_kb_before_fault})',
            )
            try:
                await asyncio.to_thread(tier2_env.docker.pause, 'worker')
                await asyncio.to_thread(tier2_env.docker.pause, 'reaper')
                try:
                    task_runs_before_loop = await asyncio.to_thread(_task_run_count, wal_db_url)
                    for attempt in range(SEND_ATTEMPTS_MAX):
                        payload_label = secrets.token_hex(SEND_PAYLOAD_CHARS // 2)
                        send_key = f'{run_id}_send_{attempt}'
                        outcome = await app.send_keyed(
                            instance.fault_echo,
                            {'label': payload_label},
                            key=horsies.Once(send_key, keep=timedelta(seconds=180)),
                        )
                        match outcome:
                            case horsies.NotSent(reason=horsies.DeployError(code=code)):
                                send_error_code = f'DeployError:{code.value}'
                                send_deploy_disk_full = str(code.value) == 'DATABASE_SERVER_DISK_FULL'
                                if send_deploy_disk_full:
                                    send_outcome_accepted = True
                                    producer_fault_key = send_key
                                    fault_label = payload_label
                                break
                            case horsies.NotSent(reason=horsies.TransientError(code=code)):
                                send_error_code = f'TransientError:{code.value}'
                            case horsies.Sent(run=run):
                                send_error_code = f'SENT:{attempt}'
                                sent_handles.append(run)
                                expected_task_ids.append(instance_db_uuid(run))
                            case horsies.MaybeSent(reason=reason, run=run):
                                send_error_code = (
                                    f'MaybeSent:{type(reason).__name__}:'
                                    f'{getattr(getattr(reason, "code", None), "value", None)}'
                                )
                                send_outcome_accepted = True
                                producer_fault_key = send_key
                                fault_label = payload_label
                                fault_maybe_run_id = instance_db_uuid(run) if run is not None else None
                                break
                            case other:
                                send_error_code = type(other).__name__
                                break
                finally:
                    for service in ('worker', 'reaper'):
                        state = await asyncio.to_thread(tier2_env.docker.inspect, service)
                        if state.paused:
                            await asyncio.to_thread(tier2_env.docker.unpause, service)

                stop_bound = timing.self_stop_after_s + WAIT_STOP_EXTRA_S
                worker_self_stopped, worker_exit_code = await _wait_container_stopped(
                    tier2_env,
                    'worker',
                    timeout_s=stop_bound,
                )
                reaper_self_stopped, reaper_exit_code = await _wait_container_stopped(
                    tier2_env,
                    'reaper',
                    timeout_s=stop_bound,
                )
                for service, stopped in (('worker', worker_self_stopped), ('reaper', reaper_self_stopped)):
                    state = await asyncio.to_thread(tier2_env.docker.inspect, service)
                    if stopped and not state.running:
                        tier2_env.record_worker_exit(
                            service,
                            state,
                            expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                        )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'fault: {type(exc).__name__}: {exc}'

            try:
                await asyncio.to_thread(_remove_named_file, tier2_env, BALLAST_PATH)
                wal_free_kb_after_restore = await asyncio.to_thread(_wal_free_kb, tier2_env)
                space_restored = (
                    wal_free_kb_after_restore > wal_free_kb_before_fault
                    and wal_free_kb_after_restore >= 2048
                )
                postgres_recovered = await _wait_pg_ready(wal_db_url, timeout_s=RECOVERY_TIMEOUT_S)
                if postgres_recovered:
                    await asyncio.to_thread(_reclaim_wal_space, wal_db_url)

                for handle, label in pre_handles:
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
                        committed_after_exact_count += 1

                if postgres_recovered and send_outcome_accepted and producer_fault_key is not None and fault_label is not None:
                    repeat_outcome = await app.send_keyed(
                        instance.fault_echo,
                        {'label': fault_label},
                        key=horsies.Once(producer_fault_key, keep=timedelta(seconds=180)),
                    )
                    if isinstance(repeat_outcome, horsies.Sent):
                        resolved_run = repeat_outcome.run
                        resolved_id = instance_db_uuid(resolved_run)
                        expected_task_ids.append(resolved_id)
                        repeat_same = (
                            (not repeat_outcome.already_sent)
                            or (fault_maybe_run_id is not None and resolved_id == fault_maybe_run_id)
                        )
                        repeat_second = await app.send_keyed(
                            instance.fault_echo,
                            {'label': fault_label},
                            key=horsies.Once(producer_fault_key, keep=timedelta(seconds=180)),
                        )
                        repeat_again = (
                            isinstance(repeat_second, horsies.Sent)
                            and repeat_second.already_sent is True
                            and instance_db_uuid(repeat_second.run) == resolved_id
                        )
                        count_after_repeat = await asyncio.to_thread(_task_run_count, wal_db_url)
                        repeat_run_count_delta = count_after_repeat - (
                            task_runs_before_loop + len(sent_handles)
                        )
                        repeat_resolved_exact_once = (
                            repeat_same and repeat_again and repeat_run_count_delta == 1
                        )

                if postgres_recovered:
                    await tier2_env.start_worker_ready()
                    await tier2_env.start_reaper_ready()
                    if resolved_run is not None and fault_label is not None:
                        detail = await wait_task_detail(app, resolved_run, timeout_s=TASK_TIMEOUT_S)
                        waited = await app.wait(resolved_run, max_wait=timedelta(seconds=1))
                        repeat_resolved_exact_once = (
                            repeat_resolved_exact_once
                            and detail.task_row.status == 'COMPLETED'
                            and isinstance(waited, horsies.Completed)
                            and waited.value == fault_label
                        )
                    for run in sent_handles:
                        try:
                            await wait_task_detail(app, run, timeout_s=TASK_TIMEOUT_S)
                        except _OPERATIONAL_ERRORS:
                            pass
                    followup_ok = True
                    for index in range(FOLLOWUP_TASKS):
                        label = f'{run_id}_post_{index}'
                        sent = await send_task(fault_echo, label=label)
                        if not is_ok(sent):
                            followup_ok = False
                            break
                        handle = sent.ok_value
                        expected_task_ids.append(str(handle.task_id))
                        detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                        read = await handle.get_async(wait_ms=1_000)
                        if (
                            detail.task_row.status != 'COMPLETED'
                            or not (is_ok(read) and isinstance(read.ok_value, Succeeded))
                            or read.ok_value.value != label
                        ):
                            followup_ok = False
                    followup_completed_exact = followup_ok
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = post_fault_error or f'restore: {type(exc).__name__}: {exc}'
    finally:
        try:
            await asyncio.to_thread(_remove_named_file, tier2_env, BALLAST_PATH)
        except (OSError, RuntimeError) as exc:
            cleanup_errors.append(f'remove ballast: {type(exc).__name__}: {exc}')
        try:
            await asyncio.to_thread(_reclaim_wal_space, wal_db_url)
        except (psycopg.Error, OSError, RuntimeError) as exc:
            cleanup_errors.append(f'reclaim WAL space: {type(exc).__name__}: {exc}')

    sub_obs, sub_duration_s, sub_cleanup = await _run_data_disk_subrow(tier2_env, run_id=run_id)
    tier2_env.active_direct_db_url = wal_db_url
    cleanup_errors.extend(sub_cleanup)
    sub_dec = decide_l13_data_disk_verdict(sub_obs)
    sub_record = RowRecord(
        row='L13-data-disk',
        fault='data directory tmpfs full under load',
        invariant='Sends return NotSent(DeployError(DATABASE_SERVER_DISK_FULL))',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL 16 with the data directory on a small tmpfs',
        verdict=sub_dec.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{sub_dec.verdict.value} ({sub_dec.reason}): {sub_dec.fault_proof or sub_obs.setup_failed or sub_obs.post_fault_error or ""}',
        duration_s=sub_duration_s,
        invariants_ok=True,
        fault_proof=sub_dec.fault_proof,
        metrics={
            'profile': timing.name,
            'cell_error': sub_obs.post_fault_error,
            'cleanup_errors': sub_cleanup,
            'send_error_code': sub_obs.send_error_code,
            'data_free_kb_before_fault': sub_obs.data_free_kb_before_fault,
        },
    )

    obs = L13Observation(
        wal_tmpfs_full_proven=wal_tmpfs_full_proven,
        wal_free_kb_before_fault=wal_free_kb_before_fault,
        send_deploy_disk_full=send_deploy_disk_full,
        send_error_code=send_error_code,
        send_outcome_accepted=send_outcome_accepted,
        repeat_resolved_exact_once=repeat_resolved_exact_once,
        repeat_run_count_delta=repeat_run_count_delta,
        worker_self_stopped=worker_self_stopped,
        worker_exit_code=worker_exit_code,
        reaper_self_stopped=reaper_self_stopped,
        reaper_exit_code=reaper_exit_code,
        space_restored=space_restored,
        postgres_recovered=postgres_recovered,
        committed_before_count=committed_before_count,
        committed_after_exact_count=committed_after_exact_count,
        followup_completed_exact=followup_completed_exact,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (post_fault_error or (setup_error if setup_failed else None)),
    )
    dec = decide_l13_disk_full_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L13',
        fault='pg_wal tmpfs full under load',
        invariant='Workers self-stop cleanly; sends return DeployError(DATABASE_SERVER_DISK_FULL); zero committed state lost after space restored',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL 16 with pg_wal on a small tmpfs and a write load',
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
            'send_error_code': send_error_code,
            'worker_exit_code': worker_exit_code,
            'reaper_exit_code': reaper_exit_code,
            'wal_free_kb_before_fault': wal_free_kb_before_fault,
            'wal_free_kb_after_restore': wal_free_kb_after_restore,
        },
    )

    try:
        if setup_failed:
            tier2_env.reporter.record(record)
            tier2_env.reporter.record(sub_record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record, sub_record),
                log_prefix='L13',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in ('worker', 'reaper'):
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
            pytest.fail(f'L13 cleanup failed: {teardown_errs}')
