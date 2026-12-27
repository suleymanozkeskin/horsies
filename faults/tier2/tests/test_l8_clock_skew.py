"""Tier 2 Fault Row L8: libfaketime clock skew on workers, schedulers and producers.

Promise: libfaketime +/-10 min on workers, schedulers and producers; leases, retries,
schedules and key windows are unaffected (DB clock); absolute deadline drift matches the
stated producer skew.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final

import psycopg
import pytest

import horsies
from faults.tier1.app.instance import fault_echo
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import (
    ensure_external_tables,
    fetch_worker_beat_state,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.public_api import db_uuid_of, read_task_detail, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier2.app.instance import app, l8_hold_echo
from faults.tier2.harness.faketime import (
    REINIT_FAKETIME_MARKER,
    analyze_schedule_slots,
    fetch_pg_postmaster_start_time,
    fetch_schedule_slot_rows,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L8Observation,
    decide_l8_clock_skew_verdict,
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
    'postgresql://horsies:horsies@pg-faketime:5432/horsies_faults'
    '?application_name=fault_faketime_admin'
)
WORKER_SKEW_S: Final = -600
WORKER_POS_SKEW_S: Final = 600
PRODUCER_DEADLINE_SKEW_S: Final = 240
PRODUCER_TEN_MINUTE_SKEW_S: Final = 600
PRODUCER_IN_BOUND_SKEW_S: Final = 60
KEY_KEEP_S: Final = 30
RELATIVE_DEADLINE_S: Final = 10
ABSOLUTE_DEADLINE_S: Final = 10
RETRY_DELAY_NOMINAL_S: Final = 1.0
RETRY_DUE_TOLERANCE_S: Final = 0.5
CLAIM_POLL_INTERVAL_S: Final = 5.0
RETRY_CLAIM_SLACK_S: Final = 1.5
DEADLINE_TOLERANCE_S: Final = 5.0
RELATIVE_TOLERANCE_S: Final = 2.0
SCHEMA_READY_TIMEOUT_S: Final = 60.0
SCHED_TIMEOUT_S: Final = 35.0
TASK_TIMEOUT_S: Final = 45.0
MARKER_TIMEOUT_S: Final = 45.0
# Engine tuning: how much of each worker log a setup error holds. More shows an earlier boot step; the verdict is the same.
LOG_TAIL_CHARS: Final = 4_000
# The line of the worker that says its child processes serve (core/src/worker/executor/slots/start.rs).
CHILDREN_READY_LINE: Final = 'worker child processes ready'
LIBFAKETIME_PRELOAD: Final = '/usr/local/lib/libfaketime.so.1'
L8_WORKER_LATEST_NAME: Final = 'l19_clock_latest'
L8_WORKER_LATEST_TASK: Final = 'fault_l9_echo_9a'
L8_WORKER_CATCHUP_NAME: Final = 'l19_clock_catchup'
L8_WORKER_CATCHUP_TASK: Final = 'fault_l9_echo_9b'

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
    json.JSONDecodeError,
)


def _faketime_env(offset_s: int) -> dict[str, str]:
    env = dict(os.environ)
    env['LD_PRELOAD'] = LIBFAKETIME_PRELOAD
    env['FAKETIME'] = f'+{offset_s}s' if offset_s >= 0 else f'{offset_s}s'
    env['FAKETIME_DONT_FAKE_MONOTONIC'] = '1'
    env['FAKETIME_NO_CACHE'] = '1'
    return env


def _spawn_worker(offset_s: int, locator: str, log_name: str) -> tuple[subprocess.Popen[bytes], Path]:
    env = _faketime_env(offset_s)
    env.update(
        {
            'FAULT_PROFILE': 'fast',
            'FAULT_DB_URL': 'postgresql://horsies:horsies@toxiproxy:15432/horsies_faults?application_name=fault_l8_worker',
            'FAULT_SESSION_DB_URL': 'postgresql://horsies:horsies@toxiproxy:15434/horsies_faults?application_name=fault_l8_worker_session',
            'FAULT_DIRECT_DB_URL': 'postgresql://horsies:horsies@toxiproxy:15433/horsies_faults?application_name=fault_l8_ext',
            'FAULT_SHARED_DIR': '/fault-shared',
            'PYTHONPATH': '/workspace',
        },
    )
    log_path = Path('/fault-shared') / log_name
    handle = log_path.open('wb')
    proc = subprocess.Popen(
        [sys.executable, '-m', 'horsies.core.cli', 'worker', locator],
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    handle.close()
    return proc, log_path


def _log_tails(logs: tuple[tuple[str, Path], ...]) -> str:
    """The end of each worker log, for a setup error: the teardown removes the files. Pure but for the reads."""
    return '\n'.join(
        f'--- {name} log, last {LOG_TAIL_CHARS} characters ---\n'
        f"{path.read_text(encoding='utf-8', errors='replace')[-LOG_TAIL_CHARS:]}"
        for name, path in logs
    )


async def _stop_workers(procs: list[subprocess.Popen[bytes]]) -> None:
    for proc in procs:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
    deadline = time.monotonic() + 15.0
    for proc in procs:
        remaining = max(0.0, deadline - time.monotonic())
        if proc.poll() is None:
            try:
                await asyncio.to_thread(proc.wait, timeout=remaining)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                await asyncio.to_thread(proc.wait, timeout=5.0)


async def _skew_send(offset_s: int, request: dict[str, Any]) -> dict[str, Any]:
    env = _faketime_env(offset_s)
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
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=90.0)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        raise RuntimeError('skew producer timed out')
    text = stdout.decode('utf-8', 'replace')
    err = stderr.decode('utf-8', 'replace')
    lines = [line for line in text.splitlines() if line.strip()]
    if proc.returncode != 0 or not lines:
        raise RuntimeError(
            f'skew producer failed rc={proc.returncode} stdout={text[-400:]!r} stderr={err[-400:]!r}',
        )
    return json.loads(lines[-1])


def _schema_ready(db_url: str) -> bool:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'horsies' AND table_name = 'horsies_workers')",
            )
            row = cur.fetchone()
            return bool(row is not None and row[0])


def _task_run_count(db_url: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*)::int FROM horsies.horsies_task_runs t '
                'JOIN horsies.horsies_task_names n ON n.task_name_id = t.task_name_id '
                "WHERE n.name = 'fault_echo'",
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _live_workers(db_url: str, *, hostname: str, booted_after: datetime) -> list[tuple[int, int, bool]]:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT worker_id, beat_count, (dead_at IS NULL AND stopped_at IS NULL) '
                'FROM horsies.horsies_workers WHERE hostname = %s AND booted_at >= %s ORDER BY worker_id',
                (hostname, booted_after),
            )
            return [(int(r[0]), int(r[1]), bool(r[2])) for r in cur.fetchall()]


def _lease_span(db_url: str, task_id: str) -> tuple[int, float] | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT state, EXTRACT(EPOCH FROM lease_until)::double precision, '
                'EXTRACT(EPOCH FROM claimed_at)::double precision '
                'FROM horsies.horsies_attempt_queue WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None or row[1] is None or row[2] is None:
        return None
    return int(row[0]), float(row[1]) - float(row[2])


def _deadline_delta_s(db_url: str, task_id: str) -> float | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT EXTRACT(EPOCH FROM (deadline - due_at))::double precision '
                'FROM horsies.horsies_task_runs WHERE id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    return float(row[0]) if row is not None and row[0] is not None else None


def _attempt_times(db_url: str, task_id: str) -> list[tuple[int, float | None, float | None]]:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT final_attempt, '
                'EXTRACT(EPOCH FROM claimed_at)::double precision, '
                'EXTRACT(EPOCH FROM ended_at)::double precision '
                'FROM horsies.horsies_task_run_ends WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            rows = cur.fetchall()
    if not rows:
        return []
    return [(int(rows[0][0]), float(rows[0][1]) if rows[0][1] is not None else None, float(rows[0][2]) if rows[0][2] is not None else None)]


def _attempt_bounds(db_url: str, task_id: str) -> tuple[float | None, float | None]:
    detail = None
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT final_attempt FROM horsies.horsies_task_run_ends WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
            if row is None or row[0] is None or int(row[0]) < 2:
                return None, None
            cur.execute(
                'SELECT EXTRACT(EPOCH FROM claimed_at), EXTRACT(EPOCH FROM ended_at) '
                'FROM horsies.horsies_task_run_superseded_attempts '
                'WHERE task_run_id = %s::uuid AND attempt = 1',
                (task_id,),
            )
            first = cur.fetchone()
            cur.execute(
                'SELECT EXTRACT(EPOCH FROM claimed_at) FROM horsies.horsies_attempt_queue '
                'WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            open_row = cur.fetchone()
    if first is None or open_row is None:
        return None, None
    return (
        float(first[1]) if first[1] is not None else None,
        float(open_row[0]) if open_row[0] is not None else None,
    )


def _superseded_first_end(db_url: str, task_id: str) -> tuple[float | None, float | None]:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT EXTRACT(EPOCH FROM ended_at), EXTRACT(EPOCH FROM retry_due_at) '
                'FROM horsies.horsies_task_run_superseded_attempts '
                'WHERE task_run_id = %s::uuid AND attempt = 1',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None:
        return None, None
    return (
        float(row[0]) if row[0] is not None else None,
        float(row[1]) if row[1] is not None else None,
    )


def _final_claim_epoch(db_url: str, task_id: str) -> float | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT EXTRACT(EPOCH FROM claimed_at) FROM horsies.horsies_task_run_ends '
                'WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    return float(row[0]) if row is not None and row[0] is not None else None


@pytest.mark.fault_row('L8')
@pytest.mark.asyncio(loop_scope='session')
async def test_l8_clock_skew(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('l8')
    faketime_db_url = os.environ.get('FAULT_FAKETIME_DIRECT_DB_URL', DEFAULT_FAKETIME_DIRECT_DB_URL)
    tier2_env.reset_fault_state()
    hostname = socket.gethostname()

    setup_failed = False
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []
    worker_procs: list[subprocess.Popen[bytes]] = []

    workers_alive = False
    beats_advanced = False
    leases_held_attempt1_exact = False
    retries_attempt2_delay_s: float | None = None
    retries_due_delay_s: float | None = None
    retries_within_db_bound = False
    retries_completed_exact = False
    schedules_fired_on_db_clock = False
    schedule_duplicate_slots = 0
    schedule_duplicate_ids = 0
    schedule_mismatched_ids = 0
    schedule_failed_or_pending = 0
    producer_plus_600_kind = ''
    producer_plus_600_code = ''
    producer_minus_600_kind = ''
    producer_minus_600_code = ''
    producer_over_bound_no_write = False
    producer_plus_60_exact = False
    producer_minus_60_exact = False
    key_window_db_clock_ok = False
    relative_deadline_delta_s: float | None = None
    absolute_deadline_delta_s: float | None = None
    relative_deadline_unaffected = False
    absolute_deadline_drift_matches_skew = False

    expected_task_ids: list[str] = []
    pg_start_state: Any = None
    pg_start_postmaster = ''
    gate_handle: Any = None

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

            workers_started_at = datetime.now(timezone.utc) - timedelta(seconds=1)
            scheduler_proc, scheduler_log = _spawn_worker(
                WORKER_SKEW_S,
                'faults.tier2.app.instance:scheduler_app',
                f'{run_id}_worker_neg.log',
            )
            worker_procs.append(scheduler_proc)
            worker_proc, worker_log = _spawn_worker(
                WORKER_POS_SKEW_S,
                'faults.tier2.app.instance:worker_app',
                f'{run_id}_worker_pos.log',
            )
            worker_procs.append(worker_proc)

            deadline = time.monotonic() + SCHEMA_READY_TIMEOUT_S
            workers_ready = False
            while time.monotonic() < deadline:
                if await asyncio.to_thread(_schema_ready, faketime_db_url):
                    rows = await asyncio.to_thread(
                        _live_workers,
                        faketime_db_url,
                        hostname=hostname,
                        booted_after=workers_started_at,
                    )
                    # A row is written before the children start: a worker whose children cannot start has one too.
                    serving = all(
                        CHILDREN_READY_LINE in log.read_text(encoding='utf-8', errors='replace')
                        for log in (scheduler_log, worker_log)
                    )
                    if len(rows) >= 2 and all(live for _wid, _beats, live in rows) and serving:
                        workers_ready = True
                        break
                for proc, log_path in ((scheduler_proc, scheduler_log), (worker_proc, worker_log)):
                    if proc.poll() is not None:
                        tail = log_path.read_text(encoding='utf-8', errors='replace')[-800:]
                        raise RuntimeError(f'skewed worker exited rc={proc.returncode}: {tail}')
                await asyncio.sleep(0.25)
            if not workers_ready:
                raise RuntimeError(
                    'skewed workers did not register live worker rows with ready children\n'
                    f"{_log_tails((('scheduler', scheduler_log), ('worker', worker_log)))}",
                )
            await asyncio.to_thread(ensure_external_tables, faketime_db_url)

            baseline_workers = await asyncio.to_thread(
                _live_workers,
                faketime_db_url,
                hostname=hostname,
                booted_after=workers_started_at,
            )
            baseline_beats = sum(beats for _wid, beats, _live in baseline_workers)

            hold_label = f'{run_id}_hold'
            hold_seconds = timing.effective_claim_lease_s + 5.0
            hold_outcome = await app.send(
                l8_hold_echo,
                {'label': hold_label, 'seconds': hold_seconds},
            )
            if not isinstance(hold_outcome, horsies.Sent):
                raise RuntimeError(f'Hold send failed: {hold_outcome!r}')
            hold_ref = hold_outcome.run
            hold_id = db_uuid_of(hold_ref)
            expected_task_ids.append(hold_id)
            running_deadline = time.monotonic() + TASK_TIMEOUT_S
            running_detail = None
            while time.monotonic() < running_deadline:
                running_detail = await read_task_detail(app, hold_ref)
                if running_detail is not None and running_detail.task_row.status == 'RUNNING':
                    break
                await asyncio.sleep(0.2)
            if running_detail is None or running_detail.task_row.status != 'RUNNING':
                raise RuntimeError(
                    f'Hold task did not reach RUNNING: {running_detail!r}\n'
                    f"{_log_tails((('scheduler', scheduler_log), ('worker', worker_log)))}",
                )
            running_since = time.monotonic()
            await asyncio.sleep(timing.effective_claim_lease_s + 1.5)
            mid_detail = await read_task_detail(app, hold_ref)
            lease_still_open = (
                mid_detail is not None
                and mid_detail.task_row.status == 'RUNNING'
                and len(mid_detail.attempts) == 1
                and time.monotonic() - running_since >= timing.effective_claim_lease_s
            )
            hold_detail = await wait_task_detail(app, hold_ref, timeout_s=TASK_TIMEOUT_S)
            hold_wait = await app.wait(hold_ref, max_wait=timedelta(seconds=1))
            leases_held_attempt1_exact = (
                lease_still_open
                and hold_detail.task_row.status == 'COMPLETED'
                and len(hold_detail.attempts) == 1
                and isinstance(hold_wait, horsies.Completed)
                and hold_wait.value == hold_label
            )

            retry_label = f'{run_id}_retry'
            retry_result = await _skew_send(
                0,
                {'action': 'send', 'task': 'l8_retryable', 'label': retry_label, 'wait': True},
            )
            if retry_result.get('kind') == 'Sent' and isinstance(retry_result.get('task_id'), str):
                retry_id = str(retry_result['task_id'])
                expected_task_ids.append(retry_id)
                retry_detail = await wait_task_detail(app, retry_id, timeout_s=TASK_TIMEOUT_S)
                retries_completed_exact = (
                    retry_result.get('detail_status') == 'COMPLETED'
                    and retry_result.get('result') == retry_label
                    and len(retry_detail.attempts) == 2
                )
                first_end, retry_due = await asyncio.to_thread(
                    _superseded_first_end,
                    faketime_db_url,
                    retry_id,
                )
                final_claim = await asyncio.to_thread(_final_claim_epoch, faketime_db_url, retry_id)
                if first_end is not None and retry_due is not None and final_claim is not None:
                    retries_due_delay_s = round(retry_due - first_end, 3)
                    retries_attempt2_delay_s = round(final_claim - first_end, 3)
                    claim_gap_s = final_claim - retry_due
                    retries_within_db_bound = (
                        abs(retries_due_delay_s - RETRY_DELAY_NOMINAL_S) <= RETRY_DUE_TOLERANCE_S
                        and -0.05 <= claim_gap_s <= CLAIM_POLL_INTERVAL_S + RETRY_CLAIM_SLACK_S
                    )

            for attempt in range(3):
                label = f'{run_id}_echo_{attempt}'
                sent = await send_task(fault_echo, label=label)
                if not is_ok(sent):
                    raise RuntimeError(f'Skewed worker echo send failed: {sent}')
                handle = sent.ok_value
                expected_task_ids.append(str(handle.task_id))
                detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                read = await handle.get_async(wait_ms=1_000)
                if (
                    detail.task_row.status != 'COMPLETED'
                    or not (is_ok(read) and isinstance(read.ok_value, Succeeded))
                    or read.ok_value.value != label
                ):
                    raise RuntimeError(f'Skewed worker echo task {label} did not complete exact')

            schedule_deadline = time.monotonic() + SCHED_TIMEOUT_S
            schedule_ready = False
            latest_rows: tuple[Any, ...] = ()
            catchup_rows: tuple[Any, ...] = ()
            while time.monotonic() < schedule_deadline:
                latest_rows = await asyncio.to_thread(
                    fetch_schedule_slot_rows,
                    faketime_db_url,
                    schedule_name=L8_WORKER_LATEST_NAME,
                    task_name=L8_WORKER_LATEST_TASK,
                )
                catchup_rows = await asyncio.to_thread(
                    fetch_schedule_slot_rows,
                    faketime_db_url,
                    schedule_name=L8_WORKER_CATCHUP_NAME,
                    task_name=L8_WORKER_CATCHUP_TASK,
                )
                if len(latest_rows) >= 2 and len(catchup_rows) >= 2:
                    schedule_ready = True
                    break
                await asyncio.sleep(0.5)
            schedules_fired_on_db_clock = schedule_ready
            latest_audit = analyze_schedule_slots(latest_rows)
            catchup_audit = analyze_schedule_slots(catchup_rows)
            schedule_duplicate_slots = (
                latest_audit.duplicate_slot_timestamps + catchup_audit.duplicate_slot_timestamps
            )
            schedule_duplicate_ids = latest_audit.duplicate_task_ids + catchup_audit.duplicate_task_ids
            schedule_mismatched_ids = latest_audit.mismatched_slot_ids + catchup_audit.mismatched_slot_ids
            schedule_failed_or_pending = (
                latest_audit.failed_or_aborted_rows
                + latest_audit.pending_or_active_rows
                + catchup_audit.failed_or_aborted_rows
                + catchup_audit.pending_or_active_rows
            )
            for row in (*latest_rows, *catchup_rows):
                expected_task_ids.append(row.task_id)

            task_runs_before_over_bound = await asyncio.to_thread(_task_run_count, faketime_db_url)
            plus_result = await _skew_send(
                PRODUCER_TEN_MINUTE_SKEW_S,
                {'action': 'send', 'label': f'{run_id}_plus600'},
            )
            producer_plus_600_kind = str(plus_result.get('kind', ''))
            producer_plus_600_code = str(plus_result.get('code', plus_result.get('reason', '')))
            minus_result = await _skew_send(
                -PRODUCER_TEN_MINUTE_SKEW_S,
                {'action': 'send', 'label': f'{run_id}_minus600'},
            )
            producer_minus_600_kind = str(minus_result.get('kind', ''))
            producer_minus_600_code = str(minus_result.get('code', minus_result.get('reason', '')))
            task_runs_after_over_bound = await asyncio.to_thread(_task_run_count, faketime_db_url)
            producer_over_bound_no_write = task_runs_after_over_bound == task_runs_before_over_bound

            for sign, offset in (('plus', PRODUCER_IN_BOUND_SKEW_S), ('minus', -PRODUCER_IN_BOUND_SKEW_S)):
                label = f'{run_id}_{sign}60'
                result = await _skew_send(
                    offset,
                    {'action': 'send', 'label': label, 'wait': True},
                )
                exact = (
                    result.get('kind') == 'Sent'
                    and result.get('detail_status') == 'COMPLETED'
                    and result.get('result') == label
                    and isinstance(result.get('task_id'), str)
                )
                if exact:
                    result_id = str(result['task_id'])
                    expected_task_ids.append(result_id)
                    await wait_task_detail(app, result_id, timeout_s=TASK_TIMEOUT_S)
                if sign == 'plus':
                    producer_plus_60_exact = exact
                else:
                    producer_minus_60_exact = exact

            key = f'{run_id}_key'
            keyed_first = await _skew_send(
                PRODUCER_DEADLINE_SKEW_S,
                {'action': 'send', 'label': f'{run_id}_keyed', 'key': key, 'keep_seconds': KEY_KEEP_S, 'wait': True},
            )
            keyed_second = await _skew_send(
                PRODUCER_DEADLINE_SKEW_S,
                {'action': 'send', 'label': f'{run_id}_keyed', 'key': key, 'keep_seconds': KEY_KEEP_S, 'wait': True},
            )
            if (
                keyed_first.get('kind') == 'Sent'
                and keyed_second.get('kind') == 'Sent'
                and isinstance(keyed_first.get('task_id'), str)
            ):
                expected_task_ids.append(str(keyed_first['task_id']))
                key_window_db_clock_ok = (
                    keyed_first.get('result') == f'{run_id}_keyed'
                    and keyed_second.get('already_sent') is True
                    and keyed_second.get('task_id') == keyed_first.get('task_id')
                )

            abs_result = await _skew_send(
                PRODUCER_DEADLINE_SKEW_S,
                {
                    'action': 'send',
                    'label': f'{run_id}_abs',
                    'absolute_deadline_offset_seconds': ABSOLUTE_DEADLINE_S,
                    'wait': True,
                },
            )
            rel_result = await _skew_send(
                PRODUCER_DEADLINE_SKEW_S,
                {
                    'action': 'send',
                    'label': f'{run_id}_rel',
                    'deadline_after_seconds': RELATIVE_DEADLINE_S,
                    'wait': True,
                },
            )
            for result in (abs_result, rel_result):
                if result.get('kind') == 'Sent' and isinstance(result.get('task_id'), str):
                    expected_task_ids.append(str(result['task_id']))
            if abs_result.get('kind') == 'Sent' and isinstance(abs_result.get('task_id'), str):
                absolute_deadline_delta_s = await asyncio.to_thread(
                    _deadline_delta_s,
                    faketime_db_url,
                    str(abs_result['task_id']),
                )
            if rel_result.get('kind') == 'Sent' and isinstance(rel_result.get('task_id'), str):
                relative_deadline_delta_s = await asyncio.to_thread(
                    _deadline_delta_s,
                    faketime_db_url,
                    str(rel_result['task_id']),
                )
            relative_deadline_unaffected = (
                relative_deadline_delta_s is not None
                and abs(relative_deadline_delta_s - RELATIVE_DEADLINE_S) <= RELATIVE_TOLERANCE_S
            )
            absolute_deadline_drift_matches_skew = (
                absolute_deadline_delta_s is not None
                and abs(
                    absolute_deadline_delta_s
                    - (ABSOLUTE_DEADLINE_S + PRODUCER_DEADLINE_SKEW_S)
                )
                <= DEADLINE_TOLERANCE_S
            )

            end_workers = await asyncio.to_thread(
                _live_workers,
                faketime_db_url,
                hostname=hostname,
                booted_after=workers_started_at,
            )
            end_beats = sum(beats for _wid, beats, _live in end_workers)
            beats_advanced = end_beats > baseline_beats
            workers_alive = (
                len(worker_procs) == 2
                and all(proc.poll() is None for proc in worker_procs)
                and len(end_workers) >= 2
                and all(live for _wid, _beats, live in end_workers)
            )
        except _OPERATIONAL_ERRORS as exc:
            setup_failed = True
            setup_error = f'setup: {type(exc).__name__}: {exc}'
    finally:
        try:
            tier2_env.write_gate(run_id, 'l8_gate_go_attempt_1')
        except OSError as exc:
            cleanup_errors.append(f'write gate: {type(exc).__name__}: {exc}')
        await _stop_workers(worker_procs)
        try:
            write_faketime_offset(tier2_env.shared_dir, 0)
        except OSError as exc:
            cleanup_errors.append(f'reset faketime: {type(exc).__name__}: {exc}')

    obs = L8Observation(
        worker_skews_s=(WORKER_SKEW_S, WORKER_POS_SKEW_S),
        workers_alive=workers_alive,
        beats_advanced=beats_advanced,
        leases_held_attempt1_exact=leases_held_attempt1_exact,
        retries_attempt2_delay_s=retries_attempt2_delay_s,
        retries_due_delay_s=retries_due_delay_s,
        retries_within_db_bound=retries_within_db_bound,
        retries_completed_exact=retries_completed_exact,
        schedules_fired_on_db_clock=schedules_fired_on_db_clock,
        schedule_duplicate_slots=schedule_duplicate_slots,
        schedule_duplicate_ids=schedule_duplicate_ids,
        schedule_mismatched_ids=schedule_mismatched_ids,
        schedule_failed_or_pending=schedule_failed_or_pending,
        producer_plus_600_kind=producer_plus_600_kind,
        producer_plus_600_code=producer_plus_600_code,
        producer_minus_600_kind=producer_minus_600_kind,
        producer_minus_600_code=producer_minus_600_code,
        producer_over_bound_no_write=producer_over_bound_no_write,
        producer_plus_60_exact=producer_plus_60_exact,
        producer_minus_60_exact=producer_minus_60_exact,
        key_window_db_clock_ok=key_window_db_clock_ok,
        relative_deadline_delta_s=relative_deadline_delta_s,
        absolute_deadline_delta_s=absolute_deadline_delta_s,
        producer_deadline_skew_s=PRODUCER_DEADLINE_SKEW_S,
        relative_deadline_unaffected=relative_deadline_unaffected,
        absolute_deadline_drift_matches_skew=absolute_deadline_drift_matches_skew,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (setup_error or post_fault_error),
    )
    dec = decide_l8_clock_skew_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L8',
        fault='libfaketime +/-10 min clock skew on workers, schedulers and producers',
        invariant='Leases, retries, schedules and key windows use the DB clock; absolute deadline drift matches producer skew',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL DB clock; libfaketime skewed worker/scheduler processes and skewed producer processes',
        verdict=dec.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=f'{dec.verdict.value} ({dec.reason}): {dec.fault_proof or setup_error or ""}',
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=dec.fault_proof,
        metrics={
            'profile': timing.name,
            'cell_error': setup_error or post_fault_error,
            'cleanup_errors': cleanup_errors,
            'producer_plus_600': f'{producer_plus_600_kind}:{producer_plus_600_code}',
            'producer_minus_600': f'{producer_minus_600_kind}:{producer_minus_600_code}',
            'producer_plus_60_exact': producer_plus_60_exact,
            'producer_minus_60_exact': producer_minus_60_exact,
            'producer_over_bound_no_write': producer_over_bound_no_write,
            'relative_deadline_delta_s': relative_deadline_delta_s,
            'absolute_deadline_delta_s': absolute_deadline_delta_s,
        },
    )

    try:
        if setup_failed:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='L8',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in ('scheduler-l19', 'worker', 'reaper', 'worker-l12', 'pg-faketime'):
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
            pytest.fail(f'L8 cleanup failed: {teardown_errs}')
