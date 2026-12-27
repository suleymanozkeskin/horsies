"""Tier 2 Fault Row L42: ``libfaketime`` database clock jumps backward.

Promise (``time.db-jump`` backward): monotonic ``claim_generation`` stays distinct and
independent of the clock; no schedule slot fires twice; monotonic worker liveness is
unaffected.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import time
import urllib.error
import urllib.request
from typing import Any, Final, assert_never

import psycopg
import pytest

import perennial
from faults.tier1.app import instance
from faults.tier1.app.instance import app, fault_echo
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import (
    ensure_external_tables,
    fetch_worker_beat_state,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import db_uuid_of, read_task_detail, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier2.app.instance import (
    L19_SCHEDULE_CATCHUP_NAME,
    L19_SCHEDULE_CATCHUP_TASK,
    L19_SCHEDULE_LATEST_NAME,
    L19_SCHEDULE_LATEST_TASK,
)
from faults.tier2.harness.faketime import (
    L19_SCHEDULE_INTERVAL_S,
    REINIT_FAKETIME_MARKER,
    RedesignedRecoveryTotalsScrapeFailed,
    RedesignedRecoveryTotalsScraped,
    analyze_schedule_slots,
    fetch_pg_clock_epoch,
    fetch_pg_postmaster_start_time,
    fetch_schedule_slot_rows,
    scrape_redesigned_recovery_totals,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L42Observation,
    decide_l42_db_backward_verdict,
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
BACKWARD_JUMP_S: Final = 15
PRE_TASKS: Final = 4
POST_TASKS: Final = 4
HTTP_PROBE_TIMEOUT_S: Final = 2.0
METRICS_SCRAPE_TIMEOUT_S: Final = 2.0
MARKER_TIMEOUT_S: Final = 45.0
TASK_TIMEOUT_S: Final = 45.0
PRE_SCHED_TIMEOUT_S: Final = 45.0
POST_SCHED_TIMEOUT_S: Final = 60.0
SCHED_POLL_S: Final = 0.5
PROBE_POLL_S: Final = 0.2
JUMP_WAIT_MAX_S: Final = 5.0
FOLLOWUP_CLOCK_SLACK_S: Final = 5.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    urllib.error.URLError,
    RuntimeError,
    json.JSONDecodeError,
)


def _http_probe_ok(base_url: str, path: str) -> bool:
    url = f'{base_url.rstrip("/")}{path}'
    try:
        with urllib.request.urlopen(url, timeout=HTTP_PROBE_TIMEOUT_S) as resp:
            return int(resp.status) == 200
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError):
        return False


async def _wait_pg_backward(
    db_url: str,
    *,
    baseline_epoch: float,
    min_backward_s: float,
    timeout_s: float = JUMP_WAIT_MAX_S,
) -> tuple[bool, float, float]:
    t0 = time.monotonic()
    deadline = t0 + timeout_s
    last_epoch = baseline_epoch
    while True:
        last_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, db_url)
        wall = round(time.monotonic() - t0, 3)
        if baseline_epoch - last_epoch >= min_backward_s:
            return True, last_epoch, wall
        if time.monotonic() >= deadline:
            return False, last_epoch, wall
        await asyncio.sleep(0.05)


async def _read_schedule_rows(db_url: str) -> tuple[tuple[Any, ...], tuple[Any, ...]]:
    latest = await asyncio.to_thread(
        fetch_schedule_slot_rows,
        db_url,
        schedule_name=L19_SCHEDULE_LATEST_NAME,
        task_name=L19_SCHEDULE_LATEST_TASK,
    )
    catchup = await asyncio.to_thread(
        fetch_schedule_slot_rows,
        db_url,
        schedule_name=L19_SCHEDULE_CATCHUP_NAME,
        task_name=L19_SCHEDULE_CATCHUP_TASK,
    )
    return latest, catchup


async def _wait_schedule_rows(
    db_url: str,
    *,
    min_count: int,
    timeout_s: float,
) -> tuple[tuple[Any, ...], tuple[Any, ...]]:
    deadline = time.monotonic() + timeout_s
    latest, catchup = await _read_schedule_rows(db_url)
    while (len(latest) < min_count or len(catchup) < min_count) and time.monotonic() < deadline:
        await asyncio.sleep(SCHED_POLL_S)
        latest, catchup = await _read_schedule_rows(db_url)
    return latest, catchup


def _claim_generations(db_url: str, task_ids: list[str]) -> tuple[int, ...]:
    gens: list[int] = []
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            for task_id in task_ids:
                cur.execute(
                    'SELECT claim_generation FROM perennial.perennial_task_run_ends WHERE task_run_id = %s::uuid',
                    (task_id,),
                )
                row = cur.fetchone()
                if row is None or row[0] is None:
                    raise RuntimeError(f'No claim_generation end row for task {task_id}')
                gens.append(int(row[0]))
    return tuple(gens)


def _open_claim_generation(db_url: str, task_id: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT claim_generation FROM perennial.perennial_attempt_queue WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None or row[0] is None:
        raise RuntimeError(f'No open claim_generation for task {task_id}')
    return int(row[0])


def _claimed_at_epochs(db_url: str, task_ids: list[str]) -> list[float]:
    epochs: list[float] = []
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            for task_id in task_ids:
                cur.execute(
                    'SELECT EXTRACT(EPOCH FROM claimed_at)::double precision '
                    'FROM perennial.perennial_task_run_ends WHERE task_run_id = %s::uuid',
                    (task_id,),
                )
                row = cur.fetchone()
                if row is None or row[0] is None:
                    raise RuntimeError(f'No sent_at for task {task_id}')
                epochs.append(float(row[0]))
    return epochs


def _no_dead_workers(db_url: str, *, booted_after_epoch: float) -> bool:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*) FROM perennial.perennial_workers '
                'WHERE EXTRACT(EPOCH FROM booted_at) >= %s AND dead_at IS NOT NULL',
                (booted_after_epoch,),
            )
            row = cur.fetchone()
    return int(row[0]) == 0 if row is not None else False


@pytest.mark.fault_row('L42')
@pytest.mark.asyncio(loop_scope='session')
async def test_l42_db_clock_backward(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('l42')
    faketime_db_url = os.environ.get('FAULT_FAKETIME_DIRECT_DB_URL', DEFAULT_FAKETIME_DIRECT_DB_URL)
    tier2_env.reset_fault_state()
    worker_metrics = WorkerMetricsClient(tier2_env.worker_metrics_url, timeout_s=METRICS_SCRAPE_TIMEOUT_S)
    reaper_metrics = WorkerMetricsClient(tier2_env.reaper_metrics_url, timeout_s=METRICS_SCRAPE_TIMEOUT_S)

    setup_failed = False
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    pg_jump_backward_s: float | None = None
    jump_wall_elapsed_s: float | None = None
    pg_no_restart = False
    pre_claim_generations: tuple[int, ...] = ()
    post_claim_generations: tuple[int, ...] = ()
    post_claim_time_precedes_pre_claim_time = False
    gated_claim_generation_before: int | None = None
    gated_claim_generation_after: int | None = None
    gated_completed_attempt1_exact = False
    livez_ok_count = 0
    livez_total = 0
    beat_count_advanced = False
    recovery_deltas_zero = False
    worker_alive_zero_restarts = False
    reaper_alive_zero_restarts = False
    scheduler_alive_zero_restarts = False
    latest_duplicate_slots = 0
    latest_duplicate_ids = 0
    latest_mismatched_slot_ids = 0
    latest_failed_or_aborted_rows = 0
    latest_pending_or_active_rows = 0
    latest_post_jump_slots = 0
    catchup_duplicate_slots = 0
    catchup_duplicate_ids = 0
    catchup_mismatched_slot_ids = 0
    catchup_failed_or_aborted_rows = 0
    catchup_pending_or_active_rows = 0
    catchup_post_jump_slots = 0
    post_tasks_completed_exact = False

    expected_task_ids: list[str] = []
    gates = ['l42_gate_go_attempt_1']
    worker_hostname = ''
    host_to_service: dict[str, str] = {}
    base_beat_count = 0
    base_lease_expired = 0
    base_declared_dead = 0
    base_claim_released = 0
    pg_start_state: Any = None
    pg_start_postmaster = ''
    worker_base_state: Any = None
    reaper_base_state: Any = None
    scheduler_base_state: Any = None
    gate_handle: Any = None

    try:
        try:
            for svc in ('scheduler-l19', 'worker', 'reaper', 'pg-faketime'):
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
            worker_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            worker_hostname = worker_base_state.hostname
            await tier2_env.start_reaper_ready()
            reaper_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'scheduler-l19')
            scheduler_base_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
            host_to_service = {
                worker_base_state.hostname: 'worker',
                reaper_base_state.hostname: 'reaper',
                scheduler_base_state.hostname: 'scheduler-l19',
            }

            latest_pre, catchup_pre = await _wait_schedule_rows(
                faketime_db_url,
                min_count=2,
                timeout_s=PRE_SCHED_TIMEOUT_S,
            )
            pre_schedule_max_epoch = max(
                *(row.sent_at.timestamp() for row in (*latest_pre, *catchup_pre)),
            )

            pre_ids: list[str] = []
            for index in range(PRE_TASKS):
                label = f'{run_id}_pre_{index}'
                sent = await send_task(fault_echo, label=label)
                if not is_ok(sent):
                    raise RuntimeError(f'Pre-fault send failed: {sent}')
                handle = sent.ok_value
                expected_task_ids.append(str(handle.task_id))
                pre_ids.append(str(handle.task_id))
                detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                read = await handle.get_async(wait_ms=1_000)
                if (
                    detail.task_row.status != 'COMPLETED'
                    or not (is_ok(read) and isinstance(read.ok_value, Succeeded))
                    or read.ok_value.value != label
                ):
                    raise RuntimeError(f'Pre-fault task {label} did not complete exact')
            pre_claim_generations = await asyncio.to_thread(_claim_generations, faketime_db_url, pre_ids)

            sent = await send_task(
                instance.fault_l18_kill_at_once,
                run_id=run_id,
                case_id='l42_gate',
                hold_timeout_s=240.0,
            )
            if not is_ok(sent):
                raise RuntimeError(f'Gated send failed: {sent}')
            gate_handle = sent.ok_value
            expected_task_ids.append(str(gate_handle.task_id))
            entered = await tier2_env.wait_marker_async(
                run_id,
                'l42_gate_attempt_1_entered.json',
                timeout_s=MARKER_TIMEOUT_S,
            )
            gate_host = str(entered.get('host', worker_hostname))
            gate_pid = int(entered['pid'])
            gated_claim_generation_before = await asyncio.to_thread(
                _open_claim_generation,
                faketime_db_url,
                str(gate_handle.task_id),
            )

            base_beat = await asyncio.to_thread(fetch_worker_beat_state, faketime_db_url, hostname=worker_hostname)
            base_beat_count = int(base_beat['beat_count'])
            base_scrape = await asyncio.to_thread(
                scrape_redesigned_recovery_totals,
                worker_metrics,
                reaper_metrics,
            )
            if isinstance(base_scrape, RedesignedRecoveryTotalsScrapeFailed):
                raise RuntimeError(f'Base recovery scrape failed: {base_scrape.error}')
            base_lease_expired = base_scrape.claim_lease_expired
            base_declared_dead = base_scrape.worker_declared_dead
            base_claim_released = base_scrape.dead_worker_claim_released
        except _OPERATIONAL_ERRORS as exc:
            setup_failed = True
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if not setup_failed:
            tier2_env.mark_fault_injected(f'L42 libfaketime DB clock backward (-{BACKWARD_JUMP_S}s)')
            try:
                before_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                write_faketime_offset(tier2_env.shared_dir, -BACKWARD_JUMP_S)
                reached, after_epoch, wall = await _wait_pg_backward(
                    faketime_db_url,
                    baseline_epoch=before_epoch,
                    min_backward_s=BACKWARD_JUMP_S - 1.5,
                )
                pg_jump_backward_s = round(before_epoch - after_epoch, 3)
                jump_wall_elapsed_s = wall
                if not reached:
                    raise RuntimeError(
                        f'libfaketime clock did not move backward to -{BACKWARD_JUMP_S}s '
                        f'(observed {pg_jump_backward_s}s)',
                    )

                livez_total += 1
                if await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez'):
                    livez_ok_count += 1

                host_service = host_to_service.get(gate_host)
                if host_service is None:
                    raise RuntimeError(f'Unknown gated task host {gate_host!r}')
                sample = await asyncio.to_thread(tier2_env.docker.sample_proc_stat, host_service, gate_pid)
                gate_still_running = sample.state is ChildProcState.RUNNING
                gate_detail = await read_task_detail(app, gate_handle.ref)
                gate_still_running = gate_still_running and (
                    gate_detail is not None
                    and gate_detail.task_row.status == 'RUNNING'
                    and len(gate_detail.attempts) == 1
                )

                post_ids: list[str] = []
                post_ok = True
                for index in range(POST_TASKS):
                    label = f'{run_id}_post_{index}'
                    sent = await send_task(fault_echo, label=label)
                    if not is_ok(sent):
                        post_ok = False
                        break
                    handle = sent.ok_value
                    expected_task_ids.append(str(handle.task_id))
                    post_ids.append(str(handle.task_id))
                    detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                    read = await handle.get_async(wait_ms=1_000)
                    if (
                        detail.task_row.status != 'COMPLETED'
                        or not (is_ok(read) and isinstance(read.ok_value, Succeeded))
                        or read.ok_value.value != label
                    ):
                        post_ok = False
                post_claim_generations = await asyncio.to_thread(_claim_generations, faketime_db_url, post_ids)
                pre_sent = await asyncio.to_thread(_claimed_at_epochs, faketime_db_url, pre_ids)
                post_sent = await asyncio.to_thread(_claimed_at_epochs, faketime_db_url, post_ids)
                post_claim_time_precedes_pre_claim_time = (
                    bool(pre_sent)
                    and bool(post_sent)
                    and max(post_sent) < min(pre_sent) - 1.0
                )

                await _wait_schedule_rows(
                    faketime_db_url,
                    min_count=max(len(latest_pre), len(catchup_pre)) + 2,
                    timeout_s=POST_SCHED_TIMEOUT_S,
                )
                livez_total += 1
                if await asyncio.to_thread(_http_probe_ok, tier2_env.worker_metrics_url, '/livez'):
                    livez_ok_count += 1

                tier2_env.write_gate(run_id, 'l42_gate_go_attempt_1')
                gate_final = await wait_task_detail(app, gate_handle.ref, timeout_s=TASK_TIMEOUT_S)
                gate_read = await gate_handle.get_async(wait_ms=1_000)
                gated_completed_attempt1_exact = (
                    gate_still_running
                    and gate_final.task_row.status == 'COMPLETED'
                    and len(gate_final.attempts) == 1
                    and is_ok(gate_read)
                    and isinstance(gate_read.ok_value, Succeeded)
                    and gate_read.ok_value.value == 'l18_immediate_returned:l42_gate:1'
                )
                gated_claim_generation_after = (await asyncio.to_thread(
                    _claim_generations,
                    faketime_db_url,
                    [str(gate_handle.task_id)],
                ))[0]

                post_beat = await asyncio.to_thread(fetch_worker_beat_state, faketime_db_url, hostname=worker_hostname)
                beat_count_advanced = int(post_beat['beat_count']) > base_beat_count
                post_scrape = await asyncio.to_thread(
                    scrape_redesigned_recovery_totals,
                    worker_metrics,
                    reaper_metrics,
                )
                match post_scrape:
                    case RedesignedRecoveryTotalsScraped(
                        claim_lease_expired=lease_expired,
                        worker_declared_dead=declared_dead,
                        dead_worker_claim_released=claim_released,
                    ):
                        recovery_deltas_zero = (
                            lease_expired == base_lease_expired
                            and declared_dead == base_declared_dead
                            and claim_released == base_claim_released
                        )
                    case RedesignedRecoveryTotalsScrapeFailed(error=error):
                        raise RuntimeError(f'Post recovery scrape failed: {error}')
                    case _:
                        assert_never(post_scrape)

                worker_end = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                reaper_end = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                scheduler_end = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
                worker_alive_zero_restarts = (
                    worker_end.running
                    and worker_end.started_at == worker_base_state.started_at
                    and worker_end.restart_count == 0
                )
                reaper_alive_zero_restarts = (
                    reaper_end.running
                    and reaper_end.started_at == reaper_base_state.started_at
                    and reaper_end.restart_count == 0
                )
                scheduler_alive_zero_restarts = (
                    scheduler_end.running
                    and scheduler_end.started_at == scheduler_base_state.started_at
                    and scheduler_end.restart_count == 0
                )
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'scheduler-l19')

                latest_rows, catchup_rows = await _read_schedule_rows(faketime_db_url)
                latest_audit = analyze_schedule_slots(
                    latest_rows,
                    post_jump_floor_epoch=pre_schedule_max_epoch + 0.001,
                )
                catchup_audit = analyze_schedule_slots(
                    catchup_rows,
                    post_jump_floor_epoch=pre_schedule_max_epoch + 0.001,
                )
                latest_duplicate_slots = latest_audit.duplicate_slot_timestamps
                latest_duplicate_ids = latest_audit.duplicate_task_ids
                latest_mismatched_slot_ids = latest_audit.mismatched_slot_ids
                latest_failed_or_aborted_rows = latest_audit.failed_or_aborted_rows
                latest_pending_or_active_rows = latest_audit.pending_or_active_rows
                latest_post_jump_slots = latest_audit.post_jump_slots
                catchup_duplicate_slots = catchup_audit.duplicate_slot_timestamps
                catchup_duplicate_ids = catchup_audit.duplicate_task_ids
                catchup_mismatched_slot_ids = catchup_audit.mismatched_slot_ids
                catchup_failed_or_aborted_rows = catchup_audit.failed_or_aborted_rows
                catchup_pending_or_active_rows = catchup_audit.pending_or_active_rows
                catchup_post_jump_slots = catchup_audit.post_jump_slots
                for row in (*latest_rows, *catchup_rows):
                    expected_task_ids.append(row.task_id)
                post_tasks_completed_exact = post_ok and gated_completed_attempt1_exact
                livez_all_ok = livez_total > 0 and livez_ok_count == livez_total

                pg_end_state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
                pg_end_postmaster = await asyncio.to_thread(fetch_pg_postmaster_start_time, faketime_db_url)
                pg_no_restart = (
                    pg_end_state.running
                    and pg_end_state.started_at == pg_start_state.started_at
                    and pg_end_state.restart_count == 0
                    and pg_end_postmaster == pg_start_postmaster
                )
                livez_all_ok = livez_total > 0 and livez_ok_count == livez_total
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'fault: {type(exc).__name__}: {exc}'
    finally:
        for gate in gates:
            try:
                tier2_env.write_gate(run_id, gate)
            except OSError as exc:
                cleanup_errors.append(f'write gate {gate}: {type(exc).__name__}: {exc}')

    livez_all_ok = livez_total > 0 and livez_ok_count == livez_total
    obs = L42Observation(
        pg_jump_backward_s=pg_jump_backward_s,
        jump_wall_elapsed_s=jump_wall_elapsed_s,
        pg_no_restart=pg_no_restart,
        pre_claim_generations=pre_claim_generations,
        post_claim_generations=post_claim_generations,
        post_claim_time_precedes_pre_claim_time=post_claim_time_precedes_pre_claim_time,
        gated_claim_generation_before=gated_claim_generation_before,
        gated_claim_generation_after=gated_claim_generation_after,
        gated_completed_attempt1_exact=gated_completed_attempt1_exact,
        livez_all_ok=livez_all_ok,
        beat_count_advanced=beat_count_advanced,
        recovery_deltas_zero=recovery_deltas_zero,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        reaper_alive_zero_restarts=reaper_alive_zero_restarts,
        scheduler_alive_zero_restarts=scheduler_alive_zero_restarts,
        latest_duplicate_slots=latest_duplicate_slots,
        latest_duplicate_ids=latest_duplicate_ids,
        latest_mismatched_slot_ids=latest_mismatched_slot_ids,
        latest_failed_or_aborted_rows=latest_failed_or_aborted_rows,
        latest_pending_or_active_rows=latest_pending_or_active_rows,
        latest_post_jump_slots=latest_post_jump_slots,
        catchup_duplicate_slots=catchup_duplicate_slots,
        catchup_duplicate_ids=catchup_duplicate_ids,
        catchup_mismatched_slot_ids=catchup_mismatched_slot_ids,
        catchup_failed_or_aborted_rows=catchup_failed_or_aborted_rows,
        catchup_pending_or_active_rows=catchup_pending_or_active_rows,
        catchup_post_jump_slots=catchup_post_jump_slots,
        post_tasks_completed_exact=post_tasks_completed_exact,
        setup_failed=setup_failed,
        post_fault_error=None if setup_failed else (setup_error or post_fault_error),
    )
    dec = decide_l42_db_backward_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L42',
        fault='libfaketime DB clock backward jump',
        invariant='claim_generation monotonic and distinct, no schedule slot double-fires, monotonic worker liveness unaffected',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL with libfaketime and the L19 scheduler',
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
            'pg_jump_backward_s': pg_jump_backward_s,
            'pre_claim_generations': list(pre_claim_generations),
            'post_claim_generations': list(post_claim_generations),
            'post_claim_time_precedes_pre_claim_time': post_claim_time_precedes_pre_claim_time,
            'gated_before': gated_claim_generation_before,
            'gated_after': gated_claim_generation_after,
            'gated_exact': gated_completed_attempt1_exact,
            'livez_ok_count': livez_ok_count,
            'livez_total': livez_total,
            'beat_count_advanced': beat_count_advanced,
            'recovery_deltas_zero': recovery_deltas_zero,
            'worker_alive': worker_alive_zero_restarts,
            'reaper_alive': reaper_alive_zero_restarts,
            'scheduler_alive': scheduler_alive_zero_restarts,
        },
    )

    try:
        if setup_failed:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='L42',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in ('scheduler-l19', 'worker', 'reaper', 'pg-faketime'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        try:
            write_faketime_offset(tier2_env.shared_dir, 0)
        except OSError as exc:
            teardown_errs.append(f'reset faketime offset: {type(exc).__name__}: {exc}')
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
            pytest.fail(f'L42 cleanup failed: {teardown_errs}')
