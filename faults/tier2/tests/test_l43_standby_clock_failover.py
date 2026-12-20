"""Tier 2 Fault Row L43: offset standby clock plus synchronous failover.

Promise: the synchronous standby's clock is offset from the primary, then the primary fails
over to it: zero early stale recovery, zero double-fired schedules, and leases hold.
"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, Final

import psycopg
import pytest

import horsies
from faults.tier1.app.instance import app, fault_echo, fault_l36_end_shared_async
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task
from faults.tier1.harness.db import fetch_worker_beat_state, wait_postgres
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import read_task_detail, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier2.app.instance import (
    L19_SCHEDULE_CATCHUP_NAME,
    L19_SCHEDULE_CATCHUP_TASK,
    L19_SCHEDULE_LATEST_NAME,
    L19_SCHEDULE_LATEST_TASK,
)
from faults.tier2.harness.faketime import (
    RedesignedRecoveryTotalsScraped,
    analyze_schedule_slots,
    fetch_pg_clock_epoch,
    fetch_schedule_slot_rows,
    scrape_redesigned_recovery_totals,
)
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    promote_standby,
    wait_sync_standby_ready,
)
from faults.tier2.harness.verdicts import (
    L43Observation,
    decide_l43_standby_clock_failover_verdict,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    STANDBY_UPSTREAM,
    Tier2FaultEnv,
)

ALL_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'producer-pg',
    'worker-session-pg',
    'pg-repl',
    'reaper-pg',
    'reaper-session-pg',
)
STANDBY_OFFSET_FILENAME: Final = 'l43_standby_faketime.rc'
STANDBY_OFFSET_FLOOR_S: Final = 90
STANDBY_OFFSET_STALE_MARGIN_S: Final = 15
GATED_TASK_COUNT: Final = 4
SCHED_MARKER_TIMEOUT_S: Final = 45.0
PRE_SCHED_TIMEOUT_S: Final = 30.0
POST_SCHED_TIMEOUT_S: Final = 45.0
BEAT_TIMEOUT_S: Final = 25.0
PROMOTE_WAIT_S: Final = 30
PRIMARY_KILL_WAIT_S: Final = 15.0
POST_PROMOTE_HOLD_S: Final = 8.0
TASK_TIMEOUT_S: Final = 60.0
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
POLL_S: Final = 0.25
SCHED_POLL_S: Final = 0.5

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
)


def _write_standby_offset(shared_dir: Path, offset_s: int) -> None:
    path = shared_dir / STANDBY_OFFSET_FILENAME
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f'.{STANDBY_OFFSET_FILENAME}.tmp'
    text = f'+{offset_s}s\n' if offset_s >= 0 else f'{offset_s}s\n'
    tmp.write_text(text, encoding='utf-8')
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def _claim_state(db_url: str, task_id: str) -> dict[str, Any] | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT state, claim_generation, claims, '
                '(lease_until IS NOT NULL AND lease_until > claimed_at), '
                'EXTRACT(EPOCH FROM lease_until - claimed_at)::double precision '
                'FROM horsies.horsies_attempt_queue WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None:
        return None
    return {
        'state': int(row[0]),
        'generation': int(row[1]),
        'claims': int(row[2]),
        'lease_valid': bool(row[3]),
        'lease_span_s': float(row[4]) if row[4] is not None else None,
    }


def _end_state(db_url: str, task_id: str) -> dict[str, Any] | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT outcome, final_attempt, claims, claim_generation '
                'FROM horsies.horsies_task_run_ends WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None:
        return None
    return {
        'outcome': int(row[0]),
        'final_attempt': int(row[1]) if row[1] is not None else None,
        'claims': int(row[2]) if row[2] is not None else None,
        'generation': int(row[3]) if row[3] is not None else None,
    }


async def _disable_proxies(tier2_env: Tier2FaultEnv) -> bool:
    for name in ALL_PROXIES:
        await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, name, False)
    states: list[bool] = []
    for name in ALL_PROXIES:
        proxy = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, name)
        states.append(not bool(proxy.get('enabled', True)))
    return all(states)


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


@pytest.mark.fault_row('L43')
@pytest.mark.asyncio(loop_scope='session')
async def test_l43_standby_clock_failover(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('l43')
    primary_db = tier2_env.primary_direct_db_url
    standby_db = tier2_env.standby_direct_db_url
    tier2_env.reset_fault_state()
    worker_metrics = WorkerMetricsClient(tier2_env.worker_metrics_url, timeout_s=METRICS_SCRAPE_TIMEOUT_S)
    reaper_metrics = WorkerMetricsClient(tier2_env.reaper_metrics_url, timeout_s=METRICS_SCRAPE_TIMEOUT_S)
    expected_offset_s = max(STANDBY_OFFSET_FLOOR_S, int(timing.running_stale_s) + STANDBY_OFFSET_STALE_MARGIN_S)

    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []
    expected_task_ids: list[str] = []

    standby_offset_s: float | None = None
    standby_offset_exceeds_stale = False
    pre_sync_ready = False
    failover_promoted = False
    pre_echo_preserved = False
    pre_schedules_fired = False
    gated_task_count = GATED_TASK_COUNT
    gated_running_before = False
    gated_still_open_after_promote = False
    leases_held = False
    recovery_deltas_zero = False
    worker_alive_zero_restarts = False
    reaper_alive_zero_restarts = False
    scheduler_alive_zero_restarts = False
    worker_beat_advanced = False
    reaper_beat_advanced = False
    post_latest_slots = 0
    post_catchup_slots = 0
    duplicate_slots = 0
    duplicate_ids = 0
    mismatched_ids = 0
    schedule_failed_or_pending = 0
    gated_completed_attempt1_exact = False
    followup_completed_exact = False

    worker_state: Any = None
    reaper_state: Any = None
    scheduler_state: Any = None
    worker_hostname = ''
    reaper_hostname = ''
    pre_claim_states: dict[int, dict[str, Any]] = {}
    pre_schedule_ids: set[str] = set()
    pre_latest_epoch: float | None = None
    pre_catchup_epoch: float | None = None
    pre_echo_handle: Any = None
    pre_echo_label = ''
    gated_handles: list[tuple[Any, int]] = []
    base_recovery_failed = 0
    base_recovery_declared = 0
    base_recovery_released = 0
    beat_before_worker = 0
    beat_before_reaper = 0
    primary_killed = False

    try:
        try:
            for svc in (
                'worker',
                'reaper',
                'scheduler-l19',
                'worker-l12',
                'worker-l41',
                'pgbouncer-l41',
            ):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)

            # Restart the standby under its configured clock offset with its existing data directory.
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
            _write_standby_offset(tier2_env.shared_dir, expected_offset_s)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-standby')
            await asyncio.to_thread(wait_postgres, standby_db, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(
                wait_sync_standby_ready,
                primary_db,
                standby_app_name=SYNC_STANDBY_APP_NAME,
                timeout_s=POSTGRES_READY_TIMEOUT_S,
            )
            pre_sync_ready = True
            primary_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, primary_db)
            standby_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, standby_db)
            standby_offset_s = round(standby_epoch - primary_epoch, 3)
            standby_offset_exceeds_stale = standby_offset_s > timing.running_stale_s

            worker_id = await tier2_env.start_worker_ready()
            _ = worker_id
            worker_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            worker_hostname = worker_state.hostname
            await tier2_env.start_reaper_ready()
            reaper_state = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            reaper_hostname = reaper_state.hostname
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'scheduler-l19')
            tier2_env.started_services.add('scheduler-l19')
            scheduler_state = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')

            pre_echo_label = f'{run_id}_pre'
            pre_sent = await send_task(fault_echo, label=pre_echo_label)
            if not is_ok(pre_sent):
                raise RuntimeError(f'Pre-failover send failed: {pre_sent}')
            pre_echo_handle = pre_sent.ok_value
            expected_task_ids.append(str(pre_echo_handle.task_id))
            pre_detail = await wait_task_detail(app, pre_echo_handle.ref, timeout_s=TASK_TIMEOUT_S)
            pre_read = await pre_echo_handle.get_async(wait_ms=1_000)
            if (
                pre_detail.task_row.status != 'COMPLETED'
                or not is_ok(pre_read)
                or not isinstance(pre_read.ok_value, Succeeded)
                or pre_read.ok_value.value != pre_echo_label
            ):
                raise RuntimeError('Pre-failover echo did not complete exact')

            for index in range(GATED_TASK_COUNT):
                sent = await send_task(
                    fault_l36_end_shared_async,
                    run_id=run_id,
                    case_id='l43',
                    item_idx=index,
                    hold_timeout_s=120.0,
                )
                if not is_ok(sent):
                    raise RuntimeError(f'Gated task {index} send failed: {sent}')
                handle = sent.ok_value
                expected_task_ids.append(str(handle.task_id))
                gated_handles.append((handle, index))
            for index in range(GATED_TASK_COUNT):
                await tier2_env.wait_marker_async(
                    run_id,
                    f'l43_{index:02d}_ready.json',
                    timeout_s=SCHED_MARKER_TIMEOUT_S,
                )
            running_ok = True
            for handle, _index in gated_handles:
                detail = await read_task_detail(app, handle.ref)
                task_id = str(handle.task_id)
                if (
                    detail is None
                    or detail.task_row.status != 'RUNNING'
                    or len(detail.attempts) != 1
                ):
                    running_ok = False
                    continue
                state = await asyncio.to_thread(_claim_state, primary_db, task_id)
                if state is None or state['state'] not in (3, 5) or state['claims'] != 1:
                    running_ok = False
                else:
                    pre_claim_states[_index] = state
            gated_running_before = running_ok

            sched_deadline = time.monotonic() + PRE_SCHED_TIMEOUT_S
            pre_latest_rows: tuple[Any, ...] = ()
            pre_catchup_rows: tuple[Any, ...] = ()
            while time.monotonic() < sched_deadline:
                pre_latest_rows, pre_catchup_rows = await _read_schedule_rows(primary_db)
                if len(pre_latest_rows) >= 1 and len(pre_catchup_rows) >= 1:
                    pre_schedules_fired = True
                    break
                await asyncio.sleep(SCHED_POLL_S)
            pre_schedule_ids = {row.task_id for row in (*pre_latest_rows, *pre_catchup_rows)}
            if pre_latest_rows:
                pre_latest_epoch = max(row.sent_at.timestamp() for row in pre_latest_rows)
            if pre_catchup_rows:
                pre_catchup_epoch = max(row.sent_at.timestamp() for row in pre_catchup_rows)

            base_scrape = await asyncio.to_thread(
                scrape_redesigned_recovery_totals,
                worker_metrics,
                reaper_metrics,
            )
            if not isinstance(base_scrape, RedesignedRecoveryTotalsScraped):
                raise RuntimeError(f'Base recovery scrape failed: {base_scrape.error}')
            base_recovery_failed = base_scrape.claim_lease_expired
            base_recovery_declared = base_scrape.worker_declared_dead
            base_recovery_released = base_scrape.dead_worker_claim_released
            beat_before_worker = int(
                (await asyncio.to_thread(
                    fetch_worker_beat_state,
                    primary_db,
                    hostname=worker_hostname,
                ))['beat_count'],
            )
            beat_before_reaper = int(
                (await asyncio.to_thread(
                    fetch_worker_beat_state,
                    primary_db,
                    hostname=reaper_hostname,
                ))['beat_count'],
            )
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L43 standby clock +{expected_offset_s}s and synchronous failover',
            )
            try:
                pre_primary_in_recovery, pre_primary_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    primary_db,
                )
                if pre_primary_in_recovery:
                    raise RuntimeError('pg-primary is unexpectedly in recovery')
                proxies_disabled = await _disable_proxies(tier2_env)
                if not proxies_disabled:
                    raise RuntimeError('Failed to disable proxies before primary SIGKILL')
                await asyncio.to_thread(
                    tier2_env.docker.kill,
                    'pg-primary',
                    signal_name='SIGKILL',
                    allow_not_running=False,
                )
                primary_killed = True
                exited = await asyncio.to_thread(
                    tier2_env.docker.wait_exit,
                    'pg-primary',
                    timeout_s=PRIMARY_KILL_WAIT_S,
                )
                if exited is None or exited.running:
                    raise RuntimeError('pg-primary did not stop after SIGKILL')

                promoted_ok, new_timeline = await asyncio.to_thread(
                    promote_standby,
                    standby_db,
                    wait_seconds=PROMOTE_WAIT_S,
                )
                post_in_recovery, post_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    standby_db,
                )
                failover_promoted = (
                    promoted_ok
                    and not post_in_recovery
                    and new_timeline > pre_primary_timeline
                    and post_timeline > pre_primary_timeline
                )
                tier2_env.active_direct_db_url = standby_db
                repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    ALL_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                if not repointed:
                    raise RuntimeError('Failed to repoint proxies to promoted standby')

                beats_deadline = time.monotonic() + BEAT_TIMEOUT_S
                while time.monotonic() < beats_deadline:
                    worker_beat = int(
                        (await asyncio.to_thread(
                            fetch_worker_beat_state,
                            standby_db,
                            hostname=worker_hostname,
                        ))['beat_count'],
                    )
                    reaper_beat = int(
                        (await asyncio.to_thread(
                            fetch_worker_beat_state,
                            standby_db,
                            hostname=reaper_hostname,
                        ))['beat_count'],
                    )
                    worker_beat_advanced = worker_beat > beat_before_worker
                    reaper_beat_advanced = reaper_beat > beat_before_reaper
                    if worker_beat_advanced and reaper_beat_advanced:
                        break
                    await asyncio.sleep(POLL_S)
                if not (worker_beat_advanced and reaper_beat_advanced):
                    raise RuntimeError('worker/reaper beats did not advance on promoted standby')

                await asyncio.sleep(POST_PROMOTE_HOLD_S)

                still_open = True
                claims_ok = True
                for handle, index in gated_handles:
                    detail = await read_task_detail(app, handle.ref)
                    if (
                        detail is None
                        or detail.task_row.status != 'RUNNING'
                        or len(detail.attempts) != 1
                    ):
                        still_open = False
                    state = await asyncio.to_thread(_claim_state, standby_db, str(handle.task_id))
                    pre_state = pre_claim_states.get(index)
                    if (
                        state is None
                        or pre_state is None
                        or state['state'] not in (3, 5)
                        or state['generation'] != pre_state['generation']
                        or state['claims'] != pre_state['claims']
                        or not state['lease_valid']
                    ):
                        claims_ok = False
                gated_still_open_after_promote = still_open
                leases_held = claims_ok

                post_scrape = await asyncio.to_thread(
                    scrape_redesigned_recovery_totals,
                    worker_metrics,
                    reaper_metrics,
                )
                if not isinstance(post_scrape, RedesignedRecoveryTotalsScraped):
                    raise RuntimeError(f'Post-promotion recovery scrape failed: {post_scrape.error}')
                recovery_deltas_zero = (
                    post_scrape.claim_lease_expired == base_recovery_failed
                    and post_scrape.worker_declared_dead == base_recovery_declared
                    and post_scrape.dead_worker_claim_released == base_recovery_released
                )

                sched_deadline = time.monotonic() + POST_SCHED_TIMEOUT_S
                latest_rows: tuple[Any, ...] = ()
                catchup_rows: tuple[Any, ...] = ()
                while time.monotonic() < sched_deadline:
                    latest_rows, catchup_rows = await _read_schedule_rows(standby_db)
                    new_latest = [r for r in latest_rows if r.task_id not in pre_schedule_ids]
                    new_catchup = [r for r in catchup_rows if r.task_id not in pre_schedule_ids]
                    if len(new_latest) >= 2 and len(new_catchup) >= 2:
                        break
                    await asyncio.sleep(SCHED_POLL_S)
                post_latest_slots = len([r for r in latest_rows if r.task_id not in pre_schedule_ids])
                post_catchup_slots = len([r for r in catchup_rows if r.task_id not in pre_schedule_ids])
                latest_floor = pre_latest_epoch
                catchup_floor = pre_catchup_epoch
                latest_audit = analyze_schedule_slots(
                    latest_rows,
                    post_jump_floor_epoch=None if latest_floor is None else latest_floor + 1.0,
                )
                catchup_audit = analyze_schedule_slots(
                    catchup_rows,
                    post_jump_floor_epoch=None if catchup_floor is None else catchup_floor + 1.0,
                )
                duplicate_slots = (
                    latest_audit.duplicate_slot_timestamps + catchup_audit.duplicate_slot_timestamps
                )
                duplicate_ids = latest_audit.duplicate_task_ids + catchup_audit.duplicate_task_ids
                mismatched_ids = latest_audit.mismatched_slot_ids + catchup_audit.mismatched_slot_ids
                schedule_failed_or_pending = (
                    latest_audit.failed_or_aborted_rows
                    + latest_audit.pending_or_active_rows
                    + catchup_audit.failed_or_aborted_rows
                    + catchup_audit.pending_or_active_rows
                )
                for row in (*latest_rows, *catchup_rows):
                    if row.task_id not in expected_task_ids:
                        expected_task_ids.append(row.task_id)

                tier2_env.write_gate(run_id, 'l43_go')
                completed_exact = 0
                for handle, index in gated_handles:
                    expected_value = f'l36_ok:l43:{index}'
                    detail = await wait_task_detail(app, handle.ref, timeout_s=TASK_TIMEOUT_S)
                    read = await handle.get_async(wait_ms=1_000)
                    end = await asyncio.to_thread(_end_state, standby_db, str(handle.task_id))
                    pre_state = pre_claim_states.get(index)
                    if (
                        detail.task_row.status == 'COMPLETED'
                        and len(detail.attempts) == 1
                        and is_ok(read)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_value
                        and end is not None
                        and end['outcome'] == 1
                        and end['final_attempt'] == 1
                        and end['claims'] == 1
                        and pre_state is not None
                        and end['generation'] == pre_state['generation']
                    ):
                        completed_exact += 1
                gated_completed_attempt1_exact = completed_exact == GATED_TASK_COUNT

                pre_detail = await read_task_detail(app, pre_echo_handle.ref)
                pre_read = await pre_echo_handle.get_async(wait_ms=1_000)
                pre_echo_preserved = (
                    pre_detail is not None
                    and pre_detail.task_row.status == 'COMPLETED'
                    and len(pre_detail.attempts) == 1
                    and is_ok(pre_read)
                    and isinstance(pre_read.ok_value, Succeeded)
                    and pre_read.ok_value.value == pre_echo_label
                )

                followup_label = f'{run_id}_post'
                followup_sent = await send_task(fault_echo, label=followup_label)
                if not is_ok(followup_sent):
                    raise RuntimeError(f'Follow-up send failed: {followup_sent}')
                followup_handle = followup_sent.ok_value
                expected_task_ids.append(str(followup_handle.task_id))
                followup_detail = await wait_task_detail(app, followup_handle.ref, timeout_s=TASK_TIMEOUT_S)
                followup_read = await followup_handle.get_async(wait_ms=1_000)
                followup_completed_exact = (
                    followup_detail.task_row.status == 'COMPLETED'
                    and len(followup_detail.attempts) == 1
                    and is_ok(followup_read)
                    and isinstance(followup_read.ok_value, Succeeded)
                    and followup_read.ok_value.value == followup_label
                )

                worker_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                reaper_after = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                scheduler_after = await asyncio.to_thread(tier2_env.docker.inspect, 'scheduler-l19')
                worker_alive_zero_restarts = (
                    worker_after.running
                    and worker_after.started_at == worker_state.started_at
                    and worker_after.restart_count == 0
                )
                reaper_alive_zero_restarts = (
                    reaper_after.running
                    and reaper_after.started_at == reaper_state.started_at
                    and reaper_after.restart_count == 0
                )
                scheduler_alive_zero_restarts = (
                    scheduler_after.running
                    and scheduler_after.started_at == scheduler_state.started_at
                    and scheduler_after.restart_count == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'fault: {type(exc).__name__}: {exc}'
    finally:
        try:
            tier2_env.write_gate(run_id, 'l43_go')
        except OSError as exc:
            cleanup_errors.append(f'write gate: {type(exc).__name__}: {exc}')
        try:
            _write_standby_offset(tier2_env.shared_dir, 0)
        except OSError as exc:
            cleanup_errors.append(f'reset standby offset: {type(exc).__name__}: {exc}')

    obs = L43Observation(
        standby_offset_s=standby_offset_s,
        expected_offset_s=expected_offset_s,
        standby_offset_exceeds_stale=standby_offset_exceeds_stale,
        pre_sync_ready=pre_sync_ready,
        failover_promoted=failover_promoted,
        pre_echo_preserved=pre_echo_preserved,
        pre_schedules_fired=pre_schedules_fired,
        gated_task_count=gated_task_count,
        gated_running_before=gated_running_before,
        gated_still_open_after_promote=gated_still_open_after_promote,
        leases_held=leases_held,
        recovery_deltas_zero=recovery_deltas_zero,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        reaper_alive_zero_restarts=reaper_alive_zero_restarts,
        scheduler_alive_zero_restarts=scheduler_alive_zero_restarts,
        worker_beat_advanced=worker_beat_advanced,
        reaper_beat_advanced=reaper_beat_advanced,
        post_latest_slots=post_latest_slots,
        post_catchup_slots=post_catchup_slots,
        duplicate_slots=duplicate_slots,
        duplicate_ids=duplicate_ids,
        mismatched_ids=mismatched_ids,
        schedule_failed_or_pending=schedule_failed_or_pending,
        gated_completed_attempt1_exact=gated_completed_attempt1_exact,
        followup_completed_exact=followup_completed_exact,
        setup_failed=setup_error is not None,
        post_fault_error=None if setup_error is not None else (setup_error or post_fault_error),
    )
    dec = decide_l43_standby_clock_failover_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L43',
        fault=f'Standby clock offset +{expected_offset_s}s + synchronous failover',
        invariant='Zero early stale recovery, zero double-fired schedules, leases hold',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL 16 synchronous primary+standby; libfaketime offset on the standby',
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
            'standby_offset_s': standby_offset_s,
            'expected_offset_s': expected_offset_s,
            'primary_killed': primary_killed,
        },
    )

    try:
        if setup_error is not None:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='L43',
                expected_task_ids=expected_task_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in ('scheduler-l19', 'worker', 'reaper'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        if teardown_errs:
            tier2_env.teardown_errors.extend(teardown_errs)
            pytest.fail(f'L43 cleanup failed: {teardown_errs}')
