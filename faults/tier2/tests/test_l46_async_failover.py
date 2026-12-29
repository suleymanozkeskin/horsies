"""Tier 2 Fault Row L46: asynchronous standby failover negative control.

Promise: under asynchronous replication, a failover loses only the documented transactions;
v5.7 async commits (claims, lease renewals, wake-up slices) and sync commits (ends, sends,
feed, commands) produce exactly the documented state on the promoted standby.
"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final

import psycopg
import pytest

import perennial
from faults.tier1.app.instance import (
    L4DiamondInput,
    app,
    fault_echo,
    fault_l36_end_shared_async,
    fault_l4_diamond,
)
from faults.tier1.harness.compat_api import Succeeded, is_ok, send_task, start_graph
from faults.tier1.harness.db import fetch_worker_beat_state, wait_postgres
from faults.tier1.harness.public_api import (
    db_uuid_of,
    read_task_detail,
    read_workflow_detail,
    wait_task_detail,
    wait_workflow_handle_detail,
    worker_db_id_of,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.app.instance import l46_marker
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_async_primary_ready,
    promote_standby,
)
from faults.tier2.harness.verdicts import (
    L46Observation,
    decide_l46_async_failover_verdict,
    lost_attempt_end_wait_s,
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
CLIENT_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'producer-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
)
MARKER_KEY: Final = 'l46_marker'
PROMOTE_WAIT_S: Final = 30
PRIMARY_KILL_WAIT_S: Final = 15.0
TASK_TIMEOUT_S: Final = 45.0
WORKFLOW_TIMEOUT_S: Final = 60.0
MARKER_TIMEOUT_S: Final = 45.0
POLL_S: Final = 0.25
DELAY_SHORT: Final = timedelta(seconds=10)
DELAY_LONG: Final = timedelta(hours=1)
LEASE_OLD_S: Final = 600
LEASE_RENEW_S: Final = 7200

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
)


def _lsn_caught_up(primary_db: str, standby_db: str, *, timeout_s: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(primary_db, autocommit=True, connect_timeout=5) as pconn:
            with pconn.cursor() as cur:
                cur.execute('SELECT pg_current_wal_flush_lsn()::text')
                row = cur.fetchone()
        if row is not None and row[0] is not None:
            with psycopg.connect(standby_db, autocommit=True, connect_timeout=5) as sconn:
                with sconn.cursor() as cur:
                    cur.execute('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (str(row[0]),))
                    reached = cur.fetchone()
            if reached is not None and bool(reached[0]):
                return True
        time.sleep(0.2)
    return False


def _feed_count(db_url: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT COUNT(*)::int FROM perennial.perennial_feed_events')
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _marker_lines(shared_dir: Path, run_id: str) -> int:
    path = shared_dir / run_id / 'l46_body_runs.log'
    if not path.exists():
        return 0
    return len([line for line in path.read_text(encoding='utf-8').splitlines() if line.strip()])


def _lease_points(db_url: str, task_id: str) -> tuple[int, str, str] | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT state, lease_until::text, claimed_at::text '
                'FROM perennial.perennial_attempt_queue WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None:
        return None
    return int(row[0]), str(row[1]), str(row[2])


def _task_end_row(db_url: str, task_id: str) -> tuple[int, int | None, str | None] | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT outcome, error_code_id, (SELECT code FROM perennial.perennial_error_codes c '
                'WHERE c.error_code_id = e.error_code_id) FROM perennial.perennial_task_run_ends e '
                'WHERE task_run_id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
    if row is None:
        return None
    return int(row[0]), (int(row[1]) if row[1] is not None else None), (str(row[2]) if row[2] is not None else None)


async def _wait_async_ready(primary_db: str, timeout_s: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            snap = await asyncio.to_thread(fetch_sync_replication_snapshot, primary_db)
            if is_async_primary_ready(snap, standby_app_name=SYNC_STANDBY_APP_NAME):
                return True
        except psycopg.Error:
            pass
        await asyncio.sleep(POLL_S)
    return False


async def _cancel_task(run: Any) -> bool:
    outcome = await app.cancel(run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='l46')
    return isinstance(outcome, (perennial.Applied, perennial.AlreadyInTargetState))


async def _disable_proxies(tier2_env: Tier2FaultEnv) -> bool:
    await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, 'pg-repl', False)
    proxy = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, 'pg-repl')
    return not bool(proxy.get('enabled', True))


@pytest.mark.fault_row('L46')
@pytest.mark.asyncio(loop_scope='session')
async def test_l46_async_failover(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('l46')
    primary_db = tier2_env.primary_direct_db_url
    standby_db = tier2_env.standby_direct_db_url
    tier2_env.reset_fault_state()
    setup_error: str | None = None
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []
    expected_task_ids: list[str] = []
    expected_workflow_ids: list[str] = []

    async_replication_ready = False
    baseline_replicated = False
    baseline_echo_preserved = False
    baseline_keyed_replay_preserved = False
    baseline_workflow_preserved = False
    baseline_cancel_preserved = False
    baseline_feed_events = 0
    standby_feed_events_before_replay = 0
    replication_cut = False
    lost_plain_send_absent = False
    lost_keyed_send_absent = False
    lost_keyed_send_repeat_new_run = False
    lost_workflow_start_absent = False
    lost_workflow_start_repeat_new_run = False
    lost_cancel_commit_lost = False
    lost_cancel_applied_after_failover = False
    lost_lease_renewal_kept_post_cut = False
    lost_lease_renewal_reverted = False
    lost_claim_task_pending_on_standby = False
    lost_claim_body_runs = 0
    lost_end_running_on_standby = False
    lost_end_recovered_worker_crashed = False
    lost_progress_workflow_replayed_completed = False
    followup_completed_exact = False

    baseline_key = f'{run_id}_base_key'
    lost_key = f'{run_id}_lost_key'
    lost_wf_key = f'{run_id}_lost_wf_key'
    baseline_echo_label = f'{run_id}_base_echo'
    lost_plain_label = f'{run_id}_lost_plain'
    lost_keyed_label = f'{run_id}_lost_keyed'
    baseline_echo_ref: Any = None
    baseline_keyed_ref: Any = None
    baseline_wf_ref: Any = None
    lost_plain_ref: Any = None
    lost_keyed_ref: Any = None
    lost_wf_ref: Any = None
    lost_progress_wf_ref: Any = None
    cancel_ref: Any = None
    lease_ref: Any = None
    marker_ref: Any = None
    lost_end_ref: Any = None
    baseline_cancel_ref: Any = None
    lease_task_id = ''
    lease_worker_id = 0
    lease_before = ''
    lease_after_primary = ''
    lost_claim_task_id = ''
    lost_progress_wf_id = ''
    new_keyed_ref: Any = None
    new_wf_ref: Any = None
    primary_killed = False

    try:
        try:
            for svc in ('worker', 'reaper', 'scheduler-l19', 'worker-l12', 'worker-l41', 'pgbouncer-l41'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            await asyncio.to_thread(wait_postgres, primary_db, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(wait_postgres, standby_db, timeout_s=POSTGRES_READY_TIMEOUT_S)
            with psycopg.connect(primary_db, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("ALTER SYSTEM SET synchronous_standby_names = ''")
                    cur.execute('SELECT pg_reload_conf()')
            async_replication_ready = await _wait_async_ready(primary_db)

            worker_id = await tier2_env.start_worker_ready()
            lease_worker_id = worker_db_id_of(worker_id)

            # Baseline replicated through the async standby before the cut.
            sent_base = await send_task(fault_echo, label=baseline_echo_label)
            if not is_ok(sent_base):
                raise RuntimeError(f'baseline echo send failed: {sent_base}')
            baseline_echo_ref = sent_base.ok_value.ref
            expected_task_ids.append(str(sent_base.ok_value.task_id))
            base_detail = await wait_task_detail(app, baseline_echo_ref, timeout_s=TASK_TIMEOUT_S)
            if base_detail.task_row.status != 'COMPLETED':
                raise RuntimeError('baseline echo did not complete')

            key_base = perennial.Once(baseline_key, keep=timedelta(seconds=120))
            keyed_base = await app.send_keyed(fault_echo, {'label': baseline_echo_label}, key=key_base)
            if not isinstance(keyed_base, perennial.Sent):
                raise RuntimeError(f'baseline keyed send failed: {keyed_base}')
            baseline_keyed_ref = keyed_base.run
            baseline_keyed_id = db_uuid_of(keyed_base.run)
            expected_task_ids.append(baseline_keyed_id)
            await wait_task_detail(app, baseline_keyed_ref, timeout_s=TASK_TIMEOUT_S)
            keyed_replay = await app.send_keyed(fault_echo, {'label': baseline_echo_label}, key=perennial.Once(baseline_key, keep=timedelta(seconds=120)))
            baseline_keyed_replay_preserved = (
                isinstance(keyed_replay, perennial.AlreadySent)
                and db_uuid_of(keyed_replay.run) == baseline_keyed_id
            )

            started_base = await app.start(fault_l4_diamond, L4DiamondInput(wf_label='l46_base', sleep_ms=10))
            if not isinstance(started_base, perennial.Started):
                raise RuntimeError(f'baseline workflow start failed: {started_base}')
            baseline_wf_ref = started_base.run
            baseline_wf_id = db_uuid_of(baseline_wf_ref)
            expected_workflow_ids.append(baseline_wf_id)
            base_wf_read, base_wf_detail = await wait_workflow_handle_detail(app, baseline_wf_ref, timeout_s=WORKFLOW_TIMEOUT_S)
            baseline_workflow_preserved = base_wf_detail.run.status == 'COMPLETED'

            base_cancel_sent = await app.send(fault_echo, {'label': 'l46_base_cancel'}, delay=DELAY_LONG)
            if not isinstance(base_cancel_sent, perennial.Sent):
                raise RuntimeError(f'baseline cancel target send failed: {base_cancel_sent}')
            baseline_cancel_ref = base_cancel_sent.run
            expected_task_ids.append(db_uuid_of(baseline_cancel_ref))
            baseline_cancel_preserved = await _cancel_task(baseline_cancel_ref)
            await wait_task_detail(app, baseline_cancel_ref, timeout_s=TASK_TIMEOUT_S)

            # Pre-cut targets for lost outcomes, all replicated before the cut.
            cancel_sent = await app.send(fault_echo, {'label': 'l46_cancel_target'}, delay=DELAY_LONG)
            if not isinstance(cancel_sent, perennial.Sent):
                raise RuntimeError(f'cancel target send failed: {cancel_sent}')
            cancel_ref = cancel_sent.run
            expected_task_ids.append(db_uuid_of(cancel_ref))

            lease_sent = await app.send(fault_echo, {'label': 'l46_lease_target'}, delay=DELAY_LONG)
            if not isinstance(lease_sent, perennial.Sent):
                raise RuntimeError(f'lease target send failed: {lease_sent}')
            lease_ref = lease_sent.run
            lease_task_id = db_uuid_of(lease_ref)
            expected_task_ids.append(lease_task_id)
            lease_result = await asyncio.to_thread(
                _lease_points, primary_db, lease_task_id,
            )
            if lease_result is None:
                raise RuntimeError('lease target has no queue entry')
            with psycopg.connect(primary_db, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        'UPDATE perennial.perennial_attempt_queue SET state = 2, worker_id = %s, claims = 1, '
                        'claim_generation = 424242, claimed_at = perennial.perennial_now(), '
                        "lease_until = perennial.perennial_now() + interval '%s seconds' "
                        'WHERE task_run_id = %s::uuid AND state = 1',
                        (lease_worker_id, LEASE_OLD_S, lease_task_id),
                    )
            lease_before_row = await asyncio.to_thread(_lease_points, primary_db, lease_task_id)
            if lease_before_row is None:
                raise RuntimeError('lease target update lost the row')
            lease_before = lease_before_row[1]

            marker_sent = await app.send(
                l46_marker,
                {'run_id': run_id, 'label': 'l46_marker'},
                delay=DELAY_SHORT,
            )
            if not isinstance(marker_sent, perennial.Sent):
                raise RuntimeError(f'marker task send failed: {marker_sent}')
            marker_ref = marker_sent.run
            lost_claim_task_id = db_uuid_of(marker_ref)
            expected_task_ids.append(lost_claim_task_id)

            wf_progress_start = await app.start(
                fault_l4_diamond,
                L4DiamondInput(wf_label='l46_lost_progress', sleep_ms=20),
                delay=DELAY_SHORT,
            )
            if not isinstance(wf_progress_start, perennial.Started):
                raise RuntimeError(f'lost-progress workflow start failed: {wf_progress_start}')
            lost_progress_wf_ref = wf_progress_start.run
            lost_progress_wf_id = db_uuid_of(lost_progress_wf_ref)
            expected_workflow_ids.append(lost_progress_wf_id)

            lost_end_sent = await send_task(
                fault_l36_end_shared_async,
                run_id=run_id,
                case_id='l46',
                item_idx=0,
                hold_timeout_s=120.0,
            )
            if not is_ok(lost_end_sent):
                raise RuntimeError(f'gated lost-end task send failed: {lost_end_sent}')
            lost_end_ref = lost_end_sent.ok_value.ref
            expected_task_ids.append(str(lost_end_sent.ok_value.task_id))
            await tier2_env.wait_marker_async(run_id, 'l46_00_ready.json', timeout_s=MARKER_TIMEOUT_S)
            await asyncio.sleep(1.0)  # feed sequencer and sync/async WAL flush
            baseline_feed_events = await asyncio.to_thread(_feed_count, primary_db)
            baseline_replicated = await asyncio.to_thread(_lsn_caught_up, primary_db, standby_db)
            if not (async_replication_ready and baseline_replicated and baseline_feed_events > 0
                    and baseline_keyed_replay_preserved and baseline_workflow_preserved
                    and baseline_cancel_preserved):
                raise RuntimeError('baseline pre-cut setup did not complete')
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'setup: {type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected('L46 asynchronous standby failover with replication cut')
            try:
                replication_cut = await _disable_proxies(tier2_env)
                await asyncio.sleep(1.0)
                # Post-cut sync sends/start/cancel/lease renewal (all lost by async failover).
                lost_plain = await send_task(fault_echo, label=lost_plain_label)
                if not is_ok(lost_plain):
                    raise RuntimeError(f'lost plain send failed: {lost_plain}')
                lost_plain_ref = lost_plain.ok_value.ref
                lost_plain_id = str(lost_plain.ok_value.task_id)
                lost_keyed = await app.send_keyed(
                    fault_echo,
                    {'label': lost_keyed_label},
                    key=perennial.Once(lost_key, keep=timedelta(seconds=120)),
                )
                if not isinstance(lost_keyed, perennial.Sent):
                    raise RuntimeError(f'lost keyed send failed: {lost_keyed}')
                lost_keyed_ref = lost_keyed.run
                lost_keyed_id = db_uuid_of(lost_keyed.run)
                lost_keyed_local_replay = await app.send_keyed(
                    fault_echo,
                    {'label': lost_keyed_label},
                    key=perennial.Once(lost_key, keep=timedelta(seconds=120)),
                )
                if not (isinstance(lost_keyed_local_replay, perennial.AlreadySent)
                        and db_uuid_of(lost_keyed_local_replay.run) == lost_keyed_id):
                    raise RuntimeError('lost keyed send did not replay on the old primary')
                lost_wf = await app.start_keyed(
                    fault_l4_diamond,
                    L4DiamondInput(wf_label='l46_lost_start', sleep_ms=10),
                    key=perennial.Once(lost_wf_key, keep=timedelta(seconds=120)),
                    delay=DELAY_SHORT,
                )
                if not isinstance(lost_wf, perennial.Started):
                    raise RuntimeError(f'lost workflow start failed: {lost_wf}')
                lost_wf_ref = lost_wf.run
                lost_wf_id = db_uuid_of(lost_wf.run)
                if not await _cancel_task(cancel_ref):
                    raise RuntimeError('post-cut cancel command failed on old primary')

                with psycopg.connect(primary_db, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            'SELECT perennial.perennial_renew_attempt_leases(%s, ARRAY[%s::uuid], '
                            'ARRAY[424242::bigint], make_interval(secs => %s))',
                            (lease_worker_id, lease_task_id, LEASE_RENEW_S),
                        )
                        row = cur.fetchone()
                        if row is None or int(row[0]) != 1:
                            raise RuntimeError(f'lease renewal returned {row}')
                lease_after_row = await asyncio.to_thread(_lease_points, primary_db, lease_task_id)
                lease_after_primary = lease_after_row[1] if lease_after_row is not None else ''
                lost_lease_renewal_kept_post_cut = lease_after_primary != lease_before

                # Release the gated end and let the pre-cut delayed work finish on the old primary.
                tier2_env.write_gate(run_id, 'l46_go')
                end_detail = await wait_task_detail(app, lost_end_ref, timeout_s=TASK_TIMEOUT_S)
                if end_detail.task_row.status != 'COMPLETED':
                    raise RuntimeError('gated lost-end task did not complete on old primary')
                marker_detail_old = await wait_task_detail(app, marker_ref, timeout_s=TASK_TIMEOUT_S)
                if marker_detail_old.task_row.status != 'COMPLETED':
                    raise RuntimeError('marker task did not complete on old primary')
                wf_old_read, wf_old_detail = await wait_workflow_handle_detail(
                    app, lost_progress_wf_ref, timeout_s=WORKFLOW_TIMEOUT_S,
                )
                if wf_old_detail.run.status != 'COMPLETED':
                    raise RuntimeError('lost-progress workflow did not complete on old primary')

                # Fence the old primary by stopping local workers, then SIGKILL and promote the async standby.
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'reaper')
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'worker')
                await asyncio.to_thread(
                    tier2_env.docker.kill,
                    'pg-primary',
                    signal_name='SIGKILL',
                    allow_not_running=False,
                )
                primary_killed = True
                exited = await asyncio.to_thread(
                    tier2_env.docker.wait_exit, 'pg-primary', timeout_s=PRIMARY_KILL_WAIT_S,
                )
                if exited is None or exited.running:
                    raise RuntimeError('pg-primary did not stop')
                promoted_ok, new_timeline = await asyncio.to_thread(
                    promote_standby, standby_db, wait_seconds=PROMOTE_WAIT_S,
                )
                post_in_recovery, post_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline, standby_db,
                )
                if not (promoted_ok and not post_in_recovery and new_timeline > 0 and post_timeline > 0):
                    raise RuntimeError('async standby promotion failed')
                tier2_env.active_direct_db_url = standby_db
                repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies, CLIENT_PROXIES, upstream=STANDBY_UPSTREAM, enabled=True,
                )
                if not repointed:
                    raise RuntimeError('repoint proxies to promoted async standby failed')

                # Before replay: baseline survives; lost transactions absent/rolled back.
                base_detail_after = await wait_task_detail(app, baseline_echo_ref, timeout_s=TASK_TIMEOUT_S)
                baseline_echo_preserved = base_detail_after.task_row.status == 'COMPLETED'
                keyed_replay_after = await app.send_keyed(
                    fault_echo, {'label': baseline_echo_label},
                    key=perennial.Once(baseline_key, keep=timedelta(seconds=120)),
                )
                baseline_keyed_replay_preserved = (
                    isinstance(keyed_replay_after, perennial.AlreadySent)
                    and db_uuid_of(keyed_replay_after.run) == baseline_keyed_id
                )
                base_wf_after = await read_workflow_detail(app, baseline_wf_ref)
                baseline_workflow_preserved = base_wf_after is not None and base_wf_after.run.status == 'COMPLETED'
                if baseline_cancel_ref is not None:
                    base_cancel_detail = await read_task_detail(app, baseline_cancel_ref)
                    baseline_cancel_preserved = (
                        base_cancel_detail is not None and base_cancel_detail.task_row.status == 'CANCELLED'
                    )
                standby_feed_events_before_replay = await asyncio.to_thread(_feed_count, standby_db)
                lost_plain_send_absent = await read_task_detail(app, lost_plain_ref) is None
                lost_keyed_send_absent = await read_task_detail(app, lost_keyed_ref) is None
                lost_workflow_start_absent = await read_workflow_detail(app, lost_wf_ref) is None
                cancel_detail_standby = await read_task_detail(app, cancel_ref)
                lost_cancel_commit_lost = (
                    cancel_detail_standby is not None
                    and cancel_detail_standby.task_row.status == 'PENDING'
                )
                lease_standby_row = await asyncio.to_thread(_lease_points, standby_db, lease_task_id)
                lost_lease_renewal_reverted = (
                    lease_standby_row is not None and lease_standby_row[1] == lease_before
                )
                marker_detail_standby = await read_task_detail(app, marker_ref)
                lost_claim_task_pending_on_standby = (
                    marker_detail_standby is not None
                    and marker_detail_standby.task_row.status == 'PENDING'
                )
                lost_claim_body_runs = await asyncio.to_thread(_marker_lines, tier2_env.shared_dir, run_id)
                end_detail_standby = await read_task_detail(app, lost_end_ref)
                lost_end_running_on_standby = (
                    end_detail_standby is not None
                    and end_detail_standby.task_row.status == 'RUNNING'
                    and len(end_detail_standby.attempts) == 1
                    and (await asyncio.to_thread(_task_end_row, standby_db, str(lost_end_sent.ok_value.task_id))) is None
                )
                progress_detail_standby = await read_workflow_detail(app, lost_progress_wf_ref)
                progress_pending_before_replay = (
                    progress_detail_standby is not None
                    and progress_detail_standby.run.status != 'COMPLETED'
                )

                # Start fresh workers on the promoted async standby and observe replay/commands.
                await tier2_env.start_worker_ready()
                await tier2_env.start_reaper_ready()
                lost_keyed_repeat = await app.send_keyed(
                    fault_echo, {'label': lost_keyed_label},
                    key=perennial.Once(lost_key, keep=timedelta(seconds=120)),
                )
                if isinstance(lost_keyed_repeat, (perennial.Sent, perennial.AlreadySent)):
                    new_keyed_ref = lost_keyed_repeat.run
                    new_keyed_id = db_uuid_of(lost_keyed_repeat.run)
                    expected_task_ids.append(new_keyed_id)
                    lost_keyed_send_repeat_new_run = new_keyed_id != lost_keyed_id
                    await wait_task_detail(app, new_keyed_ref, timeout_s=TASK_TIMEOUT_S)
                lost_wf_repeat = await app.start_keyed(
                    fault_l4_diamond,
                    L4DiamondInput(wf_label='l46_lost_start_repeat', sleep_ms=10),
                    key=perennial.Once(lost_wf_key, keep=timedelta(seconds=120)),
                )
                if isinstance(lost_wf_repeat, (perennial.Started, perennial.AlreadyStarted)):
                    new_wf_ref = lost_wf_repeat.run
                    new_wf_id = db_uuid_of(lost_wf_repeat.run)
                    expected_workflow_ids.append(new_wf_id)
                    lost_workflow_start_repeat_new_run = new_wf_id != lost_wf_id
                    await wait_workflow_handle_detail(app, new_wf_ref, timeout_s=WORKFLOW_TIMEOUT_S)
                lost_cancel_applied_after_failover = await _cancel_task(cancel_ref)
                if lost_cancel_applied_after_failover:
                    await wait_task_detail(app, cancel_ref, timeout_s=TASK_TIMEOUT_S)

                marker_after = await wait_task_detail(app, marker_ref, timeout_s=TASK_TIMEOUT_S)
                lost_claim_body_runs = await asyncio.to_thread(_marker_lines, tier2_env.shared_dir, run_id)
                if marker_after.task_row.status != 'COMPLETED':
                    raise RuntimeError('lost-claim marker task did not complete on standby')
                wf_progress_read, wf_progress_detail = await wait_workflow_handle_detail(
                    app, lost_progress_wf_ref, timeout_s=WORKFLOW_TIMEOUT_S,
                )
                lost_progress_workflow_replayed_completed = (
                    progress_pending_before_replay and wf_progress_detail.run.status == 'COMPLETED'
                )

                recovery_deadline = time.monotonic() + lost_attempt_end_wait_s(timing)
                while time.monotonic() < recovery_deadline:
                    end_after = await read_task_detail(app, lost_end_ref)
                    if end_after is not None and end_after.task_row.status == 'FAILED':
                        end_row = await asyncio.to_thread(
                            _task_end_row, standby_db, str(lost_end_sent.ok_value.task_id),
                        )
                        if end_row is not None and end_row[2] in ('ATTEMPT_LOST_WITH_WORKER', 'WORKER_CRASHED'):
                            lost_end_recovered_worker_crashed = True
                            break
                    await asyncio.sleep(POLL_S)

                # Clean the synthetic lease row back to waiting and cancel it; finish with a follow-up echo.
                with psycopg.connect(standby_db, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            'SELECT perennial.perennial_release_attempt(%s::uuid, %s, 424242, NULL::interval)',
                            (lease_task_id, lease_worker_id),
                        )
                if await _cancel_task(lease_ref):
                    await wait_task_detail(app, lease_ref, timeout_s=TASK_TIMEOUT_S)
                follow_label = f'{run_id}_follow'
                follow_sent = await send_task(fault_echo, label=follow_label)
                if is_ok(follow_sent):
                    expected_task_ids.append(str(follow_sent.ok_value.task_id))
                    follow_detail = await wait_task_detail(app, follow_sent.ok_value.ref, timeout_s=TASK_TIMEOUT_S)
                    follow_read = await follow_sent.ok_value.get_async(wait_ms=1_000)
                    followup_completed_exact = (
                        follow_detail.task_row.status == 'COMPLETED'
                        and is_ok(follow_read)
                        and isinstance(follow_read.ok_value, Succeeded)
                        and follow_read.ok_value.value == follow_label
                    )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'fault: {type(exc).__name__}: {exc}'
    finally:
        try:
            tier2_env.write_gate(run_id, 'l46_go')
        except OSError as exc:
            cleanup_errors.append(f'write gate: {type(exc).__name__}: {exc}')

    obs = L46Observation(
        async_replication_ready=async_replication_ready,
        baseline_replicated=baseline_replicated,
        baseline_echo_preserved=baseline_echo_preserved,
        baseline_keyed_replay_preserved=baseline_keyed_replay_preserved,
        baseline_workflow_preserved=baseline_workflow_preserved,
        baseline_cancel_preserved=baseline_cancel_preserved,
        baseline_feed_events=baseline_feed_events,
        standby_feed_events_before_replay=standby_feed_events_before_replay,
        replication_cut=replication_cut,
        lost_plain_send_absent=lost_plain_send_absent,
        lost_keyed_send_absent=lost_keyed_send_absent,
        lost_keyed_send_repeat_new_run=lost_keyed_send_repeat_new_run,
        lost_workflow_start_absent=lost_workflow_start_absent,
        lost_workflow_start_repeat_new_run=lost_workflow_start_repeat_new_run,
        lost_cancel_commit_lost=lost_cancel_commit_lost,
        lost_cancel_applied_after_failover=lost_cancel_applied_after_failover,
        lost_lease_renewal_kept_post_cut=lost_lease_renewal_kept_post_cut,
        lost_lease_renewal_reverted=lost_lease_renewal_reverted,
        lost_claim_task_pending_on_standby=lost_claim_task_pending_on_standby,
        lost_claim_body_runs=lost_claim_body_runs,
        lost_end_running_on_standby=lost_end_running_on_standby,
        lost_end_recovered_worker_crashed=lost_end_recovered_worker_crashed,
        lost_progress_workflow_replayed_completed=lost_progress_workflow_replayed_completed,
        followup_completed_exact=followup_completed_exact,
        setup_failed=setup_error is not None,
        post_fault_error=None if setup_error is not None else (setup_error or post_fault_error),
    )
    dec = decide_l46_async_failover_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    record = RowRecord(
        row='L46',
        fault='Asynchronous standby failover negative control with replication cut',
        invariant='Lost async/sync commits and effects match the documented async-failover table',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL primary with asynchronous standby and Toxiproxy replication cut',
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
            'primary_killed': primary_killed,
            'baseline_feed_events': baseline_feed_events,
            'standby_feed_events': standby_feed_events_before_replay,
        },
    )

    try:
        if setup_error is not None:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='L46',
                expected_task_ids=expected_task_ids,
                expected_workflow_ids=expected_workflow_ids,
                extra_violations=cleanup_errors,
            )
    finally:
        teardown_errs: list[str] = []
        for svc in ('worker', 'reaper', 'scheduler-l19', 'worker-l12'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errs.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        if teardown_errs:
            tier2_env.teardown_errors.extend(teardown_errs)
            pytest.fail(f'L46 cleanup failed: {teardown_errs}')
