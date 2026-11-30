"""Tier 1 Row L17: ``LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`` — CALIBRATED.

Holds an ``ACCESS EXCLUSIVE`` lock on ``horsies_tasks`` past the worker's
fail-closed window (``running_stale_threshold_ms / 2``) while a task is running
and ticking every 200 ms.

Calibrates audit §6.1 L17:
- Runner heartbeats block on the table lock (``INSERT_RUNNER_HEARTBEATS_SQL``
  joins ``horsies_tasks``).
- Exact elapsed time until the watchdog kills the running child
  (``last_tick_1 - t_lock`` vs ``fail_closed_window_s``).
- Whether the parent process exits immediately with code 77 during the lock or
  blocks on ``finish_failed_attempt`` (up to ``FAIL_CLOSED_EXIT_GRACE = 120 s``)
  and exits with code 1 (``RUNNER_HEARTBEAT_LOST``) upon unlock.
- Count of ``WORKER_CRASHED`` attempts and clean recovery to ``COMPLETED``
  after unlock.
"""

from __future__ import annotations

import time

import psycopg
import pytest

from horsies import is_ok

from faults.tier1.app.instance import fault_l17_locked
from faults.tier1.harness.db import fetch_external_write_summary, wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv


@pytest.mark.fault_row('L17')
@pytest.mark.asyncio(loop_scope='session')
async def test_l17_lock_table_fail_closed(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l17')
    await fault_env.start_worker_ready()

    attempt1_max_s = max(120.0, fault_env.timing.running_stale_s + 60.0)
    sent = await fault_l17_locked.send_async(
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    fault_env.wait_jsonl_count(run_id, 'ticks_attempt_1.jsonl', min_count=3, timeout_s=30.0)

    # Acquire ACCESS EXCLUSIVE lock on horsies_tasks and hold past fail_closed_window.
    lock_hold_s = fault_env.timing.fail_closed_window_s + 6.0
    lock_conn = psycopg.connect(
        fault_env.direct_db_url,
        autocommit=False,
    )
    exit_during_lock = None
    t_lock_wall = time.time()
    t_lock = time.monotonic()
    t_exit_during: float | None = None
    try:
        with lock_conn.cursor() as cur:
            cur.execute('LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE')
        t_lock_wall = time.time()
        t_lock = time.monotonic()
        exit_during_lock = fault_env.docker.wait_exit('worker', timeout_s=lock_hold_s)
        if exit_during_lock is not None:
            t_exit_during = time.monotonic()
    finally:
        try:
            lock_conn.rollback()
        finally:
            lock_conn.close()
    t_unlock = time.monotonic()

    # After unlock, observe whether worker finishes its fail-closed stop and its exit code.
    exit_after_unlock = (
        exit_during_lock
        if exit_during_lock is not None
        else fault_env.docker.wait_exit('worker', timeout_s=10.0)
    )
    t_exit_after = time.monotonic()

    worker_logs = fault_env.docker.logs('worker', tail=120)
    child_killed_logged = 'killed a child that held tasks' in worker_logs

    # Bring up reaper to complete the retry attempt.
    fault_env.start_reaper_ready()
    wait_bound_s = max(95.0, fault_env.timing.running_stale_s + 45.0)
    [row] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id],
        timeout_s=wait_bound_s,
    )
    t_recovered = time.monotonic()

    ticks_1 = fault_env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    last_tick_1 = max((float(t['ts_wall']) for t in ticks_1), default=0.0)
    child_stopped_after_lock_s = round(last_tick_1 - t_lock_wall, 2) if ticks_1 else None

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    worker_exit_code = exit_after_unlock.exit_code if exit_after_unlock is not None else None
    worker_exited_during_lock = exit_during_lock is not None
    exit_after_unlock_s = (
        round(t_exit_after - t_unlock, 2)
        if (not worker_exited_during_lock and exit_after_unlock is not None)
        else None
    )
    worker_crashed_attempts = sum(
        1
        for a in row.attempts
        if a['outcome'] == 'WORKER_FAILURE' or a['error_code'] == 'WORKER_CRASHED'
    )

    recovered_ok = row.status == 'COMPLETED' and [a['attempt'] for a in row.attempts] == [1, 2]
    if worker_exited_during_lock and worker_exit_code == 77 and recovered_ok:
        verdict: Verdict = 'GREEN'
    elif child_killed_logged and recovered_ok and worker_crashed_attempts >= 1:
        verdict = 'AMBER'
    else:
        verdict = 'RED'

    summary = (
        f'child killed at +{child_stopped_after_lock_s}s during lock '
        f'(fail_closed_window={fault_env.timing.fail_closed_window_s}s, '
        f'lock_held={round(t_unlock - t_lock, 2)}s, logged={child_killed_logged}); '
        f'parent_exited_during_lock={worker_exited_during_lock} '
        f'(blocks on finish_failed_attempt until unlock/120s grace; '
        f'exit_code={worker_exit_code} +{exit_after_unlock_s}s after unlock); '
        f'worker_crashed_attempts={worker_crashed_attempts}; '
        f'recovered={row.status} in {round(t_recovered - t_unlock, 2)}s after unlock'
    )
    record = RowRecord(
        row='L17',
        fault='LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE held past fail-closed window',
        invariant='Runner beats block on table lock; child killed at fail-closed window; reaper recovers cleanly',
        clients='Python',
        precondition='fail_stale_running=True',
        verdict=verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_id': task_id,
            'child_killed_logged': child_killed_logged,
            'child_stopped_after_lock_s': child_stopped_after_lock_s,
            'worker_exited_during_lock': worker_exited_during_lock,
            'worker_exit_code': worker_exit_code,
            'time_to_exit_during_lock_s': (
                round(t_exit_during - t_lock, 2) if t_exit_during is not None else None
            ),
            'exit_after_unlock_s': exit_after_unlock_s,
            'lock_held_s': round(t_unlock - t_lock, 2),
            'worker_crashed_attempts': worker_crashed_attempts,
            'status': row.status,
            'attempts': [a['attempt'] for a in row.attempts],
            'recovery_after_unlock_s': round(t_recovered - t_unlock, 2),
            'fenced_commits': [c['attempt'] for c in ext['committed']],
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[task_id])
