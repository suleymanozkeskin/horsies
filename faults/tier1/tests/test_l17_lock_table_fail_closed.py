"""Tier 1 Row L17: ``LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`` — CALIBRATED.

Holds an ``ACCESS EXCLUSIVE`` lock on ``horsies_tasks`` past the worker's
fail-closed window (``running_stale_threshold_ms / 2``) while a task is running.

Calibrates audit §6.1 L17:
- Do runner heartbeats block on the table lock (``INSERT_RUNNER_HEARTBEATS_SQL``
  joins ``horsies_tasks``)?
- Does ``worker`` fail closed with exit code 77 (``RUNNER_HEARTBEAT_LOST_EXIT_CODE``),
  and how long after lock acquisition?
- Once the lock is released, does ``reaper`` recover the task as
  ``WORKER_CRASHED`` and execute attempt 2 to ``COMPLETED`` cleanly?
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

    fault_env.wait_marker(run_id, 'attempt_1_started.json', timeout_s=30.0)

    # Acquire ACCESS EXCLUSIVE lock on horsies_tasks and hold past fail_closed_window.
    lock_wait_s = fault_env.timing.fail_closed_window_s + 15.0
    lock_conn = psycopg.connect(
        fault_env.direct_db_url,
        autocommit=False,
    )
    exit_state = None
    t_lock = time.monotonic()
    t_exit: float | None = None
    try:
        with lock_conn.cursor() as cur:
            cur.execute('LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE')
        t_lock = time.monotonic()
        exit_state = fault_env.docker.wait_exit('worker', timeout_s=lock_wait_s)
        if exit_state is not None:
            t_exit = time.monotonic()
    finally:
        try:
            lock_conn.rollback()
        finally:
            lock_conn.close()
    t_unlock = time.monotonic()

    # Bring up reaper (or restart worker if still running) to recover the task.
    fault_env.start_reaper_ready()
    wait_bound_s = max(95.0, fault_env.timing.running_stale_s + 45.0)
    [row] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id],
        timeout_s=wait_bound_s,
    )
    t_recovered = time.monotonic()

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    worker_exit_code = exit_state.exit_code if exit_state is not None else None
    time_to_exit_s = round(t_exit - t_lock, 2) if t_exit is not None else None
    worker_crashed_attempts = sum(
        1
        for a in row.attempts
        if a['outcome'] == 'WORKER_FAILURE' or a['error_code'] == 'WORKER_CRASHED'
    )

    fail_closed_77 = worker_exit_code == 77
    recovered_ok = row.status == 'COMPLETED' and [a['attempt'] for a in row.attempts] == [1, 2]

    if fail_closed_77 and recovered_ok:
        verdict: Verdict = 'GREEN'
    elif recovered_ok:
        verdict = 'AMBER'
    else:
        verdict = 'RED'

    summary = (
        f'worker_exit={worker_exit_code} in {time_to_exit_s}s '
        f'(fail_closed_window={fault_env.timing.fail_closed_window_s}s, '
        f'lock_held={round(t_unlock - t_lock, 2)}s); '
        f'worker_crashed_attempts={worker_crashed_attempts}; '
        f'recovered={row.status} in {round(t_recovered - t_unlock, 2)}s after unlock'
    )
    record = RowRecord(
        row='L17',
        fault='LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE held past fail-closed window',
        invariant='Runner beats block on table lock; worker fails closed with exit 77; reaper recovers cleanly',
        clients='Python',
        precondition='fail_stale_running=True',
        verdict=verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_id': task_id,
            'worker_exited_during_lock': exit_state is not None,
            'worker_exit_code': worker_exit_code,
            'time_to_exit_s': time_to_exit_s,
            'lock_held_s': round(t_unlock - t_lock, 2),
            'worker_crashed_attempts': worker_crashed_attempts,
            'status': row.status,
            'attempts': [a['attempt'] for a in row.attempts],
            'recovery_after_unlock_s': round(t_recovered - t_unlock, 2),
            'fenced_commits': [c['attempt'] for c in ext['committed']],
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[task_id])
