"""Tier 1 Row L17: ``LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`` — CALIBRATED.

Holds an ``ACCESS EXCLUSIVE`` lock on ``horsies_tasks`` past the worker's
fail-closed window (``running_stale_threshold_ms / 2``) while a task is running
and ticking every 200 ms.

Code-grounded behavior (origin/main ``4cb95b7c8``):
- Runner heartbeats join ``horsies_tasks`` (``core/src/worker/runner_beats.rs:106-123``),
  so the table lock blocks runner beats while leaving the liveness advisory lock
  connection unblocked.
- At ``fail_closed_window = running_stale_threshold_ms / 2``
  (``runner_beats.rs:1185``), the OS-thread watchdog immediately calls
  ``kill_held_children`` (``runner_beats.rs:1213,1265-1286``) sending ``SIGKILL``
  to the running child, requests clean worker stop (``:1214``), and waits up to
  ``FAIL_CLOSED_EXIT_GRACE = 120s`` (``:67,1215``) before force-exiting ``77``
  (``:59,1236``).
- When the lock releases within 120s, the parent commits the failed attempt
  (``WORKER_CRASHED``) and stops cleanly with Python CLI exit code ``1``
  (``RUNNER_HEARTBEAT_LOST``, ``clients/python/horsies/core/worker/core_run.py:252-266``).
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

ATTEMPT1_MIN_S = 120.0
ATTEMPT1_MARGIN_S = 60.0
INITIAL_TICKS_MIN = 3
INITIAL_TICKS_TIMEOUT_S = 30.0
LOCK_HOLD_MARGIN_S = 8.0
POST_UNLOCK_EXIT_TIMEOUT_S = 15.0
RECOVERY_WAIT_MIN_S = 95.0
RECOVERY_WAIT_MARGIN_S = 90.0
CHILD_KILL_WINDOW_MARGIN_S = 2.0


@pytest.mark.fault_row('L17')
@pytest.mark.asyncio(loop_scope='session')
async def test_l17_lock_table_fail_closed(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l17')
    await fault_env.start_worker_ready()

    attempt1_max_s = max(ATTEMPT1_MIN_S, fault_env.timing.running_stale_s + ATTEMPT1_MARGIN_S)
    sent = await fault_l17_locked.send_async(
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    fault_env.wait_jsonl_count(
        run_id,
        'ticks_attempt_1.jsonl',
        min_count=INITIAL_TICKS_MIN,
        timeout_s=INITIAL_TICKS_TIMEOUT_S,
    )

    # Acquire ACCESS EXCLUSIVE lock on horsies_tasks and hold past fail_closed_window.
    lock_hold_s = fault_env.timing.fail_closed_window_s + LOCK_HOLD_MARGIN_S
    t_since = int(time.time()) - 1
    lock_conn = psycopg.connect(
        fault_env.direct_db_url,
        autocommit=False,
    )
    exit_during_lock = None
    t_lock_wall = time.time()
    t_lock = time.monotonic()
    t_exit_during: float | None = None
    try:
        fault_env.mark_fault_injected('L17 LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE')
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

    # After unlock, worker commits failed attempt and finishes fail-closed stop (exit 1 or 77).
    exit_after_unlock = (
        exit_during_lock
        if exit_during_lock is not None
        else fault_env.docker.wait_exit('worker', timeout_s=POST_UNLOCK_EXIT_TIMEOUT_S)
    )
    t_exit_after = time.monotonic()

    worker_logs = fault_env.docker.logs('worker', since=t_since, tail='all')
    child_killed_logged = 'killed a child that held tasks' in worker_logs

    # Bring up reaper to complete the retry attempt.
    fault_env.start_reaper_ready()
    wait_bound_s = max(
        RECOVERY_WAIT_MIN_S,
        fault_env.timing.running_stale_s + RECOVERY_WAIT_MARGIN_S,
    )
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
    # Enforce both lower bound (>= 0.0, proving child was alive when the lock
    # started) and upper bound (<= fail_closed_window + margin).
    child_killed_within_window = (
        child_stopped_after_lock_s is not None
        and 0.0 <= child_stopped_after_lock_s <= fault_env.timing.fail_closed_window_s + CHILD_KILL_WINDOW_MARGIN_S
    )
    worker_stopped_ok = worker_exit_code in (1, 77)

    if (
        child_killed_logged
        and child_killed_within_window
        and worker_stopped_ok
        and recovered_ok
        and worker_crashed_attempts >= 1
    ):
        verdict: Verdict = 'GREEN'
    else:
        verdict = 'RED'

    summary = (
        f'child killed at +{child_stopped_after_lock_s}s during lock '
        f'(0 <= t <= {fault_env.timing.fail_closed_window_s + CHILD_KILL_WINDOW_MARGIN_S}s, '
        f'fail_closed_window={fault_env.timing.fail_closed_window_s}s, '
        f'lock_held={round(t_unlock - t_lock, 2)}s, logged={child_killed_logged}); '
        f'worker stopped cleanly code={worker_exit_code} '
        f'({"during lock" if worker_exited_during_lock else f"+{exit_after_unlock_s}s after unlock"}, '
        f'within FAIL_CLOSED_EXIT_GRACE=120s, runner_beats.rs:67,1215 / core_run.py:264-266); '
        f'worker_crashed_attempts={worker_crashed_attempts}; '
        f'recovered={row.status} in {round(t_recovered - t_unlock, 2)}s after unlock'
    )
    record = RowRecord(
        row='L17',
        fault='LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE held past fail-closed window',
        invariant=(
            'Runner beats block on horsies_tasks lock (runner_beats.rs:106-123); '
            'watchdog kills held children at fail_closed_window '
            '(runner_beats.rs:1185,1213,1265) and worker stops (exit 1 within 120s grace, '
            'core_run.py:264-266, or 77 after grace, runner_beats.rs:59,67,1236); '
            'task recovers cleanly'
        ),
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
            'child_killed_within_window': child_killed_within_window,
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
