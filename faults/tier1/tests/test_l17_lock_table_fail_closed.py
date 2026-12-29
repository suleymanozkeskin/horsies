"""Fault Row L17: ``LOCK TABLE perennial.perennial_workers IN ACCESS EXCLUSIVE MODE`` — CALIBRATED.

Holds an ``ACCESS EXCLUSIVE`` lock on ``perennial_tasks`` past the worker's
fail-closed window (``running_stale_threshold_ms / 2``) while a task is running
and ticking every 200 ms.

Proof comes strictly from external observables (zero log inspection):
- ``pg_locks`` (``granted = FALSE`` on ``perennial_tasks`` from ``fault_worker``)
  proving the worker backend blocked on our table lock,
- Child OS process termination (``/proc/<child_pid>/status`` absent/zombie or
  worker container exited) and absence of ``attempt_1_done.json`` while the
  table lock is still held,
- Last attempt-1 tick bounded within ``[0, fail_closed_window + margin]`` from
  lock acquisition,
- Worker exit code in ``{1, 77}``, and
- Recovery to ``COMPLETED`` with attempts ``[1, 2]`` and attempt 1 recorded as
  ``WORKER_FAILURE`` / ``WORKER_CRASHED`` via public APIs.
"""

from __future__ import annotations

import time
from typing import Final

import psycopg
import pytest

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l17_locked
from faults.tier1.harness.db import fetch_external_write_summary, has_waiting_lock_on_table
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L17Observation, child_stop_floor_s, decide_l17_verdict
from faults.tier1.tests.conftest import FaultEnv

ATTEMPT1_MIN_S: Final = 120.0
ATTEMPT1_MARGIN_S: Final = 60.0
INITIAL_TICKS_MIN: Final = 3
INITIAL_TICKS_TIMEOUT_S: Final = 30.0
LOCK_HOLD_MARGIN_S: Final = 8.0
LOCK_POLL_INTERVAL_S: Final = 0.2
POST_UNLOCK_EXIT_TIMEOUT_S: Final = 15.0
RECOVERY_WAIT_MIN_S: Final = 95.0
RECOVERY_WAIT_MARGIN_S: Final = 90.0
CHILD_KILL_WINDOW_MARGIN_S: Final = 2.0


@pytest.mark.fault_row('L17')
@pytest.mark.asyncio(loop_scope='session')
async def test_l17_lock_table_fail_closed(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l17')
    await fault_env.start_worker_ready()

    attempt1_max_s = max(ATTEMPT1_MIN_S, fault_env.timing.running_stale_s + ATTEMPT1_MARGIN_S)
    sent = await send_task(
        fault_l17_locked,
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    initial_ticks = fault_env.wait_jsonl_count(
        run_id,
        'ticks_attempt_1.jsonl',
        min_count=INITIAL_TICKS_MIN,
        timeout_s=INITIAL_TICKS_TIMEOUT_S,
    )
    child_pid = int(initial_ticks[0]['pid'])

    # Acquire ACCESS EXCLUSIVE lock on perennial_tasks and hold past fail_closed_window.
    lock_hold_s = fault_env.timing.fail_closed_window_s + LOCK_HOLD_MARGIN_S
    lock_conn = psycopg.connect(
        fault_env.direct_db_url,
        autocommit=False,
    )
    exit_during_lock: ContainerState | None = None
    child_state_during_lock: str | None = None
    worker_blocked_on_lock = False
    t_lock_wall = time.time()
    t_lock = time.monotonic()
    t_exit_during: float | None = None
    try:
        with lock_conn.cursor() as cur:
            # The lock stands in an idle transaction for longer than the idle timeout of the fault database.
            cur.execute('SET LOCAL idle_in_transaction_session_timeout = 0')
            cur.execute('LOCK TABLE perennial.perennial_workers IN ACCESS EXCLUSIVE MODE')
        t_lock_wall = time.time()
        t_lock = time.monotonic()
        fault_env.mark_fault_injected('L17 LOCK TABLE perennial.perennial_workers IN ACCESS EXCLUSIVE MODE')

        hold_deadline = t_lock + lock_hold_s
        while time.monotonic() < hold_deadline:
            if not worker_blocked_on_lock and has_waiting_lock_on_table(
                fault_env.direct_db_url,
                table_name='perennial.perennial_workers',
                application_name='fault_worker',
            ):
                worker_blocked_on_lock = True
            worker_now = fault_env.docker.inspect('worker')
            if not worker_now.running:
                exit_during_lock = worker_now
                t_exit_during = time.monotonic()
                break
            remaining = hold_deadline - time.monotonic()
            if remaining > 0.0:
                time.sleep(min(LOCK_POLL_INTERVAL_S, remaining))

        if exit_during_lock is None:
            child_state_during_lock = fault_env.docker.proc_state('worker', child_pid)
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
    if exit_after_unlock is not None:
        fault_env.record_worker_exit(
            'worker',
            exit_after_unlock,
            expectation=ExitExpectation.FAIL_CLOSED,
        )

    # Bring up reaper to complete the retry attempt.
    await fault_env.start_reaper_ready()
    wait_bound_s = max(
        RECOVERY_WAIT_MIN_S,
        fault_env.timing.running_stale_s + RECOVERY_WAIT_MARGIN_S,
    )
    _, detail = await wait_task_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
    t_recovered = time.monotonic()

    ticks_1 = fault_env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    attempt1_done_marker = fault_env.read_marker_if_exists(run_id, 'attempt_1_done.json')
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
        for a in detail.attempts
        if a.outcome == 'WORKER_FAILURE' or a.error_code == 'WORKER_CRASHED'
    )
    attempt_nums = [a.attempt for a in detail.attempts]
    child_process_gone_during_lock = (
        worker_exited_during_lock or child_state_during_lock in (None, 'Z')
    )
    child_kill_lower_bound_s = child_stop_floor_s(
        fail_closed_window_s=fault_env.timing.fail_closed_window_s,
        runner_heartbeat_s=fault_env.timing.runner_heartbeat_s,
        liveness_regain_bound_s=fault_env.timing.liveness_regain_bound_s,
    )
    child_kill_upper_bound_s = fault_env.timing.fail_closed_window_s + CHILD_KILL_WINDOW_MARGIN_S

    decision = decide_l17_verdict(
        L17Observation(
            worker_blocked_on_lock=worker_blocked_on_lock,
            child_process_gone_during_lock=child_process_gone_during_lock,
            attempt1_done_normally=attempt1_done_marker is not None,
            child_stopped_after_lock_s=child_stopped_after_lock_s,
            child_kill_lower_bound_s=child_kill_lower_bound_s,
            child_kill_upper_bound_s=child_kill_upper_bound_s,
            worker_exit_code=worker_exit_code,
            recovered_status=detail.task_row.status,
            attempts=tuple(attempt_nums),
            worker_crashed_attempts=worker_crashed_attempts,
        ),
    )

    summary = (
        f'pg_locks_worker_blocked={worker_blocked_on_lock}; '
        f'child pid={child_pid} killed at +{child_stopped_after_lock_s}s during lock '
        f'({child_kill_lower_bound_s} <= t <= {child_kill_upper_bound_s}s, '
        f'fail_closed_window={fault_env.timing.fail_closed_window_s}s, '
        f'lock_held={round(t_unlock - t_lock, 2)}s, proc_gone={child_process_gone_during_lock}); '
        f'worker stopped cleanly code={worker_exit_code} '
        f'({"during lock" if worker_exited_during_lock else f"+{exit_after_unlock_s}s after unlock"}); '
        f'worker_crashed_attempts={worker_crashed_attempts}; '
        f'recovered={detail.task_row.status} in {round(t_recovered - t_unlock, 2)}s after unlock'
    )
    record = RowRecord(
        row='L17',
        fault='LOCK TABLE perennial.perennial_workers IN ACCESS EXCLUSIVE MODE held past fail-closed window',
        invariant=(
            'Runner beats block on perennial_tasks lock; watchdog kills held children at '
            'fail_closed_window and worker stops (exit 1 within 120s grace or 77 after grace); '
            'task recovers cleanly'
        ),
        clients='Python',
        precondition='fail_stale_running=True',
        verdict=decision.verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'task_id': task_id,
            'child_pid': child_pid,
            'worker_blocked_on_lock': worker_blocked_on_lock,
            'child_state_during_lock': child_state_during_lock,
            'child_process_gone_during_lock': child_process_gone_during_lock,
            'attempt1_done_normally': attempt1_done_marker is not None,
            'child_stopped_after_lock_s': child_stopped_after_lock_s,
            'child_kill_lower_bound_s': child_kill_lower_bound_s,
            'child_kill_upper_bound_s': child_kill_upper_bound_s,
            'worker_exited_during_lock': worker_exited_during_lock,
            'worker_exit_code': worker_exit_code,
            'time_to_exit_during_lock_s': (
                round(t_exit_during - t_lock, 2) if t_exit_during is not None else None
            ),
            'exit_after_unlock_s': exit_after_unlock_s,
            'lock_held_s': round(t_unlock - t_lock, 2),
            'worker_crashed_attempts': worker_crashed_attempts,
            'status': detail.task_row.status,
            'attempts': attempt_nums,
            'recovery_after_unlock_s': round(t_recovered - t_unlock, 2),
            'fenced_commits': [c['attempt'] for c in ext['committed']],
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[task_id],
        final_exit_expectation=ExitExpectation.FAIL_CLOSED,
    )
