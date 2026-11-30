"""Tier 1 Row L7: Network blackhole (Toxiproxy ``timeout=0``) between worker and DB — CALIBRATED.

Cuts the worker's path to PostgreSQL silently via Toxiproxy ``timeout=0``
(unprivileged, zero ``iptables`` / ``NET_ADMIN``) while attempt 1 is running
and writing timestamped ticks every 200 ms.

Calibrates:
- Exact elapsed time until the OS-thread heartbeat watchdog kills the running
  child (``last_tick_1 - t_blackhole`` vs ``fail_closed_window_s``).
- Exact elapsed time until ``reaper`` recovers and finishes attempt 2
  (``time_to_recovery_s``) and inter-attempt gap (zero concurrent overlap).
- Whether the worker parent process itself exits during the blackhole or blocks
  in shutdown drain (up to ``FAIL_CLOSED_EXIT_GRACE = 120 s`` before exit 77),
  and its exit code once connectivity restores (Python CLI maps clean
  ``RUNNER_HEARTBEAT_LOST`` stop to exit code 1).
- Documents the ``LIVENESS_REGAIN_BOUND`` (60 s) / ``OWNER_GONE_SPAN`` (75 s)
  compiled constant gap in ``fast`` profile.
"""

from __future__ import annotations

import time

import pytest

from horsies import is_ok

from faults.tier1.app.config import LIVENESS_REGAIN_BOUND_S, OWNER_GONE_SPAN_S
from faults.tier1.app.instance import fault_l7_blackhole
from faults.tier1.harness.db import fetch_external_write_summary, wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv


@pytest.mark.fault_row('L7')
@pytest.mark.asyncio(loop_scope='session')
async def test_l07_network_blackhole(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l7')
    await fault_env.start_worker_ready()

    attempt1_max_s = max(120.0, fault_env.timing.running_stale_s + 60.0)
    sent = await fault_l7_blackhole.send_async(
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    # Confirm attempt 1 is actively ticking on worker before starting reaper.
    fault_env.wait_jsonl_count(run_id, 'ticks_attempt_1.jsonl', min_count=3, timeout_s=30.0)
    fault_env.start_reaper_ready()

    # Inject unprivileged Toxiproxy timeout=0 blackhole on both directions.
    t_blackhole_wall = time.time()
    t_blackhole = time.monotonic()
    fault_env.toxiproxy.add_blackhole('worker-pg', prefix='l7')

    # Wait for reaper to recover and finish attempt 2 while worker remains blackholed.
    recovery_wait_s = max(
        110.0,
        fault_env.timing.running_stale_s + OWNER_GONE_SPAN_S + 30.0,
    )
    [row] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id],
        timeout_s=recovery_wait_s,
    )
    t_recovered = time.monotonic()

    # Check whether the worker parent exited on its own during the blackhole.
    state_during_blackhole = fault_env.docker.inspect('worker')
    worker_exited_during_blackhole = not state_during_blackhole.running
    worker_logs_during = fault_env.docker.logs('worker', tail=120)
    child_killed_logged = 'killed a child that held tasks' in worker_logs_during

    # Clear blackhole and observe whether worker exits cleanly now (exit 1 / 77 / 79).
    t_clear = time.monotonic()
    fault_env.toxiproxy.clear_toxics('worker-pg')
    post_clear_exit = (
        state_during_blackhole
        if worker_exited_during_blackhole
        else fault_env.docker.wait_exit('worker', timeout_s=20.0)
    )
    t_exit_after_clear = time.monotonic()

    ticks_1 = fault_env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    ticks_2 = fault_env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')
    last_tick_1 = max((float(t['ts_wall']) for t in ticks_1), default=0.0)
    first_tick_2 = min((float(t['ts_wall']) for t in ticks_2), default=0.0)
    child_stopped_after_blackhole_s = (
        round(last_tick_1 - t_blackhole_wall, 2) if ticks_1 else None
    )
    attempt_gap_s = round(first_tick_2 - last_tick_1, 3) if (ticks_1 and ticks_2) else None
    zero_overlap = attempt_gap_s is not None and attempt_gap_s > 0.0

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    exit_code_final = post_clear_exit.exit_code if post_clear_exit is not None else None
    time_to_recovery_s = round(t_recovered - t_blackhole, 2)
    exit_after_clear_s = (
        round(t_exit_after_clear - t_clear, 2)
        if (not worker_exited_during_blackhole and post_clear_exit is not None)
        else None
    )

    recovered_ok = row.status == 'COMPLETED' and [a['attempt'] for a in row.attempts] == [1, 2]
    # Child is killed immediately at fail_closed_window (zero overlap), while the parent
    # stays in shutdown drain for up to FAIL_CLOSED_EXIT_GRACE (120s) under blackhole
    # and exits 1 (RUNNER_HEARTBEAT_LOST) if connectivity returns before 120s.
    if worker_exited_during_blackhole and exit_code_final in (77, 79) and recovered_ok and zero_overlap:
        verdict: Verdict = 'GREEN'
    elif child_killed_logged and recovered_ok and zero_overlap:
        verdict = 'AMBER'
    else:
        verdict = 'RED'

    summary = (
        f'child killed at +{child_stopped_after_blackhole_s}s '
        f'(fail_closed_window={fault_env.timing.fail_closed_window_s}s, logged={child_killed_logged}); '
        f'recovered={row.status} in {time_to_recovery_s}s with attempt_gap={attempt_gap_s}s '
        f'(zero_overlap={zero_overlap}); '
        f'parent_exited_during_blackhole={worker_exited_during_blackhole} '
        f'(blocks in shutdown drain up to FAIL_CLOSED_EXIT_GRACE=120s; '
        f'exit_code={exit_code_final} +{exit_after_clear_s}s after clear; '
        f'LIVENESS_REGAIN_BOUND={LIVENESS_REGAIN_BOUND_S}s const)'
    )
    record = RowRecord(
        row='L7',
        fault='Network blackhole (Toxiproxy timeout=0) between worker and DB',
        invariant='Worker fails closed before peer starts attempt 2; zero concurrent overlap',
        clients='Python',
        precondition=(
            'fail_stale_running=True; LIVENESS_REGAIN_BOUND=60s / OWNER_GONE_SPAN=75s '
            'are compiled consts (not shortened by fast profile)'
        ),
        verdict=verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_id': task_id,
            'child_killed_logged': child_killed_logged,
            'child_stopped_after_blackhole_s': child_stopped_after_blackhole_s,
            'worker_exited_during_blackhole': worker_exited_during_blackhole,
            'worker_exit_code': exit_code_final,
            'exit_after_clear_s': exit_after_clear_s,
            'time_to_recovery_s': time_to_recovery_s,
            'status': row.status,
            'attempts': [a['attempt'] for a in row.attempts],
            'ticks_1_count': len(ticks_1),
            'ticks_2_count': len(ticks_2),
            'attempt_gap_s': attempt_gap_s,
            'zero_overlap': zero_overlap,
            'fenced_commits': [c['attempt'] for c in ext['committed']],
            'liveness_regain_bound_const_s': LIVENESS_REGAIN_BOUND_S,
            'owner_gone_span_const_s': OWNER_GONE_SPAN_S,
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[task_id])
