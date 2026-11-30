"""Tier 1 Row L7: Network blackhole (Toxiproxy ``timeout=0``) between worker and DB — CALIBRATED.

Cuts the worker's path to PostgreSQL silently via Toxiproxy ``timeout=0``
(unprivileged, zero ``iptables`` / ``NET_ADMIN``) while attempt 1 is running
and writing timestamped ticks every 200 ms.

Calibrates:
- Exact worker fail-closed exit code (77 runner heartbeat vs 79 liveness lock)
  and elapsed time from blackhole start to container exit.
- Whether attempt 1 stopped strictly before attempt 2 started on ``reaper``
  (zero concurrent execution overlap).
- Total recovery latency on ``reaper``.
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
    t_blackhole = time.monotonic()
    fault_env.toxiproxy.add_blackhole('worker-pg', prefix='l7')

    exit_wait_s = max(
        90.0,
        min(fault_env.timing.fail_closed_window_s, LIVENESS_REGAIN_BOUND_S) + 45.0,
    )
    exit_state = fault_env.docker.wait_exit('worker', timeout_s=exit_wait_s)
    t_worker_exit = time.monotonic()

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

    fault_env.toxiproxy.clear_toxics('worker-pg')

    ticks_1 = fault_env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    ticks_2 = fault_env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')
    last_tick_1 = max((float(t['ts_wall']) for t in ticks_1), default=0.0)
    first_tick_2 = min((float(t['ts_wall']) for t in ticks_2), default=0.0)
    attempt_gap_s = round(first_tick_2 - last_tick_1, 3) if (ticks_1 and ticks_2) else None
    zero_overlap = attempt_gap_s is not None and attempt_gap_s > 0.0

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    worker_exit_code = exit_state.exit_code if exit_state is not None else None
    time_to_exit_s = round(t_worker_exit - t_blackhole, 2) if exit_state is not None else None
    time_to_recovery_s = round(t_recovered - t_blackhole, 2)

    fail_closed_ok = worker_exit_code in (77, 79)
    recovered_ok = row.status == 'COMPLETED' and [a['attempt'] for a in row.attempts] == [1, 2]

    if fail_closed_ok and recovered_ok and zero_overlap:
        verdict: Verdict = 'GREEN'
    elif recovered_ok and zero_overlap:
        verdict = 'AMBER'
    else:
        verdict = 'RED'

    summary = (
        f'worker_exit={worker_exit_code} in {time_to_exit_s}s '
        f'(fail_closed_window={fault_env.timing.fail_closed_window_s}s, '
        f'LIVENESS_REGAIN_BOUND={LIVENESS_REGAIN_BOUND_S}s const); '
        f'recovered={row.status} in {time_to_recovery_s}s; '
        f'attempt_gap={attempt_gap_s}s (zero_overlap={zero_overlap}, '
        f'ticks_1={len(ticks_1)}, ticks_2={len(ticks_2)})'
    )
    record = RowRecord(
        row='L7',
        fault='Network blackhole (Toxiproxy timeout=0) between worker and DB',
        invariant='Worker fails closed (exit 77/79) before peer starts attempt 2; zero overlap',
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
            'worker_exited': exit_state is not None,
            'worker_exit_code': worker_exit_code,
            'time_to_exit_s': time_to_exit_s,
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
