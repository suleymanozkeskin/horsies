"""Tier 1 Row L7: Network blackhole (Toxiproxy ``timeout=0``) between worker and DB — CALIBRATED.

Cuts both worker PostgreSQL proxies (``worker-pg`` and ``worker-session-pg``)
silently via Toxiproxy ``timeout=0`` (unprivileged, zero ``iptables`` /
``NET_ADMIN``) while attempt 1 is running and writing timestamped ticks every 200 ms.

Code-grounded fail-closed behavior (origin/main ``4cb95b7c8``):
- Heartbeat watchdog (``core/src/worker/runner_beats.rs:1185,1205-1245,1265-1286``):
  when no runner beat lands for ``fail_closed_window = running_stale_threshold_ms / 2``,
  closes ``LiveDispatches``, immediately calls ``kill_held_children`` (``SIGKILL``),
  requests clean worker stop, and waits up to ``FAIL_CLOSED_EXIT_GRACE = 120s``
  (``runner_beats.rs:67,1215``) before force-exiting ``77`` (``:59,1236``). On clean
  stop within 120s, Python CLI maps ``RUNNER_HEARTBEAT_LOST`` to exit ``1``
  (``clients/python/horsies/core/worker/core_run.py:252-266``).
- Liveness watchdog (``core/src/worker/liveness.rs:62,71,79,680-743``):
  compiled ``pub const LIVENESS_REGAIN_BOUND = 60s`` and ``OWNER_GONE_SPAN = 75s``.
  If the liveness lock is unconfirmed past 60s while ``LiveDispatches::holds_any()``
  is true (reached in ``default-bounds``, where ``60s < fail_closed_window = 150s``),
  it calls ``kill_held_children`` (``:736``) and immediately force-exits ``79`` with
  no drain (``:742``). In ``fast`` (``fail_closed_window = 4s < 60s``), the heartbeat
  watchdog closes ``LiveDispatches`` at 4s so liveness sees ``NoneHeld`` and logs
  ``PastBoundRunOn`` (``:689-708``); the liveness exit-79 path is therefore
  ``INCONCLUSIVE`` in ``fast`` and verified in ``default-bounds``.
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

ATTEMPT1_MIN_S = 120.0
ATTEMPT1_MARGIN_S = 60.0
INITIAL_TICKS_MIN = 3
INITIAL_TICKS_TIMEOUT_S = 30.0
LIVENESS_EXIT_MARGIN_S = 30.0
RECOVERY_WAIT_MIN_S = 110.0
RECOVERY_WAIT_MARGIN_S = 60.0
POST_CLEAR_EXIT_TIMEOUT_S = 20.0


@pytest.mark.fault_row('L7')
@pytest.mark.asyncio(loop_scope='session')
async def test_l07_network_blackhole(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l7')
    await fault_env.start_worker_ready()

    liveness_path_reachable = fault_env.timing.fail_closed_window_s > LIVENESS_REGAIN_BOUND_S
    attempt1_max_s = max(ATTEMPT1_MIN_S, fault_env.timing.running_stale_s + ATTEMPT1_MARGIN_S)
    sent = await fault_l7_blackhole.send_async(
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    # Confirm attempt 1 is actively ticking on worker before starting reaper.
    fault_env.wait_jsonl_count(
        run_id,
        'ticks_attempt_1.jsonl',
        min_count=INITIAL_TICKS_MIN,
        timeout_s=INITIAL_TICKS_TIMEOUT_S,
    )
    fault_env.start_reaper_ready()

    # Inject unprivileged Toxiproxy timeout=0 blackhole on both worker proxies.
    t_since = int(time.time()) - 1
    fault_env.mark_fault_injected('L7 Toxiproxy timeout=0 blackhole')
    t_blackhole_wall = time.time()
    t_blackhole = time.monotonic()
    fault_env.toxiproxy.add_blackhole('worker-pg', prefix='l7')
    fault_env.toxiproxy.add_blackhole('worker-session-pg', prefix='l7_sess')

    time_to_worker_exit_s: float | None = None
    try:
        if liveness_path_reachable:
            # In default-bounds (fail_closed_window=150s > LIVENESS_REGAIN_BOUND=60s),
            # liveness watchdog kills held child and exits 79 immediately at ~60s.
            exited = fault_env.docker.wait_exit(
                'worker',
                timeout_s=LIVENESS_REGAIN_BOUND_S + LIVENESS_EXIT_MARGIN_S,
            )
            if exited is not None:
                time_to_worker_exit_s = round(time.monotonic() - t_blackhole, 2)

        # Wait for reaper to recover and finish attempt 2 while blackhole remains active.
        recovery_wait_s = max(
            RECOVERY_WAIT_MIN_S,
            fault_env.timing.running_stale_s + OWNER_GONE_SPAN_S + RECOVERY_WAIT_MARGIN_S,
        )
        [row] = wait_for_tasks_terminal(
            fault_env.direct_db_url,
            [task_id],
            timeout_s=recovery_wait_s,
        )
        t_recovered = time.monotonic()

        state_during_blackhole = fault_env.docker.inspect('worker')
        worker_exited_during_blackhole = not state_during_blackhole.running
        worker_logs_during = fault_env.docker.logs('worker', since=t_since, tail='all')
        child_killed_logged = 'killed a child that held tasks' in worker_logs_during
    finally:
        t_clear = time.monotonic()
        fault_env.toxiproxy.clear_toxics('worker-pg')
        fault_env.toxiproxy.clear_toxics('worker-session-pg')

    post_clear_exit = (
        state_during_blackhole
        if worker_exited_during_blackhole
        else fault_env.docker.wait_exit('worker', timeout_s=POST_CLEAR_EXIT_TIMEOUT_S)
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
    child_killed_during_blackhole = (
        child_stopped_after_blackhole_s is not None and child_stopped_after_blackhole_s >= 0.0
    )

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    exit_code_final = post_clear_exit.exit_code if post_clear_exit is not None else None
    time_to_recovery_s = round(t_recovered - t_blackhole, 2)
    exit_after_clear_s = (
        round(t_exit_after_clear - t_clear, 2)
        if (not worker_exited_during_blackhole and post_clear_exit is not None)
        else None
    )

    recovered_ok = row.status == 'COMPLETED' and [a['attempt'] for a in row.attempts] == [1, 2]

    if liveness_path_reachable:
        invariant = (
            'Liveness watchdog kills held children and exits 79 at '
            'LIVENESS_REGAIN_BOUND=60s (liveness.rs:62,79,726-743); '
            'peer recovers with zero concurrent overlap'
        )
        if (
            worker_exited_during_blackhole
            and exit_code_final == 79
            and child_killed_logged
            and child_killed_during_blackhole
            and recovered_ok
            and zero_overlap
        ):
            verdict: Verdict = 'GREEN'
        else:
            verdict = 'RED'
        summary = (
            f'liveness fail-closed exited code={exit_code_final} at +{time_to_worker_exit_s}s '
            f'(LIVENESS_REGAIN_BOUND={LIVENESS_REGAIN_BOUND_S}s); '
            f'child killed at +{child_stopped_after_blackhole_s}s (logged={child_killed_logged}); '
            f'recovered={row.status} in {time_to_recovery_s}s with attempt_gap={attempt_gap_s}s '
            f'(zero_overlap={zero_overlap})'
        )
    else:
        invariant = (
            'Heartbeat watchdog kills held children at fail_closed_window '
            '(runner_beats.rs:1185,1213,1265) with zero overlap; liveness exit-79 '
            'path (liveness.rs:62,689-743) unreachable under fast profile'
        )
        if (
            child_killed_logged
            and child_killed_during_blackhole
            and recovered_ok
            and zero_overlap
            and exit_code_final in (1, 77, 79)
        ):
            verdict = 'INCONCLUSIVE'
        else:
            verdict = 'RED'
        summary = (
            f'fast profile inconclusive for liveness exit-79 '
            f'(fail_closed_window={fault_env.timing.fail_closed_window_s}s < '
            f'compiled LIVENESS_REGAIN_BOUND={LIVENESS_REGAIN_BOUND_S}s, liveness.rs:62,689-708): '
            f'heartbeat watchdog killed child at +{child_stopped_after_blackhole_s}s '
            f'(logged={child_killed_logged}); recovered={row.status} in {time_to_recovery_s}s '
            f'(attempt_gap={attempt_gap_s}s, zero_overlap={zero_overlap}); '
            f'parent drained within 120s grace and exited {exit_code_final} '
            f'+{exit_after_clear_s}s after clear (core_run.py:264-266)'
        )

    record = RowRecord(
        row='L7',
        fault='Network blackhole (Toxiproxy timeout=0) between worker and DB',
        invariant=invariant,
        clients='Python',
        precondition=(
            'fail_stale_running=True; LIVENESS_REGAIN_BOUND=60s / OWNER_GONE_SPAN=75s '
            'are compiled consts (liveness.rs:62,71)'
        ),
        verdict=verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_id': task_id,
            'liveness_path_reachable': liveness_path_reachable,
            'child_killed_logged': child_killed_logged,
            'child_killed_during_blackhole': child_killed_during_blackhole,
            'child_stopped_after_blackhole_s': child_stopped_after_blackhole_s,
            'worker_exited_during_blackhole': worker_exited_during_blackhole,
            'time_to_worker_exit_s': time_to_worker_exit_s,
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
