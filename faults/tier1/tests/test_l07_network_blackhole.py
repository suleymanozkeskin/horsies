"""Fault Row L7: Network blackhole (Toxiproxy ``timeout=0``) between worker and DB — CALIBRATED.

Cuts both worker PostgreSQL proxies (``worker-pg`` and ``worker-session-pg``)
silently via Toxiproxy ``timeout=0`` (unprivileged, zero ``iptables`` /
``NET_ADMIN``) while attempt 1 is running and writing timestamped ticks every 200 ms.

Proof comes strictly from external observables (zero log inspection):
- Toxiproxy proxy inspection verifying active ``timeout=0`` toxics on both
  ``worker-pg`` and ``worker-session-pg``,
- Child OS process termination (``/proc/<child_pid>/status`` absent/zombie or
  worker container exited) and absence of ``attempt_1_finished.json`` while the
  blackhole is active, bounded above by ``child_kill_upper_bound_s``,
- Container exit code ``79`` bounded by ``LIVENESS_REGAIN_BOUND`` (60 s + margin)
  in ``default-bounds`` (and ``INCONCLUSIVE`` in ``fast`` because
  ``fail_closed_window = 4 s < 60 s``),
- Zero concurrent attempt overlap (``first_tick_2 - last_tick_1 > 0``), and
- Recovery to ``COMPLETED`` with attempts ``[1, 2]`` via public APIs.
"""

from __future__ import annotations

import time
from typing import Final

import pytest

from horsies import is_ok

from faults.tier1.app import instance
from faults.tier1.app.config import LIVENESS_REGAIN_BOUND_S, OWNER_GONE_SPAN_S
from faults.tier1.app.instance import fault_l7_blackhole
from faults.tier1.harness.db import fetch_external_write_summary
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L7Observation, decide_l07_verdict
from faults.tier1.tests.conftest import FaultEnv

ATTEMPT1_MIN_S: Final = 120.0
ATTEMPT1_MARGIN_S: Final = 60.0
INITIAL_TICKS_MIN: Final = 3
INITIAL_TICKS_TIMEOUT_S: Final = 30.0
LIVENESS_EXIT_MARGIN_S: Final = 30.0
CHILD_KILL_UPPER_MARGIN_S: Final = 15.0
RECOVERY_WAIT_MIN_S: Final = 110.0
RECOVERY_WAIT_MARGIN_S: Final = 60.0
POST_CLEAR_EXIT_TIMEOUT_S: Final = 20.0


def _verify_blackhole_toxics_active(env: FaultEnv) -> bool:
    """Confirm via Toxiproxy API that timeout=0 toxics are active on both worker proxies."""
    worker_proxy = env.toxiproxy.get_proxy('worker-pg')
    session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
    has_worker = any(
        str(t.get('name', '')).startswith('l7_')
        and t.get('type') == 'timeout'
        and t.get('attributes', {}).get('timeout') == 0
        for t in worker_proxy.get('toxics', [])
    )
    has_session = any(
        str(t.get('name', '')).startswith('l7_sess_')
        and t.get('type') == 'timeout'
        and t.get('attributes', {}).get('timeout') == 0
        for t in session_proxy.get('toxics', [])
    )
    return has_worker and has_session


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
    handle = sent.ok_value
    task_id = str(handle.task_id)

    initial_ticks = fault_env.wait_jsonl_count(
        run_id,
        'ticks_attempt_1.jsonl',
        min_count=INITIAL_TICKS_MIN,
        timeout_s=INITIAL_TICKS_TIMEOUT_S,
    )
    child_pid = int(initial_ticks[0]['pid'])
    await fault_env.start_reaper_ready()

    t_blackhole_wall = time.time()
    t_blackhole = time.monotonic()
    fault_env.toxiproxy.add_blackhole('worker-pg', prefix='l7')
    fault_env.toxiproxy.add_blackhole('worker-session-pg', prefix='l7_sess')
    blackhole_toxic_proven = _verify_blackhole_toxics_active(fault_env)
    fault_env.mark_fault_injected('L7 Toxiproxy timeout=0 blackhole')

    liveness_exit_upper_bound_s = LIVENESS_REGAIN_BOUND_S + LIVENESS_EXIT_MARGIN_S
    child_kill_upper_bound_s = (
        min(LIVENESS_REGAIN_BOUND_S, fault_env.timing.fail_closed_window_s)
        + CHILD_KILL_UPPER_MARGIN_S
    )

    time_to_worker_exit_s: float | None = None
    child_state_during_blackhole: str | None = None
    try:
        if liveness_path_reachable:
            exited = fault_env.docker.wait_exit(
                'worker',
                timeout_s=liveness_exit_upper_bound_s,
            )
            if exited is not None:
                time_to_worker_exit_s = round(time.monotonic() - t_blackhole, 2)

        recovery_wait_s = max(
            RECOVERY_WAIT_MIN_S,
            fault_env.timing.running_stale_s + OWNER_GONE_SPAN_S + RECOVERY_WAIT_MARGIN_S,
        )
        _, detail = await wait_task_handle_detail(instance.app, handle, timeout_s=recovery_wait_s)
        t_recovered = time.monotonic()

        state_during_blackhole = fault_env.docker.inspect('worker')
        worker_exited_during_blackhole = not state_during_blackhole.running
        if not worker_exited_during_blackhole:
            child_state_during_blackhole = fault_env.docker.proc_state('worker', child_pid)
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
    if post_clear_exit is not None:
        fault_env.record_worker_exit(
            'worker',
            post_clear_exit,
            expectation=ExitExpectation.FAIL_CLOSED,
        )

    ticks_1 = fault_env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    ticks_2 = fault_env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')
    attempt1_finished_marker = fault_env.read_marker_if_exists(run_id, 'attempt_1_finished.json')
    last_tick_1 = max((float(t['ts_wall']) for t in ticks_1), default=0.0)
    first_tick_2 = min((float(t['ts_wall']) for t in ticks_2), default=0.0)
    child_stopped_after_blackhole_s = (
        round(last_tick_1 - t_blackhole_wall, 2) if ticks_1 else None
    )
    attempt_gap_s = round(first_tick_2 - last_tick_1, 3) if (ticks_1 and ticks_2) else None
    zero_overlap = attempt_gap_s is not None and attempt_gap_s > 0.0
    child_process_gone_during_blackhole = (
        worker_exited_during_blackhole or child_state_during_blackhole in (None, 'Z')
    )

    ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
    exit_code_final = post_clear_exit.exit_code if post_clear_exit is not None else None
    time_to_recovery_s = round(t_recovered - t_blackhole, 2)
    exit_after_clear_s = (
        round(t_exit_after_clear - t_clear, 2)
        if (not worker_exited_during_blackhole and post_clear_exit is not None)
        else None
    )
    attempt_nums = [a.attempt for a in detail.attempts]

    decision = decide_l07_verdict(
        L7Observation(
            blackhole_toxic_proven=blackhole_toxic_proven,
            liveness_path_reachable=liveness_path_reachable,
            worker_exited_during_blackhole=worker_exited_during_blackhole,
            worker_exit_code=exit_code_final,
            time_to_worker_exit_s=time_to_worker_exit_s,
            liveness_exit_upper_bound_s=liveness_exit_upper_bound_s,
            child_process_gone_during_blackhole=child_process_gone_during_blackhole,
            attempt1_finished_normally=attempt1_finished_marker is not None,
            child_stopped_after_blackhole_s=child_stopped_after_blackhole_s,
            child_kill_upper_bound_s=child_kill_upper_bound_s,
            recovered_status=detail.task_row.status,
            attempts=tuple(attempt_nums),
            zero_overlap=zero_overlap,
        ),
    )

    if liveness_path_reachable:
        invariant = (
            'Liveness watchdog kills held children and exits 79 at '
            'LIVENESS_REGAIN_BOUND=60s; peer recovers with zero concurrent overlap'
        )
        summary = (
            f'liveness fail-closed exited code={exit_code_final} at +{time_to_worker_exit_s}s '
            f'(<= {liveness_exit_upper_bound_s}s, LIVENESS_REGAIN_BOUND={LIVENESS_REGAIN_BOUND_S}s); '
            f'child pid={child_pid} killed at +{child_stopped_after_blackhole_s}s '
            f'(<= {child_kill_upper_bound_s}s, proc_gone={child_process_gone_during_blackhole}); '
            f'recovered={detail.task_row.status} in {time_to_recovery_s}s '
            f'with attempt_gap={attempt_gap_s}s (zero_overlap={zero_overlap})'
        )
    else:
        invariant = (
            'Heartbeat watchdog kills held children at fail_closed_window with zero overlap; '
            'liveness exit-79 path unreachable under fast profile'
        )
        summary = (
            f'fast profile inconclusive for liveness exit-79 '
            f'(fail_closed_window={fault_env.timing.fail_closed_window_s}s < '
            f'compiled LIVENESS_REGAIN_BOUND={LIVENESS_REGAIN_BOUND_S}s): '
            f'heartbeat watchdog killed child pid={child_pid} at +{child_stopped_after_blackhole_s}s '
            f'(<= {child_kill_upper_bound_s}s, proc_state={child_state_during_blackhole!r}); '
            f'recovered={detail.task_row.status} in {time_to_recovery_s}s '
            f'(attempt_gap={attempt_gap_s}s, zero_overlap={zero_overlap}); '
            f'parent drained and exited {exit_code_final} +{exit_after_clear_s}s after clear'
        )

    record = RowRecord(
        row='L7',
        fault='Network blackhole (Toxiproxy timeout=0) between worker and DB',
        invariant=invariant,
        clients='Python',
        precondition=(
            'fail_stale_running=True; LIVENESS_REGAIN_BOUND=60s / OWNER_GONE_SPAN=75s '
            'are compiled constants'
        ),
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
            'blackhole_toxic_proven': blackhole_toxic_proven,
            'liveness_path_reachable': liveness_path_reachable,
            'child_state_during_blackhole': child_state_during_blackhole,
            'child_process_gone_during_blackhole': child_process_gone_during_blackhole,
            'attempt1_finished_normally': attempt1_finished_marker is not None,
            'child_stopped_after_blackhole_s': child_stopped_after_blackhole_s,
            'child_kill_upper_bound_s': child_kill_upper_bound_s,
            'worker_exited_during_blackhole': worker_exited_during_blackhole,
            'time_to_worker_exit_s': time_to_worker_exit_s,
            'liveness_exit_upper_bound_s': liveness_exit_upper_bound_s,
            'worker_exit_code': exit_code_final,
            'exit_after_clear_s': exit_after_clear_s,
            'time_to_recovery_s': time_to_recovery_s,
            'status': detail.task_row.status,
            'attempts': attempt_nums,
            'ticks_1_count': len(ticks_1),
            'ticks_2_count': len(ticks_2),
            'attempt_gap_s': attempt_gap_s,
            'zero_overlap': zero_overlap,
            'fenced_commits': [c['attempt'] for c in ext['committed']],
            'liveness_regain_bound_const_s': LIVENESS_REGAIN_BOUND_S,
            'owner_gone_span_const_s': OWNER_GONE_SPAN_S,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[task_id],
        final_exit_expectation=ExitExpectation.FAIL_CLOSED,
    )
