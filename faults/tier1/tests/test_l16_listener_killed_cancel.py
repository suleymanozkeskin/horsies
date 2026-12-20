"""Fault Row L16: Kill ``LISTEN`` backend + isolated beat-miss cancel fallback.

Exercises both cancel-delivery paths on the live worker with external proof:
- 16A: ``pg_terminate_backend`` on the verified ``LISTEN "horsies_task_cancel"``
  session backend, proving ``0`` active ``LISTEN`` backends before calling
  ``cancel_task(..., CancelPolicy.INCLUDE_RUNNING)`` and confirming listener
  reconnect plus bounded cancel delivery.
- 16B-control (no-cancel control): disables Toxiproxy ``worker-session-pg`` so
  ``0`` session backends exist, holds without cancelling for at least one
  runner heartbeat plus one PostgreSQL 16 stats-flush interval, and proves
  ``public.horsies_claim_states`` stays quiet (``delta == 0``) across
  listener loss and live heartbeats.
- 16B-cancel (isolated beat-miss fallback): on a fresh worker with
  ``worker-session-pg`` disabled and ``0`` session backends, verifies the
  ``public.horsies_claim_states`` counter is quiet across two reads one
  PostgreSQL 16 stats-flush interval apart before calling ``cancel_task``,
  then proves cancel arrives via beat-miss fallback with
  ``claim_state_reads_delta >= 1``.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final

import psycopg
import pytest

import horsies

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.harness.db import (
    fetch_plpgsql_function_calls,
    fetch_worker_beat_state,
    find_worker_listen_backends,
    terminate_backends,
    wait_listen_backends_gone,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L16Observation, decide_l16_verdict
from faults.tier1.tests.conftest import FaultEnv

MARKER_STARTED_TIMEOUT_S: Final = 30.0
LISTENER_DROP_WAIT_S: Final = 5.0
TASK_TERMINAL_TIMEOUT_S: Final = 20.0
CANCEL_READ_MARGIN_S: Final = 2.5
MAX_DURATION_MIN_S: Final = 60.0
MAX_DURATION_HB_MULTIPLIER: Final = 4
MAX_DURATION_MARGIN_S: Final = 30.0
SEEN_TIMEOUT_MIN_S: Final = 20.0
SEEN_TIMEOUT_HB_MULTIPLIER: Final = 3
SEEN_TIMEOUT_MARGIN_S: Final = 15.0
CLAIM_STATES_SCHEMA_NAME: Final = 'public'
CLAIM_STATES_FUNC_NAME: Final = 'horsies_claim_states'
# PostgreSQL 16 flushes per-backend pg_stat_user_functions counters after
# IDLE_STATS_UPDATE_TIMEOUT (10 s) when a pooled backend stays idle after a burst.
CLAIM_STATE_STATS_FLUSH_INTERVAL_S: Final = 10.5
CLAIM_STATE_STATS_SETTLE_S: Final = 12.0
CLAIM_STATE_STATS_POLL_S: Final = 0.1
CONTROL_HEARTBEAT_EXTRA_S: Final = 2.0
STATS_PROBE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    OSError,
    TimeoutError,
)


def _read_claim_state_calls_safe(
    db_url: str,
) -> tuple[bool, int, str | None]:
    """Read schema-qualified ``public.horsies_claim_states`` calls without crashing on DB errors."""
    try:
        enabled, calls = fetch_plpgsql_function_calls(
            db_url,
            funcname=CLAIM_STATES_FUNC_NAME,
            schemaname=CLAIM_STATES_SCHEMA_NAME,
        )
        return enabled, calls, None
    except STATS_PROBE_ERRORS as exc:
        return False, 0, f'{type(exc).__name__}: {exc}'


async def _cancel_task(handle: object) -> bool:
    outcome = await instance.app.cancel(
        handle.ref,
        scope=horsies.CancelScope.STOP_IF_RUNNING,
        reason='l16 fault probe',
    )
    return isinstance(outcome, (horsies.Applied, horsies.AlreadyInTargetState))


@pytest.mark.fault_row('L16')
@pytest.mark.asyncio(loop_scope='session')
async def test_l16_listener_killed_cancel(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    allowed_latency_s = round(fault_env.timing.runner_heartbeat_s + CANCEL_READ_MARGIN_S, 2)
    max_duration_s = max(
        MAX_DURATION_MIN_S,
        fault_env.timing.runner_heartbeat_s * MAX_DURATION_HB_MULTIPLIER + MAX_DURATION_MARGIN_S,
    )
    seen_timeout_s = max(
        SEEN_TIMEOUT_MIN_S,
        fault_env.timing.runner_heartbeat_s * SEEN_TIMEOUT_HB_MULTIPLIER + SEEN_TIMEOUT_MARGIN_S,
    )
    control_hold_s = (
        CLAIM_STATE_STATS_FLUSH_INTERVAL_S
        if fault_env.timing.runner_heartbeat_s < CLAIM_STATE_STATS_FLUSH_INTERVAL_S
        else fault_env.timing.runner_heartbeat_s
        + CONTROL_HEARTBEAT_EXTRA_S
        + CLAIM_STATE_STATS_FLUSH_INTERVAL_S
    )

    # ------------------------------------------------------------------
    # Sub-case 16A: Kill the verified LISTEN "horsies_task_cancel" backend.
    # ------------------------------------------------------------------
    run_id_a = fault_env.new_run_id('l16a')
    sent_a = await send_task(instance.fault_l16_cancellable, 
        run_id=run_id_a,
        max_duration_s=max_duration_s,
    )
    assert is_ok(sent_a), sent_a
    handle_a = sent_a.ok_value
    task_id_a = str(handle_a.task_id)
    fault_env.wait_marker(run_id_a, 'started.json', timeout_s=MARKER_STARTED_TIMEOUT_S)

    listen_backends_a = find_worker_listen_backends(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
        require_listen_query=False,
    )
    if not listen_backends_a:
        await _cancel_task(handle_a)
        await wait_task_handle_detail(
            instance.app,
            handle_a,
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        decision = decide_l16_verdict(
            L16Observation(
                found_listen_backend_a=False,
                terminated_a_ok=False,
                killed_pids_gone_a=False,
                listen_backends_before_cancel_a=0,
                status_a='CANCELLED',
                error_code_a=None,
                cancel_cause_a=None,
                latency_a_s=0.0,
                pre_listen_count_b=0,
                listener_dropped_b=False,
                proxy_disabled_at_delivery_b=False,
                session_backends_at_delivery_b=0,
                status_b='',
                error_code_b=None,
                cancel_cause_b=None,
                latency_b_s=0.0,
                allowed_latency_s=allowed_latency_s,
                track_functions_enabled_b=False,
                quiet_before_cancel_b=False,
                claim_state_reads_delta_b=0,
                control_pre_listen_count_b=0,
                control_listener_dropped_b=False,
                control_proxy_disabled_b=False,
                control_session_backends_b=0,
                control_track_functions_enabled_b=False,
                control_task_still_running_b=False,
                control_claim_state_reads_delta_b=0,
                stats_probe_error_b=None,
            ),
        )
        record = RowRecord(
            row='L16',
            fault='pg_terminate_backend on verified LISTEN connection + isolated beat-miss fallback',
            invariant='Cancel reaches running task body within one beat interval + cancel read bound',
            clients='Python',
            precondition='Worker LISTEN "horsies_task_cancel" session visible in pg_stat_activity',
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f'NOT_EXERCISED: no LISTEN "horsies_task_cancel" session found in pg_stat_activity '
                f'[reason={decision.reason}]'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision.fault_proof,
            metrics={'verdict_reason': decision.reason, 'listen_backends_a': []},
        )
        await fault_env.verify_and_record(
            record,
            expected_task_ids=[task_id_a],
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
        return

    killed_pids_a = [int(b['pid']) for b in listen_backends_a]
    terminated_a = terminate_backends(fault_env.direct_db_url, killed_pids_a)
    fault_env.mark_fault_injected(f'L16A pg_terminate_backend on LISTEN pids={killed_pids_a}')
    terminated_a_ok = any(ok for _, ok in terminated_a)
    killed_pids_gone_a = wait_listen_backends_gone(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
        pids=killed_pids_a,
        timeout_s=LISTENER_DROP_WAIT_S,
    )
    listen_backends_before_cancel_a = find_worker_listen_backends(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
        require_listen_query=False,
    )

    t_cancel_a_wall = time.time()
    cancelled_a = await _cancel_task(handle_a)
    assert cancelled_a, f'16A cancel_task refused: {cancelled_a!r}'

    seen_a = fault_env.wait_marker(run_id_a, 'cancelled_seen.json', timeout_s=seen_timeout_s)
    latency_a_s = round(float(seen_a['ts_wall']) - t_cancel_a_wall, 3)
    _, detail_a = await wait_task_handle_detail(
        instance.app,
        handle_a,
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )
    post_listen_pids_a = [
        int(b['pid'])
        for b in find_worker_listen_backends(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            require_listen_query=False,
        )
    ]

    # ------------------------------------------------------------------
    # Sub-case 16B-control: Disable worker-session-pg with NO cancel and prove
    # public.horsies_claim_states stays quiet (delta == 0) across listener
    # drop + live runner heartbeats + one PostgreSQL 16 stats flush interval.
    # ------------------------------------------------------------------
    fault_env.clear_fault_injected()
    await fault_env.start_worker_ready(prior_worker_expectation=ExitExpectation.CLEAN_STOP)
    run_id_ctrl = fault_env.new_run_id('l16b_ctrl')
    sent_ctrl = await send_task(instance.fault_l16_cancellable, 
        run_id=run_id_ctrl,
        max_duration_s=max_duration_s,
    )
    assert is_ok(sent_ctrl), sent_ctrl
    handle_ctrl = sent_ctrl.ok_value
    task_id_ctrl = str(handle_ctrl.task_id)
    fault_env.wait_marker(run_id_ctrl, 'started.json', timeout_s=MARKER_STARTED_TIMEOUT_S)

    control_listen_pre = find_worker_listen_backends(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
        require_listen_query=False,
    )
    control_listener_dropped = False
    control_proxy_disabled = False
    control_session_backends: list[dict[str, object]] = []
    control_track_enabled = False
    control_calls_before = 0
    control_calls_after = 0
    control_task_still_running = False
    control_beats_delta = 0
    stats_probe_error_b: str | None = None

    try:
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        fault_env.mark_fault_injected('L16B no-cancel control with worker-session-pg disabled')
        control_listener_dropped = wait_listen_backends_gone(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            timeout_s=LISTENER_DROP_WAIT_S,
        )
        worker_hostname = fault_env.docker.inspect('worker').hostname
        beats_before = await asyncio.to_thread(
            fetch_worker_beat_state,
            fault_env.direct_db_url,
            hostname=worker_hostname,
        )
        ctrl_en_before, control_calls_before, ctrl_err_before = await asyncio.to_thread(
            _read_claim_state_calls_safe,
            fault_env.direct_db_url,
        )
        if ctrl_err_before is not None:
            stats_probe_error_b = f'control_before: {ctrl_err_before}'
        await asyncio.sleep(control_hold_s)
        beats_after = await asyncio.to_thread(
            fetch_worker_beat_state,
            fault_env.direct_db_url,
            hostname=worker_hostname,
        )
        control_beats_delta = int(beats_after['beat_count']) - int(beats_before['beat_count'])

        ctrl_proxy_info = fault_env.toxiproxy.get_proxy('worker-session-pg')
        control_proxy_disabled = not bool(ctrl_proxy_info.get('enabled', True))
        control_session_backends = find_worker_listen_backends(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            require_listen_query=False,
        )
        ctrl_worker_state = await asyncio.to_thread(fault_env.docker.inspect, 'worker')
        control_task_still_running = (
            ctrl_worker_state.running
            and fault_env.read_marker_if_exists(run_id_ctrl, 'cancelled_seen.json') is None
        )
        ctrl_en_after, control_calls_after, ctrl_err_after = await asyncio.to_thread(
            _read_claim_state_calls_safe,
            fault_env.direct_db_url,
        )
        control_track_enabled = ctrl_en_before and ctrl_en_after
        if ctrl_err_after is not None and stats_probe_error_b is None:
            stats_probe_error_b = f'control_after: {ctrl_err_after}'
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    control_claim_state_reads_delta_b = control_calls_after - control_calls_before
    cancelled_ctrl = await _cancel_task(handle_ctrl)
    assert cancelled_ctrl, f'16B control cleanup cancel refused: {cancelled_ctrl!r}'
    await wait_task_handle_detail(
        instance.app,
        handle_ctrl,
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )

    # ------------------------------------------------------------------
    # Sub-case 16B-cancel: Keep listener DOWN (disable worker-session-pg),
    # prove the counter is quiet across two reads one PostgreSQL 16 stats
    # flush interval apart, then cancel and require claim_state_reads_delta >= 1.
    # ------------------------------------------------------------------
    fault_env.clear_fault_injected()
    await fault_env.start_worker_ready(prior_worker_expectation=ExitExpectation.CLEAN_STOP)
    run_id_b = fault_env.new_run_id('l16b')
    sent_b = await send_task(instance.fault_l16_cancellable, 
        run_id=run_id_b,
        max_duration_s=max_duration_s,
    )
    assert is_ok(sent_b), sent_b
    handle_b = sent_b.ok_value
    task_id_b = str(handle_b.task_id)
    fault_env.wait_marker(run_id_b, 'started.json', timeout_s=MARKER_STARTED_TIMEOUT_S)

    listen_backends_b_pre = find_worker_listen_backends(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
        require_listen_query=False,
    )
    listener_dropped_b = False
    proxy_disabled_at_delivery_b = False
    session_backends_at_delivery_b: list[dict[str, object]] = []
    track_functions_enabled_b = False
    quiet_before_cancel_b = False
    claim_state_calls_before_1_b = 0
    claim_state_calls_before_b = 0
    claim_state_calls_after_b = 0
    try:
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        fault_env.mark_fault_injected('L16B BeatMisses isolation with worker-session-pg disabled')
        listener_dropped_b = wait_listen_backends_gone(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            timeout_s=LISTENER_DROP_WAIT_S,
        )

        en_1, claim_state_calls_before_1_b, err_1 = await asyncio.to_thread(
            _read_claim_state_calls_safe,
            fault_env.direct_db_url,
        )
        await asyncio.sleep(CLAIM_STATE_STATS_FLUSH_INTERVAL_S)
        en_2, claim_state_calls_before_b, err_2 = await asyncio.to_thread(
            _read_claim_state_calls_safe,
            fault_env.direct_db_url,
        )
        if err_1 is not None and stats_probe_error_b is None:
            stats_probe_error_b = f'before_1: {err_1}'
        if err_2 is not None and stats_probe_error_b is None:
            stats_probe_error_b = f'before_2: {err_2}'
        track_functions_enabled_b = en_1 and en_2
        quiet_before_cancel_b = (
            err_1 is None
            and err_2 is None
            and claim_state_calls_before_1_b == claim_state_calls_before_b
        )

        t_cancel_b_wall = time.time()
        cancelled_b = await _cancel_task(handle_b)
        assert cancelled_b, f'16B cancel_task refused: {cancelled_b!r}'

        # Wait for cancel delivery while worker-session-pg remains disabled.
        seen_b = await asyncio.to_thread(
            fault_env.wait_marker,
            run_id_b,
            'cancelled_seen.json',
            timeout_s=seen_timeout_s,
        )
        latency_b_s = round(float(seen_b['ts_wall']) - t_cancel_b_wall, 3)

        proxy_info_b = fault_env.toxiproxy.get_proxy('worker-session-pg')
        proxy_disabled_at_delivery_b = not bool(proxy_info_b.get('enabled', True))
        session_backends_at_delivery_b = find_worker_listen_backends(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            require_listen_query=False,
        )

        # Poll pg_stat_user_functions so PostgreSQL 16 flushes shared-memory function stats.
        stats_deadline = time.monotonic() + CLAIM_STATE_STATS_SETTLE_S
        claim_state_calls_after_b = claim_state_calls_before_b
        while True:
            track_after, sampled_after, err_after = await asyncio.to_thread(
                _read_claim_state_calls_safe,
                fault_env.direct_db_url,
            )
            if err_after is not None:
                if stats_probe_error_b is None:
                    stats_probe_error_b = f'after: {err_after}'
                break
            claim_state_calls_after_b = sampled_after
            track_functions_enabled_b = track_functions_enabled_b and track_after
            if claim_state_calls_after_b > claim_state_calls_before_b or time.monotonic() >= stats_deadline:
                break
            await asyncio.sleep(CLAIM_STATE_STATS_POLL_S)
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    claim_state_reads_delta_b = claim_state_calls_after_b - claim_state_calls_before_b

    _, detail_b = await wait_task_handle_detail(
        instance.app,
        handle_b,
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )

    decision = decide_l16_verdict(
        L16Observation(
            found_listen_backend_a=True,
            terminated_a_ok=terminated_a_ok,
            killed_pids_gone_a=killed_pids_gone_a,
            listen_backends_before_cancel_a=len(listen_backends_before_cancel_a),
            status_a=detail_a.task_row.status,
            error_code_a=detail_a.task_row.error_code,
            cancel_cause_a=str(seen_a.get('cause')) if seen_a.get('cause') is not None else None,
            latency_a_s=latency_a_s,
            pre_listen_count_b=len(listen_backends_b_pre),
            listener_dropped_b=listener_dropped_b,
            proxy_disabled_at_delivery_b=proxy_disabled_at_delivery_b,
            session_backends_at_delivery_b=len(session_backends_at_delivery_b),
            status_b=detail_b.task_row.status,
            error_code_b=detail_b.task_row.error_code,
            cancel_cause_b=str(seen_b.get('cause')) if seen_b.get('cause') is not None else None,
            latency_b_s=latency_b_s,
            allowed_latency_s=allowed_latency_s,
            track_functions_enabled_b=track_functions_enabled_b,
            quiet_before_cancel_b=quiet_before_cancel_b,
            claim_state_reads_delta_b=claim_state_reads_delta_b,
            control_pre_listen_count_b=len(control_listen_pre),
            control_listener_dropped_b=control_listener_dropped,
            control_proxy_disabled_b=control_proxy_disabled,
            control_session_backends_b=len(control_session_backends),
            control_track_functions_enabled_b=control_track_enabled,
            control_task_still_running_b=control_task_still_running,
            control_claim_state_reads_delta_b=control_claim_state_reads_delta_b,
            stats_probe_error_b=stats_probe_error_b,
            control_beats_delta_b=control_beats_delta,
        ),
    )

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    summary = (
        f'16A (pg_terminate_backend LISTEN pid={killed_pids_a}): '
        f'pid_gone={killed_pids_gone_a} listen_before_cancel={len(listen_backends_before_cancel_a)} '
        f'new_listen_pids={post_listen_pids_a} cancel={latency_a_s}s (<= {allowed_latency_s}s); '
        f'16B-control (no cancel, hold={control_hold_s:g}s): '
        f'dropped={control_listener_dropped} proxy_disabled={control_proxy_disabled} '
        f'session_backends={len(control_session_backends)} still_running={control_task_still_running} '
        f'claim_state_reads_delta={control_claim_state_reads_delta_b}; '
        f'16B-cancel (session proxy disabled, quiet={quiet_before_cancel_b}): '
        f'dropped={listener_dropped_b} proxy_disabled={proxy_disabled_at_delivery_b} '
        f'session_backends_at_delivery={len(session_backends_at_delivery_b)} '
        f'claim_state_reads_delta={claim_state_reads_delta_b} '
        f'cancel={latency_b_s}s (<= {allowed_latency_s}s, hb={fault_env.timing.runner_heartbeat_s}s)'
        f'{reason_suffix}'
    )
    record = RowRecord(
        row='L16',
        fault='pg_terminate_backend on verified LISTEN connection + 16B no-cancel control + isolated beat-miss cancel fallback (session proxy disabled)',
        invariant='Cancel reaches running task body within one beat interval + cancel read bound via public.horsies_claim_states',
        clients='Python',
        precondition='Task checks runtime.cancel_state(); runner heartbeats active; cluster-wide track_functions=pl enabled',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'allowed_latency_s': allowed_latency_s,
            'verdict_reason': decision.reason,
            'stats_probe_error_b': stats_probe_error_b,
            'control_beats_delta_b': control_beats_delta,
            'case_16a': {
                'task_id': task_id_a,
                'killed_backends': [
                    {'pid': b['pid'], 'state': b['state'], 'query': str(b['query'])[:120]}
                    for b in listen_backends_a
                ],
                'terminated': terminated_a,
                'killed_pids_gone': killed_pids_gone_a,
                'listen_backends_before_cancel': len(listen_backends_before_cancel_a),
                'post_listen_pids': post_listen_pids_a,
                'delivery_latency_s': latency_a_s,
                'cancel_cause': seen_a.get('cause'),
                'status': detail_a.task_row.status,
                'error_code': detail_a.task_row.error_code,
            },
            'case_16b_no_cancel_control': {
                'task_id': task_id_ctrl,
                'hold_s': control_hold_s,
                'pre_listen_pids': [int(b['pid']) for b in control_listen_pre],
                'listener_dropped': control_listener_dropped,
                'proxy_disabled': control_proxy_disabled,
                'session_backends': len(control_session_backends),
                'track_functions_enabled': control_track_enabled,
                'task_still_running': control_task_still_running,
                'claim_state_reads_before': control_calls_before,
                'claim_state_reads_after': control_calls_after,
                'claim_state_reads_delta': control_claim_state_reads_delta_b,
            },
            'case_16b_beat_misses_isolated': {
                'task_id': task_id_b,
                'pre_listen_pids': [int(b['pid']) for b in listen_backends_b_pre],
                'listener_dropped': listener_dropped_b,
                'proxy_disabled_at_delivery': proxy_disabled_at_delivery_b,
                'session_backends_at_delivery': len(session_backends_at_delivery_b),
                'track_functions_enabled': track_functions_enabled_b,
                'quiet_interval_s': CLAIM_STATE_STATS_FLUSH_INTERVAL_S,
                'quiet_before_cancel': quiet_before_cancel_b,
                'claim_state_reads_before_1': claim_state_calls_before_1_b,
                'claim_state_reads_before_2': claim_state_calls_before_b,
                'claim_state_reads_after': claim_state_calls_after_b,
                'claim_state_reads_delta': claim_state_reads_delta_b,
                'delivery_latency_s': latency_b_s,
                'cancel_cause': seen_b.get('cause'),
                'status': detail_b.task_row.status,
                'error_code': detail_b.task_row.error_code,
            },
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[task_id_a, task_id_ctrl, task_id_b],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
