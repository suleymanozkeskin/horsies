"""Fault Row L16: Kill worker ``LISTEN`` backend, then cancel running task.

Proves both cancel-delivery fallback paths strictly from external observables
(``pg_stat_activity``, Toxiproxy proxy state, external task markers, and public
``TaskHandle`` / ``horsies.monitoring`` reads — zero log inspection):

- **16A (``pg_terminate_backend`` on verified ``LISTEN`` backend):** locates the
  exact ``fault_worker_session`` non-advisory backend whose ``pg_stat_activity.query``
  matches ``LISTEN ...``, terminates only that backend, verifies via
  ``pg_stat_activity`` that the terminated PID disappeared and zero ``LISTEN``
  backends are present right before ``cancel_task`` (else ``INCONCLUSIVE``), and
  verifies cancel reaches the task body within one beat interval + cancel-read bound.
- **16B (Isolated beat-miss fallback with session proxy disabled):** verifies a
  live ``LISTEN`` backend exists, resets the fault-injected flag before 16B setup,
  disables ``worker-session-pg`` while leaving ``worker-pg`` runner heartbeats up,
  confirms via ``pg_stat_activity`` that zero ``fault_worker_session`` non-advisory
  backends remain connected both before ``cancel_task`` and after
  ``cancelled_seen.json`` is written (while the proxy remains disabled), and
  verifies cancel reaches the task body within one beat interval + cancel-read bound.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final

import pytest

from horsies import is_ok
from horsies.monitoring import CancelPolicy, cancel_task

from faults.tier1.app import instance
from faults.tier1.harness.db import (
    fetch_plpgsql_function_calls,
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
CLAIM_STATES_FUNC_NAME: Final = 'horsies_run_claim_states'
CLAIM_STATE_PRE_CANCEL_SETTLE_S: Final = 0.2
# PostgreSQL 16 flushes per-backend pg_stat_user_functions counters after
# IDLE_STATS_UPDATE_TIMEOUT (10 s) when a pooled backend stays idle after a burst.
CLAIM_STATE_STATS_SETTLE_S: Final = 12.0
CLAIM_STATE_STATS_POLL_S: Final = 0.1


@pytest.mark.fault_row('L16')
@pytest.mark.asyncio(loop_scope='session')
async def test_l16_listener_killed_cancel(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    max_duration_s = max(
        MAX_DURATION_MIN_S,
        fault_env.timing.runner_heartbeat_s * MAX_DURATION_HB_MULTIPLIER + MAX_DURATION_MARGIN_S,
    )
    seen_timeout_s = max(
        SEEN_TIMEOUT_MIN_S,
        fault_env.timing.runner_heartbeat_s * SEEN_TIMEOUT_HB_MULTIPLIER + SEEN_TIMEOUT_MARGIN_S,
    )
    allowed_latency_s = fault_env.timing.runner_heartbeat_s + CANCEL_READ_MARGIN_S

    # ------------------------------------------------------------------
    # Sub-case 16A: pg_terminate_backend on verified LISTEN backend only
    # ------------------------------------------------------------------
    run_id_a = fault_env.new_run_id('l16a')
    sent_a = await instance.fault_l16_cancellable.send_async(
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
        require_listen_query=True,
    )
    if not listen_backends_a:
        await cancel_task(instance.app, handle_a.task_id, policy=CancelPolicy.INCLUDE_RUNNING)
        await wait_task_handle_detail(instance.app, handle_a, timeout_s=TASK_TERMINAL_TIMEOUT_S)
        decision_missing = decide_l16_verdict(
            L16Observation(
                found_listen_backend_a=False,
                terminated_a_ok=False,
                killed_pids_gone_a=False,
                listen_backends_before_cancel_a=0,
                status_a='CANCELLED',
                error_code_a='TASK_CANCELLED',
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
                claim_state_reads_delta_b=0,
            ),
        )
        record = RowRecord(
            row='L16',
            fault='pg_terminate_backend on verified LISTEN connection + isolated beat-miss fallback',
            invariant='Cancel reaches running task body within one beat interval + cancel read bound',
            clients='Python',
            precondition='Task checks runtime.cancel_state(); runner heartbeats active',
            verdict=decision_missing.verdict,
            calibrated=False,
            summary=(
                'NOT_EXERCISED: no pg_stat_activity backend matching LISTEN query found '
                'on fault_worker_session (no backend killed)'
            ),
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            fault_proof=decision_missing.fault_proof,
            metrics={'case_16a_listen_backends': []},
        )
        await fault_env.verify_and_record(
            record,
            expected_task_ids=[task_id_a],
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
        return

    killed_pids_a = [int(b['pid']) for b in listen_backends_a]
    terminated_a = terminate_backends(fault_env.direct_db_url, killed_pids_a)
    fault_env.mark_fault_injected('L16A pg_terminate_backend on LISTEN')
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
        require_listen_query=True,
    )

    t_cancel_a_wall = time.time()
    cancelled_a = await cancel_task(
        instance.app,
        handle_a.task_id,
        policy=CancelPolicy.INCLUDE_RUNNING,
    )
    assert is_ok(cancelled_a), f'16A cancel_task refused: {cancelled_a!r}'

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
            require_listen_query=True,
        )
    ]

    # ------------------------------------------------------------------
    # Sub-case 16B: Keep listener DOWN (disable worker-session-pg) so only
    # the runner-heartbeat cancel-read fallback can deliver cancel.
    # ------------------------------------------------------------------
    fault_env.clear_fault_injected()
    await fault_env.start_worker_ready(prior_worker_expectation=ExitExpectation.CLEAN_STOP)
    run_id_b = fault_env.new_run_id('l16b')
    sent_b = await instance.fault_l16_cancellable.send_async(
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
        require_listen_query=True,
    )
    listener_dropped_b = False
    proxy_disabled_at_delivery_b = False
    session_backends_at_delivery_b: list[dict[str, object]] = []
    track_functions_enabled_b = False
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
        await asyncio.sleep(CLAIM_STATE_PRE_CANCEL_SETTLE_S)
        track_functions_enabled_b, claim_state_calls_before_b = await asyncio.to_thread(
            fetch_plpgsql_function_calls,
            fault_env.direct_db_url,
            funcname=CLAIM_STATES_FUNC_NAME,
        )

        t_cancel_b_wall = time.time()
        cancelled_b = await cancel_task(
            instance.app,
            handle_b.task_id,
            policy=CancelPolicy.INCLUDE_RUNNING,
        )
        assert is_ok(cancelled_b), f'16B cancel_task refused: {cancelled_b!r}'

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

        # Poll pg_stat_user_functions briefly so PostgreSQL flushes shared-memory function stats.
        stats_deadline = time.monotonic() + CLAIM_STATE_STATS_SETTLE_S
        claim_state_calls_after_b = claim_state_calls_before_b
        while True:
            track_after, claim_state_calls_after_b = await asyncio.to_thread(
                fetch_plpgsql_function_calls,
                fault_env.direct_db_url,
                funcname=CLAIM_STATES_FUNC_NAME,
            )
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
            claim_state_reads_delta_b=claim_state_reads_delta_b,
        ),
    )

    summary = (
        f'16A (pg_terminate_backend LISTEN pid={killed_pids_a}): '
        f'pid_gone={killed_pids_gone_a} listen_before_cancel={len(listen_backends_before_cancel_a)} '
        f'new_listen_pids={post_listen_pids_a} cancel={latency_a_s}s (<= {allowed_latency_s}s); '
        f'16B (session proxy disabled, pg_stat_activity + pg_stat_user_functions verified): '
        f'dropped={listener_dropped_b} proxy_disabled={proxy_disabled_at_delivery_b} '
        f'session_backends_at_delivery={len(session_backends_at_delivery_b)} '
        f'claim_state_reads_delta={claim_state_reads_delta_b} '
        f'cancel={latency_b_s}s (<= {allowed_latency_s}s, hb={fault_env.timing.runner_heartbeat_s}s)'
    )
    record = RowRecord(
        row='L16',
        fault='pg_terminate_backend on verified LISTEN connection + isolated beat-miss fallback (session proxy disabled)',
        invariant='Cancel reaches running task body within one beat interval + cancel read bound',
        clients='Python',
        precondition='Task checks runtime.cancel_state(); runner heartbeats active',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'allowed_latency_s': allowed_latency_s,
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
            'case_16b_beat_misses_isolated': {
                'task_id': task_id_b,
                'pre_listen_pids': [int(b['pid']) for b in listen_backends_b_pre],
                'listener_dropped': listener_dropped_b,
                'proxy_disabled_at_delivery': proxy_disabled_at_delivery_b,
                'session_backends_at_delivery': len(session_backends_at_delivery_b),
                'track_functions_enabled': track_functions_enabled_b,
                'claim_state_reads_before': claim_state_calls_before_b,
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
        expected_task_ids=[task_id_a, task_id_b],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
