"""Fault Row L16: Kill worker ``LISTEN`` backend, then cancel running task.

Proves both cancel-delivery fallback paths strictly from external observables
(``pg_stat_activity``, Toxiproxy proxy state, external task markers, and public
``TaskHandle`` / ``horsies.monitoring`` reads — zero log inspection):

- **16A (``pg_terminate_backend`` on verified ``LISTEN`` backend):** locates the
  exact ``fault_worker_session`` non-advisory backend whose ``pg_stat_activity.query``
  matches ``LISTEN ...``, terminates only that backend, verifies via
  ``pg_stat_activity`` that the terminated PID disappeared, and verifies cancel
  reaches the task body within one beat interval + cancel-read bound.
- **16B (Isolated beat-miss fallback with session proxy disabled):** verifies a
  live ``LISTEN`` backend exists, disables ``worker-session-pg`` while leaving
  ``worker-pg`` runner heartbeats up, confirms via ``pg_stat_activity`` that zero
  ``fault_worker_session`` non-advisory backends remain connected both before
  ``cancel_task`` and after ``cancelled_seen.json`` is written (while the proxy
  remains disabled), and verifies cancel reaches the task body within one beat
  interval + cancel-read bound.
"""

from __future__ import annotations

import time
from typing import Final

import pytest

from horsies import is_ok
from horsies.monitoring import CancelPolicy, cancel_task

from faults.tier1.app import instance
from faults.tier1.harness.db import (
    find_worker_listen_backends,
    terminate_backends,
    wait_listen_backends_gone,
)
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

MARKER_STARTED_TIMEOUT_S: Final = 30.0
LISTENER_DROP_WAIT_S: Final = 5.0
TASK_TERMINAL_TIMEOUT_S: Final = 20.0
CANCEL_READ_MARGIN_S: Final = 2.5


@pytest.mark.fault_row('L16')
@pytest.mark.asyncio(loop_scope='session')
async def test_l16_listener_killed_cancel(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    max_duration_s = max(60.0, fault_env.timing.runner_heartbeat_s * 4 + 30.0)
    seen_timeout_s = max(20.0, fault_env.timing.runner_heartbeat_s * 3 + 15.0)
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
        record = RowRecord(
            row='L16',
            fault='pg_terminate_backend on verified LISTEN connection + isolated beat-miss fallback',
            invariant='Cancel reaches running task body within one beat interval + cancel read bound',
            clients='Python',
            precondition='Task checks runtime.cancel_state(); runner heartbeats active',
            verdict=Verdict.INCONCLUSIVE,
            calibrated=False,
            summary='No pg_stat_activity backend matching LISTEN query found on fault_worker_session',
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            metrics={'case_16a_listen_backends': []},
        )
        await fault_env.verify_and_record(record, expected_task_ids=[task_id_a])
        return

    killed_pids_a = [int(b['pid']) for b in listen_backends_a]
    fault_env.mark_fault_injected('L16 pg_terminate_backend on LISTEN + BeatMisses isolation')
    terminated_a = terminate_backends(fault_env.direct_db_url, killed_pids_a)
    terminated_a_ok = any(ok for _, ok in terminated_a)
    killed_pids_gone_a = wait_listen_backends_gone(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
        pids=killed_pids_a,
        timeout_s=LISTENER_DROP_WAIT_S,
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
    await fault_env.start_worker_ready()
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
    try:
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        listener_dropped_b = wait_listen_backends_gone(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            timeout_s=LISTENER_DROP_WAIT_S,
        )

        t_cancel_b_wall = time.time()
        cancelled_b = await cancel_task(
            instance.app,
            handle_b.task_id,
            policy=CancelPolicy.INCLUDE_RUNNING,
        )
        assert is_ok(cancelled_b), f'16B cancel_task refused: {cancelled_b!r}'

        # Wait for cancel delivery while worker-session-pg remains disabled.
        seen_b = fault_env.wait_marker(run_id_b, 'cancelled_seen.json', timeout_s=seen_timeout_s)
        latency_b_s = round(float(seen_b['ts_wall']) - t_cancel_b_wall, 3)

        proxy_info_b = fault_env.toxiproxy.get_proxy('worker-session-pg')
        proxy_disabled_at_delivery_b = not bool(proxy_info_b.get('enabled', True))
        session_backends_at_delivery_b = find_worker_listen_backends(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            require_listen_query=False,
        )
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    _, detail_b = await wait_task_handle_detail(
        instance.app,
        handle_b,
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )

    ok_16a = (
        detail_a.task_row.status == 'CANCELLED'
        and detail_a.task_row.error_code == 'TASK_CANCELLED'
        and seen_a.get('cause') == 'OPERATOR'
        and latency_a_s <= allowed_latency_s
    )
    ok_16b = (
        detail_b.task_row.status == 'CANCELLED'
        and detail_b.task_row.error_code == 'TASK_CANCELLED'
        and seen_b.get('cause') == 'OPERATOR'
        and latency_b_s <= allowed_latency_s
    )
    fault_proven_a = terminated_a_ok and killed_pids_gone_a
    beat_miss_isolated_b = (
        len(listen_backends_b_pre) > 0
        and listener_dropped_b
        and proxy_disabled_at_delivery_b
        and len(session_backends_at_delivery_b) == 0
    )

    if not (ok_16a and ok_16b):
        verdict = Verdict.RED
    elif not (fault_proven_a and beat_miss_isolated_b):
        verdict = Verdict.INCONCLUSIVE
    else:
        verdict = Verdict.GREEN

    summary = (
        f'16A (pg_terminate_backend LISTEN pid={killed_pids_a}): '
        f'pid_gone={killed_pids_gone_a} new_listen_pids={post_listen_pids_a} '
        f'cancel={latency_a_s}s (<= {allowed_latency_s}s); '
        f'16B (session proxy disabled, pg_stat_activity verified): '
        f'dropped={listener_dropped_b} proxy_disabled={proxy_disabled_at_delivery_b} '
        f'session_backends_at_delivery={len(session_backends_at_delivery_b)} '
        f'cancel={latency_b_s}s (<= {allowed_latency_s}s, hb={fault_env.timing.runner_heartbeat_s}s)'
    )
    record = RowRecord(
        row='L16',
        fault='pg_terminate_backend on verified LISTEN connection + isolated beat-miss fallback (session proxy disabled)',
        invariant='Cancel reaches running task body within one beat interval + cancel read bound',
        clients='Python',
        precondition='Task checks runtime.cancel_state(); runner heartbeats active',
        verdict=verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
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
                'delivery_latency_s': latency_b_s,
                'cancel_cause': seen_b.get('cause'),
                'status': detail_b.task_row.status,
                'error_code': detail_b.task_row.error_code,
            },
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=[task_id_a, task_id_b])
