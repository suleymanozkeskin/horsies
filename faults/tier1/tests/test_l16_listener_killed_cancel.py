"""Tier 1 Row L16: Kill worker ``LISTEN`` backend, then cancel running task.

Proves both cancel-delivery fallback paths documented in
``core/src/worker/cancel_router.rs:13-21,219-230``:

- **16A (``pg_terminate_backend`` on verified ``LISTEN`` backend):** locates the
  exact ``fault_worker_session`` non-advisory backend whose ``pg_stat_activity.query``
  matches ``LISTEN ...``, terminates only that backend, verifies listener drop in
  worker logs, and verifies cancel reaches the task body within one beat interval
  + cancel-read bound (via ``PayloadEvent::Gap`` reconnect or ``BeatMisses``).
- **16B (Pure ``RouterStep::BeatMisses`` fallback with listener kept down):**
  disables ``worker-session-pg`` (blocking listener reconnect so ``PayloadEvent::Gap``
  cannot fire) while leaving ``worker-pg`` runner heartbeats up, confirms listener
  disconnect without reconnect before cancel delivery, and verifies cancel reaches
  the task body strictly via ``RouterStep::BeatMisses`` within one beat interval
  + cancel-read bound.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from horsies import is_ok
from horsies.monitoring import CancelPolicy, cancel_task

from faults.tier1.app import instance
from faults.tier1.harness.db import (
    find_worker_listen_backends,
    terminate_backends,
    wait_for_tasks_terminal,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

MARKER_STARTED_TIMEOUT_S = 30.0
LISTENER_DROP_WAIT_S = 3.0
LISTENER_DROP_POLL_S = 0.1
TASK_TERMINAL_TIMEOUT_S = 20.0
CANCEL_READ_MARGIN_S = 2.5
LISTENER_LOSS_MARKERS = (
    'the listener lost its connection',
    'the listener connection failed',
    'the listener connection closed',
    'the listener probe failed',
)
LISTENER_RECONNECT_MARKER = 'the listener reconnected'


def _has_listener_loss(logs: str) -> bool:
    return any(marker in logs for marker in LISTENER_LOSS_MARKERS)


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
        # Cancel cleanly so shared invariants pass, then record INCONCLUSIVE.
        await cancel_task(instance.app, handle_a.task_id, policy=CancelPolicy.INCLUDE_RUNNING)
        wait_for_tasks_terminal(
            fault_env.direct_db_url,
            [task_id_a],
            timeout_s=TASK_TERMINAL_TIMEOUT_S,
        )
        record = RowRecord(
            row='L16',
            fault='pg_terminate_backend on verified LISTEN connection + isolated BeatMisses fallback',
            invariant='Cancel reaches running task body within one beat interval + cancel read bound (cancel_router.rs:13-21,219-230)',
            clients='Python',
            precondition='Task checks runtime.cancel_state(); runner heartbeats active',
            verdict='INCONCLUSIVE',
            calibrated=False,
            summary='No pg_stat_activity backend matching LISTEN query found on fault_worker_session',
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            metrics={'case_16a_listen_backends': []},
        )
        fault_env.verify_and_record(record, expected_task_ids=[task_id_a])
        return

    t_since_a = int(time.time()) - 1
    fault_env.mark_fault_injected('L16 pg_terminate_backend on LISTEN + BeatMisses isolation')
    terminated_a = terminate_backends(
        fault_env.direct_db_url,
        [int(b['pid']) for b in listen_backends_a],
    )
    terminated_a_ok = any(ok for _, ok in terminated_a)

    t_cancel_a_wall = time.time()
    cancelled_a = await cancel_task(
        instance.app,
        handle_a.task_id,
        policy=CancelPolicy.INCLUDE_RUNNING,
    )
    assert is_ok(cancelled_a), f'16A cancel_task refused: {cancelled_a!r}'

    seen_a = fault_env.wait_marker(run_id_a, 'cancelled_seen.json', timeout_s=seen_timeout_s)
    latency_a_s = round(float(seen_a['ts_wall']) - t_cancel_a_wall, 3)
    [row_a] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id_a],
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )
    logs_a = fault_env.docker.logs('worker', since=t_since_a, tail='all')
    listener_drop_a = _has_listener_loss(logs_a)
    listener_reconnected_a = LISTENER_RECONNECT_MARKER in logs_a

    # ------------------------------------------------------------------
    # Sub-case 16B: Keep listener DOWN (disable worker-session-pg) so only
    # RouterStep::BeatMisses can deliver cancel (cancel_router.rs:227-230).
    # Start a fresh worker so 16A reconnect logs cannot alias into 16B.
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

    await asyncio.sleep(1.1)
    t_since_b = int(time.time())
    listener_drop_b = False
    reconnected_before_cancel_b = False
    try:
        # Cut worker-session-pg so the listener disconnects and cannot reconnect,
        # while worker-pg remains enabled for runner heartbeats.
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        drop_deadline = time.monotonic() + LISTENER_DROP_WAIT_S
        while time.monotonic() < drop_deadline:
            logs_b_pre = fault_env.docker.logs('worker', since=t_since_b, tail='all')
            if _has_listener_loss(logs_b_pre):
                listener_drop_b = True
                break
            await asyncio.sleep(LISTENER_DROP_POLL_S)

        t_cancel_b_wall = time.time()
        cancelled_b = await cancel_task(
            instance.app,
            handle_b.task_id,
            policy=CancelPolicy.INCLUDE_RUNNING,
        )
        assert is_ok(cancelled_b), f'16B cancel_task refused: {cancelled_b!r}'

        # Wait for cancel delivery *while worker-session-pg is still disabled*.
        seen_b = fault_env.wait_marker(run_id_b, 'cancelled_seen.json', timeout_s=seen_timeout_s)
        latency_b_s = round(float(seen_b['ts_wall']) - t_cancel_b_wall, 3)

        logs_b_post = fault_env.docker.logs('worker', since=t_since_b, tail='all')
        listener_drop_b = listener_drop_b or _has_listener_loss(logs_b_post)
        reconnected_before_cancel_b = LISTENER_RECONNECT_MARKER in logs_b_post
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    [row_b] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id_b],
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )

    ok_16a = (
        row_a.status == 'CANCELLED'
        and row_a.error_code == 'TASK_CANCELLED'
        and seen_a.get('cause') == 'OPERATOR'
        and latency_a_s <= allowed_latency_s
    )
    ok_16b = (
        row_b.status == 'CANCELLED'
        and row_b.error_code == 'TASK_CANCELLED'
        and seen_b.get('cause') == 'OPERATOR'
        and latency_b_s <= allowed_latency_s
    )
    fault_proven_a = terminated_a_ok and listener_drop_a
    beat_miss_isolated_b = listener_drop_b and not reconnected_before_cancel_b

    if not (ok_16a and ok_16b):
        verdict: Verdict = 'RED'
    elif not (fault_proven_a and beat_miss_isolated_b):
        verdict = 'INCONCLUSIVE'
    else:
        verdict = 'GREEN'

    summary = (
        f'16A (pg_terminate_backend LISTEN pid={[b["pid"] for b in listen_backends_a]}): '
        f'dropped={listener_drop_a} reconnected={listener_reconnected_a} '
        f'cancel={latency_a_s}s (<= {allowed_latency_s}s); '
        f'16B (BeatMisses isolated, session proxy disabled): '
        f'dropped={listener_drop_b} reconnected_before_cancel={reconnected_before_cancel_b} '
        f'cancel={latency_b_s}s (<= {allowed_latency_s}s, hb={fault_env.timing.runner_heartbeat_s}s)'
    )
    record = RowRecord(
        row='L16',
        fault='pg_terminate_backend on verified LISTEN connection + isolated BeatMisses fallback (listener kept down)',
        invariant='Cancel reaches running task body within one beat interval + cancel read bound (via Gap reconnect or BeatMisses, cancel_router.rs:13-21,219-230)',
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
                'listener_drop_logged': listener_drop_a,
                'listener_reconnected_logged': listener_reconnected_a,
                'delivery_latency_s': latency_a_s,
                'cancel_cause': seen_a.get('cause'),
                'status': row_a.status,
                'error_code': row_a.error_code,
            },
            'case_16b_beat_misses_isolated': {
                'task_id': task_id_b,
                'listener_drop_logged': listener_drop_b,
                'reconnected_before_cancel': reconnected_before_cancel_b,
                'delivery_latency_s': latency_b_s,
                'cancel_cause': seen_b.get('cause'),
                'status': row_b.status,
                'error_code': row_b.error_code,
            },
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[task_id_a, task_id_b])
