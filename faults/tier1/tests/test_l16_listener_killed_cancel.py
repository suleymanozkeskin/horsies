"""Tier 1 Row L16: Kill worker ``LISTEN`` backend, then cancel running task.

Terminates the worker's non-advisory-lock ``session_database`` backend(s) via
``pg_terminate_backend(pid)`` (killing the ``LISTEN`` connection while leaving
the liveness advisory lock intact), then immediately calls
``cancel_task(..., policy=CancelPolicy.INCLUDE_RUNNING)``. Verifies cancel
reaches the task body via the runner-heartbeat beat-miss fallback within one
heartbeat cycle + margin.
"""

from __future__ import annotations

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


@pytest.mark.fault_row('L16')
@pytest.mark.asyncio(loop_scope='session')
async def test_l16_listener_killed_cancel(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l16')
    await fault_env.start_worker_ready()

    max_duration_s = max(60.0, fault_env.timing.runner_heartbeat_s * 4 + 30.0)
    sent = await instance.fault_l16_cancellable.send_async(
        run_id=run_id,
        max_duration_s=max_duration_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    fault_env.wait_marker(run_id, 'started.json', timeout_s=30.0)

    # Locate and terminate the worker's LISTEN backend(s) on session_database.
    listen_backends = find_worker_listen_backends(
        fault_env.direct_db_url,
        session_app_name='fault_worker_session',
    )
    assert len(listen_backends) >= 1, (
        'Expected at least one non-advisory fault_worker_session backend for LISTEN'
    )
    terminated = terminate_backends(
        fault_env.direct_db_url,
        [int(b['pid']) for b in listen_backends],
    )

    # Immediately cancel the running task while LISTEN is dead/reconnecting.
    t_cancel_wall = time.time()
    cancelled = await cancel_task(
        instance.app,
        handle.task_id,
        policy=CancelPolicy.INCLUDE_RUNNING,
    )
    assert is_ok(cancelled), f'cancel_task refused: {cancelled!r}'

    seen_timeout_s = max(20.0, fault_env.timing.runner_heartbeat_s * 3 + 15.0)
    seen = fault_env.wait_marker(run_id, 'cancelled_seen.json', timeout_s=seen_timeout_s)
    delivery_latency_s = round(float(seen['ts_wall']) - t_cancel_wall, 3)

    [row] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [task_id],
        timeout_s=20.0,
    )

    # Beat-miss fallback delivers cancel within ~1 runner_heartbeat_interval_ms + jitter/polling.
    allowed_latency_s = max(4.0, fault_env.timing.runner_heartbeat_s * 2.0 + 3.0)
    ok = (
        row.status == 'CANCELLED'
        and row.error_code == 'TASK_CANCELLED'
        and seen.get('cause') == 'OPERATOR'
        and delivery_latency_s <= allowed_latency_s
    )
    verdict: Verdict = 'GREEN' if ok else 'RED'

    summary = (
        f'killed {len(terminated)} session backend(s); cancel reached body in '
        f'{delivery_latency_s}s (bound <= {allowed_latency_s}s, '
        f'hb_interval={fault_env.timing.runner_heartbeat_s}s); '
        f'status={row.status} ({row.error_code})'
    )
    record = RowRecord(
        row='L16',
        fault='pg_terminate_backend on worker LISTEN connection followed immediately by cancel_task(INCLUDE_RUNNING)',
        invariant='Cancel reaches running task body via heartbeat beat-miss fallback within one beat interval',
        clients='Python',
        precondition='Task checks runtime.cancel_state(); runner heartbeats active',
        verdict=verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_id': task_id,
            'killed_backends': [
                {'pid': b['pid'], 'state': b['state'], 'query': str(b['query'])[:120]}
                for b in listen_backends
            ],
            'terminated': terminated,
            'delivery_latency_s': delivery_latency_s,
            'allowed_latency_s': allowed_latency_s,
            'cancel_cause': seen.get('cause'),
            'status': row.status,
            'error_code': row.error_code,
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[task_id])
