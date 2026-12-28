"""Fault Row L16: Kill ``LISTEN`` backend + session-cut cancel recovery.

Exercises both cancel-delivery paths on the live worker with external proof:
- 16A: ``pg_terminate_backend`` on the verified ``LISTEN "perennial_task_cancel"``
  session backend, proving ``0`` active ``LISTEN`` backends before calling
  ``cancel_task(..., CancelPolicy.INCLUDE_RUNNING)`` and confirming listener
  reconnect plus bounded cancel delivery.
- 16B-control (no-cancel control): disables Toxiproxy ``worker-session-pg`` so
  ``0`` session backends exist, holds without cancelling while the worker's
  main-path beats keep landing, and proves the running task is not cancelled.
- 16B-cancel (session-cut stop-poll fallback): on a fresh worker with
  ``worker-session-pg`` disabled and ``0`` session backends, calls
  ``cancel_task`` while the listener is down, proves the cancel does not reach
  the body while the session path is cut, then restores ``worker-session-pg``
  and proves the stop poll reaches the body within one beat interval after the
  session path answers again.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final

import pytest

import perennial

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.harness.db import (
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
CANCEL_DOWN_OBSERVE_S: Final = 2.0
CANCEL_DOWN_POLL_S: Final = 0.05
CONTROL_HOLD_MIN_S: Final = 2.0
CONTROL_HEARTBEAT_EXTRA_S: Final = 2.0


async def _cancel_task(handle: object) -> bool:
    outcome = await instance.app.cancel(
        handle.ref,
        scope=perennial.CancelScope.STOP_IF_RUNNING,
        reason='l16 fault probe',
    )
    return isinstance(outcome, (perennial.Applied, perennial.AlreadyInTargetState))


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
    control_hold_s = max(
        CONTROL_HOLD_MIN_S,
        fault_env.timing.runner_heartbeat_s + CONTROL_HEARTBEAT_EXTRA_S,
    )

    # ------------------------------------------------------------------
    # Sub-case 16A: Kill the verified LISTEN "perennial_task_cancel" backend.
    # ------------------------------------------------------------------
    run_id_a = fault_env.new_run_id('l16a')
    sent_a = await send_task(
        instance.fault_l16_cancellable,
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
                cancel_while_listener_down_b=False,
                session_backends_at_cancel_b=0,
                no_cancel_before_restore_b=False,
                status_b='',
                error_code_b=None,
                cancel_cause_b=None,
                latency_b_s=0.0,
                allowed_latency_s=allowed_latency_s,
                control_pre_listen_count_b=0,
                control_listener_dropped_b=False,
                control_proxy_disabled_b=False,
                control_session_backends_b=0,
                control_task_still_running_b=False,
                control_beats_delta_b=0,
            ),
        )
        record = RowRecord(
            row='L16',
            fault='pg_terminate_backend on verified LISTEN connection + session-cut cancel recovery',
            invariant='Cancel reaches running task body within one beat interval + cancel read bound',
            clients='Python',
            precondition='Worker LISTEN "perennial_task_cancel" session visible in pg_stat_activity',
            verdict=decision.verdict,
            calibrated=False,
            summary=(
                f'NOT_EXERCISED: no LISTEN "perennial_task_cancel" session found in pg_stat_activity '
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
    # the listener drops, main-path beats land, and the running task is not
    # cancelled while the session path is cut.
    # ------------------------------------------------------------------
    fault_env.clear_fault_injected()
    await fault_env.start_worker_ready(prior_worker_expectation=ExitExpectation.CLEAN_STOP)
    run_id_ctrl = fault_env.new_run_id('l16b_ctrl')
    sent_ctrl = await send_task(
        instance.fault_l16_cancellable,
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
    control_task_still_running = False
    control_beats_delta = 0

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
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    cancelled_ctrl = await _cancel_task(handle_ctrl)
    assert cancelled_ctrl, f'16B control cleanup cancel refused: {cancelled_ctrl!r}'
    await wait_task_handle_detail(
        instance.app,
        handle_ctrl,
        timeout_s=TASK_TERMINAL_TIMEOUT_S,
    )

    # ------------------------------------------------------------------
    # Sub-case 16B-cancel: Disable worker-session-pg so the listener is down
    # and no session backend exists. Cancel while the session path is cut,
    # prove the body does not see the cancel before the session path returns,
    # then restore it and require stop-poll delivery within one beat interval.
    # ------------------------------------------------------------------
    fault_env.clear_fault_injected()
    await fault_env.start_worker_ready(prior_worker_expectation=ExitExpectation.CLEAN_STOP)
    run_id_b = fault_env.new_run_id('l16b')
    sent_b = await send_task(
        instance.fault_l16_cancellable,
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
    cancel_while_listener_down_b = False
    session_backends_at_cancel_b: list[dict[str, object]] = []
    no_cancel_before_restore_b = False
    t_restore_b_wall = 0.0
    try:
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        fault_env.mark_fault_injected('L16B session-cut cancel recovery with worker-session-pg disabled')
        listener_dropped_b = wait_listen_backends_gone(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            timeout_s=LISTENER_DROP_WAIT_S,
        )
        proxy_info_at_cancel = fault_env.toxiproxy.get_proxy('worker-session-pg')
        cancel_while_listener_down_b = not bool(proxy_info_at_cancel.get('enabled', True))
        session_backends_at_cancel_b = find_worker_listen_backends(
            fault_env.direct_db_url,
            session_app_name='fault_worker_session',
            require_listen_query=False,
        )

        cancelled_b = await _cancel_task(handle_b)
        assert cancelled_b, f'16B cancel_task refused: {cancelled_b!r}'

        observe_deadline = time.monotonic() + CANCEL_DOWN_OBSERVE_S
        while time.monotonic() < observe_deadline:
            if fault_env.read_marker_if_exists(run_id_b, 'cancelled_seen.json') is not None:
                break
            remaining = observe_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(CANCEL_DOWN_POLL_S, remaining))
        no_cancel_before_restore_b = (
            fault_env.read_marker_if_exists(run_id_b, 'cancelled_seen.json') is None
        )
        proxy_info_before_restore = fault_env.toxiproxy.get_proxy('worker-session-pg')
        cancel_while_listener_down_b = cancel_while_listener_down_b and not bool(
            proxy_info_before_restore.get('enabled', True),
        )
    finally:
        t_restore_b_wall = time.time()
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)

    seen_b = await asyncio.to_thread(
        fault_env.wait_marker,
        run_id_b,
        'cancelled_seen.json',
        timeout_s=seen_timeout_s,
    )
    latency_b_s = round(float(seen_b['ts_wall']) - t_restore_b_wall, 3)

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
            cancel_while_listener_down_b=cancel_while_listener_down_b,
            session_backends_at_cancel_b=len(session_backends_at_cancel_b),
            no_cancel_before_restore_b=no_cancel_before_restore_b,
            status_b=detail_b.task_row.status,
            error_code_b=detail_b.task_row.error_code,
            cancel_cause_b=str(seen_b.get('cause')) if seen_b.get('cause') is not None else None,
            latency_b_s=latency_b_s,
            allowed_latency_s=allowed_latency_s,
            control_pre_listen_count_b=len(control_listen_pre),
            control_listener_dropped_b=control_listener_dropped,
            control_proxy_disabled_b=control_proxy_disabled,
            control_session_backends_b=len(control_session_backends),
            control_task_still_running_b=control_task_still_running,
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
        f'beats_delta={control_beats_delta}; '
        f'16B-cancel (session proxy disabled, no_cancel_before_restore={no_cancel_before_restore_b}): '
        f'dropped={listener_dropped_b} cancel_while_listener_down={cancel_while_listener_down_b} '
        f'session_backends_at_cancel={len(session_backends_at_cancel_b)} '
        f'cancel_after_restore={latency_b_s}s (<= {allowed_latency_s}s, hb={fault_env.timing.runner_heartbeat_s}s)'
        f'{reason_suffix}'
    )
    record = RowRecord(
        row='L16',
        fault='pg_terminate_backend on verified LISTEN connection + 16B no-cancel control + session-cut cancel recovery',
        invariant='Cancel reaches running task body within one beat interval + cancel read bound after the session path answers again',
        clients='Python',
        precondition='Task checks runtime.cancel_state(); runner beats active; separate session URL through worker-session-pg',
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
                'task_still_running': control_task_still_running,
                'beats_delta': control_beats_delta,
            },
            'case_16b_session_cut_cancel': {
                'task_id': task_id_b,
                'pre_listen_pids': [int(b['pid']) for b in listen_backends_b_pre],
                'listener_dropped': listener_dropped_b,
                'cancel_while_listener_down': cancel_while_listener_down_b,
                'session_backends_at_cancel': len(session_backends_at_cancel_b),
                'no_cancel_before_restore': no_cancel_before_restore_b,
                'delivery_latency_after_restore_s': latency_b_s,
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
