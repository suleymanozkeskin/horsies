"""Fault Row L40: PostgreSQL ``max_connections`` exhaustion during load.

Covers cells ``worker-fails-closed/conn-exhaust`` and
``connection-bounds/exhaust`` with two consecutive subcases against real
PostgreSQL ``SQLSTATE 53300`` (``too many clients already``) saturation:

1. ``below_w``: side connections saturate ``max_connections`` and evict
   existing worker backends for a duration strictly below both
   ``outage_tolerance`` and the fail-closed window ``W``. While exhausted:
   - Two ``ISOLATED`` tasks return (``returning.json`` markers written during
     exhaustion) — their ends must ride out the exhaustion with zero lost ends.
   - A fresh unpooled producer ``Horsies`` client calls ``send_async`` and must
     receive retryable ``TaskSendEnqueueFailed(retryable=True)``.
   - The worker must stay alive (no premature fail-closed below ``W``).
   - After releasing hog connections, both tasks complete on attempt 1 and a
     post-release send from the fresh producer succeeds.

2. ``past_w``: while an ``ISOLATED`` ticking task (``fault_l7_blackhole``) runs,
   side connections saturate ``max_connections`` and evict worker backends past
   ``W``:
   - A fresh unpooled producer ``send_async`` fails with retryable
     ``TaskSendEnqueueFailed(retryable=True)``.
   - The worker kills its held child (verified via closed ``ChildProcState``
     and first-seen-gone wall timestamp) and exits fail-closed within bound
     while exhaustion is still active.
   - After releasing hog connections, ``reaper`` recovers attempt 2 to
     ``COMPLETED`` with ``child_gone_wall_s`` strictly before attempt 2's
     public start timestamp by at least ``STOP_BEFORE_START_MIN_MARGIN_S``
     and a single fenced commit, and a post-release send succeeds.

Single-kernel-clock assumption: ``child_gone_wall_s`` (runner ``time.time()``),
PostgreSQL ``attempts[1].started_at``, and child tick ``ts_wall`` share one
Linux host kernel clock across sibling containers (valid on Linux CI / lab
hosts, not across independent VM clocks).
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final
from uuid import UUID

import pytest

from horsies import (
    Horsies,
    Ok,
    Result,
    TaskError,
    TaskSendEnqueueFailed,
    is_err,
    is_ok,
)

from faults.tier1.app import instance
from faults.tier1.app.config import build_app_config
from faults.tier1.app.instance import fault_l1_finalize, fault_l7_blackhole
from faults.tier1.harness.db import (
    PG_TOO_MANY_CONNECTIONS_SQLSTATE,
    ConnectionExhaustionHog,
    fetch_external_write_summary,
)
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    read_task_detail,
    wait_task_handle_detail,
    wait_tasks_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L40BelowWObservation,
    L40Observation,
    L40PastWObservation,
    decide_l40_verdict,
)
from faults.tier1.tests.conftest import FaultEnv

WORKER_APP_NAMES: Final[tuple[str, str]] = ('fault_worker', 'fault_worker_session')
BELOW_W_TASK_COUNT: Final = 2
BELOW_W_HOLD_TIMEOUT_S: Final = 45.0
BELOW_W_READY_TIMEOUT_S: Final = 30.0
BELOW_W_RETURNING_TIMEOUT_S: Final = 10.0
BELOW_W_FAST_HOLD_S: Final = 4.5
BELOW_W_DEFAULT_HOLD_S: Final = 15.0
BELOW_W_OUTAGE_SAFETY_MARGIN_S: Final = 2.0
BELOW_W_DRAIN_TIMEOUT_S: Final = 45.0

PAST_W_ATTEMPT1_MIN_S: Final = 120.0
PAST_W_ATTEMPT1_MARGIN_S: Final = 60.0
PAST_W_INITIAL_TICKS_MIN: Final = 3
PAST_W_INITIAL_TICKS_TIMEOUT_S: Final = 30.0
PAST_W_HOLD_MARGIN_S: Final = 15.0
PAST_W_CHILD_KILL_MARGIN_S: Final = 15.0
PAST_W_POLL_S: Final = 0.25
PAST_W_RECOVERY_WAIT_MIN_S: Final = 110.0
PAST_W_RECOVERY_WAIT_MARGIN_S: Final = 60.0
STOP_BEFORE_START_MIN_MARGIN_S: Final = 0.5
FOLLOWUP_TIMEOUT_S: Final = 30.0
POST_FAULT_SETTLE_S: Final = 0.5


class L40CleanupError(RuntimeError):
    """Raised when L40 post-subcase connection hog release fails."""


def _make_fresh_producer(db_url: str, *, app_suffix: str) -> tuple[Horsies, Any]:
    """Create an unwarmed single-slot producer ``Horsies`` app targeting ``db_url``."""
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name=fault_l40_prod_{app_suffix}')
    url = f'{base}?{"&".join(parts)}'
    cfg = build_app_config(
        db_url=url,
        session_db_url=url,
        pool_pre_ping=True,
        pool_size=1,
        max_overflow=0,
    )
    app = Horsies(cfg)

    @app.task(name='fault_echo')
    def probe_echo(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    return app, probe_echo


async def _probe_send_during_exhaustion(
    db_url: str,
    *,
    tag: str,
) -> tuple[bool, str]:
    """Call ``send_async`` on a fresh unwarmed producer; return ``(retryable_err, repr)``."""
    probe_app, probe_echo = _make_fresh_producer(db_url, app_suffix=f'{tag}_exhaust')
    try:
        res = await probe_echo.send_async(label=f'l40_{tag}_exhaust')
        if is_err(res):
            err = res.err_value
            retryable = isinstance(err, TaskSendEnqueueFailed) and bool(err.retryable)
            return retryable, repr(err)
        return False, f'unexpected_ok:{res.ok_value.task_id}'
    finally:
        await probe_app.get_broker().close_async()


async def _probe_send_after_release(
    db_url: str,
    *,
    tag: str,
    tracked_ids: list[str],
) -> bool:
    """Confirm a fresh producer can send and complete a task after hog release."""
    probe_app, probe_echo = _make_fresh_producer(db_url, app_suffix=f'{tag}_post')
    try:
        res = await probe_echo.send_async(label=f'l40_{tag}_post')
        if not is_ok(res):
            return False
        tid = res.ok_value.task_id
        tracked_ids.append(str(tid))
        try:
            details = await wait_tasks_detail(
                instance.app,
                [tid],
                timeout_s=FOLLOWUP_TIMEOUT_S,
            )
        except TimeoutError:
            return False
        return len(details) == 1 and details[0].task_row.status == 'COMPLETED'
    finally:
        await probe_app.get_broker().close_async()


async def _run_below_w(
    env: FaultEnv,
    *,
    tracked_ids: list[str],
) -> tuple[dict[str, Any], L40BelowWObservation]:
    env.clear_fault_injected()
    run_id = env.new_run_id('l40_below_w')
    await env.start_worker_ready()
    worker_started_at = env.docker.inspect('worker').started_at

    task_ids: list[UUID] = []
    case_ids = [f'bw_{i}' for i in range(BELOW_W_TASK_COUNT)]
    for cid in case_ids:
        sent = await fault_l1_finalize.send_async(
            run_id=run_id,
            case_id=cid,
            hold_timeout_s=BELOW_W_HOLD_TIMEOUT_S,
        )
        assert is_ok(sent), sent
        tid = sent.ok_value.task_id
        task_ids.append(tid)
        tracked_ids.append(str(tid))

    await asyncio.to_thread(
        env.wait_all_markers,
        run_id,
        [f'{cid}_ready.json' for cid in case_ids],
        timeout_s=BELOW_W_READY_TIMEOUT_S,
    )

    outage_tol_s = env.timing.outage_tolerance_ms / 1_000.0
    target_hold_s = min(
        BELOW_W_DEFAULT_HOLD_S if env.timing.name == 'default-bounds' else BELOW_W_FAST_HOLD_S,
        max(2.0, outage_tol_s - BELOW_W_OUTAGE_SAFETY_MARGIN_S),
    )

    hog = ConnectionExhaustionHog(env.direct_db_url)
    cleanup_errors: list[str] = []
    returning_seen = 0
    producer_retryable = False
    producer_err_repr = ''
    worker_running_during = False
    probe_53300_end: str | None = None
    try:
        snap = await asyncio.to_thread(
            hog.fill_and_evict_worker,
            worker_app_names=WORKER_APP_NAMES,
        )
        t_exhaust = time.monotonic()
        env.mark_fault_injected('L40 below_w max_connections exhaustion')

        for cid in case_ids:
            env.write_gate(run_id, f'{cid}_go')

        try:
            returning_markers = await asyncio.to_thread(
                env.wait_all_markers,
                run_id,
                [f'{cid}_returning.json' for cid in case_ids],
                timeout_s=BELOW_W_RETURNING_TIMEOUT_S,
            )
            returning_seen = len(returning_markers)
        except TimeoutError:
            returning_seen = sum(
                1
                for cid in case_ids
                if env.read_marker_if_exists(run_id, f'{cid}_returning.json') is not None
            )

        producer_retryable, producer_err_repr = await _probe_send_during_exhaustion(
            env.direct_db_url,
            tag='below_w',
        )

        remaining = target_hold_s - (time.monotonic() - t_exhaust)
        if remaining > 0.0:
            await asyncio.sleep(remaining)

        probe_53300_end = await asyncio.to_thread(hog.probe_exhausted_sqlstate)
        _, worker_backends_end = await asyncio.to_thread(hog.active_counts, WORKER_APP_NAMES)
        worker_state_during = env.docker.inspect('worker')
        worker_running_during = (
            worker_state_during.running and worker_state_during.started_at == worker_started_at
        )
        hold_duration_s = round(time.monotonic() - t_exhaust, 2)
    finally:
        try:
            await asyncio.to_thread(hog.release_all)
        except Exception as exc:
            cleanup_errors.append(f'below_w release_all: {exc}')

    if cleanup_errors:
        raise L40CleanupError('; '.join(cleanup_errors))

    drain_timed_out = False
    try:
        details = await wait_tasks_detail(
            instance.app,
            task_ids,
            timeout_s=BELOW_W_DRAIN_TIMEOUT_S,
        )
    except TimeoutError:
        drain_timed_out = True
        details = []
        for tid in task_ids:
            detail = await read_task_detail(instance.app, tid)
            if detail is not None:
                details.append(detail)

    completed_single = sum(
        1
        for d in details
        if d.task_row.status == 'COMPLETED'
        and len(d.attempts) == 1
        and all(a.error_code != 'WORKER_CRASHED' for a in d.attempts)
    )
    worker_state_after = env.docker.inspect('worker')
    worker_running_throughout = (
        worker_running_during
        and worker_state_after.running
        and worker_state_after.started_at == worker_started_at
    )
    post_release_ok = await _probe_send_after_release(
        env.direct_db_url,
        tag='below_w',
        tracked_ids=tracked_ids,
    )

    exhaustion_53300 = (
        snap.exhaustion_sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE
        and probe_53300_end == PG_TOO_MANY_CONNECTIONS_SQLSTATE
    )
    worker_backends_zero = snap.worker_backends_remaining == 0 and worker_backends_end == 0

    metrics: dict[str, Any] = {
        'max_connections': snap.max_connections,
        'active_connections': snap.active_connections,
        'hog_connections': snap.hog_connections,
        'exhaustion_sqlstate_start': snap.exhaustion_sqlstate,
        'exhaustion_sqlstate_end': probe_53300_end,
        'worker_backends_start': snap.worker_backends_remaining,
        'worker_backends_end': worker_backends_end,
        'returning_during_exhaustion': returning_seen,
        'expected_returning': BELOW_W_TASK_COUNT,
        'hold_duration_s': hold_duration_s,
        'fail_closed_window_s': env.timing.fail_closed_window_s,
        'producer_send_failed_retryable': producer_retryable,
        'producer_send_error': producer_err_repr,
        'worker_running_throughout': worker_running_throughout,
        'drain_timed_out': drain_timed_out,
        'completed_single_attempt': completed_single,
        'post_release_send_succeeded': post_release_ok,
    }
    obs = L40BelowWObservation(
        exhaustion_53300_proven=exhaustion_53300,
        worker_backends_zero_during_exhaustion=worker_backends_zero,
        returning_during_exhaustion_count=returning_seen,
        expected_returning_count=BELOW_W_TASK_COUNT,
        hold_duration_s=hold_duration_s,
        fail_closed_window_s=env.timing.fail_closed_window_s,
        producer_send_failed_retryable=producer_retryable,
        worker_running_throughout=worker_running_throughout,
        completed_single_attempt_count=completed_single,
        post_release_send_succeeded=post_release_ok,
        drain_timed_out=drain_timed_out,
    )
    return metrics, obs


async def _run_past_w(
    env: FaultEnv,
    *,
    tracked_ids: list[str],
) -> tuple[dict[str, Any], L40PastWObservation]:
    env.clear_fault_injected()
    run_id = env.new_run_id('l40_past_w')
    await env.start_worker_ready()

    attempt1_max_s = max(
        PAST_W_ATTEMPT1_MIN_S,
        env.timing.running_stale_s + PAST_W_ATTEMPT1_MARGIN_S,
    )
    sent = await fault_l7_blackhole.send_async(
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)
    tracked_ids.append(task_id)

    initial_ticks = await asyncio.to_thread(
        env.wait_jsonl_count,
        run_id,
        'ticks_attempt_1.jsonl',
        min_count=PAST_W_INITIAL_TICKS_MIN,
        timeout_s=PAST_W_INITIAL_TICKS_TIMEOUT_S,
    )
    child_pid = int(initial_ticks[0]['pid'])

    fail_closed_bound_s = max(
        env.timing.fail_closed_window_s,
        env.timing.liveness_regain_bound_s,
    )
    hold_budget_s = fail_closed_bound_s + PAST_W_HOLD_MARGIN_S
    child_kill_upper_bound_s = (
        min(env.timing.fail_closed_window_s, env.timing.liveness_regain_bound_s)
        + PAST_W_CHILD_KILL_MARGIN_S
    )

    hog = ConnectionExhaustionHog(env.direct_db_url)
    cleanup_errors: list[str] = []
    worker_exited_during_fault = False
    time_to_worker_exit_s: float | None = None
    worker_state_during = env.docker.inspect('worker')
    child_state_during: ChildProcState = ChildProcState.NOT_SAMPLED
    child_gone_wall_s: float | None = None
    producer_retryable = False
    producer_err_repr = ''
    probe_53300_end: str | None = None
    worker_backends_end = 0
    t_fault_wall = time.time()
    t_fault = time.monotonic()
    try:
        snap = await asyncio.to_thread(
            hog.fill_and_evict_worker,
            worker_app_names=WORKER_APP_NAMES,
        )
        t_fault_wall = time.time()
        t_fault = time.monotonic()
        env.mark_fault_injected('L40 past_w max_connections exhaustion')

        producer_retryable, producer_err_repr = await _probe_send_during_exhaustion(
            env.direct_db_url,
            tag='past_w',
        )

        deadline = t_fault + hold_budget_s
        last_top_up = t_fault
        while time.monotonic() < deadline:
            now = time.monotonic()
            if now - last_top_up >= 1.0:
                await asyncio.to_thread(hog.top_up)
                last_top_up = now
            state = await asyncio.to_thread(env.docker.inspect, 'worker')
            worker_state_during = state
            if not state.running:
                worker_exited_during_fault = True
                time_to_worker_exit_s = round(time.monotonic() - t_fault, 2)
                if child_gone_wall_s is None:
                    child_gone_wall_s = time.time()
                if child_state_during in (ChildProcState.NOT_SAMPLED, ChildProcState.RUNNING):
                    child_state_during = ChildProcState.GONE
                break
            sampled = await asyncio.to_thread(
                env.docker.sample_proc_state,
                'worker',
                child_pid,
            )
            child_state_during = sampled
            if sampled in (ChildProcState.GONE, ChildProcState.STOPPED_OR_ZOMBIE) and child_gone_wall_s is None:
                child_gone_wall_s = time.time()
            await asyncio.sleep(PAST_W_POLL_S)

        await asyncio.to_thread(hog.top_up)
        probe_53300_end = await asyncio.to_thread(hog.probe_exhausted_sqlstate)
        _, worker_backends_end = await asyncio.to_thread(hog.active_counts, WORKER_APP_NAMES)
        hold_duration_s = round(time.monotonic() - t_fault, 2)
    finally:
        if worker_exited_during_fault:
            env.record_worker_exit(
                'worker',
                worker_state_during,
                expectation=ExitExpectation.FAIL_CLOSED,
            )
        try:
            await asyncio.to_thread(hog.release_all)
        except Exception as exc:
            cleanup_errors.append(f'past_w release_all: {exc}')

    if cleanup_errors:
        raise L40CleanupError('; '.join(cleanup_errors))

    await env.start_reaper_ready()
    recovery_wait_s = max(
        PAST_W_RECOVERY_WAIT_MIN_S,
        env.timing.running_stale_s + PAST_W_RECOVERY_WAIT_MARGIN_S,
    )
    recovered = True
    try:
        _, detail = await wait_task_handle_detail(
            instance.app,
            handle,
            timeout_s=recovery_wait_s,
        )
    except TimeoutError:
        recovered = False
        detail = await read_task_detail(instance.app, handle.task_id)
    t_recovered = time.monotonic()
    await asyncio.sleep(POST_FAULT_SETTLE_S)

    post_release_ok = await _probe_send_after_release(
        env.direct_db_url,
        tag='past_w',
        tracked_ids=tracked_ids,
    )

    ticks_1 = env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    ticks_2 = env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')
    attempt1_finished_marker = env.read_marker_if_exists(run_id, 'attempt_1_finished.json')
    last_tick_1 = max((float(t['ts_wall']) for t in ticks_1), default=0.0)
    first_tick_2 = min((float(t['ts_wall']) for t in ticks_2), default=0.0) if ticks_2 else None
    child_stopped_after_fault_s = (
        round(last_tick_1 - t_fault_wall, 2) if ticks_1 else None
    )

    attempt2_db_start_s: float | None = None
    if detail is not None:
        for att in detail.attempts:
            if att.attempt == 2 and att.started_at is not None:
                attempt2_db_start_s = att.started_at.timestamp()
                break
    start_candidates = [
        ts for ts in (attempt2_db_start_s, first_tick_2) if ts is not None
    ]
    attempt2_start_wall_s = min(start_candidates) if start_candidates else None
    stop_to_a2_start_s = (
        round(attempt2_start_wall_s - child_gone_wall_s, 3)
        if (attempt2_start_wall_s is not None and child_gone_wall_s is not None)
        else None
    )

    ext = fetch_external_write_summary(env.direct_db_url, task_id)
    fenced_commits = tuple(int(c['attempt']) for c in ext['committed'])
    attempt_nums = tuple(a.attempt for a in detail.attempts) if detail is not None else ()
    recovered_status = detail.task_row.status if detail is not None else None
    exit_code_final = worker_state_during.exit_code if worker_exited_during_fault else None

    exhaustion_53300 = (
        snap.exhaustion_sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE
        and probe_53300_end == PG_TOO_MANY_CONNECTIONS_SQLSTATE
    )
    worker_backends_zero = snap.worker_backends_remaining == 0 and worker_backends_end == 0

    metrics: dict[str, Any] = {
        'task_id': task_id,
        'child_pid': child_pid,
        'max_connections': snap.max_connections,
        'active_connections': snap.active_connections,
        'hog_connections': snap.hog_connections,
        'exhaustion_sqlstate_start': snap.exhaustion_sqlstate,
        'exhaustion_sqlstate_end': probe_53300_end,
        'worker_backends_start': snap.worker_backends_remaining,
        'worker_backends_end': worker_backends_end,
        'hold_duration_s': hold_duration_s,
        'producer_send_failed_retryable': producer_retryable,
        'producer_send_error': producer_err_repr,
        'child_state_during_fault': child_state_during.value,
        'child_gone_wall_s': child_gone_wall_s,
        'attempt2_db_start_wall_s': attempt2_db_start_s,
        'attempt2_first_tick_wall_s': first_tick_2,
        'attempt2_start_wall_s': attempt2_start_wall_s,
        'stop_to_attempt2_start_s': stop_to_a2_start_s,
        'stop_before_start_min_margin_s': STOP_BEFORE_START_MIN_MARGIN_S,
        'attempt1_finished_normally': attempt1_finished_marker is not None,
        'child_stopped_after_fault_s': child_stopped_after_fault_s,
        'child_kill_upper_bound_s': child_kill_upper_bound_s,
        'worker_exited_during_fault': worker_exited_during_fault,
        'time_to_worker_exit_s': time_to_worker_exit_s,
        'worker_exit_code': exit_code_final,
        'recovered': recovered,
        'time_to_recovery_s': round(t_recovered - t_fault, 2),
        'status': recovered_status,
        'attempts': list(attempt_nums),
        'fenced_commits': list(fenced_commits),
        'post_release_send_succeeded': post_release_ok,
    }
    obs = L40PastWObservation(
        exhaustion_53300_proven=exhaustion_53300,
        worker_backends_zero_during_exhaustion=worker_backends_zero,
        producer_send_failed_retryable=producer_retryable,
        child_state_during_fault=child_state_during,
        child_gone_wall_s=child_gone_wall_s,
        attempt2_start_wall_s=attempt2_start_wall_s,
        stop_before_start_min_margin_s=STOP_BEFORE_START_MIN_MARGIN_S,
        attempt1_finished_normally=attempt1_finished_marker is not None,
        child_stopped_after_fault_s=child_stopped_after_fault_s,
        child_kill_upper_bound_s=child_kill_upper_bound_s,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=exit_code_final,
        recovered=recovered,
        recovered_status=recovered_status,
        recovered_attempts=attempt_nums,
        fenced_commits=fenced_commits,
        post_release_send_succeeded=post_release_ok,
    )
    return metrics, obs


@pytest.mark.fault_row('L40')
@pytest.mark.asyncio(loop_scope='session')
async def test_l40_connection_exhaustion(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    tracked_ids: list[str] = []

    below_metrics: dict[str, Any] = {}
    past_metrics: dict[str, Any] = {}
    below_obs: L40BelowWObservation | None = None
    past_obs: L40PastWObservation | None = None

    try:
        below_metrics, below_obs = await _run_below_w(fault_env, tracked_ids=tracked_ids)
    except Exception as exc:
        below_metrics = {'setup_error': f'{type(exc).__name__}: {exc}'}
        below_obs = L40BelowWObservation(
            exhaustion_53300_proven=False,
            worker_backends_zero_during_exhaustion=False,
            returning_during_exhaustion_count=0,
            expected_returning_count=BELOW_W_TASK_COUNT,
            hold_duration_s=0.0,
            fail_closed_window_s=fault_env.timing.fail_closed_window_s,
            producer_send_failed_retryable=False,
            worker_running_throughout=False,
            completed_single_attempt_count=0,
            post_release_send_succeeded=False,
            setup_failed=True,
        )

    try:
        past_metrics, past_obs = await _run_past_w(fault_env, tracked_ids=tracked_ids)
    except Exception as exc:
        past_metrics = {'setup_error': f'{type(exc).__name__}: {exc}'}
        past_obs = L40PastWObservation(
            exhaustion_53300_proven=False,
            worker_backends_zero_during_exhaustion=False,
            producer_send_failed_retryable=False,
            child_state_during_fault=ChildProcState.NOT_SAMPLED,
            child_gone_wall_s=None,
            attempt2_start_wall_s=None,
            stop_before_start_min_margin_s=STOP_BEFORE_START_MIN_MARGIN_S,
            attempt1_finished_normally=False,
            child_stopped_after_fault_s=None,
            child_kill_upper_bound_s=0.0,
            worker_exited_during_fault=False,
            worker_exit_code=None,
            recovered=False,
            recovered_status=None,
            recovered_attempts=(),
            fenced_commits=(),
            post_release_send_succeeded=False,
            setup_failed=True,
        )

    decision = decide_l40_verdict(
        L40Observation(below_w=below_obs, past_w=past_obs),
    )

    summary = (
        f"profile={fault_env.timing.name}; "
        f"below_w: 53300={below_obs.exhaustion_53300_proven}, "
        f"hold={below_metrics.get('hold_duration_s')}s<{below_metrics.get('fail_closed_window_s')}s, "
        f"completed={below_metrics.get('completed_single_attempt')}/{below_metrics.get('expected_returning')} (1 attempt), "
        f"worker_alive={below_metrics.get('worker_running_throughout')}, "
        f"send_retryable={below_metrics.get('producer_send_failed_retryable')}; "
        f"past_w: 53300={past_obs.exhaustion_53300_proven}, "
        f"exit={past_metrics.get('worker_exit_code')}@{past_metrics.get('time_to_worker_exit_s')}s, "
        f"child_state={past_metrics.get('child_state_during_fault')}, "
        f"child_stop=+{past_metrics.get('child_stopped_after_fault_s')}s, "
        f"stop_to_a2_start={past_metrics.get('stop_to_attempt2_start_s')}s, "
        f"send_retryable={past_metrics.get('producer_send_failed_retryable')}, "
        f"recovered={past_metrics.get('status')} attempts={past_metrics.get('attempts')}"
    )
    record = RowRecord(
        row='L40',
        fault='Side client saturates PostgreSQL max_connections (SQLSTATE 53300) below W and past W, then releases',
        invariant=(
            'No lost end and no premature fail-closed below W; fail-closed only past W '
            'with child stopped before attempt 2 starts; fresh producer sends return '
            'retryable errors during exhaustion; clean recovery after release'
        ),
        clients='Python',
        precondition='fail_stale_running=True; fresh producer catches retryable TaskSendEnqueueFailed',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'below_w': below_metrics,
            'past_w': past_metrics,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=tracked_ids,
        final_exit_expectation=ExitExpectation.FAIL_CLOSED,
    )
