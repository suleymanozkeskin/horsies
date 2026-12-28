"""Fault Row L40: PostgreSQL ``max_connections`` exhaustion during load.

Covers cells ``worker-fails-closed/conn-exhaust`` and
``connection-bounds/exhaust`` with two consecutive subcases against real
PostgreSQL ``max_connections`` saturation (counted at the server via
``pg_stat_activity`` against ``max_connections - reserved_connections`` and
confirmed with ``SQLSTATE 53300``):

1. ``below_w``: side connections saturate ``max_connections`` and evict
   existing worker backends for a duration strictly below both
   ``outage_tolerance`` and the fail-closed window ``W`` (15 s = 10% of W on
   ``default-bounds``; 4.5 s = 18% of W on ``fast``), topping up freed slots
   and sampling ``pg_stat_activity`` every ``HOG_TOP_UP_INTERVAL_S``:
   - Two ``ISOLATED`` tasks return (``returning.json`` markers written during
     exhaustion) — their ends must ride out the exhaustion with zero lost ends.
   - A fresh unpooled producer ``Perennial`` client calls ``send_async`` and must
     receive retryable ``TaskSendEnqueueFailed(retryable=True)`` (note: the
     public ``TaskSendEnqueueFailed`` error exposes class, retryable flag, and
     optional cause; an unexpected ``Ok`` during exhaustion is ``INCONCLUSIVE``).
   - The worker must stay alive (no premature fail-closed below ``W``).
   - After releasing hog connections and verifying zero hog/control/probe
     backends in ``pg_stat_activity``, both tasks complete on attempt 1 and a
     post-release send from the fresh producer succeeds.

2. ``past_w``: while an ``ISOLATED`` ticking task (``fault_l7_blackhole``) runs,
   side connections saturate ``max_connections`` and evict worker backends past
   both fail-closed triggers (``W = fail_closed_window_s`` from ``runner_beats``
   and ``RB = liveness_regain_bound_s`` from ``perennial-liveness-watch``):
   - Lower bound derivation: either fail-closed trigger can fire first. The
     ``runner_beats`` watchdog can fire as early as ``W - runner_heartbeat_s``
     after the last pre-fault beat, and ``perennial-liveness-watch`` fires at
     ``RB``. Therefore an exit before
     ``min(W - runner_heartbeat_s, RB) - PAST_W_EARLY_EXIT_TOLERANCE_S`` is
     a premature fail-closed failure (``RED``).
   - Upper bound / hold derivation: the hold runs up to
     ``max(W, RB) + PAST_W_HOLD_MARGIN_S`` (breaking once the worker exits); a
     hold that ends without a worker exit before ``max(W, RB)`` is
     ``INCONCLUSIVE`` because the fault was not held past ``W``.
   - The worker kills its held child (verified via closed ``ChildProcState``
     without overwriting an earlier ``GONE``/``STOPPED_OR_ZOMBIE`` sample) and
     exits fail-closed strictly before the hog is released
     (``child_gone_db_s < release_db_s``) and at least
     ``STOP_BEFORE_START_MIN_MARGIN_S`` before attempt 2's public database
     start timestamp (``detail.attempts[1].started_at``).
   - After releasing hog connections and verifying zero leftover hog backends,
     ``reaper`` recovers attempt 2 to ``COMPLETED`` with a single fenced commit
     and a post-release send succeeds.

Clocks:
- ``child_gone_db_s``, ``release_db_s``, and ``attempt2_start_db_s`` are all
  PostgreSQL server clock timestamps (``clock_timestamp()`` read over the held
  control connection and ``perennial_task_attempts.started_at``), so every
  no-overlap and before-release comparison subtracts strictly like clocks.
- ``hold_duration_s``, ``child_stopped_after_fault_s``, and
  ``worker_exit_after_fault_s`` subtract runner host ``time.monotonic()``
  timestamps from fault injection.
"""

from __future__ import annotations

import asyncio
import logging
import time
from functools import partial
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

import perennial

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_echo, fault_l1_finalize, fault_l7_blackhole
from faults.tier1.harness.compat_api import is_ok, send_task
from faults.tier1.harness.db import (
    PG_TOO_MANY_CONNECTIONS_SQLSTATE,
    ConnectionExhaustionHog,
    HogBackendsCleanupError,
    ensure_hog_backends_cleared,
    fetch_external_write_summary,
)
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    db_uuid_of,
    read_task_detail,
    wait_task_handle_detail,
    wait_tasks_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L40_HARNESS_KILL_EXIT_CODE,
    Attempt1EndRecord,
    L40BelowWObservation,
    L40Observation,
    L40PastWObservation,
    attempt1_record_fields,
    classify_attempt1_end_record,
    decide_l40_verdict,
)
from faults.tier1.tests.conftest import FaultEnv

logger = logging.getLogger(__name__)

WORKER_APP_NAMES: Final[tuple[str, str]] = ('fault_worker', 'fault_worker_session')
HOG_TOP_UP_INTERVAL_S: Final = 1.0
BELOW_W_TASK_COUNT: Final = 2
BELOW_W_HOLD_TIMEOUT_S: Final = 45.0
BELOW_W_READY_TIMEOUT_S: Final = 30.0
BELOW_W_RETURNING_TIMEOUT_S: Final = 10.0
BELOW_W_MIN_HOLD_S: Final = 2.0
BELOW_W_FAST_HOLD_S: Final = 4.5
BELOW_W_DEFAULT_HOLD_S: Final = 15.0
BELOW_W_OUTAGE_SAFETY_MARGIN_S: Final = 2.0
BELOW_W_DRAIN_TIMEOUT_S: Final = 45.0

PAST_W_ATTEMPT1_MIN_S: Final = 120.0
PAST_W_ATTEMPT1_MARGIN_S: Final = 60.0
PAST_W_INITIAL_TICKS_MIN: Final = 3
PAST_W_INITIAL_TICKS_TIMEOUT_S: Final = 30.0
PAST_W_EARLY_EXIT_TOLERANCE_S: Final = 5.0
PAST_W_HOLD_MARGIN_S: Final = 15.0
PAST_W_CHILD_KILL_MARGIN_S: Final = 15.0
PAST_W_POLL_S: Final = 0.25
PAST_W_RECOVERY_WAIT_MIN_S: Final = 110.0
PAST_W_RECOVERY_WAIT_MARGIN_S: Final = 60.0
STOP_BEFORE_START_MIN_MARGIN_S: Final = 0.5
FOLLOWUP_TIMEOUT_S: Final = 30.0
POST_FAULT_SETTLE_S: Final = 0.5

HARNESS_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    RuntimeError,
    OSError,
    psycopg.Error,
    HogBackendsCleanupError,
)


class L40CleanupError(RuntimeError):
    """Raised after verdict recording when post-subcase connection hog cleanup fails."""


def _make_fresh_producer(db_url: str, *, app_suffix: str) -> perennial.AsyncPerennial:
    """Create an unwarmed single-slot producer app targeting ``db_url``."""
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name=fault_l40_prod_{app_suffix}')
    url = f'{base}?{"&".join(parts)}'
    database = perennial.Database(url=url, pool_size=1)
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(fault_echo,)),
        database=database,
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'fresh producer create refused: {created.error}')
    return created.value


async def _probe_send_during_exhaustion(
    db_url: str,
    *,
    tag: str,
) -> tuple[bool, bool, str | None, str]:
    """Call ``send`` on an unwarmed producer during connection exhaustion.

    Returns ``(returned_ok, retryable_transient_err, cause_class, detail_repr)``.
    """
    probe_app = _make_fresh_producer(db_url, app_suffix=f'{tag}_exhaust')
    try:
        res = await probe_app.send(fault_echo, {'label': f'l40_{tag}_exhaust'})
        match res:
            case perennial.Sent(run=run):
                return True, False, None, f'unexpected_ok:{db_uuid_of(run)}'
            case perennial.NotSent(reason=reason):
                transient = isinstance(reason, perennial.TransientError)
                retryable = transient and reason.retry is perennial.RetryCondition.LATER
                return False, retryable, type(reason).__name__, repr(reason)
            case other:
                return False, False, type(other).__name__, repr(other)
    finally:
        await probe_app.close()


async def _probe_send_after_release(
    db_url: str,
    *,
    tag: str,
    tracked_ids: list[str],
) -> bool:
    """Confirm a fresh producer can send and complete a task after hog release."""
    probe_app = _make_fresh_producer(db_url, app_suffix=f'{tag}_post')
    try:
        res = await probe_app.send(fault_echo, {'label': f'l40_{tag}_post'})
        if not isinstance(res, perennial.Sent):
            return False
        tid = db_uuid_of(res.run)
        tracked_ids.append(tid)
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
        await probe_app.close()


def _set_worker_proxies(env: FaultEnv, enabled: bool) -> None:
    """Open or close the two proxies, the only way of the worker to the server."""
    for proxy in ('worker-pg', 'worker-session-pg'):
        env.toxiproxy.set_enabled(proxy, enabled)


async def _run_below_w(
    env: FaultEnv,
    *,
    tracked_ids: list[str],
) -> tuple[dict[str, Any], L40BelowWObservation, list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id('l40_below_w')
    await env.start_worker_ready()
    worker_started_at = env.docker.inspect('worker').started_at

    task_ids: list[UUID] = []
    case_ids = [f'bw_{i}' for i in range(BELOW_W_TASK_COUNT)]
    for cid in case_ids:
        sent = await send_task(
            fault_l1_finalize,
            run_id=run_id,
            case_id=cid,
            hold_timeout_s=BELOW_W_HOLD_TIMEOUT_S,
        )
        if not is_ok(sent):
            raise RuntimeError(f'below_w send_async({cid}) failed: {sent}')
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
        max(BELOW_W_MIN_HOLD_S, outage_tol_s - BELOW_W_OUTAGE_SAFETY_MARGIN_S),
    )

    hog = ConnectionExhaustionHog(env.direct_db_url, set_worker_proxies=partial(_set_worker_proxies, env))
    cleanup_errors: list[str] = []
    returning_seen = 0
    producer_returned_ok = False
    producer_retryable = False
    producer_cause_class: str | None = None
    producer_err_repr = ''
    worker_running_during = False
    probe_53300_end: str | None = None
    probe_src_end = 'none'
    active_end = 0
    worker_backends_end = 0
    max_worker_backends = 0
    hold_duration_s = 0.0
    body_raised = False
    try:
        snap = await asyncio.to_thread(
            hog.fill_and_evict_worker,
            worker_app_names=WORKER_APP_NAMES,
        )
        max_worker_backends = snap.worker_backends_remaining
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

        (
            producer_returned_ok,
            producer_retryable,
            producer_cause_class,
            producer_err_repr,
        ) = await _probe_send_during_exhaustion(
            env.direct_db_url,
            tag='below_w',
        )

        # Hold below W while claiming freed slots, evicting any worker backend that reconnected,
        # and checking the remaining worker backend count every 1 s.
        last_top_up = time.monotonic()
        while True:
            now = time.monotonic()
            remaining = target_hold_s - (now - t_exhaust)
            if remaining <= 0.0:
                break
            if now - last_top_up >= HOG_TOP_UP_INTERVAL_S:
                wb_sample = await asyncio.to_thread(
                    hog.top_up_evicting_worker,
                    worker_app_names=WORKER_APP_NAMES,
                )
                max_worker_backends = max(max_worker_backends, wb_sample)
                last_top_up = now
            await asyncio.sleep(min(HOG_TOP_UP_INTERVAL_S, remaining))

        worker_backends_end = await asyncio.to_thread(
            hog.top_up_evicting_worker,
            worker_app_names=WORKER_APP_NAMES,
        )
        probe_53300_end, probe_src_end = await asyncio.to_thread(hog.probe_exhausted_sqlstate)
        active_end, _ = await asyncio.to_thread(hog.active_counts, WORKER_APP_NAMES)
        max_worker_backends = max(max_worker_backends, worker_backends_end)
        worker_state_during = env.docker.inspect('worker')
        worker_running_during = (
            worker_state_during.running and worker_state_during.started_at == worker_started_at
        )
        hold_duration_s = round(time.monotonic() - t_exhaust, 2)
    except Exception:
        body_raised = True
        raise
    finally:
        try:
            await asyncio.to_thread(hog.release_all)
        except Exception as exc:
            cleanup_errors.append(f'below_w release_all: {exc}')
        try:
            await asyncio.to_thread(
                ensure_hog_backends_cleared,
                env.direct_db_url,
                phase='l40_below_w_finally',
            )
        except HogBackendsCleanupError as exc:
            cleanup_errors.append(f'below_w verify_cleared: {exc}')
        if body_raised and cleanup_errors:
            logger.error('L40 below_w cleanup errors on error path: %s', '; '.join(cleanup_errors))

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
    hold_fraction_of_w = round(hold_duration_s / env.timing.fail_closed_window_s, 3)

    metrics: dict[str, Any] = {
        'max_connections': snap.max_connections,
        'reserved_connections': snap.reserved_connections,
        'active_connections_start': snap.active_connections,
        'active_connections_end': active_end,
        'hog_connections': snap.hog_connections,
        'exhaustion_sqlstate_start': snap.exhaustion_sqlstate,
        'exhaustion_match_source_start': snap.exhaustion_match_source,
        'exhaustion_sqlstate_end': probe_53300_end,
        'exhaustion_match_source_end': probe_src_end,
        'worker_backends_start': snap.worker_backends_remaining,
        'worker_backends_end': worker_backends_end,
        'worker_sessions_that_stayed': [repr(session) for session in hog.worker_sessions_that_stayed],
        'max_worker_backends_during_hold': max_worker_backends,
        'returning_during_exhaustion': returning_seen,
        'expected_returning': BELOW_W_TASK_COUNT,
        'hold_duration_s': hold_duration_s,
        'fail_closed_window_s': env.timing.fail_closed_window_s,
        'hold_fraction_of_w': hold_fraction_of_w,
        'producer_send_returned_ok_during_exhaustion': producer_returned_ok,
        'producer_send_failed_retryable': producer_retryable,
        'producer_send_cause_class': producer_cause_class,
        'producer_send_check_scope': (
            'class_retryable_and_cause' if producer_cause_class is not None else 'class_and_retryable_only'
        ),
        'producer_send_error': producer_err_repr,
        'worker_running_throughout': worker_running_throughout,
        'drain_timed_out': drain_timed_out,
        'completed_single_attempt': completed_single,
        'post_release_send_succeeded': post_release_ok,
        'cleanup_errors': list(cleanup_errors),
    }
    obs = L40BelowWObservation(
        max_connections=snap.max_connections,
        reserved_connections=snap.reserved_connections,
        active_connections_start=snap.active_connections,
        active_connections_end=active_end,
        exhaustion_53300_proven=exhaustion_53300,
        exhaustion_match_source_start=snap.exhaustion_match_source,
        exhaustion_match_source_end=probe_src_end,
        max_worker_backends_during_hold=max_worker_backends,
        returning_during_exhaustion_count=returning_seen,
        expected_returning_count=BELOW_W_TASK_COUNT,
        hold_duration_s=hold_duration_s,
        fail_closed_window_s=env.timing.fail_closed_window_s,
        producer_send_returned_ok_during_exhaustion=producer_returned_ok,
        producer_send_failed_retryable=producer_retryable,
        worker_running_throughout=worker_running_throughout,
        completed_single_attempt_count=completed_single,
        post_release_send_succeeded=post_release_ok,
        drain_timed_out=drain_timed_out,
    )
    return metrics, obs, cleanup_errors


async def _run_past_w(
    env: FaultEnv,
    *,
    tracked_ids: list[str],
) -> tuple[dict[str, Any], L40PastWObservation, list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id('l40_past_w')
    await env.start_worker_ready()

    attempt1_max_s = max(
        PAST_W_ATTEMPT1_MIN_S,
        env.timing.running_stale_s + PAST_W_ATTEMPT1_MARGIN_S,
    )
    sent = await send_task(
        fault_l7_blackhole,
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    if not is_ok(sent):
        raise RuntimeError(f'past_w send_async failed: {sent}')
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
    child_kill_upper_bound_s = env.timing.fail_closed_window_s + PAST_W_CHILD_KILL_MARGIN_S
    worker_exit_upper_bound_s = hold_budget_s

    hog = ConnectionExhaustionHog(env.direct_db_url, set_worker_proxies=partial(_set_worker_proxies, env))
    cleanup_errors: list[str] = []
    worker_exited_during_fault = False
    time_to_worker_exit_s: float | None = None
    worker_state_during = env.docker.inspect('worker')
    child_state_during: ChildProcState = ChildProcState.NOT_SAMPLED
    child_gone_mono_s: float | None = None
    child_gone_db_s: float | None = None
    release_db_s: float | None = None
    producer_returned_ok = False
    producer_retryable = False
    producer_cause_class: str | None = None
    producer_err_repr = ''
    probe_53300_end: str | None = None
    probe_src_end = 'none'
    active_end = 0
    worker_backends_end = 0
    hold_duration_s = 0.0
    t_fault_mono = 0.0
    body_raised = False
    try:
        snap = await asyncio.to_thread(
            hog.fill_and_evict_worker,
            worker_app_names=WORKER_APP_NAMES,
        )
        t_fault_mono = time.monotonic()
        env.mark_fault_injected('L40 past_w max_connections exhaustion')

        (
            producer_returned_ok,
            producer_retryable,
            producer_cause_class,
            producer_err_repr,
        ) = await _probe_send_during_exhaustion(
            env.direct_db_url,
            tag='past_w',
        )

        deadline = t_fault_mono + hold_budget_s
        last_top_up = t_fault_mono
        while time.monotonic() < deadline:
            now = time.monotonic()
            if now - last_top_up >= HOG_TOP_UP_INTERVAL_S:
                await asyncio.to_thread(
                    hog.top_up_evicting_worker,
                    worker_app_names=WORKER_APP_NAMES,
                )
                last_top_up = now
            state = await asyncio.to_thread(env.docker.inspect, 'worker')
            worker_state_during = state
            if not state.running:
                worker_exited_during_fault = True
                time_to_worker_exit_s = round(time.monotonic() - t_fault_mono, 2)
                if child_gone_mono_s is None and state.exit_code != L40_HARNESS_KILL_EXIT_CODE:
                    child_gone_mono_s = time.monotonic()
                    child_gone_db_s = await asyncio.to_thread(hog.fetch_pg_clock_epoch)
                    child_state_during = ChildProcState.GONE
                break
            # Preserve an earlier GONE/STOPPED_OR_ZOMBIE sample; never overwrite with PROBE_FAILED.
            if child_gone_mono_s is None:
                sampled = await asyncio.to_thread(
                    env.docker.sample_proc_state,
                    'worker',
                    child_pid,
                )
                if sampled in (ChildProcState.GONE, ChildProcState.STOPPED_OR_ZOMBIE):
                    child_state_during = sampled
                    child_gone_mono_s = time.monotonic()
                    child_gone_db_s = await asyncio.to_thread(hog.fetch_pg_clock_epoch)
                elif sampled is ChildProcState.PROBE_FAILED:
                    recheck = await asyncio.to_thread(env.docker.inspect, 'worker')
                    worker_state_during = recheck
                    if not recheck.running:
                        worker_exited_during_fault = True
                        time_to_worker_exit_s = round(time.monotonic() - t_fault_mono, 2)
                        if recheck.exit_code != L40_HARNESS_KILL_EXIT_CODE:
                            child_gone_mono_s = time.monotonic()
                            child_gone_db_s = await asyncio.to_thread(hog.fetch_pg_clock_epoch)
                            child_state_during = ChildProcState.GONE
                        break
                    child_state_during = sampled
                else:
                    child_state_during = sampled
            await asyncio.sleep(PAST_W_POLL_S)

        await asyncio.to_thread(
            hog.top_up_evicting_worker,
            worker_app_names=WORKER_APP_NAMES,
        )
        probe_53300_end, probe_src_end = await asyncio.to_thread(hog.probe_exhausted_sqlstate)
        active_end, worker_backends_end = await asyncio.to_thread(
            hog.active_counts,
            WORKER_APP_NAMES,
        )
        hold_duration_s = round(time.monotonic() - t_fault_mono, 2)
        release_db_s = await asyncio.to_thread(hog.fetch_pg_clock_epoch)
    except Exception:
        body_raised = True
        raise
    finally:
        if worker_exited_during_fault:
            try:
                env.record_worker_exit(
                    'worker',
                    worker_state_during,
                    expectation=ExitExpectation.FAIL_CLOSED,
                )
            except Exception as exc:
                cleanup_errors.append(f'past_w record_worker_exit: {exc}')
        try:
            await asyncio.to_thread(hog.release_all)
        except Exception as exc:
            cleanup_errors.append(f'past_w release_all: {exc}')
        try:
            await asyncio.to_thread(
                ensure_hog_backends_cleared,
                env.direct_db_url,
                phase='l40_past_w_finally',
            )
        except HogBackendsCleanupError as exc:
            cleanup_errors.append(f'past_w verify_cleared: {exc}')
        if body_raised and cleanup_errors:
            logger.error('L40 past_w cleanup errors on error path: %s', '; '.join(cleanup_errors))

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
    reaper_running_after_fault = env.docker.inspect('reaper').running
    t_recovered = time.monotonic()
    await asyncio.sleep(POST_FAULT_SETTLE_S)

    post_release_ok = await _probe_send_after_release(
        env.direct_db_url,
        tag='past_w',
        tracked_ids=tracked_ids,
    )

    # Diagnostic tick read only (verdicts use strictly public DB timestamps & /proc samples).
    ticks_2 = env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')
    diagnostic_first_tick_2 = min((float(t['ts_wall']) for t in ticks_2), default=None)

    attempts_list = list(detail.attempts) if detail is not None else []
    attempt1 = next((a for a in attempts_list if a.attempt == 1), None)
    attempt2 = next((a for a in attempts_list if a.attempt == 2), None)
    attempt1_fields = attempt1_record_fields(attempt1)
    attempt1_end_record = classify_attempt1_end_record(attempt1_fields)
    attempt2_start_db_s = (
        attempt2.started_at.timestamp()
        if attempt2 is not None and attempt2.started_at is not None
        else None
    )
    # Runner monotonic delta from fault injection to first real GONE/STOPPED_OR_ZOMBIE sample.
    child_stopped_after_fault_s = (
        round(child_gone_mono_s - t_fault_mono, 2) if child_gone_mono_s is not None else None
    )
    # Same-clock PostgreSQL server timestamp margins.
    gone_before_release_margin_s = (
        round(release_db_s - child_gone_db_s, 3)
        if (release_db_s is not None and child_gone_db_s is not None)
        else None
    )
    stop_to_a2_start_s = (
        round(attempt2_start_db_s - child_gone_db_s, 3)
        if (attempt2_start_db_s is not None and child_gone_db_s is not None)
        else None
    )

    ext = fetch_external_write_summary(env.direct_db_url, task_id)
    fenced_commits = tuple(int(c['attempt']) for c in ext['committed'])
    attempt_nums = tuple(a.attempt for a in attempts_list)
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
        'reserved_connections': snap.reserved_connections,
        'active_connections_start': snap.active_connections,
        'active_connections_end': active_end,
        'hog_connections': snap.hog_connections,
        'exhaustion_sqlstate_start': snap.exhaustion_sqlstate,
        'exhaustion_match_source_start': snap.exhaustion_match_source,
        'exhaustion_sqlstate_end': probe_53300_end,
        'exhaustion_match_source_end': probe_src_end,
        'worker_backends_start': snap.worker_backends_remaining,
        'worker_backends_end': worker_backends_end,
        'worker_sessions_that_stayed': [repr(session) for session in hog.worker_sessions_that_stayed],
        'hold_duration_s': hold_duration_s,
        'fail_closed_window_s': env.timing.fail_closed_window_s,
        'liveness_regain_bound_s': env.timing.liveness_regain_bound_s,
        'early_exit_tolerance_s': PAST_W_EARLY_EXIT_TOLERANCE_S,
        'producer_send_returned_ok_during_exhaustion': producer_returned_ok,
        'producer_send_failed_retryable': producer_retryable,
        'producer_send_cause_class': producer_cause_class,
        'producer_send_check_scope': (
            'class_retryable_and_cause' if producer_cause_class is not None else 'class_and_retryable_only'
        ),
        'producer_send_error': producer_err_repr,
        'child_state_during_fault': child_state_during.value,
        'child_gone_db_s': child_gone_db_s,
        'release_db_s': release_db_s,
        'gone_before_release_margin_s': gone_before_release_margin_s,
        'attempt2_start_db_s': attempt2_start_db_s,
        'diagnostic_attempt2_first_tick_wall_s': diagnostic_first_tick_2,
        'stop_to_attempt2_start_s': stop_to_a2_start_s,
        'stop_before_start_min_margin_s': STOP_BEFORE_START_MIN_MARGIN_S,
        'attempt1_end_record': attempt1_end_record.value,
        'attempt1_outcome': attempt1_fields.outcome if attempt1_fields is not None else None,
        'attempt1_error_code': attempt1_fields.error_code if attempt1_fields is not None else None,
        'attempt1_recorded_by': (
            attempt1_fields.recorded_by_kind if attempt1_fields is not None else None
        ),
        'child_stopped_after_fault_s': child_stopped_after_fault_s,
        'child_kill_upper_bound_s': child_kill_upper_bound_s,
        'worker_exited_during_fault': worker_exited_during_fault,
        'worker_exit_after_fault_s': time_to_worker_exit_s,
        'worker_exit_upper_bound_s': worker_exit_upper_bound_s,
        'worker_exit_code': exit_code_final,
        'reaper_running_after_fault': reaper_running_after_fault,
        'recovered': recovered,
        'time_to_recovery_s': round(t_recovered - t_fault_mono, 2),
        'status': recovered_status,
        'attempts': list(attempt_nums),
        'fenced_commits': list(fenced_commits),
        'post_release_send_succeeded': post_release_ok,
        'cleanup_errors': list(cleanup_errors),
    }
    obs = L40PastWObservation(
        max_connections=snap.max_connections,
        reserved_connections=snap.reserved_connections,
        active_connections_start=snap.active_connections,
        active_connections_end=active_end,
        exhaustion_53300_proven=exhaustion_53300,
        exhaustion_match_source_start=snap.exhaustion_match_source,
        exhaustion_match_source_end=probe_src_end,
        worker_backends_zero_during_exhaustion=worker_backends_zero,
        hold_duration_s=hold_duration_s,
        fail_closed_window_s=env.timing.fail_closed_window_s,
        runner_heartbeat_s=env.timing.runner_heartbeat_s,
        liveness_regain_bound_s=env.timing.liveness_regain_bound_s,
        early_exit_tolerance_s=PAST_W_EARLY_EXIT_TOLERANCE_S,
        producer_send_returned_ok_during_exhaustion=producer_returned_ok,
        producer_send_failed_retryable=producer_retryable,
        child_state_during_fault=child_state_during,
        child_gone_db_s=child_gone_db_s,
        release_db_s=release_db_s,
        attempt2_start_db_s=attempt2_start_db_s,
        stop_before_start_min_margin_s=STOP_BEFORE_START_MIN_MARGIN_S,
        attempt1_end_record=attempt1_end_record,
        child_stopped_after_fault_s=child_stopped_after_fault_s,
        child_kill_upper_bound_s=child_kill_upper_bound_s,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=exit_code_final,
        worker_exit_after_fault_s=time_to_worker_exit_s,
        worker_exit_upper_bound_s=worker_exit_upper_bound_s,
        reaper_running_after_fault=reaper_running_after_fault,
        recovered=recovered,
        recovered_status=recovered_status,
        recovered_attempts=attempt_nums,
        fenced_commits=fenced_commits,
        post_release_send_succeeded=post_release_ok,
    )
    return metrics, obs, cleanup_errors


@pytest.mark.fault_row('L40')
@pytest.mark.asyncio(loop_scope='session')
async def test_l40_connection_exhaustion(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    tracked_ids: list[str] = []

    below_metrics: dict[str, Any] = {}
    past_metrics: dict[str, Any] = {}
    below_obs: L40BelowWObservation | None = None
    past_obs: L40PastWObservation | None = None
    cleanup_errors: list[str] = []

    try:
        below_metrics, below_obs, bw_cleanup = await _run_below_w(
            fault_env,
            tracked_ids=tracked_ids,
        )
        cleanup_errors.extend(bw_cleanup)
    except HARNESS_OPERATIONAL_ERRORS as exc:
        logger.error('L40 below_w setup/operational error: %s', exc)
        below_metrics = {'setup_error': f'{type(exc).__name__}: {exc}'}
        below_obs = L40BelowWObservation(
            max_connections=0,
            reserved_connections=0,
            active_connections_start=0,
            active_connections_end=0,
            exhaustion_53300_proven=False,
            exhaustion_match_source_start='none',
            exhaustion_match_source_end='none',
            max_worker_backends_during_hold=0,
            returning_during_exhaustion_count=0,
            expected_returning_count=BELOW_W_TASK_COUNT,
            hold_duration_s=0.0,
            fail_closed_window_s=fault_env.timing.fail_closed_window_s,
            producer_send_returned_ok_during_exhaustion=False,
            producer_send_failed_retryable=False,
            worker_running_throughout=False,
            completed_single_attempt_count=0,
            post_release_send_succeeded=False,
            setup_failed=True,
        )

    try:
        past_metrics, past_obs, pw_cleanup = await _run_past_w(
            fault_env,
            tracked_ids=tracked_ids,
        )
        cleanup_errors.extend(pw_cleanup)
    except HARNESS_OPERATIONAL_ERRORS as exc:
        logger.error('L40 past_w setup/operational error: %s', exc)
        past_metrics = {'setup_error': f'{type(exc).__name__}: {exc}'}
        past_obs = L40PastWObservation(
            max_connections=0,
            reserved_connections=0,
            active_connections_start=0,
            active_connections_end=0,
            exhaustion_53300_proven=False,
            exhaustion_match_source_start='none',
            exhaustion_match_source_end='none',
            worker_backends_zero_during_exhaustion=False,
            hold_duration_s=0.0,
            fail_closed_window_s=fault_env.timing.fail_closed_window_s,
            runner_heartbeat_s=fault_env.timing.runner_heartbeat_s,
            liveness_regain_bound_s=fault_env.timing.liveness_regain_bound_s,
            early_exit_tolerance_s=PAST_W_EARLY_EXIT_TOLERANCE_S,
            producer_send_returned_ok_during_exhaustion=False,
            producer_send_failed_retryable=False,
            child_state_during_fault=ChildProcState.NOT_SAMPLED,
            child_gone_db_s=None,
            release_db_s=None,
            attempt2_start_db_s=None,
            stop_before_start_min_margin_s=STOP_BEFORE_START_MIN_MARGIN_S,
            attempt1_end_record=Attempt1EndRecord.MISSING,
            child_stopped_after_fault_s=None,
            child_kill_upper_bound_s=0.0,
            worker_exited_during_fault=False,
            worker_exit_code=None,
            worker_exit_after_fault_s=None,
            worker_exit_upper_bound_s=0.0,
            reaper_running_after_fault=False,
            recovered=False,
            recovered_status=None,
            recovered_attempts=(),
            fenced_commits=(),
            post_release_send_succeeded=False,
            setup_failed=True,
        )

    decision = decide_l40_verdict(
        L40Observation(
            below_w=below_obs,
            past_w=past_obs,
            cleanup_failed=bool(cleanup_errors),
        ),
    )

    cleanup_note = f'; cleanup_errors={len(cleanup_errors)}' if cleanup_errors else ''
    summary = (
        f"profile={fault_env.timing.name}; "
        f"below_w: active={below_metrics.get('active_connections_start')}->"
        f"{below_metrics.get('active_connections_end')}/"
        f"({below_metrics.get('max_connections')}-{below_metrics.get('reserved_connections')}), "
        f"hold={below_metrics.get('hold_duration_s')}s<{below_metrics.get('fail_closed_window_s')}s "
        f"({below_metrics.get('hold_fraction_of_w')}*W), "
        f"completed={below_metrics.get('completed_single_attempt')}/{below_metrics.get('expected_returning')} (1 attempt), "
        f"worker_alive={below_metrics.get('worker_running_throughout')}, "
        f"send_retryable={below_metrics.get('producer_send_failed_retryable')}; "
        f"past_w: active={past_metrics.get('active_connections_start')}->"
        f"{past_metrics.get('active_connections_end')}/"
        f"({past_metrics.get('max_connections')}-{past_metrics.get('reserved_connections')}), "
        f"exit={past_metrics.get('worker_exit_code')}@{past_metrics.get('worker_exit_after_fault_s')}s, "
        f"child={past_metrics.get('child_state_during_fault')}@+{past_metrics.get('child_stopped_after_fault_s')}s, "
        f"gone_before_release={past_metrics.get('gone_before_release_margin_s')}s, "
        f"stop_to_a2_start={past_metrics.get('stop_to_attempt2_start_s')}s, "
        f"recovered={past_metrics.get('status')} attempts={past_metrics.get('attempts')}"
        f"{cleanup_note}"
    )
    record = RowRecord(
        row='L40',
        fault='Side client saturates PostgreSQL max_connections (server count + SQLSTATE 53300) below W and past W, then releases',
        invariant=(
            'No lost end and no premature fail-closed below W; fail-closed only past W '
            'with child stopped before release and before attempt 2 starts; fresh producer '
            'sends return retryable errors during exhaustion; clean recovery after release'
        ),
        clients='Python',
        precondition=(
            f'Linux runner; fail_stale_running=True; profile={fault_env.timing.name}; '
            'fresh producer catches retryable TaskSendEnqueueFailed'
        ),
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
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=tracked_ids,
        final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    if cleanup_errors:
        raise L40CleanupError('; '.join(cleanup_errors))
