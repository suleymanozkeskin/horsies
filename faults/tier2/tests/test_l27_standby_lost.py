"""Tier 2 Fault Row L27: synchronous standby stopped at commit (``ReplicationWaitCancelled``).

Proves both matrix cells independently with zero shared verdict coloring:
- ``L27-task-end`` (``task-end-survives-outage/standby-lost``): stopping ``pg-standby`` while
  ``ISOLATED`` tasks finish causes end writes (initial commit + replay) to cancel
  ``SyncRepWaitForLSN`` at the profile end-write deadline. Although PostgreSQL commits locally on
  ``pg-primary``, the worker captures the server warning on every run (never emits
  ``AttemptRecordCompleted`` while the standby is absent, increments
  ``horsies_finalize_retries_total``, keeps ``horsies_finalize_held_ends >= 2``), and completes
  each task once with exact result once ``pg-standby`` returns.
- ``L27-standby-lost`` (``sync-replication-no-loss/standby-lost``): with ``pg-standby`` stopped,
  3/3 independent short-deadline producer ``send_async`` calls commit locally on ``pg-primary``
  yet return retryable ``Err`` (never ``Ok``), and an ``ISOLATED`` worker end commits locally on
  ``pg-primary`` yet stays held with zero ``AttemptRecordCompleted``. ``SIGKILL`` + fencing of
  ``pg-primary`` followed by ``pg-standby`` restart & promotion proves zero acknowledged commits
  are lost, unacknowledged primary-only rows are absent on the promoted standby, and the surviving
  worker flushes its held end once on timeline 2 with zero restarts.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

from horsies import Err, Horsies, Ok, Result, Succeeded, TaskError, TaskHandle, is_ok

from faults.tier1.app.config import build_app_config
from faults.tier1.app.instance import (
    ATTEMPT_COMPLETED_EVENTS_FILE,
    EVENTS_DIR_NAME,
    app,
    fault_l1_finalize,
)
from faults.tier1.harness.db import wait_postgres
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    parse_held_ends,
    parse_prometheus_counter_sum,
)
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    attempt_recorded_by_kind,
    list_task_ids_by_name,
    read_task_detail,
    wait_task_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    has_sync_rep_waiter_matching,
    is_synchronous_primary_ready,
    promote_standby,
    wait_sync_standby_ready,
)
from faults.tier2.harness.verdicts import (
    L27_END_TASK_COUNT,
    L27_PRODUCER_POOL_TIMEOUT_S,
    L27_PRODUCER_SEND_COUNT,
    L27StandbyLostObservation,
    L27TaskEndObservation,
    decide_l27_standby_lost_verdict,
    decide_l27_task_end_verdict,
    derive_l27_standby_lost_bounds,
    is_primary_fence_intact,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    STANDBY_READY_TIMEOUT_S,
    STANDBY_UPSTREAM,
    SYNC_READY_TIMEOUT_S,
    Tier2FaultEnv,
)

ALL_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'producer-pg',
    'worker-session-pg',
    'pg-repl',
    'reaper-pg',
    'reaper-session-pg',
)
WORKER_PROXIES: Final[tuple[str, ...]] = ('worker-pg', 'worker-session-pg')
PRODUCER_PROXIES: Final[tuple[str, ...]] = ('producer-pg',)

COMPLETE_TASKS_QUERY_SUBSTRING: Final = 'horsies_complete_tasks_fused'
FINALIZE_RETRIES_METRIC: Final = 'horsies_finalize_retries_total'
FINALIZE_PHASE1_STAGE: Final = 'phase1_persist'
FINALIZE_SPAN_ENDED_METRIC: Final = 'horsies_finalize_span_ended_total'
L27_PROBE_TASK_NAME: Final = 'fault_l27_unacked_send_probe'

STANDBY_STOP_POLL_S: Final = 0.2
STANDBY_STOP_VERIFY_TIMEOUT_S: Final = 15.0
PRIMARY_KILL_WAIT_S: Final = 15.0
STANDBY_PROMOTE_WAIT_S: Final = 30
MARKER_READY_TIMEOUT_S: Final = 45.0
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
POLL_SLICE_S: Final = 0.05
PRIMARY_LOCAL_COMMIT_POLL_TIMEOUT_S: Final = 15.0
ACK_POLL_TIMEOUT_S: Final = 15.0
HELD_ZERO_WAIT_TIMEOUT_S: Final = 15.0
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 30.0
HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
DIRECT_OBS_POOL_TIMEOUT_S: Final = 5
READ_RETRY_TIMEOUT_S: Final = 15.0
READ_RETRY_SLEEP_S: Final = 0.25
ZERO_SECONDS_S: Final = 0.0

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    RuntimeError,
    json.JSONDecodeError,
)
_METRICS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
)

L27_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'duration_s',
        'observe_window_s',
    ),
    'postgres_server_clock': (
        'task.started_at',
        'task.terminal_at',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L27 setup fails before fault injection."""


def _l27_unacked_send_probe_fn(*, label: str) -> Result[str, TaskError]:
    return Ok(label)


def _attempt_completed_event_seen(tier2_env: Tier2FaultEnv, task_id: str) -> bool:
    """Return True iff the worker emitted ``AttemptRecordCompleted`` for ``task_id``."""
    events_path = tier2_env.shared_dir / EVENTS_DIR_NAME / ATTEMPT_COMPLETED_EVENTS_FILE
    if not events_path.is_file():
        return False
    try:
        text = events_path.read_text(encoding='utf-8')
    except OSError:
        return False
    for line in text.splitlines():
        if not line:
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and payload.get('task_id') == task_id:
            return True
    return False


def _scrape_finalize_counters(
    client: WorkerMetricsClient,
) -> tuple[bool, int, int, int]:
    """Read ``(ok, phase1_retries, held_ends, span_ended)`` from worker ``/metrics``."""
    try:
        text = client.get_metrics_text()
        retries = int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    FINALIZE_RETRIES_METRIC,
                    labels={'stage': FINALIZE_PHASE1_STAGE},
                ),
            ),
        )
        span_ended = int(round(parse_prometheus_counter_sum(text, FINALIZE_SPAN_ENDED_METRIC)))
        return True, retries, parse_held_ends(text), span_ended
    except _METRICS_SCRAPE_ERRORS:
        return False, 0, 0, 0


def _wait_sync_standby_absent(
    primary_direct_db_url: str,
    *,
    timeout_s: float = STANDBY_STOP_VERIFY_TIMEOUT_S,
) -> bool:
    """Return True once ``pg_stat_replication`` on primary reports zero ``sync`` standbys."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        snap = fetch_sync_replication_snapshot(primary_direct_db_url)
        if not any(s.sync_state == 'sync' for s in snap.replicas):
            return True
        time.sleep(STANDBY_STOP_POLL_S)
    snap = fetch_sync_replication_snapshot(primary_direct_db_url)
    return not any(s.sync_state == 'sync' for s in snap.replicas)


def _is_sync_standby_absent(primary_direct_db_url: str) -> bool:
    snap = fetch_sync_replication_snapshot(primary_direct_db_url)
    return not any(s.sync_state == 'sync' for s in snap.replicas)


async def _read_task_detail_retry(
    target_app: Horsies,
    task_id: UUID,
    *,
    timeout_s: float = READ_RETRY_TIMEOUT_S,
) -> Any:
    deadline = time.monotonic() + timeout_s
    last_err: BaseException | None = None
    while True:
        try:
            return await read_task_detail(target_app, task_id)
        except (MonitoringReadError, OSError, TimeoutError) as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)


async def _build_warm_app(
    db_url: str,
    *,
    pool_timeout_seconds: int,
) -> Horsies:
    """Create a dedicated ``Horsies`` handle and run ``install_schema_async`` while standby is up."""
    cfg = build_app_config(
        db_url=db_url,
        session_db_url=db_url,
        pool_timeout_seconds=pool_timeout_seconds,
    )
    handle_app = Horsies(cfg)
    ready = await handle_app.install_schema_async()
    if not is_ok(ready):
        await handle_app.get_broker().close_async()
        raise _PreFaultSetupError(f'Warm handle schema check failed on {db_url}: {ready}')
    return handle_app


async def _close_app_safely(handle_app: Horsies | None, cleanup_errors: list[str], *, label: str) -> None:
    if handle_app is None:
        return
    try:
        await handle_app.get_broker().close_async()
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'{label}: close broker: {type(exc).__name__}: {exc}')


async def _disable_proxies(tier2_env: Tier2FaultEnv, proxy_names: tuple[str, ...]) -> None:
    for name in proxy_names:
        await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, name, False)


async def _kill_and_fence_primary(tier2_env: Tier2FaultEnv) -> tuple[bool, ContainerState | None]:
    await asyncio.to_thread(
        tier2_env.docker.kill,
        'pg-primary',
        signal_name='SIGKILL',
    )
    state = await asyncio.to_thread(
        tier2_env.docker.wait_exit,
        'pg-primary',
        timeout_s=PRIMARY_KILL_WAIT_S,
    )
    if state is None:
        state = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
    fenced = not state.running and state.restart_count == 0
    return fenced, state


async def _wait_held_ends_zero(
    metrics_client: WorkerMetricsClient,
    *,
    timeout_s: float = HELD_ZERO_WAIT_TIMEOUT_S,
) -> int | None:
    deadline = time.monotonic() + timeout_s
    last_held: int | None = None
    while True:
        ok, _, held, _ = await asyncio.to_thread(_scrape_finalize_counters, metrics_client)
        if ok:
            last_held = held
            if held == 0:
                return 0
        if time.monotonic() >= deadline:
            return last_held
        await asyncio.sleep(POLL_SLICE_S)


# --------------------------------------------------------------------------- #
# L27-task-end (task-end-survives-outage/standby-lost)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L27-task-end')
@pytest.mark.asyncio(loop_scope='session')
async def test_l27_task_end_standby_lost_then_returns(tier2_env: Tier2FaultEnv) -> None:
    """L27-task-end: standby stopped at ISOLATED end writes -> ReplicationWaitCancelled -> stored once on return."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    bounds = derive_l27_standby_lost_bounds(timing)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.held_span_s + HOLD_TIMEOUT_MARGIN_S)

    run_id = tier2_env.new_run_id('l27_end')
    case_ids = tuple(f'l27_end_{idx}_{run_id[-6:]}' for idx in range(L27_END_TASK_COUNT))
    expected_results = {cid: f'l1_ok:{cid}' for cid in case_ids}
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    primary_obs_app: Horsies | None = None
    staged_handles: dict[str, TaskHandle[Any, Any]] = {}
    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    worker_restart_base = 0
    baseline_retries = 0
    baseline_span_ended = 0

    standby_stopped_proven = False
    syncrep_wait_observed = False
    standby_absent_during_observe = False
    primary_locally_committed_count = 0
    metrics_scraped_while_stopped = False
    finalize_retries_delta = 0
    held_ends_while_stopped = 0
    span_ended_delta = 0
    ack_while_standby_stopped = 0

    standby_returned_sync = False
    worker_alive_zero_restarts = False
    final_completed_count = 0
    final_exact_result_count = 0
    final_single_attempt_count = 0
    final_worker_recorded_count = 0
    ack_after_return_count = 0
    held_ends_after_return: int | None = None

    try:
        try:
            # 1. Verify synchronous replication preconditions on primary + standby.
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            standby_in_rec, _ = await asyncio.to_thread(
                fetch_node_role_and_timeline,
                tier2_env.standby_direct_db_url,
            )
            pre_sync_primary_ready = (
                is_synchronous_primary_ready(
                    primary_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                and standby_in_rec
            )
            if not pre_sync_primary_ready:
                raise _PreFaultSetupError(
                    f'Sync replication not ready: primary={primary_snap}, standby_in_recovery={standby_in_rec}',
                )

            # 2. Warm direct read-only monitoring handle against pg-primary while standby is healthy.
            primary_obs_app = await _build_warm_app(
                tier2_env.primary_direct_db_url,
                pool_timeout_seconds=DIRECT_OBS_POOL_TIMEOUT_S,
            )

            # 3. Start worker and stage L27_END_TASK_COUNT gated ISOLATED tasks.
            await tier2_env.start_worker_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count

            for cid in case_ids:
                sent = await fault_l1_finalize.send_async(
                    run_id=run_id,
                    case_id=cid,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent):
                    raise _PreFaultSetupError(f'L27-task-end stage send failed for {cid}: {sent}')
                handle = sent.ok_value
                staged_handles[cid] = handle
                expected_task_ids.append(str(handle.task_id))

            for cid in case_ids:
                await tier2_env.wait_marker_async(
                    run_id,
                    f'{cid}_ready.json',
                    timeout_s=MARKER_READY_TIMEOUT_S,
                )

            base_ok, base_retries, _, base_span_ended = await asyncio.to_thread(
                _scrape_finalize_counters,
                metrics_client,
            )
            if not base_ok:
                raise _PreFaultSetupError('Baseline scrape of worker /metrics failed')
            baseline_retries = base_retries
            baseline_span_ended = base_span_ended
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L27-task-end stop pg-standby (deadline={bounds.end_write_deadline_ms}ms, '
                f'observe={bounds.task_end_observe_s:g}s < held_span={bounds.held_span_s:g}s)',
            )
            try:
                assert primary_obs_app is not None
                # Stop pg-standby cleanly (no reinit marker) and prove absence at source.
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
                standby_stopped_proven = await asyncio.to_thread(
                    _wait_sync_standby_absent,
                    tier2_env.primary_direct_db_url,
                )

                # Release all gated ISOLATED tasks while standby is stopped.
                for cid in case_ids:
                    tier2_env.write_gate(run_id, f'{cid}_go')

                # Wait for horsies_complete_tasks_fused to enter SyncRepWaitForLSN on primary.
                syncrep_deadline = time.monotonic() + bounds.syncrep_wait_timeout_s
                t_first_syncrep_mono: float | None = None
                while time.monotonic() < syncrep_deadline:
                    if await asyncio.to_thread(
                        has_sync_rep_waiter_matching,
                        tier2_env.primary_direct_db_url,
                        query_substring=COMPLETE_TASKS_QUERY_SUBSTRING,
                    ):
                        syncrep_wait_observed = True
                        t_first_syncrep_mono = time.monotonic()
                        break
                    await asyncio.sleep(POLL_SLICE_S)

                # Observe across >= 2 full end-write deadline cancellations (initial + replay).
                if syncrep_wait_observed and t_first_syncrep_mono is not None:
                    observe_until = t_first_syncrep_mono + bounds.task_end_observe_s
                    while True:
                        ok_now, retries_now, held_now, span_now = await asyncio.to_thread(
                            _scrape_finalize_counters,
                            metrics_client,
                        )
                        if ok_now:
                            metrics_scraped_while_stopped = True
                            finalize_retries_delta = max(
                                finalize_retries_delta,
                                retries_now - baseline_retries,
                            )
                            held_ends_while_stopped = max(held_ends_while_stopped, held_now)
                            span_ended_delta = max(span_ended_delta, span_now - baseline_span_ended)
                        ack_now = sum(
                            1
                            for tid in expected_task_ids
                            if _attempt_completed_event_seen(tier2_env, tid)
                        )
                        ack_while_standby_stopped = max(ack_while_standby_stopped, ack_now)
                        remaining = observe_until - time.monotonic()
                        if remaining <= ZERO_SECONDS_S:
                            break
                        await asyncio.sleep(min(POLL_SLICE_S, remaining))

                    # Verify standby is STILL absent and check local primary commits via public monitoring.
                    standby_absent_during_observe = await asyncio.to_thread(
                        _is_sync_standby_absent,
                        tier2_env.primary_direct_db_url,
                    )
                    primary_locally_committed_count = 0
                    for handle in staged_handles.values():
                        detail = await _read_task_detail_retry(primary_obs_app, handle.task_id)
                        if detail is not None and detail.task_row.status == 'COMPLETED':
                            primary_locally_committed_count += 1

                    ok_end, retries_end, held_end, span_end = await asyncio.to_thread(
                        _scrape_finalize_counters,
                        metrics_client,
                    )
                    if ok_end:
                        metrics_scraped_while_stopped = True
                        finalize_retries_delta = max(
                            finalize_retries_delta,
                            retries_end - baseline_retries,
                        )
                        held_ends_while_stopped = held_end
                        span_ended_delta = max(span_ended_delta, span_end - baseline_span_ended)
                    ack_while_standby_stopped = max(
                        ack_while_standby_stopped,
                        sum(
                            1
                            for tid in expected_task_ids
                            if _attempt_completed_event_seen(tier2_env, tid)
                        ),
                    )

                # Restart pg-standby (same PGDATA, no reinit) and wait for sync streaming to return.
                await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-standby')
                await asyncio.to_thread(
                    wait_postgres,
                    tier2_env.standby_direct_db_url,
                    timeout_s=STANDBY_READY_TIMEOUT_S,
                )
                return_snap = await asyncio.to_thread(
                    wait_sync_standby_ready,
                    tier2_env.primary_direct_db_url,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    timeout_s=SYNC_READY_TIMEOUT_S,
                )
                standby_returned_sync = is_synchronous_primary_ready(
                    return_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )

                # Wait for every held end to settle cleanly through public APIs.
                terminal_wait_s = max(
                    TERMINAL_WAIT_MIN_S,
                    timing.check_interval_s + TERMINAL_WAIT_MARGIN_S,
                )
                for cid, handle in staged_handles.items():
                    read, detail = await wait_task_handle_detail(
                        app,
                        handle,
                        timeout_s=terminal_wait_s,
                    )
                    if detail.task_row.status == 'COMPLETED':
                        final_completed_count += 1
                    if (
                        isinstance(read, Ok)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_results[cid]
                    ):
                        final_exact_result_count += 1
                    if len(detail.attempts) == 1:
                        final_single_attempt_count += 1
                    if detail.attempts and attempt_recorded_by_kind(detail.attempts[0].phases) == 'worker':
                        final_worker_recorded_count += 1

                ack_deadline = time.monotonic() + ACK_POLL_TIMEOUT_S
                while time.monotonic() < ack_deadline:
                    ack_after_return_count = sum(
                        1
                        for tid in expected_task_ids
                        if _attempt_completed_event_seen(tier2_env, tid)
                    )
                    if ack_after_return_count >= len(expected_task_ids):
                        break
                    await asyncio.sleep(POLL_SLICE_S)

                held_ends_after_return = await _wait_held_ends_zero(metrics_client)
                ok_post, _, _, span_post = await asyncio.to_thread(
                    _scrape_finalize_counters,
                    metrics_client,
                )
                if ok_post:
                    span_ended_delta = max(span_ended_delta, span_post - baseline_span_ended)

                worker_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                worker_alive_zero_restarts = (
                    worker_after.running and (worker_after.restart_count - worker_restart_base) == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        for cid in case_ids:
            try:
                tier2_env.write_gate(run_id, f'{cid}_go')
            except OSError as exc:
                cleanup_errors.append(f'L27-task-end gate {cid}: {type(exc).__name__}: {exc}')
        if not standby_returned_sync:
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-standby')
                await asyncio.to_thread(
                    wait_postgres,
                    tier2_env.standby_direct_db_url,
                    timeout_s=STANDBY_READY_TIMEOUT_S,
                )
                await asyncio.to_thread(
                    wait_sync_standby_ready,
                    tier2_env.primary_direct_db_url,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    timeout_s=SYNC_READY_TIMEOUT_S,
                )
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L27-task-end restore pg-standby: {type(exc).__name__}: {exc}')
        await _close_app_safely(primary_obs_app, cleanup_errors, label='L27-task-end primary_obs_app')
        try:
            await asyncio.to_thread(
                tier2_env.stop_service_recorded,
                'worker',
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'L27-task-end stop worker: {type(exc).__name__}: {exc}')
        try:
            leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
            if leftovers:
                cleanup_errors.append(f'L27-task-end leftover worker backends: {leftovers}')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'L27-task-end leftover backend check: {type(exc).__name__}: {exc}')

    obs = L27TaskEndObservation(
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
        pre_sync_primary_ready=pre_sync_primary_ready,
        expected_tasks=L27_END_TASK_COUNT,
        end_write_deadline_ms=bounds.end_write_deadline_ms,
        standby_stopped_proven=standby_stopped_proven,
        syncrep_wait_observed=syncrep_wait_observed,
        standby_absent_during_observe=standby_absent_during_observe,
        primary_locally_committed_count=primary_locally_committed_count,
        metrics_scraped_while_stopped=metrics_scraped_while_stopped,
        finalize_retries_delta=finalize_retries_delta,
        held_ends_while_stopped=held_ends_while_stopped,
        span_ended_delta=span_ended_delta,
        ack_while_standby_stopped=ack_while_standby_stopped,
        standby_returned_sync=standby_returned_sync,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        final_completed_count=final_completed_count,
        final_exact_result_count=final_exact_result_count,
        final_single_attempt_count=final_single_attempt_count,
        final_worker_recorded_count=final_worker_recorded_count,
        ack_after_return_count=ack_after_return_count,
        held_ends_after_return=held_ends_after_return,
    )
    decision = decide_l27_task_end_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL 16 sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'ISOLATED tasks; profile={timing.name} (end_write_deadline={bounds.end_write_deadline_ms}ms, '
        f'observe={bounds.task_end_observe_s:g}s < held_span={bounds.held_span_s:g}s)'
    )
    cleanup_suffix = f'; cleanup_errors={cleanup_errors}' if cleanup_errors else ''
    err_prefix = (
        f'SETUP_FAILED: {setup_error}'
        if setup_error is not None
        else (f'INCONCLUSIVE (post-fault error): {post_fault_error}' if post_fault_error is not None else None)
    )
    summary = (
        f'{err_prefix} [reason={decision.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'standby_stopped={standby_stopped_proven} syncrep={syncrep_wait_observed} '
            f'primary_local={primary_locally_committed_count}/{L27_END_TASK_COUNT} '
            f'retries_delta={finalize_retries_delta} held_stopped={held_ends_while_stopped} '
            f'ack_stopped={ack_while_standby_stopped} span_ended={span_ended_delta} '
            f'returned={standby_returned_sync} completed={final_completed_count}/{L27_END_TASK_COUNT} '
            f'exact={final_exact_result_count}/{L27_END_TASK_COUNT} '
            f'att1={final_single_attempt_count}/{L27_END_TASK_COUNT} '
            f'ack_after={ack_after_return_count}/{L27_END_TASK_COUNT} '
            f'held_after={held_ends_after_return} worker_alive={worker_alive_zero_restarts} '
            f'[reason={decision.reason}]{cleanup_suffix}'
        )
    )
    rec = RowRecord(
        row='L27-task-end',
        fault=(
            f'Stop synchronous pg-standby while {L27_END_TASK_COUNT} ISOLATED tasks finalize '
            f'(observe {bounds.task_end_observe_s:g}s across >= 2 end-write deadline cancels), '
            f'then restart pg-standby'
        ),
        invariant=(
            'End writes hit ReplicationWaitCancelled (never acknowledged while standby is absent '
            'even after local primary commit); ends stay held across initial + replay cancels and '
            'complete once with exact results after standby returns with 0 worker restarts'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'clocks': L27_CLOCK_DOCUMENTATION,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'end_write_deadline_ms': bounds.end_write_deadline_ms,
            'held_span_s': bounds.held_span_s,
            'observe_window_s': bounds.task_end_observe_s,
            'standby_stopped_proven': standby_stopped_proven,
            'syncrep_wait_observed': syncrep_wait_observed,
            'standby_absent_during_observe': standby_absent_during_observe,
            'primary_locally_committed_count': primary_locally_committed_count,
            'metrics_scraped_while_stopped': metrics_scraped_while_stopped,
            'finalize_retries_delta': finalize_retries_delta,
            'held_ends_while_stopped': held_ends_while_stopped,
            'span_ended_delta': span_ended_delta,
            'ack_while_standby_stopped': ack_while_standby_stopped,
            'standby_returned_sync': standby_returned_sync,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'final_completed_count': final_completed_count,
            'final_exact_result_count': final_exact_result_count,
            'final_single_attempt_count': final_single_attempt_count,
            'final_worker_recorded_count': final_worker_recorded_count,
            'ack_after_return_count': ack_after_return_count,
            'held_ends_after_return': held_ends_after_return,
            'verdict_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )
    await tier2_env.verify_and_record_many(
        (rec,),
        log_prefix='L27-task-end',
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(f'L27-task-end cleanup errors beside verdict {rec.verdict.value}: {cleanup_errors}')


# --------------------------------------------------------------------------- #
# L27-standby-lost (sync-replication-no-loss/standby-lost)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L27-standby-lost')
@pytest.mark.asyncio(loop_scope='session')
async def test_l27_standby_lost_no_unreplicated_ack_across_failover(tier2_env: Tier2FaultEnv) -> None:
    """L27-standby-lost: no send or end acknowledged without standby; zero acknowledged loss on primary SIGKILL."""
    started = time.monotonic()
    timing = tier2_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    bounds = derive_l27_standby_lost_bounds(timing)
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, bounds.held_span_s + HOLD_TIMEOUT_MARGIN_S)

    run_id = tier2_env.new_run_id('l27_sync')
    end_case_id = f'l27_sync_end_{run_id[-6:]}'
    expected_result = f'l1_ok:{end_case_id}'
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    primary_obs_app: Horsies | None = None
    probe_producer_app: Horsies | None = None
    end_handle: TaskHandle[Any, Any] | None = None
    end_tid = ''
    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    pre_primary_timeline = 0
    worker_restart_base = 0
    baseline_retries = 0
    baseline_span_ended = 0

    standby_stopped_proven = False
    standby_absent_during_observe = False
    syncrep_wait_observed = False
    producer_sends_attempted = 0
    producer_sends_succeeded = 0
    producer_sends_retryable_errors = 0
    producer_primary_committed_count = 0
    end_primary_committed_locally = False
    metrics_scraped_pre_kill = False
    finalize_retries_delta = 0
    held_ends_pre_kill = 0
    span_ended_delta = 0
    end_ack_before_kill = False

    primary_killed_fenced = False
    primary_kill_state: ContainerState | None = None
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    post_standby_timeline = 0
    standby_had_unacked_send_count = 0
    pre_repoint_end_completed = False
    proxy_repoint_verified = False
    worker_alive_zero_restarts = False

    final_completed = False
    final_result_exact = False
    final_attempt_count = 0
    final_recorded_by_recovery = False
    end_ack_after_promotion = False
    held_ends_after_promotion: int | None = None

    try:
        try:
            # 1. Verify synchronous replication preconditions on primary + standby.
            primary_snap = await asyncio.to_thread(
                fetch_sync_replication_snapshot,
                tier2_env.primary_direct_db_url,
            )
            standby_in_rec, _ = await asyncio.to_thread(
                fetch_node_role_and_timeline,
                tier2_env.standby_direct_db_url,
            )
            pre_sync_primary_ready = (
                is_synchronous_primary_ready(
                    primary_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                and standby_in_rec
            )
            pre_primary_timeline = primary_snap.timeline_id
            if not pre_sync_primary_ready:
                raise _PreFaultSetupError(
                    f'Sync replication not ready: primary={primary_snap}, standby_in_recovery={standby_in_rec}',
                )

            # 2. Warm direct monitoring handle on pg-primary + short-deadline producer handle over producer-pg.
            primary_obs_app = await _build_warm_app(
                tier2_env.primary_direct_db_url,
                pool_timeout_seconds=DIRECT_OBS_POOL_TIMEOUT_S,
            )
            probe_producer_app = await _build_warm_app(
                tier2_env.producer_proxy_db_url,
                pool_timeout_seconds=L27_PRODUCER_POOL_TIMEOUT_S,
            )

            probe_task_ref = probe_producer_app.task(name=L27_PROBE_TASK_NAME)(
                _l27_unacked_send_probe_fn,
            )

            # 3. Start worker and stage one gated ISOLATED task.
            await tier2_env.start_worker_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count

            sent_end = await fault_l1_finalize.send_async(
                run_id=run_id,
                case_id=end_case_id,
                hold_timeout_s=hold_timeout_s,
            )
            if not is_ok(sent_end):
                raise _PreFaultSetupError(f'L27-standby-lost stage send failed: {sent_end}')
            end_handle = sent_end.ok_value
            end_tid = str(end_handle.task_id)
            expected_task_ids.append(end_tid)

            await tier2_env.wait_marker_async(
                run_id,
                f'{end_case_id}_ready.json',
                timeout_s=MARKER_READY_TIMEOUT_S,
            )

            base_ok, base_retries, _, base_span_ended = await asyncio.to_thread(
                _scrape_finalize_counters,
                metrics_client,
            )
            if not base_ok:
                raise _PreFaultSetupError('Baseline scrape of worker /metrics failed')
            baseline_retries = base_retries
            baseline_span_ended = base_span_ended

            # Warm runner's main app pool before fault injection.
            await _read_task_detail_retry(app, end_handle.task_id)
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L27-standby-lost stop pg-standby -> {L27_PRODUCER_SEND_COUNT} sends + ISOLATED end -> '
                f'SIGKILL primary -> promote pg-standby',
            )
            try:
                assert primary_obs_app is not None
                assert end_handle is not None
                # Stop pg-standby cleanly (no reinit marker) and prove absence at source.
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
                standby_stopped_proven = await asyncio.to_thread(
                    _wait_sync_standby_absent,
                    tier2_env.primary_direct_db_url,
                )

                # Release the ISOLATED task gate simultaneously with the 3 sequential producer
                # sends: while the child finalizing marker runs (~10 s, no pg_notify), the 3
                # short-deadline producer sends each exercise SyncRepWaitForLSN cancel + replay.
                tier2_env.write_gate(run_id, f'{end_case_id}_go')

                async def _run_producer_sends() -> tuple[int, int, int]:
                    attempted = 0
                    succeeded = 0
                    retryable_errs = 0
                    for idx in range(L27_PRODUCER_SEND_COUNT):
                        attempted += 1
                        res = await probe_task_ref.send_async(
                            label=f'{run_id}_p{idx}',
                        )
                        match res:
                            case Ok():
                                succeeded += 1
                            case Err(err_value=send_err):
                                if getattr(send_err, 'retryable', False):
                                    retryable_errs += 1
                    return attempted, succeeded, retryable_errs

                async def _watch_worker_end_syncrep() -> bool:
                    deadline = time.monotonic() + bounds.syncrep_wait_timeout_s
                    while time.monotonic() < deadline:
                        if await asyncio.to_thread(
                            has_sync_rep_waiter_matching,
                            tier2_env.primary_direct_db_url,
                            query_substring=COMPLETE_TASKS_QUERY_SUBSTRING,
                        ):
                            return True
                        if _attempt_completed_event_seen(tier2_env, end_tid):
                            return False
                        await asyncio.sleep(POLL_SLICE_S)
                    return False

                sends_outcome, saw_syncrep = await asyncio.gather(
                    _run_producer_sends(),
                    _watch_worker_end_syncrep(),
                )
                (
                    producer_sends_attempted,
                    producer_sends_succeeded,
                    producer_sends_retryable_errors,
                ) = sends_outcome
                syncrep_wait_observed = saw_syncrep

                # Wait until the worker's end write has committed locally on pg-primary and
                # recorded at least one finalize retry (or observe window ends), while still
                # leaving generous headroom inside EndWriteSpan.
                local_wait_deadline = time.monotonic() + max(
                    PRIMARY_LOCAL_COMMIT_POLL_TIMEOUT_S,
                    bounds.failover_end_observe_s,
                )
                while True:
                    if not syncrep_wait_observed and await asyncio.to_thread(
                        has_sync_rep_waiter_matching,
                        tier2_env.primary_direct_db_url,
                        query_substring=COMPLETE_TASKS_QUERY_SUBSTRING,
                    ):
                        syncrep_wait_observed = True
                    if _attempt_completed_event_seen(tier2_env, end_tid):
                        end_ack_before_kill = True
                    ok_now, retries_now, held_now, span_now = await asyncio.to_thread(
                        _scrape_finalize_counters,
                        metrics_client,
                    )
                    if ok_now:
                        metrics_scraped_pre_kill = True
                        finalize_retries_delta = max(
                            finalize_retries_delta,
                            retries_now - baseline_retries,
                        )
                        held_ends_pre_kill = held_now
                        span_ended_delta = max(span_ended_delta, span_now - baseline_span_ended)
                    primary_end_detail = await _read_task_detail_retry(
                        primary_obs_app,
                        end_handle.task_id,
                    )
                    if (
                        primary_end_detail is not None
                        and primary_end_detail.task_row.status == 'COMPLETED'
                    ):
                        end_primary_committed_locally = True
                    if (
                        end_ack_before_kill
                        or (
                            syncrep_wait_observed
                            and end_primary_committed_locally
                            and finalize_retries_delta >= 1
                        )
                        or time.monotonic() >= local_wait_deadline
                    ):
                        break
                    await asyncio.sleep(POLL_SLICE_S)

                # Confirm standby is still absent and count producer rows locally committed on primary.
                standby_absent_during_observe = await asyncio.to_thread(
                    _is_sync_standby_absent,
                    tier2_env.primary_direct_db_url,
                )
                primary_probe_ids = await list_task_ids_by_name(
                    primary_obs_app,
                    task_name=L27_PROBE_TASK_NAME,
                )
                producer_primary_committed_count = len(primary_probe_ids)

                if _attempt_completed_event_seen(tier2_env, end_tid):
                    end_ack_before_kill = True
                ok_final, retries_final, held_final, span_final = await asyncio.to_thread(
                    _scrape_finalize_counters,
                    metrics_client,
                )
                if ok_final:
                    metrics_scraped_pre_kill = True
                    finalize_retries_delta = max(
                        finalize_retries_delta,
                        retries_final - baseline_retries,
                    )
                    held_ends_pre_kill = held_final
                    span_ended_delta = max(span_ended_delta, span_final - baseline_span_ended)

                # Disable all proxies, SIGKILL & fence pg-primary, then start & promote pg-standby.
                await _disable_proxies(tier2_env, ALL_PROXIES)
                primary_killed_fenced, primary_kill_state = await _kill_and_fence_primary(tier2_env)

                await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-standby')
                await asyncio.to_thread(
                    wait_postgres,
                    tier2_env.standby_direct_db_url,
                    timeout_s=STANDBY_READY_TIMEOUT_S,
                )
                promoted_ok, new_tl = await asyncio.to_thread(
                    promote_standby,
                    tier2_env.standby_direct_db_url,
                    wait_seconds=STANDBY_PROMOTE_WAIT_S,
                )
                post_in_rec, post_standby_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    tier2_env.standby_direct_db_url,
                )
                standby_promoted_new_timeline = (
                    promoted_ok
                    and not post_in_rec
                    and new_tl > pre_primary_timeline
                    and post_standby_timeline > pre_primary_timeline
                )
                tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url

                # Repoint producer-pg ONLY first to inspect promoted standby BEFORE worker reconnects.
                prod_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    PRODUCER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                if not prod_repointed:
                    raise RuntimeError('L27-standby-lost producer-pg repoint read-back failed')

                standby_probe_ids = await list_task_ids_by_name(app, task_name=L27_PROBE_TASK_NAME)
                standby_had_unacked_send_count = len(standby_probe_ids)

                pre_repoint_detail = await _read_task_detail_retry(app, end_handle.task_id)
                pre_repoint_end_completed = (
                    pre_repoint_detail is not None
                    and pre_repoint_detail.task_row.status == 'COMPLETED'
                )

                # Now repoint worker proxies so the surviving worker flushes its held end on timeline 2.
                worker_repointed = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    WORKER_PROXIES,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                proxy_repoint_verified = prod_repointed and worker_repointed

                terminal_wait_s = max(
                    TERMINAL_WAIT_MIN_S,
                    timing.check_interval_s + TERMINAL_WAIT_MARGIN_S,
                )
                read, detail = await wait_task_handle_detail(
                    app,
                    end_handle,
                    timeout_s=terminal_wait_s,
                )
                final_completed = detail.task_row.status == 'COMPLETED'
                final_result_exact = (
                    isinstance(read, Ok)
                    and isinstance(read.ok_value, Succeeded)
                    and read.ok_value.value == expected_result
                )
                final_attempt_count = len(detail.attempts)
                final_recorded_by_recovery = bool(
                    detail.attempts
                    and attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery',
                )

                ack_deadline = time.monotonic() + ACK_POLL_TIMEOUT_S
                while time.monotonic() < ack_deadline:
                    if _attempt_completed_event_seen(tier2_env, end_tid):
                        end_ack_after_promotion = True
                        break
                    await asyncio.sleep(POLL_SLICE_S)

                held_ends_after_promotion = await _wait_held_ends_zero(metrics_client)
                ok_post, _, _, span_post = await asyncio.to_thread(
                    _scrape_finalize_counters,
                    metrics_client,
                )
                if ok_post:
                    span_ended_delta = max(span_ended_delta, span_post - baseline_span_ended)

                primary_after = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-primary')
                primary_remained_fenced = is_primary_fence_intact(primary_kill_state, primary_after)
                worker_after = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                worker_alive_zero_restarts = (
                    worker_after.running and (worker_after.restart_count - worker_restart_base) == 0
                )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        try:
            tier2_env.write_gate(run_id, f'{end_case_id}_go')
        except OSError as exc:
            cleanup_errors.append(f'L27-standby-lost gate {end_case_id}: {type(exc).__name__}: {exc}')
        await _close_app_safely(probe_producer_app, cleanup_errors, label='L27-standby-lost probe_producer_app')
        await _close_app_safely(primary_obs_app, cleanup_errors, label='L27-standby-lost primary_obs_app')
        try:
            await asyncio.to_thread(
                tier2_env.stop_service_recorded,
                'worker',
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'L27-standby-lost stop worker: {type(exc).__name__}: {exc}')
        if not (primary_killed_fenced and not standby_promoted_new_timeline):
            try:
                leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
                if leftovers:
                    cleanup_errors.append(f'L27-standby-lost leftover worker backends: {leftovers}')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L27-standby-lost leftover backend check: {type(exc).__name__}: {exc}')

    obs = L27StandbyLostObservation(
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
        pre_sync_primary_ready=pre_sync_primary_ready,
        expected_producer_sends=L27_PRODUCER_SEND_COUNT,
        end_write_deadline_ms=bounds.end_write_deadline_ms,
        standby_stopped_proven=standby_stopped_proven,
        standby_absent_during_observe=standby_absent_during_observe,
        syncrep_wait_observed=syncrep_wait_observed,
        producer_sends_attempted=producer_sends_attempted,
        producer_sends_succeeded=producer_sends_succeeded,
        producer_sends_retryable_errors=producer_sends_retryable_errors,
        producer_primary_committed_count=producer_primary_committed_count,
        end_primary_committed_locally=end_primary_committed_locally,
        metrics_scraped_pre_kill=metrics_scraped_pre_kill,
        finalize_retries_delta=finalize_retries_delta,
        held_ends_pre_kill=held_ends_pre_kill,
        span_ended_delta=span_ended_delta,
        end_ack_before_kill=end_ack_before_kill,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        pre_primary_timeline=pre_primary_timeline,
        post_standby_timeline=post_standby_timeline,
        standby_had_unacked_send_count=standby_had_unacked_send_count,
        pre_repoint_end_completed=pre_repoint_end_completed,
        proxy_repoint_verified=proxy_repoint_verified,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        final_completed=final_completed,
        final_result_exact=final_result_exact,
        final_attempt_count=final_attempt_count,
        final_recorded_by_recovery=final_recorded_by_recovery,
        end_ack_after_promotion=end_ack_after_promotion,
        held_ends_after_promotion=held_ends_after_promotion,
    )
    decision = decide_l27_standby_lost_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL 16 sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'profile={timing.name} (end_write_deadline={bounds.end_write_deadline_ms}ms, '
        f'producer_timeout={L27_PRODUCER_POOL_TIMEOUT_S}s)'
    )
    cleanup_suffix = f'; cleanup_errors={cleanup_errors}' if cleanup_errors else ''
    err_prefix = (
        f'SETUP_FAILED: {setup_error}'
        if setup_error is not None
        else (f'INCONCLUSIVE (post-fault error): {post_fault_error}' if post_fault_error is not None else None)
    )
    summary = (
        f'{err_prefix} [reason={decision.reason}]{cleanup_suffix}'
        if err_prefix is not None
        else (
            f'timeline={pre_primary_timeline}->{post_standby_timeline} fenced={primary_remained_fenced} '
            f'sends(local={producer_primary_committed_count}/{L27_PRODUCER_SEND_COUNT},'
            f'ok={producer_sends_succeeded},retry_err={producer_sends_retryable_errors},'
            f'standby={standby_had_unacked_send_count}) '
            f'end(local={end_primary_committed_locally},retries={finalize_retries_delta},'
            f'held={held_ends_pre_kill},ack_pre={end_ack_before_kill},'
            f'pre_repoint={pre_repoint_end_completed},final={final_completed},'
            f'att={final_attempt_count},exact={final_result_exact},'
            f'ack_post={end_ack_after_promotion},held_post={held_ends_after_promotion}) '
            f'worker_alive={worker_alive_zero_restarts} [reason={decision.reason}]{cleanup_suffix}'
        )
    )
    rec = RowRecord(
        row='L27-standby-lost',
        fault=(
            f'Stop synchronous pg-standby, execute {L27_PRODUCER_SEND_COUNT} short-deadline sends '
            f'plus an ISOLATED worker end write, then SIGKILL & fence pg-primary and promote pg-standby'
        ),
        invariant=(
            'Neither producer sends nor worker ends are reported as success without the standby '
            '(warning captured on every run); zero acknowledged commits lost on failover and held '
            'end completes once on promoted standby with 0 worker restarts'
        ),
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'clocks': L27_CLOCK_DOCUMENTATION,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'end_write_deadline_ms': bounds.end_write_deadline_ms,
            'producer_pool_timeout_s': L27_PRODUCER_POOL_TIMEOUT_S,
            'standby_stopped_proven': standby_stopped_proven,
            'standby_absent_during_observe': standby_absent_during_observe,
            'syncrep_wait_observed': syncrep_wait_observed,
            'producer_sends_attempted': producer_sends_attempted,
            'producer_sends_succeeded': producer_sends_succeeded,
            'producer_sends_retryable_errors': producer_sends_retryable_errors,
            'producer_primary_committed_count': producer_primary_committed_count,
            'end_primary_committed_locally': end_primary_committed_locally,
            'metrics_scraped_pre_kill': metrics_scraped_pre_kill,
            'finalize_retries_delta': finalize_retries_delta,
            'held_ends_pre_kill': held_ends_pre_kill,
            'span_ended_delta': span_ended_delta,
            'end_ack_before_kill': end_ack_before_kill,
            'pre_primary_timeline': pre_primary_timeline,
            'post_standby_timeline': post_standby_timeline,
            'primary_remained_fenced': primary_remained_fenced,
            'standby_had_unacked_send_count': standby_had_unacked_send_count,
            'pre_repoint_end_completed': pre_repoint_end_completed,
            'proxy_repoint_verified': proxy_repoint_verified,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'final_completed': final_completed,
            'final_result_exact': final_result_exact,
            'final_attempt_count': final_attempt_count,
            'final_recorded_by_recovery': final_recorded_by_recovery,
            'end_ack_after_promotion': end_ack_after_promotion,
            'held_ends_after_promotion': held_ends_after_promotion,
            'verdict_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )

    if primary_killed_fenced and not standby_promoted_new_timeline:
        tier2_env.capture_logs('L27-standby-lost')
        rec.invariants_ok = False
        tier2_env.reporter.record(rec)
        if tier2_env.assert_all_green:
            pytest.fail(
                f'L27-standby-lost aborted before standby promotion: '
                f'post_fault_error={post_fault_error!r}, cleanup_errors={cleanup_errors}',
            )
    else:
        await tier2_env.verify_and_record_many(
            (rec,),
            log_prefix='L27-standby-lost',
            expected_task_ids=expected_task_ids,
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
    if cleanup_errors:
        pytest.fail(
            f'L27-standby-lost cleanup errors beside verdict {rec.verdict.value}: {cleanup_errors}',
        )
