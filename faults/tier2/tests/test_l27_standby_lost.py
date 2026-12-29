"""Tier 2 Fault Row L27: synchronous standby stopped at commit (``ReplicationWaitCancelled``).

Proves both matrix cells independently with zero shared verdict coloring:
- ``L27-task-end`` (``task-end-survives-outage/standby-lost``): stopping ``pg-standby`` while
  ``ISOLATED`` tasks finish causes end writes (initial commit and replay) to block in
  ``SyncRepWaitForLSN`` and cancel on the server clock within ``[deadline - tolerance, deadline + E]``
  (recording per-waiter cancel-to-reply times and cancelled-commit count per run). Although
  PostgreSQL commits locally on ``pg-primary``, the worker never emits ``AttemptRecordCompleted``
  while the standby is absent, increments ``perennial_finalize_retries_total`` across initial and
  replay sends for every task (``>= 2 * expected_tasks``), keeps ``perennial_finalize_held_ends >= 2``
  through the end of the observe window, and completes each task once with exact result once
  ``pg-standby`` returns inside the derived held span.
- ``L27-standby-lost`` (``sync-replication-no-loss/standby-lost``): with ``pg-standby`` stopped,
  3/3 delayed short-deadline producer ``send_async`` calls and 1 ``ISOLATED`` worker end write
  commit locally on ``pg-primary`` and cancel in ``SyncRepWaitForLSN`` within
  ``[deadline - tolerance, deadline + E]`` on the server clock, yet return retryable
  ``TaskSendEnqueueFailed`` (never ``Ok``) and emit zero ``AttemptRecordCompleted`` before
  ``pg-primary`` ``SIGKILL`` + fencing and ``pg-standby`` promotion. Fault proof confirms none of
  the unacknowledged primary-only commits reached the stopped standby (0 commits were acknowledged
  during the outage; acknowledged-commit durability is exercised by L24), and the surviving worker
  flushes its held end once on timeline 2 with zero restarts.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, Final
from uuid import UUID, uuid4

import psycopg
import pytest

import perennial

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.instance import (
    ATTEMPT_COMPLETED_EVENTS_FILE,
    EVENTS_DIR_NAME,
    app,
    fault_echo,
    fault_l1_finalize,
)
from faults.tier1.harness.compat_api import Ok, Succeeded, TaskHandle, is_ok, send_task
from faults.tier1.harness.db import wait_postgres
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    db_uuid_of,
    list_task_ids_by_name,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import attempt_recorded_by_kind
from faults.tier2.harness.observations import (
    AttemptEventNotSeen,
    AttemptEventReadFailed,
    AttemptEventSeen,
    FinalizeCountersReadFailed,
    FinalizeCountersSample,
    ProducerSendOutcomeKind,
    classify_producer_send_result,
    read_attempt_completed_event,
    read_task_detail_retry,
    scrape_finalize_counters,
    wait_held_ends_zero,
    wait_task_read_bounded,
)
from faults.tier2.harness.replication import (
    DB_CONNECT_TIMEOUT_S,
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    SyncRepWaiterTracker,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_sync_standby_absent,
    is_synchronous_primary_ready,
    parse_sync_rep_waiter_sample,
    promote_standby,
    wait_sync_standby_absent,
    wait_sync_standby_ready,
)
from faults.tier2.harness.verdicts import (
    L27_END_TASK_COUNT,
    L27_PROBE_ENQUEUE_DELAY_S,
    L27_PRODUCER_POOL_TIMEOUT_S,
    L27_PRODUCER_SEND_COUNT,
    L27StandbyLostObservation,
    L27TaskEndObservation,
    decide_l27_standby_lost_verdict,
    decide_l27_task_end_verdict,
    derive_l27_standby_lost_bounds,
    is_primary_fence_intact,
    l27_run_needs_recovery,
    lost_attempt_end_wait_s,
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
REAPER_PROXIES: Final[tuple[str, ...]] = ('reaper-pg', 'reaper-session-pg')

COMPLETE_TASKS_QUERY_SUBSTRING: Final = 'COMMIT'
# Any text: the application name picks the sends. The producer writes nothing else, and a send waits for the
# standby in its one statement, or in the `COMMIT` of its transaction (the first send of a client).
ENQUEUE_TASK_QUERY_SUBSTRING: Final = ''
L27_WORKER_APP_NAME: Final = 'fault_worker'
L27_PRODUCER_APP_NAME: Final = 'fault_producer_proxy'
L27_PROBE_TASK_NAME: Final = 'fault_echo'

_SYNC_REP_BY_APP_SQL: Final = """
WITH sample AS (
    SELECT (EXTRACT(EPOCH FROM now()) * 1000000)::bigint AS sample_now_us
)
SELECT
    s.sample_now_us,
    a.pid,
    (EXTRACT(EPOCH FROM a.query_start) * 1000000)::bigint AS query_start_us,
    a.query
FROM sample s
LEFT JOIN pg_stat_activity a
  ON a.datname = current_database()
 AND a.pid <> pg_backend_pid()
 AND a.wait_event = 'SyncRep'
 AND a.application_name = %s
 AND COALESCE(a.query, '') LIKE %s
ORDER BY a.query_start NULLS LAST, a.pid NULLS LAST
"""

STANDBY_STOP_POLL_S: Final = 0.2
STANDBY_STOP_VERIFY_TIMEOUT_S: Final = 15.0
PRIMARY_KILL_WAIT_S: Final = 15.0
STANDBY_PROMOTE_WAIT_S: Final = 30
MARKER_READY_TIMEOUT_S: Final = 45.0
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
DIRECT_OBS_POOL_TIMEOUT_S: Final = 5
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

L27_TASK_END_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'postgres_server_clock': (
        'standby_absent_server_epoch',
        'standby_returned_server_epoch',
        'syncrep_waiter.query_start_epoch',
        'syncrep_waiter.gone_at_epoch',
        'syncrep_waiter.wait_s',
        'syncrep_waiter.cancel_to_reply_s',
        'child_unbeat_span_s',
        'held_outage_span_s',
    ),
    'runner_monotonic': (
        'duration_s',
        'observe_window_s',
    ),
}

L27_STANDBY_LOST_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'postgres_server_clock': (
        'standby_absent_server_epoch',
        'end_waiter.query_start_epoch',
        'end_waiter.gone_at_epoch',
        'end_waiter.wait_s',
        'end_waiter.cancel_to_reply_s',
        'producer_waiter.query_start_epoch',
        'producer_waiter.gone_at_epoch',
        'producer_waiter.wait_s',
        'producer_waiter.cancel_to_reply_s',
        'child_unbeat_span_s',
    ),
    'runner_monotonic': (
        'duration_s',
        'observe_window_s',
        'proxy_outage_s',
        'end_held_total_s',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L27 setup fails before fault injection."""


def _events_file_path(tier2_env: Tier2FaultEnv) -> Path:
    return tier2_env.shared_dir / EVENTS_DIR_NAME / ATTEMPT_COMPLETED_EVENTS_FILE


def _count_attempt_completed_events(
    events_path: Path,
    task_ids: list[str],
    *,
    allow_partial_last_line: bool,
) -> tuple[int, bool, str | None]:
    """Return ``(seen_count, any_read_failed, first_error)`` for ``task_ids``."""
    seen = 0
    for tid in task_ids:
        outcome = read_attempt_completed_event(
            events_path,
            task_id=tid,
            allow_partial_last_line=allow_partial_last_line,
        )
        match outcome:
            case AttemptEventSeen():
                seen += 1
            case AttemptEventNotSeen():
                pass
            case AttemptEventReadFailed(reason=reason):
                return seen, True, reason
    return seen, False, None


async def _count_task_ended_feed_events(
    client: perennial.AsyncPerennial,
    task_ids: list[str],
    *,
    timeout_s: float,
) -> tuple[int, bool, str | None]:
    """Read the durable sequenced feed for ``TaskRunEndedEvent`` rows matching ``task_ids``.

    In 0.9.0, ``ops.on_notice`` is best-effort local delivery driven by ``FeedTap`` only when
    ``COMMIT`` returns ``Ok(())``; an ``AlreadyApplied`` replay after a cancelled
    ``SyncRepWaitForLSN`` commit emits no new pending feed row. The durable feed carries the
    committed ``TaskRunEndedEvent`` from the original local commit.
    """
    target_ids = frozenset(task_ids)
    reader = f'l27-end-{uuid4().hex}'
    registered = await client.feed.register(
        reader,
        start=perennial.FeedStart.OLDEST,
        max_lag=timedelta(minutes=5),
    )
    match registered:
        case perennial.ReaderRegistered(position=position):
            pass
        case perennial.ReaderAlreadyRegistered(position=position):
            pass
        case other:
            return 0, True, f'feed register {reader} refused: {other!r}'

    seen: set[str] = set()
    deadline = time.monotonic() + timeout_s
    try:
        while len(seen) < len(target_ids):
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            wait = timedelta(milliseconds=max(100, int(min(remaining, 1.0) * 1_000)))
            outcome = await client.feed.acknowledge_and_read(reader, acknowledge_to=position, max_wait=wait)
            match outcome:
                case perennial.FeedWindow(events=events, last_position=last_position):
                    position = last_position
                    for item in events:
                        if isinstance(item.event, perennial.TaskRunEndedEvent):
                            tid = db_uuid_of(item.event.run_id)
                            if tid in target_ids:
                                seen.add(tid)
                case perennial.FeedEmpty(position=last_position):
                    position = last_position
                case other:
                    return len(seen), True, f'feed read {reader} failed: {other!r}'
        return len(seen), False, None
    finally:
        await client.feed.unregister(reader)


async def _build_warm_app(
    db_url: str,
    *,
    pool_timeout_seconds: int,
) -> perennial.AsyncPerennial:
    """Create a dedicated ``AsyncPerennial`` handle (``give_up_after=0``) while standby is up."""
    created = perennial.AsyncPerennial.create(
        tier1_instance.definitions,
        database=perennial.Database(
            url=db_url,
            pool_size=2,
            acquire_timeout=timedelta(seconds=pool_timeout_seconds),
        ),
        give_up_after=timedelta(0),
    )
    if not isinstance(created, perennial.Ok):
        raise _PreFaultSetupError(f'Warm handle create refused for {db_url}: {created.error}')
    handle_app = created.value
    warm = await handle_app.ops.health()
    if not isinstance(warm, perennial.Found):
        await handle_app.close()
        raise _PreFaultSetupError(f'Warm handle health check failed on {db_url}: {warm}')
    return handle_app


async def _close_app_safely(
    handle_app: perennial.AsyncPerennial | None,
    cleanup_errors: list[str],
    *,
    label: str,
) -> None:
    if handle_app is None:
        return
    try:
        await handle_app.close()
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'{label}: close app: {type(exc).__name__}: {exc}')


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


def _sample_waiters_once_on_conn(
    conn: psycopg.Connection[tuple[object, ...]],
    *,
    query_substrings: tuple[str, ...],
    trackers: tuple[SyncRepWaiterTracker, ...],
    app_names: tuple[str, ...] = (L27_WORKER_APP_NAME,),
) -> bool:
    """Take atomic server-clock samples on ``conn`` filtered by ``application_name`` and record into ``trackers``."""
    try:
        with conn.cursor() as cur:
            for tracker, app_name, sub in zip(trackers, app_names, query_substrings, strict=False):
                cur.execute(_SYNC_REP_BY_APP_SQL, (app_name, f'%{sub}%'))
                sample = parse_sync_rep_waiter_sample(cur.fetchall())
                tracker.record_sample(sample)
    except (psycopg.Error, ValueError):
        return False
    return True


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
    events_path = _events_file_path(tier2_env)
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    primary_obs_app: perennial.AsyncPerennial | None = None
    staged_handles: dict[str, TaskHandle] = {}
    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    worker_restart_base = 0
    baseline_retries = 0
    baseline_span_ended = 0

    standby_stopped_proven = False
    standby_absent_server_epoch: float | None = None
    standby_returned_server_epoch: float | None = None
    syncrep_wait_observed = False
    standby_absent_during_observe = False

    end_tracker = SyncRepWaiterTracker(query_substring=COMPLETE_TASKS_QUERY_SUBSTRING)
    waiter_sample_failures = 0
    final_waiter_sample_ok = False
    metrics_sample_count = 0
    metrics_scrape_failures = 0
    event_sample_count = 0
    event_read_failed_while_stopped = False
    event_read_error_while_stopped: str | None = None
    primary_locally_committed_count = 0
    end_window_metrics_scraped = False
    finalize_retries_delta = 0
    held_ends_while_stopped = 0
    span_ended_delta = 0
    ack_while_standby_stopped = 0

    standby_returned_sync = False
    child_unbeat_span_s: float | None = None
    held_outage_span_s: float | None = None
    worker_alive_zero_restarts = False
    terminal_wait_timed_out_count = 0
    final_task_statuses: list[str] = []
    final_completed_count = 0
    final_exact_result_count = 0
    final_single_attempt_count = 0
    final_worker_recorded_count = 0
    event_read_failed_after_return = False
    event_read_error_after_return: str | None = None
    ack_after_return_count = 0
    post_return_metrics_scraped = False
    held_ends_after_return: int | None = None
    held_zero_sample_count = 0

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
                sent = await send_task(
                    fault_l1_finalize,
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

            base_scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
            match base_scrape:
                case FinalizeCountersSample(phase1_retries=base_r, span_ended=base_s):
                    baseline_retries = base_r
                    baseline_span_ended = base_s
                case FinalizeCountersReadFailed(reason=reason):
                    raise _PreFaultSetupError(f'Baseline scrape of worker /metrics failed: {reason}')
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L27-task-end stop pg-standby (deadline={bounds.end_write_deadline_ms}ms, '
                f'observe={bounds.task_end_observe_s:g}s < held_span={bounds.held_span_s:g}s)',
            )
            try:
                assert primary_obs_app is not None
                # Stop pg-standby cleanly (no reinit marker) and prove strict absence + sync GUCs at source.
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
                absent_snap = await asyncio.to_thread(
                    wait_sync_standby_absent,
                    tier2_env.primary_direct_db_url,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                    timeout_s=STANDBY_STOP_VERIFY_TIMEOUT_S,
                    poll_s=STANDBY_STOP_POLL_S,
                )
                standby_stopped_proven = absent_snap is not None
                if absent_snap is not None:
                    standby_absent_server_epoch = absent_snap.server_now_epoch

                # Release all gated ISOLATED tasks while standby is stopped.
                for cid in case_ids:
                    tier2_env.write_gate(run_id, f'{cid}_go')

                # Persistent primary connection for atomic server-clock SyncRep waiter sampling.
                waiter_conn = await asyncio.to_thread(
                    psycopg.connect,
                    tier2_env.primary_direct_db_url,
                    connect_timeout=DB_CONNECT_TIMEOUT_S,
                    autocommit=True,
                )
                try:
                    syncrep_deadline = time.monotonic() + bounds.syncrep_wait_timeout_s
                    t_first_syncrep_mono: float | None = None
                    while time.monotonic() < syncrep_deadline:
                        ok_w = await asyncio.to_thread(
                            _sample_waiters_once_on_conn,
                            waiter_conn,
                            query_substrings=(COMPLETE_TASKS_QUERY_SUBSTRING,),
                            trackers=(end_tracker,),
                        )
                        if not ok_w:
                            waiter_sample_failures += 1
                        if end_tracker.total_waiters_seen > 0:
                            syncrep_wait_observed = True
                            t_first_syncrep_mono = time.monotonic()
                            break
                        await asyncio.sleep(bounds.waiter_poll_s)

                    # Observe across >= 2 full end-write deadline cancellations (initial + replay),
                    # extending up to stuck_waiter_extension_cap_s only if a waiter stays stuck past deadline.
                    if syncrep_wait_observed and t_first_syncrep_mono is not None:
                        observe_until = t_first_syncrep_mono + bounds.task_end_observe_s
                        stuck_cap = t_first_syncrep_mono + bounds.stuck_waiter_extension_cap_s
                        while True:
                            ok_w = await asyncio.to_thread(
                                _sample_waiters_once_on_conn,
                                waiter_conn,
                                query_substrings=(COMPLETE_TASKS_QUERY_SUBSTRING,),
                                trackers=(end_tracker,),
                            )
                            if not ok_w:
                                waiter_sample_failures += 1
                            scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
                            match scrape:
                                case FinalizeCountersSample(
                                    phase1_retries=retries_now,
                                    held_ends=held_now,
                                    span_ended=span_now,
                                ):
                                    metrics_sample_count += 1
                                    finalize_retries_delta = max(
                                        finalize_retries_delta,
                                        retries_now - baseline_retries,
                                    )
                                    held_ends_while_stopped = held_now
                                    span_ended_delta = max(
                                        span_ended_delta,
                                        span_now - baseline_span_ended,
                                    )
                                case FinalizeCountersReadFailed():
                                    metrics_scrape_failures += 1

                            event_sample_count += 1
                            ack_now, ev_err, ev_reason = _count_attempt_completed_events(
                                events_path,
                                expected_task_ids,
                                allow_partial_last_line=True,
                            )
                            if ev_err:
                                event_read_failed_while_stopped = True
                                if event_read_error_while_stopped is None:
                                    event_read_error_while_stopped = ev_reason
                            ack_while_standby_stopped = max(ack_while_standby_stopped, ack_now)

                            now_mono = time.monotonic()
                            cur_summary = end_tracker.summarize(
                                deadline_s=bounds.end_write_deadline_s,
                                lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
                                worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
                            )
                            if (
                                cur_summary.exceeded_deadline_plus_e_count > 0
                                or (
                                    cur_summary.bounded_cancelled_waiters_count >= 2
                                    and finalize_retries_delta >= 2 * L27_END_TASK_COUNT
                                    and not end_tracker.has_active_waiter_past_deadline(
                                        deadline_s=bounds.end_write_deadline_s,
                                    )
                                )
                            ):
                                break
                            if now_mono >= observe_until:
                                if (
                                    end_tracker.has_active_waiter_past_deadline(
                                        deadline_s=bounds.end_write_deadline_s,
                                    )
                                    and now_mono < stuck_cap
                                ):
                                    await asyncio.sleep(
                                        min(bounds.waiter_poll_s, max(ZERO_SECONDS_S, stuck_cap - now_mono)),
                                    )
                                    continue
                                break
                            await asyncio.sleep(min(bounds.waiter_poll_s, observe_until - now_mono))

                        # Take one final waiter sample right at observe-window close.
                        final_waiter_sample_ok = await asyncio.to_thread(
                            _sample_waiters_once_on_conn,
                            waiter_conn,
                            query_substrings=(COMPLETE_TASKS_QUERY_SUBSTRING,),
                            trackers=(end_tracker,),
                        )
                        if not final_waiter_sample_ok:
                            waiter_sample_failures += 1
                finally:
                    await asyncio.to_thread(waiter_conn.close)

                if syncrep_wait_observed:
                    # Verify standby is STILL strictly absent (zero pg_standby row + sync GUCs intact).
                    end_absent_snap = await asyncio.to_thread(
                        fetch_sync_replication_snapshot,
                        tier2_env.primary_direct_db_url,
                    )
                    standby_absent_during_observe = is_sync_standby_absent(
                        end_absent_snap,
                        standby_app_name=SYNC_STANDBY_APP_NAME,
                        expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                    )

                    primary_locally_committed_count = 0
                    for handle in staged_handles.values():
                        detail = await read_task_detail_retry(
                            primary_obs_app,
                            UUID(handle.task_id),
                            timeout_s=bounds.primary_local_commit_poll_timeout_s,
                        )
                        if detail is not None and detail.task_row.status == 'COMPLETED':
                            primary_locally_committed_count += 1

                    # Strict final window-end /metrics scrape: GREEN requires THIS sample to succeed.
                    end_scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
                    match end_scrape:
                        case FinalizeCountersSample(
                            phase1_retries=retries_end,
                            held_ends=held_end,
                            span_ended=span_end,
                        ):
                            end_window_metrics_scraped = True
                            metrics_sample_count += 1
                            finalize_retries_delta = max(
                                finalize_retries_delta,
                                retries_end - baseline_retries,
                            )
                            held_ends_while_stopped = held_end
                            span_ended_delta = max(
                                span_ended_delta,
                                span_end - baseline_span_ended,
                            )
                        case FinalizeCountersReadFailed():
                            end_window_metrics_scraped = False
                            metrics_scrape_failures += 1

                    # Strict final read of AttemptRecordCompleted file at window close.
                    event_sample_count += 1
                    ack_end, ev_err_end, ev_reason_end = _count_attempt_completed_events(
                        events_path,
                        expected_task_ids,
                        allow_partial_last_line=False,
                    )
                    if ev_err_end:
                        event_read_failed_while_stopped = True
                        if event_read_error_while_stopped is None:
                            event_read_error_while_stopped = ev_reason_end
                    ack_while_standby_stopped = max(ack_while_standby_stopped, ack_end)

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
                standby_returned_server_epoch = return_snap.server_now_epoch

                # Wait boundedly for every held end via public APIs; timeout returns data (RED, never INCONCLUSIVE).
                for cid, handle in staged_handles.items():
                    bounded_read = await wait_task_read_bounded(
                        app,
                        handle,
                        timeout_s=bounds.terminal_wait_s,
                    )
                    final_task_statuses.append(bounded_read.last_status)
                    if bounded_read.timed_out:
                        terminal_wait_timed_out_count += 1
                    detail = bounded_read.detail
                    read = bounded_read.read
                    if detail is not None and detail.task_row.status == 'COMPLETED':
                        final_completed_count += 1
                    if (
                        isinstance(read, Ok)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_results[cid]
                    ):
                        final_exact_result_count += 1
                    if detail is not None and len(detail.attempts) == 1:
                        final_single_attempt_count += 1
                    if (
                        detail is not None
                        and detail.attempts
                        and attempt_recorded_by_kind(detail.attempts[0].phases) == 'worker'
                    ):
                        final_worker_recorded_count += 1

                # After standby return, verify committed TaskRunEndedEvent rows on the durable
                # feed (ops.on_notice intentionally skips AlreadyApplied replays after a cancelled
                # SyncRepWaitForLSN commit, and is kept only for ack_while_standby_stopped == 0).
                ack_after, ev_err_post, ev_reason_post = await _count_task_ended_feed_events(
                    app,
                    expected_task_ids,
                    timeout_s=bounds.ack_poll_timeout_s,
                )
                ack_after_return_count = ack_after
                if ev_err_post:
                    event_read_failed_after_return = True
                    event_read_error_after_return = ev_reason_post

                held_wait = await wait_held_ends_zero(
                    metrics_client,
                    timeout_s=bounds.held_zero_wait_timeout_s,
                    poll_s=bounds.waiter_poll_s,
                )
                held_ends_after_return = held_wait.held_ends
                held_zero_sample_count = held_wait.sample_count
                if held_wait.last_span_ended is not None:
                    span_ended_delta = max(span_ended_delta, held_wait.last_span_ended - baseline_span_ended)

                post_scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
                match post_scrape:
                    case FinalizeCountersSample(span_ended=span_post):
                        post_return_metrics_scraped = held_ends_after_return is not None
                        span_ended_delta = max(span_ended_delta, span_post - baseline_span_ended)
                    case FinalizeCountersReadFailed():
                        post_return_metrics_scraped = False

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

    end_summary = end_tracker.summarize(
        deadline_s=bounds.end_write_deadline_s,
        lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
        worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
    )
    if (
        standby_absent_server_epoch is not None
        and end_summary.earliest_query_start_epoch is not None
    ):
        child_unbeat_span_s = round(
            end_summary.earliest_query_start_epoch - standby_absent_server_epoch,
            3,
        )
    if (
        standby_returned_server_epoch is not None
        and end_summary.earliest_query_start_epoch is not None
    ):
        held_outage_span_s = round(
            standby_returned_server_epoch - end_summary.earliest_query_start_epoch,
            3,
        )

    obs = L27TaskEndObservation(
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
        pre_sync_primary_ready=pre_sync_primary_ready,
        expected_tasks=L27_END_TASK_COUNT,
        end_write_deadline_ms=bounds.end_write_deadline_ms,
        standby_stopped_proven=standby_stopped_proven,
        syncrep_wait_observed=syncrep_wait_observed,
        standby_absent_during_observe=standby_absent_during_observe,
        waiter_sample_count=end_summary.sample_count,
        waiter_sample_failed=(end_summary.sample_count == 0) or (not final_waiter_sample_ok),
        cancelled_waiters_count=end_summary.cancelled_waiters_count,
        bounded_cancelled_waiters_count=end_summary.bounded_cancelled_waiters_count,
        waiters_ended_too_early_count=end_summary.ended_too_early_count,
        waiters_exceeded_deadline_plus_e_count=end_summary.exceeded_deadline_plus_e_count,
        cancel_to_reply_samples_s=end_summary.cancel_to_reply_samples_s,
        primary_locally_committed_count=primary_locally_committed_count,
        end_window_metrics_scraped=end_window_metrics_scraped,
        finalize_retries_delta=finalize_retries_delta,
        held_ends_while_stopped=held_ends_while_stopped,
        span_ended_delta=span_ended_delta,
        event_read_failed_while_stopped=event_read_failed_while_stopped,
        ack_while_standby_stopped=ack_while_standby_stopped,
        standby_returned_sync=standby_returned_sync,
        child_unbeat_span_s=child_unbeat_span_s,
        max_child_unbeat_span_s=bounds.max_child_unbeat_span_s,
        held_outage_span_s=held_outage_span_s,
        held_span_s=bounds.held_span_s,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        terminal_wait_timed_out_count=terminal_wait_timed_out_count,
        final_task_statuses=tuple(final_task_statuses),
        final_completed_count=final_completed_count,
        final_exact_result_count=final_exact_result_count,
        final_single_attempt_count=final_single_attempt_count,
        final_worker_recorded_count=final_worker_recorded_count,
        event_read_failed_after_return=event_read_failed_after_return,
        ack_after_return_count=ack_after_return_count,
        post_return_metrics_scraped=post_return_metrics_scraped,
        held_ends_after_return=held_ends_after_return,
    )
    decision = decide_l27_task_end_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'ISOLATED tasks; profile={timing.name} (end_write_deadline={bounds.end_write_deadline_ms}ms, '
        f'E={bounds.worst_end_after_deadline_s:g}s, observe={bounds.task_end_observe_s:g}s < '
        f'held_span={bounds.held_span_s:g}s, W-I={bounds.max_child_unbeat_span_s:g}s)'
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
            f'standby_stopped={standby_stopped_proven} waiters(cancelled={end_summary.cancelled_waiters_count},'
            f'bounded={end_summary.bounded_cancelled_waiters_count},'
            f'over={end_summary.exceeded_deadline_plus_e_count},'
            f'c2r_s={list(end_summary.cancel_to_reply_samples_s)}) '
            f'primary_local={primary_locally_committed_count}/{L27_END_TASK_COUNT} '
            f'retries_delta={finalize_retries_delta} held_stopped={held_ends_while_stopped} '
            f'ack_stopped={ack_while_standby_stopped} span_ended={span_ended_delta} '
            f'spans(unbeat={child_unbeat_span_s}s,held={held_outage_span_s}s) '
            f'returned={standby_returned_sync} timed_out={terminal_wait_timed_out_count} '
            f'completed={final_completed_count}/{L27_END_TASK_COUNT} '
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
            f'(observe {bounds.task_end_observe_s:g}s across initial + replay end-write deadline '
            f'cancels on server clock), then restart pg-standby'
        ),
        invariant=(
            f'End writes cancel in SyncRepWaitForLSN within [deadline - tol, deadline + E] on the '
            f'server clock (cancelled_commits={end_summary.bounded_cancelled_waiters_count} this run; '
            f'never acknowledged while standby is absent even after local primary commit); ends stay '
            f'held across initial + replay cancels for every task (retries_delta >= {2 * L27_END_TASK_COUNT}) '
            f'and store once with exact results after standby returns with 0 worker restarts'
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
            'clocks': L27_TASK_END_CLOCK_DOCUMENTATION,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'end_write_deadline_ms': bounds.end_write_deadline_ms,
            'end_waiter_min_s': bounds.end_waiter_min_s,
            'end_waiter_max_s': bounds.end_waiter_max_s,
            'held_span_s': bounds.held_span_s,
            'max_child_unbeat_span_s': bounds.max_child_unbeat_span_s,
            'observe_window_s': bounds.task_end_observe_s,
            'terminal_wait_s': bounds.terminal_wait_s,
            'standby_stopped_proven': standby_stopped_proven,
            'standby_absent_server_epoch': standby_absent_server_epoch,
            'standby_returned_server_epoch': standby_returned_server_epoch,
            'syncrep_wait_observed': syncrep_wait_observed,
            'standby_absent_during_observe': standby_absent_during_observe,
            'waiter_sample_count': end_summary.sample_count,
            'waiter_sample_failures': waiter_sample_failures,
            'cancelled_waiters_count': end_summary.cancelled_waiters_count,
            'bounded_cancelled_waiters_count': end_summary.bounded_cancelled_waiters_count,
            'waiters_ended_too_early_count': end_summary.ended_too_early_count,
            'waiters_exceeded_deadline_plus_e_count': end_summary.exceeded_deadline_plus_e_count,
            'wait_durations_s': list(end_summary.wait_durations_s),
            'cancel_to_reply_samples_s': list(end_summary.cancel_to_reply_samples_s),
            'max_cancel_to_reply_s': end_summary.max_cancel_to_reply_s,
            'waiter_records': [r.to_metric_dict() for r in end_summary.records],
            'metrics_sample_count': metrics_sample_count,
            'metrics_scrape_failures': metrics_scrape_failures,
            'event_sample_count': event_sample_count,
            'event_read_failed_while_stopped': event_read_failed_while_stopped,
            'event_read_error_while_stopped': event_read_error_while_stopped,
            'primary_locally_committed_count': primary_locally_committed_count,
            'end_window_metrics_scraped': end_window_metrics_scraped,
            'finalize_retries_delta': finalize_retries_delta,
            'held_ends_while_stopped': held_ends_while_stopped,
            'span_ended_delta': span_ended_delta,
            'ack_while_standby_stopped': ack_while_standby_stopped,
            'standby_returned_sync': standby_returned_sync,
            'child_unbeat_span_s': child_unbeat_span_s,
            'held_outage_span_s': held_outage_span_s,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'terminal_wait_timed_out_count': terminal_wait_timed_out_count,
            'final_task_statuses': final_task_statuses,
            'final_completed_count': final_completed_count,
            'final_exact_result_count': final_exact_result_count,
            'final_single_attempt_count': final_single_attempt_count,
            'final_worker_recorded_count': final_worker_recorded_count,
            'event_read_failed_after_return': event_read_failed_after_return,
            'event_read_error_after_return': event_read_error_after_return,
            'ack_after_return_count': ack_after_return_count,
            'post_return_metrics_scraped': post_return_metrics_scraped,
            'held_ends_after_return': held_ends_after_return,
            'held_zero_sample_count': held_zero_sample_count,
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


async def _end_run_by_recovery(tier2_env: Tier2FaultEnv, end_handle: TaskHandle) -> str:
    """Start a reaper on the promoted standby, wait for the end of the run, and stop the reaper.

    Returns the last status of the run. A run that recovery does not end stays open, and INV-1 reports it.
    """
    repointed = await asyncio.to_thread(
        tier2_env.repoint_proxies,
        REAPER_PROXIES,
        upstream=STANDBY_UPSTREAM,
        enabled=True,
    )
    if not repointed:
        raise RuntimeError('L27-standby-lost reaper proxies repoint read-back failed')
    try:
        await tier2_env.start_reaper_ready()
        recovered = await wait_task_read_bounded(
            app,
            end_handle,
            timeout_s=lost_attempt_end_wait_s(tier2_env.timing),
        )
    finally:
        await asyncio.to_thread(tier2_env.stop_service_recorded, 'reaper')
    return recovered.last_status


@pytest.mark.fault_row('L27-standby-lost')
@pytest.mark.asyncio(loop_scope='session')
async def test_l27_standby_lost_no_unreplicated_ack_across_failover(tier2_env: Tier2FaultEnv) -> None:
    """L27-standby-lost: no send or end acknowledged without standby; held end lands once after failover."""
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
    events_path = _events_file_path(tier2_env)
    metrics_client = WorkerMetricsClient(
        tier2_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )

    primary_obs_app: perennial.AsyncPerennial | None = None
    probe_producer_app: perennial.AsyncPerennial | None = None
    end_handle: TaskHandle | None = None
    end_tid = ''
    setup_error: str | None = None
    post_fault_error: str | None = None

    pre_sync_primary_ready = False
    pre_primary_timeline = 0
    worker_restart_base = 0
    baseline_retries = 0
    baseline_span_ended = 0

    standby_stopped_proven = False
    standby_absent_server_epoch: float | None = None
    standby_absent_during_observe = False
    syncrep_wait_observed = False

    end_tracker = SyncRepWaiterTracker(query_substring=COMPLETE_TASKS_QUERY_SUBSTRING)
    producer_tracker = SyncRepWaiterTracker(query_substring=ENQUEUE_TASK_QUERY_SUBSTRING)
    waiter_sample_failures = 0
    final_waiter_sample_ok = False
    metrics_sample_count = 0
    metrics_scrape_failures = 0
    event_sample_count = 0

    producer_sends_attempted = 0
    producer_sends_succeeded = 0
    producer_sends_retryable_errors = 0
    producer_sends_non_retryable_errors = 0
    producer_sends_other_errors = 0
    producer_error_causes: list[str] = []
    producer_primary_committed_count = 0

    end_primary_committed_locally = False
    end_window_metrics_scraped = False
    finalize_retries_delta = 0
    held_ends_pre_kill = 0
    span_ended_delta = 0
    event_read_failed_pre_kill = False
    event_read_error_pre_kill: str | None = None
    end_ack_before_kill = False

    primary_killed_fenced = False
    primary_kill_state: ContainerState | None = None
    primary_remained_fenced = False
    standby_promoted_new_timeline = False
    post_standby_timeline = 0
    standby_had_unacked_send_count = 0
    pre_repoint_end_completed = False
    proxy_repoint_verified = False

    t_first_end_syncrep_mono: float | None = None
    t_proxy_disable_mono: float | None = None
    t_worker_repoint_mono: float | None = None
    child_unbeat_span_s: float | None = None
    proxy_outage_s: float | None = None
    end_held_total_s: float | None = None

    worker_alive_zero_restarts = False
    terminal_wait_timed_out = False
    final_task_status = 'NOT_SAMPLED'
    final_completed = False
    final_result_exact = False
    final_attempt_count = 0
    final_recorded_by_recovery = False
    event_read_failed_after_promotion = False
    event_read_error_after_promotion: str | None = None
    end_ack_after_promotion = False
    post_promotion_metrics_scraped = False
    held_ends_after_promotion: int | None = None
    held_zero_sample_count = 0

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
            primary_probe_ids_before = set(
                await list_task_ids_by_name(primary_obs_app, task_name=L27_PROBE_TASK_NAME),
            )

            # 3. Start worker and stage one gated ISOLATED task.
            await tier2_env.start_worker_ready()
            worker_restart_base = (await asyncio.to_thread(tier2_env.docker.inspect, 'worker')).restart_count

            sent_end = await send_task(
                fault_l1_finalize,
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

            base_scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
            match base_scrape:
                case FinalizeCountersSample(phase1_retries=base_r, span_ended=base_s):
                    baseline_retries = base_r
                    baseline_span_ended = base_s
                case FinalizeCountersReadFailed(reason=reason):
                    raise _PreFaultSetupError(f'Baseline scrape of worker /metrics failed: {reason}')

            # Warm runner's main app pool before fault injection.
            await read_task_detail_retry(
                app,
                UUID(end_handle.task_id),
                timeout_s=bounds.primary_local_commit_poll_timeout_s,
            )
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            tier2_env.mark_fault_injected(
                f'L27-standby-lost stop pg-standby -> {L27_PRODUCER_SEND_COUNT} delayed sends + '
                f'ISOLATED end -> SIGKILL primary -> promote pg-standby',
            )
            try:
                assert primary_obs_app is not None
                assert end_handle is not None
                # Stop pg-standby cleanly (no reinit marker) and prove strict absence + sync GUCs at source.
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
                absent_snap = await asyncio.to_thread(
                    wait_sync_standby_absent,
                    tier2_env.primary_direct_db_url,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                    timeout_s=STANDBY_STOP_VERIFY_TIMEOUT_S,
                    poll_s=STANDBY_STOP_POLL_S,
                )
                standby_stopped_proven = absent_snap is not None
                if absent_snap is not None:
                    standby_absent_server_epoch = absent_snap.server_now_epoch

                # Release the ISOLATED task gate concurrently with 3 delayed short-deadline producer sends
                # while one persistent primary cursor tracks SyncRep waiters for BOTH statements.
                tier2_env.write_gate(run_id, f'{end_case_id}_go')

                waiter_conn = await asyncio.to_thread(
                    psycopg.connect,
                    tier2_env.primary_direct_db_url,
                    connect_timeout=DB_CONNECT_TIMEOUT_S,
                    autocommit=True,
                )
                stop_sampler = asyncio.Event()

                async def _sampler_loop() -> None:
                    nonlocal waiter_sample_failures, syncrep_wait_observed, t_first_end_syncrep_mono
                    while not stop_sampler.is_set():
                        ok_w = await asyncio.to_thread(
                            _sample_waiters_once_on_conn,
                            waiter_conn,
                            query_substrings=(
                                COMPLETE_TASKS_QUERY_SUBSTRING,
                                ENQUEUE_TASK_QUERY_SUBSTRING,
                            ),
                            trackers=(end_tracker, producer_tracker),
                            app_names=(L27_WORKER_APP_NAME, L27_PRODUCER_APP_NAME),
                        )
                        if not ok_w:
                            waiter_sample_failures += 1
                        if end_tracker.total_waiters_seen > 0 and not syncrep_wait_observed:
                            syncrep_wait_observed = True
                            t_first_end_syncrep_mono = time.monotonic()
                        await asyncio.sleep(bounds.waiter_poll_s)

                async def _run_producer_sends() -> None:
                    nonlocal producer_sends_attempted, producer_sends_succeeded
                    nonlocal producer_sends_retryable_errors, producer_sends_non_retryable_errors
                    nonlocal producer_sends_other_errors
                    for idx in range(L27_PRODUCER_SEND_COUNT):
                        producer_sends_attempted += 1
                        res = await probe_producer_app.send(
                            fault_echo,
                            {'label': f'{run_id}_p{idx}'},
                            delay=timedelta(seconds=L27_PROBE_ENQUEUE_DELAY_S),
                        )
                        classified = classify_producer_send_result(res)
                        match classified.kind:
                            case ProducerSendOutcomeKind.SUCCEEDED:
                                producer_sends_succeeded += 1
                            case ProducerSendOutcomeKind.RETRYABLE_ENQUEUE_FAILED:
                                producer_sends_retryable_errors += 1
                                if classified.cause_class is not None:
                                    producer_error_causes.append(classified.cause_class)
                            case ProducerSendOutcomeKind.NON_RETRYABLE_ENQUEUE_FAILED:
                                producer_sends_non_retryable_errors += 1
                                if classified.cause_class is not None:
                                    producer_error_causes.append(classified.cause_class)
                            case ProducerSendOutcomeKind.OTHER_SEND_ERROR:
                                producer_sends_other_errors += 1
                                if classified.error_type is not None:
                                    producer_error_causes.append(classified.error_type)

                sampler_task = asyncio.create_task(_sampler_loop())
                try:
                    await _run_producer_sends()

                    # Wait for the worker end write to enter SyncRepWaitForLSN.
                    syncrep_deadline = time.monotonic() + bounds.syncrep_wait_timeout_s
                    while not syncrep_wait_observed and time.monotonic() < syncrep_deadline:
                        event_sample_count += 1
                        ack_now, ev_err, ev_reason = _count_attempt_completed_events(
                            events_path,
                            [end_tid],
                            allow_partial_last_line=True,
                        )
                        if ev_err:
                            event_read_failed_pre_kill = True
                            if event_read_error_pre_kill is None:
                                event_read_error_pre_kill = ev_reason
                            break
                        if ack_now > 0:
                            end_ack_before_kill = True
                            break
                        await asyncio.sleep(bounds.waiter_poll_s)

                    # Observe until at least 1 end waiter cancels within bounds + local commit + retry,
                    # extending up to stuck_waiter_extension_cap_s only if an active waiter is stuck past deadline.
                    anchor_mono = (
                        t_first_end_syncrep_mono
                        if t_first_end_syncrep_mono is not None
                        else time.monotonic()
                    )
                    observe_until = anchor_mono + max(
                        bounds.failover_end_observe_s,
                        bounds.primary_local_commit_poll_timeout_s,
                    )
                    stuck_cap = anchor_mono + bounds.stuck_waiter_extension_cap_s
                    while True:
                        event_sample_count += 1
                        ack_now, ev_err, ev_reason = _count_attempt_completed_events(
                            events_path,
                            [end_tid],
                            allow_partial_last_line=True,
                        )
                        if ev_err:
                            event_read_failed_pre_kill = True
                            if event_read_error_pre_kill is None:
                                event_read_error_pre_kill = ev_reason
                        if ack_now > 0:
                            end_ack_before_kill = True

                        scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
                        match scrape:
                            case FinalizeCountersSample(
                                phase1_retries=retries_now,
                                held_ends=held_now,
                                span_ended=span_now,
                            ):
                                metrics_sample_count += 1
                                finalize_retries_delta = max(
                                    finalize_retries_delta,
                                    retries_now - baseline_retries,
                                )
                                held_ends_pre_kill = held_now
                                span_ended_delta = max(
                                    span_ended_delta,
                                    span_now - baseline_span_ended,
                                )
                            case FinalizeCountersReadFailed():
                                metrics_scrape_failures += 1

                        primary_end_detail = await read_task_detail_retry(
                            primary_obs_app,
                            UUID(end_handle.task_id),
                            timeout_s=bounds.primary_local_commit_poll_timeout_s,
                        )
                        if (
                            primary_end_detail is not None
                            and primary_end_detail.task_row.status == 'COMPLETED'
                        ):
                            end_primary_committed_locally = True

                        cur_end_summary = end_tracker.summarize(
                            deadline_s=bounds.end_write_deadline_s,
                            lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
                            worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
                        )
                        if (
                            end_ack_before_kill
                            or cur_end_summary.exceeded_deadline_plus_e_count > 0
                            or (
                                syncrep_wait_observed
                                and end_primary_committed_locally
                                and finalize_retries_delta >= 1
                                and cur_end_summary.bounded_cancelled_waiters_count >= 1
                            )
                        ):
                            break
                        now_mono = time.monotonic()
                        if now_mono >= observe_until:
                            if (
                                end_tracker.has_active_waiter_past_deadline(
                                    deadline_s=bounds.end_write_deadline_s,
                                )
                                and now_mono < stuck_cap
                            ):
                                await asyncio.sleep(
                                    min(bounds.waiter_poll_s, max(ZERO_SECONDS_S, stuck_cap - now_mono)),
                                )
                                continue
                            break
                        await asyncio.sleep(bounds.waiter_poll_s)
                finally:
                    stop_sampler.set()
                    await sampler_task
                    # Take one final waiter sample right before closing the connection.
                    final_waiter_sample_ok = await asyncio.to_thread(
                        _sample_waiters_once_on_conn,
                        waiter_conn,
                        query_substrings=(
                            COMPLETE_TASKS_QUERY_SUBSTRING,
                            ENQUEUE_TASK_QUERY_SUBSTRING,
                        ),
                        trackers=(end_tracker, producer_tracker),
                        app_names=(L27_WORKER_APP_NAME, L27_PRODUCER_APP_NAME),
                    )
                    if not final_waiter_sample_ok:
                        waiter_sample_failures += 1
                    await asyncio.to_thread(waiter_conn.close)

                # Confirm standby is STILL strictly absent and count producer rows committed locally on primary.
                end_absent_snap = await asyncio.to_thread(
                    fetch_sync_replication_snapshot,
                    tier2_env.primary_direct_db_url,
                )
                standby_absent_during_observe = is_sync_standby_absent(
                    end_absent_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                primary_probe_ids = await list_task_ids_by_name(
                    primary_obs_app,
                    task_name=L27_PROBE_TASK_NAME,
                )
                producer_primary_committed_count = len(set(primary_probe_ids) - primary_probe_ids_before)

                # Strict final pre-kill reads of AttemptRecordCompleted and worker /metrics.
                event_sample_count += 1
                ack_pre_final, ev_err_pre_final, ev_reason_pre_final = _count_attempt_completed_events(
                    events_path,
                    [end_tid],
                    allow_partial_last_line=False,
                )
                if ev_err_pre_final:
                    event_read_failed_pre_kill = True
                    if event_read_error_pre_kill is None:
                        event_read_error_pre_kill = ev_reason_pre_final
                if ack_pre_final > 0:
                    end_ack_before_kill = True

                final_pre_scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
                match final_pre_scrape:
                    case FinalizeCountersSample(
                        phase1_retries=retries_final,
                        held_ends=held_final,
                        span_ended=span_final,
                    ):
                        end_window_metrics_scraped = True
                        metrics_sample_count += 1
                        finalize_retries_delta = max(
                            finalize_retries_delta,
                            retries_final - baseline_retries,
                        )
                        held_ends_pre_kill = held_final
                        span_ended_delta = max(
                            span_ended_delta,
                            span_final - baseline_span_ended,
                        )
                    case FinalizeCountersReadFailed():
                        end_window_metrics_scraped = False
                        metrics_scrape_failures += 1

                # Disable all proxies, SIGKILL & fence pg-primary, then start & promote pg-standby.
                t_proxy_disable_mono = time.monotonic()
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
                standby_had_unacked_send_count = len(set(standby_probe_ids) - primary_probe_ids_before)

                pre_repoint_detail = await read_task_detail_retry(
                    app,
                    UUID(end_handle.task_id),
                    timeout_s=bounds.primary_local_commit_poll_timeout_s,
                )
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
                t_worker_repoint_mono = time.monotonic()
                proxy_repoint_verified = prod_repointed and worker_repointed

                # Wait boundedly via public API; timeout returns data (RED, never INCONCLUSIVE).
                bounded_read = await wait_task_read_bounded(
                    app,
                    end_handle,
                    timeout_s=bounds.terminal_wait_s,
                )
                terminal_wait_timed_out = bounded_read.timed_out
                final_task_status = bounded_read.last_status
                detail = bounded_read.detail
                read = bounded_read.read
                final_completed = detail is not None and detail.task_row.status == 'COMPLETED'
                final_result_exact = (
                    isinstance(read, Ok)
                    and isinstance(read.ok_value, Succeeded)
                    and read.ok_value.value == expected_result
                )
                final_attempt_count = len(detail.attempts) if detail is not None else 0
                final_recorded_by_recovery = bool(
                    detail is not None
                    and detail.attempts
                    and attempt_recorded_by_kind(detail.attempts[0].phases) == 'recovery',
                )

                ack_deadline = time.monotonic() + bounds.ack_poll_timeout_s
                while True:
                    ack_post, ev_err_post, ev_reason_post = _count_attempt_completed_events(
                        events_path,
                        [end_tid],
                        allow_partial_last_line=True,
                    )
                    if ev_err_post:
                        event_read_failed_after_promotion = True
                        event_read_error_after_promotion = ev_reason_post
                        break
                    if ack_post > 0:
                        end_ack_after_promotion = True
                        break
                    if time.monotonic() >= ack_deadline:
                        break
                    await asyncio.sleep(bounds.waiter_poll_s)

                ack_post_final, ev_err_post_final, ev_reason_post_final = _count_attempt_completed_events(
                    events_path,
                    [end_tid],
                    allow_partial_last_line=False,
                )
                if ev_err_post_final:
                    event_read_failed_after_promotion = True
                    if event_read_error_after_promotion is None:
                        event_read_error_after_promotion = ev_reason_post_final
                else:
                    end_ack_after_promotion = ack_post_final > 0

                held_wait = await wait_held_ends_zero(
                    metrics_client,
                    timeout_s=bounds.held_zero_wait_timeout_s,
                    poll_s=bounds.waiter_poll_s,
                )
                held_ends_after_promotion = held_wait.held_ends
                held_zero_sample_count = held_wait.sample_count
                if held_wait.last_span_ended is not None:
                    span_ended_delta = max(span_ended_delta, held_wait.last_span_ended - baseline_span_ended)

                post_scrape = await asyncio.to_thread(scrape_finalize_counters, metrics_client)
                match post_scrape:
                    case FinalizeCountersSample(span_ended=span_post):
                        post_promotion_metrics_scraped = held_ends_after_promotion is not None
                        span_ended_delta = max(span_ended_delta, span_post - baseline_span_ended)
                    case FinalizeCountersReadFailed():
                        post_promotion_metrics_scraped = False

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

    end_summary = end_tracker.summarize(
        deadline_s=bounds.end_write_deadline_s,
        lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
        worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
    )
    producer_summary = producer_tracker.summarize(
        deadline_s=bounds.producer_deadline_s,
        lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
        worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
    )
    if (
        standby_absent_server_epoch is not None
        and end_summary.earliest_query_start_epoch is not None
    ):
        child_unbeat_span_s = round(
            end_summary.earliest_query_start_epoch - standby_absent_server_epoch,
            3,
        )
    if t_proxy_disable_mono is not None and t_worker_repoint_mono is not None:
        proxy_outage_s = round(t_worker_repoint_mono - t_proxy_disable_mono, 3)
    if t_first_end_syncrep_mono is not None and t_worker_repoint_mono is not None:
        end_held_total_s = round(t_worker_repoint_mono - t_first_end_syncrep_mono, 3)

    obs = L27StandbyLostObservation(
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
        pre_sync_primary_ready=pre_sync_primary_ready,
        expected_producer_sends=L27_PRODUCER_SEND_COUNT,
        end_write_deadline_ms=bounds.end_write_deadline_ms,
        standby_stopped_proven=standby_stopped_proven,
        standby_absent_during_observe=standby_absent_during_observe,
        syncrep_wait_observed=syncrep_wait_observed,
        end_waiter_sample_count=end_summary.sample_count,
        end_waiter_sample_failed=(end_summary.sample_count == 0) or (not final_waiter_sample_ok),
        end_cancelled_waiters_count=end_summary.cancelled_waiters_count,
        end_bounded_cancelled_waiters_count=end_summary.bounded_cancelled_waiters_count,
        end_waiters_ended_too_early_count=end_summary.ended_too_early_count,
        end_waiters_exceeded_deadline_plus_e_count=end_summary.exceeded_deadline_plus_e_count,
        end_cancel_to_reply_samples_s=end_summary.cancel_to_reply_samples_s,
        producer_waiter_sample_count=producer_summary.sample_count,
        producer_waiter_sample_failed=(producer_summary.sample_count == 0) or (not final_waiter_sample_ok),
        producer_cancelled_waiters_count=producer_summary.cancelled_waiters_count,
        producer_bounded_cancelled_waiters_count=producer_summary.bounded_cancelled_waiters_count,
        producer_waiters_ended_too_early_count=producer_summary.ended_too_early_count,
        producer_waiters_exceeded_deadline_plus_e_count=producer_summary.exceeded_deadline_plus_e_count,
        producer_cancel_to_reply_samples_s=producer_summary.cancel_to_reply_samples_s,
        producer_sends_attempted=producer_sends_attempted,
        producer_sends_succeeded=producer_sends_succeeded,
        producer_sends_retryable_errors=producer_sends_retryable_errors,
        producer_sends_non_retryable_errors=producer_sends_non_retryable_errors,
        producer_sends_other_errors=producer_sends_other_errors,
        producer_error_causes=tuple(producer_error_causes),
        producer_primary_committed_count=producer_primary_committed_count,
        end_primary_committed_locally=end_primary_committed_locally,
        end_window_metrics_scraped=end_window_metrics_scraped,
        finalize_retries_delta=finalize_retries_delta,
        held_ends_pre_kill=held_ends_pre_kill,
        span_ended_delta=span_ended_delta,
        event_read_failed_pre_kill=event_read_failed_pre_kill,
        end_ack_before_kill=end_ack_before_kill,
        primary_killed_fenced=primary_killed_fenced,
        primary_remained_fenced=primary_remained_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        pre_primary_timeline=pre_primary_timeline,
        post_standby_timeline=post_standby_timeline,
        standby_had_unacked_send_count=standby_had_unacked_send_count,
        pre_repoint_end_completed=pre_repoint_end_completed,
        proxy_repoint_verified=proxy_repoint_verified,
        child_unbeat_span_s=child_unbeat_span_s,
        max_child_unbeat_span_s=bounds.max_child_unbeat_span_s,
        proxy_outage_s=proxy_outage_s,
        liveness_regain_bound_s=bounds.liveness_regain_bound_s,
        end_held_total_s=end_held_total_s,
        held_span_s=bounds.held_span_s,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        terminal_wait_timed_out=terminal_wait_timed_out,
        final_task_status=final_task_status,
        final_completed=final_completed,
        final_result_exact=final_result_exact,
        final_attempt_count=final_attempt_count,
        final_recorded_by_recovery=final_recorded_by_recovery,
        event_read_failed_after_promotion=event_read_failed_after_promotion,
        end_ack_after_promotion=end_ack_after_promotion,
        post_promotion_metrics_scraped=post_promotion_metrics_scraped,
        held_ends_after_promotion=held_ends_after_promotion,
    )
    decision = decide_l27_standby_lost_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    precondition_label = (
        f'Linux Docker host (Docker socket); PostgreSQL sync streaming '
        f'(fsync=on, synchronous_commit=on, synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}); '
        f'profile={timing.name} (end_write_deadline={bounds.end_write_deadline_ms}ms, '
        f'producer_timeout={L27_PRODUCER_POOL_TIMEOUT_S}s, E={bounds.worst_end_after_deadline_s:g}s, '
        f'RB={bounds.liveness_regain_bound_s:g}s, held_span={bounds.held_span_s:g}s)'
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
            f'waiters_bounded={producer_summary.bounded_cancelled_waiters_count}/{producer_summary.cancelled_waiters_count},'
            f'c2r_s={list(producer_summary.cancel_to_reply_samples_s)},'
            f'standby={standby_had_unacked_send_count}) '
            f'end(local={end_primary_committed_locally},'
            f'waiters_bounded={end_summary.bounded_cancelled_waiters_count}/{end_summary.cancelled_waiters_count},'
            f'c2r_s={list(end_summary.cancel_to_reply_samples_s)},'
            f'retries={finalize_retries_delta},held={held_ends_pre_kill},ack_pre={end_ack_before_kill},'
            f'pre_repoint={pre_repoint_end_completed},timed_out={terminal_wait_timed_out}({final_task_status}),'
            f'final={final_completed},att={final_attempt_count},exact={final_result_exact},'
            f'ack_post={end_ack_after_promotion},held_post={held_ends_after_promotion}) '
            f'spans(unbeat={child_unbeat_span_s}s,proxy={proxy_outage_s}s,held={end_held_total_s}s) '
            f'worker_alive={worker_alive_zero_restarts} [reason={decision.reason}]{cleanup_suffix}'
        )
    )
    total_cancelled = (
        producer_summary.bounded_cancelled_waiters_count
        + end_summary.bounded_cancelled_waiters_count
    )
    rec = RowRecord(
        row='L27-standby-lost',
        fault=(
            f'Stop synchronous pg-standby, execute {L27_PRODUCER_SEND_COUNT} delayed short-deadline '
            f'sends plus an ISOLATED worker end write, then SIGKILL & fence pg-primary and promote pg-standby'
        ),
        invariant=(
            f'Neither producer sends nor worker ends are reported as success without the standby '
            f'(cancelled_commits={total_cancelled} this run within [deadline - tol, deadline + E]); '
            f'fault proof confirms primary-only unacked commits are absent on promoted standby '
            f'(acknowledged-commit durability is not exercised here with 0 acked commits); held end '
            f'stores once on timeline 2 with 0 worker restarts'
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
            'clocks': L27_STANDBY_LOST_CLOCK_DOCUMENTATION,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'end_write_deadline_ms': bounds.end_write_deadline_ms,
            'producer_pool_timeout_s': L27_PRODUCER_POOL_TIMEOUT_S,
            'end_waiter_min_s': bounds.end_waiter_min_s,
            'end_waiter_max_s': bounds.end_waiter_max_s,
            'producer_waiter_min_s': bounds.producer_waiter_min_s,
            'producer_waiter_max_s': bounds.producer_waiter_max_s,
            'observe_window_s': bounds.failover_end_observe_s,
            'terminal_wait_s': bounds.terminal_wait_s,
            'max_child_unbeat_span_s': bounds.max_child_unbeat_span_s,
            'liveness_regain_bound_s': bounds.liveness_regain_bound_s,
            'held_span_s': bounds.held_span_s,
            'standby_stopped_proven': standby_stopped_proven,
            'standby_absent_server_epoch': standby_absent_server_epoch,
            'standby_absent_during_observe': standby_absent_during_observe,
            'syncrep_wait_observed': syncrep_wait_observed,
            'end_waiter_sample_count': end_summary.sample_count,
            'end_cancelled_waiters_count': end_summary.cancelled_waiters_count,
            'end_bounded_cancelled_waiters_count': end_summary.bounded_cancelled_waiters_count,
            'end_waiters_ended_too_early_count': end_summary.ended_too_early_count,
            'end_waiters_exceeded_deadline_plus_e_count': end_summary.exceeded_deadline_plus_e_count,
            'end_wait_durations_s': list(end_summary.wait_durations_s),
            'end_cancel_to_reply_samples_s': list(end_summary.cancel_to_reply_samples_s),
            'end_max_cancel_to_reply_s': end_summary.max_cancel_to_reply_s,
            'end_waiter_records': [r.to_metric_dict() for r in end_summary.records],
            'producer_waiter_sample_count': producer_summary.sample_count,
            'producer_cancelled_waiters_count': producer_summary.cancelled_waiters_count,
            'producer_bounded_cancelled_waiters_count': producer_summary.bounded_cancelled_waiters_count,
            'producer_waiters_ended_too_early_count': producer_summary.ended_too_early_count,
            'producer_waiters_exceeded_deadline_plus_e_count': producer_summary.exceeded_deadline_plus_e_count,
            'producer_wait_durations_s': list(producer_summary.wait_durations_s),
            'producer_cancel_to_reply_samples_s': list(producer_summary.cancel_to_reply_samples_s),
            'producer_max_cancel_to_reply_s': producer_summary.max_cancel_to_reply_s,
            'producer_waiter_records': [r.to_metric_dict() for r in producer_summary.records],
            'waiter_sample_failures': waiter_sample_failures,
            'metrics_sample_count': metrics_sample_count,
            'metrics_scrape_failures': metrics_scrape_failures,
            'event_sample_count': event_sample_count,
            'producer_sends_attempted': producer_sends_attempted,
            'producer_sends_succeeded': producer_sends_succeeded,
            'producer_sends_retryable_errors': producer_sends_retryable_errors,
            'producer_sends_non_retryable_errors': producer_sends_non_retryable_errors,
            'producer_sends_other_errors': producer_sends_other_errors,
            'producer_error_causes': producer_error_causes,
            'producer_primary_committed_count': producer_primary_committed_count,
            'end_primary_committed_locally': end_primary_committed_locally,
            'end_window_metrics_scraped': end_window_metrics_scraped,
            'finalize_retries_delta': finalize_retries_delta,
            'held_ends_pre_kill': held_ends_pre_kill,
            'span_ended_delta': span_ended_delta,
            'event_read_failed_pre_kill': event_read_failed_pre_kill,
            'event_read_error_pre_kill': event_read_error_pre_kill,
            'end_ack_before_kill': end_ack_before_kill,
            'pre_primary_timeline': pre_primary_timeline,
            'post_standby_timeline': post_standby_timeline,
            'primary_remained_fenced': primary_remained_fenced,
            'standby_had_unacked_send_count': standby_had_unacked_send_count,
            'pre_repoint_end_completed': pre_repoint_end_completed,
            'proxy_repoint_verified': proxy_repoint_verified,
            'child_unbeat_span_s': child_unbeat_span_s,
            'proxy_outage_s': proxy_outage_s,
            'end_held_total_s': end_held_total_s,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'terminal_wait_timed_out': terminal_wait_timed_out,
            'final_task_status': final_task_status,
            'final_completed': final_completed,
            'final_result_exact': final_result_exact,
            'final_attempt_count': final_attempt_count,
            'final_recorded_by_recovery': final_recorded_by_recovery,
            'event_read_failed_after_promotion': event_read_failed_after_promotion,
            'event_read_error_after_promotion': event_read_error_after_promotion,
            'end_ack_after_promotion': end_ack_after_promotion,
            'post_promotion_metrics_scraped': post_promotion_metrics_scraped,
            'held_ends_after_promotion': held_ends_after_promotion,
            'held_zero_sample_count': held_zero_sample_count,
            'verdict_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )

    # The verdict above holds only what the worker did. Recovery ends the run for the shared invariants.
    if end_handle is not None and l27_run_needs_recovery(obs):
        try:
            rec.metrics['status_after_recovery'] = await _end_run_by_recovery(tier2_env, end_handle)
        except _OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'L27-standby-lost recovery of the run: {type(exc).__name__}: {exc}')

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
