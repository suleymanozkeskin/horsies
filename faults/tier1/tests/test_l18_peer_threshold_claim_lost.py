"""Fault Rows ``L18-immediate`` and ``L18-grace``: Shorter-threshold peer recovery & owner lost-claim stop.

Two distinct workers run with different ``running_stale_threshold_ms``:
- ``worker-l18-owner``: ``120s`` (``fast``) / ``300s`` (``default-bounds``)
  (fail-closed window ``W = 60s`` / ``150s``).
- ``worker-l18-peer``: ``40s`` (``fast``) / ``120s`` (``default-bounds``)
  (``outage_tolerance = 3s`` / ``15s``; peer's own attempt-2 beats are also blocked by the lock,
  and peer survival is verified explicitly).

The owner runs two ``ISOLATED`` tasks:
1. ``L18-immediate`` (``fault_l18_kill_at_once``, default no-retry, no ``cancel_grace_ms``) ->
   recovered by peer into history as ``FAILED (WORKER_CRASHED)`` -> owner reads
   ``ClaimLost(InHistory)`` after unlock and kills the old child at once (``KillAtOnce``) within
   derived ``D + poll + slack``.
2. ``L18-grace`` (``fault_l18_kill_after_grace``, ``retry_for=[WORKER_CRASHED]``,
   ``cancel_grace_ms=2000``) -> recovered by peer and running attempt 2 on peer -> owner reads
   ``ClaimLost(LiveAtOtherClaim)`` after unlock, delivers ``CancelCause.CLAIM_LOST``, honors the
   2 s grace, and kills the ignoring child inside derived kill-after-cancel bounds with bounded
   overlap (``first_gone - attempt2_started_at <= D + cancel_grace``); attempt 1 writes nothing.

Continuous public monitoring sampling (``TaskDetail`` + ``TaskSummary.worker_id``) across the
entire lock window catches any owner over-claim of attempt 2 as ``RED`` (even on ``fast`` where
``claim_lease_ms=4000`` could later expire and allow a peer reclaim), while continuous
``sample_proc_stat`` polling from lock start records the earliest ``GONE`` time without mapping
``STOPPED_OR_ZOMBIE`` to ``GONE``.
"""

from __future__ import annotations

import asyncio
import http.client
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Final

import psycopg
import pytest

from horsies import Succeeded, TaskHandle, is_ok
from horsies.monitoring import TaskDetail, TaskSummary

from faults.tier1.app import instance
from faults.tier1.app.config import (
    L18_CANCEL_GRACE_MS,
    RUN_CLAIM_STATES_CHECKOUT_WAIT_MS,
    RUN_CLAIM_STATES_STATEMENT_BOUND_MS,
    WORST_END_AFTER_DEADLINE_MS,
    ProfileTiming,
    resolve_l18_role_config,
)
from faults.tier1.app.instance import (
    L18_CANCEL_POLL_INTERVAL_S,
    fault_echo,
    fault_l18_kill_after_grace,
    fault_l18_kill_at_once,
)
from faults.tier1.harness.db import (
    fetch_external_write_summary,
    fetch_pg_clock_epoch,
    fetch_runner_heartbeat_timestamps,
    has_granted_table_lock,
    list_live_worker_liveness_rows,
    list_table_lock_waiters,
    wait_for_app_connection,
)
from faults.tier1.harness.docker_ctl import ChildProcState, ProcStatSample
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient, parse_recovery_tasks
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    read_task_detail,
    read_task_summary,
    require_task_detail,
    task_attempt_started_epoch,
    wait_task_handle_detail,
    wait_worker_state_published,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    Attempt2Claim,
    Attempt2ClaimedByOwner,
    Attempt2ClaimedByPeer,
    Attempt2NotClaimed,
    HttpProbeOutcome,
    HttpProbeResult,
    L18GraceObservation,
    L18ImmediateObservation,
    L18VerdictReason,
    TaskExecutionKind,
    decide_l18_grace_verdict,
    decide_l18_immediate_verdict,
    execution_mode_matches_marker,
    reduce_attempt2_claim,
)
from faults.tier1.tests.conftest import (
    DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    READY_CLOCK_SKEW_S,
    FaultEnv,
)

L18_OWNER_SERVICE: Final = 'worker-l18-owner'
L18_PEER_SERVICE: Final = 'worker-l18-peer'
L18_OWNER_APP_NAME: Final = 'fault_l18_owner'
L18_OWNER_SESSION_APP_NAME: Final = 'fault_l18_owner_session'
L18_PEER_APP_NAME: Final = 'fault_l18_peer'
L18_PEER_SESSION_APP_NAME: Final = 'fault_l18_peer_session'
L18_OWNER_METRICS_URL: Final = 'http://worker-l18-owner:9100'
L18_PEER_METRICS_URL: Final = 'http://worker-l18-peer:9100'
L18_GRACE_TASK_NAME: Final = 'fault_l18_kill_after_grace'
L18_ALLOWED_SERVICES_OWNER_ONLY: Final[frozenset[str]] = frozenset(
    {'postgres', 'toxiproxy', 'runner', L18_OWNER_SERVICE},
)

MS_PER_SECOND: Final = 1_000.0
L18_HTTP_OK: Final = 200
L18_HTTP_PROBE_TIMEOUT_S: Final = 2.0
L18_METRICS_SCRAPE_TIMEOUT_S: Final = 2.0
L18_MARKER_TIMEOUT_S: Final = 30.0
L18_INITIAL_BEAT_MARGIN_S: Final = 15.0
L18_BEATS_POLL_S: Final = 0.25
L18_LOCK_POLL_S: Final = 0.5
L18_UNLOCK_POLL_S: Final = 0.1
# Derived lock-window margins:
# - peer boot + settle allow peer's stale-running pass to complete inside (peer_stale, owner_W).
# - unlock latency margin reserves poll step + rollback/close RPC before owner's real W deadline.
L18_PEER_RECOVERY_SETTLE_S: Final = 3.0
L18_UNLOCK_RPC_MARGIN_S: Final = 4.5
L18_UNLOCK_LATENCY_MARGIN_S: Final = L18_LOCK_POLL_S + L18_UNLOCK_RPC_MARGIN_S
L18_LIVEZ_TARGET_SAMPLES_PER_WINDOW: Final = 6
L18_LIVEZ_MIN_INTERVAL_S: Final = 5.0
L18_LIVEZ_MIN_SAMPLES_FLOOR: Final = 3
# Derived kill-after-cancel bounds around L18_CANCEL_GRACE_S (2.0 s):
# - lower side accounts for child cancel poll (0.02 s) + direct PG clock read latency (0.23 s).
# - upper side accounts for runner GONE poll (0.1 s) + docker exec proc-stat latency (0.4 s) + reap (0.5 s).
L18_STOP_SLACK_S: Final = 3.0
L18_CANCEL_GRACE_S: Final = L18_CANCEL_GRACE_MS / MS_PER_SECOND
L18_CANCEL_DB_READ_ALLOWANCE_S: Final = 0.23
L18_PROC_STAT_LATENCY_ALLOWANCE_S: Final = 0.4
L18_SIGKILL_REAP_ALLOWANCE_S: Final = 0.5
L18_FINAL_SETTLE_TIMEOUT_S: Final = 30.0
L18_FOLLOWUP_TIMEOUT_S: Final = 20.0
L18_ROW_TOTAL_SLACK_S: Final = 90.0
L18_READY_MIN_TIMEOUT_S: Final = 35.0
L18_READY_MARGIN_S: Final = 15.0
L18_MIN_HOLD_TIMEOUT_S: Final = 180.0
L18_HOLD_TIMEOUT_EXTRA_S: Final = 60.0

_L18_OP_ERRORS: Final = (
    http.client.HTTPException,
    urllib.error.URLError,
    OSError,
    TimeoutError,
    RuntimeError,
    psycopg.Error,
    MonitoringReadError,
)


@dataclass(frozen=True, slots=True)
class L18LockWindow:
    """Profile-derived lock-hold window and real owner fail-closed deadline from lock start."""

    peer_stale_s: float
    owner_w_s: float
    beat_to_lock_lag_s: float
    owner_deadline_from_lock_s: float
    target_hold_s: float
    max_hold_s: float


@dataclass(frozen=True, slots=True)
class L18LivezPlan:
    """Derived owner ``/livez`` sampling interval and minimum count across the lock window."""

    interval_s: float
    min_samples: int


def derive_l18_detection_bound_s(timing: ProfileTiming) -> float:
    """Derive worst-case lost-claim detection bound ``D`` after unlock. Pure.

    ``D = I + (I + E) + RUN_CLAIM_STATES_CHECKOUT_WAIT + RUN_CLAIM_STATES_STATEMENT_BOUND``
    (``fast``: ``1 + 11 + 2 + 5 = 19.0s``; ``default-bounds``: ``30 + 40 + 2 + 5 = 77.0s``).
    """
    worst_beat_s = timing.runner_heartbeat_s + WORST_END_AFTER_DEADLINE_MS / MS_PER_SECOND
    claim_read_s = (
        RUN_CLAIM_STATES_CHECKOUT_WAIT_MS + RUN_CLAIM_STATES_STATEMENT_BOUND_MS
    ) / MS_PER_SECOND
    return round(timing.runner_heartbeat_s + worst_beat_s + claim_read_s, 3)


def derive_l18_immediate_kill_upper_bound_s(timing: ProfileTiming) -> float:
    """Derive upper bound for ``KillAtOnce`` child death after unlock. Pure."""
    return round(derive_l18_detection_bound_s(timing) + L18_UNLOCK_POLL_S + L18_STOP_SLACK_S, 3)


def derive_l18_grace_kill_after_unlock_upper_bound_s(timing: ProfileTiming) -> float:
    """Derive upper bound for ``KillAfterGrace(2000ms)`` child death after unlock. Pure."""
    return round(
        derive_l18_detection_bound_s(timing)
        + L18_CANCEL_GRACE_S
        + L18_UNLOCK_POLL_S
        + L18_STOP_SLACK_S,
        3,
    )


def derive_l18_overlap_upper_bound_s(timing: ProfileTiming) -> float:
    """Derive bounded-overlap ceiling ``D + cancel_grace`` for ``first_gone - attempt2_started_at``. Pure."""
    return round(derive_l18_detection_bound_s(timing) + L18_CANCEL_GRACE_S, 3)


def derive_l18_grace_kill_after_cancel_bounds_s() -> tuple[float, float]:
    """Derive ``(lower, upper)`` bounds for child death after ``CancelCause.CLAIM_LOST``. Pure."""
    lower = L18_CANCEL_GRACE_S - (L18_CANCEL_POLL_INTERVAL_S + L18_CANCEL_DB_READ_ALLOWANCE_S)
    upper = (
        L18_CANCEL_GRACE_S
        + L18_UNLOCK_POLL_S
        + L18_PROC_STAT_LATENCY_ALLOWANCE_S
        + L18_SIGKILL_REAP_ALLOWANCE_S
    )
    return (round(lower, 3), round(upper, 3))


def derive_l18_lock_hold_window(
    timing: ProfileTiming,
    *,
    beat_to_lock_lag_s: float = 0.0,
) -> L18LockWindow:
    """Derive L18 lock window and product fail-closed deadline from named profile parameters. Pure.

    Owner's fail-closed clock starts at its last landed runner beat before lock grant, so its real
    fail-closed deadline measured from lock grant is ``owner_W - beat_to_lock_lag_s``. Target hold
    places unlock inside ``(peer_stale, max_hold)`` by advancing ``min(check_interval + settle,
    (owner_W - peer_stale) / 2)`` past ``peer_stale``.
    """
    owner_cfg = resolve_l18_role_config(timing, 'owner')
    peer_cfg = resolve_l18_role_config(timing, 'peer')
    peer_stale_s = peer_cfg.running_stale_s
    owner_w_s = owner_cfg.fail_closed_window_s
    lag_s = max(0.0, beat_to_lock_lag_s)
    owner_deadline_s = round(max(0.0, owner_w_s - lag_s), 3)
    max_hold_s = round(max(peer_stale_s, owner_deadline_s - L18_UNLOCK_LATENCY_MARGIN_S), 3)
    window_half_s = (owner_w_s - peer_stale_s) / 2.0
    target_offset_s = min(timing.check_interval_s + L18_PEER_RECOVERY_SETTLE_S, window_half_s)
    target_hold_s = round(min(max_hold_s, peer_stale_s + target_offset_s), 3)
    return L18LockWindow(
        peer_stale_s=peer_stale_s,
        owner_w_s=owner_w_s,
        beat_to_lock_lag_s=round(lag_s, 3),
        owner_deadline_from_lock_s=owner_deadline_s,
        target_hold_s=target_hold_s,
        max_hold_s=max_hold_s,
    )


def derive_l18_livez_plan(target_hold_s: float) -> L18LivezPlan:
    """Derive ``/livez`` probe interval and minimum sample count from ``target_hold_s``. Pure."""
    interval_s = round(
        max(L18_LIVEZ_MIN_INTERVAL_S, target_hold_s / L18_LIVEZ_TARGET_SAMPLES_PER_WINDOW),
        2,
    )
    min_samples = max(L18_LIVEZ_MIN_SAMPLES_FLOOR, int(target_hold_s // interval_s))
    return L18LivezPlan(interval_s=interval_s, min_samples=min_samples)


def derive_l18_row_total_timeout_s(timing: ProfileTiming) -> float:
    """Derive overall async timeout for L18. Pure."""
    window = derive_l18_lock_hold_window(timing)
    return round(
        timing.runner_heartbeat_s
        + L18_INITIAL_BEAT_MARGIN_S
        + window.max_hold_s
        + derive_l18_grace_kill_after_unlock_upper_bound_s(timing)
        + L18_FINAL_SETTLE_TIMEOUT_S
        + L18_FOLLOWUP_TIMEOUT_S
        + L18_ROW_TOTAL_SLACK_S,
        2,
    )


def _probe_http_endpoint(url: str, *, timeout_s: float = L18_HTTP_PROBE_TIMEOUT_S) -> HttpProbeResult:
    try:
        with urllib.request.urlopen(url, timeout=timeout_s) as resp:
            status = int(resp.status)
            return HttpProbeResult(
                outcome=HttpProbeOutcome.OK if status == L18_HTTP_OK else HttpProbeOutcome.NOT_OK_STATUS,
                status_code=status,
            )
    except urllib.error.HTTPError as exc:
        return HttpProbeResult(outcome=HttpProbeOutcome.NOT_OK_STATUS, status_code=int(exc.code), error=str(exc))
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError) as exc:
        return HttpProbeResult(outcome=HttpProbeOutcome.PROBE_FAILED, error=str(exc))


def _attempt1_snapshot(detail: TaskDetail) -> tuple[Any, ...] | None:
    att1 = [a for a in detail.attempts if a.attempt == 1]
    if len(att1) != 1:
        return None
    a = att1[0]
    row = detail.task_row
    return (
        a.attempt, a.outcome, a.will_retry, a.error_code, a.error_message,
        a.failed_reason, a.worker_hostname, a.started_at, a.finished_at, a.phases,
        row.status, row.error_code, row.failed_reason, row.retry_count,
        row.completed_at, row.failed_at,
    )


def _attempt_worker_hostname(detail: TaskDetail, *, attempt: int) -> str | None:
    """Return ``worker_hostname`` for ``attempt`` from public ``TaskDetail.attempts``. Pure."""
    for a in detail.attempts:
        if a.attempt == attempt and a.worker_hostname:
            return str(a.worker_hostname)
    return None


def _attempt1_finished_epoch(detail: TaskDetail) -> float | None:
    """Return attempt 1's stale-recovery ``finished_at`` UTC epoch from public ``TaskDetail``. Pure."""
    for a in detail.attempts:
        if a.attempt == 1 and a.finished_at is not None:
            return a.finished_at.timestamp()
    return None


def classify_attempt2_claim_sample(
    detail: TaskDetail | None,
    summary: TaskSummary | None,
    *,
    owner_worker_id: str,
    owner_hostname: str,
    peer_worker_id: str,
    peer_hostname: str,
    sample_db_epoch: float,
) -> Attempt2Claim:
    """Classify one public ``TaskDetail`` + ``TaskSummary`` poll for attempt 2's claim owner. Pure.

    Uses ``TaskDetail.attempts`` (``attempt == 2``) and ``TaskSummary.worker_id`` / ``status``
    (which exposes ``claimed_by_worker_id`` even while ``status == 'CLAIMED'`` and
    ``worker_hostname`` is still ``None``). Zero marker files are consulted.
    """
    if detail is None:
        return Attempt2NotClaimed()
    att2 = next((a for a in detail.attempts if a.attempt == 2), None)
    status = summary.status if summary is not None else detail.task_row.status
    retry_count = detail.task_row.retry_count
    if retry_count < 1 and att2 is None:
        return Attempt2NotClaimed()

    wid = summary.worker_id if summary is not None else None
    whost = (
        att2.worker_hostname
        if (att2 is not None and att2.worker_hostname)
        else (summary.worker_hostname if summary is not None else detail.task_row.worker_hostname)
    )
    claim_epoch = (
        att2.started_at.timestamp()
        if (att2 is not None and att2.started_at is not None)
        else sample_db_epoch
    )

    if status in ('CLAIMED', 'RUNNING', 'COMPLETED') or att2 is not None:
        if wid == owner_worker_id or (whost is not None and whost == owner_hostname):
            return Attempt2ClaimedByOwner(
                at_db_epoch=claim_epoch,
                worker_id=wid,
                worker_hostname=whost,
                status=status,
            )
        if wid == peer_worker_id or (whost is not None and whost == peer_hostname):
            return Attempt2ClaimedByPeer(
                at_db_epoch=claim_epoch,
                worker_id=wid,
                worker_hostname=whost,
                status=status,
            )
    return Attempt2NotClaimed()


def _scrape_peer_recovery_tasks(peer_metrics: WorkerMetricsClient) -> tuple[bool, dict[str, int]]:
    """Scrape public ``horsies_recovery_tasks_total`` from ``worker-l18-peer`` ``/metrics``."""
    try:
        text = peer_metrics.scrape_metrics()
        return True, {
            'running_failed': parse_recovery_tasks(text, action='running_failed'),
            'running_retried': parse_recovery_tasks(text, action='running_retried'),
        }
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError, ValueError):
        return False, {}


async def _start_l18_service_ready(
    fault_env: FaultEnv,
    *,
    service: str,
    app_name: str,
    session_app_name: str,
) -> tuple[str, str, int]:
    """Start one L18 worker service and return ``(worker_id, hostname, container_pid)``."""
    since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
    await asyncio.to_thread(fault_env.docker.ensure_running_fresh, service)
    fault_env.started_services.add(service)
    state = await asyncio.to_thread(fault_env.docker.inspect, service)
    await asyncio.to_thread(
        wait_for_app_connection,
        fault_env.direct_db_url,
        application_name=app_name,
        timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    )
    await asyncio.to_thread(
        wait_for_app_connection,
        fault_env.direct_db_url,
        application_name=session_app_name,
        timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    )
    ready_timeout_s = max(
        L18_READY_MIN_TIMEOUT_S,
        fault_env.timing.worker_state_snapshot_interval_ms / MS_PER_SECOND + L18_READY_MARGIN_S,
    )
    worker_id = await wait_worker_state_published(
        instance.app,
        hostname=state.hostname,
        since_utc=since_utc,
        timeout_s=ready_timeout_s,
    )
    return worker_id, state.hostname, state.pid


async def _wait_beats_at_least(
    direct_db_url: str,
    *,
    task_ids: list[str],
    min_beats: int,
    timeout_s: float,
) -> dict[str, list[float]]:
    deadline = time.monotonic() + timeout_s
    while True:
        ts_by_task = await asyncio.to_thread(
            fetch_runner_heartbeat_timestamps, direct_db_url, task_ids=task_ids,
        )
        if all(len(ts_by_task.get(tid, [])) >= min_beats for tid in task_ids):
            return ts_by_task
        if time.monotonic() >= deadline:
            return ts_by_task
        await asyncio.sleep(L18_BEATS_POLL_S)


@dataclass(slots=True)
class _L18LivezCounter:
    ok_count: int = 0
    non_200_count: int = 0
    probe_failed_count: int = 0
    owner_running_throughout: bool = True
    head_ok: bool = False
    tail_ok: bool = False

    async def sample(self, fault_env: FaultEnv, *, mark_head: bool = False, mark_tail: bool = False) -> HttpProbeResult:
        state = await asyncio.to_thread(fault_env.docker.inspect, L18_OWNER_SERVICE)
        if not state.running:
            self.owner_running_throughout = False
        probe = await asyncio.to_thread(_probe_http_endpoint, f'{L18_OWNER_METRICS_URL}/livez')
        match probe.outcome:
            case HttpProbeOutcome.OK:
                self.ok_count += 1
            case HttpProbeOutcome.NOT_OK_STATUS:
                self.non_200_count += 1
            case HttpProbeOutcome.PROBE_FAILED | HttpProbeOutcome.NOT_SAMPLED:
                self.probe_failed_count += 1
        if mark_head:
            self.head_ok = probe.outcome is HttpProbeOutcome.OK
        if mark_tail:
            self.tail_ok = probe.outcome is HttpProbeOutcome.OK
        return probe


@dataclass(slots=True)
class _L18ChildTracker:
    """Tracks one owner child PID from lock start through unlock using strict ``sample_proc_stat``.

    ``STOPPED_OR_ZOMBIE`` (e.g. ``SIGSTOP`` 'T') is NEVER treated as ``GONE``; only
    ``ProcStatSample.state is ChildProcState.GONE`` (reaped or zombie 'Z') records death, and
    the earliest ``first_gone_db_epoch`` is preserved permanently.
    """

    pid: int
    last_state: ChildProcState = ChildProcState.NOT_SAMPLED
    first_gone_db_epoch: float | None = None

    async def sample(self, fault_env: FaultEnv) -> ChildProcState:
        if self.last_state is ChildProcState.GONE:
            return ChildProcState.GONE
        sample: ProcStatSample = await asyncio.to_thread(
            fault_env.docker.sample_proc_stat,
            L18_OWNER_SERVICE,
            self.pid,
        )
        if sample.state is ChildProcState.GONE:
            self.last_state = ChildProcState.GONE
            try:
                self.first_gone_db_epoch = await asyncio.to_thread(
                    fetch_pg_clock_epoch,
                    fault_env.direct_db_url,
                )
            except _L18_OP_ERRORS:
                self.first_gone_db_epoch = None
        else:
            self.last_state = sample.state
        return self.last_state


@dataclass(slots=True)
class _L18LockPhaseOutcome:
    owner_beats_blocked: bool = False
    immediate_recovered: bool = False
    immediate_detail_during_lock: TaskDetail | None = None
    grace_recovered: bool = False
    attempt1_stale_db_epoch: float | None = None
    attempt2_claim: Attempt2Claim = field(default_factory=Attempt2NotClaimed)
    attempt2_started_db_epoch: float | None = None
    grace_old_child_alive_at_attempt2_start: bool = False
    grace_attempt2_start_checked: bool = False
    peer_running_throughout: bool = True
    peer_recovery_metrics_ok: bool = False
    peer_running_failed_delta: int = 0
    peer_running_retried_delta: int = 0
    lock_db_epoch: float | None = None
    lock_held_s: float | None = None
    unlock_db_epoch: float | None = None
    cleanup_errors: list[str] = field(default_factory=list)


async def _hold_heartbeats_lock_until_peer_recovers(
    fault_env: FaultEnv,
    *,
    owner_worker_id: str,
    owner_hostname: str,
    peer_worker_id: str,
    peer_hostname: str,
    immediate_handle: TaskHandle[Any, Any],
    grace_handle: TaskHandle[Any, Any],
    window: L18LockWindow,
    livez_plan: L18LivezPlan,
    livez: _L18LivezCounter,
    imm_tracker: _L18ChildTracker,
    grace_tracker: _L18ChildTracker,
    peer_metrics: WorkerMetricsClient,
) -> _L18LockPhaseOutcome:
    """Hold ``LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE`` and continuously sample claims & children."""
    out = _L18LockPhaseOutcome()
    base_ok, base_counts = await asyncio.to_thread(_scrape_peer_recovery_tasks, peer_metrics)
    base_failed = base_counts.get('running_failed', 0)
    base_retried = base_counts.get('running_retried', 0)

    lock_conn = await asyncio.to_thread(psycopg.connect, fault_env.direct_db_url, autocommit=False)
    lock_pid = 0
    t_lock = time.monotonic()
    try:
        def _acquire() -> tuple[bool, int, float]:
            with lock_conn.cursor() as cur:
                cur.execute('SELECT pg_backend_pid(), EXTRACT(EPOCH FROM clock_timestamp())::double precision')
                row = cur.fetchone()
                pid = int(row[0]) if row is not None else 0
                cur.execute('LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE')
                cur.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision')
                granted_row = cur.fetchone()
                lock_epoch = float(granted_row[0]) if granted_row is not None else 0.0
            granted_flag = has_granted_table_lock(
                fault_env.direct_db_url,
                table_name='horsies_heartbeats',
                pid=pid,
                lock_mode='ExclusiveLock',
            )
            return granted_flag, pid, lock_epoch

        granted, lock_pid, lock_epoch = await asyncio.to_thread(_acquire)
        if not granted:
            raise RuntimeError('Failed to verify granted ExclusiveLock on horsies_heartbeats')
        t_lock = time.monotonic()
        out.lock_db_epoch = lock_epoch
        fault_env.mark_fault_injected('L18 LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE')

        # Head /livez sample immediately after lock grant.
        await livez.sample(fault_env, mark_head=True)
        next_livez_at = t_lock + livez_plan.interval_s

        while True:
            elapsed = time.monotonic() - t_lock

            # Continuously track both old child PIDs from lock start.
            await imm_tracker.sample(fault_env)
            await grace_tracker.sample(fault_env)

            # Verify peer stays running throughout the lock even with its attempt-2 beats blocked.
            peer_state = await asyncio.to_thread(fault_env.docker.inspect, L18_PEER_SERVICE)
            if not peer_state.running:
                out.peer_running_throughout = False

            if not out.owner_beats_blocked:
                _, waiters = await asyncio.to_thread(
                    list_table_lock_waiters,
                    fault_env.direct_db_url,
                    table_name='horsies_heartbeats',
                    application_name=L18_OWNER_APP_NAME,
                )
                if waiters:
                    out.owner_beats_blocked = True

            if not out.immediate_recovered:
                det_a = await read_task_detail(instance.app, immediate_handle.task_id)
                if (
                    det_a is not None
                    and det_a.task_row.status == 'FAILED'
                    and det_a.task_row.error_code == 'WORKER_CRASHED'
                ):
                    out.immediate_recovered = True
                    out.immediate_detail_during_lock = det_a

            # Sample grace task across the entire lock window via public monitoring.
            det_b = await read_task_detail(instance.app, grace_handle.task_id)
            sum_b = await read_task_summary(
                instance.app,
                task_id=grace_handle.task_id,
                task_name=L18_GRACE_TASK_NAME,
            )
            sample_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, fault_env.direct_db_url)
            if det_b is not None:
                if det_b.task_row.retry_count >= 1:
                    out.grace_recovered = True
                    if out.attempt1_stale_db_epoch is None:
                        out.attempt1_stale_db_epoch = _attempt1_finished_epoch(det_b)
                claim_sample = classify_attempt2_claim_sample(
                    det_b,
                    sum_b,
                    owner_worker_id=owner_worker_id,
                    owner_hostname=owner_hostname,
                    peer_worker_id=peer_worker_id,
                    peer_hostname=peer_hostname,
                    sample_db_epoch=sample_epoch,
                )
                out.attempt2_claim = reduce_attempt2_claim(out.attempt2_claim, claim_sample)
                att2_start = task_attempt_started_epoch(det_b, attempt=2)
                if att2_start is not None and out.attempt2_started_db_epoch is None:
                    out.attempt2_started_db_epoch = att2_start
                if (
                    not out.grace_attempt2_start_checked
                    and (att2_start is not None or (det_b.task_row.retry_count >= 1 and det_b.task_row.status == 'RUNNING'))
                ):
                    out.grace_attempt2_start_checked = True
                    out.grace_old_child_alive_at_attempt2_start = (
                        grace_tracker.last_state is ChildProcState.RUNNING
                    )

            if time.monotonic() >= next_livez_at:
                await livez.sample(fault_env)
                next_livez_at = time.monotonic() + livez_plan.interval_s

            peer_ok_now, peer_counts_now = await asyncio.to_thread(_scrape_peer_recovery_tasks, peer_metrics)
            if base_ok and peer_ok_now:
                out.peer_recovery_metrics_ok = True
                out.peer_running_failed_delta = peer_counts_now.get('running_failed', 0) - base_failed
                out.peer_running_retried_delta = peer_counts_now.get('running_retried', 0) - base_retried

            if elapsed >= window.max_hold_s:
                break
            if (
                elapsed > window.peer_stale_s
                and out.owner_beats_blocked
                and out.immediate_recovered
                and out.grace_recovered
                and isinstance(out.attempt2_claim, Attempt2ClaimedByPeer)
                and out.attempt2_started_db_epoch is not None
                and out.peer_running_failed_delta >= 1
                and out.peer_running_retried_delta >= 1
                and (livez.ok_count + livez.non_200_count) >= max(0, livez_plan.min_samples - 1)
            ):
                break
            await asyncio.sleep(L18_LOCK_POLL_S)

        # Tail /livez sample right before releasing the lock.
        await livez.sample(fault_env, mark_tail=True)
    finally:
        out.lock_held_s = round(time.monotonic() - t_lock, 3)
        try:
            def _release() -> tuple[float, bool]:
                try:
                    lock_conn.rollback()
                finally:
                    lock_conn.close()
                still_held = (
                    lock_pid > 0
                    and has_granted_table_lock(
                        fault_env.direct_db_url,
                        table_name='horsies_heartbeats',
                        pid=lock_pid,
                        lock_mode='ExclusiveLock',
                    )
                )
                return fetch_pg_clock_epoch(fault_env.direct_db_url), still_held

            out.unlock_db_epoch, still_held = await asyncio.to_thread(_release)
            if still_held:
                out.cleanup_errors.append(
                    f'ExclusiveLock on horsies_heartbeats still held by pid={lock_pid} after rollback/close',
                )
        except _L18_OP_ERRORS as exc:
            out.cleanup_errors.append(f'lock release failed: {exc}')
    return out


async def _poll_lost_claim_child_kills(
    fault_env: FaultEnv,
    *,
    imm_tracker: _L18ChildTracker,
    grace_tracker: _L18ChildTracker,
    timeout_s: float,
    livez: _L18LivezCounter,
) -> tuple[ChildProcState, float | None, ChildProcState, float | None]:
    """Continue polling both owner child PIDs via ``sample_proc_stat`` until GONE or timeout."""
    deadline = time.monotonic() + timeout_s
    next_livez = time.monotonic() + 0.5

    while True:
        await imm_tracker.sample(fault_env)
        await grace_tracker.sample(fault_env)
        if time.monotonic() >= next_livez:
            await livez.sample(fault_env)
            next_livez = time.monotonic() + 1.0
        if (
            imm_tracker.last_state is ChildProcState.GONE
            and grace_tracker.last_state is ChildProcState.GONE
        ) or time.monotonic() >= deadline:
            break
        await asyncio.sleep(L18_UNLOCK_POLL_S)

    await imm_tracker.sample(fault_env)
    await grace_tracker.sample(fault_env)
    return (
        imm_tracker.last_state,
        imm_tracker.first_gone_db_epoch,
        grace_tracker.last_state,
        grace_tracker.first_gone_db_epoch,
    )


def _record_l18_setup_failed(
    fault_env: FaultEnv,
    *,
    reason: str,
    started: float,
    cleanup_errors: list[str],
) -> None:
    suffix = f' | cleanup_errors={"; ".join(cleanup_errors)}' if cleanup_errors else ''
    fault_env.capture_logs('L18-immediate')
    duration_s = round(time.monotonic() - started, 2)
    for row_id in ('L18-immediate', 'L18-grace'):
        fault_env.reporter.record(
            RowRecord(
                row=row_id,
                fault='LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE with shorter-threshold peer',
                invariant=f'{row_id} pre-fault setup completed before fault injection',
                clients='Python',
                precondition=(
                    f'Linux Docker host; worker-l18-owner and worker-l18-peer configured; '
                    f'profile={fault_env.timing.name}'
                ),
                verdict=Verdict.SETUP_FAILED,
                calibrated=False,
                summary=f'{reason}{suffix}',
                duration_s=duration_s,
                invariants_ok=False,
                invariant_violations=[f'SETUP_FAILED: {reason}'],
                metrics={
                    'profile': fault_env.timing.name,
                    'verdict_reason': L18VerdictReason.SETUP_FAILED.value,
                    'cleanup_errors': list(cleanup_errors),
                },
            ),
        )


def _record_l18_post_fault_inconclusive(
    fault_env: FaultEnv,
    *,
    reason: str,
    started: float,
    cleanup_errors: list[str],
) -> None:
    suffix = f' | cleanup_errors={"; ".join(cleanup_errors)}' if cleanup_errors else ''
    fault_env.capture_logs('L18-immediate')
    duration_s = round(time.monotonic() - started, 2)
    for row_id in ('L18-immediate', 'L18-grace'):
        fault_env.reporter.record(
            RowRecord(
                row=row_id,
                fault='LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE with shorter-threshold peer',
                invariant=f'{row_id} post-injection operational check',
                clients='Python',
                precondition=(
                    f'Linux Docker host; worker-l18-owner and worker-l18-peer configured; '
                    f'profile={fault_env.timing.name}'
                ),
                verdict=Verdict.INCONCLUSIVE,
                calibrated=False,
                summary=f'INCONCLUSIVE (post-fault operational error): {reason}{suffix}',
                duration_s=duration_s,
                invariants_ok=False,
                invariant_violations=[f'POST_FAULT_ERROR: {reason}'],
                metrics={
                    'profile': fault_env.timing.name,
                    'verdict_reason': L18VerdictReason.POST_FAULT_HARNESS_ERROR.value,
                    'post_fault_error': reason,
                    'cleanup_errors': list(cleanup_errors),
                },
            ),
        )


@dataclass(frozen=True, slots=True)
class _L18PreparedRun:
    owner_worker_id: str
    owner_host: str
    peer_worker_id: str
    peer_host: str
    owner_pid_initial: int
    handle_a: TaskHandle[Any, Any]
    handle_b: TaskHandle[Any, Any]
    imm_pid: int
    grace_pid: int
    both_isolated: bool
    last_beat_before_lock_db_epoch: float
    beat_to_lock_lag_s: float


async def _prepare_l18_owner_and_peer(
    fault_env: FaultEnv,
    *,
    run_id: str,
    hold_timeout_s: float,
    expected_task_ids: list[str],
) -> _L18PreparedRun:
    """Start owner, verify sole-worker topology, dispatch both tasks, align beats, start peer."""
    timing = fault_env.timing
    owner_worker_id, owner_host, owner_pid_initial = await _start_l18_service_ready(
        fault_env,
        service=L18_OWNER_SERVICE,
        app_name=L18_OWNER_APP_NAME,
        session_app_name=L18_OWNER_SESSION_APP_NAME,
    )
    running_svcs = set(await asyncio.to_thread(fault_env.docker.list_running_services))
    live_rows = await asyncio.to_thread(list_live_worker_liveness_rows, fault_env.direct_db_url)
    if not running_svcs.issubset(L18_ALLOWED_SERVICES_OWNER_ONLY) or len(live_rows) != 1:
        raise RuntimeError(
            f'Unexpected worker topology before dispatch: services={sorted(running_svcs)}, '
            f'liveness={live_rows}',
        )

    sent_a = await fault_l18_kill_at_once.send_async(
        run_id=run_id, case_id='l18_immediate', hold_timeout_s=hold_timeout_s,
    )
    sent_b = await fault_l18_kill_after_grace.send_async(
        run_id=run_id, case_id='l18_grace', hold_timeout_s=hold_timeout_s,
    )
    if not (is_ok(sent_a) and is_ok(sent_b)):
        raise RuntimeError(f'Failed to enqueue L18 tasks: a={sent_a}, b={sent_b}')
    handle_a, handle_b = sent_a.ok_value, sent_b.ok_value
    expected_task_ids.extend([str(handle_a.task_id), str(handle_b.task_id)])

    entered = await asyncio.to_thread(
        fault_env.wait_all_markers,
        run_id,
        ['l18_immediate_attempt_1_entered.json', 'l18_grace_attempt_1_entered.json'],
        timeout_s=L18_MARKER_TIMEOUT_S,
    )
    m_a1 = entered['l18_immediate_attempt_1_entered.json']
    m_b1 = entered['l18_grace_attempt_1_entered.json']
    imm_pid, grace_pid = int(m_a1['pid']), int(m_b1['pid'])
    both_isolated = (
        execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m_a1)
        and execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m_b1)
        and imm_pid != grace_pid
    )
    beat_wait_s = timing.runner_heartbeat_s + L18_INITIAL_BEAT_MARGIN_S
    tids = [str(handle_a.task_id), str(handle_b.task_id)]
    # Start peer immediately after both tasks enter on owner so peer's check_interval cadence
    # is established before beat 1 lands and the lock is acquired right after a fresh beat.
    peer_worker_id, peer_host, _ = await _start_l18_service_ready(
        fault_env,
        service=L18_PEER_SERVICE,
        app_name=L18_PEER_APP_NAME,
        session_app_name=L18_PEER_SESSION_APP_NAME,
    )
    beats = await _wait_beats_at_least(
        fault_env.direct_db_url, task_ids=tids, min_beats=1, timeout_s=beat_wait_s,
    )
    latest_per_task = [max(beats[tid]) for tid in tids if beats.get(tid)]
    if len(latest_per_task) != len(tids):
        raise RuntimeError(f'Missing initial runner heartbeats before lock: {beats}')
    min_latest_beat = min(latest_per_task)
    now_db = await asyncio.to_thread(fetch_pg_clock_epoch, fault_env.direct_db_url)
    beat_to_lock_lag_s = round(max(0.0, now_db - min_latest_beat), 3)
    # If beat 1 landed early during slow peer startup, wait for one fresh beat so lock grant
    # preserves full (peer_stale, owner_W) separation.
    fresh_lag_ceiling_s = min(5.0, timing.runner_heartbeat_s / 2.0)
    if beat_to_lock_lag_s > fresh_lag_ceiling_s:
        next_min = min(len(beats[tid]) for tid in tids) + 1
        beats = await _wait_beats_at_least(
            fault_env.direct_db_url, task_ids=tids, min_beats=next_min, timeout_s=beat_wait_s,
        )
        latest_per_task = [max(beats[tid]) for tid in tids if beats.get(tid)]
        min_latest_beat = min(latest_per_task)
        now_db = await asyncio.to_thread(fetch_pg_clock_epoch, fault_env.direct_db_url)
        beat_to_lock_lag_s = round(max(0.0, now_db - min_latest_beat), 3)
    return _L18PreparedRun(
        owner_worker_id=owner_worker_id,
        owner_host=owner_host,
        peer_worker_id=peer_worker_id,
        peer_host=peer_host,
        owner_pid_initial=owner_pid_initial,
        handle_a=handle_a,
        handle_b=handle_b,
        imm_pid=imm_pid,
        grace_pid=grace_pid,
        both_isolated=both_isolated,
        last_beat_before_lock_db_epoch=min_latest_beat,
        beat_to_lock_lag_s=beat_to_lock_lag_s,
    )


async def _run_owner_followup_echo(expected_task_ids: list[str]) -> bool:
    """Dispatch a follow-up ``fault_echo`` after peer stops so only owner can execute it."""
    sent_echo = await fault_echo.send_async(label='l18_owner_alive')
    if not is_ok(sent_echo):
        return False
    expected_task_ids.append(str(sent_echo.ok_value.task_id))
    read_echo = await sent_echo.ok_value.get_async(
        wait_ms=int(L18_FOLLOWUP_TIMEOUT_S * MS_PER_SECOND),
    )
    return (
        is_ok(read_echo)
        and isinstance(read_echo.ok_value, Succeeded)
        and read_echo.ok_value.value == 'l18_owner_alive'
    )


def _build_l18_row_records(
    fault_env: FaultEnv,
    *,
    run_id: str,
    prep: _L18PreparedRun,
    window: L18LockWindow,
    livez_plan: L18LivezPlan,
    lock_out: _L18LockPhaseOutcome,
    livez: _L18LivezCounter,
    imm_state: ChildProcState,
    imm_gone_db: float | None,
    grace_state: ChildProcState,
    grace_gone_db: float | None,
    detail_a_final: TaskDetail,
    detail_b_final: TaskDetail,
    ext_b: dict[str, Any],
    owner_final: Any,
    peer_final: Any,
    livez_after: HttpProbeResult,
    readyz_after: HttpProbeResult,
    followup_ok: bool,
    cleanup_errors: list[str],
    started: float,
) -> tuple[RowRecord, RowRecord]:
    timing = fault_env.timing
    imm_kill_upper_s = derive_l18_immediate_kill_upper_bound_s(timing)
    grace_unlock_upper_s = derive_l18_grace_kill_after_unlock_upper_bound_s(timing)
    grace_overlap_upper_s = derive_l18_overlap_upper_bound_s(timing)
    grace_lower_s, grace_upper_s = derive_l18_grace_kill_after_cancel_bounds_s()

    cancel_marker = fault_env.read_marker_if_exists(run_id, 'l18_grace_attempt_1_cancel_seen.json')
    cancel_cause = str(cancel_marker['cause']) if cancel_marker is not None else None
    cancel_db = (
        float(cancel_marker['pg_clock_epoch'])
        if (cancel_marker is not None and cancel_marker.get('pg_clock_epoch') is not None)
        else None
    )
    imm_kill_after_unlock = (
        round(imm_gone_db - lock_out.unlock_db_epoch, 3)
        if (imm_gone_db is not None and lock_out.unlock_db_epoch is not None)
        else None
    )
    grace_kill_after_unlock = (
        round(grace_gone_db - lock_out.unlock_db_epoch, 3)
        if (grace_gone_db is not None and lock_out.unlock_db_epoch is not None)
        else None
    )
    grace_kill_after_cancel = (
        round(grace_gone_db - cancel_db, 3)
        if (grace_gone_db is not None and cancel_db is not None)
        else None
    )
    att1_unchanged: bool | None = None
    if lock_out.immediate_detail_during_lock is not None:
        s_pre = _attempt1_snapshot(lock_out.immediate_detail_during_lock)
        s_post = _attempt1_snapshot(detail_a_final)
        if s_pre is not None and s_post is not None:
            att1_unchanged = (
                s_pre == s_post
                and lock_out.immediate_detail_during_lock.attempts == detail_a_final.attempts
            )

    att1_host = _attempt_worker_hostname(detail_b_final, attempt=1)
    att2_host = _attempt_worker_hostname(detail_b_final, attempt=2)
    att2_started_db = (
        lock_out.attempt2_started_db_epoch
        if lock_out.attempt2_started_db_epoch is not None
        else task_attempt_started_epoch(detail_b_final, attempt=2)
    )
    grace_overlap_s = (
        round(grace_gone_db - att2_started_db, 3)
        if (grace_gone_db is not None and att2_started_db is not None)
        else None
    )
    owner_exit_code = None if owner_final.running else owner_final.exit_code
    owner_pid_same = owner_final.pid == prep.owner_pid_initial and prep.owner_pid_initial > 0
    duration_s = round(time.monotonic() - started, 2)
    precondition = (
        f'Linux Docker host; worker-l18-owner (running_stale={window.owner_w_s * 2:g}s, W={window.owner_w_s:g}s) '
        f'+ worker-l18-peer (running_stale={window.peer_stale_s:g}s, check_interval={timing.check_interval_s:g}s); '
        f'profile={timing.name}'
    )

    imm_obs = L18ImmediateObservation(
        owner_hostname=prep.owner_host,
        peer_hostname=prep.peer_host,
        owner_and_peer_distinct_hosts=(prep.owner_host != prep.peer_host),
        both_tasks_isolated_proven=prep.both_isolated,
        owner_beats_blocked_on_lock=lock_out.owner_beats_blocked,
        lock_held_s=lock_out.lock_held_s,
        peer_stale_threshold_s=window.peer_stale_s,
        owner_fail_closed_deadline_from_lock_s=window.owner_deadline_from_lock_s,
        unlock_db_epoch=lock_out.unlock_db_epoch,
        peer_running_throughout=lock_out.peer_running_throughout,
        peer_running_after=peer_final.running,
        peer_restart_count=peer_final.restart_count,
        peer_recovery_metrics_ok=lock_out.peer_recovery_metrics_ok,
        peer_recovery_tasks_delta=lock_out.peer_running_failed_delta,
        owner_running_throughout=livez.owner_running_throughout,
        owner_running_after=owner_final.running,
        owner_restart_count=owner_final.restart_count,
        owner_container_pid_unchanged=owner_pid_same,
        owner_exit_code=owner_exit_code,
        owner_livez_ok_count=livez.ok_count,
        owner_livez_non_200_count=livez.non_200_count,
        owner_livez_probe_failed_count=livez.probe_failed_count,
        min_owner_livez_samples=livez_plan.min_samples,
        owner_livez_head_ok=livez.head_ok,
        owner_livez_tail_ok=livez.tail_ok,
        owner_livez_after=livez_after.outcome,
        owner_readyz_after=readyz_after.outcome,
        owner_followup_echo_ok=followup_ok,
        immediate_recovered_during_lock=lock_out.immediate_recovered,
        immediate_child_state_after=imm_state,
        immediate_attempt1_finished=(
            fault_env.read_marker_if_exists(run_id, 'l18_immediate_attempt_1_finished.json') is not None
        ),
        immediate_kill_after_unlock_s=imm_kill_after_unlock,
        immediate_kill_upper_bound_s=imm_kill_upper_s,
        immediate_status=detail_a_final.task_row.status,
        immediate_error_code=detail_a_final.task_row.error_code,
        immediate_attempts=tuple(a.attempt for a in detail_a_final.attempts),
        immediate_history_unchanged_after_unlock=att1_unchanged,
        setup_failed=False,
        post_fault_error=None,
    )
    imm_dec = decide_l18_immediate_verdict(imm_obs)

    grace_obs = L18GraceObservation(
        owner_hostname=prep.owner_host,
        peer_hostname=prep.peer_host,
        owner_and_peer_distinct_hosts=(prep.owner_host != prep.peer_host),
        both_tasks_isolated_proven=prep.both_isolated,
        owner_beats_blocked_on_lock=lock_out.owner_beats_blocked,
        lock_held_s=lock_out.lock_held_s,
        peer_stale_threshold_s=window.peer_stale_s,
        owner_fail_closed_deadline_from_lock_s=window.owner_deadline_from_lock_s,
        unlock_db_epoch=lock_out.unlock_db_epoch,
        peer_running_throughout=lock_out.peer_running_throughout,
        peer_running_after=peer_final.running,
        peer_restart_count=peer_final.restart_count,
        peer_recovery_metrics_ok=lock_out.peer_recovery_metrics_ok,
        peer_recovery_tasks_delta=lock_out.peer_running_retried_delta,
        owner_running_throughout=livez.owner_running_throughout,
        owner_running_after=owner_final.running,
        owner_restart_count=owner_final.restart_count,
        owner_container_pid_unchanged=owner_pid_same,
        owner_exit_code=owner_exit_code,
        owner_livez_ok_count=livez.ok_count,
        owner_livez_non_200_count=livez.non_200_count,
        owner_livez_probe_failed_count=livez.probe_failed_count,
        min_owner_livez_samples=livez_plan.min_samples,
        owner_livez_head_ok=livez.head_ok,
        owner_livez_tail_ok=livez.tail_ok,
        owner_livez_after=livez_after.outcome,
        owner_readyz_after=readyz_after.outcome,
        owner_followup_echo_ok=followup_ok,
        grace_recovered_during_lock=lock_out.grace_recovered,
        attempt1_stale_db_epoch=lock_out.attempt1_stale_db_epoch,
        attempt2_claim=lock_out.attempt2_claim,
        attempt1_worker_hostname=att1_host,
        attempt2_worker_hostname=att2_host,
        attempt2_started_db_epoch=att2_started_db,
        grace_old_child_alive_at_attempt2_start=lock_out.grace_old_child_alive_at_attempt2_start,
        grace_child_state_after=grace_state,
        grace_first_gone_db_epoch=grace_gone_db,
        grace_overlap_upper_bound_s=grace_overlap_upper_s,
        grace_attempt1_finished=(
            fault_env.read_marker_if_exists(run_id, 'l18_grace_attempt_1_finished.json') is not None
        ),
        grace_cancel_seen=cancel_marker is not None,
        grace_cancel_cause=cancel_cause,
        grace_cancel_db_epoch=cancel_db,
        grace_kill_after_unlock_s=grace_kill_after_unlock,
        grace_kill_after_unlock_upper_bound_s=grace_unlock_upper_s,
        grace_kill_after_cancel_s=grace_kill_after_cancel,
        grace_kill_after_cancel_lower_bound_s=grace_lower_s,
        grace_kill_after_cancel_upper_bound_s=grace_upper_s,
        grace_final_status=detail_b_final.task_row.status,
        grace_attempts=tuple(a.attempt for a in detail_b_final.attempts),
        grace_committed_attempts=tuple(c['attempt'] for c in ext_b['committed']),
        grace_refused_attempts=tuple(r['attempt'] for r in ext_b['refusals']),
        grace_unfenced_attempts=tuple(u['attempt'] for u in ext_b['unfenced']),
        setup_failed=False,
        post_fault_error=None,
    )
    grace_dec = decide_l18_grace_verdict(grace_obs)

    shared_metrics = {
        'profile': timing.name,
        'owner_host': prep.owner_host,
        'owner_worker_id': prep.owner_worker_id,
        'peer_host': prep.peer_host,
        'peer_worker_id': prep.peer_worker_id,
        'peer_stale_threshold_s': window.peer_stale_s,
        'owner_fail_closed_window_s': window.owner_w_s,
        'beat_to_lock_lag_s': window.beat_to_lock_lag_s,
        'owner_fail_closed_deadline_from_lock_s': window.owner_deadline_from_lock_s,
        'lock_target_hold_s': window.target_hold_s,
        'lock_max_hold_s': window.max_hold_s,
        'lock_held_s': lock_out.lock_held_s,
        'owner_beats_blocked_on_lock': lock_out.owner_beats_blocked,
        'peer_running_throughout': lock_out.peer_running_throughout,
        'peer_running_after': peer_final.running,
        'peer_restart_count': peer_final.restart_count,
        'peer_running_failed_delta': lock_out.peer_running_failed_delta,
        'peer_running_retried_delta': lock_out.peer_running_retried_delta,
        'owner_running_after': owner_final.running,
        'owner_exit_code': owner_exit_code,
        'owner_restart_count': owner_final.restart_count,
        'owner_livez_ok_count': livez.ok_count,
        'owner_livez_non_200_count': livez.non_200_count,
        'owner_livez_probe_failed_count': livez.probe_failed_count,
        'owner_livez_min_samples': livez_plan.min_samples,
        'owner_livez_head_ok': livez.head_ok,
        'owner_livez_tail_ok': livez.tail_ok,
        'owner_followup_echo_ok': followup_ok,
        'cleanup_errors': list(cleanup_errors),
    }

    rec_imm = RowRecord(
        row='L18-immediate',
        fault=(
            f'LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE held {lock_out.lock_held_s}s '
            f'in ({window.peer_stale_s:g}s peer_stale, {window.owner_deadline_from_lock_s:g}s owner_deadline); '
            'peer recovers no-grace ISOLATED task into FAILED/WORKER_CRASHED'
        ),
        invariant=(
            f'Owner does not fail closed; reads ClaimLost(InHistory) after unlock; kills no-grace '
            f'old child at once (<= {imm_kill_upper_s:g}s after unlock) with attempt-1 history '
            'unchanged and follow-up task on owner succeeding'
        ),
        clients='Python',
        precondition=precondition,
        verdict=imm_dec.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=(
            f'lock={lock_out.lock_held_s}s in ({window.peer_stale_s:g},{window.owner_deadline_from_lock_s:g})s '
            f'peer_rec_failed={lock_out.peer_running_failed_delta} '
            f'imm={imm_state.value}@{imm_kill_after_unlock}s(<={imm_kill_upper_s:g}s,att1_unchanged={att1_unchanged}) '
            f'owner_alive={owner_final.running}(exit={owner_exit_code},restarts={owner_final.restart_count},'
            f'livez_ok={livez.ok_count},head={livez.head_ok},tail={livez.tail_ok},'
            f'after={livez_after.outcome.value}/{readyz_after.outcome.value},followup={followup_ok}) '
            f'[reason={imm_dec.reason}]'
        ),
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=imm_dec.fault_proof,
        doc_limit_ref=imm_dec.doc_limit_ref,
        metrics={
            **shared_metrics,
            'verdict_reason': imm_dec.reason,
            'immediate_child_pid': prep.imm_pid,
            'immediate_child_state_after': imm_state.value,
            'immediate_kill_after_unlock_s': imm_kill_after_unlock,
            'immediate_kill_upper_bound_s': imm_kill_upper_s,
            'immediate_history_unchanged_after_unlock': att1_unchanged,
        },
    )

    rec_grace = RowRecord(
        row='L18-grace',
        fault=(
            f'LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE held {lock_out.lock_held_s}s '
            f'in ({window.peer_stale_s:g}s peer_stale, {window.owner_deadline_from_lock_s:g}s owner_deadline); '
            'peer recovers 2s-grace retryable ISOLATED task (attempt 1 ignores cancel; attempt 2 runs on peer)'
        ),
        invariant=(
            f'Owner does not fail closed and never over-claims attempt 2 during lock; reads '
            f'ClaimLost(LiveAtOtherClaim) after unlock; delivers CancelCause.CLAIM_LOST and kills '
            f'ignoring child inside [{grace_lower_s:g}s, {grace_upper_s:g}s] after cancel '
            f'(<= {grace_unlock_upper_s:g}s after unlock) with bounded overlap '
            f'(first_gone - attempt2_started_at <= {grace_overlap_upper_s:g}s); attempt 1 writes nothing'
        ),
        clients='Python',
        precondition=precondition,
        verdict=grace_dec.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=(
            f'lock={lock_out.lock_held_s}s in ({window.peer_stale_s:g},{window.owner_deadline_from_lock_s:g})s '
            f'peer_rec_retried={lock_out.peer_running_retried_delta} '
            f'att2_claim={type(lock_out.attempt2_claim).__name__} '
            f'hosts={att1_host}->{att2_host} '
            f'grace={grace_state.value}@{grace_kill_after_unlock}s(<={grace_unlock_upper_s:g}s) '
            f'overlap={grace_overlap_s}s(<={grace_overlap_upper_s:g}s) '
            f'cause={cancel_cause} after_cancel={grace_kill_after_cancel}s'
            f'in[{grace_lower_s:g},{grace_upper_s:g}]s '
            f'owner_alive={owner_final.running}(exit={owner_exit_code},restarts={owner_final.restart_count},'
            f'followup={followup_ok}) [reason={grace_dec.reason}]'
        ),
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=grace_dec.fault_proof,
        doc_limit_ref=grace_dec.doc_limit_ref,
        metrics={
            **shared_metrics,
            'verdict_reason': grace_dec.reason,
            'grace_child_pid': prep.grace_pid,
            'grace_child_state_after': grace_state.value,
            'grace_old_child_alive_at_attempt2_start': lock_out.grace_old_child_alive_at_attempt2_start,
            'grace_attempt2_claim': type(lock_out.attempt2_claim).__name__,
            'grace_attempt1_host': att1_host,
            'grace_attempt2_host': att2_host,
            'grace_overlap_s': grace_overlap_s,
            'grace_overlap_upper_bound_s': grace_overlap_upper_s,
            'grace_cancel_cause': cancel_cause,
            'grace_kill_after_cancel_s': grace_kill_after_cancel,
            'grace_kill_after_cancel_bounds_s': [grace_lower_s, grace_upper_s],
            'grace_kill_after_unlock_s': grace_kill_after_unlock,
            'grace_kill_after_unlock_upper_bound_s': grace_unlock_upper_s,
            'grace_minus_immediate_s': (
                round(grace_gone_db - imm_gone_db, 3)
                if (grace_gone_db is not None and imm_gone_db is not None)
                else None
            ),
            'grace_committed_attempts': list(grace_obs.grace_committed_attempts),
            'grace_refused_attempts': list(grace_obs.grace_refused_attempts),
            'grace_unfenced_attempts': list(grace_obs.grace_unfenced_attempts),
        },
    )
    return rec_imm, rec_grace


@pytest.mark.fault_row('L18-immediate')
@pytest.mark.fault_row('L18-grace')
@pytest.mark.asyncio(loop_scope='session')
async def test_l18_peer_threshold_lost_claim_stop(fault_env: FaultEnv) -> None:
    """``L18-immediate`` and ``L18-grace``: shorter-threshold peer recovery & owner lost-claim stop."""
    started = time.monotonic()
    timing = fault_env.timing
    base_window = derive_l18_lock_hold_window(timing)
    grace_unlock_upper_s = derive_l18_grace_kill_after_unlock_upper_bound_s(timing)
    row_timeout_s = derive_l18_row_total_timeout_s(timing)
    run_id = fault_env.new_run_id('l18')
    expected_task_ids: list[str] = []
    livez = _L18LivezCounter()
    peer_metrics = WorkerMetricsClient(
        L18_PEER_METRICS_URL,
        timeout_s=L18_METRICS_SCRAPE_TIMEOUT_S,
    )
    cleanup_errors: list[str] = []

    try:
        async with asyncio.timeout(row_timeout_s):
            prep = await _prepare_l18_owner_and_peer(
                fault_env,
                run_id=run_id,
                hold_timeout_s=max(
                    L18_MIN_HOLD_TIMEOUT_S,
                    base_window.owner_w_s + grace_unlock_upper_s + L18_HOLD_TIMEOUT_EXTRA_S,
                ),
                expected_task_ids=expected_task_ids,
            )
            window = derive_l18_lock_hold_window(
                timing,
                beat_to_lock_lag_s=prep.beat_to_lock_lag_s,
            )
            livez_plan = derive_l18_livez_plan(window.target_hold_s)
            imm_tracker = _L18ChildTracker(pid=prep.imm_pid)
            grace_tracker = _L18ChildTracker(pid=prep.grace_pid)

            lock_out = await _hold_heartbeats_lock_until_peer_recovers(
                fault_env,
                owner_worker_id=prep.owner_worker_id,
                owner_hostname=prep.owner_host,
                peer_worker_id=prep.peer_worker_id,
                peer_hostname=prep.peer_host,
                immediate_handle=prep.handle_a,
                grace_handle=prep.handle_b,
                window=window,
                livez_plan=livez_plan,
                livez=livez,
                imm_tracker=imm_tracker,
                grace_tracker=grace_tracker,
                peer_metrics=peer_metrics,
            )
            cleanup_errors.extend(lock_out.cleanup_errors)
            imm_state, imm_gone_db, grace_state, grace_gone_db = await _poll_lost_claim_child_kills(
                fault_env,
                imm_tracker=imm_tracker,
                grace_tracker=grace_tracker,
                timeout_s=grace_unlock_upper_s,
                livez=livez,
            )
            fault_env.write_gate(run_id, 'l18_grace_go_attempt_2')
            _, detail_b_final = await wait_task_handle_detail(
                instance.app, prep.handle_b, timeout_s=L18_FINAL_SETTLE_TIMEOUT_S,
            )
            detail_a_final = await require_task_detail(instance.app, prep.handle_a.task_id)
            peer_final = await asyncio.to_thread(fault_env.docker.inspect, L18_PEER_SERVICE)
            await asyncio.to_thread(
                fault_env.stop_service_recorded,
                L18_PEER_SERVICE,
                running_expectation=ExitExpectation.CLEAN_STOP,
            )
            owner_final = await asyncio.to_thread(fault_env.docker.inspect, L18_OWNER_SERVICE)
            livez_after = await asyncio.to_thread(_probe_http_endpoint, f'{L18_OWNER_METRICS_URL}/livez')
            readyz_after = await asyncio.to_thread(_probe_http_endpoint, f'{L18_OWNER_METRICS_URL}/readyz')
            followup_ok = await _run_owner_followup_echo(expected_task_ids)
    except _L18_OP_ERRORS as exc:
        fault_env.write_gate(run_id, 'l18_immediate_go_attempt_1')
        fault_env.write_gate(run_id, 'l18_grace_go_attempt_1')
        fault_env.write_gate(run_id, 'l18_grace_go_attempt_2')
        err_msg = f'{type(exc).__name__}: {exc}'
        if not fault_env.fault_injected:
            _record_l18_setup_failed(
                fault_env,
                reason=f'Pre-fault operational error: {err_msg}',
                started=started,
                cleanup_errors=cleanup_errors,
            )
            if fault_env.assert_all_green:
                raise AssertionError(f'L18 SETUP_FAILED under FAULT_ASSERT_ALL_GREEN=1: {err_msg}') from exc
            return
        _record_l18_post_fault_inconclusive(
            fault_env,
            reason=err_msg,
            started=started,
            cleanup_errors=cleanup_errors,
        )
        if fault_env.assert_all_green:
            raise AssertionError(f'L18 INCONCLUSIVE under FAULT_ASSERT_ALL_GREEN=1: {err_msg}') from exc
        return
    finally:
        for gate_name in (
            'l18_immediate_go_attempt_1',
            'l18_grace_go_attempt_1',
            'l18_grace_go_attempt_2',
        ):
            try:
                fault_env.write_gate(run_id, gate_name)
            except OSError as exc:
                cleanup_errors.append(f'gate {gate_name} write failed: {type(exc).__name__}: {exc}')

    ext_b = await asyncio.to_thread(
        fetch_external_write_summary, fault_env.direct_db_url, str(prep.handle_b.task_id),
    )
    rec_imm, rec_grace = _build_l18_row_records(
        fault_env,
        run_id=run_id,
        prep=prep,
        window=window,
        livez_plan=livez_plan,
        lock_out=lock_out,
        livez=livez,
        imm_state=imm_state,
        imm_gone_db=imm_gone_db,
        grace_state=grace_state,
        grace_gone_db=grace_gone_db,
        detail_a_final=detail_a_final,
        detail_b_final=detail_b_final,
        ext_b=ext_b,
        owner_final=owner_final,
        peer_final=peer_final,
        livez_after=livez_after,
        readyz_after=readyz_after,
        followup_ok=followup_ok,
        cleanup_errors=cleanup_errors,
        started=started,
    )
    await fault_env.verify_and_record_many(
        (rec_imm, rec_grace),
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(
            f'L18 cleanup errors beside verdicts '
            f'({rec_imm.verdict.value}, {rec_grace.verdict.value}): {cleanup_errors}',
        )
