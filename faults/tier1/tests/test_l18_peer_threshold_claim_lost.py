"""Fault Row ``L18``: Shorter-threshold peer recovers tasks; owner lost-claim stop.

Two distinct workers run with different ``running_stale_threshold_ms``:
- ``worker-l18-owner``: ``120s`` (``fast``) / ``300s`` (``default-bounds``)
  (fail-closed window ``W = 60s`` / ``150s``).
- ``worker-l18-peer``: ``40s`` (``fast``) / ``120s`` (``default-bounds``)
  (``outage_tolerance = 3s`` / ``15s``).

The owner runs two ``ISOLATED`` tasks:
1. ``fault_l18_kill_at_once`` (default no-retry, no ``cancel_grace_ms``) ->
   recovered by peer into history as ``FAILED (WORKER_CRASHED)`` -> owner reads
   ``ClaimLost(InHistory)`` and kills child at once (``KillAtOnce``).
2. ``fault_l18_kill_after_grace`` (``retry_for=[WORKER_CRASHED]``,
   ``cancel_grace_ms=2000``) -> recovered by peer and running attempt 2 on peer
   -> owner reads ``ClaimLost(LiveAtOtherClaim)``, delivers
   ``CancelCause.CLAIM_LOST``, honors the 2 s grace, and kills the ignoring
   child inside ``[grace - lower_tol, grace + upper_slack]``.

Holding ``LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE`` blocks owner's
``INSERT INTO horsies_heartbeats`` (``ROW EXCLUSIVE``) while allowing peer's
``SELECT`` recovery scan (``ACCESS SHARE``) to recover both tasks during the
lock window ``(peer_stale, owner_W)``. After unlock, the owner stops both lost
bodies without failing closed and continues serving follow-up work.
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
from horsies.monitoring import TaskDetail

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
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    read_task_detail,
    require_task_detail,
    wait_task_handle_detail,
    wait_worker_state_published,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    HttpProbeOutcome,
    HttpProbeResult,
    L18Observation,
    TaskExecutionKind,
    decide_l18_verdict,
    execution_mode_matches_marker,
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
L18_ALLOWED_SERVICES_OWNER_ONLY: Final[frozenset[str]] = frozenset(
    {'postgres', 'toxiproxy', 'runner', L18_OWNER_SERVICE},
)
L18_ALLOWED_SERVICES_BOTH: Final[frozenset[str]] = frozenset(
    {'postgres', 'toxiproxy', 'runner', L18_OWNER_SERVICE, L18_PEER_SERVICE},
)

MS_PER_SECOND: Final = 1_000.0
L18_HTTP_OK: Final = 200
L18_HTTP_PROBE_TIMEOUT_S: Final = 2.0
L18_MIN_OWNER_LIVEZ_SAMPLES: Final = 3
L18_MARKER_TIMEOUT_S: Final = 30.0
L18_INITIAL_BEAT_MARGIN_S: Final = 15.0
L18_BEATS_POLL_S: Final = 0.25
L18_LOCK_POLL_S: Final = 0.5
L18_UNLOCK_POLL_S: Final = 0.1
L18_LOCK_HOLD_TARGET_FAST_S: Final = 45.0
L18_LOCK_HOLD_TARGET_DEFAULT_S: Final = 135.0
L18_UNLOCK_BEFORE_W_SAFETY_S: Final = 10.0
L18_STOP_SLACK_S: Final = 3.0
L18_CANCEL_GRACE_S: Final = L18_CANCEL_GRACE_MS / MS_PER_SECOND
L18_GRACE_LOWER_TOLERANCE_S: Final = 0.35
L18_GRACE_UPPER_SLACK_S: Final = 3.0
L18_FINAL_SETTLE_TIMEOUT_S: Final = 30.0
L18_FOLLOWUP_TIMEOUT_S: Final = 20.0
L18_ROW_TOTAL_SLACK_S: Final = 90.0
_L18_OP_ERRORS: Final = (
    http.client.HTTPException,
    urllib.error.URLError,
    OSError,
    TimeoutError,
    RuntimeError,
    psycopg.Error,
    MonitoringReadError,
)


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


def derive_l18_grace_kill_after_cancel_bounds_s() -> tuple[float, float]:
    """Derive ``(lower, upper)`` bounds for child death after ``CancelCause.CLAIM_LOST``. Pure."""
    return (
        round(L18_CANCEL_GRACE_S - L18_GRACE_LOWER_TOLERANCE_S, 3),
        round(L18_CANCEL_GRACE_S + L18_GRACE_UPPER_SLACK_S, 3),
    )


def derive_l18_lock_hold_bounds_s(timing: ProfileTiming) -> tuple[float, float, float, float]:
    """Return ``(peer_stale_s, target_hold_s, max_hold_s, owner_W_s)``. Pure."""
    owner_cfg = resolve_l18_role_config(timing, 'owner')
    peer_cfg = resolve_l18_role_config(timing, 'peer')
    target = (
        L18_LOCK_HOLD_TARGET_DEFAULT_S
        if timing.name == 'default-bounds'
        else L18_LOCK_HOLD_TARGET_FAST_S
    )
    max_hold = round(owner_cfg.fail_closed_window_s - L18_UNLOCK_BEFORE_W_SAFETY_S, 3)
    return (peer_cfg.running_stale_s, target, max_hold, owner_cfg.fail_closed_window_s)


def derive_l18_row_total_timeout_s(timing: ProfileTiming) -> float:
    """Derive overall async timeout for L18. Pure."""
    _, _, max_hold_s, _ = derive_l18_lock_hold_bounds_s(timing)
    return round(
        timing.runner_heartbeat_s
        + L18_INITIAL_BEAT_MARGIN_S
        + max_hold_s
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
    except Exception as exc:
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


async def _start_l18_service_ready(
    fault_env: FaultEnv,
    *,
    service: str,
    app_name: str,
    session_app_name: str,
) -> tuple[str, int]:
    """Start one L18 worker service and wait until connected and publishing state."""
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
    ready_timeout_s = max(35.0, fault_env.timing.worker_state_snapshot_interval_ms / MS_PER_SECOND + 15.0)
    await wait_worker_state_published(
        instance.app,
        hostname=state.hostname,
        since_utc=since_utc,
        timeout_s=ready_timeout_s,
    )
    return state.hostname, state.pid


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

    async def sample(self, fault_env: FaultEnv) -> None:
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


@dataclass(slots=True)
class _L18LockPhaseOutcome:
    owner_beats_blocked: bool = False
    immediate_recovered: bool = False
    immediate_detail_during_lock: TaskDetail | None = None
    grace_recovered: bool = False
    grace_att2_running: bool = False
    grace_att2_marker: dict[str, Any] | None = None
    grace_status_at_unlock: str | None = None
    lock_held_s: float | None = None
    unlock_db_epoch: float | None = None
    cleanup_errors: list[str] = field(default_factory=list)


async def _hold_heartbeats_lock_until_peer_recovers(
    fault_env: FaultEnv,
    *,
    run_id: str,
    immediate_handle: TaskHandle[Any, Any],
    grace_handle: TaskHandle[Any, Any],
    target_hold_s: float,
    max_hold_s: float,
    livez: _L18LivezCounter,
) -> _L18LockPhaseOutcome:
    """Hold ``LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE`` until peer recovers both tasks."""
    out = _L18LockPhaseOutcome()
    lock_conn = await asyncio.to_thread(psycopg.connect, fault_env.direct_db_url, autocommit=False)
    t_lock = time.monotonic()
    try:
        def _acquire() -> bool:
            with lock_conn.cursor() as cur:
                cur.execute('SELECT pg_backend_pid()')
                pid_row = cur.fetchone()
                pid = int(pid_row[0]) if pid_row is not None else 0
                cur.execute('LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE')
            return has_granted_table_lock(
                fault_env.direct_db_url,
                table_name='horsies_heartbeats',
                pid=pid,
                lock_mode='ExclusiveLock',
            )

        granted = await asyncio.to_thread(_acquire)
        if not granted:
            raise RuntimeError('Failed to verify granted ExclusiveLock on horsies_heartbeats')
        t_lock = time.monotonic()
        fault_env.mark_fault_injected('L18 LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE')

        next_livez_at = t_lock + 1.0
        while True:
            elapsed = time.monotonic() - t_lock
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

            if not out.grace_att2_running:
                det_b = await read_task_detail(instance.app, grace_handle.task_id)
                if det_b is not None:
                    out.grace_status_at_unlock = det_b.task_row.status
                    if det_b.task_row.retry_count >= 1:
                        out.grace_recovered = True
                m2 = fault_env.read_marker_if_exists(run_id, 'l18_grace_attempt_2_entered.json')
                if m2 is not None and det_b is not None and det_b.task_row.status == 'RUNNING':
                    out.grace_att2_running = True
                    out.grace_att2_marker = m2

            if time.monotonic() >= next_livez_at:
                await livez.sample(fault_env)
                next_livez_at = time.monotonic() + max(5.0, target_hold_s / 6.0)

            if elapsed >= max_hold_s:
                break
            if elapsed >= target_hold_s and out.immediate_recovered and out.grace_att2_running:
                break
            await asyncio.sleep(L18_LOCK_POLL_S)
    finally:
        out.lock_held_s = round(time.monotonic() - t_lock, 3)
        try:
            def _release() -> float:
                try:
                    lock_conn.rollback()
                finally:
                    lock_conn.close()
                return fetch_pg_clock_epoch(fault_env.direct_db_url)

            out.unlock_db_epoch = await asyncio.to_thread(_release)
        except _L18_OP_ERRORS as exc:
            out.cleanup_errors.append(f'lock release failed: {exc}')
    return out


async def _poll_lost_claim_child_kills(
    fault_env: FaultEnv,
    *,
    immediate_pid: int,
    grace_pid: int,
    timeout_s: float,
    livez: _L18LivezCounter,
) -> tuple[ChildProcState, float | None, ChildProcState, float | None]:
    """Poll both owner child PIDs via closed ``sample_proc_state`` until GONE or timeout."""
    states: dict[str, ChildProcState] = {
        'immediate': ChildProcState.NOT_SAMPLED,
        'grace': ChildProcState.NOT_SAMPLED,
    }
    gone_db: dict[str, float | None] = {'immediate': None, 'grace': None}
    pids = {'immediate': immediate_pid, 'grace': grace_pid}
    deadline = time.monotonic() + timeout_s
    next_livez = time.monotonic() + 0.5

    async def _sample_one(key: str, pid: int) -> None:
        if states[key] is ChildProcState.GONE:
            return
        st = await asyncio.to_thread(fault_env.docker.sample_proc_state, L18_OWNER_SERVICE, pid)
        if st in (ChildProcState.GONE, ChildProcState.STOPPED_OR_ZOMBIE):
            states[key] = ChildProcState.GONE
            try:
                gone_db[key] = await asyncio.to_thread(fetch_pg_clock_epoch, fault_env.direct_db_url)
            except _L18_OP_ERRORS:
                gone_db[key] = None
        else:
            states[key] = st

    while True:
        await _sample_one('immediate', pids['immediate'])
        await _sample_one('grace', pids['grace'])
        if time.monotonic() >= next_livez:
            await livez.sample(fault_env)
            next_livez = time.monotonic() + 1.0
        if (
            states['immediate'] is ChildProcState.GONE
            and states['grace'] is ChildProcState.GONE
        ) or time.monotonic() >= deadline:
            break
        await asyncio.sleep(L18_UNLOCK_POLL_S)

    await _sample_one('immediate', pids['immediate'])
    await _sample_one('grace', pids['grace'])
    return states['immediate'], gone_db['immediate'], states['grace'], gone_db['grace']


def _record_l18_setup_failed(
    fault_env: FaultEnv,
    *,
    reason: str,
    started: float,
    cleanup_errors: list[str],
) -> None:
    suffix = f' | cleanup_errors={"; ".join(cleanup_errors)}' if cleanup_errors else ''
    fault_env.capture_logs('L18')
    fault_env.reporter.record(
        RowRecord(
            row='L18',
            fault='LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE with shorter-threshold peer',
            invariant='L18 pre-fault setup completed before fault injection',
            clients='Python',
            precondition=f'worker-l18-owner and worker-l18-peer configured; profile={fault_env.timing.name}',
            verdict=Verdict.SETUP_FAILED,
            calibrated=False,
            summary=f'{reason}{suffix}',
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=False,
            invariant_violations=[f'SETUP_FAILED: {reason}'],
            metrics={'profile': fault_env.timing.name, 'cleanup_errors': list(cleanup_errors)},
        ),
    )


@dataclass(frozen=True, slots=True)
class _L18PreparedRun:
    owner_host: str
    peer_host: str
    owner_pid_initial: int
    handle_a: TaskHandle[Any, Any]
    handle_b: TaskHandle[Any, Any]
    marker_a1: dict[str, Any]
    marker_b1: dict[str, Any]
    imm_pid: int
    grace_pid: int
    both_isolated: bool


async def _prepare_l18_owner_and_peer(
    fault_env: FaultEnv,
    *,
    run_id: str,
    hold_timeout_s: float,
    expected_task_ids: list[str],
) -> _L18PreparedRun:
    """Start owner, verify sole-worker topology, dispatch both tasks, align beats, start peer."""
    timing = fault_env.timing
    owner_host, owner_pid_initial = await _start_l18_service_ready(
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
    if timing.name == 'default-bounds':
        # Wait for beat 1 FIRST, then boot peer (~2.5s) so peer's 30s tick hits ~T0+122.5s.
        await _wait_beats_at_least(
            fault_env.direct_db_url, task_ids=tids, min_beats=1, timeout_s=beat_wait_s,
        )
        peer_host, _ = await _start_l18_service_ready(
            fault_env,
            service=L18_PEER_SERVICE,
            app_name=L18_PEER_APP_NAME,
            session_app_name=L18_PEER_SESSION_APP_NAME,
        )
    else:
        peer_host, _ = await _start_l18_service_ready(
            fault_env,
            service=L18_PEER_SERVICE,
            app_name=L18_PEER_APP_NAME,
            session_app_name=L18_PEER_SESSION_APP_NAME,
        )
        await _wait_beats_at_least(
            fault_env.direct_db_url, task_ids=tids, min_beats=1, timeout_s=beat_wait_s,
        )
    return _L18PreparedRun(
        owner_host=owner_host,
        peer_host=peer_host,
        owner_pid_initial=owner_pid_initial,
        handle_a=handle_a,
        handle_b=handle_b,
        marker_a1=m_a1,
        marker_b1=m_b1,
        imm_pid=imm_pid,
        grace_pid=grace_pid,
        both_isolated=both_isolated,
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


def _build_l18_row_record(
    fault_env: FaultEnv,
    *,
    run_id: str,
    prep: _L18PreparedRun,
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
    livez_after: HttpProbeResult,
    readyz_after: HttpProbeResult,
    followup_ok: bool,
    cleanup_errors: list[str],
    started: float,
) -> RowRecord:
    timing = fault_env.timing
    peer_stale_s, _, _, owner_w_s = derive_l18_lock_hold_bounds_s(timing)
    imm_kill_upper_s = derive_l18_immediate_kill_upper_bound_s(timing)
    grace_unlock_upper_s = derive_l18_grace_kill_after_unlock_upper_bound_s(timing)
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

    m_b2 = lock_out.grace_att2_marker or fault_env.read_marker_if_exists(
        run_id, 'l18_grace_attempt_2_entered.json',
    )
    obs = L18Observation(
        owner_and_peer_distinct_hosts=(prep.owner_host != prep.peer_host),
        both_tasks_isolated_proven=prep.both_isolated,
        owner_beats_blocked_on_lock=lock_out.owner_beats_blocked,
        lock_held_s=lock_out.lock_held_s,
        peer_stale_threshold_s=peer_stale_s,
        owner_fail_closed_window_s=owner_w_s,
        immediate_recovered_during_lock=lock_out.immediate_recovered,
        grace_recovered_during_lock=lock_out.grace_recovered,
        grace_attempt2_running_during_lock=lock_out.grace_att2_running,
        grace_status_at_unlock=lock_out.grace_status_at_unlock,
        grace_attempt2_distinct_host=(m_b2 is not None and str(m_b2.get('host')) != str(prep.marker_b1.get('host'))),
        grace_attempt2_token_strictly_greater=(
            m_b2 is not None and int(m_b2['fencing_token']) > int(prep.marker_b1['fencing_token'])
        ),
        grace_cancel_seen=cancel_marker is not None,
        grace_cancel_cause=cancel_cause,
        grace_cancel_db_epoch=cancel_db,
        unlock_db_epoch=lock_out.unlock_db_epoch,
        owner_running_throughout=livez.owner_running_throughout,
        owner_running_after=owner_final.running,
        owner_restart_count=owner_final.restart_count,
        owner_container_pid_unchanged=(owner_final.pid == prep.owner_pid_initial and prep.owner_pid_initial > 0),
        owner_exit_code=None if owner_final.running else owner_final.exit_code,
        owner_livez_ok_count=livez.ok_count,
        owner_livez_non_200_count=livez.non_200_count,
        owner_livez_probe_failed_count=livez.probe_failed_count,
        min_owner_livez_samples=L18_MIN_OWNER_LIVEZ_SAMPLES,
        owner_livez_after=livez_after.outcome,
        owner_readyz_after=readyz_after.outcome,
        owner_followup_echo_ok=followup_ok,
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
        grace_child_state_after=grace_state,
        grace_attempt1_finished=(
            fault_env.read_marker_if_exists(run_id, 'l18_grace_attempt_1_finished.json') is not None
        ),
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
        cleanup_errors=tuple(cleanup_errors),
    )
    decision = decide_l18_verdict(obs)
    return RowRecord(
        row='L18',
        fault=(
            f'LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE held {lock_out.lock_held_s}s '
            f'in ({peer_stale_s:g}s peer_stale, {owner_w_s:g}s owner_W); peer recovers both '
            'ISOLATED tasks (no grace + 2s cancel_grace_ms ignoring cancel)'
        ),
        invariant=(
            f'Owner does not fail closed; reads ClaimLost after unlock; kills no-grace child '
            f'at once (<= {imm_kill_upper_s:g}s) and 2s-grace child inside '
            f'[{grace_lower_s:g}s, {grace_upper_s:g}s] after CancelCause.CLAIM_LOST; '
            'fenced commit [2] only, zero overlap, follow-up on owner succeeds'
        ),
        clients='Python',
        precondition=f'worker-l18-owner + worker-l18-peer distinct thresholds; profile={timing.name}',
        verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=(
            f'lock={lock_out.lock_held_s}s in ({peer_stale_s:g},{owner_w_s:g})s '
            f'blocked={lock_out.owner_beats_blocked}; '
            f'imm={imm_state.value}@{imm_kill_after_unlock}s(<= {imm_kill_upper_s:g}s, '
            f'att1_unchanged={att1_unchanged}); '
            f'grace={grace_state.value}@{grace_kill_after_unlock}s '
            f'recovered_during_lock={lock_out.grace_recovered} '
            f'att2_running_during_lock={lock_out.grace_att2_running} '
            f'status_at_unlock={lock_out.grace_status_at_unlock} '
            f'att2_distinct_host={obs.grace_attempt2_distinct_host} '
            f'cause={cancel_cause} after_cancel={grace_kill_after_cancel}s '
            f'in [{grace_lower_s:g},{grace_upper_s:g}]s; '
            f'owner_alive={owner_final.running}(restarts={owner_final.restart_count},'
            f'livez_ok={livez.ok_count},after={livez_after.outcome.value}/{readyz_after.outcome.value},'
            f'followup={followup_ok})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'owner_host': prep.owner_host,
            'peer_host': prep.peer_host,
            'peer_stale_threshold_s': peer_stale_s,
            'owner_fail_closed_window_s': owner_w_s,
            'lock_held_s': lock_out.lock_held_s,
            'owner_beats_blocked_on_lock': lock_out.owner_beats_blocked,
            'immediate_child_pid': prep.imm_pid,
            'immediate_child_state_after': imm_state.value,
            'immediate_kill_after_unlock_s': imm_kill_after_unlock,
            'immediate_kill_upper_bound_s': imm_kill_upper_s,
            'immediate_history_unchanged_after_unlock': att1_unchanged,
            'grace_child_pid': prep.grace_pid,
            'grace_child_state_after': grace_state.value,
            'grace_cancel_cause': cancel_cause,
            'grace_kill_after_cancel_s': grace_kill_after_cancel,
            'grace_kill_after_cancel_bounds_s': [grace_lower_s, grace_upper_s],
            'grace_kill_after_unlock_s': grace_kill_after_unlock,
            'grace_kill_after_unlock_upper_bound_s': grace_unlock_upper_s,
            'grace_recovered_during_lock': lock_out.grace_recovered,
            'grace_attempt2_running_during_lock': lock_out.grace_att2_running,
            'grace_status_at_unlock': lock_out.grace_status_at_unlock,
            'grace_attempt2_host': str(m_b2.get('host')) if m_b2 is not None else None,
            'grace_attempt2_distinct_host': obs.grace_attempt2_distinct_host,
            'grace_attempt2_token_strictly_greater': obs.grace_attempt2_token_strictly_greater,
            'grace_minus_immediate_s': (
                round(grace_gone_db - imm_gone_db, 3)
                if (grace_gone_db is not None and imm_gone_db is not None)
                else None
            ),
            'owner_running_after': owner_final.running,
            'owner_restart_count': owner_final.restart_count,
            'owner_livez_ok_count': livez.ok_count,
            'owner_livez_non_200_count': livez.non_200_count,
            'owner_livez_probe_failed_count': livez.probe_failed_count,
            'owner_followup_echo_ok': followup_ok,
            'cleanup_errors': cleanup_errors,
        },
    )


@pytest.mark.fault_row('L18')
@pytest.mark.asyncio(loop_scope='session')
async def test_l18_peer_threshold_lost_claim_stop(fault_env: FaultEnv) -> None:
    """``L18``: Shorter-threshold peer recovers tasks; owner stops lost claims without failing closed."""
    started = time.monotonic()
    timing = fault_env.timing
    _, target_hold_s, max_hold_s, owner_w_s = derive_l18_lock_hold_bounds_s(timing)
    grace_unlock_upper_s = derive_l18_grace_kill_after_unlock_upper_bound_s(timing)
    row_timeout_s = derive_l18_row_total_timeout_s(timing)
    run_id = fault_env.new_run_id('l18')
    expected_task_ids: list[str] = []
    livez = _L18LivezCounter()
    cleanup_errors: list[str] = []

    try:
        async with asyncio.timeout(row_timeout_s):
            prep = await _prepare_l18_owner_and_peer(
                fault_env,
                run_id=run_id,
                hold_timeout_s=max(180.0, owner_w_s + grace_unlock_upper_s + 60.0),
                expected_task_ids=expected_task_ids,
            )
            await livez.sample(fault_env)
            lock_out = await _hold_heartbeats_lock_until_peer_recovers(
                fault_env,
                run_id=run_id,
                immediate_handle=prep.handle_a,
                grace_handle=prep.handle_b,
                target_hold_s=target_hold_s,
                max_hold_s=max_hold_s,
                livez=livez,
            )
            cleanup_errors.extend(lock_out.cleanup_errors)
            imm_state, imm_gone_db, grace_state, grace_gone_db = await _poll_lost_claim_child_kills(
                fault_env,
                immediate_pid=prep.imm_pid,
                grace_pid=prep.grace_pid,
                timeout_s=grace_unlock_upper_s,
                livez=livez,
            )
            fault_env.write_gate(run_id, 'l18_grace_go_attempt_2')
            _, detail_b_final = await wait_task_handle_detail(
                instance.app, prep.handle_b, timeout_s=L18_FINAL_SETTLE_TIMEOUT_S,
            )
            detail_a_final = await require_task_detail(instance.app, prep.handle_a.task_id)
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
        if not fault_env.fault_injected:
            _record_l18_setup_failed(
                fault_env,
                reason=f'Pre-fault operational error: {type(exc).__name__}: {exc}',
                started=started,
                cleanup_errors=cleanup_errors,
            )
            if fault_env.assert_all_green:
                raise AssertionError(f'L18 SETUP_FAILED under FAULT_ASSERT_ALL_GREEN=1: {exc}') from exc
            return
        raise
    finally:
        fault_env.write_gate(run_id, 'l18_immediate_go_attempt_1')
        fault_env.write_gate(run_id, 'l18_grace_go_attempt_1')
        fault_env.write_gate(run_id, 'l18_grace_go_attempt_2')

    ext_b = await asyncio.to_thread(
        fetch_external_write_summary, fault_env.direct_db_url, str(prep.handle_b.task_id),
    )
    record = _build_l18_row_record(
        fault_env,
        run_id=run_id,
        prep=prep,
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
        livez_after=livez_after,
        readyz_after=readyz_after,
        followup_ok=followup_ok,
        cleanup_errors=cleanup_errors,
        started=started,
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
