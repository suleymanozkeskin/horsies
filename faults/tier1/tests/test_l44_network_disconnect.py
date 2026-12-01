"""Fault Rows L44 and L44-socket: Direct network disconnect, server keepalives, and client socket bounds.

Row ``L44`` (cells ``no-overlapping-attempts/net-cut`` and
``crash-detected/silent-peer``):
- Runs a direct-connected worker (``worker-direct`` -> ``postgres:5432``, no
  Toxiproxy) executing an ``ISOLATED`` ticking task (``fault_l7_blackhole``).
- Exercises two subcases back-to-back:
  1. ``server_keepalive_off``: PostgreSQL default TCP keepalives (OS 7200 s)
     and ``tcp_user_timeout = 0``. After ``docker network disconnect``, the
     server-side session and advisory liveness lock stay held past recovery, so
     the reaper falls back to ``running_stale_threshold_ms`` (4.5-5.5 min on
     ``default-bounds``; ~50 s on ``fast``).
  2. ``server_keepalive_on``: PostgreSQL server keepalives enabled via
     ``ALTER SYSTEM`` + ``pg_reload_conf()`` (idle 5 s, interval 2 s, count 3,
     ``tcp_user_timeout = 10000 ms``). After ``docker network disconnect``,
     PostgreSQL tears down the dead session and releases the advisory liveness
     lock within ~10-15 s; on ``default-bounds`` this triggers earlier
     liveness-gone recovery than ``server_keepalive_off``.
- In both subcases, proves the disconnected worker kills its held child and
  exits fail-closed within bounds, while the reaper recovers attempt 2 with
  zero concurrent overlap and exactly one fenced commit.

Row ``L44-socket`` (cell ``connection-bounds/silent-socket``):
- Runs two direct-connected ``Horsies`` clients with default socket settings
  (``tcp_keepalives=(30s, 10s, 3)``, ``tcp_user_timeout=30000ms``) inside
  ``client-direct``, disconnects ``client-direct`` from ``fault_net``, and
  proves both active-write detection (~30 s via ``TCP_USER_TIMEOUT``) and
  idle-socket drop (~40 s via keepalives capped by ``TCP_USER_TIMEOUT``).

Proof comes strictly from external observables (zero log inspection): Docker
network attachment state, PostgreSQL ``SHOW`` TCP settings, ``pg_locks`` /
``pg_stat_activity``, ``/proc/<pid>/status``, ``/proc/net/tcp``, tick JSONL
timestamps, container exit codes, and public ``TaskHandle`` /
``horsies.monitoring`` APIs.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Final

import pytest

from horsies import is_ok

from faults.tier1.app import instance
from faults.tier1.app.config import REAPER_OWNER_GONE_SPAN_S
from faults.tier1.app.instance import fault_l7_blackhole
from faults.tier1.harness.db import (
    ServerTcpKeepaliveSettings,
    configure_server_tcp_keepalives,
    fetch_external_write_summary,
    list_advisory_lock_backend_pids,
    list_app_backend_pids,
    reset_server_tcp_keepalives,
    terminate_app_backends,
    wait_postgres,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail, wait_worker_state_published
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.silent_socket_probe import IDLE_APP_NAME, WRITE_APP_NAME
from faults.tier1.harness.verdicts import (
    L44Observation,
    L44SocketObservation,
    L44SubcaseObservation,
    decide_l44_socket_verdict,
    decide_l44_verdict,
)
from faults.tier1.tests.conftest import (
    DEFAULT_HEALTHCHECK_TIMEOUT_S,
    DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    POSTGRES_READY_TIMEOUT_S,
    READY_CLOCK_SKEW_S,
    FaultEnv,
)

DIRECT_WORKER_SERVICE: Final = 'worker-direct'
DIRECT_WORKER_APP: Final = 'fault_worker_direct'
DIRECT_WORKER_SESSION_APP: Final = 'fault_worker_direct_session'
DIRECT_CLIENT_SERVICE: Final = 'client-direct'

# Server keepalive settings applied during the server_keepalive_on subcase.
SERVER_KA_ON_IDLE_S: Final = 5
SERVER_KA_ON_INTERVAL_S: Final = 2
SERVER_KA_ON_COUNT: Final = 3
SERVER_KA_ON_USER_TIMEOUT_MS: Final = 10_000
SERVER_KA_OFF_MIN_OS_IDLE_S: Final = 3_600
SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S: Final = 25.0

# Timing constants for L44 worker disconnect.
ATTEMPT1_MIN_S: Final = 120.0
ATTEMPT1_MARGIN_S: Final = 60.0
INITIAL_TICKS_MIN: Final = 3
INITIAL_TICKS_TIMEOUT_S: Final = 30.0
CHILD_KILL_UPPER_MARGIN_S: Final = 15.0
WORKER_EXIT_MARGIN_FAST_S: Final = 20.0
WORKER_EXIT_MARGIN_DEFAULT_S: Final = 30.0
RECOVERY_FLOOR_SLACK_S: Final = 5.0
RECOVERY_RETRY_AND_SETTLE_SLACK_S: Final = 25.0
RECOVERY_WAIT_MIN_S: Final = 110.0
MONITOR_POLL_S: Final = 0.25
POST_FAULT_SETTLE_S: Final = 0.5
WORKER_STATE_READY_MIN_S: Final = 20.0
WORKER_STATE_READY_MARGIN_S: Final = 15.0

# Timing bounds for L44-socket (stated 30-40 s client dead-socket detection on Linux).
CLIENT_WRITE_DETECT_MIN_S: Final = 25.0
CLIENT_WRITE_DETECT_MAX_S: Final = 36.0
CLIENT_IDLE_DETECT_MIN_S: Final = 28.0
CLIENT_IDLE_DETECT_MAX_S: Final = 46.0
SOCKET_PROBE_READY_TIMEOUT_S: Final = 30.0
SOCKET_PROBE_GATE_TIMEOUT_S: Final = 45.0
SOCKET_PROBE_DETECT_TIMEOUT_S: Final = 60.0
SOCKET_PROBE_EXEC_TIMEOUT_S: Final = 110.0


class L44CleanupError(RuntimeError):
    """Raised when L44 post-subcase network reconnect or PostgreSQL reset fails."""


class _PreFaultTickTimeout(RuntimeError):
    """Raised when pre-fault attempt-1 ticks do not appear before disconnect."""


def _keepalive_settings_match(
    settings: ServerTcpKeepaliveSettings,
    *,
    enabled: bool,
) -> bool:
    if enabled:
        return (
            settings.idle_s == SERVER_KA_ON_IDLE_S
            and settings.interval_s == SERVER_KA_ON_INTERVAL_S
            and settings.count == SERVER_KA_ON_COUNT
            and settings.user_timeout_ms == SERVER_KA_ON_USER_TIMEOUT_MS
        )
    return settings.idle_s >= SERVER_KA_OFF_MIN_OS_IDLE_S and settings.user_timeout_ms == 0


async def _start_direct_worker_ready(
    env: FaultEnv,
    *,
    prior_worker_expectation: ExitExpectation,
) -> tuple[str, set[int]]:
    """Start ``worker-direct`` cleanly against PostgreSQL and confirm liveness lock."""
    env.stop_service_recorded(
        'reaper',
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    env.stop_service_recorded(
        'worker',
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    env.docker.ensure_connected_to_network(DIRECT_WORKER_SERVICE)
    env.stop_service_recorded(
        DIRECT_WORKER_SERVICE,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=prior_worker_expectation,
    )
    terminate_app_backends(
        env.direct_db_url,
        application_names=(DIRECT_WORKER_APP, DIRECT_WORKER_SESSION_APP),
    )
    wait_postgres(env.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)

    since_epoch = time.time() - READY_CLOCK_SKEW_S
    since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
    env.docker.ensure_running_fresh(DIRECT_WORKER_SERVICE)
    env.started_services.add(DIRECT_WORKER_SERVICE)
    worker_state = env.docker.inspect(DIRECT_WORKER_SERVICE)
    env.wait_service_connected(
        DIRECT_WORKER_SERVICE,
        application_name=DIRECT_WORKER_APP,
        since_epoch=since_epoch,
        timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    )
    env.wait_service_connected(
        DIRECT_WORKER_SERVICE,
        application_name=DIRECT_WORKER_SESSION_APP,
        since_epoch=since_epoch,
        timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    )
    await env.wait_healthcheck(timeout_s=DEFAULT_HEALTHCHECK_TIMEOUT_S)
    ready_timeout_s = max(
        WORKER_STATE_READY_MIN_S,
        env.timing.worker_state_snapshot_interval_ms / 1000.0 + WORKER_STATE_READY_MARGIN_S,
    )
    worker_id = await wait_worker_state_published(
        instance.app,
        hostname=worker_state.hostname,
        since_utc=since_utc,
        timeout_s=ready_timeout_s,
    )
    advisory_pids = list_advisory_lock_backend_pids(
        env.direct_db_url,
        application_name=DIRECT_WORKER_SESSION_APP,
    )
    return worker_id, advisory_pids


async def _run_l44_subcase(
    env: FaultEnv,
    *,
    case_id: str,
    server_keepalive_enabled: bool,
    expect_keepalive_on_faster_recovery: bool,
) -> tuple[dict[str, Any], L44SubcaseObservation, str]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l44_{case_id}')

    # Configure PostgreSQL server keepalives BEFORE starting worker-direct so its
    # fresh TCP sessions inherit the active server-side keepalive configuration.
    if server_keepalive_enabled:
        effective_ka = configure_server_tcp_keepalives(
            env.direct_db_url,
            idle_s=SERVER_KA_ON_IDLE_S,
            interval_s=SERVER_KA_ON_INTERVAL_S,
            count=SERVER_KA_ON_COUNT,
            user_timeout_ms=SERVER_KA_ON_USER_TIMEOUT_MS,
        )
    else:
        effective_ka = reset_server_tcp_keepalives(env.direct_db_url)
    ka_config_proven = _keepalive_settings_match(
        effective_ka,
        enabled=server_keepalive_enabled,
    )

    worker_id, advisory_pids_before = await _start_direct_worker_ready(
        env,
        prior_worker_expectation=ExitExpectation.FAIL_CLOSED,
    )
    advisory_lock_held_before = len(advisory_pids_before) >= 1

    regain_bound_s = env.timing.liveness_regain_bound_s
    owner_gone_span_s = env.timing.owner_gone_span_s
    liveness_path_reachable = env.timing.liveness_fail_closed_isolated
    attempt1_max_s = max(ATTEMPT1_MIN_S, env.timing.running_stale_s + ATTEMPT1_MARGIN_S)

    sent = await fault_l7_blackhole.send_async(
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    try:
        initial_ticks = await asyncio.to_thread(
            env.wait_jsonl_count,
            run_id,
            'ticks_attempt_1.jsonl',
            min_count=INITIAL_TICKS_MIN,
            timeout_s=INITIAL_TICKS_TIMEOUT_S,
        )
    except TimeoutError as exc:
        raise _PreFaultTickTimeout(f'{case_id}: {exc}') from exc
    child_pid = int(initial_ticks[0]['pid'])
    await env.start_reaper_ready()

    child_kill_upper_bound_s = (
        min(regain_bound_s, env.timing.fail_closed_window_s) + CHILD_KILL_UPPER_MARGIN_S
    )
    worker_exit_upper_bound_s = (
        regain_bound_s + WORKER_EXIT_MARGIN_DEFAULT_S
        if liveness_path_reachable
        else min(regain_bound_s, env.timing.fail_closed_window_s) + WORKER_EXIT_MARGIN_FAST_S
    )

    off_lower_s = max(
        1.0,
        env.timing.running_stale_s - env.timing.runner_heartbeat_s - RECOVERY_FLOOR_SLACK_S,
    )
    off_upper_s = (
        env.timing.running_stale_s
        + env.timing.check_interval_s
        + RECOVERY_RETRY_AND_SETTLE_SLACK_S
    )
    if server_keepalive_enabled and expect_keepalive_on_faster_recovery:
        recovery_lower_bound_s = REAPER_OWNER_GONE_SPAN_S
        recovery_upper_bound_s = (
            SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S
            + REAPER_OWNER_GONE_SPAN_S
            + 2.0 * env.timing.check_interval_s
            + RECOVERY_RETRY_AND_SETTLE_SLACK_S
        )
    else:
        recovery_lower_bound_s = off_lower_s
        recovery_upper_bound_s = off_upper_s

    recovery_wait_s = max(
        RECOVERY_WAIT_MIN_S,
        env.timing.running_stale_s
        + max(owner_gone_span_s, REAPER_OWNER_GONE_SPAN_S)
        + env.timing.check_interval_s
        + env.timing.crashed_worker_recovery_grace_s
        + RECOVERY_RETRY_AND_SETTLE_SLACK_S,
    )

    net_id = env.docker.find_network('fault_net')
    connected_before = env.docker.is_connected_to_network(DIRECT_WORKER_SERVICE, net_id)

    t_fault_wall = time.time()
    t_fault = time.monotonic()
    env.docker.disconnect_network(DIRECT_WORKER_SERVICE, network='fault_net')
    connected_after = env.docker.is_connected_to_network(DIRECT_WORKER_SERVICE, net_id)
    network_disconnected_proven = connected_before and not connected_after
    env.mark_fault_injected(f'L44 {case_id} docker network disconnect {DIRECT_WORKER_SERVICE}')

    worker_exited_during_fault = False
    time_to_worker_exit_s: float | None = None
    worker_state_during_fault = env.docker.inspect(DIRECT_WORKER_SERVICE)
    child_state_during_fault: str | None = None
    server_lock_released_before_recovery = False
    server_lock_release_s: float | None = None
    stop_monitor = asyncio.Event()

    async def _monitor_disconnect_state() -> None:
        nonlocal worker_exited_during_fault
        nonlocal time_to_worker_exit_s
        nonlocal worker_state_during_fault
        nonlocal child_state_during_fault
        nonlocal server_lock_released_before_recovery
        nonlocal server_lock_release_s

        while not stop_monitor.is_set():
            if not server_lock_released_before_recovery:
                live_locks = await asyncio.to_thread(
                    list_advisory_lock_backend_pids,
                    env.direct_db_url,
                    application_name=DIRECT_WORKER_SESSION_APP,
                )
                if not (live_locks & advisory_pids_before):
                    server_lock_released_before_recovery = True
                    server_lock_release_s = round(time.monotonic() - t_fault, 2)

            if not worker_exited_during_fault:
                state = await asyncio.to_thread(env.docker.inspect, DIRECT_WORKER_SERVICE)
                worker_state_during_fault = state
                if not state.running:
                    worker_exited_during_fault = True
                    time_to_worker_exit_s = round(time.monotonic() - t_fault, 2)
                else:
                    child_state_during_fault = await asyncio.to_thread(
                        env.docker.proc_state,
                        DIRECT_WORKER_SERVICE,
                        child_pid,
                    )
            await asyncio.sleep(MONITOR_POLL_S)

    monitor_task = asyncio.create_task(_monitor_disconnect_state())
    cleanup_errors: list[str] = []
    try:
        _, detail = await wait_task_handle_detail(
            instance.app,
            handle,
            timeout_s=recovery_wait_s,
        )
        t_recovered = time.monotonic()

        # Final lock & worker snapshot strictly at recovery completion while still disconnected.
        if not server_lock_released_before_recovery:
            live_locks_at_rec = await asyncio.to_thread(
                list_advisory_lock_backend_pids,
                env.direct_db_url,
                application_name=DIRECT_WORKER_SESSION_APP,
            )
            if not (live_locks_at_rec & advisory_pids_before):
                server_lock_released_before_recovery = True
                server_lock_release_s = round(t_recovered - t_fault, 2)

        if not worker_exited_during_fault:
            worker_state_during_fault = env.docker.inspect(DIRECT_WORKER_SERVICE)
            if not worker_state_during_fault.running:
                worker_exited_during_fault = True
                time_to_worker_exit_s = round(t_recovered - t_fault, 2)
            else:
                child_state_during_fault = env.docker.proc_state(DIRECT_WORKER_SERVICE, child_pid)

        reaper_running_after_fault = env.docker.inspect('reaper').running
    finally:
        stop_monitor.set()
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
            pass

        if worker_exited_during_fault:
            env.record_worker_exit(
                DIRECT_WORKER_SERVICE,
                worker_state_during_fault,
                expectation=ExitExpectation.FAIL_CLOSED,
            )

        try:
            env.docker.ensure_connected_to_network(DIRECT_WORKER_SERVICE, network='fault_net')
        except Exception as exc:
            cleanup_errors.append(f'reconnect {DIRECT_WORKER_SERVICE}: {exc}')
        try:
            env.stop_service_recorded(
                DIRECT_WORKER_SERVICE,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.FAIL_CLOSED,
            )
        except Exception as exc:
            cleanup_errors.append(f'stop {DIRECT_WORKER_SERVICE}: {exc}')
        try:
            terminate_app_backends(
                env.direct_db_url,
                application_names=(DIRECT_WORKER_APP, DIRECT_WORKER_SESSION_APP),
            )
        except Exception as exc:
            cleanup_errors.append(f'terminate stale {DIRECT_WORKER_SERVICE} backends: {exc}')

    if cleanup_errors:
        raise L44CleanupError('; '.join(cleanup_errors))

    await asyncio.sleep(POST_FAULT_SETTLE_S)
    ticks_1 = env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    ticks_2 = env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')
    attempt1_finished_marker = env.read_marker_if_exists(run_id, 'attempt_1_finished.json')
    last_tick_1 = max((float(t['ts_wall']) for t in ticks_1), default=0.0)
    first_tick_2 = min((float(t['ts_wall']) for t in ticks_2), default=0.0)
    child_stopped_after_fault_s = (
        round(last_tick_1 - t_fault_wall, 2) if ticks_1 else None
    )
    attempt_gap_s = round(first_tick_2 - last_tick_1, 3) if (ticks_1 and ticks_2) else None
    zero_overlap = attempt_gap_s is not None and attempt_gap_s > 0.0
    child_process_gone_during_fault = (
        worker_exited_during_fault or child_state_during_fault in (None, 'Z')
    )

    ext = fetch_external_write_summary(env.direct_db_url, task_id)
    fenced_commits = tuple(int(c['attempt']) for c in ext['committed'])
    attempt_nums = tuple(a.attempt for a in detail.attempts)
    time_to_recovery_s = round(t_recovered - t_fault, 2)
    exit_code_final = (
        worker_state_during_fault.exit_code if worker_exited_during_fault else None
    )

    metrics: dict[str, Any] = {
        'case_id': case_id,
        'server_keepalive_enabled': server_keepalive_enabled,
        'effective_server_tcp_keepalives': {
            'idle_s': effective_ka.idle_s,
            'interval_s': effective_ka.interval_s,
            'count': effective_ka.count,
            'user_timeout_ms': effective_ka.user_timeout_ms,
        },
        'server_keepalive_config_proven': ka_config_proven,
        'worker_id': worker_id,
        'advisory_lock_pids_before': sorted(advisory_pids_before),
        'advisory_lock_held_before_cut': advisory_lock_held_before,
        'network_disconnected_proven': network_disconnected_proven,
        'task_id': task_id,
        'child_pid': child_pid,
        'liveness_path_reachable': liveness_path_reachable,
        'child_state_during_fault': child_state_during_fault,
        'child_process_gone_during_fault': child_process_gone_during_fault,
        'attempt1_finished_normally': attempt1_finished_marker is not None,
        'child_stopped_after_fault_s': child_stopped_after_fault_s,
        'child_kill_upper_bound_s': child_kill_upper_bound_s,
        'worker_exited_during_fault': worker_exited_during_fault,
        'time_to_worker_exit_s': time_to_worker_exit_s,
        'worker_exit_upper_bound_s': worker_exit_upper_bound_s,
        'worker_exit_code': exit_code_final,
        'server_lock_released_before_recovery': server_lock_released_before_recovery,
        'server_lock_release_s': server_lock_release_s,
        'server_lock_release_bound_s': SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S,
        'reaper_running_after_fault': reaper_running_after_fault,
        'time_to_recovery_s': time_to_recovery_s,
        'recovery_lower_bound_s': recovery_lower_bound_s,
        'recovery_upper_bound_s': recovery_upper_bound_s,
        'status': detail.task_row.status,
        'attempts': list(attempt_nums),
        'ticks_1_count': len(ticks_1),
        'ticks_2_count': len(ticks_2),
        'attempt_gap_s': attempt_gap_s,
        'zero_overlap': zero_overlap,
        'fenced_commits': list(fenced_commits),
    }
    obs = L44SubcaseObservation(
        case_id=case_id,
        server_keepalive_enabled=server_keepalive_enabled,
        network_disconnected_proven=network_disconnected_proven,
        server_keepalive_config_proven=ka_config_proven,
        advisory_lock_held_before_cut=advisory_lock_held_before,
        liveness_path_reachable=liveness_path_reachable,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=exit_code_final,
        time_to_worker_exit_s=time_to_worker_exit_s,
        worker_exit_upper_bound_s=worker_exit_upper_bound_s,
        child_process_gone_during_fault=child_process_gone_during_fault,
        attempt1_finished_normally=attempt1_finished_marker is not None,
        child_stopped_after_fault_s=child_stopped_after_fault_s,
        child_kill_upper_bound_s=child_kill_upper_bound_s,
        reaper_running_after_fault=reaper_running_after_fault,
        recovered_status=detail.task_row.status,
        attempts=attempt_nums,
        zero_overlap=zero_overlap,
        fenced_commits=fenced_commits,
        server_lock_released_before_recovery=server_lock_released_before_recovery,
        server_lock_release_s=server_lock_release_s,
        server_lock_release_bound_s=SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S,
        time_to_recovery_s=time_to_recovery_s,
        recovery_lower_bound_s=recovery_lower_bound_s,
        recovery_upper_bound_s=recovery_upper_bound_s,
    )
    return metrics, obs, task_id


@pytest.mark.fault_row('L44')
@pytest.mark.asyncio(loop_scope='session')
async def test_l44_worker_network_disconnect(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    cases: list[dict[str, Any]] = []
    sub_obs: list[L44SubcaseObservation] = []
    expected_task_ids: list[str] = []

    expect_keepalive_on_faster_recovery = (
        fault_env.timing.running_stale_s
        > REAPER_OWNER_GONE_SPAN_S + SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S
    )
    fault_label = (
        'docker network disconnect of direct-connected worker '
        '(server keepalive off and on)'
    )
    invariant = (
        'Disconnected worker kills held child and exits fail-closed within bound '
        'with zero overlap; without server keepalive, advisory lock stays held and '
        'reaper falls back to running_stale_threshold_ms; with server keepalive on, '
        'PostgreSQL drops the dead session and releases the advisory lock within bound'
    )
    precondition = (
        f'worker-direct connects directly to postgres:5432; profile={fault_env.timing.name} '
        f'(running_stale={fault_env.timing.running_stale_s:g}s, '
        f'reaper_owner_gone_span={REAPER_OWNER_GONE_SPAN_S:g}s); '
        'website/src/content/docs/workers/heartbeats-recovery.md:235'
    )

    if not fault_env.docker.has_service(DIRECT_WORKER_SERVICE):
        fault_env.record_not_exercised(
            row='L44',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition,
            reason=f'Container service {DIRECT_WORKER_SERVICE!r} was not created in Compose stack',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name},
        )
        return

    try:
        for case_id, ka_enabled in (
            ('server_keepalive_off', False),
            ('server_keepalive_on', True),
        ):
            m, o, tid = await _run_l44_subcase(
                fault_env,
                case_id=case_id,
                server_keepalive_enabled=ka_enabled,
                expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
            )
            cases.append(m)
            sub_obs.append(o)
            expected_task_ids.append(tid)
    except _PreFaultTickTimeout as exc:
        fault_env.record_not_exercised(
            row='L44',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition,
            reason=f'Pre-fault initial tick wait timed out: {exc}',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name, 'cases': cases},
        )
        return
    finally:
        reset_server_tcp_keepalives(fault_env.direct_db_url)

    decision = decide_l44_verdict(
        L44Observation(
            subcases=tuple(sub_obs),
            expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
        ),
    )

    summary_parts = [
        (
            f"{c['case_id']}: exit={c['worker_exit_code']}@{c['time_to_worker_exit_s']}s, "
            f"child_stop=+{c['child_stopped_after_fault_s']}s, "
            f"lock_released={c['server_lock_released_before_recovery']}"
            f"{'@' + str(c['server_lock_release_s']) + 's' if c['server_lock_release_s'] is not None else ''}, "
            f"recovery={c['time_to_recovery_s']}s, "
            f"status={c['status']}, gap={c['attempt_gap_s']}s"
        )
        for c in cases
    ]

    record = RowRecord(
        row='L44',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'expect_keepalive_on_faster_recovery': expect_keepalive_on_faster_recovery,
            'reaper_owner_gone_span_s': REAPER_OWNER_GONE_SPAN_S,
            'cases': cases,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.FAIL_CLOSED,
    )


@pytest.mark.fault_row('L44-socket')
@pytest.mark.asyncio(loop_scope='session')
async def test_l44_silent_socket_detection(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = 'docker network disconnect of direct-connected Python Horsies client'
    invariant = (
        'Default tcp_user_timeout (30000 ms) fails an active write on a silently dead '
        'direct socket in ~30 s and default tcp_keepalives (30s/10s/3) + tcp_user_timeout '
        'drop an idle dead socket in ~40 s'
    )
    precondition = (
        'Linux client-direct container connected directly to postgres:5432 with default '
        'PostgresConfig tcp_keepalives and tcp_user_timeout; server keepalives off'
    )

    if not fault_env.docker.has_service(DIRECT_CLIENT_SERVICE):
        fault_env.record_not_exercised(
            row='L44-socket',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition,
            reason=f'Container service {DIRECT_CLIENT_SERVICE!r} was not created in Compose stack',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name},
        )
        return

    fault_env.clear_fault_injected()
    run_id = fault_env.new_run_id('l44_socket')
    run_dir = fault_env.shared_dir / run_id

    # Keep server-side keepalives OFF so detection comes strictly from client socket settings.
    effective_ka = reset_server_tcp_keepalives(fault_env.direct_db_url)
    fault_env.docker.ensure_connected_to_network(DIRECT_CLIENT_SERVICE, network='fault_net')
    terminate_app_backends(
        fault_env.direct_db_url,
        application_names=(IDLE_APP_NAME, WRITE_APP_NAME),
    )
    fault_env.docker.ensure_running_fresh(DIRECT_CLIENT_SERVICE)

    probe_cmd = [
        '/opt/venv/bin/python',
        '-m',
        'faults.tier1.harness.silent_socket_probe',
        '--run-dir',
        str(run_dir),
        '--db-url',
        fault_env.direct_db_url,
        '--gate-timeout-s',
        str(SOCKET_PROBE_GATE_TIMEOUT_S),
        '--detect-timeout-s',
        str(SOCKET_PROBE_DETECT_TIMEOUT_S),
    ]
    probe_task = asyncio.create_task(
        asyncio.to_thread(
            fault_env.docker.exec_run_split,
            DIRECT_CLIENT_SERVICE,
            probe_cmd,
            timeout=SOCKET_PROBE_EXEC_TIMEOUT_S,
        ),
    )

    cleanup_errors: list[str] = []
    try:
        ready = await asyncio.to_thread(
            fault_env.wait_marker,
            run_id,
            'ready.json',
            timeout_s=SOCKET_PROBE_READY_TIMEOUT_S,
        )
        idle_pids = list_app_backend_pids(
            fault_env.direct_db_url,
            application_name=IDLE_APP_NAME,
        )
        write_pids = list_app_backend_pids(
            fault_env.direct_db_url,
            application_name=WRITE_APP_NAME,
        )
        backends_connected_before_cut = bool(idle_pids) and bool(write_pids)

        net_id = fault_env.docker.find_network('fault_net')
        connected_before = fault_env.docker.is_connected_to_network(DIRECT_CLIENT_SERVICE, net_id)
        fault_env.docker.disconnect_network(DIRECT_CLIENT_SERVICE, network='fault_net')
        connected_after = fault_env.docker.is_connected_to_network(DIRECT_CLIENT_SERVICE, net_id)
        network_disconnected_proven = connected_before and not connected_after
        fault_env.mark_fault_injected(
            f'L44-socket docker network disconnect {DIRECT_CLIENT_SERVICE}',
        )

        fault_env.write_gate(run_id, 'cut_go')
        rc, stdout, stderr = await probe_task
        if rc != 0:
            raise RuntimeError(
                f'silent_socket_probe exited {rc}: stdout={stdout[:400]!r} stderr={stderr[:400]!r}',
            )
        result = fault_env.read_marker_if_exists(run_id, 'result.json')
        if result is None:
            raise RuntimeError('silent_socket_probe exited 0 without writing result.json')
    finally:
        if not probe_task.done():
            probe_task.cancel()
            try:
                await probe_task
            except asyncio.CancelledError:
                pass
        try:
            fault_env.docker.ensure_connected_to_network(
                DIRECT_CLIENT_SERVICE,
                network='fault_net',
            )
        except Exception as exc:
            cleanup_errors.append(f'reconnect {DIRECT_CLIENT_SERVICE}: {exc}')
        try:
            fault_env.docker.ensure_stopped(DIRECT_CLIENT_SERVICE)
        except Exception as exc:
            cleanup_errors.append(f'stop {DIRECT_CLIENT_SERVICE}: {exc}')
        try:
            terminate_app_backends(
                fault_env.direct_db_url,
                application_names=(IDLE_APP_NAME, WRITE_APP_NAME),
            )
        except Exception as exc:
            cleanup_errors.append(f'terminate client-direct backends: {exc}')

    if cleanup_errors:
        raise L44CleanupError('; '.join(cleanup_errors))

    established_before = int(ready.get('established_sockets_before_cut', 0))
    write_detect_s = (
        float(result['write_detect_s']) if result.get('write_detect_s') is not None else None
    )
    idle_last_pkt_s = (
        float(result['idle_detect_since_last_pkt_s'])
        if result.get('idle_detect_since_last_pkt_s') is not None
        else None
    )
    idle_cut_s = (
        float(result['idle_detect_since_cut_s'])
        if result.get('idle_detect_since_cut_s') is not None
        else None
    )
    active_write_failed = bool(result.get('active_write_failed', False))
    raw_retryable = result.get('active_write_retryable')
    active_write_retryable = bool(raw_retryable) if raw_retryable is not None else None
    idle_socket_dropped = bool(result.get('idle_socket_dropped', False))

    obs = L44SocketObservation(
        network_disconnected_proven=network_disconnected_proven,
        backends_connected_before_cut=backends_connected_before_cut,
        established_sockets_before_cut=established_before,
        active_write_failed=active_write_failed,
        active_write_retryable=active_write_retryable,
        write_detect_s=write_detect_s,
        write_min_s=CLIENT_WRITE_DETECT_MIN_S,
        write_max_s=CLIENT_WRITE_DETECT_MAX_S,
        idle_socket_dropped=idle_socket_dropped,
        idle_detect_since_last_pkt_s=idle_last_pkt_s,
        idle_detect_since_cut_s=idle_cut_s,
        idle_min_s=CLIENT_IDLE_DETECT_MIN_S,
        idle_max_s=CLIENT_IDLE_DETECT_MAX_S,
    )
    decision = decide_l44_socket_verdict(obs)

    record = RowRecord(
        row='L44-socket',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'active_write_failed={active_write_failed} (retryable={active_write_retryable}) '
            f'in {write_detect_s}s [{CLIENT_WRITE_DETECT_MIN_S:g}-{CLIENT_WRITE_DETECT_MAX_S:g}s]; '
            f'idle_dropped={idle_socket_dropped} in {idle_last_pkt_s}s since last pkt '
            f'({idle_cut_s}s since cut) [{CLIENT_IDLE_DETECT_MIN_S:g}-{CLIENT_IDLE_DETECT_MAX_S:g}s]'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'effective_server_tcp_keepalives': {
                'idle_s': effective_ka.idle_s,
                'interval_s': effective_ka.interval_s,
                'count': effective_ka.count,
                'user_timeout_ms': effective_ka.user_timeout_ms,
            },
            'network_disconnected_proven': network_disconnected_proven,
            'backends_connected_before_cut': backends_connected_before_cut,
            'ready': ready,
            'result': result,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=(),
    )
