"""Fault Rows L44-net-cut, L44-silent-peer, and L44-socket: Direct network disconnect.

Row ``L44-net-cut`` (cell ``no-overlapping-attempts/net-cut``) and row
``L44-silent-peer`` (cell ``crash-detected/silent-peer``):
- Run a direct-connected worker (``worker-direct`` -> ``postgres:5432``, no
  Toxiproxy) executing an ``ISOLATED`` task (``fault_l7_blackhole``) across two
  back-to-back server-side TCP keepalive configurations:
  1. ``server_keepalive_off``: PostgreSQL server defaults
     (``tcp_keepalives_idle >= DEFAULT_OS_TCP_KEEPALIVE_MIN_IDLE_MS``,
     ``tcp_user_timeout = 0``). The worker keeps its own default client socket
     settings (``DEFAULT_KEEPALIVE_IDLE_SECONDS`` /
     ``DEFAULT_KEEPALIVE_INTERVAL_SECONDS`` / ``DEFAULT_KEEPALIVE_PROBES``,
     ``DEFAULT_TCP_USER_TIMEOUT_MS``), so "keepalive off" applies strictly to
     the PostgreSQL server side; worker fail-closed exit in OFF is driven by
     client-side timeouts and runner heartbeats. On the server side, the dead
     session and advisory liveness lock stay held past recovery, so the reaper
     falls back to ``running_stale_threshold_ms`` (exact documented window
     ``[running_stale_s - runner_heartbeat_s, running_stale_s + check_interval_s]``,
     ``website/src/content/docs/workers/heartbeats-recovery.md#recovery-time-after-a-worker-stops``).
  2. ``server_keepalive_on``: PostgreSQL server keepalives configured via
     ``ALTER SYSTEM`` + ``pg_reload_conf()`` (``SERVER_KA_ON_IDLE_S``,
     ``SERVER_KA_ON_INTERVAL_S``, ``SERVER_KA_ON_COUNT``,
     ``SERVER_KA_ON_USER_TIMEOUT_MS``). PostgreSQL tears down the dead worker
     session and releases the advisory liveness lock within the derived bound
     ``SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S``; when ``running_stale_s`` exceeds
     ``REAPER_OWNER_GONE_SPAN_S + SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S``
     (``default-bounds``), this triggers earlier owner-gone recovery than OFF.
- ``L44-net-cut`` evaluates strictly no-overlap and fail-closed safety: real
  ``/proc/<pid>/status`` (and container PID-namespace exit) observation of the
  held child stopping while the worker is still disconnected, at least
  ``STOP_BEFORE_START_MIN_MARGIN_S`` before ``detail.attempts[1].started_at``,
  fail-closed worker exit within bound, and a single fenced commit.
- ``L44-silent-peer`` evaluates strictly server-side detection and recovery
  timing: advisory-lock retention (OFF) vs release (ON), recovery time
  (``detail.attempts[0].finished_at - t_fault_db_s``) against the documented
  window (with separate named operational slack -> ``AMBER`` +
  ``L44_DOC_LIMIT_REF``), and ON < OFF ordering when the timing profile permits
  it (``INCONCLUSIVE`` on ``fast`` when ON < OFF cannot be exercised, unless a
  real recovery or window failure occurs -> ``RED``).

Row ``L44-socket`` (cell ``connection-bounds/silent-socket``):
- Runs two direct-connected ``Horsies`` clients inside ``client-direct`` with
  default ``PostgresConfig`` socket settings (server keepalives OFF),
  disconnects ``client-direct`` from ``fault_net``, and proves active-write
  failure within ``[CLIENT_WRITE_DETECT_MIN_S, CLIENT_WRITE_DETECT_MAX_S]``
  (derived from ``DEFAULT_TCP_USER_TIMEOUT_MS``) and idle-socket drop within
  ``[CLIENT_IDLE_DETECT_MIN_S, CLIENT_IDLE_DETECT_MAX_S]`` (derived from
  ``DEFAULT_KEEPALIVE_IDLE_SECONDS``, ``DEFAULT_KEEPALIVE_INTERVAL_SECONDS``,
  ``DEFAULT_KEEPALIVE_PROBES``, and ``DEFAULT_TCP_USER_TIMEOUT_MS``).

Clocks and observables:
- All verdict decisions use public/external observables only (zero log
  inspection and zero tick-file timestamps in verdicts): Docker network
  membership, PostgreSQL ``SHOW`` TCP GUCs, ``PostgresConfig.tcp_connect_args``,
  ``pg_locks`` / ``pg_stat_activity``, ``/proc/<pid>/status``, ``/proc/net/tcp``,
  container exit codes, public ``TaskHandle`` / ``horsies.monitoring`` APIs, and
  the external fenced store.
- Every timestamp subtraction compares strictly like clocks:
  - ``stop_to_attempt2_start_s`` and ``time_to_recovery_s`` subtract PostgreSQL
    server clock timestamps (``clock_timestamp()`` vs
    ``horsies_task_attempts.started_at`` / ``finished_at``).
  - ``child_stopped_after_fault_s``, ``time_to_worker_exit_s``,
    ``server_lock_release_s``, and client socket detection durations subtract
    monotonic timestamps from one Linux process (``time.monotonic()``).
  - All containers and the harness runner share a single Linux host kernel clock
    (valid on native Linux runners, not across an unsynchronized VM boundary).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any, Final

import pytest

from horsies import is_ok
from horsies.core.defaults import DEFAULT_POOL_RECYCLE_S, DEFAULT_TCP_USER_TIMEOUT_MS
from horsies.core.models.broker import (
    DEFAULT_KEEPALIVE_IDLE_SECONDS,
    DEFAULT_KEEPALIVE_INTERVAL_SECONDS,
    DEFAULT_KEEPALIVE_PROBES,
)

from faults.tier1.app import instance
from faults.tier1.app.config import REAPER_OWNER_GONE_SPAN_S
from faults.tier1.app.instance import fault_l7_blackhole
from faults.tier1.harness.db import (
    DEFAULT_OS_TCP_KEEPALIVE_MIN_IDLE_MS,
    ServerKeepaliveResetError,
    ServerTcpKeepaliveSettings,
    configure_server_tcp_keepalives,
    fetch_external_write_summary,
    fetch_pg_clock_epoch,
    list_advisory_lock_backend_pids,
    list_app_backend_pids,
    reset_server_tcp_keepalives,
    terminate_app_backends,
    terminate_app_backends_and_wait,
    wait_postgres,
)
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail, wait_worker_state_published
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.silent_socket_probe import (
    DEFAULT_TCP_USER_TIMEOUT_S,
    EXPECTED_IDLE_DETECT_S,
    IDLE_APP_NAME,
    PROBE_WRITE_POOL_TIMEOUT_S,
    WRITE_APP_NAME,
)
from faults.tier1.harness.verdicts import (
    L44_HARNESS_KILL_EXIT_CODE,
    L44Observation,
    L44SocketObservation,
    L44SubcaseObservation,
    decide_l44_net_cut_verdict,
    decide_l44_silent_peer_verdict,
    decide_l44_socket_verdict,
)
from faults.tier1.tests.conftest import (
    DEFAULT_HEALTHCHECK_TIMEOUT_S,
    DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    POSTGRES_READY_TIMEOUT_S,
    READY_CLOCK_SKEW_S,
    FaultEnv,
)

logger = logging.getLogger(__name__)

DIRECT_WORKER_SERVICE: Final = 'worker-direct'
DIRECT_WORKER_APP: Final = 'fault_worker_direct'
DIRECT_WORKER_SESSION_APP: Final = 'fault_worker_direct_session'
DIRECT_CLIENT_SERVICE: Final = 'client-direct'

# Server keepalive settings applied during the server_keepalive_on subcase.
SERVER_KA_ON_IDLE_S: Final = 5
SERVER_KA_ON_INTERVAL_S: Final = 2
SERVER_KA_ON_COUNT: Final = 3
SERVER_KA_ON_USER_TIMEOUT_MS: Final = 10_000
SERVER_KA_ON_RELEASE_SLACK_S: Final = 10.0
# Derived from SERVER_KA_ON_* (max of keepalive probe span vs tcp_user_timeout) + slack.
SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S: Final = (
    max(
        float(SERVER_KA_ON_IDLE_S + SERVER_KA_ON_INTERVAL_S * SERVER_KA_ON_COUNT),
        SERVER_KA_ON_USER_TIMEOUT_MS / 1_000.0,
    )
    + SERVER_KA_ON_RELEASE_SLACK_S
)
SERVER_KA_OFF_MIN_OS_IDLE_MS: Final = DEFAULT_OS_TCP_KEEPALIVE_MIN_IDLE_MS

# Timing constants for L44 worker disconnect.
ATTEMPT1_MIN_S: Final = 120.0
ATTEMPT1_MARGIN_S: Final = 60.0
INITIAL_TICKS_MIN: Final = 3
INITIAL_TICKS_TIMEOUT_S: Final = 30.0
CHILD_KILL_UPPER_MARGIN_S: Final = 15.0
WORKER_EXIT_MARGIN_FAST_S: Final = 20.0
WORKER_EXIT_MARGIN_DEFAULT_S: Final = 30.0
STOP_BEFORE_START_MIN_MARGIN_S: Final = 0.5
RECOVERY_WINDOW_SLACK_LOWER_S: Final = 5.0
RECOVERY_WINDOW_SLACK_UPPER_S: Final = 10.0
RECOVERY_WAIT_SETTLE_MARGIN_S: Final = 25.0
RECOVERY_WAIT_MIN_S: Final = 110.0
MONITOR_POLL_S: Final = 0.25
POST_FAULT_SETTLE_S: Final = 0.5
WORKER_STATE_READY_MIN_S: Final = 20.0
WORKER_STATE_READY_MARGIN_S: Final = 15.0

# Derived client-side socket detection bounds from product constants in silent_socket_probe.
# Active write: DEFAULT_TCP_USER_TIMEOUT_S (30 s) +/- named slacks.
CLIENT_WRITE_LOWER_SLACK_S: Final = 5.0
CLIENT_WRITE_UPPER_SLACK_S: Final = 6.0
CLIENT_WRITE_DETECT_MIN_S: Final = DEFAULT_TCP_USER_TIMEOUT_S - CLIENT_WRITE_LOWER_SLACK_S
CLIENT_WRITE_DETECT_MAX_S: Final = DEFAULT_TCP_USER_TIMEOUT_S + CLIENT_WRITE_UPPER_SLACK_S

# Idle socket: first keepalive probe fires at DEFAULT_KEEPALIVE_IDLE_SECONDS (30 s);
# drop occurs at EXPECTED_IDLE_DETECT_S (40 s, capped by TCP_USER_TIMEOUT).
# Floor sits just below the first keepalive probe so an early drop is INCONCLUSIVE.
CLIENT_IDLE_FLOOR_MARGIN_S: Final = 2.0
CLIENT_IDLE_UPPER_SLACK_S: Final = 6.0
CLIENT_IDLE_DETECT_MIN_S: Final = float(DEFAULT_KEEPALIVE_IDLE_SECONDS) - CLIENT_IDLE_FLOOR_MARGIN_S
CLIENT_IDLE_DETECT_MAX_S: Final = EXPECTED_IDLE_DETECT_S + CLIENT_IDLE_UPPER_SLACK_S

SOCKET_PROBE_READY_TIMEOUT_S: Final = 30.0
SOCKET_PROBE_GATE_TIMEOUT_S: Final = 45.0
SOCKET_PROBE_DETECT_TIMEOUT_S: Final = 60.0
SOCKET_PROBE_EXEC_TIMEOUT_S: Final = 110.0

# Guard invariants: caller_work statement deadline exceeds write upper bound so
# it cannot preempt TCP_USER_TIMEOUT, probe wait exceeds both derived upper
# bounds, and pool recycle cannot close the idle socket during observation.
assert PROBE_WRITE_POOL_TIMEOUT_S > CLIENT_WRITE_DETECT_MAX_S
assert SOCKET_PROBE_DETECT_TIMEOUT_S > PROBE_WRITE_POOL_TIMEOUT_S
assert SOCKET_PROBE_DETECT_TIMEOUT_S > CLIENT_IDLE_DETECT_MAX_S
assert DEFAULT_POOL_RECYCLE_S > SOCKET_PROBE_DETECT_TIMEOUT_S


class L44CleanupError(RuntimeError):
    """Raised after verdict recording when post-test network/DB cleanup verification fails."""


def _keepalive_settings_match(
    settings: ServerTcpKeepaliveSettings,
    *,
    enabled: bool,
) -> bool:
    """Verify server-side PostgreSQL TCP keepalive read-back in milliseconds. Pure."""
    if enabled:
        return (
            settings.idle_ms == float(SERVER_KA_ON_IDLE_S * 1_000)
            and settings.interval_ms == float(SERVER_KA_ON_INTERVAL_S * 1_000)
            and settings.count == SERVER_KA_ON_COUNT
            and settings.user_timeout_ms == float(SERVER_KA_ON_USER_TIMEOUT_MS)
        )
    return (
        settings.idle_ms >= SERVER_KA_OFF_MIN_OS_IDLE_MS
        and settings.user_timeout_ms == 0.0
    )


def _client_tcp_connect_args_match_defaults(args: Mapping[str, Any] | None) -> bool:
    """Verify client ``PostgresConfig.tcp_connect_args()`` matches product defaults. Pure."""
    if not isinstance(args, Mapping):
        return False
    return (
        args.get('keepalives') == 1
        and args.get('keepalives_idle') == DEFAULT_KEEPALIVE_IDLE_SECONDS
        and args.get('keepalives_interval') == DEFAULT_KEEPALIVE_INTERVAL_SECONDS
        and args.get('keepalives_count') == DEFAULT_KEEPALIVE_PROBES
        and args.get('tcp_user_timeout') == DEFAULT_TCP_USER_TIMEOUT_MS
    )


def _make_failed_subcase_obs(
    *,
    case_id: str,
    server_keepalive_enabled: bool,
    liveness_path_reachable: bool,
    child_kill_upper_bound_s: float,
    worker_exit_upper_bound_s: float,
    doc_recovery_lower_bound_s: float,
    doc_recovery_upper_bound_s: float,
    setup_failed: bool,
    network_disconnected_proven: bool = False,
    server_keepalive_config_proven: bool = False,
    client_tcp_config_proven: bool = False,
    advisory_lock_held_before_cut: bool = False,
) -> L44SubcaseObservation:
    """Build a structured observation when a subcase fails setup or pre-fault readiness."""
    return L44SubcaseObservation(
        case_id=case_id,
        server_keepalive_enabled=server_keepalive_enabled,
        network_disconnected_proven=network_disconnected_proven,
        server_keepalive_config_proven=server_keepalive_config_proven,
        client_tcp_config_proven=client_tcp_config_proven,
        advisory_lock_held_before_cut=advisory_lock_held_before_cut,
        liveness_path_reachable=liveness_path_reachable,
        worker_exited_during_fault=False,
        worker_exit_code=None,
        time_to_worker_exit_s=None,
        worker_exit_upper_bound_s=worker_exit_upper_bound_s,
        child_state_during_fault=ChildProcState.NOT_SAMPLED,
        child_gone_before_reconnect=False,
        child_gone_db_s=None,
        attempt2_start_db_s=None,
        stop_before_start_min_margin_s=STOP_BEFORE_START_MIN_MARGIN_S,
        attempt1_recovered_as_crashed=False,
        child_stopped_after_fault_s=None,
        child_kill_upper_bound_s=child_kill_upper_bound_s,
        reaper_running_after_fault=False,
        recovered=False,
        recovered_status=None,
        attempts=(),
        fenced_commits=(),
        server_lock_released_before_recovery=False,
        server_lock_release_s=None,
        server_lock_release_bound_s=SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S,
        time_to_recovery_s=None,
        doc_recovery_lower_bound_s=doc_recovery_lower_bound_s,
        doc_recovery_upper_bound_s=doc_recovery_upper_bound_s,
        recovery_slack_lower_s=RECOVERY_WINDOW_SLACK_LOWER_S,
        recovery_slack_upper_s=RECOVERY_WINDOW_SLACK_UPPER_S,
        setup_failed=setup_failed,
    )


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


def _compute_l44_bounds(
    env: FaultEnv,
    *,
    server_keepalive_enabled: bool,
    expect_keepalive_on_faster_recovery: bool,
) -> tuple[float, float, float, float, float]:
    """Compute named bounds for one L44 subcase (child kill, exit, doc window, wait)."""
    regain_bound_s = env.timing.liveness_regain_bound_s
    owner_gone_span_s = env.timing.owner_gone_span_s
    liveness_path_reachable = env.timing.liveness_fail_closed_isolated

    child_kill_upper_bound_s = (
        min(regain_bound_s, env.timing.fail_closed_window_s) + CHILD_KILL_UPPER_MARGIN_S
    )
    worker_exit_upper_bound_s = (
        regain_bound_s + WORKER_EXIT_MARGIN_DEFAULT_S
        if liveness_path_reachable
        else min(regain_bound_s, env.timing.fail_closed_window_s) + WORKER_EXIT_MARGIN_FAST_S
    )

    # Exact documented stale-heartbeat window (heartbeats-recovery.md#recovery-time-after-a-worker-stops):
    # [running_stale_s - runner_heartbeat_s, running_stale_s + check_interval_s].
    off_doc_lower_s = max(
        1.0,
        env.timing.running_stale_s - env.timing.runner_heartbeat_s,
    )
    off_doc_upper_s = env.timing.running_stale_s + env.timing.check_interval_s
    if server_keepalive_enabled and expect_keepalive_on_faster_recovery:
        doc_recovery_lower_bound_s = REAPER_OWNER_GONE_SPAN_S
        doc_recovery_upper_bound_s = (
            SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S
            + REAPER_OWNER_GONE_SPAN_S
            + 2.0 * env.timing.check_interval_s
        )
    else:
        doc_recovery_lower_bound_s = off_doc_lower_s
        doc_recovery_upper_bound_s = off_doc_upper_s

    recovery_wait_s = max(
        RECOVERY_WAIT_MIN_S,
        env.timing.running_stale_s
        + max(owner_gone_span_s, REAPER_OWNER_GONE_SPAN_S)
        + env.timing.check_interval_s
        + env.timing.crashed_worker_recovery_grace_s
        + RECOVERY_WAIT_SETTLE_MARGIN_S,
    )
    return (
        child_kill_upper_bound_s,
        worker_exit_upper_bound_s,
        doc_recovery_lower_bound_s,
        doc_recovery_upper_bound_s,
        recovery_wait_s,
    )


async def _run_l44_subcase(
    env: FaultEnv,
    *,
    row_id: str,
    case_id: str,
    server_keepalive_enabled: bool,
    expect_keepalive_on_faster_recovery: bool,
) -> tuple[dict[str, Any], L44SubcaseObservation, str | None, list[str]]:
    """Run one direct-worker disconnect subcase, converting operational errors into observations."""
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l44_{case_id}')
    liveness_path_reachable = env.timing.liveness_fail_closed_isolated
    (
        child_kill_upper_bound_s,
        worker_exit_upper_bound_s,
        doc_recovery_lower_bound_s,
        doc_recovery_upper_bound_s,
        recovery_wait_s,
    ) = _compute_l44_bounds(
        env,
        server_keepalive_enabled=server_keepalive_enabled,
        expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
    )

    client_tcp_args = instance.app.config.database.tcp_connect_args()
    client_tcp_config_proven = _client_tcp_connect_args_match_defaults(client_tcp_args)

    # Pre-fault setup: configure server keepalives, boot worker-direct, send task, wait running.
    task_id: str | None = None
    try:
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

        attempt1_max_s = max(ATTEMPT1_MIN_S, env.timing.running_stale_s + ATTEMPT1_MARGIN_S)
        sent = await fault_l7_blackhole.send_async(
            run_id=run_id,
            attempt1_max_s=attempt1_max_s,
        )
        if not is_ok(sent):
            raise RuntimeError(f'fault_l7_blackhole.send_async failed: {sent}')
        handle = sent.ok_value
        task_id = str(handle.task_id)

        initial_ticks = await asyncio.to_thread(
            env.wait_jsonl_count,
            run_id,
            'ticks_attempt_1.jsonl',
            min_count=INITIAL_TICKS_MIN,
            timeout_s=INITIAL_TICKS_TIMEOUT_S,
        )
        child_pid = int(initial_ticks[0]['pid'])
        await env.start_reaper_ready()
        net_id, net_name = env.docker.find_network_info('fault_net')
        connected_before = env.docker.is_connected_to_network(
            DIRECT_WORKER_SERVICE,
            net_id,
            network_name=net_name,
        )
    except AssertionError:
        raise
    except Exception as exc:
        logger.error('%s %s setup failed: %s', row_id, case_id, exc)
        obs = _make_failed_subcase_obs(
            case_id=case_id,
            server_keepalive_enabled=server_keepalive_enabled,
            liveness_path_reachable=liveness_path_reachable,
            child_kill_upper_bound_s=child_kill_upper_bound_s,
            worker_exit_upper_bound_s=worker_exit_upper_bound_s,
            doc_recovery_lower_bound_s=doc_recovery_lower_bound_s,
            doc_recovery_upper_bound_s=doc_recovery_upper_bound_s,
            setup_failed=True,
            client_tcp_config_proven=client_tcp_config_proven,
        )
        metrics: dict[str, Any] = {
            'case_id': case_id,
            'server_keepalive_enabled': server_keepalive_enabled,
            'client_tcp_connect_args': client_tcp_args,
            'client_tcp_config_proven': client_tcp_config_proven,
            'task_id': task_id,
            'setup_failed': True,
            'setup_error': f'{type(exc).__name__}: {exc}',
        }
        return metrics, obs, task_id, []

    # Fault injection and observation: disconnect_network sits strictly inside try: so
    # finally: always reconnects, verifies reconnection, and cleans up backends.
    network_disconnected_proven = False
    worker_exited_during_fault = False
    time_to_worker_exit_s: float | None = None
    worker_state_during_fault = env.docker.inspect(DIRECT_WORKER_SERVICE)
    child_state_during_fault = ChildProcState.NOT_SAMPLED
    child_seen_running_during_fault = False
    child_gone_mono_s: float | None = None
    child_gone_db_s: float | None = None
    child_gone_before_reconnect = False
    server_lock_released_before_recovery = False
    server_lock_release_s: float | None = None
    reaper_running_after_fault = False
    recovered = False
    detail: Any = None
    recovery_error: str | None = None
    fault_phase_harness_error: str | None = None
    t_fault_mono = 0.0
    t_fault_db_s = 0.0

    stop_monitor = asyncio.Event()
    monitor_task: asyncio.Task[None] | None = None
    cleanup_errors: list[str] = []
    body_raised = False

    async def _sample_worker_and_child_once() -> None:
        nonlocal worker_exited_during_fault
        nonlocal time_to_worker_exit_s
        nonlocal worker_state_during_fault
        nonlocal child_state_during_fault
        nonlocal child_seen_running_during_fault
        nonlocal child_gone_mono_s
        nonlocal child_gone_db_s
        nonlocal child_gone_before_reconnect

        if worker_exited_during_fault:
            return
        state = await asyncio.to_thread(env.docker.inspect, DIRECT_WORKER_SERVICE)
        worker_state_during_fault = state
        if not state.running:
            worker_exited_during_fault = True
            time_to_worker_exit_s = round(time.monotonic() - t_fault_mono, 2)
            # Container init exit tears down its PID namespace; record gone if not yet observed
            # (excluding external SIGKILL 137 which the decider gates as INCONCLUSIVE).
            if child_gone_mono_s is None and state.exit_code != L44_HARNESS_KILL_EXIT_CODE:
                child_gone_mono_s = time.monotonic()
                child_gone_db_s = await asyncio.to_thread(fetch_pg_clock_epoch, env.direct_db_url)
                child_gone_before_reconnect = True
                child_state_during_fault = ChildProcState.GONE
            return

        # Keep an earlier GONE/STOPPED_OR_ZOMBIE sample; never overwrite with a later PROBE_FAILED.
        if child_gone_mono_s is not None:
            return

        sample = await asyncio.to_thread(
            env.docker.sample_proc_state,
            DIRECT_WORKER_SERVICE,
            child_pid,
        )
        if sample is ChildProcState.RUNNING:
            child_seen_running_during_fault = True
            child_state_during_fault = sample
        elif sample in (ChildProcState.GONE, ChildProcState.STOPPED_OR_ZOMBIE):
            child_state_during_fault = sample
            child_gone_mono_s = time.monotonic()
            child_gone_db_s = await asyncio.to_thread(fetch_pg_clock_epoch, env.direct_db_url)
            child_gone_before_reconnect = True
        else:
            # Re-check if the container exited during the exec probe.
            recheck = await asyncio.to_thread(env.docker.inspect, DIRECT_WORKER_SERVICE)
            worker_state_during_fault = recheck
            if not recheck.running:
                worker_exited_during_fault = True
                time_to_worker_exit_s = round(time.monotonic() - t_fault_mono, 2)
                if recheck.exit_code != L44_HARNESS_KILL_EXIT_CODE:
                    child_gone_mono_s = time.monotonic()
                    child_gone_db_s = await asyncio.to_thread(
                        fetch_pg_clock_epoch,
                        env.direct_db_url,
                    )
                    child_gone_before_reconnect = True
                    child_state_during_fault = ChildProcState.GONE
            else:
                child_state_during_fault = sample

    async def _monitor_disconnect_state() -> None:
        nonlocal server_lock_released_before_recovery
        nonlocal server_lock_release_s

        while not stop_monitor.is_set():
            if not server_lock_released_before_recovery:
                try:
                    live_locks = await asyncio.to_thread(
                        list_advisory_lock_backend_pids,
                        env.direct_db_url,
                        application_name=DIRECT_WORKER_SESSION_APP,
                    )
                    if not (live_locks & advisory_pids_before):
                        server_lock_released_before_recovery = True
                        server_lock_release_s = round(time.monotonic() - t_fault_mono, 2)
                except Exception as exc:
                    logger.warning('%s %s lock monitor sample failed: %s', row_id, case_id, exc)

            try:
                await _sample_worker_and_child_once()
            except Exception as exc:
                logger.warning('%s %s worker monitor sample failed: %s', row_id, case_id, exc)

            await asyncio.sleep(MONITOR_POLL_S)

    try:
        t_fault_db_s = fetch_pg_clock_epoch(env.direct_db_url)
        t_fault_mono = time.monotonic()
        env.docker.disconnect_network(DIRECT_WORKER_SERVICE, network='fault_net')
        connected_after = env.docker.is_connected_to_network(
            DIRECT_WORKER_SERVICE,
            net_id,
            network_name=net_name,
        )
        network_disconnected_proven = connected_before and not connected_after
        env.mark_fault_injected(
            f'{row_id} {case_id} docker network disconnect {DIRECT_WORKER_SERVICE}',
        )

        monitor_task = asyncio.create_task(_monitor_disconnect_state())
        try:
            _, detail = await wait_task_handle_detail(
                instance.app,
                handle,
                timeout_s=recovery_wait_s,
            )
            recovered = True
        except TimeoutError as exc:
            recovered = False
            recovery_error = f'wait_task_handle_detail timed out after {recovery_wait_s:.1f}s: {exc}'

        # Final lock & worker snapshot strictly while worker-direct is still disconnected.
        if not server_lock_released_before_recovery:
            live_locks_at_rec = await asyncio.to_thread(
                list_advisory_lock_backend_pids,
                env.direct_db_url,
                application_name=DIRECT_WORKER_SESSION_APP,
            )
            if not (live_locks_at_rec & advisory_pids_before):
                server_lock_released_before_recovery = True
                server_lock_release_s = round(time.monotonic() - t_fault_mono, 2)

        await _sample_worker_and_child_once()
        reaper_running_after_fault = env.docker.inspect('reaper').running
    except AssertionError:
        body_raised = True
        raise
    except Exception as exc:
        body_raised = True
        fault_phase_harness_error = f'{type(exc).__name__}: {exc}'
        logger.error('%s %s fault-phase harness error: %s', row_id, case_id, exc)
    finally:
        stop_monitor.set()
        if monitor_task is not None:
            monitor_task.cancel()
            try:
                await monitor_task
            except asyncio.CancelledError:
                pass

        if worker_exited_during_fault:
            try:
                env.record_worker_exit(
                    DIRECT_WORKER_SERVICE,
                    worker_state_during_fault,
                    expectation=ExitExpectation.FAIL_CLOSED,
                )
            except Exception as exc:
                cleanup_errors.append(f'record_worker_exit {DIRECT_WORKER_SERVICE}: {exc}')

        try:
            env.docker.ensure_connected_to_network(DIRECT_WORKER_SERVICE, network='fault_net')
            if not env.docker.is_connected_to_network(
                DIRECT_WORKER_SERVICE,
                net_id,
                network_name=net_name,
            ):
                cleanup_errors.append(
                    f'reconnect verification failed: {DIRECT_WORKER_SERVICE} not on fault_net',
                )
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
            leftover = terminate_app_backends_and_wait(
                env.direct_db_url,
                application_names=(DIRECT_WORKER_APP, DIRECT_WORKER_SESSION_APP),
            )
            if leftover:
                cleanup_errors.append(
                    f'leftover {DIRECT_WORKER_SERVICE} backends after terminate: {sorted(leftover)}',
                )
        except Exception as exc:
            cleanup_errors.append(f'terminate stale {DIRECT_WORKER_SERVICE} backends: {exc}')

        if body_raised and cleanup_errors:
            logger.error(
                '%s %s cleanup errors during exception handling: %s',
                row_id,
                case_id,
                '; '.join(cleanup_errors),
            )

    if fault_phase_harness_error is not None:
        obs = _make_failed_subcase_obs(
            case_id=case_id,
            server_keepalive_enabled=server_keepalive_enabled,
            liveness_path_reachable=liveness_path_reachable,
            child_kill_upper_bound_s=child_kill_upper_bound_s,
            worker_exit_upper_bound_s=worker_exit_upper_bound_s,
            doc_recovery_lower_bound_s=doc_recovery_lower_bound_s,
            doc_recovery_upper_bound_s=doc_recovery_upper_bound_s,
            setup_failed=not network_disconnected_proven,
            network_disconnected_proven=network_disconnected_proven,
            server_keepalive_config_proven=ka_config_proven,
            client_tcp_config_proven=client_tcp_config_proven,
            advisory_lock_held_before_cut=advisory_lock_held_before,
        )
        metrics = {
            'case_id': case_id,
            'server_keepalive_enabled': server_keepalive_enabled,
            'task_id': task_id,
            'fault_phase_harness_error': fault_phase_harness_error,
            'cleanup_errors': list(cleanup_errors),
        }
        return metrics, obs, task_id, cleanup_errors

    await asyncio.sleep(POST_FAULT_SETTLE_S)
    # Diagnostic tick counts only (verdicts use strictly public DB timestamps & /proc samples).
    ticks_1 = env.read_jsonl(run_id, 'ticks_attempt_1.jsonl')
    ticks_2 = env.read_jsonl(run_id, 'ticks_attempt_2.jsonl')

    ext = fetch_external_write_summary(env.direct_db_url, task_id)
    fenced_commits = tuple(int(c['attempt']) for c in ext['committed'])

    attempts_list = list(detail.attempts) if detail is not None else []
    attempt_nums = tuple(a.attempt for a in attempts_list)
    recovered_status = detail.task_row.status if detail is not None else None

    attempt1 = next((a for a in attempts_list if a.attempt == 1), None)
    attempt2 = next((a for a in attempts_list if a.attempt == 2), None)
    attempt1_recovered_as_crashed = (
        attempt1 is not None
        and attempt1.outcome == 'FAILED'
        and attempt1.error_code == 'WORKER_CRASHED'
        and getattr(attempt1.phases, 'kind', None) == 'captured'
        and getattr(getattr(attempt1.phases, 'recorded_by', None), 'kind', None) == 'recovery'
    )

    attempt1_finished_db_s = (
        attempt1.finished_at.timestamp()
        if attempt1 is not None and attempt1.finished_at is not None
        else None
    )
    attempt2_start_db_s = (
        attempt2.started_at.timestamp()
        if attempt2 is not None and attempt2.started_at is not None
        else None
    )
    # PostgreSQL clock minus PostgreSQL clock: exact recovery instant before retry policy delay.
    time_to_recovery_s = (
        round(attempt1_finished_db_s - t_fault_db_s, 2)
        if attempt1_finished_db_s is not None
        else None
    )
    time_to_attempt2_start_s = (
        round(attempt2_start_db_s - t_fault_db_s, 2)
        if attempt2_start_db_s is not None
        else None
    )
    stop_to_attempt2_start_s = (
        round(attempt2_start_db_s - child_gone_db_s, 3)
        if (attempt2_start_db_s is not None and child_gone_db_s is not None)
        else None
    )
    # Runner monotonic clock minus runner monotonic clock: real process-gone observation.
    child_stopped_after_fault_s = (
        round(child_gone_mono_s - t_fault_mono, 2)
        if child_gone_mono_s is not None
        else None
    )
    exit_code_final = (
        worker_state_during_fault.exit_code if worker_exited_during_fault else None
    )

    metrics = {
        'case_id': case_id,
        'server_keepalive_enabled': server_keepalive_enabled,
        'effective_server_tcp_keepalives': {
            'idle_ms': effective_ka.idle_ms,
            'interval_ms': effective_ka.interval_ms,
            'count': effective_ka.count,
            'user_timeout_ms': effective_ka.user_timeout_ms,
        },
        'server_keepalive_config_proven': ka_config_proven,
        'client_tcp_connect_args': client_tcp_args,
        'client_tcp_config_proven': client_tcp_config_proven,
        'worker_id': worker_id,
        'advisory_lock_pids_before': sorted(advisory_pids_before),
        'advisory_lock_held_before_cut': advisory_lock_held_before,
        'network_disconnected_proven': network_disconnected_proven,
        'task_id': task_id,
        'child_pid': child_pid,
        'liveness_path_reachable': liveness_path_reachable,
        'child_seen_running_during_fault': child_seen_running_during_fault,
        'child_state_during_fault': child_state_during_fault.value,
        'child_gone_before_reconnect': child_gone_before_reconnect,
        'child_gone_db_s': child_gone_db_s,
        'attempt2_start_db_s': attempt2_start_db_s,
        'stop_to_attempt2_start_s': stop_to_attempt2_start_s,
        'stop_before_start_min_margin_s': STOP_BEFORE_START_MIN_MARGIN_S,
        'attempt1_recovered_as_crashed': attempt1_recovered_as_crashed,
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
        'recovered': recovered,
        'recovery_error': recovery_error,
        'time_to_recovery_s': time_to_recovery_s,
        'time_to_attempt2_start_s': time_to_attempt2_start_s,
        'doc_recovery_lower_bound_s': doc_recovery_lower_bound_s,
        'doc_recovery_upper_bound_s': doc_recovery_upper_bound_s,
        'recovery_slack_lower_s': RECOVERY_WINDOW_SLACK_LOWER_S,
        'recovery_slack_upper_s': RECOVERY_WINDOW_SLACK_UPPER_S,
        'status': recovered_status,
        'attempts': list(attempt_nums),
        'diagnostic_ticks_1_count': len(ticks_1),
        'diagnostic_ticks_2_count': len(ticks_2),
        'fenced_commits': list(fenced_commits),
        'cleanup_errors': list(cleanup_errors),
    }
    obs = L44SubcaseObservation(
        case_id=case_id,
        server_keepalive_enabled=server_keepalive_enabled,
        network_disconnected_proven=network_disconnected_proven,
        server_keepalive_config_proven=ka_config_proven,
        client_tcp_config_proven=client_tcp_config_proven,
        advisory_lock_held_before_cut=advisory_lock_held_before,
        liveness_path_reachable=liveness_path_reachable,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=exit_code_final,
        time_to_worker_exit_s=time_to_worker_exit_s,
        worker_exit_upper_bound_s=worker_exit_upper_bound_s,
        child_state_during_fault=child_state_during_fault,
        child_gone_before_reconnect=child_gone_before_reconnect,
        child_gone_db_s=child_gone_db_s,
        attempt2_start_db_s=attempt2_start_db_s,
        stop_before_start_min_margin_s=STOP_BEFORE_START_MIN_MARGIN_S,
        attempt1_recovered_as_crashed=attempt1_recovered_as_crashed,
        child_stopped_after_fault_s=child_stopped_after_fault_s,
        child_kill_upper_bound_s=child_kill_upper_bound_s,
        reaper_running_after_fault=reaper_running_after_fault,
        recovered=recovered,
        recovered_status=recovered_status,
        attempts=attempt_nums,
        fenced_commits=fenced_commits,
        server_lock_released_before_recovery=server_lock_released_before_recovery,
        server_lock_release_s=server_lock_release_s,
        server_lock_release_bound_s=SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S,
        time_to_recovery_s=time_to_recovery_s,
        doc_recovery_lower_bound_s=doc_recovery_lower_bound_s,
        doc_recovery_upper_bound_s=doc_recovery_upper_bound_s,
        recovery_slack_lower_s=RECOVERY_WINDOW_SLACK_LOWER_S,
        recovery_slack_upper_s=RECOVERY_WINDOW_SLACK_UPPER_S,
        setup_failed=False,
    )
    return metrics, obs, task_id, cleanup_errors


async def _run_l44_worker_pair(
    fault_env: FaultEnv,
    *,
    row_id: str,
    expect_keepalive_on_faster_recovery: bool,
) -> tuple[list[dict[str, Any]], list[L44SubcaseObservation], list[str], list[str]]:
    """Run server_keepalive_off and server_keepalive_on so an OFF failure never drops ON."""
    cases: list[dict[str, Any]] = []
    sub_obs: list[L44SubcaseObservation] = []
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []

    try:
        for case_id, ka_enabled in (
            ('server_keepalive_off', False),
            ('server_keepalive_on', True),
        ):
            m, o, tid, sub_cleanup = await _run_l44_subcase(
                fault_env,
                row_id=row_id,
                case_id=case_id,
                server_keepalive_enabled=ka_enabled,
                expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
            )
            cases.append(m)
            sub_obs.append(o)
            if tid is not None:
                expected_task_ids.append(tid)
            cleanup_errors.extend(f'{case_id}: {err}' for err in sub_cleanup)
    finally:
        try:
            reset_server_tcp_keepalives(fault_env.direct_db_url)
        except ServerKeepaliveResetError as exc:
            cleanup_errors.append(f'reset_server_tcp_keepalives: {exc}')
            logger.error('%s finally server keepalive reset failed: %s', row_id, exc)

    return cases, sub_obs, expected_task_ids, cleanup_errors


def _format_l44_case_summary(profile_name: str, cases: list[dict[str, Any]], cleanup_errors: list[str]) -> str:
    parts = [f'profile={profile_name}']
    for c in cases:
        if c.get('setup_failed'):
            parts.append(f"{c['case_id']}: setup_failed={c.get('setup_error')}")
            continue
        if c.get('fault_phase_harness_error'):
            parts.append(f"{c['case_id']}: harness_error={c['fault_phase_harness_error']}")
            continue
        lock_s = (
            f"@{c['server_lock_release_s']}s"
            if c.get('server_lock_release_s') is not None
            else ''
        )
        parts.append(
            f"{c['case_id']}: exit={c.get('worker_exit_code')}@{c.get('time_to_worker_exit_s')}s, "
            f"child={c.get('child_state_during_fault')}@+{c.get('child_stopped_after_fault_s')}s, "
            f"stop_to_a2={c.get('stop_to_attempt2_start_s')}s, "
            f"lock_released={c.get('server_lock_released_before_recovery')}{lock_s}, "
            f"recovery={c.get('time_to_recovery_s')}s, "
            f"status={c.get('status')}",
        )
    if cleanup_errors:
        parts.append(f'cleanup_errors={len(cleanup_errors)}')
    return '; '.join(parts)


@pytest.mark.fault_row('L44-net-cut')
@pytest.mark.asyncio(loop_scope='session')
async def test_l44_net_cut(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    expect_keepalive_on_faster_recovery = (
        fault_env.timing.running_stale_s
        > REAPER_OWNER_GONE_SPAN_S + SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S
    )
    fault_label = (
        'docker network disconnect of direct-connected worker '
        '(server keepalive off and on; client defaults kept)'
    )
    invariant = (
        'Disconnected worker kills held child before network reconnect and before '
        'attempt 2 starts (public DB timestamps with named margin), exits fail-closed '
        'within bound, and commits once to the fenced store'
    )
    precondition = (
        f'Linux host and worker-direct container connected directly to postgres:5432; '
        f'fail_stale_running=True; profile={fault_env.timing.name} '
        f'(running_stale={fault_env.timing.running_stale_s:g}s, '
        f'regain_bound={fault_env.timing.liveness_regain_bound_s:g}s)'
    )

    if not fault_env.docker.has_service(DIRECT_WORKER_SERVICE):
        fault_env.record_not_exercised(
            row='L44-net-cut',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition,
            reason=f'Container service {DIRECT_WORKER_SERVICE!r} was not created in Compose stack',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name},
        )
        return

    cases, sub_obs, expected_task_ids, cleanup_errors = await _run_l44_worker_pair(
        fault_env,
        row_id='L44-net-cut',
        expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
    )
    decision = decide_l44_net_cut_verdict(
        L44Observation(
            subcases=tuple(sub_obs),
            expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
        ),
    )

    record = RowRecord(
        row='L44-net-cut',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=_format_l44_case_summary(fault_env.timing.name, cases, cleanup_errors),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'expect_keepalive_on_faster_recovery': expect_keepalive_on_faster_recovery,
            'stop_before_start_min_margin_s': STOP_BEFORE_START_MIN_MARGIN_S,
            'cases': cases,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    if cleanup_errors:
        raise L44CleanupError('; '.join(cleanup_errors))


@pytest.mark.fault_row('L44-silent-peer')
@pytest.mark.asyncio(loop_scope='session')
async def test_l44_silent_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    expect_keepalive_on_faster_recovery = (
        fault_env.timing.running_stale_s
        > REAPER_OWNER_GONE_SPAN_S + SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S
    )
    fault_label = (
        'docker network disconnect of direct-connected worker '
        '(server keepalive off vs on; client defaults kept)'
    )
    invariant = (
        'Without server keepalive, advisory lock stays held past recovery and reaper '
        'recovers within [running_stale - runner_heartbeat, running_stale + check_interval]; '
        'with server keepalive on, PostgreSQL releases the lock within derived bound and '
        'triggers earlier recovery on default-bounds'
    )
    precondition = (
        f'Linux host and worker-direct container connected directly to postgres:5432; '
        f'profile={fault_env.timing.name} '
        f'(running_stale={fault_env.timing.running_stale_s:g}s, '
        f'reaper_owner_gone_span={REAPER_OWNER_GONE_SPAN_S:g}s, '
        f'on_faster_exercised={expect_keepalive_on_faster_recovery}); '
        'website/src/content/docs/workers/heartbeats-recovery.md#recovery-time-after-a-worker-stops'
    )

    if not fault_env.docker.has_service(DIRECT_WORKER_SERVICE):
        fault_env.record_not_exercised(
            row='L44-silent-peer',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition,
            reason=f'Container service {DIRECT_WORKER_SERVICE!r} was not created in Compose stack',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name},
        )
        return

    cases, sub_obs, expected_task_ids, cleanup_errors = await _run_l44_worker_pair(
        fault_env,
        row_id='L44-silent-peer',
        expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
    )
    decision = decide_l44_silent_peer_verdict(
        L44Observation(
            subcases=tuple(sub_obs),
            expect_keepalive_on_faster_recovery=expect_keepalive_on_faster_recovery,
        ),
    )

    clause_note = (
        ''
        if expect_keepalive_on_faster_recovery
        else '; on_faster_than_off=NOT_EXERCISED(profile=fast)'
    )
    record = RowRecord(
        row='L44-silent-peer',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=fault_env.timing.name == 'default-bounds',
        summary=_format_l44_case_summary(fault_env.timing.name, cases, cleanup_errors) + clause_note,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'expect_keepalive_on_faster_recovery': expect_keepalive_on_faster_recovery,
            'reaper_owner_gone_span_s': REAPER_OWNER_GONE_SPAN_S,
            'server_lock_release_bound_s': SERVER_KEEPALIVE_LOCK_RELEASE_BOUND_S,
            'cases': cases,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    if cleanup_errors:
        raise L44CleanupError('; '.join(cleanup_errors))


@pytest.mark.fault_row('L44-socket')
@pytest.mark.asyncio(loop_scope='session')
async def test_l44_silent_socket_detection(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = 'docker network disconnect of direct-connected Python Horsies client'
    invariant = (
        f'Default tcp_user_timeout ({DEFAULT_TCP_USER_TIMEOUT_MS} ms) fails an active write '
        f'on a silently dead direct socket in [{CLIENT_WRITE_DETECT_MIN_S:g}s, '
        f'{CLIENT_WRITE_DETECT_MAX_S:g}s] and default tcp_keepalives '
        f'({DEFAULT_KEEPALIVE_IDLE_SECONDS}s/{DEFAULT_KEEPALIVE_INTERVAL_SECONDS}s/'
        f'{DEFAULT_KEEPALIVE_PROBES}) + tcp_user_timeout drop an idle dead socket in '
        f'[{CLIENT_IDLE_DETECT_MIN_S:g}s, {CLIENT_IDLE_DETECT_MAX_S:g}s]'
    )
    precondition = (
        f'Linux host and client-direct container connected directly to postgres:5432 '
        f'with default PostgresConfig tcp_keepalives and tcp_user_timeout; server '
        f'keepalives off; profile={fault_env.timing.name}'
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
    cleanup_errors: list[str] = []

    # Pre-fault setup: ensure server keepalives OFF and start client-direct fresh.
    try:
        effective_ka = reset_server_tcp_keepalives(fault_env.direct_db_url)
        server_ka_off_proven = _keepalive_settings_match(effective_ka, enabled=False)
        fault_env.docker.ensure_connected_to_network(DIRECT_CLIENT_SERVICE, network='fault_net')
        terminate_app_backends(
            fault_env.direct_db_url,
            application_names=(IDLE_APP_NAME, WRITE_APP_NAME),
        )
        fault_env.docker.ensure_running_fresh(DIRECT_CLIENT_SERVICE)
        net_id, net_name = fault_env.docker.find_network_info('fault_net')
    except AssertionError:
        raise
    except Exception as exc:
        logger.error('L44-socket setup failed: %s', exc)
        record = RowRecord(
            row='L44-socket',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition,
            verdict=Verdict.SETUP_FAILED,
            calibrated=False,
            summary=f'profile={fault_env.timing.name}; setup_failed={type(exc).__name__}: {exc}',
            duration_s=round(time.monotonic() - started, 2),
            invariants_ok=True,
            metrics={'profile': fault_env.timing.name, 'setup_error': f'{type(exc).__name__}: {exc}'},
        )
        await fault_env.verify_and_record(
            record,
            expected_task_ids=[],
            final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
        return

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
    # Note: asyncio.to_thread cannot interrupt a blocking Docker exec HTTP call on
    # task cancellation; if cancelled early, the thread completes at SOCKET_PROBE_EXEC_TIMEOUT_S
    # (or sooner once ensure_stopped terminates client-direct in finally).
    probe_task = asyncio.create_task(
        asyncio.to_thread(
            fault_env.docker.exec_run_split,
            DIRECT_CLIENT_SERVICE,
            probe_cmd,
            timeout=SOCKET_PROBE_EXEC_TIMEOUT_S,
        ),
    )

    ready: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    backends_connected_before_cut = False
    network_disconnected_proven = False
    probe_setup_error: str | None = None
    probe_ready_timed_out = False
    body_raised = False

    try:
        try:
            ready = await asyncio.to_thread(
                fault_env.wait_marker,
                run_id,
                'ready.json',
                timeout_s=SOCKET_PROBE_READY_TIMEOUT_S,
            )
        except TimeoutError as exc:
            probe_ready_timed_out = True
            probe_setup_error = f'ready.json wait timed out after {SOCKET_PROBE_READY_TIMEOUT_S:g}s: {exc}'
        else:
            idle_pids = list_app_backend_pids(
                fault_env.direct_db_url,
                application_name=IDLE_APP_NAME,
            )
            write_pids = list_app_backend_pids(
                fault_env.direct_db_url,
                application_name=WRITE_APP_NAME,
            )
            backends_connected_before_cut = bool(idle_pids) and bool(write_pids)

            connected_before = fault_env.docker.is_connected_to_network(
                DIRECT_CLIENT_SERVICE,
                net_id,
                network_name=net_name,
            )
            fault_env.docker.disconnect_network(DIRECT_CLIENT_SERVICE, network='fault_net')
            connected_after = fault_env.docker.is_connected_to_network(
                DIRECT_CLIENT_SERVICE,
                net_id,
                network_name=net_name,
            )
            network_disconnected_proven = connected_before and not connected_after
            fault_env.mark_fault_injected(
                f'L44-socket docker network disconnect {DIRECT_CLIENT_SERVICE}',
            )

            fault_env.write_gate(run_id, 'cut_go')
            rc, stdout, stderr = await probe_task
            if rc != 0:
                probe_setup_error = (
                    f'silent_socket_probe exited {rc}: '
                    f'stdout={stdout[:400]!r} stderr={stderr[:400]!r}'
                )
            else:
                result = fault_env.read_marker_if_exists(run_id, 'result.json')
                if result is None:
                    probe_setup_error = 'silent_socket_probe exited 0 without writing result.json'
    except AssertionError:
        body_raised = True
        raise
    except Exception as exc:
        body_raised = True
        probe_setup_error = f'{type(exc).__name__}: {exc}'
        logger.error('L44-socket fault-phase error: %s', exc)
    finally:
        try:
            fault_env.docker.ensure_connected_to_network(
                DIRECT_CLIENT_SERVICE,
                network='fault_net',
            )
            if not fault_env.docker.is_connected_to_network(
                DIRECT_CLIENT_SERVICE,
                net_id,
                network_name=net_name,
            ):
                cleanup_errors.append(
                    f'reconnect verification failed: {DIRECT_CLIENT_SERVICE} not on fault_net',
                )
        except Exception as exc:
            cleanup_errors.append(f'reconnect {DIRECT_CLIENT_SERVICE}: {exc}')
        try:
            fault_env.docker.ensure_stopped(DIRECT_CLIENT_SERVICE)
        except Exception as exc:
            cleanup_errors.append(f'stop {DIRECT_CLIENT_SERVICE}: {exc}')
        if not probe_task.done():
            probe_task.cancel()
            try:
                await probe_task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            leftover = terminate_app_backends_and_wait(
                fault_env.direct_db_url,
                application_names=(IDLE_APP_NAME, WRITE_APP_NAME),
            )
            if leftover:
                cleanup_errors.append(
                    f'leftover {DIRECT_CLIENT_SERVICE} backends after terminate: {sorted(leftover)}',
                )
        except Exception as exc:
            cleanup_errors.append(f'terminate client-direct backends: {exc}')

        if body_raised and cleanup_errors:
            logger.error(
                'L44-socket cleanup errors during exception handling: %s',
                '; '.join(cleanup_errors),
            )

    if probe_ready_timed_out:
        obs = L44SocketObservation(
            network_disconnected_proven=False,
            server_keepalive_off_proven=server_ka_off_proven,
            client_tcp_config_proven=False,
            backends_connected_before_cut=False,
            established_sockets_before_cut=0,
            active_write_succeeded_after_cut=False,
            active_write_failed=False,
            active_write_retryable=None,
            active_write_is_connection_error=False,
            write_socket_gone_on_error=False,
            write_detect_s=None,
            write_min_s=CLIENT_WRITE_DETECT_MIN_S,
            write_max_s=CLIENT_WRITE_DETECT_MAX_S,
            idle_socket_dropped=False,
            idle_detect_since_last_pkt_s=None,
            idle_detect_since_cut_s=None,
            idle_min_s=CLIENT_IDLE_DETECT_MIN_S,
            idle_max_s=CLIENT_IDLE_DETECT_MAX_S,
            setup_failed=False,
        )
    elif probe_setup_error is not None or ready is None or result is None:
        obs = L44SocketObservation(
            network_disconnected_proven=network_disconnected_proven,
            server_keepalive_off_proven=server_ka_off_proven,
            client_tcp_config_proven=False,
            backends_connected_before_cut=backends_connected_before_cut,
            established_sockets_before_cut=0,
            active_write_succeeded_after_cut=False,
            active_write_failed=False,
            active_write_retryable=None,
            active_write_is_connection_error=False,
            write_socket_gone_on_error=False,
            write_detect_s=None,
            write_min_s=CLIENT_WRITE_DETECT_MIN_S,
            write_max_s=CLIENT_WRITE_DETECT_MAX_S,
            idle_socket_dropped=False,
            idle_detect_since_last_pkt_s=None,
            idle_detect_since_cut_s=None,
            idle_min_s=CLIENT_IDLE_DETECT_MIN_S,
            idle_max_s=CLIENT_IDLE_DETECT_MAX_S,
            setup_failed=True,
        )
    else:
        idle_tcp_args = ready.get('idle_tcp_connect_args')
        write_tcp_args = ready.get('write_tcp_connect_args')
        client_tcp_config_proven = (
            _client_tcp_connect_args_match_defaults(idle_tcp_args)
            and _client_tcp_connect_args_match_defaults(write_tcp_args)
        )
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
        raw_retryable = result.get('active_write_retryable')
        obs = L44SocketObservation(
            network_disconnected_proven=network_disconnected_proven,
            server_keepalive_off_proven=server_ka_off_proven,
            client_tcp_config_proven=client_tcp_config_proven,
            backends_connected_before_cut=backends_connected_before_cut,
            established_sockets_before_cut=established_before,
            active_write_succeeded_after_cut=bool(
                result.get('active_write_succeeded_after_cut', False),
            ),
            active_write_failed=bool(result.get('active_write_failed', False)),
            active_write_retryable=bool(raw_retryable) if raw_retryable is not None else None,
            active_write_is_connection_error=bool(
                result.get('active_write_is_connection_error', False),
            ),
            write_socket_gone_on_error=bool(result.get('write_socket_gone_on_error', False)),
            write_detect_s=write_detect_s,
            write_min_s=CLIENT_WRITE_DETECT_MIN_S,
            write_max_s=CLIENT_WRITE_DETECT_MAX_S,
            idle_socket_dropped=bool(result.get('idle_socket_dropped', False)),
            idle_detect_since_last_pkt_s=idle_last_pkt_s,
            idle_detect_since_cut_s=idle_cut_s,
            idle_min_s=CLIENT_IDLE_DETECT_MIN_S,
            idle_max_s=CLIENT_IDLE_DETECT_MAX_S,
            setup_failed=False,
        )

    decision = decide_l44_socket_verdict(obs)
    if probe_setup_error is not None:
        summary = f'profile={fault_env.timing.name}; probe_error={probe_setup_error}'
    else:
        summary = (
            f'profile={fault_env.timing.name}; '
            f'write_detect={obs.write_detect_s}s '
            f'(failed={obs.active_write_failed}, retryable={obs.active_write_retryable}, '
            f'conn_err={obs.active_write_is_connection_error}, '
            f'sock_gone={obs.write_socket_gone_on_error}); '
            f'idle_drop={obs.idle_detect_since_last_pkt_s}s since last pkt '
            f'({obs.idle_detect_since_cut_s}s since cut)'
        )
    if cleanup_errors:
        summary += f'; cleanup_errors={len(cleanup_errors)}'

    record = RowRecord(
        row='L44-socket',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'effective_server_tcp_keepalives': {
                'idle_ms': effective_ka.idle_ms,
                'interval_ms': effective_ka.interval_ms,
                'count': effective_ka.count,
                'user_timeout_ms': effective_ka.user_timeout_ms,
            },
            'server_keepalive_off_proven': server_ka_off_proven,
            'network_disconnected_proven': network_disconnected_proven,
            'backends_connected_before_cut': backends_connected_before_cut,
            'ready': ready,
            'result': result,
            'probe_setup_error': probe_setup_error,
            'write_bounds_s': [CLIENT_WRITE_DETECT_MIN_S, CLIENT_WRITE_DETECT_MAX_S],
            'idle_bounds_s': [CLIENT_IDLE_DETECT_MIN_S, CLIENT_IDLE_DETECT_MAX_S],
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[],
        final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    if cleanup_errors:
        raise L44CleanupError('; '.join(cleanup_errors))
