"""Fault Rows L20 and L21: graceful drain on SIGTERM in outage, and past-regain-bound with held ends only.

- ``L20`` (``task-end-survives-outage/sigterm-in-outage``): ``SIGTERM`` sent 1s into a short
  ``db.refuse`` outage (fast 3s / default-bounds 15s) while 4 ``ISOLATED`` tasks hold their ends
  in parent ``HeldEnds`` (verified via public ``perennial_finalize_held_ends == 4`` and
  ``pg_stat_activity`` worker/session backend count == 0). Proves the worker enters its stopping
  state (public ``/livez`` / ``/readyz``) without exiting early, keeps all held ends alive through
  the remainder of the outage, commits every result once with exact value match after restore, and
  exits ``0`` within the derived ``StopBounds::worker_stop`` bound with zero restarts.
- ``L21`` (``task-end-survives-outage/past-regain-bound``): ``db.refuse`` held longer than the
  worker's derived liveness regain bound ``RB`` while the worker holds ONLY finished ends
  (``perennial_finalize_held_ends == live_tasks_at_fault == 2``, zero running child bodies). Strictly
  requires BOTH:
  (a) the worker exits ``79`` (``LIVENESS_LOCK_LOST_EXIT_CODE``) within
      ``[RB - LIVENESS_PROBE_INTERVAL - margin, RB + WATCH_INTERVAL + margin]``;
  (b) peer recovery happens strictly AFTER worker exit ``79`` (same PostgreSQL server clock:
      ``task_terminal_epoch > pg_worker_exit_epoch`` and never observed terminal while alive),
      recording ``FAILED`` / ``WORKER_CRASHED`` with 1 attempt, ``recorded_by == 'recovery'``,
      and public ``OWNER_GONE`` evidence (``TaskError.data['liveness_lock_free_since']``).

Clock model (both rows):
- All task lifecycle ordering uses PostgreSQL server UTC timestamps on one clock:
  ``attempt.started_at``, ``pg_fault_start_epoch``, ``pg_pre_restore_epoch`` / ``pg_last_alive_epoch``,
  ``pg_worker_exit_epoch``, and ``completed_at`` / ``failed_at`` (``clock_timestamp()`` / ``NOW()``).
- Outage duration, SIGTERM delay, stop duration, and time-to-exit use runner ``time.monotonic()``.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final

import psycopg
import pytest

from faults.tier1.harness.compat_api import (
    Err,
    Failed,
    Ok,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    Succeeded,
    TaskDetail,
    TaskError,
    TaskHandle,
    is_ok,
    send_task,
)

from faults.tier1.app import instance
from faults.tier1.app.config import (
    LIVENESS_LOCK_LOST_EXIT_CODE,
    LIVENESS_PROBE_INTERVAL_MS,
    LIVENESS_WATCH_INTERVAL_MS,
)
from faults.tier1.app.instance import fault_l20_sigterm_finalize, fault_l21_regain_finalize
from faults.tier1.harness.db import (
    fetch_pg_clock_epoch,
    list_app_backend_pids,
    terminate_app_backends_and_wait,
)
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    parse_held_ends,
    parse_task_run_duration_count,
)
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TRANSIENT_READ_RETRY_S,
    MonitoringReadError,
    count_live_tasks,
    read_task_detail,
    task_attempt_started_epoch,
    task_terminal_epoch,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L20Observation,
    L21Observation,
    RecoveryEvidenceKind,
    TaskExecutionKind,
    attempt_recorded_by_kind,
    classify_recovery_evidence,
    decide_l20_verdict,
    decide_l21_verdict,
    execution_mode_matches_marker,
    parse_docker_rfc3339_epoch,
    parse_owner_gone_lock_free_epoch,
)
from faults.tier1.tests.conftest import FaultEnv

# Shared L20/L21 named constants (zero magic literals in loops or comparisons).
WORKER_APP_NAMES: Final[tuple[str, ...]] = ('fault_worker', 'fault_worker_session')
ROW_CLEANUP_APP_NAMES: Final[tuple[str, ...]] = (
    'fault_worker',
    'fault_worker_session',
    'fault_reaper',
    'fault_reaper_session',
)
WORKER_PROXIES: Final[tuple[str, ...]] = ('worker-pg', 'worker-session-pg')
DB_CLOCK_SKEW_S: Final = 0.5
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
HOLD_TIMEOUT_MIN_S: Final = 60.0
HOLD_TIMEOUT_MARGIN_S: Final = 30.0
BACKEND_DRAIN_WAIT_S: Final = 5.0
BACKEND_DRAIN_POLL_S: Final = 0.1
METRICS_SCRAPE_TIMEOUT_S: Final = 1.0
HELD_ENDS_POLL_S: Final = 0.05
HELD_ENDS_WAIT_TIMEOUT_S: Final = 10.0
RESULT_WAIT_SLICE_MAX_MS: Final = 5_000
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 30.0
ZERO_SECONDS_S: Final = 0.0
MIN_EXIT_WAIT_S: Final = 1.0

# Public probe text from core/src/worker/probes.rs:124,146.
LIVEZ_STOPPING_BODY: Final = 'live: the worker stops'
READYZ_STOPPING_BODY: Final = 'not ready: the worker stops'

# L20 timing bounds (fast 3s / default-bounds 15s, SIGTERM 1s into outage).
L20_TASK_COUNT: Final = 4
L20_OUTAGE_FAST_S: Final = 3.0
L20_OUTAGE_DEFAULT_S: Final = 15.0
L20_SIGTERM_DELAY_S: Final = 1.0
L20_SIGTERM_DELAY_LOWER_SLACK_S: Final = 0.2
L20_SIGTERM_DELAY_UPPER_SLACK_S: Final = 1.5
L20_POST_SIGTERM_OUTAGE_MIN_FAST_S: Final = 1.5
L20_POST_SIGTERM_OUTAGE_MIN_DEFAULT_S: Final = 10.0
L20_OUTAGE_DURATION_TOLERANCE_S: Final = 0.25
L20_OUTAGE_OVERFLOW_MAX_S: Final = 5.0
L20_DECLARED_TOLERANCE_MARGIN_S: Final = 1.0
L20_OUTAGE_POLL_S: Final = 0.15

# L21 timing bounds (db.refuse > RB with only held ends).
L21_TASK_COUNT: Final = 2
L21_TASK_NAME: Final = 'fault_l21_regain_finalize'
L21_LIVENESS_PROBE_INTERVAL_S: Final = LIVENESS_PROBE_INTERVAL_MS / 1_000.0
L21_LIVENESS_WATCH_INTERVAL_S: Final = LIVENESS_WATCH_INTERVAL_MS / 1_000.0
# Absorbs sub-second alignment between Toxiproxy cut and the last confirmed liveness probe.
L21_EARLY_EXIT_MARGIN_S: Final = 1.0
# Bounds exit detection delay from L21_EXIT_POLL_S (0.25s) plus per-loop monitoring/DB reads.
L21_EXIT_POLL_LAG_BOUND_S: Final = 1.0
# Covers OS process teardown and Docker container exit status propagation after exit(79).
L21_EXIT_UPPER_MARGIN_S: Final = 1.5
# Ensures the outage runs past RB long enough to distinguish a stuck worker from late exit.
L21_OUTAGE_PAST_RB_EXTRA_S: Final = 15.0
L21_EXIT_POLL_S: Final = 0.25
# Covers reaper pass scheduling jitter and PostgreSQL transaction commit after owner_gone_span.
L21_RECOVERY_EXTRA_S: Final = 25.0
# Absorbs sub-second rounding between liveness_lock_free_since and failed_at on PostgreSQL's clock.
L21_OWNER_GONE_SPAN_TOLERANCE_S: Final = 1.0

_OPERATIONAL_HARNESS_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
)


class _PreFaultSetupError(RuntimeError):
    """Raised when setup fails before fault injection."""


def _proxies_disabled(env: FaultEnv) -> bool:
    return all(not bool(env.toxiproxy.get_proxy(name).get('enabled', True)) for name in WORKER_PROXIES)


async def _wait_app_backends_zero(
    db_url: str,
    *,
    app_names: tuple[str, ...],
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> tuple[bool, dict[str, int]]:
    deadline = time.monotonic() + timeout_s
    counts: dict[str, int] = {}
    while True:
        counts = {
            name: len(list_app_backend_pids(db_url, application_name=name))
            for name in app_names
        }
        if all(count == 0 for count in counts.values()):
            return True, counts
        if time.monotonic() >= deadline:
            return False, counts
        await asyncio.sleep(BACKEND_DRAIN_POLL_S)


def _sample_app_backend_counts(
    db_url: str,
    *,
    app_names: tuple[str, ...],
) -> dict[str, int]:
    return {
        name: len(list_app_backend_pids(db_url, application_name=name))
        for name in app_names
    }


def _scrape_held_ends(client: WorkerMetricsClient) -> tuple[bool, int]:
    try:
        text = client.get_metrics_text()
        return True, parse_held_ends(text)
    except Exception:
        return False, 0


def _scrape_held_and_ended_bodies(
    client: WorkerMetricsClient,
    *,
    task_name: str,
) -> tuple[bool, int, int]:
    """Scrape ``perennial_finalize_held_ends`` and ``perennial_task_run_duration_seconds_count`` in one GET."""
    try:
        text = client.get_metrics_text()
        return (
            True,
            parse_held_ends(text),
            parse_task_run_duration_count(text, task_name=task_name),
        )
    except Exception:
        return False, 0, 0


def _probe_worker_stopping(client: WorkerMetricsClient) -> tuple[bool, str | None, str | None]:
    livez_body: str | None = None
    readyz_body: str | None = None
    entered = False
    try:
        livez = client.get_livez()
        livez_body = livez.body.strip()
        if livez.status == 200 and LIVEZ_STOPPING_BODY in livez_body:
            entered = True
    except Exception:
        pass
    try:
        readyz = client.get_readyz()
        readyz_body = readyz.body.strip()
        if readyz.status == 503 and READYZ_STOPPING_BODY in readyz_body:
            entered = True
    except Exception:
        pass
    return entered, livez_body, readyz_body


async def _wait_held_ends_count(
    client: WorkerMetricsClient,
    *,
    expected: int,
    timeout_s: float,
) -> tuple[bool, int]:
    deadline = time.monotonic() + timeout_s
    scraped_any = False
    max_seen = 0
    while True:
        ok, count = _scrape_held_ends(client)
        if ok:
            scraped_any = True
            max_seen = max(max_seen, count)
            if count >= expected:
                return True, max_seen
        if time.monotonic() >= deadline:
            return scraped_any, max_seen
        await asyncio.sleep(HELD_ENDS_POLL_S)


async def _wait_held_ends_and_bodies(
    client: WorkerMetricsClient,
    *,
    task_name: str,
    expected: int,
    timeout_s: float,
) -> tuple[bool, int, int]:
    deadline = time.monotonic() + timeout_s
    scraped_any = False
    max_held = 0
    max_ended = 0
    while True:
        ok, held, ended = _scrape_held_and_ended_bodies(client, task_name=task_name)
        if ok:
            scraped_any = True
            max_held = max(max_held, held)
            max_ended = max(max_ended, ended)
            if held >= expected and ended >= expected:
                return True, held, ended
        if time.monotonic() >= deadline:
            return scraped_any, max_held, max_ended
        await asyncio.sleep(HELD_ENDS_POLL_S)


async def _wait_task_read_bounded(
    handle: TaskHandle[Any, Any],
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]] | None, TaskDetail | None, bool]:
    """Wait boundedly via public ``TaskHandle.get_async`` and ``read_task_detail`` without raising on timeout."""
    deadline = time.monotonic() + timeout_s
    last_read: ReadResult[Any, TaskError[Any]] | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= ZERO_SECONDS_S:
            detail = await read_task_detail(instance.app, handle.task_id)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return last_read, detail, False
            return last_read, detail, True
        wait_ms = min(RESULT_WAIT_SLICE_MAX_MS, max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000)))
        read = await handle.get_async(wait_ms=wait_ms)
        last_read = read
        match read:
            case Ok():
                detail = await read_task_detail(instance.app, handle.task_id)
                return read, detail, False
            case Err(err_value=ReadWaitTimeout()):
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail, False
            case Err(err_value=ReadDatabaseError()):
                await asyncio.sleep(
                    min(TRANSIENT_READ_RETRY_S, max(ZERO_SECONDS_S, deadline - time.monotonic())),
                )
            case Err():
                detail = await read_task_detail(instance.app, handle.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    return read, detail, False
                return read, detail, True


async def _verify_row_cleanup(
    fault_env: FaultEnv,
    *,
    row_id: str,
    cleanup_errors: list[str],
    worker_spontaneous_expectation: ExitExpectation,
) -> None:
    """Stop reaper/worker cleanly, reset & verify proxies, and verify zero leftover backends."""
    for svc, spont in (
        ('reaper', ExitExpectation.CLEAN_STOP),
        ('worker', worker_spontaneous_expectation),
    ):
        try:
            fault_env.stop_service_recorded(
                svc,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=spont,
            )
        except Exception as exc:
            cleanup_errors.append(f'{row_id} stop {svc}: {type(exc).__name__}: {exc}')

    try:
        fault_env.toxiproxy.reset_all()
        for proxy_name in WORKER_PROXIES:
            proxy = fault_env.toxiproxy.get_proxy(proxy_name)
            if not bool(proxy.get('enabled', False)) or bool(proxy.get('toxics')):
                cleanup_errors.append(
                    f'{row_id}: proxy {proxy_name!r} not clean after reset '
                    f'(enabled={proxy.get("enabled")}, toxics={proxy.get("toxics")})',
                )
    except Exception as exc:
        cleanup_errors.append(f'{row_id} toxiproxy cleanup: {type(exc).__name__}: {exc}')

    try:
        drained, remaining = await _wait_app_backends_zero(
            fault_env.direct_db_url,
            app_names=ROW_CLEANUP_APP_NAMES,
            timeout_s=BACKEND_DRAIN_WAIT_S,
        )
        if not drained:
            leftover = {k: v for k, v in remaining.items() if v}
            cleanup_errors.append(f'{row_id}: leftover PostgreSQL backends after stop: {leftover}')
            terminate_app_backends_and_wait(
                fault_env.direct_db_url,
                application_names=ROW_CLEANUP_APP_NAMES,
                timeout_s=BACKEND_DRAIN_WAIT_S,
            )
    except Exception as exc:
        cleanup_errors.append(f'{row_id} backend cleanup check: {type(exc).__name__}: {exc}')


def _extract_error_code_str(err: TaskError[Any]) -> str:
    code = err.code
    return str(code.value) if hasattr(code, 'value') else str(code)


# --------------------------------------------------------------------------- #
# L20: SIGTERM 1s into a short DB refusal outage with held ends
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L20')
@pytest.mark.asyncio(loop_scope='session')
async def test_l20_sigterm_in_outage(fault_env: FaultEnv) -> None:
    """Fault Row L20 (``task-end-survives-outage/sigterm-in-outage``)."""
    started = time.monotonic()
    timing = fault_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    nominal_outage_s = L20_OUTAGE_DEFAULT_S if is_default_bounds else L20_OUTAGE_FAST_S
    post_sigterm_min_s = (
        L20_POST_SIGTERM_OUTAGE_MIN_DEFAULT_S
        if is_default_bounds
        else L20_POST_SIGTERM_OUTAGE_MIN_FAST_S
    )
    outage_tolerance_s = timing.outage_tolerance_s
    worker_stop_bound_s = timing.worker_stop_bound_s
    sigterm_lower_s = L20_SIGTERM_DELAY_S - L20_SIGTERM_DELAY_LOWER_SLACK_S
    sigterm_upper_s = L20_SIGTERM_DELAY_S + L20_SIGTERM_DELAY_UPPER_SLACK_S

    fault_label = (
        f'SIGTERM {L20_SIGTERM_DELAY_S:g}s into a {nominal_outage_s:g}s DB refusal '
        f'(Toxiproxy enabled=False) with {L20_TASK_COUNT} ISOLATED held ends'
    )
    invariant_label = (
        'Graceful stop waits for all held ends through the outage, commits each result once '
        'with exact value match, and exits 0 within derived worker_stop_bound with zero restarts'
    )
    precondition_label = (
        f'Linux Docker Compose stack; profile={timing.name} '
        f'(outage={nominal_outage_s:g}s < tolerate({outage_tolerance_s:g}s, '
        f'{timing.held_results_budget_mib} MiB), '
        f'regain_bound={timing.liveness_regain_bound_s:g}s, '
        f'worker_stop_bound={worker_stop_bound_s:g}s)'
    )

    cleanup_errors: list[str] = []
    cleanup_done = False
    expected_task_ids: list[str] = []
    metrics_client = WorkerMetricsClient(
        fault_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    case_id = 'l20_sigterm'
    run_id = fault_env.new_run_id('l20')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, nominal_outage_s + HOLD_TIMEOUT_MARGIN_S)

    fault_env.clear_fault_injected()
    setup_error: str | None = None
    post_fault_error: str | None = None
    handles: list[TaskHandle[Any, Any]] = []
    expected_payloads: dict[str, str] = {}
    pre_outage_backends: dict[str, int] = {}
    pre_outage_backends_connected = False
    mode_proven = False
    marker_ids_match_sent = False
    started_before_fault_proven = False
    pg_fault_start_epoch: float | None = None
    worker_restart_base = 0
    reaper_restart_base = 0

    refuse_proxies_disabled_initial = False
    refuse_backends_dropped_to_zero = False
    refuse_backends_zero_before_restore = False
    refuse_proxies_disabled_before_restore = False
    post_cut_backends: dict[str, int] = {}
    pre_restore_backends: dict[str, int] = {}
    worker_running_before_sigterm = False
    metrics_scraped_before_sigterm = False
    held_ends_before_sigterm = 0
    metrics_scraped_at_sigterm = False
    held_ends_at_sigterm = 0
    sigterm_offset_s: float | None = None
    t_sigterm_mono: float | None = None
    post_sigterm_outage_s: float | None = None
    actual_outage_s: float | None = None
    worker_stayed_running_until_restore = True
    worker_entered_stopping_during_outage = False
    last_livez_body: str | None = None
    last_readyz_body: str | None = None
    metrics_scraped_after_sigterm = False
    held_ends_after_sigterm_max = 0
    metrics_scraped_before_restore = False
    held_ends_before_restore = 0
    early_exit_state: ContainerState | None = None
    t_early_exit_mono: float | None = None
    pg_early_exit_epoch: float | None = None
    pg_pre_restore_epoch: float | None = None
    t_outage_end_mono: float | None = None

    worker_exit_state: ContainerState | None = None
    t_worker_exit_mono: float | None = None
    pg_worker_exit_epoch: float | None = None
    worker_exited = False
    worker_exit_code: int | None = None
    worker_restart_delta = 0
    stop_duration_s: float | None = None
    exit_after_restore_s: float | None = None
    reaper_running_after = False
    reaper_restart_delta = 0

    never_terminal_count = 0
    completed_count = 0
    verified_results_count = 0
    result_mismatches_count = 0
    single_attempt_tasks_count = 0
    worker_recorded_tasks_count = 0
    terminal_epochs_proven = True
    completed_during_outage = False
    completed_before_worker_exit_proven = True
    task_summaries: list[dict[str, Any]] = []

    try:
        try:
            # Start worker alone first so reaper cannot steal any of the 4 ISOLATED tasks.
            await fault_env.start_worker_ready()
            worker_initial = fault_env.docker.inspect('worker')
            worker_restart_base = worker_initial.restart_count

            for idx in range(L20_TASK_COUNT):
                sent = await send_task(fault_l20_sigterm_finalize, 
                    run_id=run_id,
                    case_id=case_id,
                    item_idx=idx,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent):
                    raise _PreFaultSetupError(f'send_async[{idx}] failed: {sent}')
                handle = sent.ok_value
                handles.append(handle)
                tid = str(handle.task_id)
                expected_task_ids.append(tid)
                expected_payloads[tid] = f'l20_ok:{case_id}:{idx}'

            ready_markers: list[dict[str, Any]] = []
            for idx in range(L20_TASK_COUNT):
                try:
                    marker = fault_env.wait_marker(
                        run_id,
                        f'{case_id}_{idx:02d}_ready.json',
                        timeout_s=MARKER_READY_TIMEOUT_S,
                    )
                except TimeoutError as exc:
                    raise _PreFaultSetupError(f'ready marker {idx} timeout: {exc}') from exc
                ready_markers.append(marker)

            mode_proven = all(
                execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m) for m in ready_markers
            )
            marker_ids_match_sent = {str(m.get('task_id')) for m in ready_markers} == set(
                expected_task_ids,
            )

            # Wait until public monitoring shows started_at for every attempt before starting reaper.
            started_epochs: list[float] = []
            for handle in handles:
                detail = await read_task_detail(instance.app, handle.task_id)
                att_start = task_attempt_started_epoch(detail) if detail is not None else None
                if att_start is None:
                    raise _PreFaultSetupError(
                        f'task {handle.task_id} had no public attempt.started_at before fault',
                    )
                started_epochs.append(att_start)

            # Now all tasks are RUNNING on worker; start peer reaper with zero PENDING tasks left.
            await fault_env.start_reaper_ready()
            reaper_initial = fault_env.docker.inspect('reaper')
            reaper_restart_base = reaper_initial.restart_count

            pre_outage_backends = _sample_app_backend_counts(
                fault_env.direct_db_url,
                app_names=WORKER_APP_NAMES,
            )
            pre_outage_backends_connected = all(
                pre_outage_backends.get(name, 0) >= 1 for name in WORKER_APP_NAMES
            )
            pg_fault_start_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
            started_before_fault_proven = (
                len(started_epochs) == L20_TASK_COUNT
                and all(ep < pg_fault_start_epoch for ep in started_epochs)
            )
        except AssertionError:
            raise
        except (_PreFaultSetupError, MonitoringReadError, Exception) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            # Inject db.refuse on worker-pg and worker-session-pg.
            t_outage_start_mono = time.monotonic()
            for proxy_name in WORKER_PROXIES:
                fault_env.toxiproxy.set_enabled(proxy_name, False)
            refuse_proxies_disabled_initial = _proxies_disabled(fault_env)
            fault_env.mark_fault_injected(
                f'L20 db.refuse ({nominal_outage_s:g}s) + SIGTERM@{L20_SIGTERM_DELAY_S:g}s',
            )

            try:
                try:
                    refuse_backends_dropped_to_zero, post_cut_backends = await _wait_app_backends_zero(
                        fault_env.direct_db_url,
                        app_names=WORKER_APP_NAMES,
                        timeout_s=BACKEND_DRAIN_WAIT_S,
                    )

                    # Release all 4 isolated task bodies into finalize while DB refuses connections.
                    fault_env.write_gate(run_id, f'{case_id}_go')
                    for idx in range(L20_TASK_COUNT):
                        fault_env.wait_marker(
                            run_id,
                            f'{case_id}_{idx:02d}_returning.json',
                            timeout_s=MARKER_RETURNING_TIMEOUT_S,
                        )

                    metrics_scraped_before_sigterm, held_ends_before_sigterm = (
                        await _wait_held_ends_count(
                            metrics_client,
                            expected=L20_TASK_COUNT,
                            timeout_s=HELD_ENDS_WAIT_TIMEOUT_S,
                        )
                    )

                    # Hold until 1s into the outage before sending SIGTERM.
                    wait_until_sigterm = (
                        t_outage_start_mono + L20_SIGTERM_DELAY_S
                    ) - time.monotonic()
                    if wait_until_sigterm > ZERO_SECONDS_S:
                        await asyncio.sleep(wait_until_sigterm)

                    # Sample held_ends immediately at the SIGTERM instant before sending the signal.
                    metrics_scraped_at_sigterm, held_ends_at_sigterm = _scrape_held_ends(
                        metrics_client,
                    )
                    pre_sigterm_state = fault_env.docker.inspect('worker')
                    worker_running_before_sigterm = pre_sigterm_state.running
                    if worker_running_before_sigterm:
                        t_sigterm_mono = time.monotonic()
                        sigterm_offset_s = round(t_sigterm_mono - t_outage_start_mono, 3)
                        fault_env.docker.kill(
                            'worker',
                            signal_name='SIGTERM',
                            allow_not_running=False,
                        )

                        restore_target = max(
                            t_outage_start_mono + nominal_outage_s,
                            t_sigterm_mono + post_sigterm_min_s,
                        )
                        while True:
                            if early_exit_state is None:
                                st = fault_env.docker.inspect('worker')
                                if not st.running:
                                    worker_stayed_running_until_restore = False
                                    early_exit_state = st
                                    t_early_exit_mono = time.monotonic()
                                    pg_early_exit_epoch = fetch_pg_clock_epoch(
                                        fault_env.direct_db_url,
                                    )
                                else:
                                    entered, livez_b, readyz_b = _probe_worker_stopping(
                                        metrics_client,
                                    )
                                    if entered:
                                        worker_entered_stopping_during_outage = True
                                    if livez_b is not None:
                                        last_livez_body = livez_b
                                    if readyz_b is not None:
                                        last_readyz_body = readyz_b
                                    ok_m, held_now = _scrape_held_ends(metrics_client)
                                    if ok_m:
                                        metrics_scraped_after_sigterm = True
                                        held_ends_after_sigterm_max = max(
                                            held_ends_after_sigterm_max,
                                            held_now,
                                        )
                                        metrics_scraped_before_restore = True
                                        held_ends_before_restore = held_now

                            remaining = restore_target - time.monotonic()
                            if remaining <= ZERO_SECONDS_S:
                                break
                            await asyncio.sleep(min(L20_OUTAGE_POLL_S, remaining))

                        # Take final pre-restore held_ends sample while outage is still active.
                        if early_exit_state is None:
                            ok_pre, held_pre = _scrape_held_ends(metrics_client)
                            if ok_pre:
                                metrics_scraped_after_sigterm = True
                                held_ends_after_sigterm_max = max(
                                    held_ends_after_sigterm_max,
                                    held_pre,
                                )
                                metrics_scraped_before_restore = True
                                held_ends_before_restore = held_pre
                    else:
                        worker_stayed_running_until_restore = False
                        early_exit_state = pre_sigterm_state
                        t_early_exit_mono = time.monotonic()
                        pg_early_exit_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)

                    # Prove db.refuse held right up to restore on the same PostgreSQL server clock.
                    refuse_proxies_disabled_before_restore = _proxies_disabled(fault_env)
                    pre_restore_backends = _sample_app_backend_counts(
                        fault_env.direct_db_url,
                        app_names=WORKER_APP_NAMES,
                    )
                    refuse_backends_zero_before_restore = all(
                        pre_restore_backends.get(name, 0) == 0 for name in WORKER_APP_NAMES
                    )
                    pg_pre_restore_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
                finally:
                    for proxy_name in WORKER_PROXIES:
                        try:
                            fault_env.toxiproxy.set_enabled(proxy_name, True)
                        except Exception as exc:
                            cleanup_errors.append(
                                f'L20 restore proxy {proxy_name!r}: {type(exc).__name__}: {exc}',
                            )
                    t_outage_end_mono = time.monotonic()
                    actual_outage_s = round(t_outage_end_mono - t_outage_start_mono, 3)
                    if t_sigterm_mono is not None:
                        post_sigterm_outage_s = round(t_outage_end_mono - t_sigterm_mono, 3)

                # Wait for graceful worker exit within derived StopBounds::worker_stop.
                worker_exit_state = early_exit_state
                t_worker_exit_mono = t_early_exit_mono
                pg_worker_exit_epoch = pg_early_exit_epoch
                if worker_exit_state is None:
                    wait_remaining = (
                        max(MIN_EXIT_WAIT_S, worker_stop_bound_s - (time.monotonic() - t_sigterm_mono))
                        if t_sigterm_mono is not None
                        else worker_stop_bound_s
                    )
                    worker_exit_state = fault_env.docker.wait_exit('worker', timeout_s=wait_remaining)
                    if worker_exit_state is not None:
                        t_worker_exit_mono = time.monotonic()
                        pg_worker_exit_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)

                worker_exited = worker_exit_state is not None
                worker_exit_code = (
                    worker_exit_state.exit_code if worker_exit_state is not None else None
                )
                worker_after_state = (
                    worker_exit_state
                    if worker_exit_state is not None
                    else fault_env.docker.inspect('worker')
                )
                worker_restart_delta = worker_after_state.restart_count - worker_restart_base
                if worker_exit_state is not None:
                    fault_env.record_worker_exit(
                        'worker',
                        worker_exit_state,
                        expectation=ExitExpectation.CLEAN_STOP,
                    )

                stop_duration_s = (
                    round(t_worker_exit_mono - t_sigterm_mono, 3)
                    if (t_worker_exit_mono is not None and t_sigterm_mono is not None)
                    else None
                )
                exit_after_restore_s = (
                    round(t_worker_exit_mono - t_outage_end_mono, 3)
                    if (t_worker_exit_mono is not None and t_outage_end_mono is not None)
                    else None
                )

                reaper_after = fault_env.docker.inspect('reaper')
                reaper_running_after = reaper_after.running
                reaper_restart_delta = reaper_after.restart_count - reaper_restart_base

                # Verify every task outcome via public TaskHandle.get_async and perennial.monitoring.
                terminal_wait_s = max(
                    TERMINAL_WAIT_MIN_S,
                    timing.check_interval_s + TERMINAL_WAIT_MARGIN_S,
                )
                for handle in handles:
                    tid = str(handle.task_id)
                    expected_val = expected_payloads[tid]
                    read, detail, timed_out = await _wait_task_read_bounded(
                        handle,
                        timeout_s=terminal_wait_s,
                    )
                    if timed_out or detail is None:
                        never_terminal_count += 1
                        terminal_epochs_proven = False
                        completed_before_worker_exit_proven = False
                        task_summaries.append(
                            {'task_id': tid, 'status': 'TIMEOUT', 'timed_out': True},
                        )
                        continue

                    status = detail.task_row.status
                    attempts_count = len(detail.attempts)
                    rec_by = (
                        attempt_recorded_by_kind(detail.attempts[0].phases)
                        if detail.attempts
                        else None
                    )
                    term_epoch = task_terminal_epoch(detail)
                    if term_epoch is None:
                        terminal_epochs_proven = False
                        completed_before_worker_exit_proven = False
                    else:
                        if (
                            status == 'COMPLETED'
                            and pg_pre_restore_epoch is not None
                            and term_epoch < pg_pre_restore_epoch
                        ):
                            completed_during_outage = True
                        if (
                            pg_worker_exit_epoch is not None
                            and term_epoch > (pg_worker_exit_epoch + DB_CLOCK_SKEW_S)
                        ):
                            completed_before_worker_exit_proven = False

                    if status == 'COMPLETED':
                        completed_count += 1
                    if attempts_count == 1:
                        single_attempt_tasks_count += 1
                    if attempts_count == 1 and rec_by == 'worker':
                        worker_recorded_tasks_count += 1

                    matched_val = False
                    if isinstance(read, Ok) and isinstance(read.ok_value, Succeeded):
                        if read.ok_value.value == expected_val:
                            verified_results_count += 1
                            matched_val = True
                        else:
                            result_mismatches_count += 1
                    elif status == 'COMPLETED':
                        result_mismatches_count += 1

                    task_summaries.append(
                        {
                            'task_id': tid,
                            'status': status,
                            'attempts': attempts_count,
                            'recorded_by': rec_by,
                            'result_matched': matched_val,
                            'completed_epoch': term_epoch,
                        },
                    )
            except _OPERATIONAL_HARNESS_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'

        await _verify_row_cleanup(
            fault_env,
            row_id='L20',
            cleanup_errors=cleanup_errors,
            worker_spontaneous_expectation=(
                ExitExpectation.CLEAN_OR_FAIL_CLOSED
                if setup_error is not None or post_fault_error is not None
                else ExitExpectation.CLEAN_STOP
            ),
        )
        cleanup_done = True
    finally:
        if not cleanup_done:
            await _verify_row_cleanup(
                fault_env,
                row_id='L20',
                cleanup_errors=cleanup_errors,
                worker_spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )

    obs = L20Observation(
        expected_tasks=L20_TASK_COUNT,
        nominal_outage_s=nominal_outage_s,
        outage_tolerance_s=outage_tolerance_s,
        refuse_proxies_disabled_initial=refuse_proxies_disabled_initial,
        refuse_proxies_disabled_before_restore=refuse_proxies_disabled_before_restore,
        pre_outage_backends_connected=pre_outage_backends_connected,
        refuse_backends_dropped_to_zero=refuse_backends_dropped_to_zero,
        refuse_backends_zero_before_restore=refuse_backends_zero_before_restore,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        started_before_fault_proven=started_before_fault_proven,
        worker_running_before_sigterm=worker_running_before_sigterm,
        metrics_scraped_before_sigterm=metrics_scraped_before_sigterm,
        held_ends_before_sigterm=held_ends_before_sigterm,
        metrics_scraped_at_sigterm=metrics_scraped_at_sigterm,
        held_ends_at_sigterm=held_ends_at_sigterm,
        sigterm_offset_s=sigterm_offset_s,
        sigterm_offset_lower_bound_s=sigterm_lower_s,
        sigterm_offset_upper_bound_s=sigterm_upper_s,
        post_sigterm_outage_s=post_sigterm_outage_s,
        post_sigterm_outage_min_s=post_sigterm_min_s,
        actual_outage_s=actual_outage_s,
        outage_duration_tolerance_s=L20_OUTAGE_DURATION_TOLERANCE_S,
        outage_overflow_max_s=L20_OUTAGE_OVERFLOW_MAX_S,
        declared_tolerance_margin_s=L20_DECLARED_TOLERANCE_MARGIN_S,
        worker_stayed_running_until_restore=worker_stayed_running_until_restore,
        worker_entered_stopping_during_outage=worker_entered_stopping_during_outage,
        metrics_scraped_after_sigterm=metrics_scraped_after_sigterm,
        held_ends_after_sigterm_max=held_ends_after_sigterm_max,
        metrics_scraped_before_restore=metrics_scraped_before_restore,
        held_ends_before_restore=held_ends_before_restore,
        worker_exited=worker_exited,
        worker_exit_code=worker_exit_code,
        worker_restart_count=worker_restart_delta,
        stop_duration_s=stop_duration_s,
        worker_stop_bound_s=worker_stop_bound_s,
        exit_after_restore_s=exit_after_restore_s,
        reaper_running_after=reaper_running_after,
        reaper_restart_count=reaper_restart_delta,
        terminal_epochs_proven=terminal_epochs_proven,
        completed_during_outage=completed_during_outage,
        completed_before_worker_exit_proven=completed_before_worker_exit_proven,
        never_terminal_count=never_terminal_count,
        completed_count=completed_count,
        verified_results_count=verified_results_count,
        result_mismatches_count=result_mismatches_count,
        single_attempt_tasks_count=single_attempt_tasks_count,
        worker_recorded_tasks_count=worker_recorded_tasks_count,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l20_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        summary = (
            f'outage={actual_outage_s}s (sigterm@{sigterm_offset_s}s, post={post_sigterm_outage_s}s), '
            f'held={held_ends_before_sigterm}@{held_ends_at_sigterm}'
            f'->max={held_ends_after_sigterm_max}->pre_restore={held_ends_before_restore}'
            f'/{L20_TASK_COUNT}, '
            f'stopping_probe={worker_entered_stopping_during_outage}, '
            f'stayed_until_restore={worker_stayed_running_until_restore}, '
            f'exit={worker_exit_code} (stop={stop_duration_s}s<={worker_stop_bound_s:g}s, '
            f'after_restore={exit_after_restore_s}s), '
            f'completed={completed_count}/{L20_TASK_COUNT}, '
            f'verified={verified_results_count}/{L20_TASK_COUNT}, '
            f'single_att={single_attempt_tasks_count}/{L20_TASK_COUNT}, '
            f'restarts={worker_restart_delta}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L20',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'nominal_outage_s': nominal_outage_s,
            'actual_outage_s': actual_outage_s,
            'sigterm_offset_s': sigterm_offset_s,
            'post_sigterm_outage_s': post_sigterm_outage_s,
            'pre_outage_backends': pre_outage_backends,
            'post_cut_backends': post_cut_backends,
            'pre_restore_backends': pre_restore_backends,
            'held_ends_before_sigterm': held_ends_before_sigterm,
            'held_ends_at_sigterm': held_ends_at_sigterm,
            'held_ends_after_sigterm_max': held_ends_after_sigterm_max,
            'held_ends_before_restore': held_ends_before_restore,
            'worker_entered_stopping_during_outage': worker_entered_stopping_during_outage,
            'last_livez_body': last_livez_body,
            'last_readyz_body': last_readyz_body,
            'worker_stayed_running_until_restore': worker_stayed_running_until_restore,
            'worker_exit_code': worker_exit_code,
            'worker_restart_count': worker_restart_delta,
            'stop_duration_s': stop_duration_s,
            'worker_stop_bound_s': worker_stop_bound_s,
            'exit_after_restore_s': exit_after_restore_s,
            'pg_fault_start_epoch': pg_fault_start_epoch,
            'pg_pre_restore_epoch': pg_pre_restore_epoch,
            'pg_worker_exit_epoch': pg_worker_exit_epoch,
            'completed_during_outage': completed_during_outage,
            'completed_before_worker_exit_proven': completed_before_worker_exit_proven,
            'tasks': task_summaries,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=(
            ExitExpectation.CLEAN_OR_FAIL_CLOSED
            if setup_error is not None or post_fault_error is not None
            else ExitExpectation.CLEAN_STOP
        ),
    )
    if cleanup_errors:
        pytest.fail(
            f'L20: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errors}',
        )


# --------------------------------------------------------------------------- #
# L21: db.refuse longer than RB with ONLY held ends in the worker
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L21')
@pytest.mark.asyncio(loop_scope='session')
async def test_l21_past_regain_bound(fault_env: FaultEnv) -> None:
    """Fault Row L21 (``task-end-survives-outage/past-regain-bound``)."""
    started = time.monotonic()
    timing = fault_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    # The worker stops `self_stop_after` after its last confirmed beat. That beat can be up to one beat interval
    # older than the outage, so the exit can come that much earlier.
    regain_bound_s = timing.self_stop_after_s
    owner_gone_span_s = timing.owner_gone_span_s
    exit_lower_bound_s = max(
        ZERO_SECONDS_S,
        regain_bound_s - timing.runner_heartbeat_s - L21_EARLY_EXIT_MARGIN_S,
    )
    exit_upper_bound_s = (
        regain_bound_s
        + L21_LIVENESS_WATCH_INTERVAL_S
        + L21_EXIT_POLL_LAG_BOUND_S
        + L21_EXIT_UPPER_MARGIN_S
    )
    outage_cutoff_s = regain_bound_s + L21_OUTAGE_PAST_RB_EXTRA_S

    fault_label = (
        f'DB refusal (Toxiproxy enabled=False) longer than derived regain_bound={regain_bound_s:g}s '
        f'with ONLY {L21_TASK_COUNT} ISOLATED held ends in the worker'
    )
    invariant_label = (
        f'Worker exits {LIVENESS_LOCK_LOST_EXIT_CODE} within derived regain_bound '
        f'([{exit_lower_bound_s:g}s, {exit_upper_bound_s:g}s]); peer OWNER_GONE recovery '
        f'happens strictly after worker exit and after profile owner_gone_span={owner_gone_span_s:g}s, '
        'never before'
    )
    precondition_label = (
        f'Linux Docker Compose stack; profile={timing.name} '
        f'(derived regain_bound={regain_bound_s:g}s, '
        f'owner_gone_span={owner_gone_span_s:g}s, '
        f'running_stale={timing.running_stale_s:g}s)'
    )

    cleanup_errors: list[str] = []
    cleanup_done = False
    expected_task_ids: list[str] = []
    metrics_client = WorkerMetricsClient(
        fault_env.worker_metrics_url,
        timeout_s=METRICS_SCRAPE_TIMEOUT_S,
    )
    case_id = 'l21_past_rb'
    run_id = fault_env.new_run_id('l21')
    hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, outage_cutoff_s + HOLD_TIMEOUT_MARGIN_S)

    fault_env.clear_fault_injected()
    setup_error: str | None = None
    post_fault_error: str | None = None
    handles: list[TaskHandle[Any, Any]] = []
    pre_outage_backends: dict[str, int] = {}
    pre_outage_backends_connected = False
    mode_proven = False
    marker_ids_match_sent = False
    returning_markers_match_sent = False
    started_before_fault_proven = False
    pg_fault_start_epoch: float | None = None
    worker_restart_base = 0
    reaper_restart_base = 0

    refuse_proxies_disabled_initial = False
    refuse_proxies_disabled_at_exit_or_cutoff = False
    refuse_backends_dropped_to_zero = False
    refuse_backends_zero_while_alive = False
    post_cut_backends: dict[str, int] = {}
    last_alive_backends: dict[str, int] = {}
    post_exit_backends: dict[str, int] = {}
    metrics_scraped_before_exit = False
    held_ends_before_exit = 0
    ended_bodies_count_before_exit = 0
    live_tasks_at_fault = 0
    worker_exited_during_fault = False
    worker_exit_state: ContainerState | None = None
    time_to_worker_exit_s: float | None = None
    docker_finished_at_epoch: float | None = None
    docker_exit_elapsed_s: float | None = None
    exit_poll_lag_s: float | None = None
    pg_last_alive_epoch: float | None = None
    pg_worker_exit_epoch: float | None = None
    peer_recovered_while_worker_alive = False
    first_terminal_seen_while_alive_s: float | None = None
    outage_duration_s = ZERO_SECONDS_S

    worker_exit_code: int | None = None
    worker_restart_delta = 0
    reaper_running_after = False
    reaper_restart_delta = 0

    never_recovered_count = 0
    recovered_count = 0
    worker_crashed_count = 0
    single_attempt_tasks_count = 0
    recovery_recorded_tasks_count = 0
    owner_gone_evidence_count = 0
    owner_gone_lock_free_epochs_parsed_count = 0
    owner_gone_not_eligible_before_exit_count = 0
    owner_gone_terminal_after_span_count = 0
    beat_age_evidence_count = 0
    recovered_before_exit_count = 0
    recovered_in_ambiguous_exit_slice_count = 0
    recovered_after_exit_count = 0
    terminal_epochs_proven = True
    evidence_kinds: list[RecoveryEvidenceKind] = []
    task_summaries: list[dict[str, Any]] = []

    try:
        try:
            # Start worker alone first so reaper cannot steal any of the 2 ISOLATED tasks.
            await fault_env.start_worker_ready(prior_worker_expectation=ExitExpectation.FAIL_CLOSED)
            worker_restart_base = fault_env.docker.inspect('worker').restart_count

            for idx in range(L21_TASK_COUNT):
                sent = await send_task(fault_l21_regain_finalize, 
                    run_id=run_id,
                    case_id=case_id,
                    item_idx=idx,
                    hold_timeout_s=hold_timeout_s,
                )
                if not is_ok(sent):
                    raise _PreFaultSetupError(f'send_async[{idx}] failed: {sent}')
                handle = sent.ok_value
                handles.append(handle)
                expected_task_ids.append(str(handle.task_id))

            ready_markers: list[dict[str, Any]] = []
            for idx in range(L21_TASK_COUNT):
                try:
                    marker = fault_env.wait_marker(
                        run_id,
                        f'{case_id}_{idx:02d}_ready.json',
                        timeout_s=MARKER_READY_TIMEOUT_S,
                    )
                except TimeoutError as exc:
                    raise _PreFaultSetupError(f'ready marker {idx} timeout: {exc}') from exc
                ready_markers.append(marker)

            mode_proven = all(
                execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m) for m in ready_markers
            )
            marker_ids_match_sent = {str(m.get('task_id')) for m in ready_markers} == set(
                expected_task_ids,
            )

            started_epochs: list[float] = []
            for handle in handles:
                detail = await read_task_detail(instance.app, handle.task_id)
                att_start = task_attempt_started_epoch(detail) if detail is not None else None
                if att_start is None:
                    raise _PreFaultSetupError(
                        f'task {handle.task_id} had no public attempt.started_at before fault',
                    )
                started_epochs.append(att_start)

            # Now all tasks are RUNNING on worker; start peer reaper with zero PENDING tasks left.
            await fault_env.start_reaper_ready()
            reaper_restart_base = fault_env.docker.inspect('reaper').restart_count

            pre_outage_backends = _sample_app_backend_counts(
                fault_env.direct_db_url,
                app_names=WORKER_APP_NAMES,
            )
            pre_outage_backends_connected = all(
                pre_outage_backends.get(name, 0) >= 1 for name in WORKER_APP_NAMES
            )
            pg_fault_start_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
            started_before_fault_proven = (
                len(started_epochs) == L21_TASK_COUNT
                and all(ep < pg_fault_start_epoch for ep in started_epochs)
            )
        except AssertionError:
            raise
        except (_PreFaultSetupError, MonitoringReadError, Exception) as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            # Inject db.refuse on worker-pg and worker-session-pg; reaper keeps direct DB access.
            t_outage_start_mono = time.monotonic()
            t_outage_start_wall = time.time()
            for proxy_name in WORKER_PROXIES:
                fault_env.toxiproxy.set_enabled(proxy_name, False)
            refuse_proxies_disabled_initial = _proxies_disabled(fault_env)
            fault_env.mark_fault_injected(f'L21 db.refuse > RB={regain_bound_s:g}s (held ends only)')

            try:
                try:
                    refuse_backends_dropped_to_zero, post_cut_backends = await _wait_app_backends_zero(
                        fault_env.direct_db_url,
                        app_names=WORKER_APP_NAMES,
                        timeout_s=BACKEND_DRAIN_WAIT_S,
                    )

                    # Finish all task bodies immediately so ONLY held ends remain in the worker.
                    fault_env.write_gate(run_id, f'{case_id}_go')
                    returning_markers: list[dict[str, Any]] = []
                    for idx in range(L21_TASK_COUNT):
                        ret_marker = fault_env.wait_marker(
                            run_id,
                            f'{case_id}_{idx:02d}_returning.json',
                            timeout_s=MARKER_RETURNING_TIMEOUT_S,
                        )
                        returning_markers.append(ret_marker)
                    returning_markers_match_sent = {
                        str(m.get('task_id')) for m in returning_markers
                    } == set(expected_task_ids)

                    (
                        metrics_scraped_before_exit,
                        held_ends_before_exit,
                        ended_bodies_count_before_exit,
                    ) = await _wait_held_ends_and_bodies(
                        metrics_client,
                        task_name=L21_TASK_NAME,
                        expected=L21_TASK_COUNT,
                        timeout_s=HELD_ENDS_WAIT_TIMEOUT_S,
                    )
                    live_tasks_at_fault = await count_live_tasks(instance.app)

                    # Poll worker exit, live worker DB backends, and public task status together.
                    cutoff_mono = t_outage_start_mono + outage_cutoff_s
                    while True:
                        st = fault_env.docker.inspect('worker')
                        if not st.running:
                            worker_exited_during_fault = True
                            worker_exit_state = st
                            time_to_worker_exit_s = round(
                                time.monotonic() - t_outage_start_mono,
                                2,
                            )
                            pg_worker_exit_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
                            docker_finished_at_epoch = parse_docker_rfc3339_epoch(st.finished_at)
                            if docker_finished_at_epoch is not None:
                                docker_exit_elapsed_s = round(
                                    docker_finished_at_epoch - t_outage_start_wall,
                                    3,
                                )
                            if pg_last_alive_epoch is not None:
                                exit_poll_lag_s = round(
                                    pg_worker_exit_epoch - pg_last_alive_epoch,
                                    3,
                                )
                            break

                        # Sample worker DB backends while the worker is STILL ALIVE.
                        last_alive_backends = _sample_app_backend_counts(
                            fault_env.direct_db_url,
                            app_names=WORKER_APP_NAMES,
                        )
                        refuse_backends_zero_while_alive = all(
                            last_alive_backends.get(name, 0) == 0 for name in WORKER_APP_NAMES
                        )
                        pg_last_alive_epoch = fetch_pg_clock_epoch(fault_env.direct_db_url)
                        if not peer_recovered_while_worker_alive:
                            for handle in handles:
                                detail = await read_task_detail(instance.app, handle.task_id)
                                if (
                                    detail is not None
                                    and detail.task_row.status in TERMINAL_TASK_STATUSES
                                ):
                                    peer_recovered_while_worker_alive = True
                                    first_terminal_seen_while_alive_s = round(
                                        time.monotonic() - t_outage_start_mono,
                                        2,
                                    )
                                    break

                        remaining = cutoff_mono - time.monotonic()
                        if remaining <= ZERO_SECONDS_S:
                            break
                        await asyncio.sleep(min(L21_EXIT_POLL_S, remaining))

                    refuse_proxies_disabled_at_exit_or_cutoff = _proxies_disabled(fault_env)
                    post_exit_backends = _sample_app_backend_counts(
                        fault_env.direct_db_url,
                        app_names=WORKER_APP_NAMES,
                    )
                    outage_duration_s = round(time.monotonic() - t_outage_start_mono, 2)
                finally:
                    for proxy_name in WORKER_PROXIES:
                        try:
                            fault_env.toxiproxy.set_enabled(proxy_name, True)
                        except Exception as exc:
                            cleanup_errors.append(
                                f'L21 restore proxy {proxy_name!r}: {type(exc).__name__}: {exc}',
                            )

                worker_after_state = (
                    worker_exit_state
                    if worker_exit_state is not None
                    else fault_env.docker.inspect('worker')
                )
                worker_exit_code = (
                    worker_exit_state.exit_code if worker_exit_state is not None else None
                )
                worker_restart_delta = worker_after_state.restart_count - worker_restart_base
                if worker_exit_state is not None:
                    fault_env.record_worker_exit(
                        'worker',
                        worker_exit_state,
                        expectation=ExitExpectation.FAIL_CLOSED,
                    )

                # Wait for peer reaper recovery via public TaskHandle.get_async and perennial.monitoring.
                recovery_wait_s = (
                    max(owner_gone_span_s, timing.running_stale_s)
                    + timing.check_interval_s
                    + L21_RECOVERY_EXTRA_S
                )
                for handle in handles:
                    tid = str(handle.task_id)
                    read, detail, timed_out = await _wait_task_read_bounded(
                        handle,
                        timeout_s=recovery_wait_s,
                    )
                    if timed_out or detail is None:
                        never_recovered_count += 1
                        terminal_epochs_proven = False
                        task_summaries.append(
                            {'task_id': tid, 'status': 'TIMEOUT', 'timed_out': True},
                        )
                        continue

                    status = detail.task_row.status
                    attempts_count = len(detail.attempts)
                    rec_by = (
                        attempt_recorded_by_kind(detail.attempts[0].phases)
                        if detail.attempts
                        else None
                    )
                    term_epoch = task_terminal_epoch(detail)

                    if status in TERMINAL_TASK_STATUSES:
                        recovered_count += 1
                    if term_epoch is None:
                        terminal_epochs_proven = False
                    elif pg_worker_exit_epoch is not None:
                        if pg_last_alive_epoch is not None and term_epoch <= pg_last_alive_epoch:
                            recovered_before_exit_count += 1
                        elif term_epoch > pg_worker_exit_epoch:
                            recovered_after_exit_count += 1
                        else:
                            # Committed inside (pg_last_alive_epoch, pg_worker_exit_epoch]:
                            # unproven ordering -> INCONCLUSIVE, never false RED.
                            recovered_in_ambiguous_exit_slice_count += 1

                    error_code: str | None = detail.task_row.error_code
                    error_data: dict[str, Any] | None = None
                    if isinstance(read, Ok) and isinstance(read.ok_value, Failed):
                        task_err = read.ok_value.error
                        error_code = _extract_error_code_str(task_err)
                        if isinstance(task_err.data, dict):
                            error_data = task_err.data

                    evidence = classify_recovery_evidence(error_code, error_data)
                    evidence_kinds.append(evidence)
                    if status == 'FAILED' and error_code == 'ATTEMPT_LOST_WITH_WORKER':
                        worker_crashed_count += 1
                    if attempts_count == 1:
                        single_attempt_tasks_count += 1
                    if attempts_count == 1 and rec_by == 'recovery':
                        recovery_recorded_tasks_count += 1

                    lock_free_epoch: float | None = None
                    owner_gone_eligible_epoch: float | None = None
                    lock_free_to_terminal_s: float | None = None
                    if evidence is RecoveryEvidenceKind.OWNER_GONE:
                        owner_gone_evidence_count += 1
                        lock_free_epoch = parse_owner_gone_lock_free_epoch(error_data)
                        if lock_free_epoch is not None:
                            owner_gone_lock_free_epochs_parsed_count += 1
                            owner_gone_eligible_epoch = lock_free_epoch + owner_gone_span_s
                            if (
                                pg_worker_exit_epoch is not None
                                and owner_gone_eligible_epoch > pg_worker_exit_epoch
                            ):
                                owner_gone_not_eligible_before_exit_count += 1
                            if term_epoch is not None:
                                lock_free_to_terminal_s = round(term_epoch - lock_free_epoch, 3)
                                if term_epoch >= (
                                    owner_gone_eligible_epoch - L21_OWNER_GONE_SPAN_TOLERANCE_S
                                ):
                                    owner_gone_terminal_after_span_count += 1
                    elif evidence is RecoveryEvidenceKind.BEAT_AGE:
                        beat_age_evidence_count += 1

                    delta_after_exit_s = (
                        round(term_epoch - pg_worker_exit_epoch, 3)
                        if (term_epoch is not None and pg_worker_exit_epoch is not None)
                        else None
                    )
                    task_summaries.append(
                        {
                            'task_id': tid,
                            'status': status,
                            'error_code': error_code,
                            'evidence': evidence.value,
                            'attempts': attempts_count,
                            'recorded_by': rec_by,
                            'terminal_epoch': term_epoch,
                            'delta_after_worker_exit_s': delta_after_exit_s,
                            'lock_free_epoch': lock_free_epoch,
                            'owner_gone_eligible_epoch': owner_gone_eligible_epoch,
                            'lock_free_to_terminal_s': lock_free_to_terminal_s,
                        },
                    )

                reaper_after = fault_env.docker.inspect('reaper')
                reaper_running_after = reaper_after.running
                reaper_restart_delta = reaper_after.restart_count - reaper_restart_base
            except _OPERATIONAL_HARNESS_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'

        await _verify_row_cleanup(
            fault_env,
            row_id='L21',
            cleanup_errors=cleanup_errors,
            worker_spontaneous_expectation=(
                ExitExpectation.CLEAN_OR_FAIL_CLOSED
                if setup_error is not None or post_fault_error is not None
                else ExitExpectation.FAIL_CLOSED
            ),
        )
        cleanup_done = True
    finally:
        if not cleanup_done:
            await _verify_row_cleanup(
                fault_env,
                row_id='L21',
                cleanup_errors=cleanup_errors,
                worker_spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )

    obs = L21Observation(
        expected_tasks=L21_TASK_COUNT,
        regain_bound_s=regain_bound_s,
        owner_gone_span_s=owner_gone_span_s,
        exit_lower_bound_s=exit_lower_bound_s,
        exit_upper_bound_s=exit_upper_bound_s,
        outage_past_rb_min_extra_s=L21_OUTAGE_PAST_RB_EXTRA_S,
        outage_duration_s=outage_duration_s,
        refuse_proxies_disabled_initial=refuse_proxies_disabled_initial,
        refuse_proxies_disabled_at_exit_or_cutoff=refuse_proxies_disabled_at_exit_or_cutoff,
        pre_outage_backends_connected=pre_outage_backends_connected,
        refuse_backends_dropped_to_zero=refuse_backends_dropped_to_zero,
        refuse_backends_zero_while_alive=refuse_backends_zero_while_alive,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        returning_markers_match_sent=returning_markers_match_sent,
        started_before_fault_proven=started_before_fault_proven,
        metrics_scraped_before_exit=metrics_scraped_before_exit,
        held_ends_before_exit=held_ends_before_exit,
        ended_bodies_count_before_exit=ended_bodies_count_before_exit,
        live_tasks_at_fault=live_tasks_at_fault,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=worker_exit_code,
        worker_restart_count=worker_restart_delta,
        time_to_worker_exit_s=time_to_worker_exit_s,
        pg_worker_exit_epoch=pg_worker_exit_epoch,
        peer_recovered_while_worker_alive=peer_recovered_while_worker_alive,
        recovered_before_exit_count=recovered_before_exit_count,
        recovered_in_ambiguous_exit_slice_count=recovered_in_ambiguous_exit_slice_count,
        recovered_after_exit_count=recovered_after_exit_count,
        terminal_epochs_proven=terminal_epochs_proven,
        never_recovered_count=never_recovered_count,
        recovered_count=recovered_count,
        worker_crashed_count=worker_crashed_count,
        single_attempt_tasks_count=single_attempt_tasks_count,
        recovery_recorded_tasks_count=recovery_recorded_tasks_count,
        owner_gone_evidence_count=owner_gone_evidence_count,
        owner_gone_lock_free_epochs_parsed_count=owner_gone_lock_free_epochs_parsed_count,
        owner_gone_not_eligible_before_exit_count=owner_gone_not_eligible_before_exit_count,
        owner_gone_terminal_after_span_count=owner_gone_terminal_after_span_count,
        beat_age_evidence_count=beat_age_evidence_count,
        evidence_kinds=tuple(evidence_kinds),
        reaper_running_after=reaper_running_after,
        reaper_restart_count=reaper_restart_delta,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l21_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        summary = (
            f'held_only={held_ends_before_exit}/{live_tasks_at_fault} '
            f'(ended_bodies={ended_bodies_count_before_exit}), '
            f'exit={worker_exit_code}@{time_to_worker_exit_s}s '
            f'(docker={docker_exit_elapsed_s}s, lag={exit_poll_lag_s}s, '
            f'bound=[{exit_lower_bound_s:g},{exit_upper_bound_s:g}]s, RB={regain_bound_s:g}s), '
            f'peer_before_exit={peer_recovered_while_worker_alive or recovered_before_exit_count > 0} '
            f'(before={recovered_before_exit_count}, ambig={recovered_in_ambiguous_exit_slice_count}, '
            f'after={recovered_after_exit_count}), '
            f'owner_gone={owner_gone_evidence_count}/{L21_TASK_COUNT} '
            f'(span={owner_gone_span_s:g}s, inelig={owner_gone_not_eligible_before_exit_count}, '
            f'after_span={owner_gone_terminal_after_span_count}), '
            f'beat_age={beat_age_evidence_count}/{L21_TASK_COUNT}, '
            f'restarts={worker_restart_delta}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L21',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'regain_bound_s': regain_bound_s,
            'owner_gone_span_s': owner_gone_span_s,
            'running_stale_s': timing.running_stale_s,
            'exit_lower_bound_s': exit_lower_bound_s,
            'exit_upper_bound_s': exit_upper_bound_s,
            'outage_duration_s': outage_duration_s,
            'pre_outage_backends': pre_outage_backends,
            'post_cut_backends': post_cut_backends,
            'last_alive_backends': last_alive_backends,
            'post_exit_backends': post_exit_backends,
            'refuse_backends_zero_while_alive': refuse_backends_zero_while_alive,
            'returning_markers_match_sent': returning_markers_match_sent,
            'held_ends_before_exit': held_ends_before_exit,
            'ended_bodies_count_before_exit': ended_bodies_count_before_exit,
            'live_tasks_at_fault': live_tasks_at_fault,
            'worker_exited_during_fault': worker_exited_during_fault,
            'worker_exit_code': worker_exit_code,
            'worker_restart_count': worker_restart_delta,
            'time_to_worker_exit_s': time_to_worker_exit_s,
            'docker_finished_at_epoch': docker_finished_at_epoch,
            'docker_exit_elapsed_s': docker_exit_elapsed_s,
            'exit_poll_lag_s': exit_poll_lag_s,
            'pg_fault_start_epoch': pg_fault_start_epoch,
            'pg_last_alive_epoch': pg_last_alive_epoch,
            'pg_worker_exit_epoch': pg_worker_exit_epoch,
            'peer_recovered_while_worker_alive': peer_recovered_while_worker_alive,
            'first_terminal_seen_while_alive_s': first_terminal_seen_while_alive_s,
            'recovered_before_exit_count': recovered_before_exit_count,
            'recovered_in_ambiguous_exit_slice_count': recovered_in_ambiguous_exit_slice_count,
            'recovered_after_exit_count': recovered_after_exit_count,
            'owner_gone_evidence_count': owner_gone_evidence_count,
            'owner_gone_lock_free_epochs_parsed_count': owner_gone_lock_free_epochs_parsed_count,
            'owner_gone_not_eligible_before_exit_count': owner_gone_not_eligible_before_exit_count,
            'owner_gone_terminal_after_span_count': owner_gone_terminal_after_span_count,
            'beat_age_evidence_count': beat_age_evidence_count,
            'tasks': task_summaries,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=(
            ExitExpectation.CLEAN_OR_FAIL_CLOSED
            if setup_error is not None or post_fault_error is not None
            else ExitExpectation.FAIL_CLOSED
        ),
    )
    if cleanup_errors:
        pytest.fail(
            f'L21: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errors}',
        )
