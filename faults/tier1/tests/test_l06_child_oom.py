"""Fault Row L6: Child OOM containment (``crash-at-most-once/oom`` & ``child-containment/oom``).

Runs strictly inside the memory-capped ``worker-oom`` Linux container
(``mem_limit: 1024m``, ``memswap_limit: 1024m`` -> swap=0, ``memory.oom.group=0``).
Before enqueuing any allocating task, verifies both Docker ``HostConfig`` memory/swap
limits and Linux cgroup v2 ``memory.max`` / ``memory.swap.max == 0`` /
``memory.oom.group == 0``; if any safety precondition is unmet, records ``NOT_EXERCISED``
without allocating memory.

Exercises two independent sub-cases on the same surviving ``worker-oom`` container:
1. ``isolated_oom_siblings_survive``: 1 rogue ``ISOLATED`` child allocates touched
   16 MiB pages until Linux cgroup OOM kills it while 3 healthy ``ISOLATED`` siblings
   run concurrently on distinct PIDs. Proves immediate ``FAILED (WORKER_CRASHED)``
   (1 attempt, 1 start marker, ``recorded_by='worker'``), cgroup ``oom_kill >= +1``
   with ``oom_group_kill == 0``, ``horsies_worker_children_replaced_total{execution="ISOLATED"} >= +1``,
   worker survival (``0`` restarts, ``OOMKilled=False``, head/tail ``/livez`` + ``/readyz`` 200),
   all 3 siblings remaining alive and completing on their unchanged original child PIDs,
   and a follow-up ``ISOLATED`` ``fault_echo`` completing cleanly.
2. ``shared_async_oom_all_seats_lost``: 1 rogue + 3 healthy neighbor ``SHARED_ASYNC``
   tasks proven co-located on one single child OS PID. Rogue triggers cgroup OOM kill of
   that shared child -> proves ALL 4 co-located tasks fail ``FAILED (WORKER_CRASHED)``
   immediately (1 attempt and 1 start marker each, ``recorded_by='worker'``), cgroup
   ``oom_kill >= +1`` with ``oom_group_kill == 0``,
   ``horsies_worker_children_replaced_total{execution="SHARED_ASYNC"} >= +1``, worker
   survival, and a follow-up ``SHARED_ASYNC`` task completing on a strictly new child PID.
"""

from __future__ import annotations

import asyncio
import http.client
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Final

import psycopg
import pytest

from horsies import (
    Err,
    Failed,
    Ok,
    ReadDatabaseError,
    ReadResult,
    ReadWaitTimeout,
    Succeeded,
    TaskError,
    TaskHandle,
    is_ok,
)
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.instance import (
    fault_echo,
    fault_l6_neighbor_shared_async,
    fault_l6_oom_isolated,
    fault_l6_oom_shared_async,
    fault_l6_shared_async_echo,
    fault_l6_sibling_isolated,
)
from faults.tier1.harness.db import (
    fetch_pg_clock_epoch,
    list_app_backend_pids,
    terminate_app_backends_and_wait,
    wait_for_app_connection,
)
from faults.tier1.harness.docker_ctl import (
    CgroupMemorySnapshot,
    ChildProcState,
    ContainerMemoryLimits,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import WorkerMetricsClient, parse_children_replaced
from faults.tier1.harness.public_api import (
    MIN_WAIT_SLICE_MS,
    TERMINAL_TASK_STATUSES,
    TRANSIENT_READ_RETRY_S,
    MonitoringReadError,
    read_task_detail,
    task_attempt_started_epoch,
    wait_worker_state_published,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L6IsolatedSubcaseObservation,
    L6Observation,
    L6SharedAsyncSubcaseObservation,
    TaskExecutionKind,
    attempt_recorded_by_kind,
    decide_l06_verdict,
    evaluate_l06_isolated_subcase,
    evaluate_l06_shared_async_subcase,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import (
    DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    READY_CLOCK_SKEW_S,
    FaultEnv,
)

L6_SERVICE: Final = 'worker-oom'
L6_WORKER_APP_NAMES: Final[tuple[str, ...]] = ('fault_worker_oom', 'fault_worker_oom_session')
L6_METRICS_URL: Final = 'http://worker-oom:9100'
L6_MAX_SAFE_MEMORY_LIMIT_BYTES: Final = 2 * 1024 * 1024 * 1024
L6_ISOLATED_SIBLING_COUNT: Final = 3
L6_SHARED_ASYNC_NEIGHBOR_COUNT: Final = 3
L6_ALLOC_HEADROOM_MIB: Final = 256
L6_ROGUE_MAX_WALL_S: Final = 25.0
L6_OOM_WATCHDOG_S: Final = 35.0
# Strictly below running_stale_s on both fast (50s) and default-bounds (300s) so only
# immediate child-exit crash detection (not stale recovery) passes.
L6_IMMEDIATE_CRASH_BOUND_S: Final = 20.0
L6_HOLD_TIMEOUT_S: Final = 90.0
L6_READY_TIMEOUT_S: Final = 45.0
L6_POLL_INTERVAL_S: Final = 0.25
L6_LIVEZ_SAMPLE_INTERVAL_S: Final = 1.0
L6_LIVEZ_COVERAGE_RATIO: Final = 0.5
L6_MIN_LIVEZ_SAMPLES_FLOOR: Final = 2
L6_METRICS_TIMEOUT_S: Final = 1.5
L6_METRICS_READY_TIMEOUT_S: Final = 10.0
L6_METRICS_READY_POLL_S: Final = 0.2
L6_CHILD_REPLACE_WAIT_S: Final = 10.0
L6_CHILD_REPLACE_POLL_S: Final = 0.2
L6_SIBLING_COMPLETE_TIMEOUT_S: Final = 30.0
L6_FOLLOWUP_TIMEOUT_S: Final = 30.0
L6_RESULT_WAIT_SLICE_MAX_MS: Final = 1_000
L6_BACKEND_DRAIN_WAIT_S: Final = 10.0
L6_HTTP_OK: Final = 200


class _PreFaultSetupError(RuntimeError):
    """Typed harness failure raised strictly before releasing an OOM allocation gate."""


_L6_PROBE_ERRORS: Final = (
    http.client.HTTPException,
    OSError,
    TimeoutError,
    RuntimeError,
)
_L6_OPERATIONAL_ERRORS: Final = (
    _PreFaultSetupError,
    MonitoringReadError,
    psycopg.Error,
    http.client.HTTPException,
    OSError,
    TimeoutError,
    RuntimeError,
)


def _verify_cgroup_safety(
    limits: ContainerMemoryLimits,
    cgroup: CgroupMemorySnapshot,
) -> tuple[bool, str]:
    """Verify hard Linux cgroup v2 memory cap, swap=0, and single-process OOM kill. Pure."""
    if limits.memory_bytes <= 0:
        return False, f'HostConfig.Memory is uncapped ({limits.memory_bytes})'
    if limits.memory_bytes > L6_MAX_SAFE_MEMORY_LIMIT_BYTES:
        return (
            False,
            f'HostConfig.Memory={limits.memory_bytes} exceeds safety ceiling '
            f'{L6_MAX_SAFE_MEMORY_LIMIT_BYTES}',
        )
    if limits.memory_swap_bytes != limits.memory_bytes:
        return (
            False,
            f'HostConfig.MemorySwap={limits.memory_swap_bytes} != '
            f'Memory={limits.memory_bytes} (swap not disabled)',
        )
    if cgroup.memory_max_bytes is None or cgroup.memory_max_bytes != limits.memory_bytes:
        return (
            False,
            f'cgroup memory.max={cgroup.memory_max_bytes} != '
            f'HostConfig.Memory={limits.memory_bytes}',
        )
    if cgroup.swap_max_bytes != 0:
        return False, f'cgroup memory.swap.max={cgroup.swap_max_bytes} != 0'
    if cgroup.oom_group != 0:
        return (
            False,
            f'cgroup memory.oom.group={cgroup.oom_group} != 0 (would kill whole container)',
        )
    return True, 'ok'


def _compute_min_livez_samples(
    window_s: float,
    *,
    interval_s: float = L6_LIVEZ_SAMPLE_INTERVAL_S,
) -> int:
    """Derive minimum ``/livez`` sample count from ``window_s`` and ``interval_s``. Pure."""
    if interval_s <= 0.0:
        raise ValueError(f'interval_s must be > 0, got {interval_s}')
    return max(
        L6_MIN_LIVEZ_SAMPLES_FLOOR,
        int((max(0.0, window_s) / interval_s) * L6_LIVEZ_COVERAGE_RATIO),
    )


def _extract_error_code_str(task_err: TaskError[Any]) -> str | None:
    code = task_err.code
    if code is None:
        return None
    if hasattr(code, 'value'):
        return str(code.value)
    return str(code)


def _sample_livez_ok(metrics_client: WorkerMetricsClient) -> bool:
    try:
        return metrics_client.get_livez().status == L6_HTTP_OK
    except _L6_PROBE_ERRORS:
        return False


def _sample_livez_and_readyz_ok(metrics_client: WorkerMetricsClient) -> bool:
    try:
        return (
            metrics_client.get_livez().status == L6_HTTP_OK
            and metrics_client.get_readyz().status == L6_HTTP_OK
        )
    except _L6_PROBE_ERRORS:
        return False


async def _wait_metrics_text_ready(
    metrics_client: WorkerMetricsClient,
    *,
    timeout_s: float = L6_METRICS_READY_TIMEOUT_S,
) -> str:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while True:
        try:
            return await asyncio.to_thread(metrics_client.get_metrics_text)
        except _L6_PROBE_ERRORS as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise _PreFaultSetupError(
                    f'{L6_SERVICE} /metrics not ready within {timeout_s}s: {last_err}',
                ) from exc
            await asyncio.sleep(L6_METRICS_READY_POLL_S)


async def _wait_single_task_bounded(
    handle: TaskHandle[Any, Any],
    *,
    timeout_s: float,
) -> tuple[ReadResult[Any, TaskError[Any]] | None, TaskDetail | None, bool]:
    deadline = time.monotonic() + timeout_s
    last_read: ReadResult[Any, TaskError[Any]] | None = None
    while True:
        remaining_s = deadline - time.monotonic()
        if remaining_s <= 0.0:
            detail = await read_task_detail(instance.app, handle.task_id)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                return last_read, detail, False
            return last_read, detail, True
        wait_ms = min(L6_RESULT_WAIT_SLICE_MAX_MS, max(MIN_WAIT_SLICE_MS, int(remaining_s * 1_000)))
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
                    min(TRANSIENT_READ_RETRY_S, max(0.0, deadline - time.monotonic())),
                )
            case Err():
                detail = await read_task_detail(instance.app, handle.task_id)
                is_term = detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES
                return read, detail, not is_term


async def _start_worker_oom_ready(
    fault_env: FaultEnv,
    *,
    metrics_client: WorkerMetricsClient,
) -> None:
    """Start ``worker-oom`` alone and wait for DB backends, state snapshot, and ``/metrics``."""
    for svc in ('worker', 'reaper', L6_SERVICE):
        if fault_env.docker.has_service(svc) and fault_env.docker.inspect(svc).running:
            fault_env.stop_service_recorded(
                svc,
                running_expectation=ExitExpectation.CLEAN_STOP,
                spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )

    since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
    fault_env.docker.start(L6_SERVICE)
    fault_env.started_services.add(L6_SERVICE)

    for app_name in L6_WORKER_APP_NAMES:
        wait_for_app_connection(
            fault_env.direct_db_url,
            application_name=app_name,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )

    state = fault_env.docker.inspect(L6_SERVICE)
    if not state.running:
        raise _PreFaultSetupError(
            f'{L6_SERVICE} exited during startup (exit_code={state.exit_code})',
        )
    await wait_worker_state_published(
        instance.app,
        hostname=state.hostname,
        since_utc=since_utc,
        timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    )
    await _wait_metrics_text_ready(metrics_client)
    if not await asyncio.to_thread(_sample_livez_and_readyz_ok, metrics_client):
        raise _PreFaultSetupError(f'{L6_SERVICE} /livez or /readyz did not return 200 at startup')


async def _cleanup_worker_oom(
    fault_env: FaultEnv,
    *,
    cleanup_errors: list[str],
    watchdog_killed: bool,
) -> None:
    """Stop ``worker-oom`` cleanly and verify zero lingering worker-oom DB backends."""
    try:
        if fault_env.docker.has_service(L6_SERVICE):
            st = fault_env.docker.inspect(L6_SERVICE)
            if st.running:
                fault_env.stop_service_recorded(
                    L6_SERVICE,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            else:
                exp = (
                    ExitExpectation.INJECTED_SIGKILL
                    if watchdog_killed
                    else ExitExpectation.CLEAN_OR_FAIL_CLOSED
                )
                fault_env.record_worker_exit(L6_SERVICE, st, expectation=exp)
    except _L6_OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'stop {L6_SERVICE}: {type(exc).__name__}: {exc}')

    for app_name in L6_WORKER_APP_NAMES:
        try:
            if list_app_backend_pids(fault_env.direct_db_url, application_name=app_name):
                drained = terminate_app_backends_and_wait(
                    fault_env.direct_db_url,
                    application_name=app_name,
                    timeout_s=L6_BACKEND_DRAIN_WAIT_S,
                )
                if not drained:
                    cleanup_errors.append(f'backends still active for {app_name}')
        except _L6_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'drain {app_name}: {type(exc).__name__}: {exc}')


async def _wait_children_replaced_and_proc_gone(
    fault_env: FaultEnv,
    *,
    metrics_client: WorkerMetricsClient,
    execution: str,
    replaced_before: int,
    killed_pid: int,
) -> tuple[int, ChildProcState, int, int]:
    """Wait briefly after task crash record for replacement child spawn and PID disappearance."""
    deadline = time.monotonic() + L6_CHILD_REPLACE_WAIT_S
    replaced_delta = 0
    proc_state = ChildProcState.NOT_SAMPLED
    scrape_ok = 0
    scrape_fail = 0
    while True:
        proc_state = fault_env.docker.sample_proc_state(L6_SERVICE, killed_pid)
        try:
            mtext = await asyncio.to_thread(metrics_client.get_metrics_text)
            scrape_ok += 1
            replaced_delta = (
                parse_children_replaced(mtext, execution=execution) - replaced_before
            )
        except _L6_PROBE_ERRORS:
            scrape_fail += 1
        if replaced_delta >= 1 and proc_state is ChildProcState.GONE:
            return replaced_delta, proc_state, scrape_ok, scrape_fail
        if time.monotonic() >= deadline:
            return replaced_delta, proc_state, scrape_ok, scrape_fail
        await asyncio.sleep(L6_CHILD_REPLACE_POLL_S)


async def _run_isolated_subcase(
    fault_env: FaultEnv,
    *,
    run_id: str,
    metrics_client: WorkerMetricsClient,
    max_alloc_mib: int,
    expected_task_ids: list[str],
) -> tuple[L6IsolatedSubcaseObservation, dict[str, Any]]:
    """Sub-case 1: rogue ISOLATED child OOM while 3 healthy ISOLATED siblings survive."""
    fault_env.clear_fault_injected()
    rogue_case = 'iso_rogue'
    sib_cases = [f'iso_sib_{i}' for i in range(L6_ISOLATED_SIBLING_COUNT)]
    all_ready_names = [f'{rogue_case}_ready.json', *(f'{c}_ready.json' for c in sib_cases)]

    sent_rogue = await fault_l6_oom_isolated.send_async(
        run_id=run_id,
        case_id=rogue_case,
        hold_timeout_s=L6_HOLD_TIMEOUT_S,
        max_alloc_mib=max_alloc_mib,
        max_wall_s=L6_ROGUE_MAX_WALL_S,
    )
    if not is_ok(sent_rogue):
        raise _PreFaultSetupError(f'send_async rogue isolated failed: {sent_rogue}')
    rogue_handle = sent_rogue.ok_value
    rogue_tid = str(rogue_handle.task_id)
    expected_task_ids.append(rogue_tid)

    sib_handles: list[TaskHandle[Any, Any]] = []
    for sib_case in sib_cases:
        sent_sib = await fault_l6_sibling_isolated.send_async(
            run_id=run_id,
            case_id=sib_case,
            hold_timeout_s=L6_HOLD_TIMEOUT_S,
        )
        if not is_ok(sent_sib):
            raise _PreFaultSetupError(f'send_async sibling {sib_case} failed: {sent_sib}')
        sib_handles.append(sent_sib.ok_value)
        expected_task_ids.append(str(sent_sib.ok_value.task_id))

    try:
        ready_markers = fault_env.wait_all_markers(
            run_id,
            all_ready_names,
            timeout_s=L6_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        for sib_case in sib_cases:
            fault_env.write_gate(run_id, f'{sib_case}_finish')
        raise _PreFaultSetupError(f'isolated ready markers timeout: {exc}') from exc

    rogue_marker = ready_markers[f'{rogue_case}_ready.json']
    sib_markers = [ready_markers[f'{c}_ready.json'] for c in sib_cases]
    all_markers = [rogue_marker, *sib_markers]
    all_expected_tids = [rogue_tid, *(str(h.task_id) for h in sib_handles)]

    mode_proven = all(
        execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m) for m in all_markers
    )
    marker_ids_match_sent = all(
        str(m.get('task_id')) == expected_tid
        for m, expected_tid in zip(all_markers, all_expected_tids, strict=True)
    )
    rogue_pid = int(rogue_marker['pid'])
    sib_pids = [int(m['pid']) for m in sib_markers]
    all_pids = [rogue_pid, *sib_pids]
    distinct_pids_count = len(set(all_pids))
    parent_pids = {int(m['ppid']) for m in all_markers}
    parent_pid_shared = len(parent_pids) == 1 and next(iter(parent_pids)) > 1
    worker_parent_pid = next(iter(parent_pids)) if parent_pid_shared else -1

    pg_before_fault = fetch_pg_clock_epoch(fault_env.direct_db_url)
    started_before_checks: list[bool] = []
    for h in [rogue_handle, *sib_handles]:
        detail = await read_task_detail(instance.app, h.task_id)
        att_start = task_attempt_started_epoch(detail) if detail is not None else None
        started_before_checks.append(att_start is not None and att_start < pg_before_fault)
    started_before_fault_proven = all(started_before_checks)

    cg_before = fault_env.docker.read_cgroup_memory(L6_SERVICE)
    worker_state_before = fault_env.docker.inspect(L6_SERVICE)
    container_pid_before = worker_state_before.pid
    restart_base = worker_state_before.restart_count
    pre_metrics = await _wait_metrics_text_ready(metrics_client)
    replaced_before = parse_children_replaced(pre_metrics, execution='ISOLATED')

    worker_running_throughout = True
    worker_container_exited_oom = False
    docker_state_oom_killed = False
    worker_parent_proc_state_after = ChildProcState.NOT_SAMPLED
    worker_container_pid_unchanged = False
    worker_exit_code: int | None = None
    watchdog_triggered = False
    livez_attempts = 0
    livez_ok = 0
    metrics_scrape_ok = 0
    metrics_scrape_fail = 0
    rogue_detail: TaskDetail | None = None
    rogue_time_to_terminal_s: float | None = None

    async def _sample_livez() -> None:
        nonlocal livez_attempts, livez_ok
        ok = await asyncio.to_thread(_sample_livez_ok, metrics_client)
        livez_attempts += 1
        if ok:
            livez_ok += 1

    try:
        # Head /livez sample right before releasing rogue allocation gate.
        await _sample_livez()
        last_livez_mono = time.monotonic()

        t_go = time.monotonic()
        fault_env.write_gate(run_id, f'{rogue_case}_go')
        fault_env.mark_fault_injected(
            f'L6 isolated rogue OOM pid={rogue_pid} beside {len(sib_pids)} healthy siblings',
        )

        watchdog_deadline = t_go + L6_OOM_WATCHDOG_S
        while True:
            st = fault_env.docker.inspect(L6_SERVICE)
            if not st.running:
                worker_running_throughout = False
                worker_exit_code = st.exit_code
                docker_state_oom_killed = fault_env.docker.inspect_memory_limits(
                    L6_SERVICE,
                ).oom_killed
                worker_container_exited_oom = docker_state_oom_killed
                break

            detail = await read_task_detail(instance.app, rogue_handle.task_id)
            if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                rogue_detail = detail
                rogue_time_to_terminal_s = round(time.monotonic() - t_go, 3)
                break

            now = time.monotonic()
            if (now - last_livez_mono) >= L6_LIVEZ_SAMPLE_INTERVAL_S:
                await _sample_livez()
                last_livez_mono = time.monotonic()

            if now >= watchdog_deadline:
                watchdog_triggered = True
                fault_env.docker.kill(L6_SERVICE, signal_name='SIGKILL', allow_not_running=True)
                break

            await asyncio.sleep(L6_POLL_INTERVAL_S)

        poll_window_s = round(time.monotonic() - t_go, 3)
        if worker_running_throughout and not watchdog_triggered:
            await _sample_livez()

        oom_kill_delta = 0
        oom_group_kill_delta = 0
        children_replaced_delta = 0
        rogue_proc_state_after = ChildProcState.NOT_SAMPLED
        sibling_proc_states_after: tuple[ChildProcState, ...] = tuple(
            ChildProcState.NOT_SAMPLED for _ in sib_pids
        )
        worker_running_after = False
        worker_restart_delta = 0
        worker_livez_and_readyz_ok_after = False
        siblings_completed_count = 0
        siblings_value_matched_count = 0
        siblings_single_attempt_count = 0
        siblings_same_pid_count = 0
        followup_isolated_succeeded = False

        if worker_running_throughout and not watchdog_triggered:
            cg_after = fault_env.docker.read_cgroup_memory(L6_SERVICE)
            oom_kill_delta = cg_after.oom_kill_events - cg_before.oom_kill_events
            oom_group_kill_delta = cg_after.oom_group_kill_events - cg_before.oom_group_kill_events

            (
                children_replaced_delta,
                rogue_proc_state_after,
                s_ok,
                s_fail,
            ) = await _wait_children_replaced_and_proc_gone(
                fault_env,
                metrics_client=metrics_client,
                execution='ISOLATED',
                replaced_before=replaced_before,
                killed_pid=rogue_pid,
            )
            metrics_scrape_ok += s_ok
            metrics_scrape_fail += s_fail

            # Sample all 3 sibling PIDs BEFORE releasing their finish gates -> must still be RUNNING!
            sibling_proc_states_after = tuple(
                fault_env.docker.sample_proc_state(L6_SERVICE, spid) for spid in sib_pids
            )

            # Release sibling finish gates and verify all 3 complete on their unchanged PIDs.
            for sib_case in sib_cases:
                fault_env.write_gate(run_id, f'{sib_case}_finish')

            for sib_case, sib_handle, orig_pid in zip(
                sib_cases,
                sib_handles,
                sib_pids,
                strict=True,
            ):
                s_read, s_detail, s_timed_out = await _wait_single_task_bounded(
                    sib_handle,
                    timeout_s=L6_SIBLING_COMPLETE_TIMEOUT_S,
                )
                expected_val = f'l6_sibling_ok:{sib_case}'
                if not s_timed_out and s_detail is not None:
                    if s_detail.task_row.status == 'COMPLETED':
                        siblings_completed_count += 1
                    if len(s_detail.attempts) == 1:
                        siblings_single_attempt_count += 1
                    if (
                        isinstance(s_read, Ok)
                        and isinstance(s_read.ok_value, Succeeded)
                        and s_read.ok_value.value == expected_val
                    ):
                        siblings_value_matched_count += 1
                fin_marker = fault_env.read_marker_if_exists(run_id, f'{sib_case}_finishing.json')
                if fin_marker is not None and int(fin_marker.get('pid', -1)) == orig_pid:
                    siblings_same_pid_count += 1

            # Follow-up ISOLATED task proves replaced slot works cleanly on surviving worker-oom.
            followup_label = f'l6_iso_followup:{run_id}'
            sent_followup = await fault_echo.send_async(label=followup_label)
            if is_ok(sent_followup):
                f_handle = sent_followup.ok_value
                expected_task_ids.append(str(f_handle.task_id))
                f_read, f_detail, f_timed_out = await _wait_single_task_bounded(
                    f_handle,
                    timeout_s=L6_FOLLOWUP_TIMEOUT_S,
                )
                followup_isolated_succeeded = (
                    not f_timed_out
                    and f_detail is not None
                    and f_detail.task_row.status == 'COMPLETED'
                    and isinstance(f_read, Ok)
                    and isinstance(f_read.ok_value, Succeeded)
                    and f_read.ok_value.value == followup_label
                )

            st_after = fault_env.docker.inspect(L6_SERVICE)
            worker_running_after = st_after.running
            worker_container_pid_unchanged = (
                st_after.running and container_pid_before > 0 and st_after.pid == container_pid_before
            )
            if not st_after.running and worker_exit_code is None:
                worker_exit_code = st_after.exit_code
            worker_restart_delta = st_after.restart_count - restart_base
            # On cgroup v2, containerd sets Docker State.OOMKilled=True whenever ANY child
            # inside the cgroup triggers memory.events oom_kill even while the container keeps
            # running. Record raw State.OOMKilled diagnostically; parent OOM is only when the
            # container actually exited with OOMKilled=True.
            docker_state_oom_killed = fault_env.docker.inspect_memory_limits(L6_SERVICE).oom_killed
            worker_container_exited_oom = (not st_after.running) and docker_state_oom_killed
            if worker_running_after:
                if worker_parent_pid > 1:
                    worker_parent_proc_state_after = fault_env.docker.sample_proc_state(
                        L6_SERVICE,
                        worker_parent_pid,
                    )
                worker_livez_and_readyz_ok_after = await asyncio.to_thread(
                    _sample_livez_and_readyz_ok,
                    metrics_client,
                )
    finally:
        # Always release sibling gates so nothing hangs on teardown.
        for sib_case in sib_cases:
            fault_env.write_gate(run_id, f'{sib_case}_finish')

    rogue_read: ReadResult[Any, TaskError[Any]] | None = None
    if rogue_detail is None:
        rogue_detail = await read_task_detail(instance.app, rogue_handle.task_id)
    if rogue_detail is not None and rogue_detail.task_row.status in TERMINAL_TASK_STATUSES:
        rogue_read = await rogue_handle.get_async(wait_ms=MIN_WAIT_SLICE_MS)

    rogue_status = rogue_detail.task_row.status if rogue_detail is not None else None
    rogue_error_code = rogue_detail.task_row.error_code if rogue_detail is not None else None
    if isinstance(rogue_read, Ok) and isinstance(rogue_read.ok_value, Failed):
        rogue_error_code = _extract_error_code_str(rogue_read.ok_value.error)
    rogue_attempts_count = len(rogue_detail.attempts) if rogue_detail is not None else 0
    rogue_recorded_by = (
        attempt_recorded_by_kind(rogue_detail.attempts[0].phases)
        if rogue_detail is not None and rogue_detail.attempts
        else None
    )
    rogue_start_markers_count = len(fault_env.read_jsonl(run_id, f'{rogue_case}_starts.jsonl'))
    min_livez_samples = _compute_min_livez_samples(poll_window_s)

    obs = L6IsolatedSubcaseObservation(
        expected_siblings=L6_ISOLATED_SIBLING_COUNT,
        immediate_crash_bound_s=L6_IMMEDIATE_CRASH_BOUND_S,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        distinct_pids_count=distinct_pids_count,
        parent_pid_shared=parent_pid_shared,
        started_before_fault_proven=started_before_fault_proven,
        worker_running_throughout=worker_running_throughout,
        worker_running_after=worker_running_after,
        worker_container_exited_oom=worker_container_exited_oom,
        worker_parent_proc_state_after=worker_parent_proc_state_after,
        worker_container_pid_unchanged=worker_container_pid_unchanged,
        worker_exit_code=worker_exit_code,
        worker_restart_count=worker_restart_delta,
        watchdog_triggered=watchdog_triggered,
        oom_kill_delta=oom_kill_delta,
        oom_group_kill_delta=oom_group_kill_delta,
        metrics_scrape_ok_count=metrics_scrape_ok,
        metrics_scrape_failed_count=metrics_scrape_fail,
        children_replaced_delta=children_replaced_delta,
        worker_livez_attempts=livez_attempts,
        worker_livez_ok=livez_ok,
        min_worker_livez_samples=min_livez_samples,
        worker_livez_and_readyz_ok_after=worker_livez_and_readyz_ok_after,
        rogue_status=rogue_status,
        rogue_error_code=rogue_error_code,
        rogue_attempts_count=rogue_attempts_count,
        rogue_start_markers_count=rogue_start_markers_count,
        rogue_recorded_by=rogue_recorded_by,
        rogue_time_to_terminal_s=rogue_time_to_terminal_s,
        rogue_proc_state_after=rogue_proc_state_after,
        sibling_proc_states_after=sibling_proc_states_after,
        siblings_completed_count=siblings_completed_count,
        siblings_value_matched_count=siblings_value_matched_count,
        siblings_single_attempt_count=siblings_single_attempt_count,
        siblings_same_pid_count=siblings_same_pid_count,
        followup_isolated_succeeded=followup_isolated_succeeded,
    )
    metrics = {
        'baseline_memory_current_bytes': cg_before.memory_current_bytes,
        'worker_parent_pid': worker_parent_pid,
        'worker_parent_proc_state_after': worker_parent_proc_state_after.value,
        'worker_container_pid_unchanged': worker_container_pid_unchanged,
        'rogue_pid': rogue_pid,
        'sibling_pids': sib_pids,
        'distinct_pids_count': distinct_pids_count,
        'oom_kill_delta': oom_kill_delta,
        'oom_group_kill_delta': oom_group_kill_delta,
        'watchdog_triggered': watchdog_triggered,
        'worker_container_exited_oom': worker_container_exited_oom,
        'docker_state_oom_killed_diagnostic': docker_state_oom_killed,
        'worker_running_throughout': worker_running_throughout,
        'worker_running_after': worker_running_after,
        'worker_restart_count': worker_restart_delta,
        'worker_livez_attempts': livez_attempts,
        'worker_livez_ok': livez_ok,
        'min_worker_livez_samples': min_livez_samples,
        'worker_livez_and_readyz_ok_after': worker_livez_and_readyz_ok_after,
        'children_replaced_delta': children_replaced_delta,
        'rogue_status': rogue_status,
        'rogue_error_code': rogue_error_code,
        'rogue_attempts_count': rogue_attempts_count,
        'rogue_start_markers_count': rogue_start_markers_count,
        'rogue_recorded_by': rogue_recorded_by,
        'rogue_time_to_terminal_s': rogue_time_to_terminal_s,
        'rogue_proc_state_after': rogue_proc_state_after.value,
        'sibling_proc_states_after': [s.value for s in sibling_proc_states_after],
        'siblings_completed_count': siblings_completed_count,
        'siblings_value_matched_count': siblings_value_matched_count,
        'siblings_single_attempt_count': siblings_single_attempt_count,
        'siblings_same_pid_count': siblings_same_pid_count,
        'followup_isolated_succeeded': followup_isolated_succeeded,
    }
    return obs, metrics


async def _run_shared_async_subcase(
    fault_env: FaultEnv,
    *,
    run_id: str,
    metrics_client: WorkerMetricsClient,
    max_alloc_mib: int,
    expected_task_ids: list[str],
) -> tuple[L6SharedAsyncSubcaseObservation, dict[str, Any]]:
    """Sub-case 2: rogue SHARED_ASYNC child OOM fails all co-located seats immediately."""
    fault_env.clear_fault_injected()
    rogue_case = 'sa_rogue'
    neighbor_cases = [f'sa_neighbor_{i}' for i in range(L6_SHARED_ASYNC_NEIGHBOR_COUNT)]
    all_cases = [rogue_case, *neighbor_cases]
    all_ready_names = [f'{c}_ready.json' for c in all_cases]
    expected_total = len(all_cases)

    sent_rogue = await fault_l6_oom_shared_async.send_async(
        run_id=run_id,
        case_id=rogue_case,
        hold_timeout_s=L6_HOLD_TIMEOUT_S,
        max_alloc_mib=max_alloc_mib,
        max_wall_s=L6_ROGUE_MAX_WALL_S,
    )
    if not is_ok(sent_rogue):
        raise _PreFaultSetupError(f'send_async rogue shared_async failed: {sent_rogue}')
    rogue_handle = sent_rogue.ok_value
    expected_task_ids.append(str(rogue_handle.task_id))

    neighbor_handles: list[TaskHandle[Any, Any]] = []
    for n_case in neighbor_cases:
        sent_n = await fault_l6_neighbor_shared_async.send_async(
            run_id=run_id,
            case_id=n_case,
            hold_timeout_s=L6_HOLD_TIMEOUT_S,
        )
        if not is_ok(sent_n):
            raise _PreFaultSetupError(f'send_async neighbor {n_case} failed: {sent_n}')
        neighbor_handles.append(sent_n.ok_value)
        expected_task_ids.append(str(sent_n.ok_value.task_id))

    all_handles = [rogue_handle, *neighbor_handles]
    try:
        ready_markers = fault_env.wait_all_markers(
            run_id,
            all_ready_names,
            timeout_s=L6_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        for n_case in neighbor_cases:
            fault_env.write_gate(run_id, f'{n_case}_finish')
        raise _PreFaultSetupError(f'shared_async ready markers timeout: {exc}') from exc

    ordered_markers = [ready_markers[f'{c}_ready.json'] for c in all_cases]
    mode_proven = all(
        execution_mode_matches_marker(TaskExecutionKind.SHARED_ASYNC, m) for m in ordered_markers
    )
    marker_ids_match_sent = all(
        str(m.get('task_id')) == str(h.task_id)
        for m, h in zip(ordered_markers, all_handles, strict=True)
    )
    shared_pids = [int(m['pid']) for m in ordered_markers]
    shared_distinct_pids_count = len(set(shared_pids))
    old_shared_pid = shared_pids[0]
    parent_pids = {int(m['ppid']) for m in ordered_markers}
    parent_pid_shared = len(parent_pids) == 1 and next(iter(parent_pids)) > 1
    worker_parent_pid = next(iter(parent_pids)) if parent_pid_shared else -1

    pg_before_fault = fetch_pg_clock_epoch(fault_env.direct_db_url)
    started_checks: list[bool] = []
    for h in all_handles:
        detail = await read_task_detail(instance.app, h.task_id)
        att_start = task_attempt_started_epoch(detail) if detail is not None else None
        started_checks.append(att_start is not None and att_start < pg_before_fault)
    started_before_fault_proven = all(started_checks)

    cg_before = fault_env.docker.read_cgroup_memory(L6_SERVICE)
    worker_state_before = fault_env.docker.inspect(L6_SERVICE)
    container_pid_before = worker_state_before.pid
    restart_base = worker_state_before.restart_count
    pre_metrics = await _wait_metrics_text_ready(metrics_client)
    replaced_before = parse_children_replaced(pre_metrics, execution='SHARED_ASYNC')

    worker_running_throughout = True
    worker_container_exited_oom = False
    docker_state_oom_killed = False
    worker_parent_proc_state_after = ChildProcState.NOT_SAMPLED
    worker_container_pid_unchanged = False
    worker_exit_code: int | None = None
    watchdog_triggered = False
    livez_attempts = 0
    livez_ok = 0
    metrics_scrape_ok = 0
    metrics_scrape_fail = 0
    terminal_details: dict[str, TaskDetail] = {}
    terminal_times_s: dict[str, float] = {}

    async def _sample_livez() -> None:
        nonlocal livez_attempts, livez_ok
        ok = await asyncio.to_thread(_sample_livez_ok, metrics_client)
        livez_attempts += 1
        if ok:
            livez_ok += 1

    try:
        await _sample_livez()
        last_livez_mono = time.monotonic()

        t_go = time.monotonic()
        fault_env.write_gate(run_id, f'{rogue_case}_go')
        fault_env.mark_fault_injected(
            f'L6 shared_async rogue OOM shared_pid={old_shared_pid} with {expected_total} seats',
        )

        watchdog_deadline = t_go + L6_OOM_WATCHDOG_S
        while True:
            st = fault_env.docker.inspect(L6_SERVICE)
            if not st.running:
                worker_running_throughout = False
                worker_exit_code = st.exit_code
                docker_state_oom_killed = fault_env.docker.inspect_memory_limits(
                    L6_SERVICE,
                ).oom_killed
                worker_container_exited_oom = docker_state_oom_killed
                break

            for h in all_handles:
                tid = str(h.task_id)
                if tid in terminal_details:
                    continue
                detail = await read_task_detail(instance.app, h.task_id)
                if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
                    terminal_details[tid] = detail
                    terminal_times_s[tid] = round(time.monotonic() - t_go, 3)

            if len(terminal_details) == expected_total:
                break

            now = time.monotonic()
            if (now - last_livez_mono) >= L6_LIVEZ_SAMPLE_INTERVAL_S:
                await _sample_livez()
                last_livez_mono = time.monotonic()

            if now >= watchdog_deadline:
                watchdog_triggered = True
                fault_env.docker.kill(L6_SERVICE, signal_name='SIGKILL', allow_not_running=True)
                break

            await asyncio.sleep(L6_POLL_INTERVAL_S)

        poll_window_s = round(time.monotonic() - t_go, 3)
        if worker_running_throughout and not watchdog_triggered:
            await _sample_livez()

        oom_kill_delta = 0
        oom_group_kill_delta = 0
        children_replaced_delta = 0
        shared_proc_state_after = ChildProcState.NOT_SAMPLED
        worker_running_after = False
        worker_restart_delta = 0
        worker_livez_and_readyz_ok_after = False
        followup_shared_async_succeeded = False
        followup_shared_async_new_pid = False
        followup_pid: int | None = None

        if worker_running_throughout and not watchdog_triggered:
            cg_after = fault_env.docker.read_cgroup_memory(L6_SERVICE)
            oom_kill_delta = cg_after.oom_kill_events - cg_before.oom_kill_events
            oom_group_kill_delta = cg_after.oom_group_kill_events - cg_before.oom_group_kill_events

            (
                children_replaced_delta,
                shared_proc_state_after,
                s_ok,
                s_fail,
            ) = await _wait_children_replaced_and_proc_gone(
                fault_env,
                metrics_client=metrics_client,
                execution='SHARED_ASYNC',
                replaced_before=replaced_before,
                killed_pid=old_shared_pid,
            )
            metrics_scrape_ok += s_ok
            metrics_scrape_fail += s_fail

            # Follow-up SHARED_ASYNC echo proves a replacement child spawned with a NEW OS PID.
            followup_case = 'sa_followup'
            followup_label = f'l6_sa_followup:{run_id}'
            sent_followup = await fault_l6_shared_async_echo.send_async(
                run_id=run_id,
                case_id=followup_case,
                label=followup_label,
            )
            if is_ok(sent_followup):
                f_handle = sent_followup.ok_value
                expected_task_ids.append(str(f_handle.task_id))
                f_read, f_detail, f_timed_out = await _wait_single_task_bounded(
                    f_handle,
                    timeout_s=L6_FOLLOWUP_TIMEOUT_S,
                )
                followup_shared_async_succeeded = (
                    not f_timed_out
                    and f_detail is not None
                    and f_detail.task_row.status == 'COMPLETED'
                    and isinstance(f_read, Ok)
                    and isinstance(f_read.ok_value, Succeeded)
                    and f_read.ok_value.value == followup_label
                )
                done_marker = fault_env.read_marker_if_exists(run_id, f'{followup_case}_done.json')
                if done_marker is not None and isinstance(done_marker.get('pid'), int):
                    followup_pid = int(done_marker['pid'])
                    followup_shared_async_new_pid = (
                        followup_pid > 0 and followup_pid != old_shared_pid
                    )

            st_after = fault_env.docker.inspect(L6_SERVICE)
            worker_running_after = st_after.running
            worker_container_pid_unchanged = (
                st_after.running and container_pid_before > 0 and st_after.pid == container_pid_before
            )
            if not st_after.running and worker_exit_code is None:
                worker_exit_code = st_after.exit_code
            worker_restart_delta = st_after.restart_count - restart_base
            docker_state_oom_killed = fault_env.docker.inspect_memory_limits(L6_SERVICE).oom_killed
            worker_container_exited_oom = (not st_after.running) and docker_state_oom_killed
            if worker_running_after:
                if worker_parent_pid > 1:
                    worker_parent_proc_state_after = fault_env.docker.sample_proc_state(
                        L6_SERVICE,
                        worker_parent_pid,
                    )
                worker_livez_and_readyz_ok_after = await asyncio.to_thread(
                    _sample_livez_and_readyz_ok,
                    metrics_client,
                )
    finally:
        # Release neighbor gates only in cleanup so surviving neighbors would never hang teardown.
        for n_case in neighbor_cases:
            fault_env.write_gate(run_id, f'{n_case}_finish')

    failed_worker_crashed_count = 0
    single_attempt_tasks_count = 0
    single_start_marker_tasks_count = 0
    worker_recorded_tasks_count = 0
    per_task_summary: list[dict[str, Any]] = []

    for c_name, h in zip(all_cases, all_handles, strict=True):
        tid = str(h.task_id)
        detail = terminal_details.get(tid) or await read_task_detail(instance.app, h.task_id)
        status = detail.task_row.status if detail is not None else None
        err_code = detail.task_row.error_code if detail is not None else None
        if detail is not None and status in TERMINAL_TASK_STATUSES:
            read = await h.get_async(wait_ms=MIN_WAIT_SLICE_MS)
            if isinstance(read, Ok) and isinstance(read.ok_value, Failed):
                err_code = _extract_error_code_str(read.ok_value.error)
        att_count = len(detail.attempts) if detail is not None else 0
        rec_by = (
            attempt_recorded_by_kind(detail.attempts[0].phases)
            if detail is not None and detail.attempts
            else None
        )
        starts_count = len(fault_env.read_jsonl(run_id, f'{c_name}_starts.jsonl'))
        if status == 'FAILED' and err_code == 'WORKER_CRASHED':
            failed_worker_crashed_count += 1
        if att_count == 1:
            single_attempt_tasks_count += 1
        if starts_count == 1:
            single_start_marker_tasks_count += 1
        if rec_by == 'worker':
            worker_recorded_tasks_count += 1
        per_task_summary.append(
            {
                'case': c_name,
                'task_id': tid,
                'status': status,
                'error_code': err_code,
                'attempts': att_count,
                'starts': starts_count,
                'recorded_by': rec_by,
                'time_to_terminal_s': terminal_times_s.get(tid),
            },
        )

    max_time_to_terminal_s = (
        max(terminal_times_s.values()) if len(terminal_times_s) == expected_total else None
    )
    min_livez_samples = _compute_min_livez_samples(poll_window_s)

    obs = L6SharedAsyncSubcaseObservation(
        expected_tasks=expected_total,
        immediate_crash_bound_s=L6_IMMEDIATE_CRASH_BOUND_S,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        shared_distinct_pids_count=shared_distinct_pids_count,
        parent_pid_shared=parent_pid_shared,
        started_before_fault_proven=started_before_fault_proven,
        worker_running_throughout=worker_running_throughout,
        worker_running_after=worker_running_after,
        worker_container_exited_oom=worker_container_exited_oom,
        worker_parent_proc_state_after=worker_parent_proc_state_after,
        worker_container_pid_unchanged=worker_container_pid_unchanged,
        worker_exit_code=worker_exit_code,
        worker_restart_count=worker_restart_delta,
        watchdog_triggered=watchdog_triggered,
        oom_kill_delta=oom_kill_delta,
        oom_group_kill_delta=oom_group_kill_delta,
        metrics_scrape_ok_count=metrics_scrape_ok,
        metrics_scrape_failed_count=metrics_scrape_fail,
        children_replaced_delta=children_replaced_delta,
        worker_livez_attempts=livez_attempts,
        worker_livez_ok=livez_ok,
        min_worker_livez_samples=min_livez_samples,
        worker_livez_and_readyz_ok_after=worker_livez_and_readyz_ok_after,
        failed_worker_crashed_count=failed_worker_crashed_count,
        single_attempt_tasks_count=single_attempt_tasks_count,
        single_start_marker_tasks_count=single_start_marker_tasks_count,
        worker_recorded_tasks_count=worker_recorded_tasks_count,
        max_time_to_terminal_s=max_time_to_terminal_s,
        shared_proc_state_after=shared_proc_state_after,
        followup_shared_async_succeeded=followup_shared_async_succeeded,
        followup_shared_async_new_pid=followup_shared_async_new_pid,
    )
    metrics = {
        'baseline_memory_current_bytes': cg_before.memory_current_bytes,
        'worker_parent_pid': worker_parent_pid,
        'worker_parent_proc_state_after': worker_parent_proc_state_after.value,
        'worker_container_pid_unchanged': worker_container_pid_unchanged,
        'old_shared_pid': old_shared_pid,
        'followup_pid': followup_pid,
        'shared_distinct_pids_count': shared_distinct_pids_count,
        'oom_kill_delta': oom_kill_delta,
        'oom_group_kill_delta': oom_group_kill_delta,
        'watchdog_triggered': watchdog_triggered,
        'worker_container_exited_oom': worker_container_exited_oom,
        'docker_state_oom_killed_diagnostic': docker_state_oom_killed,
        'worker_running_throughout': worker_running_throughout,
        'worker_running_after': worker_running_after,
        'worker_restart_count': worker_restart_delta,
        'worker_livez_attempts': livez_attempts,
        'worker_livez_ok': livez_ok,
        'min_worker_livez_samples': min_livez_samples,
        'worker_livez_and_readyz_ok_after': worker_livez_and_readyz_ok_after,
        'children_replaced_delta': children_replaced_delta,
        'failed_worker_crashed_count': failed_worker_crashed_count,
        'single_attempt_tasks_count': single_attempt_tasks_count,
        'single_start_marker_tasks_count': single_start_marker_tasks_count,
        'worker_recorded_tasks_count': worker_recorded_tasks_count,
        'max_time_to_terminal_s': max_time_to_terminal_s,
        'shared_proc_state_after': shared_proc_state_after.value,
        'followup_shared_async_succeeded': followup_shared_async_succeeded,
        'followup_shared_async_new_pid': followup_shared_async_new_pid,
        'tasks': per_task_summary,
    }
    return obs, metrics


@pytest.mark.fault_row('L6')
@pytest.mark.asyncio(loop_scope='session')
async def test_l06_child_oom_containment(fault_env: FaultEnv) -> None:
    """Fault Row L6: cgroup OOM kill of ISOLATED and SHARED_ASYNC children (swap=0)."""
    started = time.monotonic()
    timing = fault_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    fault_label = (
        'Linux cgroup v2 OOM kill (mem_limit=1024m, swap=0, memory.oom.group=0) of rogue '
        'ISOLATED child beside 3 healthy siblings and rogue SHARED_ASYNC child sharing 4 seats'
    )
    invariant_label = (
        'OOM-killed ISOLATED child fails FAILED (WORKER_CRASHED) immediately (1 attempt, 1 start '
        'marker, recorded_by=worker) while all 3 healthy siblings complete on their original PIDs; '
        'OOM-killed SHARED_ASYNC child fails all 4 co-located seats FAILED (WORKER_CRASHED) '
        'immediately (1 attempt and 1 start marker each); worker parent stays alive (same parent and '
        'container PID, 0 restarts, healthy /livez+/readyz), replaces each killed child, and serves '
        'follow-up tasks'
    )
    precondition_label = (
        f'Linux Docker Compose worker-oom container with hard mem_limit=1024m, swap=0, '
        f'memory.oom.group=0, and {L6_OOM_WATCHDOG_S:g}s runner watchdog; profile={timing.name}'
    )

    if not fault_env.docker.has_service(L6_SERVICE):
        fault_env.record_not_exercised(
            row='L6',
            fault=fault_label,
            invariant=invariant_label,
            clients='Python',
            precondition=precondition_label,
            reason=f'Compose service {L6_SERVICE!r} not created in this environment',
            duration_s=round(time.monotonic() - started, 2),
            metrics={'profile': timing.name},
        )
        return

    metrics_client = WorkerMetricsClient(L6_METRICS_URL, timeout_s=L6_METRICS_TIMEOUT_S)
    cleanup_errors: list[str] = []
    expected_task_ids: list[str] = []
    watchdog_killed = False
    cgroup_safety_proven = False
    memory_max_bytes: int | None = None
    swap_max_bytes: int | None = None
    oom_group: int | None = None
    isolated_obs: L6IsolatedSubcaseObservation | None = None
    shared_obs: L6SharedAsyncSubcaseObservation | None = None
    isolated_metrics: dict[str, Any] = {}
    shared_metrics: dict[str, Any] = {}
    isolated_setup_error: str | None = None
    shared_setup_error: str | None = None
    isolated_post_fault_error: str | None = None
    shared_post_fault_error: str | None = None

    try:
        try:
            await _start_worker_oom_ready(fault_env, metrics_client=metrics_client)
            limits = fault_env.docker.inspect_memory_limits(L6_SERVICE)
            cg = fault_env.docker.read_cgroup_memory(L6_SERVICE)
            memory_max_bytes = cg.memory_max_bytes
            swap_max_bytes = cg.swap_max_bytes
            oom_group = cg.oom_group
            safety_ok, safety_reason = _verify_cgroup_safety(limits, cg)
            if not safety_ok:
                await _cleanup_worker_oom(
                    fault_env,
                    cleanup_errors=cleanup_errors,
                    watchdog_killed=False,
                )
                fault_env.record_not_exercised(
                    row='L6',
                    fault=fault_label,
                    invariant=invariant_label,
                    clients='Python',
                    precondition=precondition_label,
                    reason=f'Pre-flight cgroup safety gate refused OOM probe: {safety_reason}',
                    duration_s=round(time.monotonic() - started, 2),
                    metrics={
                        'profile': timing.name,
                        'host_memory_bytes': limits.memory_bytes,
                        'host_memory_swap_bytes': limits.memory_swap_bytes,
                        'cgroup_memory_max_bytes': cg.memory_max_bytes,
                        'cgroup_swap_max_bytes': cg.swap_max_bytes,
                        'cgroup_oom_group': cg.oom_group,
                        'cleanup_errors': cleanup_errors,
                    },
                )
                return
            cgroup_safety_proven = True
            max_alloc_mib = (limits.memory_bytes // (1024 * 1024)) + L6_ALLOC_HEADROOM_MIB
        except _L6_OPERATIONAL_ERRORS as exc:
            isolated_setup_error = f'{type(exc).__name__}: {exc}'
            shared_setup_error = isolated_setup_error
            max_alloc_mib = 0

        if cgroup_safety_proven and isolated_setup_error is None:
            run_id_iso = fault_env.new_run_id('l6_iso')
            try:
                isolated_obs, isolated_metrics = await _run_isolated_subcase(
                    fault_env,
                    run_id=run_id_iso,
                    metrics_client=metrics_client,
                    max_alloc_mib=max_alloc_mib,
                    expected_task_ids=expected_task_ids,
                )
                if isolated_obs.watchdog_triggered:
                    watchdog_killed = True
            except _L6_OPERATIONAL_ERRORS as exc:
                if not fault_env.fault_injected:
                    isolated_setup_error = f'{type(exc).__name__}: {exc}'
                else:
                    isolated_post_fault_error = f'{type(exc).__name__}: {exc}'

            # Run SHARED_ASYNC sub-case on the same surviving worker-oom container.
            if (
                not watchdog_killed
                and isolated_obs is not None
                and isolated_obs.worker_running_after
            ):
                run_id_sa = fault_env.new_run_id('l6_sa')
                try:
                    shared_obs, shared_metrics = await _run_shared_async_subcase(
                        fault_env,
                        run_id=run_id_sa,
                        metrics_client=metrics_client,
                        max_alloc_mib=max_alloc_mib,
                        expected_task_ids=expected_task_ids,
                    )
                    if shared_obs.watchdog_triggered:
                        watchdog_killed = True
                except _L6_OPERATIONAL_ERRORS as exc:
                    if not fault_env.fault_injected:
                        shared_setup_error = f'{type(exc).__name__}: {exc}'
                    else:
                        shared_post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await _cleanup_worker_oom(
            fault_env,
            cleanup_errors=cleanup_errors,
            watchdog_killed=watchdog_killed,
        )

    obs = L6Observation(
        cgroup_safety_proven=cgroup_safety_proven,
        memory_max_bytes=memory_max_bytes,
        swap_max_bytes=swap_max_bytes,
        oom_group=oom_group,
        isolated_case=isolated_obs,
        shared_async_case=shared_obs,
        isolated_setup_error=isolated_setup_error,
        shared_async_setup_error=shared_setup_error,
        isolated_post_fault_error=isolated_post_fault_error,
        shared_async_post_fault_error=shared_post_fault_error,
    )
    decision = decide_l06_verdict(obs)

    subcase_verdicts = {
        'isolated_oom_siblings_survive': (
            evaluate_l06_isolated_subcase(isolated_obs)[0].value
            if isolated_obs is not None
            else 'INCONCLUSIVE'
            if isolated_post_fault_error is not None
            else 'SETUP_FAILED'
            if isolated_setup_error is not None
            else 'NOT_EXERCISED'
        ),
        'shared_async_oom_all_seats_lost': (
            evaluate_l06_shared_async_subcase(shared_obs)[0].value
            if shared_obs is not None
            else 'INCONCLUSIVE'
            if shared_post_fault_error is not None
            else 'SETUP_FAILED'
            if shared_setup_error is not None
            else 'NOT_EXERCISED'
        ),
    }

    summary_parts: list[str] = []
    if isolated_obs is not None:
        summary_parts.append(
            f'isolated: oom_kill=+{isolated_obs.oom_kill_delta}, '
            f'rogue={isolated_obs.rogue_status}/{isolated_obs.rogue_error_code}'
            f'@{isolated_obs.rogue_time_to_terminal_s}s(att={isolated_obs.rogue_attempts_count},'
            f'starts={isolated_obs.rogue_start_markers_count},by={isolated_obs.rogue_recorded_by}), '
            f'siblings_ok={isolated_obs.siblings_completed_count}/{isolated_obs.expected_siblings}'
            f'(same_pid={isolated_obs.siblings_same_pid_count}), '
            f'replaced=+{isolated_obs.children_replaced_delta}, '
            f'worker_alive={isolated_obs.worker_running_after}'
            f'(parent={isolated_obs.worker_parent_proc_state_after.value},'
            f'exited_oom={isolated_obs.worker_container_exited_oom}), '
            f'followup={isolated_obs.followup_isolated_succeeded}',
        )
    elif isolated_setup_error is not None:
        summary_parts.append(f'isolated=SETUP_FAILED({isolated_setup_error})')
    elif isolated_post_fault_error is not None:
        summary_parts.append(f'isolated=INCONCLUSIVE({isolated_post_fault_error})')

    if shared_obs is not None:
        summary_parts.append(
            f'shared_async: oom_kill=+{shared_obs.oom_kill_delta}, '
            f'crashed={shared_obs.failed_worker_crashed_count}/{shared_obs.expected_tasks}'
            f'@{shared_obs.max_time_to_terminal_s}s(att1={shared_obs.single_attempt_tasks_count},'
            f'starts1={shared_obs.single_start_marker_tasks_count},'
            f'by_worker={shared_obs.worker_recorded_tasks_count}), '
            f'replaced=+{shared_obs.children_replaced_delta}, '
            f'worker_alive={shared_obs.worker_running_after}'
            f'(parent={shared_obs.worker_parent_proc_state_after.value},'
            f'exited_oom={shared_obs.worker_container_exited_oom}), '
            f'followup={shared_obs.followup_shared_async_succeeded}(new_pid={shared_obs.followup_shared_async_new_pid})',
        )
    elif shared_setup_error is not None:
        summary_parts.append(f'shared_async=SETUP_FAILED({shared_setup_error})')
    elif shared_post_fault_error is not None:
        summary_parts.append(f'shared_async=INCONCLUSIVE({shared_post_fault_error})')

    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row='L6',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary='; '.join(summary_parts) or 'NOT_EXERCISED',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'memory_max_bytes': memory_max_bytes,
            'swap_max_bytes': swap_max_bytes,
            'oom_group': oom_group,
            'subcase_verdicts': subcase_verdicts,
            'isolated': isolated_metrics,
            'shared_async': shared_metrics,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=(
            ExitExpectation.INJECTED_SIGKILL if watchdog_killed else ExitExpectation.CLEAN_STOP
        ),
    )
    if cleanup_errors:
        pytest.fail(
            f'L6: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errors}',
        )
