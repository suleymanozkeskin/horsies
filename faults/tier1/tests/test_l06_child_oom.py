"""Fault Rows ``L6-isolated`` and ``L6-shared-async``: Child OOM containment.

Runs strictly inside the memory-capped ``worker-oom`` Linux container
(``mem_limit: 1024m``, ``memswap_limit: 1024m`` -> swap=0, ``memory.oom.group=0``)
on a Linux cgroup v2 host.

Before releasing any memory-allocation gate, each independent row verifies:
1. Docker ``HostConfig`` memory cap (<= 2 GiB) and swap=0 plus Linux cgroup v2
   ``memory.max``, ``memory.swap.max == 0``, and ``memory.oom.group == 0`` (a
   cgroup v1 host or missing ``memory.events`` returns ``NOT_EXERCISED``).
2. No other worker container is running in the Compose project (Docker ps) and
   no other worker holds a live advisory lock in ``perennial_worker_liveness``
   (PostgreSQL) so an uncapped worker can never claim the rogue task.

Two independent ``@pytest.mark.fault_row`` tests each emit their own ``RowRecord``:
- ``L6-isolated``: 1 rogue ``ISOLATED`` child OOM-killed beside 3 healthy siblings.
- ``L6-shared-async``: 1 rogue + 3 neighbor ``SHARED_ASYNC`` tasks co-located on
  one child OS PID; all 4 fail ``FAILED (ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS)`` immediately while the
  worker parent survives and replaces the child.
"""

from __future__ import annotations

import asyncio
import functools
import http.client
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Final, assert_never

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
from faults.tier1.app.config import CHILD_CRASH_DETECT_BOUND_MS, ProfileTiming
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
    list_live_worker_liveness_rows,
    terminate_app_backends_and_wait,
    wait_for_app_connection,
)
from faults.tier1.harness.docker_ctl import (
    CgroupMemorySnapshot,
    CgroupV2Absent,
    ChildProcState,
    ContainerMemoryLimits,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    WorkerProbeResponse,
    parse_children_replaced,
)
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
    HttpProbeOutcome,
    OomKillCounter,
    OomKillCounterNotReadAfterStop,
    OomKillCounterRead,
    oom_kill_counter_text,
    HttpProbeResult,
    L6IsolatedRowObservation,
    L6IsolatedSubcaseObservation,
    L6SharedAsyncRowObservation,
    L6SharedAsyncSubcaseObservation,
    TaskExecutionKind,
    attempt_recorded_by_kind,
    decide_l06_isolated_verdict,
    decide_l06_shared_async_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import (
    DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    READY_CLOCK_SKEW_S,
    FaultEnv,
)

L6_SERVICE: Final = 'worker-oom'
L6_SESSION_APP_NAME: Final = 'fault_worker_oom_session'
L6_WORKER_PROCESS_NAME: Final = 'perennial-worker'
L6_WORKER_APP_NAMES: Final[tuple[str, ...]] = ('fault_worker_oom', L6_SESSION_APP_NAME)
L6_ALLOWED_RUNNING_SERVICES: Final[frozenset[str]] = frozenset(
    {'postgres', 'toxiproxy', 'runner', L6_SERVICE},
)
L6_METRICS_URL: Final = 'http://worker-oom:9100'
BYTES_PER_MIB: Final = 1024 * 1024
MS_PER_SECOND: Final = 1_000
MIN_NON_INIT_PID: Final = 2
MIN_VALID_CONTAINER_PID: Final = 1
L6_HTTP_OK: Final = 200
L6_MAX_SAFE_MEMORY_LIMIT_BYTES: Final = 2 * 1024 * BYTES_PER_MIB
L6_ISOLATED_SIBLING_COUNT: Final = 3
L6_SHARED_ASYNC_NEIGHBOR_COUNT: Final = 3
L6_ALLOC_HEADROOM_MIB: Final = 256
# Allocation budget for touching ~1 GiB in 16 MiB chunks (~1-2 s in practice) plus
# core child-exit detection (POLLED_EXIT_INTERVAL + CHANNEL_LOST_GRACE + DRAIN_DEADLINE)
# and healthy crash-record commit margin.
L6_ALLOC_RAM_BUDGET_S: Final = 10.0
L6_CRASH_WRITE_MARGIN_S: Final = 5.0
L6_ROGUE_MAX_WALL_S: Final = 25.0
L6_OOM_WATCHDOG_S: Final = 35.0
L6_HOLD_TIMEOUT_S: Final = 90.0
L6_READY_TIMEOUT_S: Final = 45.0
L6_POLL_INTERVAL_S: Final = 0.25
L6_LIVEZ_SAMPLE_INTERVAL_S: Final = 1.0
L6_LIVEZ_COVERAGE_RATIO: Final = 0.5
L6_MIN_LIVEZ_SAMPLES_FLOOR: Final = 2
L6_METRICS_TIMEOUT_S: Final = 1.5
L6_METRICS_READY_TIMEOUT_S: Final = 10.0
L6_METRICS_READY_POLL_S: Final = 0.2
L6_READYZ_POLL_S: Final = 0.2
L6_STARTUP_READYZ_TIMEOUT_S: Final = 30.0
L6_POST_OOM_READYZ_TIMEOUT_S: Final = 15.0
L6_READYZ_STARTING_BODY: Final = 'not ready: the worker starts'
L6_READYZ_NO_CHILD_BODY: Final = 'not ready: no child serves'
L6_STARTUP_WAIT_BODIES: Final[frozenset[str]] = frozenset({L6_READYZ_STARTING_BODY})
L6_POST_OOM_WAIT_BODIES: Final[frozenset[str]] = frozenset(
    {L6_READYZ_STARTING_BODY, L6_READYZ_NO_CHILD_BODY},
)
L6_HTTP_UNAVAILABLE: Final = 503
L6_CHILD_REPLACE_WAIT_S: Final = 10.0
L6_CHILD_REPLACE_POLL_S: Final = 0.2
L6_SIBLING_COMPLETE_TIMEOUT_S: Final = 30.0
L6_FOLLOWUP_TIMEOUT_S: Final = 30.0
L6_RESULT_WAIT_SLICE_MAX_MS: Final = 1_000
L6_BACKEND_DRAIN_WAIT_S: Final = 10.0
L6_TEARDOWN_MARGIN_S: Final = 25.0
L6_SUBCASE_TOTAL_TIMEOUT_S: Final = (
    DEFAULT_SERVICE_CONNECT_TIMEOUT_S
    + L6_READY_TIMEOUT_S
    + L6_OOM_WATCHDOG_S
    + L6_CHILD_REPLACE_WAIT_S
    + L6_ISOLATED_SIBLING_COUNT * L6_SIBLING_COMPLETE_TIMEOUT_S
    + L6_FOLLOWUP_TIMEOUT_S
    + L6_TEARDOWN_MARGIN_S
)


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


@dataclass(frozen=True, slots=True)
class _PreflightGateResult:
    cgroup_safety_proven: bool
    sole_worker_proven: bool
    refusal_reason: str | None
    memory_max_bytes: int | None
    swap_max_bytes: int | None
    oom_group: int | None
    max_alloc_mib: int
    diagnostics: dict[str, Any]


@dataclass(frozen=True, slots=True)
class _OomPollResult:
    worker_running_throughout: bool
    worker_exit_code: int | None
    docker_state_oom_killed: bool
    watchdog_triggered: bool
    oom_kill: OomKillCounter
    oom_group_kill_delta: int
    livez_ok_count: int
    livez_non_200_count: int
    livez_probe_failed_count: int
    poll_window_s: float
    terminal_details: dict[str, TaskDetail]
    terminal_times_s: dict[str, float]


@dataclass(frozen=True, slots=True)
class _PostOomWorkerHealth:
    worker_running_after: bool
    worker_container_pid_unchanged: bool
    worker_exit_code: int | None
    worker_restart_delta: int
    docker_state_oom_killed: bool
    worker_parent_proc_state_after: ChildProcState
    worker_livez_and_readyz_after: HttpProbeOutcome


def derive_l6_immediate_crash_bound_s(timing: ProfileTiming) -> float:
    """Derive the L6 immediate crash bound from core supervisor constants and ``timing``. Pure.

    Combines ``L6_ALLOC_RAM_BUDGET_S``, ``CHILD_CRASH_DETECT_BOUND_MS``
    (``POLLED_EXIT_INTERVAL + CHANNEL_LOST_GRACE + DRAIN_DEADLINE`` in
    ``core/worker/src/worker/executor/supervisor``, exit_watch.rs and channel.rs), and
    ``L6_CRASH_WRITE_MARGIN_S``, capped strictly below ``timing.fail_closed_window_s``
    (half of ``running_stale_threshold_ms``) so stale recovery can never satisfy it.
    """
    detect_s = CHILD_CRASH_DETECT_BOUND_MS / MS_PER_SECOND
    derived = L6_ALLOC_RAM_BUDGET_S + detect_s + L6_CRASH_WRITE_MARGIN_S
    return round(min(derived, timing.fail_closed_window_s), 3)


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


def _verify_sole_worker_state(
    running_services: tuple[str, ...],
    live_liveness_rows: list[tuple[str, str]],
) -> tuple[bool, str]:
    """Verify ``worker-oom`` is the only running worker in Docker and PostgreSQL. Pure."""
    unexpected_services = sorted(set(running_services) - L6_ALLOWED_RUNNING_SERVICES)
    if unexpected_services:
        return False, f'unexpected running Compose services: {unexpected_services}'
    if L6_SERVICE not in running_services:
        return False, f'{L6_SERVICE!r} is not listed among running Compose services'
    if len(live_liveness_rows) != 1:
        return (
            False,
            f'expected exactly 1 live worker liveness lock in DB, found {len(live_liveness_rows)}: '
            f'{live_liveness_rows}',
        )
    _, app_name = live_liveness_rows[0]
    if app_name != L6_WORKER_PROCESS_NAME:
        return (
            False,
            f'live DB worker row belongs to process_name={app_name!r}, '
            f'expected {L6_WORKER_PROCESS_NAME!r}',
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


def _single_started_at_proven(detail: TaskDetail | None) -> bool:
    """True iff public ``TaskDetail`` has exactly one attempt with a non-null ``started_at``."""
    return (
        detail is not None
        and len(detail.attempts) == 1
        and task_attempt_started_epoch(detail, attempt=1) is not None
    )


def _probe_livez(metrics_client: WorkerMetricsClient) -> HttpProbeResult:
    try:
        status = metrics_client.get_livez().status
    except _L6_PROBE_ERRORS:
        return HttpProbeResult(outcome=HttpProbeOutcome.PROBE_FAILED)
    if status == L6_HTTP_OK:
        return HttpProbeResult(outcome=HttpProbeOutcome.OK, status_code=status)
    return HttpProbeResult(outcome=HttpProbeOutcome.NOT_OK_STATUS, status_code=status)


class ReadyPollOutcome(str, Enum):
    """Closed result of polling /livez and /readyz until the worker is ready."""

    READY = 'READY'
    WAITING_AT_BOUND = 'WAITING_AT_BOUND'
    NOT_READY = 'NOT_READY'
    LIVEZ_NOT_OK = 'LIVEZ_NOT_OK'
    PROBE_FAILED = 'PROBE_FAILED'


@dataclass(frozen=True, slots=True)
class ReadyPollResult:
    outcome: ReadyPollOutcome
    status_code: int | None = None
    body: str | None = None
    error: str | None = None


def _is_waiting_answer(response: WorkerProbeResponse, wait_bodies: frozenset[str]) -> bool:
    return response.status == L6_HTTP_UNAVAILABLE and response.body.strip() in wait_bodies


def _poll_livez_and_readyz(
    metrics_client: WorkerMetricsClient,
    *,
    timeout_s: float,
    wait_bodies: frozenset[str],
    poll_s: float = L6_READYZ_POLL_S,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> ReadyPollResult:
    """Probe until both answer 200. Keep polling only while /readyz answers 503 with a body of `wait_bodies`."""
    deadline = monotonic() + timeout_s
    while True:
        try:
            livez = metrics_client.get_livez()
            if livez.status != L6_HTTP_OK:
                return ReadyPollResult(
                    ReadyPollOutcome.LIVEZ_NOT_OK, status_code=livez.status, body=livez.body,
                )
            readyz = metrics_client.get_readyz()
        except _L6_PROBE_ERRORS as exc:
            return ReadyPollResult(ReadyPollOutcome.PROBE_FAILED, error=repr(exc))
        if readyz.status == L6_HTTP_OK:
            return ReadyPollResult(ReadyPollOutcome.READY, status_code=readyz.status)
        if not _is_waiting_answer(readyz, wait_bodies):
            return ReadyPollResult(
                ReadyPollOutcome.NOT_READY, status_code=readyz.status, body=readyz.body,
            )
        if monotonic() >= deadline:
            return ReadyPollResult(
                ReadyPollOutcome.WAITING_AT_BOUND, status_code=readyz.status, body=readyz.body,
            )
        sleep(poll_s)


def _describe_ready_poll(result: ReadyPollResult, *, timeout_s: float) -> str:
    return (
        f'{result.outcome.value} (status={result.status_code}, '
        f'body={result.body!r}, error={result.error}, bound={timeout_s}s)'
    )


def _ready_poll_as_probe_result(result: ReadyPollResult) -> HttpProbeResult:
    match result.outcome:
        case ReadyPollOutcome.READY:
            return HttpProbeResult(outcome=HttpProbeOutcome.OK, status_code=result.status_code)
        case ReadyPollOutcome.PROBE_FAILED:
            return HttpProbeResult(outcome=HttpProbeOutcome.PROBE_FAILED)
        case (
            ReadyPollOutcome.WAITING_AT_BOUND
            | ReadyPollOutcome.NOT_READY
            | ReadyPollOutcome.LIVEZ_NOT_OK
        ):
            return HttpProbeResult(
                outcome=HttpProbeOutcome.NOT_OK_STATUS, status_code=result.status_code,
            )
        case _:
            assert_never(result.outcome)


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
        wait_ms = min(
            L6_RESULT_WAIT_SLICE_MAX_MS,
            max(MIN_WAIT_SLICE_MS, int(remaining_s * MS_PER_SECOND)),
        )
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
    """Stop every non-infra service, start ``worker-oom``, and wait for readiness."""
    for svc in fault_env.docker.list_running_services():
        if svc in {'postgres', 'toxiproxy', 'runner'}:
            continue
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
    poll = await asyncio.to_thread(
        functools.partial(
            _poll_livez_and_readyz,
            metrics_client,
            timeout_s=L6_STARTUP_READYZ_TIMEOUT_S,
            wait_bodies=L6_STARTUP_WAIT_BODIES,
        ),
    )
    if poll.outcome is not ReadyPollOutcome.READY:
        raise _PreFaultSetupError(
            f'{L6_SERVICE} /livez or /readyz unhealthy at startup: '
            f'{_describe_ready_poll(poll, timeout_s=L6_STARTUP_READYZ_TIMEOUT_S)}',
        )


async def _run_l6_preflight_gate(
    fault_env: FaultEnv,
    *,
    metrics_client: WorkerMetricsClient,
) -> _PreflightGateResult:
    """Start ``worker-oom`` and verify Linux cgroup v2 cap + sole-worker isolation."""
    await _start_worker_oom_ready(fault_env, metrics_client=metrics_client)
    limits = fault_env.docker.inspect_memory_limits(L6_SERVICE)
    cg_read = fault_env.docker.read_cgroup_memory(L6_SERVICE)
    if isinstance(cg_read, CgroupV2Absent):
        return _PreflightGateResult(
            cgroup_safety_proven=False,
            sole_worker_proven=False,
            refusal_reason=f'Linux cgroup v2 unavailable: {cg_read.reason}',
            memory_max_bytes=None,
            swap_max_bytes=None,
            oom_group=None,
            max_alloc_mib=0,
            diagnostics={
                'host_memory_bytes': limits.memory_bytes,
                'host_memory_swap_bytes': limits.memory_swap_bytes,
                'cgroup_v2_absent_reason': cg_read.reason,
            },
        )

    safety_ok, safety_reason = _verify_cgroup_safety(limits, cg_read)
    running_services = fault_env.docker.list_running_services()
    live_rows = list_live_worker_liveness_rows(fault_env.direct_db_url)
    sole_ok, sole_reason = _verify_sole_worker_state(running_services, live_rows)
    diagnostics = {
        'host_memory_bytes': limits.memory_bytes,
        'host_memory_swap_bytes': limits.memory_swap_bytes,
        'cgroup_memory_max_bytes': cg_read.memory_max_bytes,
        'cgroup_swap_max_bytes': cg_read.swap_max_bytes,
        'cgroup_oom_group': cg_read.oom_group,
        'running_services': list(running_services),
        'live_worker_liveness_rows': live_rows,
    }
    if not safety_ok:
        return _PreflightGateResult(
            cgroup_safety_proven=False,
            sole_worker_proven=sole_ok,
            refusal_reason=f'cgroup safety gate refused OOM probe: {safety_reason}',
            memory_max_bytes=cg_read.memory_max_bytes,
            swap_max_bytes=cg_read.swap_max_bytes,
            oom_group=cg_read.oom_group,
            max_alloc_mib=0,
            diagnostics=diagnostics,
        )
    if not sole_ok:
        return _PreflightGateResult(
            cgroup_safety_proven=True,
            sole_worker_proven=False,
            refusal_reason=f'sole-worker safety gate refused OOM probe: {sole_reason}',
            memory_max_bytes=cg_read.memory_max_bytes,
            swap_max_bytes=cg_read.swap_max_bytes,
            oom_group=cg_read.oom_group,
            max_alloc_mib=0,
            diagnostics=diagnostics,
        )
    max_alloc_mib = (limits.memory_bytes // BYTES_PER_MIB) + L6_ALLOC_HEADROOM_MIB
    return _PreflightGateResult(
        cgroup_safety_proven=True,
        sole_worker_proven=True,
        refusal_reason=None,
        memory_max_bytes=cg_read.memory_max_bytes,
        swap_max_bytes=cg_read.swap_max_bytes,
        oom_group=cg_read.oom_group,
        max_alloc_mib=max_alloc_mib,
        diagnostics=diagnostics,
    )


async def _cleanup_worker_oom(
    fault_env: FaultEnv,
    *,
    cleanup_errors: list[str],
    watchdog_killed: bool,
) -> None:
    """Stop ``worker-oom``, confirm stopped via second inspect, and drain DB backends."""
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
            post_st = fault_env.docker.inspect(L6_SERVICE)
            if post_st.running:
                cleanup_errors.append(f'{L6_SERVICE} still running after cleanup stop')
    except _L6_OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'stop {L6_SERVICE}: {type(exc).__name__}: {exc}')

    for app_name in L6_WORKER_APP_NAMES:
        try:
            if list_app_backend_pids(fault_env.direct_db_url, application_name=app_name):
                still_active = terminate_app_backends_and_wait(
                    fault_env.direct_db_url,
                    application_names=(app_name,),
                    timeout_s=L6_BACKEND_DRAIN_WAIT_S,
                )
                if still_active:
                    cleanup_errors.append(f'backends still active for {app_name}: {sorted(still_active)}')
        except _L6_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'drain {app_name}: {type(exc).__name__}: {exc}')


async def _wait_children_replaced_and_proc_gone(
    fault_env: FaultEnv,
    *,
    metrics_client: WorkerMetricsClient,
    execution: str,
    replaced_before: int,
    killed_pid: int,
    timeout_s: float = L6_CHILD_REPLACE_WAIT_S,
    poll_s: float = L6_CHILD_REPLACE_POLL_S,
) -> tuple[int, ChildProcState, int, int, bool]:
    """Wait briefly after crash record for replacement child spawn and PID disappearance."""
    deadline = time.monotonic() + timeout_s
    replaced_delta = 0
    proc_state = ChildProcState.NOT_SAMPLED
    scrape_ok = 0
    scrape_fail = 0
    final_scrape_ok = False
    while True:
        proc_state = fault_env.docker.sample_proc_state(L6_SERVICE, killed_pid)
        try:
            mtext = await asyncio.to_thread(metrics_client.get_metrics_text)
            scrape_ok += 1
            final_scrape_ok = True
            replaced_delta = (
                parse_children_replaced(mtext, execution=execution) - replaced_before
            )
        except _L6_PROBE_ERRORS:
            scrape_fail += 1
            final_scrape_ok = False
        if replaced_delta >= 1 and proc_state is ChildProcState.GONE:
            return replaced_delta, proc_state, scrape_ok, scrape_fail, final_scrape_ok
        if time.monotonic() >= deadline:
            return replaced_delta, proc_state, scrape_ok, scrape_fail, final_scrape_ok
        await asyncio.sleep(poll_s)


def _read_cgroup_deltas_best_effort(
    fault_env: FaultEnv,
    *,
    cg_before: CgroupMemorySnapshot,
    peak_oom_kill: int,
    peak_oom_group_kill: int,
) -> tuple[int, int]:
    """Sample ``memory.events`` while container runs; never raises on container stop."""
    try:
        cg_now = fault_env.docker.read_cgroup_memory(L6_SERVICE)
    except _L6_PROBE_ERRORS:
        return peak_oom_kill, peak_oom_group_kill
    if isinstance(cg_now, CgroupV2Absent):
        return peak_oom_kill, peak_oom_group_kill
    return (
        max(peak_oom_kill, cg_now.oom_kill_events - cg_before.oom_kill_events),
        max(peak_oom_group_kill, cg_now.oom_group_kill_events - cg_before.oom_group_kill_events),
    )


async def _refresh_terminal_handles(
    watched_handles: list[TaskHandle[Any, Any]],
    *,
    terminal_details: dict[str, TaskDetail],
    terminal_times_s: dict[str, float],
    t_go: float,
) -> None:
    for handle in watched_handles:
        tid = str(handle.task_id)
        if tid in terminal_details:
            continue
        detail = await read_task_detail(instance.app, handle.task_id)
        if detail is not None and detail.task_row.status in TERMINAL_TASK_STATUSES:
            terminal_details[tid] = detail
            terminal_times_s[tid] = round(time.monotonic() - t_go, 3)


def _oom_kill_counter(peak_delta: int, *, container_stopped: bool) -> OomKillCounter:
    """Type the sampled ``oom_kill`` growth. A stopped container with no growth read is ``NotReadAfterStop``. Pure."""
    if container_stopped and peak_delta < 1:
        return OomKillCounterNotReadAfterStop()
    return OomKillCounterRead(delta=peak_delta)


async def _poll_oom_until_terminal_or_stop(
    fault_env: FaultEnv,
    *,
    metrics_client: WorkerMetricsClient,
    watched_handles: list[TaskHandle[Any, Any]],
    cg_before: CgroupMemorySnapshot,
    t_go: float,
) -> _OomPollResult:
    """Poll task terminalization, container liveness, ``/livez``, and ``memory.events``."""
    counts = [0, 0, 0]  # ok, non_200, probe_failed

    async def _sample_livez() -> None:
        res = await asyncio.to_thread(_probe_livez, metrics_client)
        idx = 0 if res.outcome is HttpProbeOutcome.OK else (1 if res.outcome is HttpProbeOutcome.NOT_OK_STATUS else 2)
        counts[idx] += 1

    await _sample_livez()
    last_livez = time.monotonic()
    watchdog_deadline = t_go + L6_OOM_WATCHDOG_S
    peak_kill = peak_group = 0
    running_ok = True
    exit_code: int | None = None
    docker_oom = False
    watchdog_fired = False
    term_details: dict[str, TaskDetail] = {}
    term_times: dict[str, float] = {}

    while True:
        st = fault_env.docker.inspect(L6_SERVICE)
        if not st.running:
            running_ok = False
            exit_code = st.exit_code
            docker_oom = fault_env.docker.inspect_memory_limits(L6_SERVICE).oom_killed
            break
        peak_kill, peak_group = _read_cgroup_deltas_best_effort(
            fault_env, cg_before=cg_before, peak_oom_kill=peak_kill, peak_oom_group_kill=peak_group,
        )
        await _refresh_terminal_handles(watched_handles, terminal_details=term_details, terminal_times_s=term_times, t_go=t_go)
        if len(term_details) == len(watched_handles):
            break
        now = time.monotonic()
        if (now - last_livez) >= L6_LIVEZ_SAMPLE_INTERVAL_S:
            await _sample_livez()
            last_livez = time.monotonic()
        if now >= watchdog_deadline:
            peak_kill, peak_group = _read_cgroup_deltas_best_effort(
                fault_env, cg_before=cg_before, peak_oom_kill=peak_kill, peak_oom_group_kill=peak_group,
            )
            await _refresh_terminal_handles(watched_handles, terminal_details=term_details, terminal_times_s=term_times, t_go=t_go)
            if len(term_details) < len(watched_handles):
                watchdog_fired = True
                fault_env.docker.kill(L6_SERVICE, signal_name='SIGKILL', allow_not_running=True)
            break
        await asyncio.sleep(L6_POLL_INTERVAL_S)

    poll_window_s = round(time.monotonic() - t_go, 3)
    if running_ok and not watchdog_fired:
        await _sample_livez()
        peak_kill, peak_group = _read_cgroup_deltas_best_effort(
            fault_env, cg_before=cg_before, peak_oom_kill=peak_kill, peak_oom_group_kill=peak_group,
        )
    return _OomPollResult(
        worker_running_throughout=running_ok,
        worker_exit_code=exit_code,
        docker_state_oom_killed=docker_oom,
        watchdog_triggered=watchdog_fired,
        oom_kill=_oom_kill_counter(peak_kill, container_stopped=not running_ok),
        oom_group_kill_delta=peak_group,
        livez_ok_count=counts[0],
        livez_non_200_count=counts[1],
        livez_probe_failed_count=counts[2],
        poll_window_s=poll_window_s,
        terminal_details=term_details,
        terminal_times_s=term_times,
    )


async def _collect_post_oom_worker_health(
    fault_env: FaultEnv,
    *,
    metrics_client: WorkerMetricsClient,
    container_pid_before: int,
    restart_base: int,
    worker_parent_pid: int,
    initial_exit_code: int | None,
) -> _PostOomWorkerHealth:
    st_after = fault_env.docker.inspect(L6_SERVICE)
    running_after = st_after.running
    pid_unchanged = (
        running_after
        and container_pid_before >= MIN_VALID_CONTAINER_PID
        and st_after.pid == container_pid_before
    )
    exit_code = initial_exit_code if initial_exit_code is not None else (
        None if running_after else st_after.exit_code
    )
    restart_delta = st_after.restart_count - restart_base
    docker_oom = fault_env.docker.inspect_memory_limits(L6_SERVICE).oom_killed
    parent_proc = ChildProcState.NOT_SAMPLED
    health_after = HttpProbeOutcome.NOT_SAMPLED
    if running_after:
        if worker_parent_pid >= MIN_NON_INIT_PID:
            parent_proc = fault_env.docker.sample_proc_state(L6_SERVICE, worker_parent_pid)
        poll = await asyncio.to_thread(
            functools.partial(
                _poll_livez_and_readyz,
                metrics_client,
                timeout_s=L6_POST_OOM_READYZ_TIMEOUT_S,
                wait_bodies=L6_POST_OOM_WAIT_BODIES,
            ),
        )
        health_after = _ready_poll_as_probe_result(poll).outcome
    return _PostOomWorkerHealth(
        worker_running_after=running_after,
        worker_container_pid_unchanged=pid_unchanged,
        worker_exit_code=exit_code,
        worker_restart_delta=restart_delta,
        docker_state_oom_killed=docker_oom,
        worker_parent_proc_state_after=parent_proc,
        worker_livez_and_readyz_after=health_after,
    )


async def _verify_started_before_fault(
    fault_env: FaultEnv,
    handles: list[TaskHandle[Any, Any]],
) -> bool:
    pg_before = fetch_pg_clock_epoch(fault_env.direct_db_url)
    for handle in handles:
        detail = await read_task_detail(instance.app, handle.task_id)
        att_start = task_attempt_started_epoch(detail) if detail is not None else None
        if att_start is None or not (att_start < pg_before):
            return False
    return True


async def _verify_isolated_siblings_and_followup(
    fault_env: FaultEnv,
    *,
    run_id: str,
    sib_cases: list[str],
    sib_handles: list[TaskHandle[Any, Any]],
    sib_pids: list[int],
    expected_task_ids: list[str],
) -> tuple[tuple[ChildProcState, ...], int, int, int, int, bool]:
    sib_proc_states = tuple(
        fault_env.docker.sample_proc_state(L6_SERVICE, spid) for spid in sib_pids
    )
    for sib_case in sib_cases:
        fault_env.write_gate(run_id, f'{sib_case}_finish')

    completed = 0
    val_matched = 0
    single_att = 0
    same_pid = 0
    for sib_case, sib_handle, orig_pid in zip(sib_cases, sib_handles, sib_pids, strict=True):
        s_read, s_detail, s_timed_out = await _wait_single_task_bounded(
            sib_handle,
            timeout_s=L6_SIBLING_COMPLETE_TIMEOUT_S,
        )
        expected_val = f'l6_sibling_ok:{sib_case}'
        if not s_timed_out and s_detail is not None:
            if s_detail.task_row.status == 'COMPLETED':
                completed += 1
            if len(s_detail.attempts) == 1:
                single_att += 1
            if (
                isinstance(s_read, Ok)
                and isinstance(s_read.ok_value, Succeeded)
                and s_read.ok_value.value == expected_val
            ):
                val_matched += 1
        fin_marker = fault_env.read_marker_if_exists(run_id, f'{sib_case}_finishing.json')
        if fin_marker is not None and int(fin_marker.get('pid', -1)) == orig_pid:
            same_pid += 1

    followup_ok = False
    followup_label = f'l6_iso_followup:{run_id}'
    sent_followup = await send_task(fault_echo, label=followup_label)
    if is_ok(sent_followup):
        f_handle = sent_followup.ok_value
        expected_task_ids.append(str(f_handle.task_id))
        f_read, f_detail, f_timed_out = await _wait_single_task_bounded(
            f_handle,
            timeout_s=L6_FOLLOWUP_TIMEOUT_S,
        )
        followup_ok = (
            not f_timed_out
            and f_detail is not None
            and f_detail.task_row.status == 'COMPLETED'
            and isinstance(f_read, Ok)
            and isinstance(f_read.ok_value, Succeeded)
            and f_read.ok_value.value == followup_label
        )
    return sib_proc_states, completed, val_matched, single_att, same_pid, followup_ok


async def _verify_shared_async_followup(
    fault_env: FaultEnv,
    *,
    run_id: str,
    old_shared_pid: int,
    expected_task_ids: list[str],
) -> tuple[bool, bool, int | None]:
    followup_case = 'sa_followup'
    followup_label = f'l6_sa_followup:{run_id}'
    sent = await send_task(fault_l6_shared_async_echo, 
        run_id=run_id,
        case_id=followup_case,
        label=followup_label,
    )
    if not is_ok(sent):
        return False, False, None
    f_handle = sent.ok_value
    expected_task_ids.append(str(f_handle.task_id))
    f_read, f_detail, f_timed_out = await _wait_single_task_bounded(
        f_handle,
        timeout_s=L6_FOLLOWUP_TIMEOUT_S,
    )
    ok = (
        not f_timed_out
        and f_detail is not None
        and f_detail.task_row.status == 'COMPLETED'
        and isinstance(f_read, Ok)
        and isinstance(f_read.ok_value, Succeeded)
        and f_read.ok_value.value == followup_label
    )
    done_marker = fault_env.read_marker_if_exists(run_id, f'{followup_case}_done.json')
    followup_pid: int | None = None
    new_pid = False
    if done_marker is not None and isinstance(done_marker.get('pid'), int):
        followup_pid = int(done_marker['pid'])
        new_pid = followup_pid >= MIN_VALID_CONTAINER_PID and followup_pid != old_shared_pid
    return ok, new_pid, followup_pid


def _empty_post_oom_health(poll: _OomPollResult) -> _PostOomWorkerHealth:
    return _PostOomWorkerHealth(
        worker_running_after=False,
        worker_container_pid_unchanged=False,
        worker_exit_code=poll.worker_exit_code,
        worker_restart_delta=0,
        docker_state_oom_killed=poll.docker_state_oom_killed,
        worker_parent_proc_state_after=ChildProcState.NOT_SAMPLED,
        worker_livez_and_readyz_after=HttpProbeOutcome.NOT_SAMPLED,
    )


async def _send_and_ready_isolated_batch(
    fault_env: FaultEnv,
    *,
    run_id: str,
    max_alloc_mib: int,
    expected_task_ids: list[str],
) -> tuple[str, list[str], TaskHandle[Any, Any], list[TaskHandle[Any, Any]], list[dict[str, Any]]]:
    rogue_case = 'iso_rogue'
    sib_cases = [f'iso_sib_{i}' for i in range(L6_ISOLATED_SIBLING_COUNT)]
    sent_rogue = await send_task(fault_l6_oom_isolated, 
        run_id=run_id, case_id=rogue_case, hold_timeout_s=L6_HOLD_TIMEOUT_S,
        max_alloc_mib=max_alloc_mib, max_wall_s=L6_ROGUE_MAX_WALL_S,
    )
    if not is_ok(sent_rogue):
        raise _PreFaultSetupError(f'send_async rogue isolated failed: {sent_rogue}')
    rogue_handle = sent_rogue.ok_value
    expected_task_ids.append(str(rogue_handle.task_id))
    sib_handles: list[TaskHandle[Any, Any]] = []
    for sib_case in sib_cases:
        sent_sib = await send_task(fault_l6_sibling_isolated, 
            run_id=run_id, case_id=sib_case, hold_timeout_s=L6_HOLD_TIMEOUT_S,
        )
        if not is_ok(sent_sib):
            raise _PreFaultSetupError(f'send_async sibling {sib_case} failed: {sent_sib}')
        sib_handles.append(sent_sib.ok_value)
        expected_task_ids.append(str(sent_sib.ok_value.task_id))
    try:
        ready = fault_env.wait_all_markers(
            run_id, [f'{rogue_case}_ready.json', *(f'{c}_ready.json' for c in sib_cases)],
            timeout_s=L6_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        for sib_case in sib_cases:
            fault_env.write_gate(run_id, f'{sib_case}_finish')
        raise _PreFaultSetupError(f'isolated ready markers timeout: {exc}') from exc
    markers = [ready[f'{rogue_case}_ready.json'], *(ready[f'{c}_ready.json'] for c in sib_cases)]
    return rogue_case, sib_cases, rogue_handle, sib_handles, markers


def _format_isolated_metrics(
    obs: L6IsolatedSubcaseObservation,
    *,
    baseline_mem: int | None,
    worker_parent_pid: int,
    docker_oom: bool,
    rogue_pid: int,
    sib_pids: list[int],
) -> dict[str, Any]:
    return {
        'baseline_memory_current_bytes': baseline_mem,
        'immediate_crash_bound_s': obs.immediate_crash_bound_s,
        'worker_parent_pid': worker_parent_pid,
        'worker_parent_proc_state_after': obs.worker_parent_proc_state_after.value,
        'worker_container_pid_unchanged': obs.worker_container_pid_unchanged,
        'worker_exit_code': obs.worker_exit_code,
        'docker_state_oom_killed_diagnostic': docker_oom,
        'rogue_pid': rogue_pid,
        'sibling_pids': sib_pids,
        'oom_kill': oom_kill_counter_text(obs.oom_kill),
        'oom_kill_counter_state': type(obs.oom_kill).__name__,
        'worker_docker_oom_killed': obs.worker_docker_oom_killed,
        'oom_group_kill_delta': obs.oom_group_kill_delta,
        'watchdog_triggered': obs.watchdog_triggered,
        'worker_running_throughout': obs.worker_running_throughout,
        'worker_running_after': obs.worker_running_after,
        'worker_restart_count': obs.worker_restart_count,
        'worker_livez_ok_count': obs.worker_livez_ok_count,
        'worker_livez_non_200_count': obs.worker_livez_non_200_count,
        'worker_livez_probe_failed_count': obs.worker_livez_probe_failed_count,
        'min_worker_livez_samples': obs.min_worker_livez_samples,
        'worker_livez_and_readyz_after': obs.worker_livez_and_readyz_after.value,
        'metrics_scrape_ok_count': obs.metrics_scrape_ok_count,
        'metrics_scrape_failed_count': obs.metrics_scrape_failed_count,
        'metrics_final_scrape_ok': obs.metrics_final_scrape_ok,
        'children_replaced_delta': obs.children_replaced_delta,
        'rogue_status': obs.rogue_status,
        'rogue_error_code': obs.rogue_error_code,
        'rogue_attempts_count': obs.rogue_attempts_count,
        'rogue_single_started_at_proven': obs.rogue_single_started_at_proven,
        'harness_rogue_start_markers_count': obs.rogue_start_markers_count,
        'rogue_recorded_by': obs.rogue_recorded_by,
        'rogue_time_to_terminal_s': obs.rogue_time_to_terminal_s,
        'rogue_proc_state_after': obs.rogue_proc_state_after.value,
        'sibling_proc_states_after': [s.value for s in obs.sibling_proc_states_after],
        'siblings_completed_count': obs.siblings_completed_count,
        'siblings_value_matched_count': obs.siblings_value_matched_count,
        'siblings_single_attempt_count': obs.siblings_single_attempt_count,
        'siblings_same_pid_count': obs.siblings_same_pid_count,
        'followup_isolated_succeeded': obs.followup_isolated_succeeded,
    }


async def _execute_isolated_subcase(
    fault_env: FaultEnv,
    *,
    run_id: str,
    metrics_client: WorkerMetricsClient,
    max_alloc_mib: int,
    immediate_crash_bound_s: float,
    expected_task_ids: list[str],
) -> tuple[L6IsolatedSubcaseObservation, dict[str, Any]]:
    fault_env.clear_fault_injected()
    rogue_case, sib_cases, rogue_handle, sib_handles, markers = await _send_and_ready_isolated_batch(
        fault_env, run_id=run_id, max_alloc_mib=max_alloc_mib, expected_task_ids=expected_task_ids,
    )
    all_handles = [rogue_handle, *sib_handles]
    rogue_pid, sib_pids = int(markers[0]['pid']), [int(m['pid']) for m in markers[1:]]
    parent_pids = {int(m['ppid']) for m in markers}
    parent_pid_shared = len(parent_pids) == 1 and next(iter(parent_pids)) >= MIN_NON_INIT_PID
    worker_parent_pid = next(iter(parent_pids)) if parent_pid_shared else -1
    started_before = await _verify_started_before_fault(fault_env, all_handles)
    cg_before = fault_env.docker.read_cgroup_memory(L6_SERVICE)
    if isinstance(cg_before, CgroupV2Absent):
        raise _PreFaultSetupError(f'cgroup v2 disappeared before isolated fault: {cg_before.reason}')
    st_before = fault_env.docker.inspect(L6_SERVICE)
    replaced_before = parse_children_replaced(await _wait_metrics_text_ready(metrics_client), execution='ISOLATED')
    try:
        t_go = time.monotonic()
        fault_env.write_gate(run_id, f'{rogue_case}_go')
        fault_env.mark_fault_injected(f'L6-isolated rogue OOM pid={rogue_pid} beside {len(sib_pids)} siblings')
        poll = await _poll_oom_until_terminal_or_stop(
            fault_env, metrics_client=metrics_client, watched_handles=[rogue_handle], cg_before=cg_before, t_go=t_go,
        )
        rep_delta = s_ok = s_fail = sib_done = sib_val = sib_att1 = sib_same = 0
        final_scrape_ok = followup_ok = False
        rogue_proc = ChildProcState.NOT_SAMPLED
        sib_procs = tuple(ChildProcState.NOT_SAMPLED for _ in sib_pids)
        health = _empty_post_oom_health(poll)
        if poll.worker_running_throughout and not poll.watchdog_triggered:
            rep_delta, rogue_proc, s_ok, s_fail, final_scrape_ok = await _wait_children_replaced_and_proc_gone(
                fault_env, metrics_client=metrics_client, execution='ISOLATED',
                replaced_before=replaced_before, killed_pid=rogue_pid,
            )
            sib_procs, sib_done, sib_val, sib_att1, sib_same, followup_ok = await _verify_isolated_siblings_and_followup(
                fault_env, run_id=run_id, sib_cases=sib_cases, sib_handles=sib_handles,
                sib_pids=sib_pids, expected_task_ids=expected_task_ids,
            )
            health = await _collect_post_oom_worker_health(
                fault_env, metrics_client=metrics_client, container_pid_before=st_before.pid,
                restart_base=st_before.restart_count, worker_parent_pid=worker_parent_pid,
                initial_exit_code=poll.worker_exit_code,
            )
    finally:
        for sib_case in sib_cases:
            fault_env.write_gate(run_id, f'{sib_case}_finish')
    rogue_tid = str(rogue_handle.task_id)
    r_detail = poll.terminal_details.get(rogue_tid) or await read_task_detail(instance.app, rogue_handle.task_id)
    r_status = r_detail.task_row.status if r_detail is not None else None
    r_err = r_detail.task_row.error_code if r_detail is not None else None
    if r_detail is not None and r_status in TERMINAL_TASK_STATUSES:
        r_read = await rogue_handle.get_async(wait_ms=MIN_WAIT_SLICE_MS)
        if isinstance(r_read, Ok) and isinstance(r_read.ok_value, Failed):
            r_err = _extract_error_code_str(r_read.ok_value.error)
    obs = L6IsolatedSubcaseObservation(
        expected_siblings=L6_ISOLATED_SIBLING_COUNT, immediate_crash_bound_s=immediate_crash_bound_s,
        mode_proven=all(execution_mode_matches_marker(TaskExecutionKind.ISOLATED, m) for m in markers),
        marker_ids_match_sent=all(str(m.get('task_id')) == str(h.task_id) for m, h in zip(markers, all_handles, strict=True)),
        distinct_pids_count=len(set([rogue_pid, *sib_pids])), parent_pid_shared=parent_pid_shared,
        started_before_fault_proven=started_before, worker_running_throughout=poll.worker_running_throughout,
        worker_running_after=health.worker_running_after, worker_parent_proc_state_after=health.worker_parent_proc_state_after,
        worker_container_pid_unchanged=health.worker_container_pid_unchanged, worker_exit_code=health.worker_exit_code,
        worker_restart_count=health.worker_restart_delta, watchdog_triggered=poll.watchdog_triggered,
        oom_kill=poll.oom_kill, worker_docker_oom_killed=health.docker_state_oom_killed, oom_group_kill_delta=poll.oom_group_kill_delta,
        metrics_scrape_ok_count=s_ok, metrics_scrape_failed_count=s_fail, metrics_final_scrape_ok=final_scrape_ok,
        children_replaced_delta=rep_delta, worker_livez_ok_count=poll.livez_ok_count,
        worker_livez_non_200_count=poll.livez_non_200_count, worker_livez_probe_failed_count=poll.livez_probe_failed_count,
        min_worker_livez_samples=_compute_min_livez_samples(poll.poll_window_s),
        worker_livez_and_readyz_after=health.worker_livez_and_readyz_after, rogue_status=r_status,
        rogue_error_code=r_err, rogue_attempts_count=len(r_detail.attempts) if r_detail is not None else 0,
        rogue_single_started_at_proven=_single_started_at_proven(r_detail),
        rogue_start_markers_count=len(fault_env.read_jsonl(run_id, f'{rogue_case}_starts.jsonl')),
        rogue_recorded_by=attempt_recorded_by_kind(r_detail.attempts[0].phases) if r_detail is not None and r_detail.attempts else None,
        rogue_time_to_terminal_s=poll.terminal_times_s.get(rogue_tid), rogue_proc_state_after=rogue_proc,
        sibling_proc_states_after=sib_procs, siblings_completed_count=sib_done, siblings_value_matched_count=sib_val,
        siblings_single_attempt_count=sib_att1, siblings_same_pid_count=sib_same, followup_isolated_succeeded=followup_ok,
    )
    return obs, _format_isolated_metrics(
        obs, baseline_mem=cg_before.memory_current_bytes, worker_parent_pid=worker_parent_pid,
        docker_oom=health.docker_state_oom_killed, rogue_pid=rogue_pid, sib_pids=sib_pids,
    )


async def _send_and_ready_shared_async_batch(
    fault_env: FaultEnv,
    *,
    run_id: str,
    max_alloc_mib: int,
    expected_task_ids: list[str],
) -> tuple[str, list[str], list[TaskHandle[Any, Any]], list[dict[str, Any]]]:
    rogue_case = 'sa_rogue'
    neighbor_cases = [f'sa_neighbor_{i}' for i in range(L6_SHARED_ASYNC_NEIGHBOR_COUNT)]
    all_cases = [rogue_case, *neighbor_cases]
    sent_rogue = await send_task(fault_l6_oom_shared_async, 
        run_id=run_id, case_id=rogue_case, hold_timeout_s=L6_HOLD_TIMEOUT_S,
        max_alloc_mib=max_alloc_mib, max_wall_s=L6_ROGUE_MAX_WALL_S,
    )
    if not is_ok(sent_rogue):
        raise _PreFaultSetupError(f'send_async rogue shared_async failed: {sent_rogue}')
    handles: list[TaskHandle[Any, Any]] = [sent_rogue.ok_value]
    expected_task_ids.append(str(sent_rogue.ok_value.task_id))
    for n_case in neighbor_cases:
        sent_n = await send_task(fault_l6_neighbor_shared_async, 
            run_id=run_id, case_id=n_case, hold_timeout_s=L6_HOLD_TIMEOUT_S,
        )
        if not is_ok(sent_n):
            raise _PreFaultSetupError(f'send_async neighbor {n_case} failed: {sent_n}')
        handles.append(sent_n.ok_value)
        expected_task_ids.append(str(sent_n.ok_value.task_id))
    try:
        ready = fault_env.wait_all_markers(
            run_id, [f'{c}_ready.json' for c in all_cases], timeout_s=L6_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        for n_case in neighbor_cases:
            fault_env.write_gate(run_id, f'{n_case}_finish')
        raise _PreFaultSetupError(f'shared_async ready markers timeout: {exc}') from exc
    return rogue_case, neighbor_cases, handles, [ready[f'{c}_ready.json'] for c in all_cases]


async def _collect_shared_async_task_outcomes(
    fault_env: FaultEnv,
    *,
    run_id: str,
    all_cases: list[str],
    all_handles: list[TaskHandle[Any, Any]],
    poll: _OomPollResult,
) -> tuple[int, int, int, int, int, list[dict[str, Any]]]:
    crashed = att1 = started1 = starts1 = worker_rec = 0
    per_task: list[dict[str, Any]] = []
    for c_name, handle in zip(all_cases, all_handles, strict=True):
        tid = str(handle.task_id)
        detail = poll.terminal_details.get(tid) or await read_task_detail(instance.app, handle.task_id)
        status = detail.task_row.status if detail is not None else None
        err_code = detail.task_row.error_code if detail is not None else None
        if detail is not None and status in TERMINAL_TASK_STATUSES:
            r_read = await handle.get_async(wait_ms=MIN_WAIT_SLICE_MS)
            if isinstance(r_read, Ok) and isinstance(r_read.ok_value, Failed):
                err_code = _extract_error_code_str(r_read.ok_value.error)
        att_cnt = len(detail.attempts) if detail is not None else 0
        s1 = _single_started_at_proven(detail)
        rec_by = attempt_recorded_by_kind(detail.attempts[0].phases) if detail is not None and detail.attempts else None
        markers_cnt = len(fault_env.read_jsonl(run_id, f'{c_name}_starts.jsonl'))
        crashed += int(
            status == 'FAILED' and err_code == 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS',
        )
        att1 += int(att_cnt == 1)
        started1 += int(s1)
        starts1 += int(markers_cnt == 1)
        worker_rec += int(rec_by == 'worker')
        per_task.append({
            'case': c_name, 'task_id': tid, 'status': status, 'error_code': err_code,
            'attempts': att_cnt, 'single_started_at_proven': s1,
            'harness_start_markers': markers_cnt, 'recorded_by': rec_by,
            'time_to_terminal_s': poll.terminal_times_s.get(tid),
        })
    return crashed, att1, started1, starts1, worker_rec, per_task


def _format_shared_async_metrics(
    obs: L6SharedAsyncSubcaseObservation,
    *,
    baseline_mem: int | None,
    worker_parent_pid: int,
    docker_oom: bool,
    old_shared_pid: int,
    followup_pid: int | None,
    per_task: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        'baseline_memory_current_bytes': baseline_mem,
        'immediate_crash_bound_s': obs.immediate_crash_bound_s,
        'worker_parent_pid': worker_parent_pid,
        'worker_parent_proc_state_after': obs.worker_parent_proc_state_after.value,
        'worker_container_pid_unchanged': obs.worker_container_pid_unchanged,
        'worker_exit_code': obs.worker_exit_code,
        'docker_state_oom_killed_diagnostic': docker_oom,
        'old_shared_pid': old_shared_pid,
        'followup_pid': followup_pid,
        'oom_kill': oom_kill_counter_text(obs.oom_kill),
        'oom_kill_counter_state': type(obs.oom_kill).__name__,
        'worker_docker_oom_killed': obs.worker_docker_oom_killed,
        'oom_group_kill_delta': obs.oom_group_kill_delta,
        'watchdog_triggered': obs.watchdog_triggered,
        'worker_running_throughout': obs.worker_running_throughout,
        'worker_running_after': obs.worker_running_after,
        'worker_restart_count': obs.worker_restart_count,
        'worker_livez_ok_count': obs.worker_livez_ok_count,
        'worker_livez_non_200_count': obs.worker_livez_non_200_count,
        'worker_livez_probe_failed_count': obs.worker_livez_probe_failed_count,
        'min_worker_livez_samples': obs.min_worker_livez_samples,
        'worker_livez_and_readyz_after': obs.worker_livez_and_readyz_after.value,
        'metrics_scrape_ok_count': obs.metrics_scrape_ok_count,
        'metrics_scrape_failed_count': obs.metrics_scrape_failed_count,
        'metrics_final_scrape_ok': obs.metrics_final_scrape_ok,
        'children_replaced_delta': obs.children_replaced_delta,
        'failed_worker_crashed_count': obs.failed_worker_crashed_count,
        'single_attempt_tasks_count': obs.single_attempt_tasks_count,
        'single_started_at_tasks_count': obs.single_started_at_tasks_count,
        'harness_single_start_marker_tasks_count': obs.single_start_marker_tasks_count,
        'worker_recorded_tasks_count': obs.worker_recorded_tasks_count,
        'max_time_to_terminal_s': obs.max_time_to_terminal_s,
        'shared_proc_state_after': obs.shared_proc_state_after.value,
        'followup_shared_async_succeeded': obs.followup_shared_async_succeeded,
        'followup_shared_async_new_pid': obs.followup_shared_async_new_pid,
        'tasks': per_task,
    }


async def _execute_shared_async_subcase(
    fault_env: FaultEnv,
    *,
    run_id: str,
    metrics_client: WorkerMetricsClient,
    max_alloc_mib: int,
    immediate_crash_bound_s: float,
    expected_task_ids: list[str],
) -> tuple[L6SharedAsyncSubcaseObservation, dict[str, Any]]:
    fault_env.clear_fault_injected()
    rogue_case, neighbor_cases, all_handles, markers = await _send_and_ready_shared_async_batch(
        fault_env, run_id=run_id, max_alloc_mib=max_alloc_mib, expected_task_ids=expected_task_ids,
    )
    all_cases = [rogue_case, *neighbor_cases]
    shared_pids = [int(m['pid']) for m in markers]
    old_shared_pid = shared_pids[0]
    parent_pids = {int(m['ppid']) for m in markers}
    parent_pid_shared = len(parent_pids) == 1 and next(iter(parent_pids)) >= MIN_NON_INIT_PID
    worker_parent_pid = next(iter(parent_pids)) if parent_pid_shared else -1
    started_before = await _verify_started_before_fault(fault_env, all_handles)
    cg_before = fault_env.docker.read_cgroup_memory(L6_SERVICE)
    if isinstance(cg_before, CgroupV2Absent):
        raise _PreFaultSetupError(f'cgroup v2 disappeared before shared_async fault: {cg_before.reason}')
    st_before = fault_env.docker.inspect(L6_SERVICE)
    replaced_before = parse_children_replaced(await _wait_metrics_text_ready(metrics_client), execution='SHARED_ASYNC')
    try:
        t_go = time.monotonic()
        fault_env.write_gate(run_id, f'{rogue_case}_go')
        fault_env.mark_fault_injected(f'L6-shared-async rogue OOM shared_pid={old_shared_pid} seats={len(all_cases)}')
        poll = await _poll_oom_until_terminal_or_stop(
            fault_env, metrics_client=metrics_client, watched_handles=all_handles, cg_before=cg_before, t_go=t_go,
        )
        rep_delta = s_ok = s_fail = 0
        final_scrape_ok = followup_ok = followup_new_pid = False
        followup_pid: int | None = None
        shared_proc = ChildProcState.NOT_SAMPLED
        health = _empty_post_oom_health(poll)
        if poll.worker_running_throughout and not poll.watchdog_triggered:
            rep_delta, shared_proc, s_ok, s_fail, final_scrape_ok = await _wait_children_replaced_and_proc_gone(
                fault_env, metrics_client=metrics_client, execution='SHARED_ASYNC',
                replaced_before=replaced_before, killed_pid=old_shared_pid,
            )
            followup_ok, followup_new_pid, followup_pid = await _verify_shared_async_followup(
                fault_env, run_id=run_id, old_shared_pid=old_shared_pid, expected_task_ids=expected_task_ids,
            )
            health = await _collect_post_oom_worker_health(
                fault_env, metrics_client=metrics_client, container_pid_before=st_before.pid,
                restart_base=st_before.restart_count, worker_parent_pid=worker_parent_pid,
                initial_exit_code=poll.worker_exit_code,
            )
    finally:
        for n_case in neighbor_cases:
            fault_env.write_gate(run_id, f'{n_case}_finish')
    crashed, att1, started1, starts1, worker_rec, per_task = await _collect_shared_async_task_outcomes(
        fault_env, run_id=run_id, all_cases=all_cases, all_handles=all_handles, poll=poll,
    )
    max_term_s = max(poll.terminal_times_s.values()) if len(poll.terminal_times_s) == len(all_cases) else None
    obs = L6SharedAsyncSubcaseObservation(
        expected_tasks=len(all_cases), immediate_crash_bound_s=immediate_crash_bound_s,
        mode_proven=all(execution_mode_matches_marker(TaskExecutionKind.SHARED_ASYNC, m) for m in markers),
        marker_ids_match_sent=all(str(m.get('task_id')) == str(h.task_id) for m, h in zip(markers, all_handles, strict=True)),
        shared_distinct_pids_count=len(set(shared_pids)), parent_pid_shared=parent_pid_shared,
        started_before_fault_proven=started_before, worker_running_throughout=poll.worker_running_throughout,
        worker_running_after=health.worker_running_after, worker_parent_proc_state_after=health.worker_parent_proc_state_after,
        worker_container_pid_unchanged=health.worker_container_pid_unchanged, worker_exit_code=health.worker_exit_code,
        worker_restart_count=health.worker_restart_delta, watchdog_triggered=poll.watchdog_triggered,
        oom_kill=poll.oom_kill, worker_docker_oom_killed=health.docker_state_oom_killed, oom_group_kill_delta=poll.oom_group_kill_delta,
        metrics_scrape_ok_count=s_ok, metrics_scrape_failed_count=s_fail, metrics_final_scrape_ok=final_scrape_ok,
        children_replaced_delta=rep_delta, worker_livez_ok_count=poll.livez_ok_count,
        worker_livez_non_200_count=poll.livez_non_200_count, worker_livez_probe_failed_count=poll.livez_probe_failed_count,
        min_worker_livez_samples=_compute_min_livez_samples(poll.poll_window_s),
        worker_livez_and_readyz_after=health.worker_livez_and_readyz_after,
        failed_worker_crashed_count=crashed, single_attempt_tasks_count=att1,
        single_started_at_tasks_count=started1, single_start_marker_tasks_count=starts1,
        worker_recorded_tasks_count=worker_rec, max_time_to_terminal_s=max_term_s,
        shared_proc_state_after=shared_proc, followup_shared_async_succeeded=followup_ok,
        followup_shared_async_new_pid=followup_new_pid,
    )
    return obs, _format_shared_async_metrics(
        obs, baseline_mem=cg_before.memory_current_bytes, worker_parent_pid=worker_parent_pid,
        docker_oom=health.docker_state_oom_killed, old_shared_pid=old_shared_pid,
        followup_pid=followup_pid, per_task=per_task,
    )


def _l6_precondition_label(timing: ProfileTiming) -> str:
    return (
        f'Linux cgroup v2 Docker Compose worker-oom container with hard mem_limit=1024m, '
        f'swap=0, memory.oom.group=0, sole active worker verified in Docker and PostgreSQL, '
        f'{L6_OOM_WATCHDOG_S:g}s OOM watchdog, and {L6_SUBCASE_TOTAL_TIMEOUT_S:g}s total row bound; '
        f'profile={timing.name}'
    )


async def _run_l6_row_lifecycle(
    fault_env: FaultEnv,
    *,
    row_id: str,
    fault_label: str,
    invariant_label: str,
    run_subcase: Any,
) -> tuple[
    _PreflightGateResult | None,
    Any,
    dict[str, Any],
    str | None,
    str | None,
    bool,
    list[str],
    list[str],
    bool,
]:
    """Run bounded preflight, subcase execution, and guaranteed cleanup for one L6 row."""
    started = time.monotonic()
    timing = fault_env.timing
    precondition_label = _l6_precondition_label(timing)
    if not fault_env.docker.has_service(L6_SERVICE):
        fault_env.record_not_exercised(
            row=row_id, fault=fault_label, invariant=invariant_label, clients='Python',
            precondition=precondition_label,
            reason=f'Compose service {L6_SERVICE!r} not created in this environment',
            duration_s=round(time.monotonic() - started, 2), metrics={'profile': timing.name},
        )
        return None, None, {}, None, None, False, [], [], True

    metrics_client = WorkerMetricsClient(L6_METRICS_URL, timeout_s=L6_METRICS_TIMEOUT_S)
    cleanup_errors: list[str] = []
    expected_task_ids: list[str] = []
    watchdog_killed = False
    preflight: _PreflightGateResult | None = None
    case_obs: Any = None
    case_metrics: dict[str, Any] = {}
    setup_error: str | None = None
    post_fault_error: str | None = None
    try:
        async with asyncio.timeout(L6_SUBCASE_TOTAL_TIMEOUT_S):
            try:
                preflight = await _run_l6_preflight_gate(fault_env, metrics_client=metrics_client)
            except _L6_OPERATIONAL_ERRORS as exc:
                setup_error = f'{type(exc).__name__}: {exc}'
            if preflight is not None and preflight.cgroup_safety_proven and preflight.sole_worker_proven and setup_error is None:
                try:
                    case_obs, case_metrics = await run_subcase(metrics_client, preflight, expected_task_ids)
                    watchdog_killed = bool(case_obs.watchdog_triggered)
                except _L6_OPERATIONAL_ERRORS as exc:
                    if not fault_env.fault_injected:
                        setup_error = f'{type(exc).__name__}: {exc}'
                    else:
                        post_fault_error = f'{type(exc).__name__}: {exc}'
    except TimeoutError:
        msg = f'total row bound ({L6_SUBCASE_TOTAL_TIMEOUT_S:g}s) exceeded'
        if not fault_env.fault_injected:
            setup_error = f'{msg} before fault'
        else:
            post_fault_error = msg
    finally:
        await _cleanup_worker_oom(fault_env, cleanup_errors=cleanup_errors, watchdog_killed=watchdog_killed)

    if preflight is not None and preflight.refusal_reason is not None and setup_error is None:
        fault_env.record_not_exercised(
            row=row_id, fault=fault_label, invariant=invariant_label, clients='Python',
            precondition=precondition_label, reason=preflight.refusal_reason,
            duration_s=round(time.monotonic() - started, 2),
            metrics={'profile': timing.name, **preflight.diagnostics, 'cleanup_errors': cleanup_errors},
        )
        if cleanup_errors:
            pytest.fail(f'{row_id}: cleanup errors on NOT_EXERCISED: {cleanup_errors}')
        return preflight, None, {}, None, None, False, cleanup_errors, expected_task_ids, True
    return (
        preflight, case_obs, case_metrics, setup_error, post_fault_error,
        watchdog_killed, cleanup_errors, expected_task_ids, False,
    )


@pytest.mark.fault_row('L6-isolated')
@pytest.mark.asyncio(loop_scope='session')
async def test_l06_isolated_child_oom(fault_env: FaultEnv) -> None:
    """Fault Row ``L6-isolated``: cgroup v2 OOM kill of an ISOLATED child beside 3 siblings."""
    started = time.monotonic()
    timing = fault_env.timing
    bound_s = derive_l6_immediate_crash_bound_s(timing)
    fault_label = (
        'Linux cgroup v2 OOM kill (mem_limit=1024m, swap=0, memory.oom.group=0) of rogue '
        'ISOLATED child beside 3 healthy siblings'
    )
    invariant_label = (
        'OOM-killed ISOLATED child fails FAILED (ATTEMPT_CRASHED_ITS_CHILD_PROCESS) within derived immediate crash '
        'bound (1 attempt, 1 started_at, recorded_by=worker, harness 1 start marker) while all 3 '
        'healthy siblings complete on their original PIDs and worker parent stays alive and replaces the child'
    )
    preflight, obs, c_metrics, setup_err, post_err, wd_killed, cleanup_errs, exp_ids, recorded = (
        await _run_l6_row_lifecycle(
            fault_env, row_id='L6-isolated', fault_label=fault_label, invariant_label=invariant_label,
            run_subcase=lambda mc, pf, eids: _execute_isolated_subcase(
                fault_env, run_id=fault_env.new_run_id('l6_iso'), metrics_client=mc,
                max_alloc_mib=pf.max_alloc_mib, immediate_crash_bound_s=bound_s, expected_task_ids=eids,
            ),
        )
    )
    if recorded:
        return
    decision = decide_l06_isolated_verdict(
        L6IsolatedRowObservation(
            cgroup_safety_proven=preflight.cgroup_safety_proven if preflight is not None else False,
            sole_worker_proven=preflight.sole_worker_proven if preflight is not None else False,
            memory_max_bytes=preflight.memory_max_bytes if preflight is not None else None,
            swap_max_bytes=preflight.swap_max_bytes if preflight is not None else None,
            oom_group=preflight.oom_group if preflight is not None else None,
            case=obs, setup_error=setup_err, post_fault_error=post_err,
        ),
    )
    summary = (
        f'oom_kill={oom_kill_counter_text(obs.oom_kill)}, docker_oom_killed={obs.worker_docker_oom_killed}, exit_code={obs.worker_exit_code}, '
        f'rogue={obs.rogue_status}/{obs.rogue_error_code}@{obs.rogue_time_to_terminal_s}s(<= {bound_s}s, '
        f'att={obs.rogue_attempts_count}, started_at1={obs.rogue_single_started_at_proven}, '
        f'by={obs.rogue_recorded_by}, harness_starts={obs.rogue_start_markers_count}), '
        f'siblings_ok={obs.siblings_completed_count}/{obs.expected_siblings}(same_pid={obs.siblings_same_pid_count}), '
        f'replaced=+{obs.children_replaced_delta}, worker_alive={obs.worker_running_after}'
        f'(parent={obs.worker_parent_proc_state_after.value}), followup={obs.followup_isolated_succeeded}'
        if obs is not None else (f'setup_error={setup_err}' if setup_err is not None else f'post_fault_error={post_err}')
    )
    if decision.reason is not None:
        summary += f' [reason={decision.reason}]'
    if cleanup_errs:
        summary += f'; cleanup_errors={cleanup_errs}'
    record = RowRecord(
        row='L6-isolated', fault=fault_label, invariant=invariant_label, clients='Python',
        precondition=_l6_precondition_label(timing), verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds', summary=summary,
        duration_s=round(time.monotonic() - started, 2), invariants_ok=True,
        fault_proof=decision.fault_proof, doc_limit_ref=decision.doc_limit_ref,
        metrics={'profile': timing.name, 'preflight': preflight.diagnostics if preflight is not None else {}, **c_metrics, 'verdict_reason': decision.reason, 'cleanup_errors': cleanup_errs},
    )
    await fault_env.verify_and_record(
        record, expected_task_ids=exp_ids,
        final_exit_expectation=ExitExpectation.INJECTED_SIGKILL if wd_killed else ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errs:
        pytest.fail(f'L6-isolated: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errs}')


@pytest.mark.fault_row('L6-shared-async')
@pytest.mark.asyncio(loop_scope='session')
async def test_l06_shared_async_child_oom(fault_env: FaultEnv) -> None:
    """Fault Row ``L6-shared-async``: cgroup v2 OOM kill of a SHARED_ASYNC child sharing 4 seats."""
    started = time.monotonic()
    timing = fault_env.timing
    bound_s = derive_l6_immediate_crash_bound_s(timing)
    fault_label = (
        'Linux cgroup v2 OOM kill (mem_limit=1024m, swap=0, memory.oom.group=0) of rogue '
        'SHARED_ASYNC child co-located with 3 healthy neighbor seats'
    )
    invariant_label = (
        'OOM-killed SHARED_ASYNC child fails all 4 co-located seats FAILED (ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS) '
        'within derived immediate crash bound (1 attempt, 1 started_at, recorded_by=worker, '
        'harness 1 start marker each) while worker parent stays alive and serves follow-up on a new child PID'
    )
    preflight, obs, c_metrics, setup_err, post_err, wd_killed, cleanup_errs, exp_ids, recorded = (
        await _run_l6_row_lifecycle(
            fault_env, row_id='L6-shared-async', fault_label=fault_label, invariant_label=invariant_label,
            run_subcase=lambda mc, pf, eids: _execute_shared_async_subcase(
                fault_env, run_id=fault_env.new_run_id('l6_sa'), metrics_client=mc,
                max_alloc_mib=pf.max_alloc_mib, immediate_crash_bound_s=bound_s, expected_task_ids=eids,
            ),
        )
    )
    if recorded:
        return
    decision = decide_l06_shared_async_verdict(
        L6SharedAsyncRowObservation(
            cgroup_safety_proven=preflight.cgroup_safety_proven if preflight is not None else False,
            sole_worker_proven=preflight.sole_worker_proven if preflight is not None else False,
            memory_max_bytes=preflight.memory_max_bytes if preflight is not None else None,
            swap_max_bytes=preflight.swap_max_bytes if preflight is not None else None,
            oom_group=preflight.oom_group if preflight is not None else None,
            case=obs, setup_error=setup_err, post_fault_error=post_err,
        ),
    )
    summary = (
        f'oom_kill={oom_kill_counter_text(obs.oom_kill)}, docker_oom_killed={obs.worker_docker_oom_killed}, exit_code={obs.worker_exit_code}, '
        f'crashed={obs.failed_worker_crashed_count}/{obs.expected_tasks}@{obs.max_time_to_terminal_s}s(<= {bound_s}s, '
        f'att1={obs.single_attempt_tasks_count}, started_at1={obs.single_started_at_tasks_count}, '
        f'by_worker={obs.worker_recorded_tasks_count}, harness_starts1={obs.single_start_marker_tasks_count}), '
        f'replaced=+{obs.children_replaced_delta}, worker_alive={obs.worker_running_after}'
        f'(parent={obs.worker_parent_proc_state_after.value}), '
        f'followup={obs.followup_shared_async_succeeded}(new_pid={obs.followup_shared_async_new_pid})'
        if obs is not None else (f'setup_error={setup_err}' if setup_err is not None else f'post_fault_error={post_err}')
    )
    if decision.reason is not None:
        summary += f' [reason={decision.reason}]'
    if cleanup_errs:
        summary += f'; cleanup_errors={cleanup_errs}'
    record = RowRecord(
        row='L6-shared-async', fault=fault_label, invariant=invariant_label, clients='Python',
        precondition=_l6_precondition_label(timing), verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds', summary=summary,
        duration_s=round(time.monotonic() - started, 2), invariants_ok=True,
        fault_proof=decision.fault_proof, doc_limit_ref=decision.doc_limit_ref,
        metrics={'profile': timing.name, 'preflight': preflight.diagnostics if preflight is not None else {}, **c_metrics, 'verdict_reason': decision.reason, 'cleanup_errors': cleanup_errs},
    )
    await fault_env.verify_and_record(
        record, expected_task_ids=exp_ids,
        final_exit_expectation=ExitExpectation.INJECTED_SIGKILL if wd_killed else ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errs:
        pytest.fail(f'L6-shared-async: cleanup errors recorded beside verdict {record.verdict.value}: {cleanup_errs}')
