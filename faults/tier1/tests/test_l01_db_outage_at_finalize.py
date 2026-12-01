"""Fault Rows L1-refuse, L1-blackhole, L1-pause, L1-modes: DB outage during task finalize.

Calibrated under ``default-bounds`` (``database_outage_tolerance=tolerate(60s, 256 MiB)``,
``fail_closed_window=150s``, ``regain_bound=95s``). One independent verdict per matrix cell
under ``task-end-survives-outage`` so no cell colors another:

- ``L1-refuse`` (``task-end-survives-outage/refuse``): Toxiproxy ``enabled=False`` on
  ``worker-pg`` and ``worker-session-pg`` for ``ISOLATED`` tasks across 2s, 5s, and 30s
  outages; proves proxy disabled AND zero ``fault_worker`` / ``fault_worker_session``
  backends in ``pg_stat_activity``.
- ``L1-blackhole`` (``task-end-survives-outage/blackhole``): Toxiproxy ``timeout=0`` silent
  packet drop on ``worker-pg`` and ``worker-session-pg`` for ``ISOLATED`` (5s).
- ``L1-pause`` (``task-end-survives-outage/pause``): ``docker pause postgres`` (frozen server,
  live TCP sockets) for ``ISOLATED`` (5s).
- ``L1-modes`` (``task-end-survives-outage/modes``): active ``refuse`` (2s, 5s) across
  ``SHARED_ASYNC``, ``SHARED_THREAD``, and a simultaneous 64-row ``SHARED_ASYNC`` batch end.

Clock model: worker task markers (``ts_wall``) and runner timestamps (``t_outage_end_wall``)
share the single Linux Docker host ``CLOCK_REALTIME`` clock; ``PAUSE`` compares PostgreSQL
server terminal timestamps against runner ``CLOCK_REALTIME`` bounded by ``PAUSE_CLOCK_SKEW_S``.
Each sub-case proves outage active at start, after returning markers, and before restore,
verifies zero worker restarts and single-attempt completion, and verifies cleanup restoration.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Final, assert_never

import pytest

from horsies import TaskHandle, is_ok
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.instance import (
    fault_l1_batch_finalize,
    fault_l1_finalize,
    fault_l1_finalize_shared_async,
    fault_l1_finalize_shared_thread,
)
from faults.tier1.harness.db import (
    list_app_backend_pids,
    probe_postgres_unresponsive,
    wait_postgres,
)
from faults.tier1.harness.public_api import (
    TERMINAL_TASK_STATUSES,
    read_task_detail,
    task_terminal_epoch,
    wait_task_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L1FaultMode,
    L1Observation,
    L1SubcaseObservation,
    TaskExecutionKind,
    decide_l01_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import (
    POSTGRES_READY_TIMEOUT_S,
    FaultEnv,
    PostgresUnpauseError,
    _ensure_postgres_unpaused,
)

HOLD_TIMEOUT_MIN_S: Final = 60.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
OUTAGE_POLL_INTERVAL_S: Final = 0.25
OUTAGE_EFFECTIVE_TOLERANCE_S: Final = 0.25
BACKEND_DRAIN_WAIT_S: Final = 5.0
BACKEND_DRAIN_POLL_S: Final = 0.1
BATCH_RETURNING_SPREAD_MAX_MS: Final = 1_000.0
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 60.0
REAPER_CYCLES_WAIT: Final = 3
BATCH_SIZE: Final = 64
BATCH_IO_CONCURRENCY: Final = 8
PAUSE_CLOCK_SKEW_S: Final = 0.5
PAUSE_PROBE_CONNECT_TIMEOUT_S: Final = 1
PAUSE_PROBE_WALL_TIMEOUT_S: Final = 2.0
WORKER_APP_NAMES: Final[tuple[str, ...]] = ('fault_worker', 'fault_worker_session')


@dataclass(frozen=True, slots=True)
class L1SubcaseSpec:
    case_id: str
    fault_mode: L1FaultMode
    execution_mode: TaskExecutionKind
    outage_s: float
    batch_size: int = 1


L1_REFUSE_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec('refuse_2s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 2.0),
    L1SubcaseSpec('refuse_5s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 5.0),
    L1SubcaseSpec('refuse_30s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 30.0),
)

L1_BLACKHOLE_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec('blackhole_5s', L1FaultMode.BLACKHOLE, TaskExecutionKind.ISOLATED, 5.0),
)

L1_PAUSE_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec('pause_5s', L1FaultMode.PAUSE, TaskExecutionKind.ISOLATED, 5.0),
)

L1_MODES_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec(
        'shared_async_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        2.0,
    ),
    L1SubcaseSpec(
        'shared_async_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        5.0,
    ),
    L1SubcaseSpec(
        'shared_thread_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_THREAD,
        2.0,
    ),
    L1SubcaseSpec(
        'shared_thread_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_THREAD,
        5.0,
    ),
    L1SubcaseSpec(
        'batch64_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        2.0,
        BATCH_SIZE,
    ),
    L1SubcaseSpec(
        'batch64_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        5.0,
        BATCH_SIZE,
    ),
)

L1_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    *L1_REFUSE_SUBCASES,
    *L1_BLACKHOLE_SUBCASES,
    *L1_PAUSE_SUBCASES,
    *L1_MODES_SUBCASES,
)


def _verify_outage_active(
    env: FaultEnv,
    *,
    fault_mode: L1FaultMode,
    case_id: str,
) -> bool:
    """Confirm via external observables that the injected outage is active."""
    match fault_mode:
        case L1FaultMode.REFUSE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            return (not bool(worker_proxy.get('enabled', True))) and (
                not bool(session_proxy.get('enabled', True))
            )
        case L1FaultMode.BLACKHOLE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            worker_toxics = {
                str(t.get('name', ''))
                for t in worker_proxy.get('toxics', [])
                if t.get('type') == 'timeout' and t.get('attributes', {}).get('timeout') == 0
            }
            session_toxics = {
                str(t.get('name', ''))
                for t in session_proxy.get('toxics', [])
                if t.get('type') == 'timeout' and t.get('attributes', {}).get('timeout') == 0
            }
            return bool(
                any(name.startswith(f'l1_{case_id}') for name in worker_toxics)
                and any(name.startswith(f'l1_sess_{case_id}') for name in session_toxics),
            )
        case L1FaultMode.PAUSE:
            return env.docker.inspect('postgres').paused
        case _ as unreachable:
            assert_never(unreachable)


def _verify_outage_cleared(env: FaultEnv, *, fault_mode: L1FaultMode) -> bool:
    """Read back external state to confirm cleanup fully lifted the outage."""
    match fault_mode:
        case L1FaultMode.REFUSE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            return bool(worker_proxy.get('enabled', False)) and bool(
                session_proxy.get('enabled', False),
            )
        case L1FaultMode.BLACKHOLE:
            worker_proxy = env.toxiproxy.get_proxy('worker-pg')
            session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
            return (not worker_proxy.get('toxics')) and (not session_proxy.get('toxics'))
        case L1FaultMode.PAUSE:
            return not env.docker.inspect('postgres').paused
        case _ as unreachable:
            assert_never(unreachable)


async def _wait_worker_backends_zero(
    db_url: str,
    *,
    timeout_s: float = BACKEND_DRAIN_WAIT_S,
) -> bool:
    """Wait until PostgreSQL ``pg_stat_activity`` reports zero worker backends."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        remaining: set[int] = set()
        for app_name in WORKER_APP_NAMES:
            remaining |= list_app_backend_pids(db_url, application_name=app_name)
        if not remaining:
            return True
        await asyncio.sleep(BACKEND_DRAIN_POLL_S)
    return False


async def _send_subcase_tasks(
    spec: L1SubcaseSpec,
    *,
    run_id: str,
    hold_timeout_s: float,
) -> tuple[list[TaskHandle[Any, Any]], list[str], list[str]]:
    """Send 1 or ``batch_size`` tasks for ``spec`` and return handles and marker filenames."""
    if spec.batch_size > 1:
        sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

        async def _send_item(idx: int) -> TaskHandle[Any, Any]:
            async with sem:
                sent = await fault_l1_batch_finalize.send_async(
                    run_id=run_id,
                    case_id=spec.case_id,
                    item_idx=idx,
                    hold_timeout_s=hold_timeout_s,
                )
                assert is_ok(sent), sent
                return sent.ok_value

        handles = list(await asyncio.gather(*(_send_item(i) for i in range(spec.batch_size))))
        ready_names = [f'{spec.case_id}_{i:02d}_ready.json' for i in range(spec.batch_size)]
        returning_names = [
            f'{spec.case_id}_{i:02d}_returning.json' for i in range(spec.batch_size)
        ]
        return handles, ready_names, returning_names

    match spec.execution_mode:
        case TaskExecutionKind.ISOLATED:
            sent = await fault_l1_finalize.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case TaskExecutionKind.SHARED_ASYNC:
            sent = await fault_l1_finalize_shared_async.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case TaskExecutionKind.SHARED_THREAD:
            sent = await fault_l1_finalize_shared_thread.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case _ as unreachable:
            assert_never(unreachable)
    assert is_ok(sent), sent
    return (
        [sent.ok_value],
        [f'{spec.case_id}_ready.json'],
        [f'{spec.case_id}_returning.json'],
    )


async def _poll_terminal_subset(
    handles: list[TaskHandle[Any, Any]],
    existing: dict[str, tuple[TaskDetail, float]],
    *,
    deadline: float,
) -> None:
    """Check non-terminal handles via public monitoring without overrunning ``deadline``."""
    pending = [h for h in handles if str(h.task_id) not in existing]
    if not pending:
        return
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _check_one(handle: TaskHandle[Any, Any]) -> None:
        async with sem:
            if time.monotonic() >= deadline:
                return
            found = await read_task_detail(instance.app, handle.task_id)
            if found is not None and found.task_row.status in TERMINAL_TASK_STATUSES:
                existing[str(handle.task_id)] = (found, time.monotonic())

    await asyncio.gather(*(_check_one(h) for h in pending))


async def _wait_remaining_terminal(
    handles: list[TaskHandle[Any, Any]],
    existing: dict[str, tuple[TaskDetail, float]],
    *,
    timeout_s: float,
) -> None:
    """Wait via public ``TaskHandle.get_async`` for every handle not yet terminal."""
    pending = [h for h in handles if str(h.task_id) not in existing]
    if not pending:
        return
    sem = asyncio.Semaphore(BATCH_IO_CONCURRENCY)

    async def _wait_one(handle: TaskHandle[Any, Any]) -> None:
        async with sem:
            _, detail = await wait_task_handle_detail(
                instance.app,
                handle,
                timeout_s=timeout_s,
            )
            existing[str(handle.task_id)] = (detail, time.monotonic())

    await asyncio.gather(*(_wait_one(h) for h in pending))


def _setup_failed_subcase(
    spec: L1SubcaseSpec,
    *,
    error_message: str,
) -> tuple[dict[str, Any], L1SubcaseObservation]:
    metrics: dict[str, Any] = {
        'case_id': spec.case_id,
        'fault_mode': spec.fault_mode.value,
        'execution_mode': spec.execution_mode.value,
        'batch_size': spec.batch_size,
        'outage_s': spec.outage_s,
        'setup_failed': True,
        'setup_error': error_message,
        'status': 'SETUP_FAILED',
        'error_code': None,
        'completed_count': 0,
        'attempts_total': 0,
        'time_to_terminal_s': 0.0,
        'worker_running_after': False,
        'worker_exit_code': 0,
    }
    obs = L1SubcaseObservation(
        case_id=spec.case_id,
        fault_mode=spec.fault_mode,
        execution_mode=spec.execution_mode,
        batch_size=spec.batch_size,
        outage_s=spec.outage_s,
        outage_proven_initial=False,
        outage_proven_after_returning=False,
        outage_proven_before_restore=False,
        mode_proven=False,
        marker_ids_match_sent=False,
        effective_outage_after_last_return_s=None,
        outage_tolerance_s=OUTAGE_EFFECTIVE_TOLERANCE_S,
        returning_spread_ms=0.0,
        max_returning_spread_ms=BATCH_RETURNING_SPREAD_MAX_MS,
        pause_terminal_epoch_proven=False,
        completed_during_outage=False,
        terminal_during_outage=False,
        completed_count=0,
        status='SETUP_FAILED',
        error_code=None,
        attempts_total=0,
        worker_running_after=False,
        worker_exit_code=0,
        pre_outage_backends_connected=False,
        refuse_backends_dropped_to_zero=False,
        setup_failed=True,
    )
    return metrics, obs


async def _run_outage_case(
    env: FaultEnv,
    spec: L1SubcaseSpec,
    *,
    cleanup_errors: list[str],
) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l1_{spec.case_id}')
    await env.start_worker_ready()

    hold_timeout_s = max(
        HOLD_TIMEOUT_MIN_S,
        env.timing.worker_state_snapshot_interval_ms / 1000.0 + HOLD_TIMEOUT_MARGIN_S,
    )
    handles, ready_names, returning_names = await _send_subcase_tasks(
        spec,
        run_id=run_id,
        hold_timeout_s=hold_timeout_s,
    )
    task_ids = [str(h.task_id) for h in handles]

    try:
        ready_markers = env.wait_all_markers(
            run_id,
            ready_names,
            timeout_s=MARKER_READY_TIMEOUT_S,
        )
    except TimeoutError as exc:
        env.write_gate(run_id, f'{spec.case_id}_go')
        metrics, obs = _setup_failed_subcase(
            spec,
            error_message=f'pre-fault ready marker timeout: {exc}',
        )
        return metrics, obs, task_ids

    expected_ready_by_name = dict(zip(ready_names, task_ids, strict=True))
    ready_ids_match = (
        len(ready_markers) == len(ready_names)
        and all(
            str(ready_markers[name].get('task_id', '')) == expected_tid
            for name, expected_tid in expected_ready_by_name.items()
        )
    )
    child_pids = sorted({int(m['pid']) for m in ready_markers.values()})
    markers_mode_ok = all(
        execution_mode_matches_marker(spec.execution_mode, m)
        for m in ready_markers.values()
    )
    mode_proven = markers_mode_ok and (spec.batch_size == 1 or len(child_pids) == 1)
    await env.start_reaper_ready()

    pre_outage_backends_connected = True
    refuse_backends_dropped_to_zero = True
    if spec.fault_mode is L1FaultMode.REFUSE:
        pre_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
        pre_outage_backends_connected = bool(pre_pids)

    match spec.fault_mode:
        case L1FaultMode.REFUSE:
            env.toxiproxy.set_enabled('worker-pg', False)
            env.toxiproxy.set_enabled('worker-session-pg', False)
            refuse_backends_dropped_to_zero = await _wait_worker_backends_zero(
                env.direct_db_url,
                timeout_s=BACKEND_DRAIN_WAIT_S,
            )
        case L1FaultMode.BLACKHOLE:
            env.toxiproxy.add_blackhole('worker-pg', prefix=f'l1_{spec.case_id}')
            env.toxiproxy.add_blackhole('worker-session-pg', prefix=f'l1_sess_{spec.case_id}')
        case L1FaultMode.PAUSE:
            env.docker.pause('postgres')
        case _ as unreachable:
            assert_never(unreachable)

    outage_proven_initial = _verify_outage_active(
        env,
        fault_mode=spec.fault_mode,
        case_id=spec.case_id,
    )
    env.mark_fault_injected(
        f'L1 {spec.case_id} ({spec.fault_mode.value}/{spec.execution_mode.value} '
        f'x{spec.batch_size} {spec.outage_s}s)',
    )

    t_outage_start = time.monotonic()
    t_outage_end = t_outage_start
    t_outage_end_wall = time.time()
    terminal_map: dict[str, tuple[TaskDetail, float]] = {}
    returning_ts_walls: list[float] = []
    returning_ids_match = False
    returning_timed_out = False
    outage_proven_after_returning = False
    outage_proven_before_restore = False
    pause_probe_unresponsive = spec.fault_mode is not L1FaultMode.PAUSE
    try:
        env.write_gate(run_id, f'{spec.case_id}_go')
        try:
            ret_markers = env.wait_all_markers(
                run_id,
                returning_names,
                timeout_s=MARKER_RETURNING_TIMEOUT_S,
            )
        except TimeoutError:
            returning_timed_out = True
        else:
            expected_returning_by_name = dict(zip(returning_names, task_ids, strict=True))
            returning_ids_match = (
                len(ret_markers) == len(returning_names)
                and all(
                    str(ret_markers[name].get('task_id', '')) == expected_tid
                    for name, expected_tid in expected_returning_by_name.items()
                )
            )
            returning_ts_walls = [float(m['ts_wall']) for m in ret_markers.values()]
            outage_proven_after_returning = _verify_outage_active(
                env,
                fault_mode=spec.fault_mode,
                case_id=spec.case_id,
            )
            outage_deadline = time.monotonic() + spec.outage_s
            if spec.fault_mode is L1FaultMode.PAUSE:
                # Prove at the PostgreSQL protocol layer that the paused container cannot answer.
                try:
                    pause_probe_unresponsive = await asyncio.wait_for(
                        asyncio.to_thread(
                            probe_postgres_unresponsive,
                            env.direct_db_url,
                            connect_timeout_s=PAUSE_PROBE_CONNECT_TIMEOUT_S,
                        ),
                        timeout=PAUSE_PROBE_WALL_TIMEOUT_S,
                    )
                except TimeoutError:
                    pause_probe_unresponsive = True
                remaining = outage_deadline - time.monotonic()
                if remaining > 0.0:
                    await asyncio.sleep(remaining)
            else:
                while time.monotonic() < outage_deadline:
                    if len(terminal_map) < len(handles):
                        await _poll_terminal_subset(
                            handles,
                            terminal_map,
                            deadline=outage_deadline,
                        )
                    remaining = outage_deadline - time.monotonic()
                    if remaining > 0.0:
                        await asyncio.sleep(min(OUTAGE_POLL_INTERVAL_S, remaining))
            outage_proven_before_restore = _verify_outage_active(
                env,
                fault_mode=spec.fault_mode,
                case_id=spec.case_id,
            )
    finally:
        t_outage_end = time.monotonic()
        t_outage_end_wall = time.time()
        try:
            match spec.fault_mode:
                case L1FaultMode.REFUSE:
                    env.toxiproxy.set_enabled('worker-pg', True)
                    env.toxiproxy.set_enabled('worker-session-pg', True)
                case L1FaultMode.BLACKHOLE:
                    env.toxiproxy.clear_toxics('worker-pg')
                    env.toxiproxy.clear_toxics('worker-session-pg')
                case L1FaultMode.PAUSE:
                    _ensure_postgres_unpaused(env.docker, phase=f'l1_{spec.case_id}')
                case _ as unreachable:
                    assert_never(unreachable)
            if not _verify_outage_cleared(env, fault_mode=spec.fault_mode):
                cleanup_errors.append(
                    f'{spec.case_id}: outage state remained active after restore',
                )
        except (PostgresUnpauseError, Exception) as exc:
            cleanup_errors.append(f'{spec.case_id} restore: {type(exc).__name__}: {exc}')

    if spec.fault_mode is L1FaultMode.PAUSE:
        wait_postgres(env.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)

    wait_bound_s = max(
        TERMINAL_WAIT_MIN_S,
        env.timing.running_stale_s
        + env.timing.check_interval_s * REAPER_CYCLES_WAIT
        + TERMINAL_WAIT_MARGIN_S,
    )
    await _wait_remaining_terminal(handles, terminal_map, timeout_s=wait_bound_s)

    details = [terminal_map[tid][0] for tid in task_ids]
    t_terminals = [terminal_map[tid][1] for tid in task_ids]
    max_t_terminal = max(t_terminals)
    completed_count = sum(1 for d in details if d.task_row.status == 'COMPLETED')
    failed_count = sum(1 for d in details if d.task_row.status == 'FAILED')
    non_completed = [d for d in details if d.task_row.status != 'COMPLETED']
    aggregate_status = 'COMPLETED' if not non_completed else non_completed[0].task_row.status
    aggregate_error_code = None if not non_completed else non_completed[0].task_row.error_code
    error_code_counts: dict[str, int] = {}
    for d in non_completed:
        code_key = d.task_row.error_code or 'NONE'
        error_code_counts[code_key] = error_code_counts.get(code_key, 0) + 1

    raw_terminal_epochs = [task_terminal_epoch(d) for d in details]
    if spec.fault_mode is L1FaultMode.PAUSE:
        terminal_epochs = [ep for ep in raw_terminal_epochs if ep is not None]
        pause_terminal_epoch_proven = bool(details) and len(terminal_epochs) == len(details)
        terminal_during_outage = any(
            ep < (t_outage_end_wall - PAUSE_CLOCK_SKEW_S) for ep in terminal_epochs
        )
        completed_during_outage = any(
            d.task_row.status == 'COMPLETED'
            and ep is not None
            and ep < (t_outage_end_wall - PAUSE_CLOCK_SKEW_S)
            for d, ep in zip(details, raw_terminal_epochs, strict=True)
        )
    else:
        pause_terminal_epoch_proven = True
        terminal_during_outage = any(
            t_term < t_outage_end for _, t_term in terminal_map.values()
        )
        completed_during_outage = any(
            t_term < t_outage_end and detail.task_row.status == 'COMPLETED'
            for detail, t_term in terminal_map.values()
        )

    returning_min_wall = min(returning_ts_walls) if returning_ts_walls else None
    returning_max_wall = max(returning_ts_walls) if returning_ts_walls else None
    returning_spread_ms = (
        round((returning_max_wall - returning_min_wall) * 1_000.0, 2)
        if (
            returning_min_wall is not None
            and returning_max_wall is not None
            and len(returning_ts_walls) > 1
        )
        else 0.0
    )
    measured_outage_s = round(t_outage_end - t_outage_start, 3)
    # Worker and runner containers share the single Linux host CLOCK_REALTIME clock.
    effective_outage_after_last_return_s = (
        round(t_outage_end_wall - returning_max_wall, 3)
        if returning_max_wall is not None
        else None
    )
    marker_ids_match_sent = ready_ids_match and returning_ids_match
    outage_proven = bool(
        outage_proven_initial
        and outage_proven_after_returning
        and outage_proven_before_restore,
    )
    terminal_epochs_all = [ep for ep in raw_terminal_epochs if ep is not None]
    db_terminal_after_returning_s = (
        round(max(terminal_epochs_all) - returning_min_wall, 2)
        if (terminal_epochs_all and returning_min_wall is not None)
        else None
    )
    worker_state = env.docker.inspect('worker')
    attempts_total = sum(len(d.attempts) for d in details)

    metrics: dict[str, Any] = {
        'case_id': spec.case_id,
        'fault_mode': spec.fault_mode.value,
        'execution_mode': spec.execution_mode.value,
        'batch_size': spec.batch_size,
        'outage_s': spec.outage_s,
        'measured_outage_s': measured_outage_s,
        'effective_outage_after_last_return_s': effective_outage_after_last_return_s,
        'outage_tolerance_s': OUTAGE_EFFECTIVE_TOLERANCE_S,
        'outage_proven': outage_proven,
        'outage_proven_initial': outage_proven_initial,
        'outage_proven_after_returning': outage_proven_after_returning,
        'outage_proven_before_restore': outage_proven_before_restore,
        'pre_outage_backends_connected': pre_outage_backends_connected,
        'refuse_backends_dropped_to_zero': refuse_backends_dropped_to_zero,
        'mode_proven': mode_proven,
        'marker_ids_match_sent': marker_ids_match_sent,
        'returning_timed_out': returning_timed_out,
        'pause_terminal_epoch_proven': pause_terminal_epoch_proven,
        'pause_probe_unresponsive': pause_probe_unresponsive,
        'task_ids_count': len(task_ids),
        'task_id': task_ids[0],
        'child_pids': child_pids,
        'completed_count': completed_count,
        'failed_count': failed_count,
        'status': aggregate_status,
        'error_code': aggregate_error_code,
        'error_code_counts': error_code_counts,
        'attempts_total': attempts_total,
        'returning_spread_ms': returning_spread_ms,
        'max_returning_spread_ms': BATCH_RETURNING_SPREAD_MAX_MS,
        'time_to_terminal_s': round(max_t_terminal - t_outage_start, 2),
        'db_terminal_after_returning_s': db_terminal_after_returning_s,
        'after_restore_s': round(max_t_terminal - t_outage_end, 2),
        'completed_during_outage': completed_during_outage,
        'terminal_during_outage': terminal_during_outage,
        'worker_running_after': worker_state.running,
        'worker_exit_code': worker_state.exit_code,
    }
    obs = L1SubcaseObservation(
        case_id=spec.case_id,
        fault_mode=spec.fault_mode,
        execution_mode=spec.execution_mode,
        batch_size=spec.batch_size,
        outage_s=spec.outage_s,
        outage_proven_initial=outage_proven_initial,
        outage_proven_after_returning=outage_proven_after_returning,
        outage_proven_before_restore=outage_proven_before_restore,
        mode_proven=mode_proven,
        marker_ids_match_sent=marker_ids_match_sent,
        effective_outage_after_last_return_s=effective_outage_after_last_return_s,
        outage_tolerance_s=OUTAGE_EFFECTIVE_TOLERANCE_S,
        returning_spread_ms=returning_spread_ms,
        max_returning_spread_ms=BATCH_RETURNING_SPREAD_MAX_MS,
        pause_terminal_epoch_proven=pause_terminal_epoch_proven,
        completed_during_outage=completed_during_outage,
        terminal_during_outage=terminal_during_outage,
        completed_count=completed_count,
        status=aggregate_status,
        error_code=aggregate_error_code,
        attempts_total=attempts_total,
        worker_running_after=worker_state.running,
        worker_exit_code=worker_state.exit_code,
        pre_outage_backends_connected=pre_outage_backends_connected,
        refuse_backends_dropped_to_zero=refuse_backends_dropped_to_zero,
        pause_probe_unresponsive=pause_probe_unresponsive,
    )
    return metrics, obs, task_ids


def _format_subcase_summary(case: dict[str, Any]) -> str:
    cid = str(case['case_id'])
    status = str(case['status'])
    if case.get('setup_failed'):
        return f'{cid}=SETUP_FAILED ({case.get("setup_error")})'
    batch_size = int(case['batch_size'])
    completed = int(case['completed_count'])
    attempts = int(case['attempts_total'])
    elapsed = case['time_to_terminal_s']
    after_restore = case.get('after_restore_s')
    alive = case['worker_running_after']
    err = case.get('error_code')
    count_frag = f'{completed}/{batch_size}' if batch_size > 1 else status
    err_frag = f', err={err}' if err else ''
    return (
        f'{cid}={count_frag} (attempts={attempts}, total={elapsed}s, '
        f'after_restore={after_restore}s, worker_alive={alive}{err_frag})'
    )


async def _execute_l1_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    specs: tuple[L1SubcaseSpec, ...],
    fault_label: str,
    invariant_label: str,
) -> None:
    started = time.monotonic()
    timing = fault_env.timing
    is_default_bounds = timing.name == 'default-bounds'
    outage_tolerance_s = timing.outage_tolerance_ms / 1000.0
    precondition_label = (
        f'Linux Docker Compose stack; profile={timing.name} '
        f'(database_outage_tolerance=tolerate({outage_tolerance_s:g}s, '
        f'{timing.held_results_budget_mib} MiB), '
        f'fail_closed_window={timing.fail_closed_window_s:g}s, '
        f'regain_bound={timing.liveness_regain_bound_s:g}s)'
    )

    cases: list[dict[str, Any]] = []
    sub_obs: list[L1SubcaseObservation] = []
    expected_task_ids: list[str] = []
    cleanup_errors: list[str] = []

    for spec in specs:
        try:
            m, o, tids = await _run_outage_case(
                fault_env,
                spec,
                cleanup_errors=cleanup_errors,
            )
            cases.append(m)
            sub_obs.append(o)
            expected_task_ids.extend(tids)
        except AssertionError:
            raise
        except Exception as exc:
            m, o = _setup_failed_subcase(
                spec,
                error_message=f'{type(exc).__name__}: {exc}',
            )
            cases.append(m)
            sub_obs.append(o)

    decision = decide_l01_verdict(
        L1Observation(
            is_default_bounds=is_default_bounds,
            fail_closed_window_s=timing.fail_closed_window_s,
            outage_tolerance_s=outage_tolerance_s,
            cases=tuple(sub_obs),
            cleanup_failed=bool(cleanup_errors),
        ),
    )

    summary_parts = [_format_subcase_summary(c) for c in cases]
    if not is_default_bounds:
        summary_parts.append(
            f'[fast outage_tolerance={outage_tolerance_s:g}s / '
            f'fail_closed_window={timing.fail_closed_window_s:g}s]',
        )
    if cleanup_errors:
        summary_parts.append(f'cleanup_errors={cleanup_errors}')

    record = RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=is_default_bounds,
        summary='; '.join(summary_parts),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'outage_tolerance_s': outage_tolerance_s,
            'fail_closed_window_s': timing.fail_closed_window_s,
            'fast_fail_closed_confounded': not is_default_bounds,
            'cleanup_errors': cleanup_errors,
            'cases': cases,
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)


@pytest.mark.fault_row('L1-refuse')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_refuse_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-refuse (task-end-survives-outage/refuse): 2s, 5s, and 30s active DB refuse."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-refuse',
        specs=L1_REFUSE_SUBCASES,
        fault_label='Active DB connection refusal (Toxiproxy enabled=False) at ISOLATED finalize (2s, 5s, 30s)',
        invariant_label=(
            'ISOLATED task results survive 2s, 5s, and 30s DB refusal within outage tolerance '
            'with zero worker restarts, 1 attempt per task, and 1 terminal history row'
        ),
    )


@pytest.mark.fault_row('L1-blackhole')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_blackhole_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-blackhole (task-end-survives-outage/blackhole): 5s silent packet drop."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-blackhole',
        specs=L1_BLACKHOLE_SUBCASES,
        fault_label='Silent network blackhole (Toxiproxy timeout=0) at ISOLATED finalize (5s)',
        invariant_label=(
            'ISOLATED task result survives 5s silent blackhole with zero worker restarts, '
            '1 attempt, and 1 terminal history row'
        ),
    )


@pytest.mark.fault_row('L1-pause')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_pause_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-pause (task-end-survives-outage/pause): 5s frozen PostgreSQL container."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-pause',
        specs=L1_PAUSE_SUBCASES,
        fault_label='Frozen PostgreSQL server (docker pause postgres, live TCP sockets) at ISOLATED finalize (5s)',
        invariant_label=(
            'ISOLATED task result survives 5s PostgreSQL pause with zero worker restarts, '
            '1 attempt, and 1 terminal history row'
        ),
    )


@pytest.mark.fault_row('L1-modes')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_modes_and_batch_at_finalize(fault_env: FaultEnv) -> None:
    """Fault Row L1-modes (task-end-survives-outage/modes): SHARED_ASYNC, SHARED_THREAD, 64-row batch."""
    await _execute_l1_row(
        fault_env,
        row_id='L1-modes',
        specs=L1_MODES_SUBCASES,
        fault_label=(
            'Active DB refusal at finalize across SHARED_ASYNC (2s, 5s), SHARED_THREAD (2s, 5s), '
            'and simultaneous 64-row SHARED_ASYNC batch end (2s, 5s)'
        ),
        invariant_label=(
            'Shared-mode and 64-row batch task results all survive 2s and 5s DB refusal '
            'with zero worker restarts, 1 attempt per task, and 1 terminal history row per task'
        ),
    )
