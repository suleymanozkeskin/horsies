"""Fault Row L1: DB outage during task finalize — CALIBRATED in default-bounds.

Measures finalize survival across outage mechanisms, execution modes, and a
64-row batch end right as task bodies return (each body executes zero DB calls
after writing its ``_ready.json`` marker):

- ``refuse`` mode (Toxiproxy ``enabled=False``): active connection refusal on
  ``ISOLATED`` (2s, 5s, 30s), ``SHARED_ASYNC`` (2s, 5s), ``SHARED_THREAD``
  (2s, 5s), and a simultaneous 64-row ``SHARED_ASYNC`` batch end (2s, 5s).
- ``blackhole`` mode (Toxiproxy ``timeout=0``): silent packet drop on
  ``ISOLATED`` (5s).
- ``pause`` mode (``docker pause postgres``): frozen PostgreSQL server with
  live TCP sockets on ``ISOLATED`` (5s).

Proves every outage from external observables (Toxiproxy proxy state or
``docker.inspect('postgres').paused``) and non-completion during the outage;
evaluates verdicts via pure ``decide_l01_verdict``.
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
from faults.tier1.harness.db import wait_postgres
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
from faults.tier1.tests.conftest import POSTGRES_READY_TIMEOUT_S, FaultEnv

HOLD_TIMEOUT_MIN_S: Final = 60.0
HOLD_TIMEOUT_MARGIN_S: Final = 45.0
MARKER_READY_TIMEOUT_S: Final = 45.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
OUTAGE_POLL_INTERVAL_S: Final = 0.25
OUTAGE_EFFECTIVE_TOLERANCE_S: Final = 0.25
BATCH_RETURNING_SPREAD_MAX_MS: Final = 1_000.0
TERMINAL_WAIT_MIN_S: Final = 60.0
TERMINAL_WAIT_MARGIN_S: Final = 60.0
REAPER_CYCLES_WAIT: Final = 3
BATCH_SIZE: Final = 64
BATCH_IO_CONCURRENCY: Final = 8
PAUSE_CLOCK_SKEW_S: Final = 0.5


class _PreFaultMarkerTimeout(RuntimeError):
    """Raised when pre-fault ready markers do not appear within the timeout."""


@dataclass(frozen=True, slots=True)
class L1SubcaseSpec:
    case_id: str
    fault_mode: L1FaultMode
    execution_mode: TaskExecutionKind
    outage_s: float
    batch_size: int = 1


L1_SUBCASES: Final[tuple[L1SubcaseSpec, ...]] = (
    L1SubcaseSpec('refuse_2s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 2.0),
    L1SubcaseSpec('refuse_5s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 5.0),
    L1SubcaseSpec('refuse_30s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 30.0),
    L1SubcaseSpec('blackhole_5s', L1FaultMode.BLACKHOLE, TaskExecutionKind.ISOLATED, 5.0),
    L1SubcaseSpec('pause_5s', L1FaultMode.PAUSE, TaskExecutionKind.ISOLATED, 5.0),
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


async def _run_outage_case(
    env: FaultEnv,
    spec: L1SubcaseSpec,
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
        raise _PreFaultMarkerTimeout(f'{spec.case_id}: {exc}') from exc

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

    match spec.fault_mode:
        case L1FaultMode.REFUSE:
            env.toxiproxy.set_enabled('worker-pg', False)
            env.toxiproxy.set_enabled('worker-session-pg', False)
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
                # Never query PostgreSQL while the postgres container itself is paused.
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
        match spec.fault_mode:
            case L1FaultMode.REFUSE:
                env.toxiproxy.set_enabled('worker-pg', True)
                env.toxiproxy.set_enabled('worker-session-pg', True)
            case L1FaultMode.BLACKHOLE:
                env.toxiproxy.clear_toxics('worker-pg')
                env.toxiproxy.clear_toxics('worker-session-pg')
            case L1FaultMode.PAUSE:
                env.docker.unpause('postgres')
            case _ as unreachable:
                assert_never(unreachable)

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
        if (returning_min_wall is not None and returning_max_wall is not None and len(returning_ts_walls) > 1)
        else 0.0
    )
    measured_outage_s = round(t_outage_end - t_outage_start, 3)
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
        'mode_proven': mode_proven,
        'marker_ids_match_sent': marker_ids_match_sent,
        'returning_timed_out': returning_timed_out,
        'pause_terminal_epoch_proven': pause_terminal_epoch_proven,
        'task_ids_count': len(task_ids),
        'task_id': task_ids[0],
        'child_pids': child_pids,
        'completed_count': completed_count,
        'failed_count': failed_count,
        'status': aggregate_status,
        'error_code': aggregate_error_code,
        'error_code_counts': error_code_counts,
        'attempts_total': sum(len(d.attempts) for d in details),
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
    )
    return metrics, obs, task_ids


@pytest.mark.fault_row('L1')
@pytest.mark.asyncio(loop_scope='session')
async def test_l01_db_outage_at_finalize(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = (
        'DB outage at finalize (2s/5s/30s refuse, 5s blackhole, 5s docker pause, '
        'SHARED_ASYNC, SHARED_THREAD, 64-row batch)'
    )
    invariant_label = (
        'Task results survive transient DB outage across all modes and batch ends; '
        '1 terminal history row per task'
    )
    precondition_label = (
        'Phase-1 task-result write retries span outage window '
        '(PHASE1_MAX_RETRIES=3: 0.5+1+2=~3.5s; phase-2 workflow handoff is 15.5s)'
    )
    cases: list[dict[str, Any]] = []
    sub_obs: list[L1SubcaseObservation] = []
    expected_task_ids: list[str] = []
    try:
        for spec in L1_SUBCASES:
            m, o, tids = await _run_outage_case(fault_env, spec)
            cases.append(m)
            sub_obs.append(o)
            expected_task_ids.extend(tids)
    except _PreFaultMarkerTimeout as exc:
        fault_env.record_not_exercised(
            row='L1',
            fault=fault_label,
            invariant=invariant_label,
            clients='Python',
            precondition=precondition_label,
            reason=f'Pre-fault ready marker wait timed out: {exc}',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name, 'cases': cases},
        )
        return

    by_id = {c['case_id']: c for c in cases}
    is_default_bounds = fault_env.timing.name == 'default-bounds'

    decision = decide_l01_verdict(
        L1Observation(
            is_default_bounds=is_default_bounds,
            fail_closed_window_s=fault_env.timing.fail_closed_window_s,
            cases=tuple(sub_obs),
        ),
    )

    confound_note = (
        ''
        if is_default_bounds
        else (
            f' [fast fail_closed_window={fault_env.timing.fail_closed_window_s}s '
            f'confounds outages >= {fault_env.timing.fail_closed_window_s}s]'
        )
    )
    summary_parts = [
        f"refuse 2s={by_id['refuse_2s']['status']} ({by_id['refuse_2s']['time_to_terminal_s']}s)",
        f"5s={by_id['refuse_5s']['status']} ({by_id['refuse_5s']['error_code']}, {by_id['refuse_5s']['time_to_terminal_s']}s)",
        f"30s={by_id['refuse_30s']['status']} ({by_id['refuse_30s']['error_code']}, {by_id['refuse_30s']['time_to_terminal_s']}s)",
        (
            f"blackhole 5s={by_id['blackhole_5s']['status']} "
            f"(exit={by_id['blackhole_5s']['worker_exit_code']}, {by_id['blackhole_5s']['time_to_terminal_s']}s)"
        ),
        (
            f"pause 5s={by_id['pause_5s']['status']} "
            f"(exit={by_id['pause_5s']['worker_exit_code']}, {by_id['pause_5s']['time_to_terminal_s']}s)"
        ),
        (
            f"shared_async 2s/5s={by_id['shared_async_refuse_2s']['status']}/"
            f"{by_id['shared_async_refuse_5s']['status']}"
        ),
        (
            f"shared_thread 2s/5s={by_id['shared_thread_refuse_2s']['status']}/"
            f"{by_id['shared_thread_refuse_5s']['status']}"
        ),
        (
            f"batch64 2s={by_id['batch64_refuse_2s']['completed_count']}/{BATCH_SIZE} "
            f"5s={by_id['batch64_refuse_5s']['completed_count']}/{BATCH_SIZE}"
            f"{confound_note}"
        ),
    ]
    record = RowRecord(
        row='L1',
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
            'profile': fault_env.timing.name,
            'fast_fail_closed_confounded': not is_default_bounds,
            'cases': cases,
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)
