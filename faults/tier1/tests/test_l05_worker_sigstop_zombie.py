"""Fault Rows ``L5-after-beats`` and ``L5-before-first-beat``: Worker parent ``SIGSTOP`` with child claim leases.

Sends ``SIGSTOP`` strictly to the ``horsies worker`` parent PID (via Docker Exec
API; ``compose.yaml`` uses ``init: true`` so the worker parent is not PID 1),
keeping all four child processes unfrozen across every execution mode and both
crash policies:

1. ``isolated_retryable`` (``ISOLATED``, ``retry_for=[WORKER_CRASHED]``)
2. ``isolated_default_policy`` (``ISOLATED``, default no-retry policy)
3. ``shared_async`` (``SHARED_ASYNC``, ``retry_for=[WORKER_CRASHED]``)
4. ``shared_thread`` (``SHARED_THREAD``, ``retry_for=[WORKER_CRASHED]``)

Two independent ``@pytest.mark.fault_row`` tests prove both child claim-lease
paths from public database and OS process observables:
- ``L5-after-beats``: waits until ``>= 3`` runner heartbeats land per task in
  ``horsies_heartbeats``, then ``SIGSTOP``s the parent; proves each child
  self-terminates at its renewed claim lease (``<= W + margin``, strictly before
  attempt 2 starts) with zero overlap.
- ``L5-before-first-beat``: ``SIGSTOP``s the parent before the first runner beat
  pass (1 s after run frames on ``default-bounds``; immediately on ``fast``),
  verified by ``0`` runner heartbeats in ``horsies_heartbeats``; proves
  ``ParentFrame::Run`` and ``ParentFrame::SharedRun`` carry the initial claim
  lease and terminate every child ``<= W + margin`` strictly before attempt 2.
"""

from __future__ import annotations

import asyncio
import http.client
import time
from dataclasses import dataclass
from typing import Any, Final

import pytest

from horsies import TaskHandle, is_ok
from horsies.monitoring import TaskDetail

from faults.tier1.app import instance
from faults.tier1.app.config import (
    CLAIM_LEASE_END_LOG_BOUND_MS,
    CLAIM_LEASE_WATCH_TICK_MS,
    ProfileTiming,
)
from faults.tier1.app.instance import (
    fault_l5_zombie,
    fault_l5_zombie_default_policy,
    fault_l5_zombie_shared_async,
    fault_l5_zombie_shared_thread,
)
from faults.tier1.harness.db import (
    fetch_external_write_summary,
    fetch_runner_heartbeat_timestamps,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    require_task_detail,
    wait_task_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L5LeasePhase,
    L5Observation,
    L5SubcaseObservation,
    TaskExecutionKind,
    decide_l05_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import FaultEnv

# Exported constants reused by L37 client worker parity tests.
HOLD_TIMEOUT_MIN_S: Final = 90.0
HOLD_TIMEOUT_MARGIN_S: Final = 120.0
MARKER_ENTERED_TIMEOUT_S: Final = 30.0
SIGSTOP_SETTLE_S: Final = 0.2
ATTEMPT2_WAIT_MIN_S: Final = 60.0
ATTEMPT2_WAIT_MARGIN_S: Final = 90.0
ZOMBIE_FINISH_TIMEOUT_S: Final = 10.0
ZOMBIE_FINISH_POLL_S: Final = 0.05
EXIT_WAIT_MIN_S: Final = 10.0
EXIT_WAIT_MARGIN_S: Final = 5.0
POST_SIGCONT_SETTLE_S: Final = 1.0

# Claim-lease phase constants.
MS_PER_SECOND: Final = 1_000.0
MIN_NON_INIT_PID: Final = 2
L5_AFTER_BEATS_MIN_PASSES: Final = 3
L5_AFTER_BEATS_WAIT_MARGIN_S: Final = 20.0
L5_BEFORE_FIRST_BEAT_HOLD_S: Final = 1.0
L5_BEFORE_FIRST_BEAT_HOLD_MIN_HB_S: Final = 5.0
L5_BEFORE_FIRST_BEAT_MAX_SETUP_ATTEMPTS: Final = 4
L5_BEFORE_FIRST_BEAT_RETRY_CLEANUP_TIMEOUT_S: Final = 20.0
L5_BEFORE_FIRST_BEAT_PHASE_ALIGN_S: Final = 0.05
L5_BEATS_POLL_S: Final = 0.25
L5_LEASE_POLL_S: Final = 0.25
# Docker exec + scheduler jitter around child self-exit (child watch tick 100 ms +
# last-words log bound 100 ms in core/src/worker/executor/child_host/claim_lease.rs).
L5_LEASE_SCHED_SLACK_S: Final = 2.0
L5_EXITED_PROC_STATES: Final[frozenset[str | None]] = frozenset({'Z', 'X', None})
L5_NON_RUNNING_PROC_STATES: Final[frozenset[str | None]] = frozenset({'T', 't', 'Z', 'X', None})
L5_ROW_TOTAL_SLACK_S: Final = 60.0
_L5_SIGNAL_ERRORS: Final = (http.client.HTTPException, OSError, TimeoutError, RuntimeError)


@dataclass(frozen=True, slots=True)
class L5SubcaseSpec:
    case_id: str
    execution_mode: TaskExecutionKind
    retryable: bool


L5_SUBCASES: Final[tuple[L5SubcaseSpec, ...]] = (
    L5SubcaseSpec('isolated_retryable', TaskExecutionKind.ISOLATED, True),
    L5SubcaseSpec('isolated_default_policy', TaskExecutionKind.ISOLATED, False),
    L5SubcaseSpec('shared_async', TaskExecutionKind.SHARED_ASYNC, True),
    L5SubcaseSpec('shared_thread', TaskExecutionKind.SHARED_THREAD, True),
)


@dataclass(frozen=True, slots=True)
class _L5DispatchedBatch:
    run_id: str
    handles: dict[str, TaskHandle[Any, Any]]
    entered_markers: dict[str, dict[str, Any]]
    child_pids: dict[str, int]
    parent_pid: int
    topology_valid: bool
    attempt1_mode_ok: dict[str, bool]


@dataclass(frozen=True, slots=True)
class _L5LeaseExitRecord:
    exited_while_stopped: bool
    exit_elapsed_s: float | None
    exit_wall_ts: float | None
    exit_proc_state: str | None


def derive_l5_lease_exit_upper_bound_s(timing: ProfileTiming) -> float:
    """Derive upper bound for child claim-lease exit after parent ``SIGSTOP``. Pure.

    Combines ``timing.fail_closed_window_s`` (``W``), core child lease watch tick
    and log bound (``CLAIM_LEASE_WATCH_TICK_MS + CLAIM_LEASE_END_LOG_BOUND_MS``),
    harness poll interval, and scheduling slack.
    """
    core_overhead_s = (CLAIM_LEASE_WATCH_TICK_MS + CLAIM_LEASE_END_LOG_BOUND_MS) / MS_PER_SECOND
    return round(
        timing.fail_closed_window_s + core_overhead_s + L5_LEASE_POLL_S + L5_LEASE_SCHED_SLACK_S,
        3,
    )


def derive_l5_row_total_timeout_s(timing: ProfileTiming, lease_phase: L5LeasePhase) -> float:
    """Derive overall async timeout for one L5 claim-lease row. Pure."""
    setup_budget_s = (
        timing.runner_heartbeat_s * (L5_AFTER_BEATS_MIN_PASSES + 1) + L5_AFTER_BEATS_WAIT_MARGIN_S
        if lease_phase is L5LeasePhase.AFTER_BEATS
        else (
            L5_BEFORE_FIRST_BEAT_MAX_SETUP_ATTEMPTS
            * (MARKER_ENTERED_TIMEOUT_S + L5_BEFORE_FIRST_BEAT_RETRY_CLEANUP_TIMEOUT_S)
        )
    )
    wait_bound_s = max(ATTEMPT2_WAIT_MIN_S, timing.running_stale_s + ATTEMPT2_WAIT_MARGIN_S)
    exit_wait_s = max(EXIT_WAIT_MIN_S, timing.fail_closed_window_s + EXIT_WAIT_MARGIN_S)
    return round(
        setup_budget_s
        + derive_l5_lease_exit_upper_bound_s(timing)
        + wait_bound_s
        + ZOMBIE_FINISH_TIMEOUT_S
        + exit_wait_s
        + POST_SIGCONT_SETTLE_S
        + L5_ROW_TOTAL_SLACK_S,
        2,
    )


async def _send_l5_subcase(
    spec: L5SubcaseSpec,
    *,
    run_id: str,
    hold_timeout_s: float,
) -> TaskHandle[Any, Any]:
    match (spec.execution_mode, spec.retryable):
        case (TaskExecutionKind.ISOLATED, True):
            sent = await fault_l5_zombie.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case (TaskExecutionKind.ISOLATED, False):
            sent = await fault_l5_zombie_default_policy.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case (TaskExecutionKind.SHARED_ASYNC, True):
            sent = await fault_l5_zombie_shared_async.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case (TaskExecutionKind.SHARED_THREAD, True):
            sent = await fault_l5_zombie_shared_thread.send_async(
                run_id=run_id,
                case_id=spec.case_id,
                hold_timeout_s=hold_timeout_s,
            )
        case _:
            raise ValueError(
                f'Unsupported L5 subcase spec: mode={spec.execution_mode}, retryable={spec.retryable}',
            )
    assert is_ok(sent), sent
    return sent.ok_value


def _wait_zombie_finishes(
    env: FaultEnv,
    *,
    run_id: str,
    case_ids: list[str],
    timeout_s: float,
) -> dict[str, bool]:
    """Wait up to ``timeout_s`` for all attempt-1 finish markers concurrently."""
    finished: dict[str, bool] = {cid: False for cid in case_ids}
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for cid in case_ids:
            if not finished[cid]:
                if env.read_marker_if_exists(run_id, f'{cid}_attempt_1_finished.json') is not None:
                    finished[cid] = True
        if all(finished.values()):
            break
        time.sleep(ZOMBIE_FINISH_POLL_S)
    return finished


async def _dispatch_l5_batch(
    fault_env: FaultEnv,
    *,
    run_id: str,
    hold_timeout_s: float,
    expected_task_ids: list[str],
) -> _L5DispatchedBatch | None:
    handles: dict[str, TaskHandle[Any, Any]] = {}
    for spec in L5_SUBCASES:
        handle = await _send_l5_subcase(spec, run_id=run_id, hold_timeout_s=hold_timeout_s)
        handles[spec.case_id] = handle
        expected_task_ids.append(str(handle.task_id))

    entered_names = [f'{spec.case_id}_attempt_1_entered.json' for spec in L5_SUBCASES]
    try:
        entered_markers = fault_env.wait_all_markers(
            run_id,
            entered_names,
            timeout_s=MARKER_ENTERED_TIMEOUT_S,
        )
    except TimeoutError:
        for spec in L5_SUBCASES:
            fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')
        return None

    child_pids: dict[str, int] = {}
    parent_pids: set[int] = set()
    attempt1_mode_ok: dict[str, bool] = {}
    topology_valid = True
    for spec in L5_SUBCASES:
        marker = entered_markers[f'{spec.case_id}_attempt_1_entered.json']
        cpid = int(marker['pid'])
        ppid = int(marker['ppid'])
        if not (ppid >= MIN_NON_INIT_PID and ppid != cpid):
            topology_valid = False
        child_pids[spec.case_id] = cpid
        parent_pids.add(ppid)
        attempt1_mode_ok[spec.case_id] = execution_mode_matches_marker(spec.execution_mode, marker)

    if len(parent_pids) != 1 or len(set(child_pids.values())) != len(L5_SUBCASES):
        topology_valid = False
    parent_pid = next(iter(parent_pids)) if len(parent_pids) == 1 else -1
    return _L5DispatchedBatch(
        run_id=run_id,
        handles=handles,
        entered_markers=entered_markers,
        child_pids=child_pids,
        parent_pid=parent_pid,
        topology_valid=topology_valid,
        attempt1_mode_ok=attempt1_mode_ok,
    )


async def _wait_runner_beats_for_all(
    direct_db_url: str,
    *,
    task_ids: list[str],
    min_beats: int,
    timeout_s: float,
) -> dict[str, int]:
    deadline = time.monotonic() + timeout_s
    while True:
        ts_by_task = fetch_runner_heartbeat_timestamps(direct_db_url, task_ids=task_ids)
        counts = {tid: len(ts_by_task.get(tid, [])) for tid in task_ids}
        if all(count >= min_beats for count in counts.values()):
            return counts
        if time.monotonic() >= deadline:
            return counts
        await asyncio.sleep(L5_BEATS_POLL_S)


def _read_runner_beat_counts(direct_db_url: str, handles: dict[str, TaskHandle[Any, Any]]) -> dict[str, int]:
    tids = [str(handles[s.case_id].task_id) for s in L5_SUBCASES]
    ts_by_task = fetch_runner_heartbeat_timestamps(direct_db_url, task_ids=tids)
    return {s.case_id: len(ts_by_task.get(str(handles[s.case_id].task_id), [])) for s in L5_SUBCASES}


async def _prepare_and_sigstop_for_phase(
    fault_env: FaultEnv,
    *,
    row_id: str,
    lease_phase: L5LeasePhase,
    hold_timeout_s: float,
    expected_task_ids: list[str],
) -> tuple[_L5DispatchedBatch | None, bool, float, str | None, dict[str, str | None], dict[str, int], int]:
    """Dispatch batch, satisfy beat phase precondition, and ``SIGSTOP`` worker parent."""
    max_attempts = (
        L5_BEFORE_FIRST_BEAT_MAX_SETUP_ATTEMPTS
        if lease_phase is L5LeasePhase.BEFORE_FIRST_BEAT
        else 1
    )
    beats_wait_timeout_s = (
        fault_env.timing.runner_heartbeat_s * (L5_AFTER_BEATS_MIN_PASSES + 1)
        + L5_AFTER_BEATS_WAIT_MARGIN_S
    )
    prefix = 'l5_after' if lease_phase is L5LeasePhase.AFTER_BEATS else 'l5_before'

    for attempt_idx in range(1, max_attempts + 1):
        run_id = fault_env.new_run_id(f'{prefix}_{attempt_idx}')
        batch = await _dispatch_l5_batch(
            fault_env,
            run_id=run_id,
            hold_timeout_s=hold_timeout_s,
            expected_task_ids=expected_task_ids,
        )
        if batch is None or not batch.topology_valid:
            return batch, False, time.monotonic(), None, {}, {}, attempt_idx

        if lease_phase is L5LeasePhase.AFTER_BEATS:
            await _wait_runner_beats_for_all(
                fault_env.direct_db_url,
                task_ids=[str(batch.handles[s.case_id].task_id) for s in L5_SUBCASES],
                min_beats=L5_AFTER_BEATS_MIN_PASSES,
                timeout_s=beats_wait_timeout_s,
            )
        elif fault_env.timing.runner_heartbeat_s >= L5_BEFORE_FIRST_BEAT_HOLD_MIN_HB_S:
            await asyncio.sleep(L5_BEFORE_FIRST_BEAT_HOLD_S)

        t_sigstop = time.monotonic()
        fault_env.docker.signal_pid('worker', batch.parent_pid, 'SIGSTOP')
        time.sleep(SIGSTOP_SETTLE_S)
        parent_state = fault_env.docker.proc_state('worker', batch.parent_pid)
        child_states = {
            s.case_id: fault_env.docker.proc_state('worker', batch.child_pids[s.case_id])
            for s in L5_SUBCASES
        }
        beat_counts = _read_runner_beat_counts(fault_env.direct_db_url, batch.handles)

        if (
            lease_phase is L5LeasePhase.BEFORE_FIRST_BEAT
            and any(c > 0 for c in beat_counts.values())
            and attempt_idx < max_attempts
        ):
            # A periodic 1 s beat pass landed before SIGSTOP took effect; release batch and retry.
            fault_env.docker.signal_pid('worker', batch.parent_pid, 'SIGCONT')
            for spec in L5_SUBCASES:
                fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')
            await asyncio.gather(
                *(
                    wait_task_handle_detail(
                        instance.app,
                        batch.handles[s.case_id],
                        timeout_s=L5_BEFORE_FIRST_BEAT_RETRY_CLEANUP_TIMEOUT_S,
                    )
                    for s in L5_SUBCASES
                ),
            )
            await asyncio.sleep(L5_BEFORE_FIRST_BEAT_PHASE_ALIGN_S)
            continue

        fault_env.mark_fault_injected(
            f'{row_id} SIGSTOP parent_pid={batch.parent_pid} beats={beat_counts}',
        )
        return batch, True, t_sigstop, parent_state, child_states, beat_counts, attempt_idx

    raise AssertionError('unreachable setup loop exit')


async def _poll_children_lease_exit_while_stopped(
    fault_env: FaultEnv,
    *,
    child_pids: dict[str, int],
    t_sigstop: float,
    lease_upper_bound_s: float,
) -> dict[str, _L5LeaseExitRecord]:
    """Poll child PIDs while parent stays ``SIGSTOP``d until each exits or bound elapses."""
    records: dict[str, _L5LeaseExitRecord] = {}
    deadline = t_sigstop + lease_upper_bound_s
    while len(records) < len(child_pids):
        for case_id, cpid in child_pids.items():
            if case_id in records:
                continue
            state = fault_env.docker.proc_state('worker', cpid)
            if state in L5_EXITED_PROC_STATES:
                records[case_id] = _L5LeaseExitRecord(
                    exited_while_stopped=True,
                    exit_elapsed_s=round(time.monotonic() - t_sigstop, 3),
                    exit_wall_ts=time.time(),
                    exit_proc_state=state,
                )
        if len(records) == len(child_pids) or time.monotonic() >= deadline:
            break
        await asyncio.sleep(L5_LEASE_POLL_S)

    for case_id, cpid in child_pids.items():
        if case_id not in records:
            state = fault_env.docker.proc_state('worker', cpid)
            records[case_id] = _L5LeaseExitRecord(
                exited_while_stopped=state in L5_EXITED_PROC_STATES,
                exit_elapsed_s=(
                    round(time.monotonic() - t_sigstop, 3)
                    if state in L5_EXITED_PROC_STATES
                    else None
                ),
                exit_wall_ts=time.time() if state in L5_EXITED_PROC_STATES else None,
                exit_proc_state=state,
            )
    return records


def _evaluate_single_l5_subcase(
    fault_env: FaultEnv,
    *,
    spec: L5SubcaseSpec,
    batch: _L5DispatchedBatch,
    child_states_while_stopped: dict[str, str | None],
    beat_counts: dict[str, int],
    lease_rec: _L5LeaseExitRecord,
    pre_detail: TaskDetail,
    post_detail: TaskDetail,
    attempt1_resumed: bool,
    attempt1_finished: bool,
) -> tuple[L5SubcaseObservation, dict[str, Any]]:
    tid = str(batch.handles[spec.case_id].task_id)
    ext = fetch_external_write_summary(fault_env.direct_db_url, tid)
    entered_1 = batch.entered_markers[f'{spec.case_id}_attempt_1_entered.json']
    entered_2 = fault_env.read_marker_if_exists(batch.run_id, f'{spec.case_id}_attempt_2_entered.json')
    attempt2_seen = entered_2 is not None
    attempt2_mode_ok = (
        execution_mode_matches_marker(spec.execution_mode, entered_2)
        if entered_2 is not None
        else False
    )
    attempt2_distinct_host = (
        str(entered_2.get('host')) != str(entered_1.get('host'))
        if entered_2 is not None
        else False
    )
    attempt2_token_gt = (
        int(entered_2['fencing_token']) > int(entered_1['fencing_token'])
        if entered_2 is not None
        else False
    )
    exited_before_att2: bool | None = None
    if spec.retryable and entered_2 is not None and lease_rec.exit_wall_ts is not None:
        exited_before_att2 = lease_rec.exit_wall_ts < float(entered_2['ts_wall'])

    mode_proven = batch.attempt1_mode_ok[spec.case_id] and (attempt2_mode_ok if attempt2_seen else True)
    att_nums = [a.attempt for a in pre_detail.attempts]
    post_att_nums = [a.attempt for a in post_detail.attempts]
    committed = [c['attempt'] for c in ext['committed']]
    refused = [r['attempt'] for r in ext['refusals']]
    unfenced = [u['attempt'] for u in ext['unfenced']]

    metrics = {
        'case_id': spec.case_id,
        'execution_mode': spec.execution_mode.value,
        'retryable': spec.retryable,
        'task_id': tid,
        'child_pid': batch.child_pids[spec.case_id],
        'runner_beats_before_sigstop': beat_counts.get(spec.case_id),
        'child_state_while_parent_stopped': child_states_while_stopped.get(spec.case_id),
        'child_exited_while_stopped': lease_rec.exited_while_stopped,
        'child_exit_elapsed_s': lease_rec.exit_elapsed_s,
        'child_exit_proc_state': lease_rec.exit_proc_state,
        'child_exited_before_attempt2': exited_before_att2,
        'mode_proven': mode_proven,
        'attempt2_entry_seen': attempt2_seen,
        'attempt2_distinct_host': attempt2_distinct_host if attempt2_seen else None,
        'attempt2_token_strictly_greater': attempt2_token_gt if attempt2_seen else None,
        'status': pre_detail.task_row.status,
        'error_code': pre_detail.task_row.error_code,
        'attempts': att_nums,
        'post_sigcont_status': post_detail.task_row.status,
        'post_sigcont_attempts': post_att_nums,
        'committed_attempts': committed,
        'refused_attempts': refused,
        'unfenced_attempts': unfenced,
        'attempt1_resumed_while_parent_stopped': attempt1_resumed,
        'attempt1_finished_while_parent_stopped': attempt1_finished,
    }
    obs = L5SubcaseObservation(
        case_id=spec.case_id,
        execution_mode=spec.execution_mode,
        retryable=spec.retryable,
        mode_proven=mode_proven,
        child_running_while_stopped=(
            child_states_while_stopped.get(spec.case_id) not in L5_NON_RUNNING_PROC_STATES
        ),
        attempt2_entry_seen=attempt2_seen,
        attempt2_distinct_host=attempt2_distinct_host,
        attempt2_token_strictly_greater=attempt2_token_gt,
        status=pre_detail.task_row.status,
        error_code=pre_detail.task_row.error_code,
        post_sigcont_status=post_detail.task_row.status,
        post_sigcont_attempts=tuple(post_att_nums),
        attempts=tuple(att_nums),
        committed_attempts=tuple(committed),
        refused_attempts=tuple(refused),
        unfenced_attempts=tuple(unfenced),
        attempt1_finished_while_parent_stopped=attempt1_finished,
        attempt1_resumed_while_parent_stopped=attempt1_resumed,
        runner_beats_before_sigstop=beat_counts.get(spec.case_id),
        child_exited_while_stopped=lease_rec.exited_while_stopped,
        child_exit_elapsed_s=lease_rec.exit_elapsed_s,
        child_exited_before_attempt2=exited_before_att2,
    )
    return obs, metrics


def _build_l5_subcase_results(
    fault_env: FaultEnv,
    *,
    batch: _L5DispatchedBatch,
    child_states_while_stopped: dict[str, str | None],
    beat_counts: dict[str, int],
    lease_exits: dict[str, _L5LeaseExitRecord],
    pre_sigcont_details: dict[str, TaskDetail],
    post_sigcont_details: dict[str, TaskDetail],
    attempt1_resumed: dict[str, bool],
    attempt1_finished: dict[str, bool],
) -> tuple[list[L5SubcaseObservation], list[dict[str, Any]]]:
    subcase_obs: list[L5SubcaseObservation] = []
    subcase_metrics: list[dict[str, Any]] = []
    for spec in L5_SUBCASES:
        obs, metrics = _evaluate_single_l5_subcase(
            fault_env,
            spec=spec,
            batch=batch,
            child_states_while_stopped=child_states_while_stopped,
            beat_counts=beat_counts,
            lease_rec=lease_exits[spec.case_id],
            pre_detail=pre_sigcont_details[spec.case_id],
            post_detail=post_sigcont_details[spec.case_id],
            attempt1_resumed=attempt1_resumed[spec.case_id],
            attempt1_finished=attempt1_finished[spec.case_id],
        )
        subcase_obs.append(obs)
        subcase_metrics.append(metrics)
    return subcase_obs, subcase_metrics


@dataclass(frozen=True, slots=True)
class _L5StoppedWindowResult:
    parent_state_before_release: str | None
    lease_exits: dict[str, _L5LeaseExitRecord]
    attempt1_finished: dict[str, bool]
    attempt1_resumed: dict[str, bool]
    pre_sigcont_details: dict[str, TaskDetail]
    t_terminal_done: float
    t_sigcont: float


async def _execute_stopped_window(
    fault_env: FaultEnv,
    *,
    batch: _L5DispatchedBatch,
    stopped_parent: bool,
    parent_state_stopped: str | None,
    child_states_while_stopped: dict[str, str | None],
    t_sigstop: float,
    lease_upper_bound_s: float,
    wait_bound_s: float,
) -> _L5StoppedWindowResult:
    """Observe child lease exits and reaper recovery while parent stays ``SIGSTOP``d, then ``SIGCONT``."""
    parent_state_before_release: str | None = None
    lease_exits: dict[str, _L5LeaseExitRecord] = {
        s.case_id: _L5LeaseExitRecord(False, None, None, None) for s in L5_SUBCASES
    }
    attempt1_finished: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    attempt1_resumed: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    pre_sigcont_details: dict[str, TaskDetail] = {}
    t_terminal_done = t_sigstop
    t_sigcont = t_sigstop

    try:
        sigstop_active = (
            batch.topology_valid
            and stopped_parent
            and parent_state_stopped == 'T'
            and all(
                child_states_while_stopped.get(s.case_id) not in L5_NON_RUNNING_PROC_STATES
                for s in L5_SUBCASES
            )
        )
        if sigstop_active:
            await fault_env.start_reaper_ready()
            for spec in L5_SUBCASES:
                if spec.retryable:
                    fault_env.write_gate(batch.run_id, f'{spec.case_id}_go_attempt_2')
            lease_exits = await _poll_children_lease_exit_while_stopped(
                fault_env,
                child_pids=batch.child_pids,
                t_sigstop=t_sigstop,
                lease_upper_bound_s=lease_upper_bound_s,
            )
            results = await asyncio.gather(
                *(
                    wait_task_handle_detail(instance.app, batch.handles[s.case_id], timeout_s=wait_bound_s)
                    for s in L5_SUBCASES
                ),
            )
            t_terminal_done = time.monotonic()
            for spec, (_, detail) in zip(L5_SUBCASES, results, strict=True):
                pre_sigcont_details[spec.case_id] = detail
            parent_state_before_release = fault_env.docker.proc_state('worker', batch.parent_pid)
            for spec in L5_SUBCASES:
                fault_env.write_gate(batch.run_id, f'{spec.case_id}_go_attempt_1')
            attempt1_finished = _wait_zombie_finishes(
                fault_env,
                run_id=batch.run_id,
                case_ids=[s.case_id for s in L5_SUBCASES],
                timeout_s=ZOMBIE_FINISH_TIMEOUT_S,
            )
            for spec in L5_SUBCASES:
                attempt1_resumed[spec.case_id] = (
                    fault_env.read_marker_if_exists(batch.run_id, f'{spec.case_id}_attempt_1_resumed.json')
                    is not None
                )
        else:
            for spec in L5_SUBCASES:
                fault_env.write_gate(batch.run_id, f'{spec.case_id}_go_attempt_1')
                if spec.retryable:
                    fault_env.write_gate(batch.run_id, f'{spec.case_id}_go_attempt_2')
    finally:
        if stopped_parent:
            t_sigcont = time.monotonic()
            try:
                fault_env.docker.signal_pid('worker', batch.parent_pid, 'SIGCONT')
            except _L5_SIGNAL_ERRORS:
                pass

    if len(pre_sigcont_details) < len(L5_SUBCASES):
        fallback = await asyncio.gather(
            *(
                wait_task_handle_detail(instance.app, batch.handles[s.case_id], timeout_s=wait_bound_s)
                for s in L5_SUBCASES
            ),
        )
        t_terminal_done = time.monotonic()
        for spec, (_, detail) in zip(L5_SUBCASES, fallback, strict=True):
            pre_sigcont_details[spec.case_id] = detail

    return _L5StoppedWindowResult(
        parent_state_before_release=parent_state_before_release,
        lease_exits=lease_exits,
        attempt1_finished=attempt1_finished,
        attempt1_resumed=attempt1_resumed,
        pre_sigcont_details=pre_sigcont_details,
        t_terminal_done=t_terminal_done,
        t_sigcont=t_sigcont,
    )


def _build_l5_row_record(
    *,
    row_id: str,
    fault_label: str,
    invariant_label: str,
    precondition_label: str,
    timing: ProfileTiming,
    lease_phase: L5LeasePhase,
    lease_upper_bound_s: float,
    batch: _L5DispatchedBatch,
    parent_state_stopped: str | None,
    t_sigstop: float,
    setup_attempts: int,
    window: _L5StoppedWindowResult,
    worker_exit: Any,
    worker_state_final: Any,
    t_worker_exit: float,
    subcase_obs: list[L5SubcaseObservation],
    subcase_metrics: list[dict[str, Any]],
    started: float,
) -> RowRecord:
    decision = decide_l05_verdict(
        L5Observation(
            parent_stopped_proven=(
                batch.topology_valid
                and parent_state_stopped == 'T'
                and window.parent_state_before_release == 'T'
            ),
            post_sigcont_worker_running=worker_state_final.running,
            post_sigcont_worker_exit_code=(
                None if worker_state_final.running else worker_state_final.exit_code
            ),
            subcases=tuple(subcase_obs),
            lease_phase=lease_phase,
            min_beats_required=(
                L5_AFTER_BEATS_MIN_PASSES if lease_phase is L5LeasePhase.AFTER_BEATS else 0
            ),
            lease_exit_upper_bound_s=lease_upper_bound_s,
        ),
    )
    per_case = [
        (
            f"{m['case_id']}={m['status']}(beats={m['runner_beats_before_sigstop']},"
            f"lease_exit={m['child_exited_while_stopped']}@{m['child_exit_elapsed_s']}s,"
            f"before_att2={m['child_exited_before_attempt2']},att={m['attempts']},"
            f"unfenced={m['unfenced_attempts']},zombie={m['attempt1_finished_while_parent_stopped']})"
        )
        for m in subcase_metrics
    ]
    summary = (
        f'phase={lease_phase.value} parent_pid={batch.parent_pid} (state={parent_state_stopped}) '
        f'bound<={lease_upper_bound_s}s; ' + '; '.join(per_case)
        + f'; post_SIGCONT worker_exited={not worker_state_final.running} '
        f'(code={worker_state_final.exit_code}, after_sigcont={round(t_worker_exit - window.t_sigcont, 2)}s)'
    )
    return RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': timing.name,
            'lease_phase': lease_phase.value,
            'setup_attempts': setup_attempts,
            'lease_exit_upper_bound_s': lease_upper_bound_s,
            'topology_valid': batch.topology_valid,
            'parent_pid': batch.parent_pid,
            'parent_state_stopped': parent_state_stopped,
            'parent_state_before_child_release': window.parent_state_before_release,
            'sigstop_to_terminal_s': round(window.t_terminal_done - t_sigstop, 2),
            'worker_exited_post_sigcont': worker_exit is not None,
            'worker_exit_code': worker_state_final.exit_code,
            'worker_exit_after_sigcont_s': (
                round(t_worker_exit - window.t_sigcont, 2) if worker_exit is not None else None
            ),
            'subcases': subcase_metrics,
        },
    )


async def _run_l5_lease_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    lease_phase: L5LeasePhase,
) -> None:
    started = time.monotonic()
    timing = fault_env.timing
    lease_upper_bound_s = derive_l5_lease_exit_upper_bound_s(timing)
    row_timeout_s = derive_l5_row_total_timeout_s(timing, lease_phase)
    phase_desc = (
        f'after >= {L5_AFTER_BEATS_MIN_PASSES} runner beat passes'
        if lease_phase is L5LeasePhase.AFTER_BEATS
        else 'before first runner beat pass (0 runner heartbeats in DB)'
    )
    fault_label = (
        f'SIGSTOP worker parent PID only ({phase_desc}; ISOLATED retryable & default policy, '
        'SHARED_ASYNC, SHARED_THREAD children kept running) past running_stale_threshold, then SIGCONT'
    )
    invariant_label = (
        f'Every child exits at its claim lease (<= {lease_upper_bound_s}s, W={timing.fail_closed_window_s}s) '
        'strictly before attempt 2 starts; zero overlap and zero attempt-1 resume; fenced store commits [2]; '
        'default policy ends FAILED (WORKER_CRASHED) with 1 attempt; post-SIGCONT parent fails closed without '
        'altering terminal task state'
    )
    precondition_label = f'fail_stale_running=True; child claim lease active; profile={timing.name}'

    async with asyncio.timeout(row_timeout_s):
        await fault_env.start_worker_ready()
        beats_budget_s = (
            timing.runner_heartbeat_s * (L5_AFTER_BEATS_MIN_PASSES + 1)
            if lease_phase is L5LeasePhase.AFTER_BEATS
            else 0.0
        )
        hold_timeout_s = max(HOLD_TIMEOUT_MIN_S, beats_budget_s + timing.running_stale_s + HOLD_TIMEOUT_MARGIN_S)
        wait_bound_s = max(ATTEMPT2_WAIT_MIN_S, timing.running_stale_s + ATTEMPT2_WAIT_MARGIN_S)

        expected_task_ids: list[str] = []
        (
            batch,
            stopped_parent,
            t_sigstop,
            parent_state_stopped,
            child_states_while_stopped,
            beat_counts,
            setup_attempts,
        ) = await _prepare_and_sigstop_for_phase(
            fault_env,
            row_id=row_id,
            lease_phase=lease_phase,
            hold_timeout_s=hold_timeout_s,
            expected_task_ids=expected_task_ids,
        )
        if batch is None:
            fault_env.record_not_exercised(
                row=row_id,
                fault=fault_label,
                invariant=invariant_label,
                clients='Python',
                precondition=precondition_label,
                reason='Pre-fault entered marker wait timed out',
                duration_s=round(time.monotonic() - started, 2),
            )
            return

        window = await _execute_stopped_window(
            fault_env,
            batch=batch,
            stopped_parent=stopped_parent,
            parent_state_stopped=parent_state_stopped,
            child_states_while_stopped=child_states_while_stopped,
            t_sigstop=t_sigstop,
            lease_upper_bound_s=lease_upper_bound_s,
            wait_bound_s=wait_bound_s,
        )

        exit_wait_s = max(EXIT_WAIT_MIN_S, timing.fail_closed_window_s + EXIT_WAIT_MARGIN_S)
        worker_exit = fault_env.docker.wait_exit('worker', timeout_s=exit_wait_s) if stopped_parent else None
        t_worker_exit = time.monotonic()
        worker_state_final = fault_env.docker.inspect('worker')
        if not worker_state_final.running:
            fault_env.record_worker_exit('worker', worker_state_final, expectation=ExitExpectation.FAIL_CLOSED)

        await asyncio.sleep(POST_SIGCONT_SETTLE_S)
        post_sigcont_details = {
            spec.case_id: await require_task_detail(instance.app, batch.handles[spec.case_id].task_id)
            for spec in L5_SUBCASES
        }
        subcase_obs, subcase_metrics = _build_l5_subcase_results(
            fault_env,
            batch=batch,
            child_states_while_stopped=child_states_while_stopped,
            beat_counts=beat_counts,
            lease_exits=window.lease_exits,
            pre_sigcont_details=window.pre_sigcont_details,
            post_sigcont_details=post_sigcont_details,
            attempt1_resumed=window.attempt1_resumed,
            attempt1_finished=window.attempt1_finished,
        )
        record = _build_l5_row_record(
            row_id=row_id,
            fault_label=fault_label,
            invariant_label=invariant_label,
            precondition_label=precondition_label,
            timing=timing,
            lease_phase=lease_phase,
            lease_upper_bound_s=lease_upper_bound_s,
            batch=batch,
            parent_state_stopped=parent_state_stopped,
            t_sigstop=t_sigstop,
            setup_attempts=setup_attempts,
            window=window,
            worker_exit=worker_exit,
            worker_state_final=worker_state_final,
            t_worker_exit=t_worker_exit,
            subcase_obs=subcase_obs,
            subcase_metrics=subcase_metrics,
            started=started,
        )
        await fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)


@pytest.mark.fault_row('L5-after-beats')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_sigstop_after_beats(fault_env: FaultEnv) -> None:
    """``L5-after-beats``: ``SIGSTOP`` parent after >= 3 runner beat passes (renewed claim lease)."""
    await _run_l5_lease_row(
        fault_env,
        row_id='L5-after-beats',
        lease_phase=L5LeasePhase.AFTER_BEATS,
    )


@pytest.mark.fault_row('L5-before-first-beat')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_sigstop_before_first_beat(fault_env: FaultEnv) -> None:
    """``L5-before-first-beat``: ``SIGSTOP`` parent before first beat pass (initial run-frame lease)."""
    await _run_l5_lease_row(
        fault_env,
        row_id='L5-before-first-beat',
        lease_phase=L5LeasePhase.BEFORE_FIRST_BEAT,
    )
