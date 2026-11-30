"""Fault Row L5: Worker parent SIGSTOP (children kept running) past stale threshold — CALIBRATED.

Sends ``SIGSTOP`` strictly to the ``horsies worker`` parent PID (via Docker Exec
API; ``compose.yaml`` uses ``init: true`` so the worker parent is not PID 1),
keeping four distinct child processes unfrozen across all execution modes and
both crash policies under one realistic parent stall:

1. ``isolated_retryable`` (``ISOLATED``, ``retry_for=[WORKER_CRASHED]``):
   reaper runs attempt 2 to ``COMPLETED`` while attempt 1 still runs; fenced
   store commits ``[2]`` and refuses ``[1]``.
2. ``isolated_default_policy`` (``ISOLATED``, default no-retry policy):
   reaper ends task ``FAILED (WORKER_CRASHED)`` with 1 attempt only (zero second
   attempt) while attempt 1's body still runs on; late attempt 1 return after
   ``SIGCONT`` does not alter terminal state.
3. ``shared_async`` (``SHARED_ASYNC``, ``retry_for=[WORKER_CRASHED]``):
   reaper runs attempt 2 on its shared-async child while attempt 1 continues
   on the stalled worker's shared-async child; fenced commits ``[2]``, refusals ``[1]``.
4. ``shared_thread`` (``SHARED_THREAD``, ``retry_for=[WORKER_CRASHED]``):
   reaper runs attempt 2 on its shared-thread child while attempt 1 continues
   on the stalled worker's shared-thread child; fenced commits ``[2]``, refusals ``[1]``.

Verifies ``/proc/<parent_pid>/status == 'T'``, live children, post-SIGCONT
worker exit behavior, and immutable post-SIGCONT task state via pure
``decide_l05_verdict``.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Final

import pytest

from horsies import TaskHandle, is_ok

from faults.tier1.app import instance
from faults.tier1.app.instance import (
    fault_l5_zombie,
    fault_l5_zombie_default_policy,
    fault_l5_zombie_shared_async,
    fault_l5_zombie_shared_thread,
)
from faults.tier1.harness.db import fetch_external_write_summary
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import require_task_detail, wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L5Observation,
    L5SubcaseObservation,
    TaskExecutionKind,
    decide_l05_verdict,
    execution_mode_matches_marker,
)
from faults.tier1.tests.conftest import FaultEnv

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
    """Wait up to ``timeout_s`` for all zombie attempt-1 finish markers concurrently."""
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


@pytest.mark.fault_row('L5')
@pytest.mark.asyncio(loop_scope='session')
async def test_l05_worker_sigstop_zombie(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = (
        'SIGSTOP worker parent PID only (ISOLATED retryable & default policy, '
        'SHARED_ASYNC, SHARED_THREAD children kept running) past running_stale_threshold, '
        'then SIGCONT'
    )
    invariant_label = (
        'Horsies/fenced writes from stale attempt 1 refused (<= 1 fenced commit); '
        'default policy ends FAILED (WORKER_CRASHED) with 1 attempt; observe stalled-parent overlap'
    )
    precondition_label = (
        'External side effects fenced by runtime.fencing_token '
        '(unfenced effects continue while parent is SIGSTOPd)'
    )
    run_id = fault_env.new_run_id('l5')
    await fault_env.start_worker_ready()

    hold_timeout_s = max(
        HOLD_TIMEOUT_MIN_S,
        fault_env.timing.running_stale_s + HOLD_TIMEOUT_MARGIN_S,
    )
    handles: dict[str, TaskHandle[Any, Any]] = {}
    for spec in L5_SUBCASES:
        handles[spec.case_id] = await _send_l5_subcase(
            spec,
            run_id=run_id,
            hold_timeout_s=hold_timeout_s,
        )

    entered_names = [f'{spec.case_id}_attempt_1_entered.json' for spec in L5_SUBCASES]
    try:
        entered_markers = fault_env.wait_all_markers(
            run_id,
            entered_names,
            timeout_s=MARKER_ENTERED_TIMEOUT_S,
        )
    except TimeoutError as exc:
        for spec in L5_SUBCASES:
            fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')
        fault_env.record_not_exercised(
            row='L5',
            fault=fault_label,
            invariant=invariant_label,
            clients='Python',
            precondition=precondition_label,
            reason=f'Pre-fault entered marker wait timed out: {exc}',
            duration_s=time.monotonic() - started,
        )
        return

    child_pids: dict[str, int] = {}
    parent_pids: set[int] = set()
    attempt1_mode_ok: dict[str, bool] = {}
    topology_valid = True
    for spec in L5_SUBCASES:
        marker = entered_markers[f'{spec.case_id}_attempt_1_entered.json']
        cpid = int(marker['pid'])
        ppid = int(marker['ppid'])
        if not (ppid > 1 and ppid != cpid):
            topology_valid = False
        child_pids[spec.case_id] = cpid
        parent_pids.add(ppid)
        attempt1_mode_ok[spec.case_id] = execution_mode_matches_marker(
            spec.execution_mode,
            marker,
        )

    if len(parent_pids) != 1 or len(set(child_pids.values())) != len(L5_SUBCASES):
        topology_valid = False
    parent_pid = next(iter(parent_pids)) if len(parent_pids) == 1 else -1

    await fault_env.start_reaper_ready()

    wait_bound_s = max(
        ATTEMPT2_WAIT_MIN_S,
        fault_env.timing.running_stale_s + ATTEMPT2_WAIT_MARGIN_S,
    )
    stopped_parent = False
    t_sigstop = time.monotonic()
    t_terminal_done = t_sigstop
    t_sigcont = t_sigstop
    parent_state_stopped: str | None = None
    parent_state_before_child_release: str | None = None
    child_states_while_stopped: dict[str, str | None] = {}
    attempt1_finished: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    attempt1_resumed: dict[str, bool] = {s.case_id: False for s in L5_SUBCASES}
    pre_sigcont_details: dict[str, Any] = {}

    if topology_valid:
        try:
            t_sigstop = time.monotonic()
            fault_env.docker.signal_pid('worker', parent_pid, 'SIGSTOP')
            stopped_parent = True
            fault_env.mark_fault_injected(f'L5 SIGSTOP parent_pid={parent_pid} (all modes)')
            time.sleep(SIGSTOP_SETTLE_S)

            parent_state_stopped = fault_env.docker.proc_state('worker', parent_pid)
            for spec in L5_SUBCASES:
                child_states_while_stopped[spec.case_id] = fault_env.docker.proc_state(
                    'worker',
                    child_pids[spec.case_id],
                )

            sigstop_active = parent_state_stopped == 'T' and all(
                child_states_while_stopped[s.case_id] not in (None, 'T')
                for s in L5_SUBCASES
            )
            if sigstop_active:
                # Allow attempt 2 on reaper to run for retryable subcases while attempt 1 waits at its gate.
                for spec in L5_SUBCASES:
                    if spec.retryable:
                        fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_2')

                results = await asyncio.gather(
                    *(
                        wait_task_handle_detail(
                            instance.app,
                            handles[spec.case_id],
                            timeout_s=wait_bound_s,
                        )
                        for spec in L5_SUBCASES
                    ),
                )
                t_terminal_done = time.monotonic()
                for spec, (_, detail) in zip(L5_SUBCASES, results, strict=True):
                    pre_sigcont_details[spec.case_id] = detail

                # Verify parent is still stopped, then release all attempt-1 gates to observe zombie execution.
                parent_state_before_child_release = fault_env.docker.proc_state(
                    'worker',
                    parent_pid,
                )

                for spec in L5_SUBCASES:
                    fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')

                attempt1_finished = _wait_zombie_finishes(
                    fault_env,
                    run_id=run_id,
                    case_ids=[s.case_id for s in L5_SUBCASES],
                    timeout_s=ZOMBIE_FINISH_TIMEOUT_S,
                )
                for spec in L5_SUBCASES:
                    attempt1_resumed[spec.case_id] = (
                        fault_env.read_marker_if_exists(
                            run_id,
                            f'{spec.case_id}_attempt_1_resumed.json',
                        )
                        is not None
                    )
            else:
                for spec in L5_SUBCASES:
                    fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')
                    if spec.retryable:
                        fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_2')
        finally:
            if stopped_parent:
                t_sigcont = time.monotonic()
                try:
                    fault_env.docker.signal_pid('worker', parent_pid, 'SIGCONT')
                except Exception:
                    pass
    else:
        for spec in L5_SUBCASES:
            fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_1')
            if spec.retryable:
                fault_env.write_gate(run_id, f'{spec.case_id}_go_attempt_2')

    if len(pre_sigcont_details) < len(L5_SUBCASES):
        fallback_results = await asyncio.gather(
            *(
                wait_task_handle_detail(
                    instance.app,
                    handles[spec.case_id],
                    timeout_s=wait_bound_s,
                )
                for spec in L5_SUBCASES
            ),
        )
        t_terminal_done = time.monotonic()
        for spec, (_, detail) in zip(L5_SUBCASES, fallback_results, strict=True):
            pre_sigcont_details[spec.case_id] = detail

    exit_wait_s = max(EXIT_WAIT_MIN_S, fault_env.timing.fail_closed_window_s + EXIT_WAIT_MARGIN_S)
    worker_exit = (
        fault_env.docker.wait_exit('worker', timeout_s=exit_wait_s)
        if stopped_parent
        else None
    )
    t_worker_exit = time.monotonic()
    worker_state_final = fault_env.docker.inspect('worker')
    if not worker_state_final.running:
        fault_env.record_worker_exit(
            'worker',
            worker_state_final,
            expectation=ExitExpectation.FAIL_CLOSED,
        )
    else:
        await asyncio.sleep(POST_SIGCONT_SETTLE_S)

    subcase_metrics: list[dict[str, Any]] = []
    subcase_obs: list[L5SubcaseObservation] = []
    expected_task_ids: list[str] = []

    for spec in L5_SUBCASES:
        handle = handles[spec.case_id]
        task_id = str(handle.task_id)
        expected_task_ids.append(task_id)
        pre_detail = pre_sigcont_details[spec.case_id]
        post_detail = await require_task_detail(instance.app, handle.task_id)
        ext = fetch_external_write_summary(fault_env.direct_db_url, task_id)
        committed_attempts = [int(c['attempt']) for c in ext['committed']]
        refused_attempts = [int(r['attempt']) for r in ext['refusals']]
        unfenced_attempts = [int(u['attempt']) for u in ext['unfenced']]
        attempt_nums = [a.attempt for a in pre_detail.attempts]
        post_attempt_nums = [a.attempt for a in post_detail.attempts]

        entered1 = entered_markers[f'{spec.case_id}_attempt_1_entered.json']
        entered2 = fault_env.read_marker_if_exists(
            run_id,
            f'{spec.case_id}_attempt_2_entered.json',
        )
        attempt2_entry_seen = entered2 is not None
        attempt2_mode_ok = (
            execution_mode_matches_marker(spec.execution_mode, entered2)
            if entered2 is not None
            else True
        )
        mode_proven = attempt1_mode_ok[spec.case_id] and attempt2_mode_ok
        attempt2_distinct_host = (
            entered2 is not None
            and str(entered2.get('host', '')) != str(entered1.get('host', ''))
        )
        attempt2_token_strictly_greater = (
            entered2 is not None
            and int(entered2['fencing_token']) > int(entered1['fencing_token'])
        )

        subcase_metrics.append(
            {
                'case_id': spec.case_id,
                'execution_mode': spec.execution_mode.value,
                'retryable': spec.retryable,
                'task_id': task_id,
                'child_pid': child_pids[spec.case_id],
                'mode_proven': mode_proven,
                'attempt1_mode_ok': attempt1_mode_ok[spec.case_id],
                'attempt2_entry_seen': attempt2_entry_seen,
                'attempt2_mode_ok': attempt2_mode_ok if attempt2_entry_seen else None,
                'attempt2_distinct_host': attempt2_distinct_host if attempt2_entry_seen else None,
                'attempt2_token_strictly_greater': (
                    attempt2_token_strictly_greater if attempt2_entry_seen else None
                ),
                'child_state_while_parent_stopped': child_states_while_stopped.get(spec.case_id),
                'status': pre_detail.task_row.status,
                'error_code': pre_detail.task_row.error_code,
                'attempts': attempt_nums,
                'post_sigcont_status': post_detail.task_row.status,
                'post_sigcont_error_code': post_detail.task_row.error_code,
                'post_sigcont_attempts': post_attempt_nums,
                'committed_attempts': committed_attempts,
                'refused_attempts': refused_attempts,
                'unfenced_attempts': unfenced_attempts,
                'attempt1_resumed_while_parent_stopped': attempt1_resumed[spec.case_id],
                'attempt1_finished_while_parent_stopped': attempt1_finished[spec.case_id],
            },
        )
        subcase_obs.append(
            L5SubcaseObservation(
                case_id=spec.case_id,
                execution_mode=spec.execution_mode,
                retryable=spec.retryable,
                mode_proven=mode_proven,
                child_running_while_stopped=(
                    child_states_while_stopped.get(spec.case_id) not in (None, 'T')
                ),
                attempt2_entry_seen=attempt2_entry_seen,
                attempt2_distinct_host=attempt2_distinct_host,
                attempt2_token_strictly_greater=attempt2_token_strictly_greater,
                status=pre_detail.task_row.status,
                error_code=pre_detail.task_row.error_code,
                post_sigcont_status=post_detail.task_row.status,
                post_sigcont_attempts=tuple(post_attempt_nums),
                attempts=tuple(attempt_nums),
                committed_attempts=tuple(committed_attempts),
                refused_attempts=tuple(refused_attempts),
                unfenced_attempts=tuple(unfenced_attempts),
                attempt1_finished_while_parent_stopped=attempt1_finished[spec.case_id],
                attempt1_resumed_while_parent_stopped=attempt1_resumed[spec.case_id],
            ),
        )

    decision = decide_l05_verdict(
        L5Observation(
            parent_stopped_proven=(
                topology_valid
                and parent_state_stopped == 'T'
                and parent_state_before_child_release == 'T'
            ),
            post_sigcont_worker_running=worker_state_final.running,
            post_sigcont_worker_exit_code=(
                None if worker_state_final.running else worker_state_final.exit_code
            ),
            subcases=tuple(subcase_obs),
        ),
    )

    per_case_summary = [
        (
            f"{m['case_id']}={m['status']}(att={m['attempts']},"
            f"fenced={m['committed_attempts']}/ref={m['refused_attempts']},"
            f"unfenced={m['unfenced_attempts']},zombie={m['attempt1_finished_while_parent_stopped']})"
        )
        for m in subcase_metrics
    ]
    summary = (
        f'parent_pid={parent_pid} (state={parent_state_stopped}) SIGSTOPd; '
        + '; '.join(per_case_summary)
        + f'; post_SIGCONT worker_exited={not worker_state_final.running} '
        f'(code={worker_state_final.exit_code}, '
        f'after_sigcont={round(t_worker_exit - t_sigcont, 2)}s)'
    )
    record = RowRecord(
        row='L5',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=True,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'topology_valid': topology_valid,
            'parent_pid': parent_pid,
            'parent_state_stopped': parent_state_stopped,
            'parent_state_before_child_release': parent_state_before_child_release,
            'sigstop_to_terminal_s': round(t_terminal_done - t_sigstop, 2),
            'worker_exited_post_sigcont': worker_exit is not None,
            'worker_exit_code': worker_state_final.exit_code,
            'worker_exit_after_sigcont_s': (
                round(t_worker_exit - t_sigcont, 2) if worker_exit is not None else None
            ),
            'subcases': subcase_metrics,
        },
    )
    await fault_env.verify_and_record(record, expected_task_ids=expected_task_ids)
