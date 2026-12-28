"""Fault Row L7: Network blackhole and frozen PostgreSQL server (docker pause) — CALIBRATED.

Exercises two silent-DB-hang failure modes while attempt 1 runs and emits
timestamped ticks every 200 ms:

1. ``blackhole`` (Toxiproxy ``timeout=0`` on both ``worker-pg`` and
   ``worker-session-pg``): cuts worker-to-DB traffic silently while the reaper
   retains direct PostgreSQL access.
2. ``frozen_server`` (``docker pause postgres``): freezes PostgreSQL itself with
   TCP sockets kept open past the fail-closed window, proves
   ``docker.inspect('postgres').paused is True``, verifies the worker kills its
   held child within bounds and exits fail-closed, then unpauses PostgreSQL and
   verifies the idle reaper stayed alive and recovers attempt 2 with zero overlap.

Proof comes strictly from external observables (zero log inspection):
Toxiproxy proxy inspection, ``docker.inspect('postgres').paused``,
``/proc/<child_pid>/status``, tick gap timestamps, container exit codes, and
public ``TaskHandle`` / ``perennial.monitoring`` APIs.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final, assert_never

import pytest

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l7_blackhole
from faults.tier1.harness.db import fetch_external_write_summary, wait_postgres
from faults.tier1.harness.docker_ctl import (
    DOCKER_PROBE_ERRORS,
    ChildProcState,
    ContainerState,
    DockerCtl,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import (
    L7FaultMechanism,
    L7Observation,
    L7SubcaseObservation,
    child_stop_floor_s,
    decide_l07_verdict,
)
from faults.tier1.tests.conftest import POSTGRES_READY_TIMEOUT_S, FaultEnv

ATTEMPT1_MIN_S: Final = 120.0
ATTEMPT1_MARGIN_S: Final = 60.0
INITIAL_TICKS_MIN: Final = 3
INITIAL_TICKS_TIMEOUT_S: Final = 30.0
LIVENESS_EXIT_MARGIN_S: Final = 30.0
CHILD_KILL_UPPER_MARGIN_S: Final = 15.0
RECOVERY_WAIT_MIN_S: Final = 110.0
RECOVERY_RETRY_AND_SETTLE_SLACK_S: Final = 20.0
POST_CLEAR_EXIT_TIMEOUT_S: Final = 20.0
PAUSE_CHILD_POLL_S: Final = 0.25
PAUSE_POST_KILL_SETTLE_S: Final = 1.0


class _PreFaultTickTimeout(RuntimeError):
    """Raised when pre-fault attempt-1 tick markers do not appear within the timeout."""


def _merge_child_state(earliest: ChildProcState, sample: ChildProcState) -> ChildProcState:
    """Keep the earliest observed ``GONE`` so a later failed probe never overwrites it. Pure."""
    if earliest is ChildProcState.GONE:
        return ChildProcState.GONE
    return sample


def _sample_worker_and_child_state(
    docker: DockerCtl,
    child_pid: int,
) -> tuple[ContainerState | None, bool, ChildProcState]:
    """Sample worker container + child PID state via ``/proc/<pid>/stat`` without racing container exit.

    Uses ``sample_proc_stat`` so stopped (``T``/``t`` -> ``STOPPED_OR_ZOMBIE``) is never
    treated as killed (``GONE``). If sampling returns ``PROBE_FAILED`` (for example, Docker
    Engine HTTP 409 when the worker exits fail-closed between ``inspect`` and ``exec``),
    re-inspects the worker container: a stopped container proves both worker exit and child
    death (``ChildProcState.GONE``), whereas a probe or recheck error stays
    ``ChildProcState.PROBE_FAILED`` (``INCONCLUSIVE``).
    """
    try:
        state = docker.inspect('worker')
    except DOCKER_PROBE_ERRORS:
        return None, False, ChildProcState.PROBE_FAILED
    if not state.running:
        return state, True, ChildProcState.GONE
    child_state = docker.sample_proc_stat('worker', child_pid).state
    if child_state is ChildProcState.PROBE_FAILED:
        try:
            rechecked = docker.inspect('worker')
        except DOCKER_PROBE_ERRORS:
            return None, False, ChildProcState.PROBE_FAILED
        if not rechecked.running:
            return rechecked, True, ChildProcState.GONE
        return rechecked, False, ChildProcState.PROBE_FAILED
    return state, False, child_state


def _verify_blackhole_toxics_active(env: FaultEnv, *, prefix: str) -> bool:
    """Confirm via Toxiproxy API that timeout=0 toxics are active on both worker proxies."""
    worker_proxy = env.toxiproxy.get_proxy('worker-pg')
    session_proxy = env.toxiproxy.get_proxy('worker-session-pg')
    has_worker = any(
        str(t.get('name', '')).startswith(f'{prefix}_')
        and t.get('type') == 'timeout'
        and t.get('attributes', {}).get('timeout') == 0
        for t in worker_proxy.get('toxics', [])
    )
    has_session = any(
        str(t.get('name', '')).startswith(f'{prefix}_sess_')
        and t.get('type') == 'timeout'
        and t.get('attributes', {}).get('timeout') == 0
        for t in session_proxy.get('toxics', [])
    )
    return has_worker and has_session


async def _run_l7_subcase(
    env: FaultEnv,
    *,
    case_id: str,
    mechanism: L7FaultMechanism,
) -> tuple[dict[str, Any], L7SubcaseObservation, str]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l7_{case_id}')
    await env.start_worker_ready(prior_worker_expectation=ExitExpectation.FAIL_CLOSED)

    regain_bound_s = env.timing.liveness_regain_bound_s
    self_stop_after_s = env.timing.fail_closed_window_s
    owner_gone_span_s = env.timing.owner_gone_span_s
    liveness_path_reachable = env.timing.liveness_fail_closed_isolated
    attempt1_max_s = max(ATTEMPT1_MIN_S, env.timing.running_stale_s + ATTEMPT1_MARGIN_S)
    sent = await send_task(fault_l7_blackhole,
        run_id=run_id,
        attempt1_max_s=attempt1_max_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    try:
        initial_ticks = env.wait_jsonl_count(
            run_id,
            'ticks_attempt_1.jsonl',
            min_count=INITIAL_TICKS_MIN,
            timeout_s=INITIAL_TICKS_TIMEOUT_S,
        )
    except TimeoutError as exc:
        raise _PreFaultTickTimeout(f'{case_id}: {exc}') from exc
    child_pid = int(initial_ticks[0]['pid'])
    await env.start_reaper_ready()

    liveness_exit_upper_bound_s = self_stop_after_s + LIVENESS_EXIT_MARGIN_S
    child_kill_lower_bound_s = child_stop_floor_s(
        fail_closed_window_s=env.timing.fail_closed_window_s,
        runner_heartbeat_s=env.timing.runner_heartbeat_s,
        liveness_regain_bound_s=env.timing.liveness_regain_bound_s,
    )
    child_kill_upper_bound_s = self_stop_after_s + CHILD_KILL_UPPER_MARGIN_S
    recovery_margin_s = (
        env.timing.check_interval_s
        + env.timing.crashed_worker_recovery_grace_s
        + RECOVERY_RETRY_AND_SETTLE_SLACK_S
    )
    recovery_wait_s = max(
        RECOVERY_WAIT_MIN_S,
        env.timing.running_stale_s + owner_gone_span_s + recovery_margin_s,
    )

    t_fault_wall = time.time()
    t_fault = time.monotonic()
    match mechanism:
        case L7FaultMechanism.BLACKHOLE:
            env.toxiproxy.add_blackhole('worker-pg', prefix=f'l7_{case_id}')
            env.toxiproxy.add_blackhole('worker-session-pg', prefix=f'l7_{case_id}_sess')
            fault_proven = _verify_blackhole_toxics_active(env, prefix=f'l7_{case_id}')
            env.mark_fault_injected(f'L7 {case_id} Toxiproxy timeout=0 blackhole')
        case L7FaultMechanism.PAUSE:
            env.docker.pause('postgres')
            fault_proven = env.docker.inspect('postgres').paused
            env.mark_fault_injected(f'L7 {case_id} docker pause postgres')
        case _ as unreachable:
            assert_never(unreachable)

    time_to_worker_exit_s: float | None = None
    child_state_during_fault: ChildProcState = ChildProcState.NOT_SAMPLED
    worker_exited_during_fault = False
    state_during_fault: ContainerState | None = env.docker.inspect('worker')
    paused_before_unpause: bool | None = None
    detail = None
    t_recovered = t_fault

    try:
        match mechanism:
            case L7FaultMechanism.BLACKHOLE:
                if liveness_path_reachable:
                    exited = env.docker.wait_exit(
                        'worker',
                        timeout_s=liveness_exit_upper_bound_s,
                    )
                    if exited is not None:
                        time_to_worker_exit_s = round(time.monotonic() - t_fault, 2)

                _, detail = await wait_task_handle_detail(
                    instance.app,
                    handle,
                    timeout_s=recovery_wait_s,
                )
                t_recovered = time.monotonic()

                # Single sample in blackhole branch (after worker exit/recovery); merged to keep earliest GONE.
                sampled_state, sampled_exited, sampled_child = _sample_worker_and_child_state(
                    env.docker,
                    child_pid,
                )
                if sampled_state is not None:
                    state_during_fault = sampled_state
                worker_exited_during_fault = worker_exited_during_fault or sampled_exited
                child_state_during_fault = _merge_child_state(child_state_during_fault, sampled_child)
            case L7FaultMechanism.PAUSE:
                # Never query PostgreSQL while the postgres container is paused.
                if liveness_path_reachable:
                    exited = env.docker.wait_exit(
                        'worker',
                        timeout_s=liveness_exit_upper_bound_s,
                    )
                    if exited is not None:
                        time_to_worker_exit_s = round(time.monotonic() - t_fault, 2)
                    sampled_state, sampled_exited, sampled_child = _sample_worker_and_child_state(
                        env.docker,
                        child_pid,
                    )
                    if sampled_state is not None:
                        state_during_fault = sampled_state
                    worker_exited_during_fault = worker_exited_during_fault or sampled_exited
                    child_state_during_fault = _merge_child_state(
                        child_state_during_fault,
                        sampled_child,
                    )
                else:
                    poll_deadline = t_fault + child_kill_upper_bound_s
                    while time.monotonic() < poll_deadline:
                        sampled_state, sampled_exited, sampled_child = (
                            _sample_worker_and_child_state(env.docker, child_pid)
                        )
                        if sampled_state is not None:
                            state_during_fault = sampled_state
                        worker_exited_during_fault = worker_exited_during_fault or sampled_exited
                        child_state_during_fault = _merge_child_state(
                            child_state_during_fault,
                            sampled_child,
                        )
                        if worker_exited_during_fault:
                            time_to_worker_exit_s = round(time.monotonic() - t_fault, 2)
                            break
                        if child_state_during_fault is ChildProcState.GONE:
                            await asyncio.sleep(PAUSE_POST_KILL_SETTLE_S)
                            try:
                                settled_state = env.docker.inspect('worker')
                            except DOCKER_PROBE_ERRORS:
                                settled_state = None
                            if settled_state is not None:
                                state_during_fault = settled_state
                                worker_exited_during_fault = not settled_state.running
                            if worker_exited_during_fault:
                                time_to_worker_exit_s = round(time.monotonic() - t_fault, 2)
                            break
                        await asyncio.sleep(PAUSE_CHILD_POLL_S)
                paused_before_unpause = env.docker.inspect('postgres').paused
                fault_proven = bool(fault_proven and paused_before_unpause)
            case _ as unreachable:
                assert_never(unreachable)
    finally:
        t_clear = time.monotonic()
        match mechanism:
            case L7FaultMechanism.BLACKHOLE:
                env.toxiproxy.clear_toxics('worker-pg')
                env.toxiproxy.clear_toxics('worker-session-pg')
            case L7FaultMechanism.PAUSE:
                env.docker.unpause('postgres')
            case _ as unreachable:
                assert_never(unreachable)

    if mechanism is L7FaultMechanism.PAUSE:
        wait_postgres(env.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
        # Redesigned workers all carry the monotonic beat watchdog. A frozen
        # PostgreSQL past self_stop_after self-stops the peer reaper too, so a
        # fresh peer reaper is started after unpause to recover the held task
        # strictly after the worker self-stopped.
        await env.start_reaper_ready()

    post_clear_exit = (
        state_during_fault
        if (worker_exited_during_fault and state_during_fault is not None)
        else env.docker.wait_exit('worker', timeout_s=POST_CLEAR_EXIT_TIMEOUT_S)
    )
    t_exit_after_clear = time.monotonic()
    if post_clear_exit is not None:
        env.record_worker_exit(
            'worker',
            post_clear_exit,
            expectation=ExitExpectation.FAIL_CLOSED,
        )

    reaper_running_after_unpause = env.docker.inspect('reaper').running
    if detail is None:
        _, detail = await wait_task_handle_detail(
            instance.app,
            handle,
            timeout_s=recovery_wait_s,
        )
        t_recovered = time.monotonic()
    reaper_running_after_recovery = env.docker.inspect('reaper').running
    reaper_running_after_fault = reaper_running_after_unpause and reaper_running_after_recovery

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
        worker_exited_during_fault or child_state_during_fault is ChildProcState.GONE
    )

    ext = fetch_external_write_summary(env.direct_db_url, task_id)
    exit_code_final = post_clear_exit.exit_code if post_clear_exit is not None else None
    time_to_recovery_s = round(t_recovered - t_fault, 2)
    exit_after_clear_s = (
        round(t_exit_after_clear - t_clear, 2)
        if (not worker_exited_during_fault and post_clear_exit is not None)
        else None
    )
    attempt_nums = [a.attempt for a in detail.attempts]

    metrics: dict[str, Any] = {
        'case_id': case_id,
        'mechanism': mechanism.value,
        'task_id': task_id,
        'child_pid': child_pid,
        'fault_proven': fault_proven,
        'paused_before_unpause': paused_before_unpause,
        'liveness_path_reachable': liveness_path_reachable,
        'self_stop_after_s': self_stop_after_s,
        'child_state_during_fault': child_state_during_fault.value,
        'child_process_gone_during_fault': child_process_gone_during_fault,
        'attempt1_finished_normally': attempt1_finished_marker is not None,
        'child_stopped_after_fault_s': child_stopped_after_fault_s,
        'child_kill_lower_bound_s': child_kill_lower_bound_s,
        'child_kill_upper_bound_s': child_kill_upper_bound_s,
        'worker_exited_during_fault': worker_exited_during_fault,
        'time_to_worker_exit_s': time_to_worker_exit_s,
        'liveness_exit_upper_bound_s': liveness_exit_upper_bound_s,
        'worker_exit_code': exit_code_final,
        'exit_after_clear_s': exit_after_clear_s,
        'reaper_running_after_unpause': reaper_running_after_unpause,
        'reaper_running_after_recovery': reaper_running_after_recovery,
        'time_to_recovery_s': time_to_recovery_s,
        'status': detail.task_row.status,
        'attempts': attempt_nums,
        'ticks_1_count': len(ticks_1),
        'ticks_2_count': len(ticks_2),
        'attempt_gap_s': attempt_gap_s,
        'zero_overlap': zero_overlap,
        'fenced_commits': [c['attempt'] for c in ext['committed']],
    }
    obs = L7SubcaseObservation(
        case_id=case_id,
        mechanism=mechanism,
        fault_proven=fault_proven,
        liveness_path_reachable=liveness_path_reachable,
        worker_exited_during_fault=worker_exited_during_fault,
        worker_exit_code=exit_code_final,
        time_to_worker_exit_s=time_to_worker_exit_s,
        liveness_exit_upper_bound_s=liveness_exit_upper_bound_s,
        child_process_gone_during_fault=child_process_gone_during_fault,
        child_state_during_fault=child_state_during_fault,
        attempt1_finished_normally=attempt1_finished_marker is not None,
        child_stopped_after_fault_s=child_stopped_after_fault_s,
        child_kill_lower_bound_s=child_kill_lower_bound_s,
        child_kill_upper_bound_s=child_kill_upper_bound_s,
        reaper_running_after_fault=reaper_running_after_fault,
        recovered_status=detail.task_row.status,
        attempts=tuple(attempt_nums),
        zero_overlap=zero_overlap,
    )
    return metrics, obs, task_id


@pytest.mark.fault_row('L7')
@pytest.mark.asyncio(loop_scope='session')
async def test_l07_network_blackhole(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    cases: list[dict[str, Any]] = []
    sub_obs: list[L7SubcaseObservation] = []
    expected_task_ids: list[str] = []

    regain_bound_s = fault_env.timing.liveness_regain_bound_s
    self_stop_after_s = fault_env.timing.fail_closed_window_s
    owner_gone_span_s = fault_env.timing.owner_gone_span_s
    liveness_path_reachable = fault_env.timing.liveness_fail_closed_isolated
    if liveness_path_reachable:
        invariant = (
            f'Liveness watchdog kills held children and self-stops before '
            f'self_stop_after={self_stop_after_s:g}s under blackhole and docker pause; '
            'peer reaper recovers after unpause with zero concurrent overlap'
        )
    else:
        invariant = (
            f'Fail-closed watchdog kills held children within '
            f'{self_stop_after_s:g}s with zero overlap under blackhole and docker pause; '
            'the liveness exit path is not isolated from runner-heartbeat fail-closed on this profile'
        )
    fault_label = (
        'Network blackhole (Toxiproxy timeout=0) and frozen PostgreSQL server (docker pause)'
    )
    precondition_label = (
        f'fail_stale_running=True; worker self_stop_after={self_stop_after_s:g}s / '
        f'regain_bound={regain_bound_s:g}s / '
        f'owner_gone_span={owner_gone_span_s:g}s '
        '(reaper reads owner recorded regain_bound + OWNER_GONE_MARGIN)'
    )

    try:
        for case_id, mechanism in (
            ('blackhole', L7FaultMechanism.BLACKHOLE),
            ('frozen_server', L7FaultMechanism.PAUSE),
        ):
            m, o, tid = await _run_l7_subcase(
                fault_env,
                case_id=case_id,
                mechanism=mechanism,
            )
            cases.append(m)
            sub_obs.append(o)
            expected_task_ids.append(tid)
    except _PreFaultTickTimeout as exc:
        fault_env.record_not_exercised(
            row='L7',
            fault=fault_label,
            invariant=invariant,
            clients='Python',
            precondition=precondition_label,
            reason=f'Pre-fault initial tick wait timed out: {exc}',
            duration_s=time.monotonic() - started,
            metrics={'profile': fault_env.timing.name, 'cases': cases},
        )
        return

    decision = decide_l07_verdict(L7Observation(subcases=tuple(sub_obs)))

    summary_parts = [
        (
            f"{c['case_id']}: exit={c['worker_exit_code']} "
            f"(during_fault={c['worker_exited_during_fault']}"
            f"{'@' + str(c['time_to_worker_exit_s']) + 's' if c['time_to_worker_exit_s'] is not None else ''}, "
            f"child_stopped=+{c['child_stopped_after_fault_s']}s, "
            f"reaper_up={c['reaper_running_after_unpause']}, "
            f"status={c['status']}, gap={c['attempt_gap_s']}s)"
        )
        for c in cases
    ]

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    record = RowRecord(
        row='L7',
        fault=fault_label,
        invariant=invariant,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=True,
        summary=f'{"; ".join(summary_parts)}{reason_suffix}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'verdict_reason': decision.reason,
            'liveness_path_reachable': liveness_path_reachable,
            'self_stop_after_s': self_stop_after_s,
            'liveness_regain_bound_s': regain_bound_s,
            'owner_gone_span_s': owner_gone_span_s,
            'fail_closed_window_s': fault_env.timing.fail_closed_window_s,
            'runner_heartbeat_s': fault_env.timing.runner_heartbeat_s,
            'cases': cases,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        final_exit_expectation=ExitExpectation.FAIL_CLOSED,
    )
