"""Fault Row L39 and L39B: Long ``db.refuse`` outage and post-regain-bound claim gating.

- ``L39`` (``workflow-terminates/long-outage``): Reuses the L4 four-node diamond
  workflow fixture (8 diamonds = 32 tasks):
  1. Starts ``worker`` idle (``reaper`` stopped so only ``worker``'s reaper loop
     traverses ``worker-pg``).
  2. Disables both ``worker-pg`` and ``worker-session-pg`` (``db.refuse``),
     verifies via Toxiproxy API that both proxies report ``enabled=False``, and
     waits until PostgreSQL ``pg_stat_activity`` shows zero ``fault_worker`` and
     ``fault_worker_session`` backends.
  3. While ``db.refuse`` is active, starts 8 diamond workflows via direct DB so
     all 8 workflows remain ``RUNNING`` throughout the outage while the idle
     worker's reaper loop executes ``> workflow_recovery_failure_limit`` (25)
     consecutive failing passes against ``ECONNREFUSED``.
  4. Re-enables ``worker-session-pg`` and ``worker-pg`` (allowing a documented
     fail-closed supervisor restart recorded under ``CLEAN_OR_FAIL_CLOSED`` if
     the worker exits during reconnect) and verifies zero
     ``WORKFLOW_RECOVERY_LIMIT_REACHED`` errors, zero recovery failure rows
     (INV-4), and all 8 workflows completing with exact outputs.

- ``L39B`` (no claim before liveness lock regain after an outage longer than
  ``liveness_regain_bound_s``):
  1. Holds ``db.refuse`` on both worker proxies strictly past
     ``liveness_regain_bound_s`` on an idle worker (``PastBoundRunOn``).
  2. Enqueues 4 tasks via direct DB, then re-enables ``worker-pg`` while keeping
     ``worker-session-pg`` disabled (0 ``fault_worker_session`` backends) for a
     bounded probe window.
  3. Asserts zero tasks are claimed before the liveness lock is regained and
     zero fail-closed kills of newly claimed tasks occur; after re-enabling
     ``worker-session-pg``, asserts the worker regains its liveness session and
     completes all 4 tasks in 1 attempt each.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Final
from uuid import UUID

import pytest

from horsies import Failed, Succeeded, TaskHandle, WorkflowHandle, is_ok

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l4_step
from faults.tier1.harness.db import list_app_backend_pids
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    list_task_ids_by_name,
    read_task_detail,
    read_workflow_detail,
    require_task_detail,
    wait_task_handle_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    L39BObservation,
    L39Observation,
    decide_l39_verdict,
    decide_l39b_verdict,
)
from faults.tier1.tests.conftest import FaultEnv
from faults.tier1.tests.test_l04_db_restart_phase1_phase2 import build_l4_diamond_workflow

WORKFLOW_COUNT: Final = 8
NODES_PER_DIAMOND: Final = 4
STEP_SLEEP_MS: Final = 150
# Mirror core/src/core/config/recovery.rs DEFAULT_WORKFLOW_RECOVERY_FAILURE_LIMIT = 25.
WORKFLOW_RECOVERY_FAILURE_LIMIT: Final = 25
EXTRA_REAPER_PASSES: Final = 5
BACKEND_DROP_TIMEOUT_S: Final = 10.0
OUTAGE_SAMPLE_POLL_S: Final = 1.0
SUPERVISOR_POLL_S: Final = 0.25
MAX_SUPERVISOR_RESTARTS: Final = 2
WF_WAIT_MIN_S: Final = 90.0
WF_WAIT_MARGIN_S: Final = 45.0
WF_REAPER_CYCLES: Final = 4
REAPER_SETTLE_MARGIN_S: Final = 0.5

# L39B constants (pre-regain claim-gate probe past liveness_regain_bound_s).
L39B_TASK_COUNT: Final = 4
L39B_TASK_SLEEP_MS: Final = 500
L39B_OUTAGE_PAST_RB_MARGIN_S: Final = 3.0
L39B_OUTAGE_MIN_PAST_RB_S: Final = 1.0
L39B_PRE_REGAIN_PROBE_S: Final = 6.0
L39B_PRE_REGAIN_MIN_PROBE_S: Final = 5.0
L39B_PROBE_POLL_S: Final = 0.1
L39B_REGAIN_WAIT_S: Final = 20.0


def _proxies_disabled(env: FaultEnv) -> bool:
    """Confirm via Toxiproxy API that both worker proxies are disabled (db.refuse)."""
    main_proxy = env.toxiproxy.get_proxy('worker-pg')
    sess_proxy = env.toxiproxy.get_proxy('worker-session-pg')
    return (main_proxy.get('enabled') is False) and (sess_proxy.get('enabled') is False)


def _proxy_enabled(env: FaultEnv, proxy_name: str) -> bool:
    return env.toxiproxy.get_proxy(proxy_name).get('enabled') is True


def _worker_backend_count(env: FaultEnv) -> int:
    main_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker')
    sess_pids = list_app_backend_pids(env.direct_db_url, application_name='fault_worker_session')
    return len(main_pids) + len(sess_pids)


async def _supervise_worker_until_cancelled(
    env: FaultEnv,
    *,
    restart_exit_codes: list[int],
) -> None:
    """Record any fail-closed worker exit under ``CLEAN_OR_FAIL_CLOSED`` and restart ``worker``."""
    while True:
        state = env.docker.inspect('worker')
        if not state.running:
            env.record_worker_exit(
                'worker',
                state,
                expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
            restart_exit_codes.append(state.exit_code)
            if len(restart_exit_codes) <= MAX_SUPERVISOR_RESTARTS:
                env.docker.start('worker')
            else:
                return
        await asyncio.sleep(SUPERVISOR_POLL_S)


@pytest.mark.fault_row('L39')
@pytest.mark.asyncio(loop_scope='session')
async def test_l39_workflow_long_outage(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    check_interval_s = fault_env.timing.check_interval_s
    required_min_outage_s = (WORKFLOW_RECOVERY_FAILURE_LIMIT + 1) * check_interval_s
    target_outage_s = (WORKFLOW_RECOVERY_FAILURE_LIMIT + EXTRA_REAPER_PASSES) * check_interval_s

    fault_label = (
        f'db.refuse on worker-pg and worker-session-pg for {target_outage_s:g}s '
        f'(>{WORKFLOW_RECOVERY_FAILURE_LIMIT} reaper passes at '
        f'check_interval={check_interval_s:g}s) across {WORKFLOW_COUNT} diamond workflows'
    )
    invariant_label = (
        'Transient connection refusals never count toward workflow_recovery_failure_limit; '
        'no workflow ends WORKFLOW_RECOVERY_LIMIT_REACHED and all complete after the outage'
    )
    precondition_label = (
        f'workflow_recovery_failure_limit={WORKFLOW_RECOVERY_FAILURE_LIMIT} '
        '(core/src/core/config/recovery.rs:259); supervisor restart permitted after outage'
    )

    # Start worker idle with reaper stopped so worker's reaper loop runs through worker-pg.
    await fault_env.start_worker_ready()

    proxies_disabled_initial = False
    proxies_disabled_before_restore = False
    zero_backends_initial = False
    zero_backends_before_restore = False
    worker_running_at_outage_end = False
    running_workflows_at_outage_start = 0
    running_workflows_at_outage_end = 0
    elapsed_outage_s = 0.0
    handles: list[tuple[str, WorkflowHandle[str]]] = []
    workflow_uuids: list[UUID] = []

    try:
        fault_env.toxiproxy.set_enabled('worker-pg', False)
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        proxies_disabled_initial = _proxies_disabled(fault_env)
        fault_env.mark_fault_injected(
            f'L39 db.refuse on worker-pg + worker-session-pg ({target_outage_s:g}s)',
        )

        drop_deadline = time.monotonic() + BACKEND_DROP_TIMEOUT_S
        while time.monotonic() < drop_deadline:
            if _worker_backend_count(fault_env) == 0:
                zero_backends_initial = True
                break
            await asyncio.sleep(0.1)

        # Start all 8 diamond workflows directly via Postgres while worker is refused.
        for i in range(WORKFLOW_COUNT):
            spec = build_l4_diamond_workflow(wf_label=f'l39_wf{i}', sleep_ms=STEP_SLEEP_MS)
            res = await spec.start_async()
            assert is_ok(res), res
            handles.append((f'l39_wf{i}', res.ok_value))
            workflow_uuids.append(res.ok_value.workflow_id)

        start_details = await asyncio.gather(
            *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
        )
        running_workflows_at_outage_start = sum(
            1 for d in start_details if d is not None and d.run.status == 'RUNNING'
        )

        # Hold db.refuse strictly longer than workflow_recovery_failure_limit reaper passes.
        t_outage_start = time.monotonic()
        outage_deadline = t_outage_start + target_outage_s
        while time.monotonic() < outage_deadline:
            remaining = outage_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(OUTAGE_SAMPLE_POLL_S, remaining))

        elapsed_outage_s = round(time.monotonic() - t_outage_start, 2)
        proxies_disabled_before_restore = _proxies_disabled(fault_env)
        zero_backends_before_restore = _worker_backend_count(fault_env) == 0
        worker_running_at_outage_end = fault_env.docker.inspect('worker').running

        end_details = await asyncio.gather(
            *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
        )
        running_workflows_at_outage_end = sum(
            1 for d in end_details if d is not None and d.run.status == 'RUNNING'
        )
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)
        fault_env.toxiproxy.set_enabled('worker-pg', True)

    t_restored = time.monotonic()
    wait_bound_s = max(
        WF_WAIT_MIN_S,
        fault_env.timing.running_stale_s
        + fault_env.timing.check_interval_s * WF_REAPER_CYCLES
        + WF_WAIT_MARGIN_S,
    )
    worker_restart_exit_codes: list[int] = []
    supervisor_task = asyncio.create_task(
        _supervise_worker_until_cancelled(
            fault_env,
            restart_exit_codes=worker_restart_exit_codes,
        ),
    )
    try:
        results = await asyncio.gather(
            *(
                wait_workflow_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
                for _, handle in handles
            ),
        )
    finally:
        supervisor_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await supervisor_task

    t_done = time.monotonic()
    worker_running_after = fault_env.docker.inspect('worker').running

    completed_workflows = 0
    output_mismatches: list[str] = []
    recovery_limit_reached_count = 0
    for (label, _), (read, wf_detail) in zip(handles, results, strict=True):
        if wf_detail.run.status == 'COMPLETED':
            completed_workflows += 1
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (
            is_ok(read)
            and isinstance(read.ok_value, Succeeded)
            and read.ok_value.value == expected
        ):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')
            if (
                is_ok(read)
                and isinstance(read.ok_value, Failed)
                and read.ok_value.error.error_code == 'WORKFLOW_RECOVERY_LIMIT_REACHED'
            ):
                recovery_limit_reached_count += 1

    all_wf_task_ids = (
        await list_task_ids_by_name(instance.app, task_name='fault_l4_step')
        + await list_task_ids_by_name(instance.app, task_name='fault_l4_join')
    )
    all_task_details = list(
        await asyncio.gather(
            *(require_task_detail(instance.app, UUID(tid)) for tid in all_wf_task_ids),
        ),
    )
    failed_task_count = 0
    for td in all_task_details:
        if td.task_row.status != 'COMPLETED':
            failed_task_count += 1
            if td.task_row.error_code == 'WORKFLOW_RECOVERY_LIMIT_REACHED':
                recovery_limit_reached_count += 1

    expected_total_tasks = WORKFLOW_COUNT * NODES_PER_DIAMOND
    zero_backends_proven = zero_backends_initial and zero_backends_before_restore
    obs = L39Observation(
        workflow_count=WORKFLOW_COUNT,
        expected_total_tasks=expected_total_tasks,
        observed_total_tasks=len(all_wf_task_ids),
        failure_limit_passes=WORKFLOW_RECOVERY_FAILURE_LIMIT,
        check_interval_s=check_interval_s,
        proxies_disabled_initial=proxies_disabled_initial,
        proxies_disabled_before_restore=proxies_disabled_before_restore,
        zero_backends_proven=zero_backends_proven,
        running_workflows_at_outage_start=running_workflows_at_outage_start,
        running_workflows_at_outage_end=running_workflows_at_outage_end,
        elapsed_outage_s=elapsed_outage_s,
        required_min_outage_s=required_min_outage_s,
        worker_running_at_outage_end=worker_running_at_outage_end,
        completed_workflows=completed_workflows,
        output_mismatch_count=len(output_mismatches),
        failed_task_count=failed_task_count,
        recovery_limit_reached_count=recovery_limit_reached_count,
        worker_running_after=worker_running_after,
        worker_restart_exit_codes=tuple(worker_restart_exit_codes),
    )
    decision = decide_l39_verdict(obs)

    workflow_ids = [str(wid) for wid in workflow_uuids]
    record = RowRecord(
        row='L39',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{completed_workflows}/{WORKFLOW_COUNT} workflows COMPLETED in '
            f'{round(t_done - t_restored, 2)}s after {elapsed_outage_s}s db.refuse '
            f'(~{round(elapsed_outage_s / check_interval_s, 1)} passes > '
            f'limit={WORKFLOW_RECOVERY_FAILURE_LIMIT}, '
            f'tasks={len(all_wf_task_ids)}/{expected_total_tasks}, '
            f'limit_reached={recovery_limit_reached_count}, '
            f'worker_restarts={len(worker_restart_exit_codes)} '
            f'exits={worker_restart_exit_codes}, '
            f'worker_up_during={worker_running_at_outage_end}, '
            f'worker_up_after={worker_running_after})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'check_interval_s': check_interval_s,
            'failure_limit_passes': WORKFLOW_RECOVERY_FAILURE_LIMIT,
            'target_outage_s': target_outage_s,
            'required_min_outage_s': required_min_outage_s,
            'elapsed_outage_s': elapsed_outage_s,
            'estimated_reaper_passes': round(elapsed_outage_s / check_interval_s, 1),
            'proxies_disabled_initial': proxies_disabled_initial,
            'proxies_disabled_before_restore': proxies_disabled_before_restore,
            'zero_backends_initial': zero_backends_initial,
            'zero_backends_before_restore': zero_backends_before_restore,
            'running_workflows_at_outage_start': running_workflows_at_outage_start,
            'running_workflows_at_outage_end': running_workflows_at_outage_end,
            'worker_running_at_outage_end': worker_running_at_outage_end,
            'worker_restarted_count': len(worker_restart_exit_codes),
            'worker_restart_exit_codes': worker_restart_exit_codes,
            'completed_workflows': completed_workflows,
            'observed_total_tasks': len(all_wf_task_ids),
            'expected_total_tasks': expected_total_tasks,
            'failed_task_count': failed_task_count,
            'recovery_limit_reached_count': recovery_limit_reached_count,
            'output_mismatches': output_mismatches,
            'drain_after_restore_s': round(t_done - t_restored, 2),
            'worker_running_after': worker_running_after,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )


@pytest.mark.fault_row('L39B')
@pytest.mark.asyncio(loop_scope='session')
async def test_l39b_no_claim_before_liveness_regain(fault_env: FaultEnv) -> None:
    """No task is claimed between DB restore and liveness-lock regain after outage > RB."""
    started = time.monotonic()
    regain_bound_s = fault_env.timing.liveness_regain_bound_s
    required_min_outage_s = regain_bound_s + L39B_OUTAGE_MIN_PAST_RB_S
    target_outage_s = regain_bound_s + L39B_OUTAGE_PAST_RB_MARGIN_S

    fault_label = (
        f'db.refuse for {target_outage_s:g}s (> regain_bound={regain_bound_s:g}s) on idle worker, '
        f'then worker-pg restored for {L39B_PRE_REGAIN_PROBE_S:g}s while worker-session-pg stays down'
    )
    invariant_label = (
        'No task is claimed before the liveness lock is regained after an outage longer than '
        'regain_bound; zero fail-closed kills of newly claimed tasks; worker completes all tasks '
        'once the liveness session reconnects'
    )
    precondition_label = (
        f'liveness_regain_bound_s={regain_bound_s:g}s; claim gate stays closed while the '
        'liveness lock is unconfirmed'
    )

    await fault_env.start_worker_ready()

    proxies_disabled_initial = False
    proxies_disabled_before_probe = False
    zero_backends_initial = False
    zero_backends_before_probe = False
    elapsed_outage_s = 0.0
    worker_running_at_outage_end = False

    worker_pg_enabled_during_probe = False
    session_proxy_disabled_during_probe = False
    zero_session_backends_during_probe = True
    worker_pg_reconnected_during_probe = False
    probe_elapsed_s = 0.0
    claimed_before_regain_ids: set[str] = set()
    worker_running_at_probe_end = False
    worker_probe_exit_code: int | None = None

    handles: list[TaskHandle[str, object]] = []
    task_ids: list[str] = []

    try:
        fault_env.toxiproxy.set_enabled('worker-pg', False)
        fault_env.toxiproxy.set_enabled('worker-session-pg', False)
        proxies_disabled_initial = _proxies_disabled(fault_env)
        fault_env.mark_fault_injected(
            f'L39B db.refuse past regain_bound ({target_outage_s:g}s) + pre-regain claim probe',
        )

        drop_deadline = time.monotonic() + BACKEND_DROP_TIMEOUT_S
        while time.monotonic() < drop_deadline:
            if _worker_backend_count(fault_env) == 0:
                zero_backends_initial = True
                break
            await asyncio.sleep(0.1)

        t_outage_start = time.monotonic()
        outage_deadline = t_outage_start + target_outage_s
        while time.monotonic() < outage_deadline:
            remaining = outage_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(OUTAGE_SAMPLE_POLL_S, remaining))

        elapsed_outage_s = round(time.monotonic() - t_outage_start, 2)
        proxies_disabled_before_probe = _proxies_disabled(fault_env)
        zero_backends_before_probe = _worker_backend_count(fault_env) == 0
        worker_running_at_outage_end = fault_env.docker.inspect('worker').running

        # Enqueue probe tasks directly via Postgres while both worker proxies are still disabled.
        for i in range(L39B_TASK_COUNT):
            sent = await fault_l4_step.send_async(
                wf_label=f'l39b_probe_{i}',
                step='A',
                sleep_ms=L39B_TASK_SLEEP_MS,
            )
            assert is_ok(sent), sent
            handles.append(sent.ok_value)
            task_ids.append(str(sent.ok_value.task_id))

        # Open ONLY worker-pg while keeping worker-session-pg disabled so the liveness lock
        # cannot be regained yet. Observe whether worker illegally claims tasks or fails closed.
        fault_env.toxiproxy.set_enabled('worker-pg', True)
        worker_pg_enabled_during_probe = _proxy_enabled(fault_env, 'worker-pg')
        session_proxy_disabled_during_probe = not _proxy_enabled(fault_env, 'worker-session-pg')

        t_probe_start = time.monotonic()
        probe_deadline = t_probe_start + L39B_PRE_REGAIN_PROBE_S
        while time.monotonic() < probe_deadline:
            main_pids = list_app_backend_pids(
                fault_env.direct_db_url,
                application_name='fault_worker',
            )
            sess_pids = list_app_backend_pids(
                fault_env.direct_db_url,
                application_name='fault_worker_session',
            )
            if main_pids:
                worker_pg_reconnected_during_probe = True
            if sess_pids:
                zero_session_backends_during_probe = False

            details = await asyncio.gather(
                *(read_task_detail(instance.app, h.task_id) for h in handles),
            )
            for h, td in zip(handles, details, strict=True):
                if td is not None and (
                    td.task_row.status != 'PENDING'
                    or td.task_row.worker_hostname is not None
                    or td.task_row.started_at is not None
                    or bool(td.attempts)
                ):
                    claimed_before_regain_ids.add(str(h.task_id))

            wstate = fault_env.docker.inspect('worker')
            if not wstate.running:
                worker_probe_exit_code = wstate.exit_code
                fault_env.record_worker_exit(
                    'worker',
                    wstate,
                    expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
                break

            remaining = probe_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(L39B_PROBE_POLL_S, remaining))

        probe_elapsed_s = round(time.monotonic() - t_probe_start, 2)
        end_wstate = fault_env.docker.inspect('worker')
        worker_running_at_probe_end = end_wstate.running
        if not end_wstate.running:
            worker_probe_exit_code = end_wstate.exit_code
            fault_env.record_worker_exit(
                'worker',
                end_wstate,
                expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )

        # Final task check before restoring worker-session-pg.
        final_probe_details = await asyncio.gather(
            *(read_task_detail(instance.app, h.task_id) for h in handles),
        )
        for h, td in zip(handles, final_probe_details, strict=True):
            if td is not None and (
                td.task_row.status != 'PENDING'
                or td.task_row.worker_hostname is not None
                or td.task_row.started_at is not None
                or bool(td.attempts)
            ):
                claimed_before_regain_ids.add(str(h.task_id))
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)
        fault_env.toxiproxy.set_enabled('worker-pg', True)

    liveness_regained_after_restore = False
    if worker_running_at_probe_end:
        regain_deadline = time.monotonic() + L39B_REGAIN_WAIT_S
        while time.monotonic() < regain_deadline:
            if list_app_backend_pids(
                fault_env.direct_db_url,
                application_name='fault_worker_session',
            ):
                liveness_regained_after_restore = True
                break
            wstate = fault_env.docker.inspect('worker')
            if not wstate.running:
                fault_env.record_worker_exit(
                    'worker',
                    wstate,
                    expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
                break
            await asyncio.sleep(0.1)

    # If worker exited (current baseline bug: exit 79 after claiming before regain), start
    # reaper solely to drain/recover orphaned tasks so shared invariants INV-1..6 pass while
    # L39B cleanly records Verdict.RED.
    if not fault_env.docker.inspect('worker').running:
        await fault_env.start_reaper_ready()

    wait_bound_s = max(
        WF_WAIT_MIN_S,
        fault_env.timing.running_stale_s
        + fault_env.timing.check_interval_s * WF_REAPER_CYCLES
        + WF_WAIT_MARGIN_S,
    )
    settled = await asyncio.gather(
        *(wait_task_handle_detail(instance.app, h, timeout_s=wait_bound_s) for h in handles),
    )
    worker_running_after = fault_env.docker.inspect('worker').running

    completed_tasks = 0
    failed_task_count = 0
    worker_crashed_attempts = 0
    max_attempts = 0
    for _, td in settled:
        if td.task_row.status == 'COMPLETED':
            completed_tasks += 1
        else:
            failed_task_count += 1
        max_attempts = max(max_attempts, len(td.attempts))
        worker_crashed_attempts += sum(
            1
            for a in td.attempts
            if a.outcome == 'WORKER_FAILURE' or a.error_code == 'WORKER_CRASHED'
        )

    obs = L39BObservation(
        task_count=L39B_TASK_COUNT,
        regain_bound_s=regain_bound_s,
        proxies_disabled_initial=proxies_disabled_initial,
        proxies_disabled_before_probe=proxies_disabled_before_probe,
        zero_backends_initial=zero_backends_initial,
        zero_backends_before_probe=zero_backends_before_probe,
        elapsed_outage_s=elapsed_outage_s,
        required_min_outage_s=required_min_outage_s,
        worker_running_at_outage_end=worker_running_at_outage_end,
        worker_pg_enabled_during_probe=worker_pg_enabled_during_probe,
        session_proxy_disabled_during_probe=session_proxy_disabled_during_probe,
        zero_session_backends_during_probe=zero_session_backends_during_probe,
        worker_pg_reconnected_during_probe=worker_pg_reconnected_during_probe,
        probe_elapsed_s=probe_elapsed_s,
        required_min_probe_s=L39B_PRE_REGAIN_MIN_PROBE_S,
        tasks_claimed_before_regain=len(claimed_before_regain_ids),
        worker_running_at_probe_end=worker_running_at_probe_end,
        worker_probe_exit_code=worker_probe_exit_code,
        liveness_regained_after_restore=liveness_regained_after_restore,
        completed_tasks=completed_tasks,
        failed_task_count=failed_task_count,
        worker_crashed_attempts=worker_crashed_attempts,
        max_attempts=max_attempts,
        worker_running_after=worker_running_after,
    )
    decision = decide_l39b_verdict(obs)

    record = RowRecord(
        row='L39B',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'claimed_before_regain={len(claimed_before_regain_ids)}/{L39B_TASK_COUNT}, '
            f'worker_up_during_probe={worker_running_at_probe_end} '
            f'(exit={worker_probe_exit_code}), '
            f'liveness_regained={liveness_regained_after_restore}, '
            f'completed={completed_tasks}/{L39B_TASK_COUNT}, '
            f'crashed_attempts={worker_crashed_attempts}, max_attempts={max_attempts}, '
            f'outage_s={elapsed_outage_s} (rb={regain_bound_s:g}s), '
            f'probe_s={probe_elapsed_s}'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'regain_bound_s': regain_bound_s,
            'elapsed_outage_s': elapsed_outage_s,
            'required_min_outage_s': required_min_outage_s,
            'proxies_disabled_initial': proxies_disabled_initial,
            'proxies_disabled_before_probe': proxies_disabled_before_probe,
            'zero_backends_initial': zero_backends_initial,
            'zero_backends_before_probe': zero_backends_before_probe,
            'worker_running_at_outage_end': worker_running_at_outage_end,
            'worker_pg_enabled_during_probe': worker_pg_enabled_during_probe,
            'session_proxy_disabled_during_probe': session_proxy_disabled_during_probe,
            'zero_session_backends_during_probe': zero_session_backends_during_probe,
            'worker_pg_reconnected_during_probe': worker_pg_reconnected_during_probe,
            'probe_elapsed_s': probe_elapsed_s,
            'claimed_before_regain_ids': sorted(claimed_before_regain_ids),
            'tasks_claimed_before_regain': len(claimed_before_regain_ids),
            'worker_running_at_probe_end': worker_running_at_probe_end,
            'worker_probe_exit_code': worker_probe_exit_code,
            'liveness_regained_after_restore': liveness_regained_after_restore,
            'completed_tasks': completed_tasks,
            'failed_task_count': failed_task_count,
            'worker_crashed_attempts': worker_crashed_attempts,
            'max_attempts': max_attempts,
            'worker_running_after': worker_running_after,
        },
    )
    final_exit_expectation = (
        ExitExpectation.CLEAN_STOP
        if decision.verdict is Verdict.GREEN
        else ExitExpectation.CLEAN_OR_FAIL_CLOSED
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=task_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=final_exit_expectation,
    )
