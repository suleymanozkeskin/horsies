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
     all 8 workflows remain ``ACTIVE`` throughout an outage spanning strictly
     more than ``workflow_recovery_failure_limit`` (25) reaper check intervals
     (``30s`` in ``fast``, ``900s`` in ``default-bounds``; both profiles exceed
     ``liveness_regain_bound_s`` of ``25s`` / ``95s`` respectively).
     Observability note: with ``pool_size >= 2``, the reaper's advisory gate
     (``run_under_gate``) skips intervals as ``GatedPass::Unavailable`` during
     full ``db.refuse`` without incrementing ``perennial_recovery_pass_failures_total``.
     Elapsed reaper intervals are therefore proven by wall-clock outage duration,
     zero worker backends, and live worker ``/livez`` rather than a per-pass
     failure counter.
  4. Re-enables ``worker-session-pg`` and ``worker-pg``. A supervisor monitors
     ``worker`` only to finish waiting on workflows and record any spontaneous
     exit; ``L39`` requires zero fail-closed restarts (any exit ``79`` makes
     ``L39`` ``RED`` with proof naming ``L39B``, and reaching the supervisor
     restart cap also yields ``RED`` rather than an uncaught timeout). Verifies
     zero ``RUN_RECOVERY_LIMIT_REACHED`` errors, zero recovery failure rows
     (INV-4), and all 8 workflows completing with exact outputs.

- ``L39B`` (``liveness-after-failover/no-claim-before-regain``): No claim before
  liveness lock regain after an outage longer than ``liveness_regain_bound_s``:
  1. Holds ``db.refuse`` on both worker proxies strictly past
     ``liveness_regain_bound_s`` on an idle worker.
  2. Enqueues 4 tasks via direct DB, then re-enables ``worker-pg`` while keeping
     ``worker-session-pg`` disabled (0 ``fault_worker_session`` backends). Note:
     a real outage restore typically restores both endpoints together so the
     claim-vs-regain race is timing-dependent; holding ``worker-session-pg`` down
     deterministically models the worst-case pre-regain window.
  3. After ``worker-pg`` reconnects, holds the connected probe window for
     ``4 * notify_poll_interval_s + 2s`` (requiring at least
     ``2 * notify_poll_interval_s + 1s``) while verifying via public worker HTTP
     probes (``/livez == 200`` claim loop turning, ``/readyz == 503`` liveness
     lock not held, and ``/metrics`` ``perennial_worker_claim_passes_total`` delta
     ``== 0``) that the claim loop stayed live with its gate closed and claimed
     zero tasks before regain.
  4. Re-enables ``worker-session-pg`` (positive control) and asserts the worker
     regains its liveness session, ``/readyz`` returns ``200``,
     ``perennial_worker_claim_passes_total{result="claimed"}`` advances, and all 4
     tasks complete in 1 attempt each.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Final
from uuid import UUID

import pytest

from faults.tier1.harness.compat_api import (
    Failed,
    Succeeded,
    TaskHandle,
    WorkflowHandle,
    WorkflowRunDetail,
    is_ok,
    send_task,
)

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l4_step
from faults.tier1.harness.db import list_app_backend_pids
from faults.tier1.harness.invariants import ExitExpectation, FAIL_CLOSED_EXIT_CODES
from faults.tier1.harness.metrics import (
    WorkerMetricsClient,
    WorkerProbeResponse,
    parse_claim_passes,
    parse_recovery_pass_failures,
)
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
    L39BProbeStart,
    L39Observation,
    decide_l39_verdict,
    decide_l39b_verdict,
    l39b_main_pool_wait_s,
    l39b_probe_start_summary,
)
from faults.tier1.tests.conftest import FaultEnv

WORKFLOW_COUNT: Final = 8
NODES_PER_DIAMOND: Final = 4
STEP_SLEEP_MS: Final = 150
EXTRA_REAPER_INTERVALS: Final = 5
BACKEND_DROP_TIMEOUT_S: Final = 10.0
BACKEND_DROP_POLL_S: Final = 0.1
OUTAGE_SAMPLE_POLL_S: Final = 1.0
SUPERVISOR_POLL_S: Final = 0.25
MAX_SUPERVISOR_RESTARTS: Final = 2
WF_WAIT_MIN_S: Final = 90.0
WF_WAIT_MARGIN_S: Final = 45.0
WF_REAPER_CYCLES: Final = 4
REAPER_SETTLE_MARGIN_S: Final = 0.5
METRICS_READY_TIMEOUT_S: Final = 5.0
METRICS_READY_POLL_S: Final = 0.1

# L39B constants (pre-regain claim-gate probe past liveness_regain_bound_s).
L39B_TASK_COUNT: Final = 4
L39B_TASK_SLEEP_MS: Final = 500
L39B_OUTAGE_PAST_RB_MARGIN_S: Final = 3.0
L39B_OUTAGE_MIN_PAST_RB_S: Final = 1.0
L39B_PROBE_POLL_INTERVALS: Final = 4
L39B_PROBE_MARGIN_S: Final = 2.0
L39B_MIN_PROBE_POLL_INTERVALS: Final = 2
L39B_MIN_PROBE_MARGIN_S: Final = 1.0
L39B_PROBE_POLL_S: Final = 0.1
L39B_REGAIN_WAIT_S: Final = 20.0
L39B_REGAIN_POLL_S: Final = 0.1

LIVEZ_CLAIM_LOOP_MARKER: Final = 'live: the claim loop turns'
READYZ_LOCK_NOT_HELD_MARKER: Final = 'not ready: the claim gate of the worker is closed'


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


def _try_get_livez(client: WorkerMetricsClient) -> WorkerProbeResponse | None:
    try:
        return client.get_livez()
    except OSError:
        return None


def _try_get_readyz(client: WorkerMetricsClient) -> WorkerProbeResponse | None:
    try:
        return client.get_readyz()
    except OSError:
        return None


def _try_get_metrics_text(client: WorkerMetricsClient) -> str | None:
    try:
        return client.get_metrics_text()
    except (OSError, RuntimeError):
        return None


def _is_livez_claim_loop_ok(resp: WorkerProbeResponse | None) -> bool:
    return resp is not None and resp.status == 200 and LIVEZ_CLAIM_LOOP_MARKER in resp.body


def _is_readyz_ready(resp: WorkerProbeResponse | None) -> bool:
    return resp is not None and resp.status == 200 and resp.body.strip() == 'ready'


def _is_readyz_lock_not_held(resp: WorkerProbeResponse | None) -> bool:
    return resp is not None and resp.status == 503 and READYZ_LOCK_NOT_HELD_MARKER in resp.body


async def _supervise_worker_until_cancelled(
    env: FaultEnv,
    *,
    restart_exit_codes: list[int],
    max_restarts: int = MAX_SUPERVISOR_RESTARTS,
    poll_s: float = SUPERVISOR_POLL_S,
) -> None:
    """Record spontaneous worker exits and restart up to ``max_restarts`` times.

    Returns cleanly once ``len(restart_exit_codes) > max_restarts`` so callers can
    detect supervisor cap exhaustion without waiting for the workflow timeout.
    """
    while True:
        state = env.docker.inspect('worker')
        if not state.running:
            env.record_worker_exit(
                'worker',
                state,
                expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
            )
            restart_exit_codes.append(state.exit_code)
            if len(restart_exit_codes) <= max_restarts:
                env.docker.start('worker')
            else:
                return
        await asyncio.sleep(poll_s)


@pytest.mark.fault_row('L39')
@pytest.mark.asyncio(loop_scope='session')
async def test_l39_workflow_long_outage(fault_env: FaultEnv) -> None:
    from faults.tier1.tests.test_l04_db_restart_phase1_phase2 import build_l4_diamond_workflow

    started = time.monotonic()
    failure_limit = fault_env.timing.workflow_recovery_failure_limit
    check_interval_s = fault_env.timing.check_interval_s
    required_min_outage_s = (failure_limit + 1) * check_interval_s
    target_outage_s = (failure_limit + EXTRA_REAPER_INTERVALS) * check_interval_s
    metrics_client = WorkerMetricsClient(fault_env.worker_metrics_url)

    fault_label = (
        f'db.refuse on worker-pg and worker-session-pg for {target_outage_s:g}s '
        f'(>{failure_limit} reaper check intervals at '
        f'check_interval={check_interval_s:g}s) across {WORKFLOW_COUNT} diamond workflows'
    )
    invariant_label = (
        'Transient connection refusals never count toward workflow_recovery_failure_limit; '
        'no workflow ends WAKE_UP_CRASH_LIMIT_REACHED, at most one fail-closed worker self-stop '
        'occurs in the long outage, no fail-closed restart occurs after restore, and all workflows '
        'complete with exact outputs'
    )
    precondition_label = (
        f'workflow_recovery_failure_limit={failure_limit} (configured in profile '
        f'{fault_env.timing.name}); worker may self-stop once past self_stop_after during the '
        'outage and is restarted after restore; zero fail-closed restarts required after restore '
        '(wall-clock interval proof: gated reaper skips db.refuse intervals as Unavailable)'
    )

    # Start worker idle with reaper stopped so worker's reaper loop runs through worker-pg.
    await fault_env.start_worker_ready()
    pre_metrics_text = _try_get_metrics_text(metrics_client)
    pre_wf_recovery_failures = (
        parse_recovery_pass_failures(pre_metrics_text, step='workflow_recovery')
        if pre_metrics_text is not None
        else None
    )

    proxies_disabled_initial = False
    proxies_disabled_before_restore = False
    zero_backends_initial = False
    zero_backends_before_restore = False
    worker_running_at_outage_end = False
    worker_exit_code_at_outage_end: int | None = None
    worker_livez_ok_at_outage_end = False
    outage_end_wf_recovery_failures: int | None = None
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
            await asyncio.sleep(BACKEND_DROP_POLL_S)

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
            1 for d in start_details if d is not None and d.run.status == 'ACTIVE'
        )

        # Hold db.refuse strictly longer than workflow_recovery_failure_limit reaper intervals.
        t_outage_start = time.monotonic()
        outage_deadline = t_outage_start + target_outage_s
        while time.monotonic() < outage_deadline:
            remaining = outage_deadline - time.monotonic()
            if remaining > 0.0:
                await asyncio.sleep(min(OUTAGE_SAMPLE_POLL_S, remaining))

        elapsed_outage_s = round(time.monotonic() - t_outage_start, 2)
        proxies_disabled_before_restore = _proxies_disabled(fault_env)
        zero_backends_before_restore = _worker_backend_count(fault_env) == 0
        worker_state_at_outage_end = fault_env.docker.inspect('worker')
        worker_running_at_outage_end = worker_state_at_outage_end.running
        if not worker_state_at_outage_end.running:
            worker_exit_code_at_outage_end = worker_state_at_outage_end.exit_code
        worker_livez_ok_at_outage_end = _is_livez_claim_loop_ok(_try_get_livez(metrics_client))
        outage_metrics_text = _try_get_metrics_text(metrics_client)
        if outage_metrics_text is not None:
            outage_end_wf_recovery_failures = parse_recovery_pass_failures(
                outage_metrics_text,
                step='workflow_recovery',
            )

        end_details = await asyncio.gather(
            *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
        )
        running_workflows_at_outage_end = sum(
            1 for d in end_details if d is not None and d.run.status == 'ACTIVE'
        )
    finally:
        fault_env.toxiproxy.set_enabled('worker-session-pg', True)
        fault_env.toxiproxy.set_enabled('worker-pg', True)

    t_restored = time.monotonic()
    worker_at_restore = fault_env.docker.inspect('worker')
    if (
        not worker_at_restore.running
        and worker_at_restore.exit_code in FAIL_CLOSED_EXIT_CODES
    ):
        fault_env.record_worker_exit(
            'worker',
            worker_at_restore,
            expectation=ExitExpectation.FAIL_CLOSED,
        )
        fault_env.docker.start('worker')
    wait_bound_s = max(
        WF_WAIT_MIN_S,
        fault_env.timing.running_stale_s
        + fault_env.timing.check_interval_s * WF_REAPER_CYCLES
        + WF_WAIT_MARGIN_S,
    )
    worker_restart_exit_codes: list[int] = []
    supervisor_cap_exceeded = False
    wait_timed_out = False
    results: list[tuple[object, WorkflowRunDetail]] | None = None

    supervisor_task: asyncio.Task[None] | None = None
    wait_task: asyncio.Task[list[tuple[object, WorkflowRunDetail]]] | None = None

    async def _wait_all_workflows() -> list[tuple[object, WorkflowRunDetail]]:
        return list(
            await asyncio.gather(
                *(
                    wait_workflow_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
                    for _, handle in handles
                ),
            ),
        )

    try:
        supervisor_task = asyncio.create_task(
            _supervise_worker_until_cancelled(
                fault_env,
                restart_exit_codes=worker_restart_exit_codes,
            ),
        )
        wait_task = asyncio.create_task(_wait_all_workflows())
        done, _ = await asyncio.wait(
            {wait_task, supervisor_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if wait_task in done:
            try:
                results = wait_task.result()
            except TimeoutError:
                wait_timed_out = True
                supervisor_cap_exceeded = len(worker_restart_exit_codes) > MAX_SUPERVISOR_RESTARTS
        else:
            # Supervisor hit MAX_SUPERVISOR_RESTARTS and exited while workflows are still waiting.
            supervisor_cap_exceeded = True
            wait_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await wait_task
    finally:
        if wait_task is not None and not wait_task.done():
            wait_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await wait_task
        if supervisor_task is not None:
            supervisor_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await supervisor_task

    t_done = time.monotonic()
    worker_running_after = fault_env.docker.inspect('worker').running

    completed_workflows = 0
    output_mismatches: list[str] = []
    recovery_limit_reached_count = 0
    if results is not None:
        for (label, _), (read, wf_detail) in zip(handles, results, strict=True):
            if wf_detail.run.status == 'COMPLETED':
                completed_workflows += 1
            if wf_detail.run.quarantine_reason == 'WAKE_UP_CRASH_LIMIT_REACHED':
                recovery_limit_reached_count += 1
            expected = f'{label}:joined:{label}:B+{label}:C'
            if not (isinstance(read, Succeeded) and read.value == expected):
                output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')
    else:
        fallback_details = await asyncio.gather(
            *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
        )
        for (label, _), wf_detail in zip(handles, fallback_details, strict=True):
            if wf_detail is not None and wf_detail.run.status == 'COMPLETED':
                completed_workflows += 1
            else:
                status = wf_detail.run.status if wf_detail is not None else 'MISSING'
                output_mismatches.append(
                    f'{label}: incomplete status={status} '
                    f'(supervisor_cap_exceeded={supervisor_cap_exceeded}, '
                    f'wait_timed_out={wait_timed_out})',
                )
            if (
                wf_detail is not None
                and wf_detail.run.quarantine_reason == 'WAKE_UP_CRASH_LIMIT_REACHED'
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
            if td.task_row.error_code == 'WAKE_UP_CRASH_LIMIT_REACHED':
                recovery_limit_reached_count += 1

    wf_recovery_failures_delta: int | None = None
    if pre_wf_recovery_failures is not None and outage_end_wf_recovery_failures is not None:
        wf_recovery_failures_delta = outage_end_wf_recovery_failures - pre_wf_recovery_failures

    expected_total_tasks = WORKFLOW_COUNT * NODES_PER_DIAMOND
    zero_backends_proven = zero_backends_initial and zero_backends_before_restore
    obs = L39Observation(
        workflow_count=WORKFLOW_COUNT,
        expected_total_tasks=expected_total_tasks,
        observed_total_tasks=len(all_wf_task_ids),
        failure_limit_passes=failure_limit,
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
        supervisor_cap_exceeded=supervisor_cap_exceeded,
        worker_exit_code_at_outage_end=worker_exit_code_at_outage_end,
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
            f'(~{round(elapsed_outage_s / check_interval_s, 1)} intervals > '
            f'limit={failure_limit}, '
            f'tasks={len(all_wf_task_ids)}/{expected_total_tasks}, '
            f'limit_reached={recovery_limit_reached_count}, '
            f'worker_restarts={len(worker_restart_exit_codes)} '
            f'exits={worker_restart_exit_codes}, '
            f'cap_exceeded={supervisor_cap_exceeded}, '
            f'worker_up_during={worker_running_at_outage_end}, '
            f'worker_exit_during={worker_exit_code_at_outage_end}, '
            f'livez_during={worker_livez_ok_at_outage_end}, '
            f'worker_up_after={worker_running_after})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'check_interval_s': check_interval_s,
            'failure_limit_passes': failure_limit,
            'target_outage_s': target_outage_s,
            'required_min_outage_s': required_min_outage_s,
            'elapsed_outage_s': elapsed_outage_s,
            'estimated_reaper_intervals': round(elapsed_outage_s / check_interval_s, 1),
            'proxies_disabled_initial': proxies_disabled_initial,
            'proxies_disabled_before_restore': proxies_disabled_before_restore,
            'zero_backends_initial': zero_backends_initial,
            'zero_backends_before_restore': zero_backends_before_restore,
            'running_workflows_at_outage_start': running_workflows_at_outage_start,
            'running_workflows_at_outage_end': running_workflows_at_outage_end,
            'worker_running_at_outage_end': worker_running_at_outage_end,
            'worker_exit_code_at_outage_end': worker_exit_code_at_outage_end,
            'worker_livez_ok_at_outage_end': worker_livez_ok_at_outage_end,
            'workflow_recovery_pass_failures_delta': wf_recovery_failures_delta,
            'worker_restarted_count': len(worker_restart_exit_codes),
            'worker_restart_exit_codes': worker_restart_exit_codes,
            'supervisor_cap_exceeded': supervisor_cap_exceeded,
            'wait_timed_out': wait_timed_out,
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
    final_exit_expectation = (
        ExitExpectation.CLEAN_STOP
        if decision.verdict is Verdict.GREEN
        else ExitExpectation.CLEAN_OR_FAIL_CLOSED
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=workflow_ids,
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=final_exit_expectation,
    )


@pytest.mark.fault_row('L39B')
@pytest.mark.asyncio(loop_scope='session')
async def test_l39b_no_claim_before_liveness_regain(fault_env: FaultEnv) -> None:
    """No task is claimed between DB restore and liveness-lock regain after outage > RB."""
    started = time.monotonic()
    regain_bound_s = fault_env.timing.liveness_regain_bound_s
    main_pool_wait_s = l39b_main_pool_wait_s(fault_env.timing)
    notify_poll_interval_s = fault_env.timing.notify_poll_interval_ms / 1000.0
    required_min_outage_s = regain_bound_s + L39B_OUTAGE_MIN_PAST_RB_S
    target_outage_s = regain_bound_s + L39B_OUTAGE_PAST_RB_MARGIN_S
    target_probe_s = L39B_PROBE_POLL_INTERVALS * notify_poll_interval_s + L39B_PROBE_MARGIN_S
    required_min_probe_s = (
        L39B_MIN_PROBE_POLL_INTERVALS * notify_poll_interval_s + L39B_MIN_PROBE_MARGIN_S
    )
    metrics_client = WorkerMetricsClient(fault_env.worker_metrics_url)

    fault_label = (
        f'db.refuse for {target_outage_s:g}s (> regain_bound={regain_bound_s:g}s) on idle worker, '
        f'then worker-pg restored for {target_probe_s:g}s '
        f'({L39B_PROBE_POLL_INTERVALS}x notify_poll={notify_poll_interval_s:g}s + '
        f'{L39B_PROBE_MARGIN_S:g}s) while worker-session-pg stays down'
    )
    invariant_label = (
        'No task is claimed before the liveness lock is regained after an outage longer than '
        'regain_bound; zero fail-closed kills of newly claimed tasks; worker completes all tasks '
        'once the liveness session reconnects'
    )
    precondition_label = (
        f'liveness_regain_bound_s={regain_bound_s:g}s, '
        f'notify_poll_interval_s={notify_poll_interval_s:g}s; claim gate stays closed while the '
        'liveness lock is unconfirmed'
    )

    await fault_env.start_worker_ready()

    # Verify public metrics/probes are serving and already observed the startup healthcheck claim.
    pre_outage_claim_pass_observed = False
    pre_outage_claim_passes: dict[str, int] = {'claimed': 0, 'empty': 0, 'failed': 0}
    metrics_deadline = time.monotonic() + METRICS_READY_TIMEOUT_S
    while time.monotonic() < metrics_deadline:
        text = _try_get_metrics_text(metrics_client)
        if text is not None:
            pre_outage_claim_passes = parse_claim_passes(text)
            if pre_outage_claim_passes['claimed'] >= 1:
                pre_outage_claim_pass_observed = True
                break
        await asyncio.sleep(METRICS_READY_POLL_S)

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
    claim_loop_live_during_probe = False
    readyz_lock_not_held_during_probe = False
    probe_start_claim_passes_total: int | None = None
    probe_end_claim_passes_total: int | None = None
    probe_end_claimed_passes: int | None = None
    probe_claim_passes_delta = -1
    claimed_before_regain_ids: set[str] = set()
    worker_running_at_probe_end = False
    worker_probe_exit_code: int | None = None
    probe_start = L39BProbeStart.MAIN_POOL_NOT_SEEN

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
            await asyncio.sleep(BACKEND_DROP_POLL_S)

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
            sent = await send_task(
                fault_l4_step,
                wf_label=f'l39b_probe_{i}',
                step='A',
                sleep_ms=L39B_TASK_SLEEP_MS,
            )
            assert is_ok(sent), sent
            handles.append(sent.ok_value)
            task_ids.append(str(sent.ok_value.task_id))

        # Open ONLY worker-pg while keeping worker-session-pg disabled so the liveness lock
        # cannot be regained yet. Wait for worker-pg to reconnect before starting the timed
        # poll-derived probe window, while watching for illegal claims or early exits.
        fault_env.toxiproxy.set_enabled('worker-pg', True)
        worker_pg_enabled_during_probe = _proxy_enabled(fault_env, 'worker-pg')
        session_proxy_disabled_during_probe = not _proxy_enabled(fault_env, 'worker-session-pg')

        reconnect_deadline = time.monotonic() + main_pool_wait_s
        while time.monotonic() < reconnect_deadline:
            main_pids = list_app_backend_pids(
                fault_env.direct_db_url,
                application_name='fault_worker',
            )
            sess_pids = list_app_backend_pids(
                fault_env.direct_db_url,
                application_name='fault_worker_session',
            )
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

            if main_pids:
                worker_pg_reconnected_during_probe = True
                break
            await asyncio.sleep(L39B_PROBE_POLL_S)

        if worker_pg_reconnected_during_probe:
            probe_start = L39BProbeStart.STARTED
        elif worker_probe_exit_code is not None:
            probe_start = L39BProbeStart.WORKER_EXITED

        # Connected probe window: measure >= 4 * notify_poll_interval_s + 2s AFTER worker-pg
        # has reconnected so reconnect backoff cannot starve the claim cadence.
        if worker_pg_reconnected_during_probe and fault_env.docker.inspect('worker').running:
            start_livez_ok = _is_livez_claim_loop_ok(_try_get_livez(metrics_client))
            start_readyz_not_held = _is_readyz_lock_not_held(_try_get_readyz(metrics_client))
            start_metrics_text = _try_get_metrics_text(metrics_client)
            if start_metrics_text is not None:
                probe_start_claim_passes_total = sum(parse_claim_passes(start_metrics_text).values())

            t_probe_start = time.monotonic()
            probe_deadline = t_probe_start + target_probe_s
            while time.monotonic() < probe_deadline:
                sess_pids = list_app_backend_pids(
                    fault_env.direct_db_url,
                    application_name='fault_worker_session',
                )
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
            end_livez_ok = _is_livez_claim_loop_ok(_try_get_livez(metrics_client))
            end_readyz_not_held = _is_readyz_lock_not_held(_try_get_readyz(metrics_client))
            claim_loop_live_during_probe = start_livez_ok and end_livez_ok
            readyz_lock_not_held_during_probe = start_readyz_not_held and end_readyz_not_held

            end_metrics_text = _try_get_metrics_text(metrics_client)
            if end_metrics_text is not None:
                end_counts = parse_claim_passes(end_metrics_text)
                probe_end_claim_passes_total = sum(end_counts.values())
                probe_end_claimed_passes = end_counts['claimed']
                if probe_start_claim_passes_total is not None:
                    probe_claim_passes_delta = (
                        probe_end_claim_passes_total - probe_start_claim_passes_total
                    )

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
    post_restore_readyz_ok = False
    if worker_running_at_probe_end:
        regain_deadline = time.monotonic() + L39B_REGAIN_WAIT_S
        while time.monotonic() < regain_deadline:
            if list_app_backend_pids(
                fault_env.direct_db_url,
                application_name='fault_worker_session',
            ):
                liveness_regained_after_restore = True
            if _is_readyz_ready(_try_get_readyz(metrics_client)):
                post_restore_readyz_ok = True
            if liveness_regained_after_restore and post_restore_readyz_ok:
                break
            wstate = fault_env.docker.inspect('worker')
            if not wstate.running:
                fault_env.record_worker_exit(
                    'worker',
                    wstate,
                    expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
                break
            await asyncio.sleep(L39B_REGAIN_POLL_S)

    # If the worker exited, start the reaper solely to drain/recover orphaned tasks so shared
    # invariants INV-1..6 pass while L39B records its verdict.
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

    post_restore_claimed_passes: int | None = None
    post_restore_claim_pass_observed = False
    if worker_running_after:
        post_metrics_text = _try_get_metrics_text(metrics_client)
        if post_metrics_text is not None:
            post_restore_claimed_passes = parse_claim_passes(post_metrics_text)['claimed']
            if (
                probe_end_claimed_passes is not None
                and post_restore_claimed_passes > probe_end_claimed_passes
            ):
                post_restore_claim_pass_observed = True
        if not post_restore_readyz_ok:
            post_restore_readyz_ok = _is_readyz_ready(_try_get_readyz(metrics_client))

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
            if a.outcome == 'WORKER_FAILURE' or a.error_code == 'ATTEMPT_LOST_WITH_WORKER'
        )

    obs = L39BObservation(
        task_count=L39B_TASK_COUNT,
        regain_bound_s=regain_bound_s,
        notify_poll_interval_s=notify_poll_interval_s,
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
        required_min_probe_s=required_min_probe_s,
        pre_outage_claim_pass_observed=pre_outage_claim_pass_observed,
        claim_loop_live_during_probe=claim_loop_live_during_probe,
        readyz_lock_not_held_during_probe=readyz_lock_not_held_during_probe,
        probe_claim_passes_delta=probe_claim_passes_delta,
        tasks_claimed_before_regain=len(claimed_before_regain_ids),
        worker_running_at_probe_end=worker_running_at_probe_end,
        worker_probe_exit_code=worker_probe_exit_code,
        liveness_regained_after_restore=liveness_regained_after_restore,
        post_restore_readyz_ok=post_restore_readyz_ok,
        post_restore_claim_pass_observed=post_restore_claim_pass_observed,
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
            f'{l39b_probe_start_summary(probe_start, main_pool_wait_s=main_pool_wait_s, worker_exit_code=worker_probe_exit_code)}, '
            f'claimed_before_regain={len(claimed_before_regain_ids)}/{L39B_TASK_COUNT}, '
            f'probe_claim_delta={probe_claim_passes_delta}, '
            f'livez={claim_loop_live_during_probe}, '
            f'readyz_lock_not_held={readyz_lock_not_held_during_probe}, '
            f'worker_up_during_probe={worker_running_at_probe_end} '
            f'(exit={worker_probe_exit_code}), '
            f'liveness_regained={liveness_regained_after_restore}, '
            f'post_readyz={post_restore_readyz_ok}, '
            f'post_claim_observed={post_restore_claim_pass_observed}, '
            f'completed={completed_tasks}/{L39B_TASK_COUNT}, '
            f'crashed_attempts={worker_crashed_attempts}, max_attempts={max_attempts}, '
            f'outage_s={elapsed_outage_s} (rb={regain_bound_s:g}s), '
            f'probe_s={probe_elapsed_s} (poll={notify_poll_interval_s:g}s)'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'verdict_reason': decision.reason,
            'regain_bound_s': regain_bound_s,
            'notify_poll_interval_s': notify_poll_interval_s,
            'probe_start': probe_start.value,
            'main_pool_wait_s': main_pool_wait_s,
            'elapsed_outage_s': elapsed_outage_s,
            'required_min_outage_s': required_min_outage_s,
            'target_probe_s': target_probe_s,
            'required_min_probe_s': required_min_probe_s,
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
            'pre_outage_claim_passes': pre_outage_claim_passes,
            'pre_outage_claim_pass_observed': pre_outage_claim_pass_observed,
            'claim_loop_live_during_probe': claim_loop_live_during_probe,
            'readyz_lock_not_held_during_probe': readyz_lock_not_held_during_probe,
            'probe_start_claim_passes_total': probe_start_claim_passes_total,
            'probe_end_claim_passes_total': probe_end_claim_passes_total,
            'probe_claim_passes_delta': probe_claim_passes_delta,
            'probe_end_claimed_passes': probe_end_claimed_passes,
            'post_restore_claimed_passes': post_restore_claimed_passes,
            'post_restore_claim_pass_observed': post_restore_claim_pass_observed,
            'post_restore_readyz_ok': post_restore_readyz_ok,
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
