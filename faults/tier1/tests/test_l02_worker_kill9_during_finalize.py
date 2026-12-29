"""Fault Row L2: Worker SIGKILL during finalize (after external write, before commit).

Holds the worker's finalize write in flight using a Toxiproxy ``latency`` toxic,
waits for the task body to commit external state and return, verifies via public
``perennial.monitoring.get_task_detail`` that the task is still ``RUNNING``, then
sends ``SIGKILL`` to the ``worker`` container (asserting exit code 137) and
drops buffered proxy traffic before clearing the toxic. Exercises both:

- Non-retryable task (``max_retries=0``): verifies ``reaper`` transitions the
  orphaned task to ``FAILED`` (``WORKER_CRASHED``) and records recovery latency.
- Retryable task (``retry_for=[OperationalCode.WORKER_CRASHED]``): verifies
  ``reaper`` reruns attempt 2 to ``COMPLETED`` while the fenced external table
  accepts only one commit across attempts.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Final

import pytest

from faults.tier1.harness.compat_api import (
    AttemptFinalizingMarkedInfo,
    AttemptPhasesCapturedInfo,
    is_ok,
    send_task,
)

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l2_finalize_once, fault_l2_finalize_retryable
from faults.tier1.harness.db import (
    fetch_external_write_summary,
    fetch_live_finalizing_at_set,
)
from faults.tier1.harness.public_api import read_task_detail, wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L2Observation, decide_l02_verdict
from faults.tier1.tests.conftest import FaultEnv

HOLD_TIMEOUT_MIN_S: Final = 35.0
HOLD_TIMEOUT_MARGIN_S: Final = 25.0
FINALIZE_LATENCY_MS: Final = 5_000
MARKER_READY_TIMEOUT_S: Final = 30.0
MARKER_RETURNING_TIMEOUT_S: Final = 20.0
POST_RETURNING_HOLD_S: Final = 0.35
KILL_EXIT_TIMEOUT_S: Final = 15.0
RECOVERY_WAIT_MIN_S: Final = 95.0
RECOVERY_WAIT_MARGIN_S: Final = 30.0


async def _run_kill9_case(
    env: FaultEnv,
    *,
    case_id: str,
    retryable: bool,
) -> dict[str, Any]:
    env.clear_fault_injected()
    run_id = env.new_run_id(f'l2_{case_id}')
    await env.start_worker_ready()

    hold_timeout_s = max(
        HOLD_TIMEOUT_MIN_S,
        env.timing.worker_state_snapshot_interval_ms / 1000.0 + HOLD_TIMEOUT_MARGIN_S,
    )
    task_fn = fault_l2_finalize_retryable if retryable else fault_l2_finalize_once
    sent = await send_task(task_fn, 
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=hold_timeout_s,
    )
    assert is_ok(sent), sent
    handle = sent.ok_value
    task_id = str(handle.task_id)

    env.wait_marker(run_id, f'{case_id}_attempt_1_ready.json', timeout_s=MARKER_READY_TIMEOUT_S)
    await env.start_reaper_ready()

    # Delay finalize traffic from worker -> Postgres so SIGKILL hits before commit.
    env.toxiproxy.add_latency(
        'worker-pg',
        latency_ms=FINALIZE_LATENCY_MS,
        stream='upstream',
        name=f'l2_latency_{case_id}',
    )
    env.write_gate(run_id, f'{case_id}_go_1')
    env.wait_marker(
        run_id,
        f'{case_id}_attempt_1_returning.json',
        timeout_s=MARKER_RETURNING_TIMEOUT_S,
    )
    returning_seen = True
    await asyncio.sleep(POST_RETURNING_HOLD_S)

    # Confirm via public monitoring that the task is still RUNNING right before SIGKILL.
    live_detail = await read_task_detail(instance.app, handle.task_id)
    live_status_at_kill = live_detail.task_row.status if live_detail is not None else None
    finalizing_at_set_at_kill = fetch_live_finalizing_at_set(env.direct_db_url, task_id=task_id)
    hit_before_commit = live_status_at_kill == 'RUNNING'

    t_kill = time.monotonic()
    exit_state = env.kill_service('worker', signal_name='SIGKILL', timeout_s=KILL_EXIT_TIMEOUT_S)
    env.mark_fault_injected(f'L2 {case_id} SIGKILL during finalize')

    # Toggle proxy down briefly while clearing toxics so any delayed upstream
    # bytes buffered in Toxiproxy from the dead worker are dropped, not flushed.
    env.toxiproxy.set_enabled('worker-pg', False)
    env.toxiproxy.clear_toxics('worker-pg')
    env.toxiproxy.set_enabled('worker-pg', True)

    wait_bound_s = max(
        RECOVERY_WAIT_MIN_S,
        env.timing.running_stale_s + env.timing.finalizing_stale_s + RECOVERY_WAIT_MARGIN_S,
    )
    _, detail = await wait_task_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
    t_recovered = time.monotonic()
    ext = fetch_external_write_summary(env.direct_db_url, task_id)

    attempt1_finalizing_marked = False
    if detail.attempts:
        phases = detail.attempts[0].phases
        if isinstance(phases, AttemptPhasesCapturedInfo):
            attempt1_finalizing_marked = isinstance(phases.finalizing, AttemptFinalizingMarkedInfo)

    return {
        'case_id': case_id,
        'retryable': retryable,
        'task_id': task_id,
        'returning_seen': returning_seen,
        'hit_before_commit': hit_before_commit,
        'live_status_at_kill': live_status_at_kill,
        'finalizing_at_set_at_kill': finalizing_at_set_at_kill,
        'attempt1_finalizing_marked': attempt1_finalizing_marked,
        'kill_exit_code': exit_state.exit_code,
        'status': detail.task_row.status,
        'error_code': detail.task_row.error_code,
        'attempts': [a.attempt for a in detail.attempts],
        'recovery_s': round(t_recovered - t_kill, 2),
        'fenced_commits': len(ext['committed']),
        'fenced_refusals': len(ext['refusals']),
        'unfenced_writes': len(ext['unfenced']),
    }


@pytest.mark.fault_row('L2')
@pytest.mark.asyncio(loop_scope='session')
async def test_l02_worker_kill9_during_finalize(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    once_res = await _run_kill9_case(fault_env, case_id='once', retryable=False)
    retry_res = await _run_kill9_case(fault_env, case_id='retryable', retryable=True)

    decision = decide_l02_verdict(
        L2Observation(
            once_hit_before_commit=bool(once_res['hit_before_commit']),
            retry_hit_before_commit=bool(retry_res['hit_before_commit']),
            once_kill_exit_code=int(once_res['kill_exit_code']),
            retry_kill_exit_code=int(retry_res['kill_exit_code']),
            once_status=str(once_res['status']),
            once_error_code=once_res['error_code'],
            retry_status=str(retry_res['status']),
            retry_attempts=tuple(retry_res['attempts']),
            retry_fenced_commits=int(retry_res['fenced_commits']),
            once_returning_seen=bool(once_res['returning_seen']),
            retry_returning_seen=bool(retry_res['returning_seen']),
        ),
    )

    summary = (
        f"once: status={once_res['status']} ({once_res['error_code']}) in {once_res['recovery_s']}s "
        f"(pre_commit={once_res['hit_before_commit']}, finalizing_at={once_res['finalizing_at_set_at_kill']}, "
        f"exit={once_res['kill_exit_code']}, fenced={once_res['fenced_commits']}, unfenced={once_res['unfenced_writes']}); "
        f"retryable: status={retry_res['status']} attempts={retry_res['attempts']} in "
        f"{retry_res['recovery_s']}s (pre_commit={retry_res['hit_before_commit']}, "
        f"finalizing_at={retry_res['finalizing_at_set_at_kill']}, exit={retry_res['kill_exit_code']}, "
        f"fenced={retry_res['fenced_commits']}, unfenced={retry_res['unfenced_writes']})"
    )
    record = RowRecord(
        row='L2',
        fault='Worker SIGKILL during finalize after external write',
        invariant='Reaper recovers crashed finalize cleanly; fenced external table commits <= 1x',
        clients='Python',
        precondition='At-least-once delivery; external writes must be fenced/idempotent',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={'once': once_res, 'retryable': retry_res},
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[once_res['task_id'], retry_res['task_id']],
    )
