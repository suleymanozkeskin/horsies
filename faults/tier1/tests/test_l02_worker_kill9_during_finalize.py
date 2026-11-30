"""Tier 1 Row L2: Worker SIGKILL during finalize (after external write, before commit).

Holds the worker's finalize write in flight using a Toxiproxy ``latency`` toxic,
waits for the task body to commit external state and return, then sends
``SIGKILL`` to the ``worker`` container. Exercises both:

- Non-retryable task (``max_retries=0``): verifies ``reaper`` transitions the
  orphaned task to ``FAILED`` (``WORKER_CRASHED``) and records recovery latency.
- Retryable task (``retry_for=[OperationalCode.WORKER_CRASHED]``): verifies
  ``reaper`` reruns attempt 2 to ``COMPLETED`` while the fenced external table
  accepts only one commit across attempts.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from horsies import is_ok

from faults.tier1.app.instance import fault_l2_finalize_once, fault_l2_finalize_retryable
from faults.tier1.harness.db import fetch_external_write_summary, wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv


async def _run_kill9_case(
    env: FaultEnv,
    *,
    case_id: str,
    retryable: bool,
) -> dict[str, Any]:
    run_id = env.new_run_id(f'l2_{case_id}')
    await env.start_worker_ready()

    task_fn = fault_l2_finalize_retryable if retryable else fault_l2_finalize_once
    sent = await task_fn.send_async(
        run_id=run_id,
        case_id=case_id,
        hold_timeout_s=25.0,
    )
    assert is_ok(sent), sent
    task_id = str(sent.ok_value.task_id)

    env.wait_marker(run_id, f'{case_id}_attempt_1_ready.json', timeout_s=30.0)
    env.start_reaper_ready()

    # Delay finalize traffic from worker -> Postgres so SIGKILL hits mid-finalize.
    env.toxiproxy.add_latency(
        'worker-pg',
        latency_ms=5_000,
        stream='upstream',
        name=f'l2_latency_{case_id}',
    )
    env.write_gate(run_id, f'{case_id}_go_1')
    env.wait_marker(run_id, f'{case_id}_attempt_1_returning.json', timeout_s=20.0)
    await asyncio.sleep(0.35)

    t_kill = time.monotonic()
    env.docker.kill('worker', signal_name='SIGKILL')
    exit_state = env.docker.wait_exit('worker', timeout_s=15.0)
    env.toxiproxy.clear_toxics('worker-pg')

    wait_bound_s = max(
        95.0,
        env.timing.running_stale_s + env.timing.finalizing_stale_s + 30.0,
    )
    [row] = wait_for_tasks_terminal(
        env.direct_db_url,
        [task_id],
        timeout_s=wait_bound_s,
    )
    t_recovered = time.monotonic()
    ext = fetch_external_write_summary(env.direct_db_url, task_id)

    return {
        'case_id': case_id,
        'retryable': retryable,
        'task_id': task_id,
        'kill_exit_code': exit_state.exit_code if exit_state else None,
        'status': row.status,
        'terminalization_kind': row.terminalization_kind,
        'error_code': row.error_code,
        'attempts': [a['attempt'] for a in row.attempts],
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

    # Non-retryable ends WORKER_CRASHED (result lost after external write = documented
    # at-least-once limit); retryable recovers on attempt 2 with 1 fenced commit.
    once_expected = once_res['status'] == 'FAILED' and once_res['error_code'] == 'WORKER_CRASHED'
    retry_expected = (
        retry_res['status'] == 'COMPLETED'
        and retry_res['attempts'] == [1, 2]
        and retry_res['fenced_commits'] == 1
    )

    if once_expected and retry_expected:
        verdict: Verdict = 'AMBER'
    else:
        verdict = 'RED'

    summary = (
        f"once: status={once_res['status']} ({once_res['error_code']}) in {once_res['recovery_s']}s "
        f"(fenced={once_res['fenced_commits']}, unfenced={once_res['unfenced_writes']}); "
        f"retryable: status={retry_res['status']} attempts={retry_res['attempts']} in "
        f"{retry_res['recovery_s']}s (fenced={retry_res['fenced_commits']}, "
        f"unfenced={retry_res['unfenced_writes']})"
    )
    record = RowRecord(
        row='L2',
        fault='Worker SIGKILL during finalize after external write',
        invariant='Reaper recovers crashed finalize cleanly; fenced external table commits <= 1x',
        clients='Python',
        precondition='At-least-once delivery; external writes must be fenced/idempotent',
        verdict=verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={'once': once_res, 'retryable': retry_res},
    )
    fault_env.verify_and_record(
        record,
        expected_task_ids=[once_res['task_id'], retry_res['task_id']],
    )
