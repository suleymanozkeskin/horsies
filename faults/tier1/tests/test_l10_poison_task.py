"""Fault Row L10: Poison task (``os._exit(1)``) with ``max_retries=20``.

Verifies that a task whose body kills its child process on every attempt ends
``FAILED`` (``ATTEMPT_CRASHED_ITS_CHILD_PROCESS``) after exactly 21 dense attempts
(``1..=21``), and that the worker parent stays alive and healthy enough to run a
follow-up healthcheck task immediately afterward.
"""

from __future__ import annotations

import time
from typing import Final

import pytest

from faults.tier1.harness.compat_api import is_ok, send_task

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_l10_poison
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import wait_task_handle_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import L10Observation, decide_l10_verdict
from faults.tier1.tests.conftest import FaultEnv

EXPECTED_ATTEMPTS: Final = 21
POISON_TERMINAL_TIMEOUT_S: Final = 180.0
FOLLOWUP_HEALTHCHECK_TIMEOUT_S: Final = 20.0


@pytest.mark.fault_row('L10')
@pytest.mark.asyncio(loop_scope='session')
async def test_l10_poison_task(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l10')
    await fault_env.start_worker_ready()

    sent = await send_task(fault_l10_poison, run_id=run_id)
    assert is_ok(sent), sent
    handle = sent.ok_value
    poison_id = str(handle.task_id)
    fault_env.mark_fault_injected('L10 poison task calling os._exit(1) x21')

    _, detail = await wait_task_handle_detail(
        instance.app,
        handle,
        timeout_s=POISON_TERMINAL_TIMEOUT_S,
    )
    worker_state = fault_env.docker.inspect('worker')
    marker_rows = fault_env.read_jsonl(run_id, 'poison_attempts.jsonl')

    # Verify the same worker stays alive and serves subsequent tasks.
    followup_id = await fault_env.wait_healthcheck(timeout_s=FOLLOWUP_HEALTHCHECK_TIMEOUT_S)

    attempt_nums = [a.attempt for a in detail.attempts]
    decision = decide_l10_verdict(
        L10Observation(
            expected_attempts=EXPECTED_ATTEMPTS,
            marker_body_runs=len(marker_rows),
            status=detail.task_row.status,
            error_code=detail.task_row.error_code,
            attempts=tuple(attempt_nums),
            worker_running=worker_state.running,
            followup_succeeded=bool(followup_id),
        ),
    )

    summary = (
        f'status={detail.task_row.status} ({detail.task_row.error_code}), '
        f'attempts={len(attempt_nums)} '
        f'(dense 1..{EXPECTED_ATTEMPTS}={attempt_nums == list(range(1, EXPECTED_ATTEMPTS + 1))}), '
        f'body_runs={len(marker_rows)}, worker_alive={worker_state.running}, '
        f'followup_healthcheck=OK'
    )
    record = RowRecord(
        row='L10',
        fault='Poison task calling os._exit(1) with max_retries=20',
        invariant=f'Ends FAILED (ATTEMPT_CRASHED_ITS_CHILD_PROCESS) after {EXPECTED_ATTEMPTS} dense attempts; worker survives and runs follow-up task',
        clients='Python',
        precondition='ISOLATED execution mode with Retry.on=(BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,)',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'poison_task_id': poison_id,
            'followup_task_id': followup_id,
            'status': detail.task_row.status,
            'error_code': detail.task_row.error_code,
            'attempt_count': len(attempt_nums),
            'marker_body_runs': len(marker_rows),
            'worker_running': worker_state.running,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[poison_id, followup_id],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
