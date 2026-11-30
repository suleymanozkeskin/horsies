"""Tier 1 Row L10: Poison task (``os._exit(1)``) with ``max_retries=20``.

Verifies that a task whose body kills its child process on every attempt ends
``FAILED`` (``WORKER_CRASHED``) after exactly 21 dense attempts (``1..=21``),
and that the worker parent stays alive and healthy enough to run a follow-up
healthcheck task immediately afterward.
"""

from __future__ import annotations

import time

import pytest

from horsies import is_ok

from faults.tier1.app.instance import fault_l10_poison
from faults.tier1.harness.db import wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv


@pytest.mark.fault_row('L10')
@pytest.mark.asyncio(loop_scope='session')
async def test_l10_poison_task(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id('l10')
    await fault_env.start_worker_ready()

    sent = await fault_l10_poison.send_async(run_id=run_id)
    assert is_ok(sent), sent
    poison_id = str(sent.ok_value.task_id)

    [row] = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        [poison_id],
        timeout_s=180.0,
    )
    worker_state = fault_env.docker.inspect('worker')
    marker_rows = fault_env.read_jsonl(run_id, 'poison_attempts.jsonl')

    # Verify the same worker stays alive and serves subsequent tasks.
    followup_id = await fault_env.wait_healthcheck(timeout_s=20.0)

    attempt_nums = [int(a['attempt']) for a in row.attempts]
    ok = (
        row.status == 'FAILED'
        and row.error_code == 'WORKER_CRASHED'
        and attempt_nums == list(range(1, 22))
        and worker_state.running
    )
    verdict: Verdict = 'GREEN' if ok else 'RED'

    summary = (
        f'status={row.status} ({row.error_code}), attempts={len(attempt_nums)} '
        f'(dense 1..21={attempt_nums == list(range(1, 22))}), '
        f'body_runs={len(marker_rows)}, worker_alive={worker_state.running}, '
        f'followup_healthcheck=OK'
    )
    record = RowRecord(
        row='L10',
        fault='Poison task calling os._exit(1) with max_retries=20',
        invariant='Ends FAILED (WORKER_CRASHED) after 21 dense attempts; worker survives and runs follow-up task',
        clients='Python',
        precondition='ISOLATED execution mode with retry_for=[OperationalCode.WORKER_CRASHED]',
        verdict=verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'poison_task_id': poison_id,
            'followup_task_id': followup_id,
            'status': row.status,
            'error_code': row.error_code,
            'attempt_count': len(attempt_nums),
            'marker_body_runs': len(marker_rows),
            'worker_running': worker_state.running,
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=[poison_id, followup_id])
