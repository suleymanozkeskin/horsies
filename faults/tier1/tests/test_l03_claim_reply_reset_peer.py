"""Tier 1 Row L3: DB connection drop (``reset_peer``) during claim reply.

Injects probabilistic downstream ``reset_peer`` on ``worker-pg`` while bursting
20 tasks so ``horsies_claim`` commits on PostgreSQL but replies are severed
before reaching the worker (creating orphaned ``CLAIMED`` rows). Verifies the
lease/reaper reclaims every orphaned claim and all 20 tasks complete once.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from horsies import is_ok

from faults.tier1.app.instance import fault_echo
from faults.tier1.harness.db import fetch_live_tasks, wait_for_tasks_terminal
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

TASK_COUNT = 20


@pytest.mark.fault_row('L3')
@pytest.mark.asyncio(loop_scope='session')
async def test_l03_claim_reply_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    fault_env.toxiproxy.add_reset_peer(
        'worker-pg',
        timeout_ms=0,
        stream='downstream',
        name='l3_claim_rst',
        toxicity=0.45,
    )

    task_ids: list[str] = []
    for i in range(TASK_COUNT):
        sent = await fault_echo.send_async(label=f'l3_item_{i}')
        assert is_ok(sent), sent
        task_ids.append(str(sent.ok_value.task_id))

    # Let the worker attempt claims under downstream RSTs and observe CLAIMED rows.
    max_claimed_observed = 0
    burst_deadline = time.monotonic() + 4.0
    while time.monotonic() < burst_deadline:
        live = fetch_live_tasks(fault_env.direct_db_url, task_ids=task_ids)
        claimed = sum(1 for r in live if r['status'] == 'CLAIMED')
        max_claimed_observed = max(max_claimed_observed, claimed)
        await asyncio.sleep(0.2)

    t_clear = time.monotonic()
    fault_env.toxiproxy.clear_toxics('worker-pg')

    # Ensure worker is still alive (if RSTs did not crash it, it continues; if it
    # somehow exited, record that in metrics rather than hiding it).
    worker_state = fault_env.docker.inspect('worker')

    wait_bound_s = max(
        60.0,
        fault_env.timing.effective_claim_lease_s
        + fault_env.timing.max_claim_renew_age_s
        + fault_env.timing.claimed_stale_s
        + 30.0,
    )
    rows = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        task_ids,
        timeout_s=wait_bound_s,
    )
    t_done = time.monotonic()

    completed = sum(1 for r in rows if r.status == 'COMPLETED')
    failed = [r for r in rows if r.status != 'COMPLETED']
    worker_logs = fault_env.docker.logs('worker', tail=250)
    claim_pass_unknown_logged = 'statement `claim_pass` has an unknown outcome' in worker_logs
    start_attempt_unknown_logged = (
        'statement `start_attempt` has an unknown outcome' in worker_logs
    )
    failed_details = [
        {
            'task_id': r.task_id,
            'status': r.status,
            'error_code': r.error_code,
            'terminalization_kind': r.terminalization_kind,
            'attempts': len(r.attempts),
        }
        for r in failed
    ]
    verdict: Verdict = 'GREEN' if (completed == TASK_COUNT and worker_state.running) else 'RED'

    fail_note = ''
    if failed:
        fail_note = (
            f', start_attempt_unknown_logged={start_attempt_unknown_logged} '
            '(outcome.rs:1277-1282 leaves post-commit start_attempt RST to stale-running recovery)'
        )

    record = RowRecord(
        row='L3',
        fault='Downstream reset_peer (toxicity=0.45) during 20-task claim burst',
        invariant='Orphaned CLAIMED rows reclaimed within lease+renew bound; all tasks complete once',
        clients='Python',
        precondition='claim_lease_ms and stale claim recovery enabled',
        verdict=verdict,
        calibrated=False,
        summary=(
            f'{completed}/{TASK_COUNT} COMPLETED in {round(t_done - t_clear, 2)}s after toxic clear '
            f'(max_claimed_observed={max_claimed_observed}, claim_pass_unknown={claim_pass_unknown_logged}, '
            f'failed={len(failed)}{fail_note}, worker_running={worker_state.running})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_count': TASK_COUNT,
            'completed': completed,
            'failed': len(failed),
            'failed_details': failed_details,
            'claim_pass_unknown_logged': claim_pass_unknown_logged,
            'start_attempt_unknown_logged': start_attempt_unknown_logged,
            'max_claimed_observed': max_claimed_observed,
            'drain_after_clear_s': round(t_done - t_clear, 2),
            'worker_running': worker_state.running,
            'worker_exit_code': worker_state.exit_code,
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=task_ids)
