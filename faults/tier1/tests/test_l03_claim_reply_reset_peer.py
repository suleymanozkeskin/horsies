"""Tier 1 Row L3: DB connection drop (``reset_peer``) during claim reply.

Injects downstream ``reset_peer`` (``toxicity=1.0``) on ``worker-pg`` while
bursting 20 tasks so ``claim_pass`` commits on PostgreSQL and its reply socket
is severed before reaching the worker (creating genuine orphaned ``CLAIMED``
rows). Clears the toxic as soon as ``claim_pass`` unknown-outcome + orphaned
``CLAIMED`` rows are observed, then verifies:
- Both ``statement `claim_pass` has an unknown outcome`` AND
  ``reaper requeued stale CLAIMED tasks`` (``core/src/worker/recovery.rs:1275``)
  occurred (otherwise ``INCONCLUSIVE``).
- Every orphaned claim is reclaimed within lease+renew bound and all 20 tasks
  complete once with the worker staying healthy.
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
RESET_PEER_TOXICITY = 1.0
BURST_WINDOW_S = 4.0
BURST_POLL_S = 0.15
WAIT_MIN_S = 60.0
WAIT_MARGIN_S = 30.0


@pytest.mark.fault_row('L3')
@pytest.mark.asyncio(loop_scope='session')
async def test_l03_claim_reply_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    t_since = int(time.time()) - 1
    fault_env.mark_fault_injected('L3 reset_peer during 20-task claim burst')
    fault_env.toxiproxy.add_reset_peer(
        'worker-pg',
        timeout_ms=0,
        stream='downstream',
        name='l3_claim_rst',
        toxicity=RESET_PEER_TOXICITY,
    )

    task_ids: list[str] = []
    max_claimed_observed = 0
    try:
        for i in range(TASK_COUNT):
            sent = await fault_echo.send_async(label=f'l3_item_{i}')
            assert is_ok(sent), sent
            task_ids.append(str(sent.ok_value.task_id))

        # Wait until claim_pass hits downstream RST and leaves orphaned CLAIMED rows.
        burst_deadline = time.monotonic() + BURST_WINDOW_S
        while time.monotonic() < burst_deadline:
            live = fetch_live_tasks(fault_env.direct_db_url, task_ids=task_ids)
            claimed = sum(1 for r in live if r['status'] == 'CLAIMED')
            max_claimed_observed = max(max_claimed_observed, claimed)
            logs_so_far = fault_env.docker.logs('worker', since=t_since, tail='all')
            if (
                'statement `claim_pass` has an unknown outcome' in logs_so_far
                and max_claimed_observed > 0
            ):
                break
            await asyncio.sleep(BURST_POLL_S)
    finally:
        t_clear = time.monotonic()
        fault_env.toxiproxy.clear_toxics('worker-pg')

    worker_state = fault_env.docker.inspect('worker')

    wait_bound_s = max(
        WAIT_MIN_S,
        fault_env.timing.effective_claim_lease_s
        + fault_env.timing.max_claim_renew_age_s
        + fault_env.timing.claimed_stale_s
        + WAIT_MARGIN_S,
    )
    rows = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        task_ids,
        timeout_s=wait_bound_s,
    )
    t_done = time.monotonic()

    completed = sum(1 for r in rows if r.status == 'COMPLETED')
    failed = [r for r in rows if r.status != 'COMPLETED']
    worker_logs = fault_env.docker.logs('worker', since=t_since, tail='all')
    claim_pass_unknown_logged = 'statement `claim_pass` has an unknown outcome' in worker_logs
    stale_claimed_requeued_logged = 'reaper requeued stale CLAIMED tasks' in worker_logs
    start_attempt_unknown_logged = (
        'statement `start_attempt` has an unknown outcome' in worker_logs
    )
    claim_fault_proven = (
        claim_pass_unknown_logged
        and stale_claimed_requeued_logged
        and max_claimed_observed > 0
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

    if completed != TASK_COUNT or not worker_state.running:
        verdict: Verdict = 'RED'
    elif not claim_fault_proven:
        verdict = 'INCONCLUSIVE'
    else:
        verdict = 'GREEN'

    fail_note = ''
    if failed:
        fail_note = (
            f', start_attempt_unknown_logged={start_attempt_unknown_logged} '
            '(outcome.rs:1277-1282 leaves post-commit start_attempt RST to stale-running recovery)'
        )

    record = RowRecord(
        row='L3',
        fault=f'Downstream reset_peer (toxicity={RESET_PEER_TOXICITY}) on claim_pass reply during {TASK_COUNT}-task burst',
        invariant='Orphaned CLAIMED rows reclaimed within lease+renew bound; all tasks complete once',
        clients='Python',
        precondition='claim_lease_ms and stale claim recovery enabled',
        verdict=verdict,
        calibrated=False,
        summary=(
            f'{completed}/{TASK_COUNT} COMPLETED in {round(t_done - t_clear, 2)}s after toxic clear '
            f'(claim_pass_unknown={claim_pass_unknown_logged}, '
            f'requeued_stale_claimed={stale_claimed_requeued_logged}, '
            f'max_claimed_observed={max_claimed_observed}, failed={len(failed)}{fail_note}, '
            f'worker_running={worker_state.running})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_count': TASK_COUNT,
            'completed': completed,
            'failed': len(failed),
            'failed_details': failed_details,
            'claim_fault_proven': claim_fault_proven,
            'claim_pass_unknown_logged': claim_pass_unknown_logged,
            'stale_claimed_requeued_logged': stale_claimed_requeued_logged,
            'start_attempt_unknown_logged': start_attempt_unknown_logged,
            'max_claimed_observed': max_claimed_observed,
            'drain_after_clear_s': round(t_done - t_clear, 2),
            'worker_running': worker_state.running,
            'worker_exit_code': worker_state.exit_code,
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=task_ids)
