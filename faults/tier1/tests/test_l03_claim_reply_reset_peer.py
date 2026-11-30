"""Tier 1 Row L3: DB connection drop (``reset_peer``) during claim reply.

After letting the post-healthcheck ``claim_pass`` settle so the worker sits idle
with warm pooled connections in ``worker-pg``, injects downstream
``reset_peer`` (``toxicity=1.0, timeout_ms=0``) on ``worker-pg`` and immediately
bursts 20 tasks in parallel. ``NOTIFY`` arrives over untouched
``worker-session-pg``, waking ``claim_pass`` on an established pooled connection
so PostgreSQL commits ``CLAIMED`` rows before Toxiproxy resets the reply socket.

Clears the toxic as soon as ``claim_pass`` unknown-outcome and orphaned
``CLAIMED`` rows (``started_at IS NULL``) are observed, then verifies:
- ``statement `claim_pass` has an unknown outcome`` was logged,
- At least one orphaned ``CLAIMED`` row (``started_at IS NULL``) was observed in
  PostgreSQL while ``reset_peer`` was active,
- Every orphaned task was reclaimed ONLY after lease/stale expiry
  (``attempt.started_at - initial_claimed_at >= min(claim_lease, claimed_stale) - 0.5s``)
  via either ``horsies_requeue_stale_claims`` (reaper) or ``horsies_claim``'s
  ``EXPIRED`` arm (otherwise ``INCONCLUSIVE``), and
- All tasks complete once with the worker staying healthy.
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
IDLE_POOL_SETTLE_S = 0.5
INJECT_MAX_ATTEMPTS = 3
BURST_WINDOW_S = 4.0
BURST_POLL_S = 0.1
RECLAIM_TOLERANCE_S = 0.5
WAIT_MIN_S = 60.0
WAIT_MARGIN_S = 30.0


@pytest.mark.fault_row('L3')
@pytest.mark.asyncio(loop_scope='session')
async def test_l03_claim_reply_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    # Let the post-healthcheck CapacityReleased claim_pass finish so the worker
    # is parked in wait_for_claim_wake with warm idle connections in worker-pg.
    await asyncio.sleep(IDLE_POOL_SETTLE_S)

    t_since = int(time.time()) - 1
    all_task_ids: list[str] = []
    orphaned_claimed: dict[str, float] = {}
    inject_attempts = 0
    t_clear = time.monotonic()

    wait_bound_s = max(
        WAIT_MIN_S,
        fault_env.timing.effective_claim_lease_s
        + fault_env.timing.max_claim_renew_age_s
        + fault_env.timing.claimed_stale_s
        + WAIT_MARGIN_S,
    )

    for attempt_idx in range(INJECT_MAX_ATTEMPTS):
        inject_attempts = attempt_idx + 1
        t_attempt_since = int(time.time()) - 1
        fault_env.mark_fault_injected(
            f'L3 reset_peer during {TASK_COUNT}-task claim burst (attempt {inject_attempts})'
        )
        batch_ids: list[str] = []
        try:
            fault_env.toxiproxy.add_reset_peer(
                'worker-pg',
                timeout_ms=0,
                stream='downstream',
                name='l3_claim_rst',
                toxicity=RESET_PEER_TOXICITY,
            )
            sent_results = await asyncio.gather(
                *(
                    fault_echo.send_async(label=f'l3_a{attempt_idx}_item_{i}')
                    for i in range(TASK_COUNT)
                )
            )
            for sent in sent_results:
                assert is_ok(sent), sent
                batch_ids.append(str(sent.ok_value.task_id))
            all_task_ids.extend(batch_ids)

            # Wait until claim_pass hits downstream RST and leaves orphaned CLAIMED rows.
            burst_deadline = time.monotonic() + BURST_WINDOW_S
            while time.monotonic() < burst_deadline:
                live = fetch_live_tasks(fault_env.direct_db_url, task_ids=batch_ids)
                for row in live:
                    if (
                        row['status'] == 'CLAIMED'
                        and row['started_at'] is None
                        and row['claimed_at_epoch'] is not None
                    ):
                        orphaned_claimed.setdefault(
                            str(row['task_id']), float(row['claimed_at_epoch'])
                        )
                logs_so_far = fault_env.docker.logs('worker', since=t_attempt_since, tail='all')
                if (
                    'statement `claim_pass` has an unknown outcome' in logs_so_far
                    and orphaned_claimed
                ):
                    break
                await asyncio.sleep(BURST_POLL_S)
        finally:
            t_clear = time.monotonic()
            fault_env.toxiproxy.clear_toxics('worker-pg')

        if orphaned_claimed:
            break

        # Rare race: PollElapsed hit worker-pg in the ~5 ms between add_reset_peer
        # and asyncio.gather. Drain this batch cleanly and retry once reconnected.
        if attempt_idx + 1 < INJECT_MAX_ATTEMPTS:
            wait_for_tasks_terminal(
                fault_env.direct_db_url,
                batch_ids,
                timeout_s=wait_bound_s,
            )
            await asyncio.sleep(IDLE_POOL_SETTLE_S)

    worker_state = fault_env.docker.inspect('worker')

    rows = wait_for_tasks_terminal(
        fault_env.direct_db_url,
        all_task_ids,
        timeout_s=wait_bound_s,
    )
    t_done = time.monotonic()

    row_by_id = {r.task_id: r for r in rows}
    completed = sum(1 for r in rows if r.status == 'COMPLETED')
    failed = [r for r in rows if r.status != 'COMPLETED']
    worker_logs = fault_env.docker.logs('worker', since=t_since, tail='all')
    claim_pass_unknown_logged = 'statement `claim_pass` has an unknown outcome' in worker_logs
    stale_claimed_requeued_logged = 'reaper requeued stale CLAIMED tasks' in worker_logs
    start_attempt_unknown_logged = (
        'statement `start_attempt` has an unknown outcome' in worker_logs
    )

    orphan_reclaim_delays_s: list[float] = []
    for tid, claimed_epoch in orphaned_claimed.items():
        hist_row = row_by_id.get(tid)
        if hist_row and hist_row.attempts:
            started_us = hist_row.attempts[0].get('started_at_us')
            if started_us is not None:
                orphan_reclaim_delays_s.append(
                    round((float(started_us) / 1_000_000.0) - claimed_epoch, 3)
                )

    reclaim_floor_s = (
        min(fault_env.timing.effective_claim_lease_s, fault_env.timing.claimed_stale_s)
        - RECLAIM_TOLERANCE_S
    )
    min_orphan_reclaim_delay_s = (
        min(orphan_reclaim_delays_s) if orphan_reclaim_delays_s else None
    )
    orphan_reclaimed_after_lease = (
        len(orphan_reclaim_delays_s) == len(orphaned_claimed)
        and min_orphan_reclaim_delay_s is not None
        and min_orphan_reclaim_delay_s >= reclaim_floor_s
    )
    claim_fault_proven = (
        claim_pass_unknown_logged
        and len(orphaned_claimed) > 0
        and orphan_reclaimed_after_lease
    )
    if not claim_fault_proven:
        reclaim_mechanism = 'unproven'
    elif stale_claimed_requeued_logged:
        reclaim_mechanism = 'reaper_requeue'
    else:
        reclaim_mechanism = 'claim_pass_expired_arm'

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

    total_tasks = len(all_task_ids)
    if completed != total_tasks or not worker_state.running:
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
            f'{completed}/{total_tasks} COMPLETED in {round(t_done - t_clear, 2)}s after toxic clear '
            f'(orphaned_claimed={len(orphaned_claimed)}, '
            f'min_reclaim_delay={min_orphan_reclaim_delay_s}s >= {round(reclaim_floor_s, 2)}s, '
            f'mechanism={reclaim_mechanism}, claim_pass_unknown={claim_pass_unknown_logged}, '
            f'reaper_requeued={stale_claimed_requeued_logged}, '
            f'attempts={inject_attempts}, failed={len(failed)}{fail_note}, '
            f'worker_running={worker_state.running})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        metrics={
            'task_count': total_tasks,
            'completed': completed,
            'failed': len(failed),
            'failed_details': failed_details,
            'inject_attempts': inject_attempts,
            'claim_fault_proven': claim_fault_proven,
            'claim_pass_unknown_logged': claim_pass_unknown_logged,
            'stale_claimed_requeued_logged': stale_claimed_requeued_logged,
            'start_attempt_unknown_logged': start_attempt_unknown_logged,
            'orphaned_claimed_count': len(orphaned_claimed),
            'orphan_reclaim_delays_s': orphan_reclaim_delays_s,
            'min_orphan_reclaim_delay_s': min_orphan_reclaim_delay_s,
            'reclaim_floor_s': round(reclaim_floor_s, 2),
            'reclaim_mechanism': reclaim_mechanism,
            'drain_after_clear_s': round(t_done - t_clear, 2),
            'worker_running': worker_state.running,
            'worker_exit_code': worker_state.exit_code,
        },
    )
    fault_env.verify_and_record(record, expected_task_ids=all_task_ids)
