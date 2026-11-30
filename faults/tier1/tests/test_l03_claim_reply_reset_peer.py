"""Fault Row L3: DB connection drop (``reset_peer``) during claim reply.

After letting the post-healthcheck claim pass settle so the worker sits idle
with warm pooled connections in ``worker-pg``, injects downstream
``reset_peer`` (``toxicity=1.0, timeout_ms=0``) on ``worker-pg`` and immediately
bursts 20 tasks in parallel. ``NOTIFY`` arrives over untouched
``worker-session-pg``, waking the claim pass on an established pooled connection
so PostgreSQL commits ``CLAIMED`` rows before Toxiproxy resets the reply socket.

Proof comes strictly from external observables (zero log inspection):
- Live ``CLAIMED`` rows with ``started_at is None`` observed via public
  ``horsies.monitoring.get_task_detail`` while ``reset_peer`` is active,
- Completed attempt phase records (``AttemptPhasesCapturedInfo.claims``) showing
  ``count >= 2`` on orphaned tasks (proving the initial claim reply was lost and
  the task had to be claimed again),
- Reclaim delay ``(claimed_at - first_claimed_at) >= min(claim_lease, claimed_stale) - 0.5s``
  (proving reclaim happened after lease/stale expiry), and
- All tasks complete once with the worker staying healthy.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final
from uuid import UUID

import pytest

from horsies import is_ok
from horsies.monitoring import (
    AttemptClaimsCountedInfo,
    AttemptPhasesCapturedInfo,
    AttemptRecordedByRecoveryInfo,
    TaskDetail,
)

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_echo
from faults.tier1.harness.public_api import read_task_detail, wait_tasks_detail
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.tests.conftest import FaultEnv

TASK_COUNT: Final = 20
RESET_PEER_TOXICITY: Final = 1.0
IDLE_POOL_SETTLE_S: Final = 0.5
INJECT_MAX_ATTEMPTS: Final = 3
BURST_WINDOW_S: Final = 4.0
BURST_POLL_S: Final = 0.1
POST_ORPHAN_OBSERVED_SETTLE_S: Final = 0.25
RECLAIM_TOLERANCE_S: Final = 0.5
WAIT_MIN_S: Final = 60.0
WAIT_MARGIN_S: Final = 30.0


def _extract_reclaim_stats(detail: TaskDetail) -> tuple[int, float | None, bool]:
    """Return ``(claim_count, reclaim_delay_s, recorded_by_recovery)`` from public ``TaskDetail``."""
    if not detail.attempts:
        return (0, None, False)
    first = detail.attempts[0]
    phases = first.phases
    if not isinstance(phases, AttemptPhasesCapturedInfo):
        return (0, None, False)
    recorded_by_recovery = isinstance(phases.recorded_by, AttemptRecordedByRecoveryInfo)
    claims = phases.claims
    if not isinstance(claims, AttemptClaimsCountedInfo):
        return (0, None, recorded_by_recovery)
    reclaim_delay_s = round((phases.claimed_at - claims.first_claimed_at).total_seconds(), 3)
    return (claims.count, reclaim_delay_s, recorded_by_recovery)


@pytest.mark.fault_row('L3')
@pytest.mark.asyncio(loop_scope='session')
async def test_l03_claim_reply_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    # Let the post-healthcheck claim pass finish so warm idle connections sit in worker-pg.
    await asyncio.sleep(IDLE_POOL_SETTLE_S)

    all_task_uuids: list[UUID] = []
    orphaned_claimed_ids: set[UUID] = set()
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
        fault_env.mark_fault_injected(
            f'L3 reset_peer during {TASK_COUNT}-task claim burst (attempt {inject_attempts})',
        )
        batch_uuids: list[UUID] = []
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
                ),
            )
            for sent in sent_results:
                assert is_ok(sent), sent
                batch_uuids.append(sent.ok_value.task_id)
            all_task_uuids.extend(batch_uuids)

            # Observe orphaned CLAIMED rows (started_at is None) via public monitoring
            # while downstream reset_peer is active.
            burst_deadline = time.monotonic() + BURST_WINDOW_S
            while time.monotonic() < burst_deadline:
                details = await asyncio.gather(
                    *(read_task_detail(instance.app, tid) for tid in batch_uuids),
                )
                for tid, detail in zip(batch_uuids, details, strict=True):
                    if (
                        detail is not None
                        and detail.task_row.status == 'CLAIMED'
                        and detail.task_row.started_at is None
                    ):
                        orphaned_claimed_ids.add(tid)
                if orphaned_claimed_ids:
                    await asyncio.sleep(POST_ORPHAN_OBSERVED_SETTLE_S)
                    break
                await asyncio.sleep(BURST_POLL_S)
        finally:
            t_clear = time.monotonic()
            fault_env.toxiproxy.clear_toxics('worker-pg')

        if orphaned_claimed_ids:
            break

        if attempt_idx + 1 < INJECT_MAX_ATTEMPTS:
            await wait_tasks_detail(instance.app, batch_uuids, timeout_s=wait_bound_s)
            await asyncio.sleep(IDLE_POOL_SETTLE_S)

    worker_state = fault_env.docker.inspect('worker')

    terminal_details = await wait_tasks_detail(
        instance.app,
        all_task_uuids,
        timeout_s=wait_bound_s,
    )
    t_done = time.monotonic()

    detail_by_id = {d.task_row.task_id: d for d in terminal_details}
    completed = sum(1 for d in terminal_details if d.task_row.status == 'COMPLETED')
    failed = [d for d in terminal_details if d.task_row.status != 'COMPLETED']

    reclaim_floor_s = (
        min(fault_env.timing.effective_claim_lease_s, fault_env.timing.claimed_stale_s)
        - RECLAIM_TOLERANCE_S
    )
    multi_claim_delays_s: list[float] = []
    orphan_claim_counts: dict[str, int] = {}
    for tid in orphaned_claimed_ids:
        detail = detail_by_id.get(tid)
        if detail is None:
            continue
        claim_count, delay_s, _ = _extract_reclaim_stats(detail)
        orphan_claim_counts[str(tid)] = claim_count
        if claim_count >= 2 and delay_s is not None:
            multi_claim_delays_s.append(delay_s)

    min_reclaim_delay_s = min(multi_claim_delays_s) if multi_claim_delays_s else None
    claim_fault_proven = (
        len(orphaned_claimed_ids) > 0
        and len(multi_claim_delays_s) > 0
        and min_reclaim_delay_s is not None
        and min_reclaim_delay_s >= reclaim_floor_s
    )

    recovery_failed_count = 0
    failed_details = []
    for d in failed:
        claim_count, delay_s, recorded_by_recovery = _extract_reclaim_stats(d)
        if recorded_by_recovery:
            recovery_failed_count += 1
        failed_details.append(
            {
                'task_id': str(d.task_row.task_id),
                'status': d.task_row.status,
                'error_code': d.task_row.error_code,
                'attempts': len(d.attempts),
                'claim_count': claim_count,
                'reclaim_delay_s': delay_s,
                'recorded_by_recovery': recorded_by_recovery,
            },
        )

    total_tasks = len(all_task_uuids)
    if completed != total_tasks or not worker_state.running:
        verdict = Verdict.RED
    elif len(orphaned_claimed_ids) == 0:
        # Exhausted retry budget without triggering an orphaned claim.
        verdict = Verdict.NOT_EXERCISED
    elif not claim_fault_proven:
        verdict = Verdict.INCONCLUSIVE
    else:
        verdict = Verdict.GREEN

    fail_note = ''
    if failed:
        fail_note = f', recovery_recorded_failures={recovery_failed_count}'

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
            f'(orphaned_claimed={len(orphaned_claimed_ids)}, '
            f'reclaimed_multi_claim={len(multi_claim_delays_s)}, '
            f'min_reclaim_delay={min_reclaim_delay_s}s >= {round(reclaim_floor_s, 2)}s, '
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
            'orphaned_claimed_count': len(orphaned_claimed_ids),
            'orphan_claim_counts': orphan_claim_counts,
            'multi_claim_reclaim_delays_s': multi_claim_delays_s,
            'min_reclaim_delay_s': min_reclaim_delay_s,
            'reclaim_floor_s': round(reclaim_floor_s, 2),
            'recovery_recorded_failures': recovery_failed_count,
            'drain_after_clear_s': round(t_done - t_clear, 2),
            'worker_running': worker_state.running,
            'worker_exit_code': worker_state.exit_code,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[str(tid) for tid in all_task_uuids],
    )
