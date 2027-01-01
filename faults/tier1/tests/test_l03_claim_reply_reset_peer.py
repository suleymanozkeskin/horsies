"""Fault Row L3: DB connection drop (``reset_peer``) during claim reply.

After letting the post-healthcheck claim pass settle so the worker sits idle
with warm pooled connections in ``worker-pg``, injects downstream
``reset_peer`` (``toxicity=1.0, timeout_ms=0``) on ``worker-pg`` and bursts 20
tasks in parallel. Retries up to ``INJECT_MAX_ATTEMPTS`` until an orphaned
claim is actually proven (via ``AttemptClaimsCountedInfo(count >= 2)`` with
reclaim delay ``>= reclaim_floor_s``) or an unstarted crash occurs.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final
from uuid import UUID

import pytest

from faults.tier1.harness.compat_api import (
    AttemptClaimsCountedInfo,
    AttemptPhasesCapturedInfo,
    AttemptRecordedByRecoveryInfo,
    TaskDetail,
    is_ok,
    send_task,
)

from faults.tier1.app import instance
from faults.tier1.app.config import WORKER_ISOLATED_COUNT
from faults.tier1.app.instance import fault_echo, fault_l3_start_probe
from faults.tier1.harness.db import list_app_backend_pids
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import read_task_detail, wait_tasks_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.statement_reply_reset import StatementReplyResetProxy, begin_reply_resets
from faults.tier1.harness.verdicts import (
    L3Observation,
    L3StartReplyObservation,
    count_lost_begin_answers,
    decide_l03_verdict,
    decide_l3_start_reply_verdict,
)
from faults.tier1.tests.conftest import FaultEnv

TASK_COUNT: Final = 20
RESET_PEER_TOXICITY: Final = 1.0
RESET_TOXIC_NAME: Final = 'l3_claim_rst'
L3_START_BURSTS: Final = 3
L3_START_WARMUP_COUNT: Final = WORKER_ISOLATED_COUNT
L3_START_WARMUP_SLEEP_MS: Final = 150
L3_START_PROBE_SLEEP_MS: Final = 150
L3_START_WARMUP_WAIT_S: Final = 30.0
L3_START_REAPER_CYCLES: Final = 3
L3_START_WAIT_MIN_S: Final = 90.0
IDLE_POOL_SETTLE_S: Final = 0.5
INJECT_MAX_ATTEMPTS: Final = 3
BURST_WINDOW_S: Final = 4.0
BURST_POLL_S: Final = 0.1
POST_ORPHAN_OBSERVED_SETTLE_S: Final = 0.25
RECLAIM_TOLERANCE_S: Final = 0.5
WAIT_MIN_S: Final = 60.0
WAIT_MARGIN_S: Final = 30.0


def _extract_reclaim_stats(
    detail: TaskDetail,
    *,
    initial_claim_epoch: float | None = None,
) -> tuple[int, float | None, bool]:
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
    first_claim_epoch = (
        initial_claim_epoch
        if initial_claim_epoch is not None
        else claims.first_claimed_at.timestamp()
    )
    reclaim_delay_s = round(phases.claimed_at.timestamp() - first_claim_epoch, 3)
    return (claims.count, reclaim_delay_s, recorded_by_recovery)


def _verify_reset_toxic_active(env: FaultEnv, *, toxic_name: str = RESET_TOXIC_NAME) -> bool:
    proxy = env.toxiproxy.get_proxy('worker-pg')
    return any(
        t.get('name') == toxic_name and t.get('type') == 'reset_peer'
        for t in proxy.get('toxics', [])
    )


@pytest.mark.fault_row('L3')
@pytest.mark.asyncio(loop_scope='session')
async def test_l03_claim_reply_reset_peer(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()

    # Let the post-healthcheck claim pass finish so warm idle connections sit in worker-pg.
    await asyncio.sleep(IDLE_POOL_SETTLE_S)

    all_task_uuids: list[UUID] = []
    all_terminal_details: list[TaskDetail] = []
    orphaned_claimed_ids: set[UUID] = set()
    orphaned_initial_claim_epoch: dict[str, float] = {}
    multi_claim_delays_s: list[float] = []
    orphan_claim_counts: dict[str, int] = {}
    reset_toxic_proven = False
    dropped_backend_pids: set[int] = set()
    inject_attempts = 0
    t_clear = time.monotonic()

    wait_bound_s = max(
        WAIT_MIN_S,
        fault_env.timing.effective_claim_lease_s
        + fault_env.timing.max_claim_renew_age_s
        + fault_env.timing.claimed_stale_s
        + WAIT_MARGIN_S,
    )
    reclaim_floor_s = (
        min(fault_env.timing.effective_claim_lease_s, fault_env.timing.claimed_stale_s)
        - RECLAIM_TOLERANCE_S
    )

    for attempt_idx in range(INJECT_MAX_ATTEMPTS):
        inject_attempts = attempt_idx + 1
        fault_env.clear_fault_injected()
        batch_uuids: list[UUID] = []
        batch_orphans: set[UUID] = set()
        pre_pids = set(
            list_app_backend_pids(fault_env.direct_db_url, application_name='fault_worker'),
        )
        try:
            fault_env.toxiproxy.add_reset_peer(
                'worker-pg',
                timeout_ms=0,
                stream='downstream',
                name=RESET_TOXIC_NAME,
                toxicity=RESET_PEER_TOXICITY,
            )
            if _verify_reset_toxic_active(fault_env):
                reset_toxic_proven = True
            fault_env.mark_fault_injected(
                f'L3 reset_peer during {TASK_COUNT}-task claim burst (attempt {inject_attempts})',
            )
            sent_results = await asyncio.gather(
                *(
                    send_task(fault_echo, label=f'l3_a{attempt_idx}_item_{i}')
                    for i in range(TASK_COUNT)
                ),
            )
            for sent in sent_results:
                assert is_ok(sent), sent
                batch_uuids.append(sent.ok_value.task_id)
            all_task_uuids.extend(batch_uuids)

            burst_deadline = time.monotonic() + BURST_WINDOW_S
            while time.monotonic() < burst_deadline:
                cur_pids = set(
                    list_app_backend_pids(fault_env.direct_db_url, application_name='fault_worker'),
                )
                dropped_backend_pids.update(pre_pids - cur_pids)
                details = await asyncio.gather(
                    *(read_task_detail(instance.app, tid) for tid in batch_uuids),
                )
                for tid, detail in zip(batch_uuids, details, strict=True):
                    if (
                        detail is not None
                        and detail.task_row.status == 'CLAIMED'
                        and detail.task_row.started_at is None
                    ):
                        batch_orphans.add(tid)
                        orphaned_claimed_ids.add(tid)
                        if detail.attempts and detail.attempts[0].claimed_at is not None:
                            orphaned_initial_claim_epoch.setdefault(
                                str(tid), detail.attempts[0].claimed_at.timestamp(),
                            )
                if batch_orphans:
                    await asyncio.sleep(POST_ORPHAN_OBSERVED_SETTLE_S)
                    break
                await asyncio.sleep(BURST_POLL_S)
        finally:
            post_pids = set(
                list_app_backend_pids(fault_env.direct_db_url, application_name='fault_worker'),
            )
            dropped_backend_pids.update(pre_pids - post_pids)
            t_clear = time.monotonic()
            fault_env.toxiproxy.clear_toxics('worker-pg')

        batch_terminal = await wait_tasks_detail(
            instance.app,
            batch_uuids,
            timeout_s=wait_bound_s,
        )
        all_terminal_details.extend(batch_terminal)
        batch_by_id = {d.task_row.task_id: d for d in batch_terminal}

        for tid in batch_orphans:
            detail = batch_by_id.get(tid)
            if detail is None:
                continue
            claim_count, delay_s, _ = _extract_reclaim_stats(
                detail, initial_claim_epoch=orphaned_initial_claim_epoch.get(str(tid)),
            )
            orphan_claim_counts[str(tid)] = claim_count
            if claim_count >= 2 and delay_s is not None:
                multi_claim_delays_s.append(delay_s)

        batch_unstarted_crashed = sum(
            1
            for d in batch_terminal
            if d.task_row.status == 'FAILED'
            and d.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER'
            and d.task_row.started_at is None
            and _extract_reclaim_stats(d)[2]
        )
        batch_proven = (
            len(dropped_backend_pids) >= 1
            and len(multi_claim_delays_s) > 0
            and min(multi_claim_delays_s) >= reclaim_floor_s
        )
        if batch_proven or batch_unstarted_crashed > 0:
            break

        if attempt_idx + 1 < INJECT_MAX_ATTEMPTS:
            await asyncio.sleep(IDLE_POOL_SETTLE_S)

    t_done = time.monotonic()
    worker_state = fault_env.docker.inspect('worker')

    completed = sum(1 for d in all_terminal_details if d.task_row.status == 'COMPLETED')
    failed = [d for d in all_terminal_details if d.task_row.status != 'COMPLETED']
    min_reclaim_delay_s = min(multi_claim_delays_s) if multi_claim_delays_s else None

    unstarted_crashed_count = 0
    failed_details = []
    for d in failed:
        claim_count, delay_s, recorded_by_recovery = _extract_reclaim_stats(d)
        if (
            d.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER'
            and d.task_row.started_at is None
            and recorded_by_recovery
        ):
            unstarted_crashed_count += 1
        failed_details.append(
            {
                'task_id': str(d.task_row.task_id),
                'status': d.task_row.status,
                'error_code': d.task_row.error_code,
                'started_at': (
                    d.task_row.started_at.isoformat() if d.task_row.started_at is not None else None
                ),
                'attempts': len(d.attempts),
                'claim_count': claim_count,
                'reclaim_delay_s': delay_s,
                'recorded_by_recovery': recorded_by_recovery,
            },
        )

    total_tasks = len(all_task_uuids)
    decision = decide_l03_verdict(
        L3Observation(
            total_tasks=total_tasks,
            completed_tasks=completed,
            worker_running=worker_state.running,
            reset_toxic_proven=reset_toxic_proven,
            orphaned_claimed_count=len(orphaned_claimed_ids),
            multi_claim_reclaim_count=len(multi_claim_delays_s),
            min_reclaim_delay_s=min_reclaim_delay_s,
            reclaim_floor_s=reclaim_floor_s,
            unstarted_crashed_count=unstarted_crashed_count,
            dropped_backend_count=len(dropped_backend_pids),
        ),
    )

    fail_note = ''
    if failed:
        fail_note = f', unstarted_crashed={unstarted_crashed_count}'

    record = RowRecord(
        row='L3',
        fault=f'Downstream reset_peer (toxicity={RESET_PEER_TOXICITY}) on claim_pass reply during {TASK_COUNT}-task burst',
        invariant='Orphaned CLAIMED rows reclaimed within lease+renew bound; all tasks complete once',
        clients='Python',
        precondition='claim_lease_ms and stale claim recovery enabled',
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{completed}/{total_tasks} COMPLETED in {round(t_done - t_clear, 2)}s after toxic clear '
            f'(dropped_backends={len(dropped_backend_pids)}, '
            f'orphaned_claimed={len(orphaned_claimed_ids)}, '
            f'reclaimed_multi_claim={len(multi_claim_delays_s)}, '
            f'min_reclaim_delay={min_reclaim_delay_s}s >= {round(reclaim_floor_s, 2)}s, '
            f'attempts={inject_attempts}, failed={len(failed)}{fail_note}, '
            f'worker_running={worker_state.running})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'task_count': total_tasks,
            'completed': completed,
            'failed': len(failed),
            'failed_details': failed_details,
            'inject_attempts': inject_attempts,
            'reset_toxic_proven': reset_toxic_proven,
            'dropped_backend_count': len(dropped_backend_pids),
            'orphaned_claimed_count': len(orphaned_claimed_ids),
            'orphan_claim_counts': orphan_claim_counts,
            'multi_claim_reclaim_delays_s': multi_claim_delays_s,
            'min_reclaim_delay_s': min_reclaim_delay_s,
            'reclaim_floor_s': round(reclaim_floor_s, 2),
            'unstarted_crashed_count': unstarted_crashed_count,
            'drain_after_clear_s': round(t_done - t_clear, 2),
            'worker_running': worker_state.running,
            'worker_exit_code': worker_state.exit_code,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[str(tid) for tid in all_task_uuids],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )


def _begin_and_body_times(env: FaultEnv, run_id: str, details: list[TaskDetail]) -> list[tuple[float, float]]:
    """The begin time in the database and the start time that the body wrote, of each task whose body ran."""
    times: list[tuple[float, float]] = []
    for detail in details:
        begun_at = detail.task_row.started_at
        bodies = env.read_jsonl(run_id, f'body_{detail.task_row.task_id}.jsonl')
        if begun_at is not None and bodies:
            times.append((begun_at.timestamp(), float(bodies[0]['ts_wall'])))
    return times


def _begin_to_body_s(env: FaultEnv, run_id: str, details: list[TaskDetail]) -> list[float]:
    return sorted(round(body - begun, 3) for begun, body in _begin_and_body_times(env, run_id, details))


async def _send_l3_start_probes(run_id: str, label: str, *, count: int, sleep_ms: int) -> list[UUID]:
    sent_results = await asyncio.gather(
        *(send_task(fault_l3_start_probe, run_id=run_id, label=f'{label}_{i}', sleep_ms=sleep_ms) for i in range(count)),
    )
    task_ids: list[UUID] = []
    for sent in sent_results:
        assert is_ok(sent), sent
        task_ids.append(sent.ok_value.task_id)
    return task_ids


@pytest.mark.fault_row('L3-start')
@pytest.mark.asyncio(loop_scope='session')
async def test_l03_start_reply_reset_peer(fault_env: FaultEnv) -> None:
    """Fault Row L3-start: the connection is reset at the answer to a committed begin.

    A proxy between Toxiproxy and PostgreSQL reads the messages and resets the connection at the answer to the next
    begin, once for each burst. The row proves from public data that the answer was lost: at least one attempt for each
    reset has its begin time in the database a retry wait before its body started. No task ends as lost without a body
    run, no body runs twice, every task completes on one attempt, and the worker stays up.
    """
    with begin_reply_resets(fault_env.toxiproxy) as resets:
        await _run_l3_start(fault_env, resets)


async def _run_l3_start(fault_env: FaultEnv, resets: StatementReplyResetProxy) -> None:
    started = time.monotonic()
    await fault_env.start_worker_ready()
    run_id = fault_env.new_run_id('l3_start_python')

    # The worker opens its connections through the proxy, and each child runs one task, before the first reset.
    warm_uuids = await _send_l3_start_probes(
        run_id, 'l3_start_warmup', count=L3_START_WARMUP_COUNT, sleep_ms=L3_START_WARMUP_SLEEP_MS,
    )
    await wait_tasks_detail(instance.app, warm_uuids, timeout_s=L3_START_WARMUP_WAIT_S)

    all_task_uuids: list[UUID] = []
    all_terminal_details: list[TaskDetail] = []
    wait_bound_s = max(
        L3_START_WAIT_MIN_S,
        fault_env.timing.running_stale_s
        + fault_env.timing.check_interval_s * L3_START_REAPER_CYCLES
        + WAIT_MARGIN_S,
    )
    for burst in range(L3_START_BURSTS):
        resets.arm()
        fault_env.mark_fault_injected(f'L3-start: a reset at the answer to the next begin (burst {burst + 1})')
        batch_uuids = await _send_l3_start_probes(
            run_id, f'l3_start_b{burst}', count=TASK_COUNT, sleep_ms=L3_START_PROBE_SLEEP_MS,
        )
        all_task_uuids.extend(batch_uuids)
        all_terminal_details.extend(await wait_tasks_detail(instance.app, batch_uuids, timeout_s=wait_bound_s))
        resets.disarm()
    lost_begin_answers = count_lost_begin_answers(_begin_and_body_times(fault_env, run_id, all_terminal_details))

    worker_state = fault_env.docker.inspect('worker')

    completed = 0
    single_attempt_completed = 0
    multi_claim_completed = 0
    extra_claims_on_completed = 0
    unstarted_crashed_count = 0
    double_body_run_count = 0
    failed_details: list[dict[str, object]] = []
    for d in all_terminal_details:
        tid = str(d.task_row.task_id)
        body_runs = len(fault_env.read_jsonl(run_id, f'body_{tid}.jsonl'))
        if body_runs > 1:
            double_body_run_count += 1
        claim_count, delay_s, recorded_by_recovery = _extract_reclaim_stats(d)
        if d.task_row.status == 'COMPLETED':
            completed += 1
            if len(d.attempts) == 1:
                single_attempt_completed += 1
            if claim_count >= 2:
                multi_claim_completed += 1
                extra_claims_on_completed += claim_count - 1
            continue
        if (
            d.task_row.status == 'FAILED'
            and d.task_row.error_code == 'ATTEMPT_LOST_WITH_WORKER'
            and recorded_by_recovery
            and body_runs == 0
        ):
            unstarted_crashed_count += 1
        failed_details.append(
            {
                'task_id': tid,
                'status': d.task_row.status,
                'error_code': d.task_row.error_code,
                'started_at': (
                    d.task_row.started_at.isoformat() if d.task_row.started_at is not None else None
                ),
                'body_runs': body_runs,
                'attempts': len(d.attempts),
                'claim_count': claim_count,
                'reclaim_delay_s': delay_s,
                'recorded_by_recovery': recorded_by_recovery,
            },
        )

    total_tasks = len(all_task_uuids)
    decision = decide_l3_start_reply_verdict(
        L3StartReplyObservation(
            total_tasks=total_tasks,
            completed_tasks=completed,
            worker_running=worker_state.running,
            resets_asked=L3_START_BURSTS,
            resets_done=resets.reset_count,
            lost_begin_answers=lost_begin_answers,
            multi_claim_completed_count=multi_claim_completed,
            extra_claims_on_completed_tasks=extra_claims_on_completed,
            single_attempt_completed_count=single_attempt_completed,
            unstarted_crashed_count=unstarted_crashed_count,
            double_body_run_count=double_body_run_count,
        ),
    )
    record = RowRecord(
        row='L3-start',
        fault='A proxy resets the connection at the answer to a committed begin of claimed tasks',
        invariant=(
            'No task ends FAILED (ATTEMPT_LOST_WITH_WORKER) with zero body runs; every task '
            'runs its body once and completes in one attempt'
        ),
        clients='Python',
        precondition='worker --metrics-listen enabled',
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{completed}/{total_tasks} COMPLETED (resets_at_a_begin={resets.reset_count}/{L3_START_BURSTS}, '
            f'lost_begin_answers={lost_begin_answers}, '
            f'multi_claim_completed={multi_claim_completed}, '
            f'extra_claims={extra_claims_on_completed}, '
            f'single_attempt={single_attempt_completed}/{total_tasks}, '
            f'unstarted_crashed={unstarted_crashed_count}, '
            f'double_body_runs={double_body_run_count}, '
            f'worker_running={worker_state.running})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'verdict_reason': decision.reason,
            'task_count': total_tasks,
            'completed': completed,
            'single_attempt_completed': single_attempt_completed,
            'multi_claim_completed': multi_claim_completed,
            'extra_claims_on_completed': extra_claims_on_completed,
            'failed': len(failed_details),
            'failed_details': failed_details,
            'resets_asked': L3_START_BURSTS,
            'resets_done': resets.reset_count,
            'lost_begin_answers': lost_begin_answers,
            'begin_to_body_s': _begin_to_body_s(fault_env, run_id, all_terminal_details),
            'unstarted_crashed_count': unstarted_crashed_count,
            'double_body_run_count': double_body_run_count,
            'worker_running': worker_state.running,
            'worker_exit_code': worker_state.exit_code,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=[str(tid) for tid in [*warm_uuids, *all_task_uuids]],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
