"""Fault Row L38: Parent ``SIGKILL`` between workflow phase 1 and phase 2.

Reuses the L4 four-node diamond workflow fixture (8 diamonds = 32 tasks):
1. Starts ``worker`` (``reaper`` stopped so only ``worker`` runs phase 1).
2. Warms phase-1 and phase-2 prepared statements with 2 warmup diamonds.
3. Starts 8 test diamond workflows, waits until ``step_a`` tasks are ``RUNNING``,
   and installs an upstream ``latency`` toxic on ``worker-pg`` sized strictly
   below both ``connect_timeout`` (3-RTT Postgres auth) and core's ``end_write``
   deadline so phase 1 commits in a single RTT while phase 2's multi-statement
   transaction is held in flight before reaching Postgres.
4. Polls public ``perennial.monitoring`` APIs, for at most ``held_wait_bound_s``, until at least one workflow has
   ``step_a``'s task row ``COMPLETED`` while its workflow node ``step_a`` is
   still in a non-terminal active state (``ENQUEUED`` or ``RUNNING``) and
   dependents ``step_b``/``step_c`` are still ``PENDING``. ``step_a`` sleeps at least
   ``STEP_A_BASE_SLEEP_MS`` (staggered per workflow) so it is still running when the toxic lands. If the bound passes with no held end, the row records
   INCONCLUSIVE naming the gate (``no_end_held_before_kill``).
5. Disables ``worker-pg``, sends ``SIGKILL`` to ``worker`` (exit ``137``),
   clears the latency toxic and re-enables ``worker-pg``, verifies post-kill
   that at least one workflow remains between phases, then starts ``reaper``
   (a distinct worker) while leaving ``worker`` stopped.
6. Verifies ``reaper`` recovers phase 2 at a time that the state of the wake-up at the kill allows: a waiting one at
   once, a claimed one after the declared death or the claim lease, a begun one the settle span after the death,
   each held ``step_a`` ran once, dependents were enqueued once after kill, and
   all 8 workflows complete with exact joined outputs and zero invariant violations.

Note on clocks: wall-clock comparisons between ``t_kill_wall`` (runner host clock)
and PostgreSQL ``completed_at`` / ``enqueued_at`` timestamps assume all Compose
containers share one Docker host kernel clock.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping, Sequence
from typing import Final
from uuid import UUID

import pytest

from faults.tier1.harness.compat_api import (
    Succeeded,
    TaskDetail,
    WorkflowHandle,
    WorkflowRunDetail,
    is_ok,
)

from faults.tier1.app import instance
from faults.tier1.app.config import WORKER_ISOLATED_COUNT
from faults.tier1.harness.db import (
    WakeUpEntry,
    fetch_phase2_pending_count,
    read_wake_up_entry,
    read_worker_dead_at,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    list_task_ids_by_name,
    read_task_detail,
    read_workflow_detail,
    require_task_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord, Verdict
from faults.tier1.harness.verdicts import (
    L38BegunWakeUp,
    L38ClaimedWakeUp,
    L38DeclaredDead,
    L38Death,
    L38HeldAdvance,
    L38NotDeclaredDead,
    L38Observation,
    L38WaitingWakeUp,
    L38WakeUpAtKill,
    decide_l38_verdict,
)
from faults.tier1.tests.conftest import FaultEnv
from faults.tier1.tests.test_l04_db_restart_phase1_phase2 import build_l4_diamond_workflow

WORKFLOW_COUNT: Final = 8
WARMUP_WORKFLOW_COUNT: Final = 2
NODES_PER_DIAMOND: Final = 4
STEP_SLEEP_MS: Final = 300
RUNNING_TRIGGER_TIMEOUT_S: Final = 25.0
# Every ``step_a`` runs at least this long, so it is still running when the latency toxic is
# installed (one RUNNING poll iteration plus one Toxiproxy API call after the first ``step_a`` is
# seen RUNNING). A ``step_a`` that ends before the toxic lands has no held end to kill.
STEP_A_BASE_SLEEP_MS: Final = 3_000
# ``step_a`` number ``i`` runs ``i`` staggers longer. Under the toxic the worker's pool connection
# is shared by every end write, claim and heartbeat; ends that arrive together miss the pool
# checkout deadline and retry on the end-send schedule instead of committing phase 1. A stagger of
# this many latencies lets the earliest end after the toxic lands commit phase 1 alone.
STEP_A_STAGGER_LATENCIES: Final = 4
# Core end-send waits (``core/worker/src/worker/end_write_span.rs``): ``END_SEND_FIRST_WAIT`` doubled
# per failed send. A phase-1 send that misses a window is repeated on this schedule.
END_SEND_FIRST_WAIT_MS: Final = 500
END_SEND_RETRIES_IN_BOUND: Final = 3
# Phase 1 (task end write) commits in a single round trip once it has a connection.
PHASE_1_ROUND_TRIPS: Final = 1
POLL_INTERVAL_S: Final = 0.015
LATENCY_MAX_MS: Final = 1_000
LATENCY_MIN_MS: Final = 100
LATENCY_HEARTBEAT_RATIO: Final = 0.25
# Postgres startup + SCRAM auth takes 3 round trips, each delayed by the upstream latency. A pooled
# connection that is discarded under the toxic must reconnect inside connect_timeout, or every
# later statement of the worker fails and no phase 1 commits. 3 round trips at this ratio use 30%
# of connect_timeout.
LATENCY_CONNECT_TIMEOUT_RATIO: Final = 0.1
LATENCY_TOXIC_NAME: Final = 'l38_phase2_hold_lat'
POST_KILL_SETTLE_S: Final = 0.2
WF_WAIT_MIN_S: Final = 90.0
WF_WAIT_MARGIN_S: Final = 45.0
WF_REAPER_CYCLES: Final = 4
REAPER_SETTLE_MARGIN_S: Final = 0.5
BETWEEN_PHASES_STEP_A_NODE_STATUSES: Final[frozenset[str]] = frozenset({'ENQUEUED', 'RUNNING'})


def step_a_sleep_ms_for(*, workflow_index: int, hold_latency_ms: int) -> int:
    """Sleep of ``step_a`` in workflow ``workflow_index``: the base plus one stagger per index. Pure."""
    return STEP_A_BASE_SLEEP_MS + workflow_index * STEP_A_STAGGER_LATENCIES * hold_latency_ms


def end_send_retry_window_ms() -> int:
    """Total of the first ``END_SEND_RETRIES_IN_BOUND`` end-send waits (500, 1000, 2000 ms). Pure."""
    return sum(END_SEND_FIRST_WAIT_MS << n for n in range(END_SEND_RETRIES_IN_BOUND))


def held_wait_bound_s(
    *,
    workflow_count: int,
    worker_slots: int,
    notify_poll_interval_ms: int,
    hold_latency_ms: int,
) -> float:
    """Upper bound on the wait from toxic install to the first held end. Pure.

    The ``workflow_count`` ``step_a`` tasks run in ``ceil(workflow_count / worker_slots)`` waves.
    Worst case the last wave is claimed after one notify poll, the slowest ``step_a`` ends after
    its own sleep, and its phase-1 send needs the first end-send retries and one latency.
    """
    waves = -(-workflow_count // worker_slots)
    slowest_sleep_ms = step_a_sleep_ms_for(
        workflow_index=workflow_count - 1,
        hold_latency_ms=hold_latency_ms,
    )
    return (
        notify_poll_interval_ms
        + waves * slowest_sleep_ms
        + end_send_retry_window_ms()
        + PHASE_1_ROUND_TRIPS * hold_latency_ms
    ) / 1_000.0


def _verify_latency_toxic_active(env: FaultEnv, *, toxic_name: str) -> bool:
    """Confirm via Toxiproxy API that upstream ``latency`` is active on ``worker-pg``."""
    proxy = env.toxiproxy.get_proxy('worker-pg')
    return any(
        t.get('name') == toxic_name
        and t.get('type') == 'latency'
        and t.get('stream') == 'upstream'
        for t in proxy.get('toxics', [])
    )


async def _find_between_phases_workflows(
    workflow_uuids: Sequence[UUID],
    step_a_task_by_wf: Mapping[str, UUID],
) -> list[str]:
    """Return workflow IDs whose ``step_a`` task is COMPLETED while node ``step_a`` is non-terminal."""
    wf_details = await asyncio.gather(
        *(read_workflow_detail(instance.app, wid) for wid in workflow_uuids),
    )
    held: list[str] = []
    for wid, wf_detail in zip(workflow_uuids, wf_details, strict=True):
        if wf_detail is None:
            continue
        nodes = {n.node_id: n for n in wf_detail.nodes}
        step_a = nodes.get('step_a')
        step_b = nodes.get('step_b')
        step_c = nodes.get('step_c')
        if step_a is None or step_b is None or step_c is None:
            continue
        if step_a.node_status not in BETWEEN_PHASES_STEP_A_NODE_STATUSES:
            continue
        if step_b.node_status != 'PENDING' or step_c.node_status != 'PENDING':
            continue
        tid = step_a_task_by_wf.get(str(wid))
        if tid is None:
            continue
        td = await read_task_detail(instance.app, tid)
        if td is not None and td.task_row.status == 'COMPLETED':
            held.append(str(wid))
    return held


def _wake_up_at_kill(env: FaultEnv, entry: WakeUpEntry) -> L38WakeUpAtKill:
    """The state of a held wake-up at the kill, with the death of its worker as the row ends."""
    if entry.claimed_by is None:
        return L38WaitingWakeUp()
    dead_at = read_worker_dead_at(env.direct_db_url, entry.claimed_by)
    death: L38Death = L38NotDeclaredDead() if dead_at is None else L38DeclaredDead(dead_at)
    if entry.begun:
        return L38BegunWakeUp(settle_span_s=env.timing.settle_span_ms / 1000.0, death=death)
    assert entry.lease_ends_epoch is not None, f'a claimed wake-up names no worker row: {entry}'
    return L38ClaimedWakeUp(lease_ends_epoch=entry.lease_ends_epoch, death=death)


@pytest.mark.fault_row('L38')
@pytest.mark.asyncio(loop_scope='session')
async def test_l38_workflow_kill_between_phases(fault_env: FaultEnv) -> None:
    started = time.monotonic()
    fault_label = (
        f'Worker parent SIGKILL after workflow phase-1 commit, before phase-2 '
        f'(held by upstream latency toxic) across {WORKFLOW_COUNT} diamond workflows'
    )
    invariant_label = (
        'Another worker (reaper) recovers phase 2 when the state of the wake-up at the kill allows it; '
        'each held step_a runs once, each dependent advances once, all workflows COMPLETE'
    )
    precondition_label = (
        f'crashed_worker_recovery_grace_ms={fault_env.timing.crashed_worker_recovery_grace_ms}ms; '
        'phase-2 recovery enabled on reaper'
    )

    # Keep reaper stopped while worker runs phase 1 so no peer recovers phase 2 before SIGKILL.
    await fault_env.start_worker_ready()

    # Warm up phase-1 (finish_workflow_success) and phase-2 prepared statements across
    # worker pool connections before adding latency so phase 1 commits in a single RTT.
    warmup_handles: list[WorkflowHandle[str]] = []
    for i in range(WARMUP_WORKFLOW_COUNT):
        warmup_spec = build_l4_diamond_workflow(wf_label=f'l38_warmup{i}', sleep_ms=0)
        warmup_res = await warmup_spec.start_async()
        assert is_ok(warmup_res), warmup_res
        warmup_handles.append(warmup_res.ok_value)
    warmup_settled = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, wh, timeout_s=WF_WAIT_MIN_S)
            for wh in warmup_handles
        ),
    )
    for _, wdetail in warmup_settled:
        assert wdetail.run.status == 'COMPLETED', wdetail.run.status
    warmup_wf_ids = [str(wh.workflow_id) for wh in warmup_handles]


    hold_latency_ms = max(
        LATENCY_MIN_MS,
        min(
            LATENCY_MAX_MS,
            int(fault_env.timing.runner_heartbeat_interval_ms * LATENCY_HEARTBEAT_RATIO),
            int(fault_env.timing.effective_connect_timeout_ms * LATENCY_CONNECT_TIMEOUT_RATIO),
        ),
    )

    handles: list[tuple[str, WorkflowHandle[str]]] = []
    workflow_uuids: list[UUID] = []
    for i in range(WORKFLOW_COUNT):
        spec = build_l4_diamond_workflow(
            wf_label=f'l38_wf{i}',
            sleep_ms=STEP_SLEEP_MS,
            step_a_sleep_ms=step_a_sleep_ms_for(
                workflow_index=i,
                hold_latency_ms=hold_latency_ms,
            ),
        )
        res = await spec.start_async()
        assert is_ok(res), res
        handles.append((f'l38_wf{i}', res.ok_value))
        workflow_uuids.append(res.ok_value.workflow_id)
    workflow_ids = [str(wid) for wid in workflow_uuids]
    workflow_id_set = set(workflow_ids)

    # Map each workflow's step_a task ID (node_index == 0) via public monitoring and wait for
    # at least one step_a to reach RUNNING before installing the latency hold.
    step_a_task_by_wf: dict[str, UUID] = {}
    running_seen = False
    running_deadline = time.monotonic() + RUNNING_TRIGGER_TIMEOUT_S
    while time.monotonic() < running_deadline:
        step_ids = await list_task_ids_by_name(instance.app, task_name='fault_l4_step')
        details = await asyncio.gather(
            *(read_task_detail(instance.app, UUID(tid)) for tid in step_ids),
        )
        for td in details:
            if (
                td is None
                or td.workflow_id is None
                or td.workflow_id not in workflow_id_set
                or td.workflow_node_index != 0
            ):
                continue
            step_a_task_by_wf[td.workflow_id] = td.task_row.task_id
            if td.task_row.status == 'RUNNING':
                running_seen = True
        if running_seen and len(step_a_task_by_wf) == WORKFLOW_COUNT:
            break
        await asyncio.sleep(POLL_INTERVAL_S)

    if not running_seen:
        fault_env.record_not_exercised(
            row='L38',
            fault=fault_label,
            invariant=invariant_label,
            clients='Python',
            precondition=precondition_label,
            reason=f'No step_a task reached RUNNING within {RUNNING_TRIGGER_TIMEOUT_S}s',
            duration_s=time.monotonic() - started,
        )
        return

    hold_wait_bound_s = held_wait_bound_s(
        workflow_count=WORKFLOW_COUNT,
        worker_slots=WORKER_ISOLATED_COUNT,
        notify_poll_interval_ms=fault_env.timing.notify_poll_interval_ms,
        hold_latency_ms=hold_latency_ms,
    )
    hold_wait_elapsed_s = 0.0
    latency_toxic_proven = False
    pre_kill_held_wf_ids: list[str] = []
    pre_kill_phase2_pending_diag = 0
    worker_exit_code: int | None = None
    t_kill_wall = 0.0

    try:
        fault_env.toxiproxy.add_latency(
            'worker-pg',
            latency_ms=hold_latency_ms,
            stream='upstream',
            name=LATENCY_TOXIC_NAME,
        )
        latency_toxic_proven = _verify_latency_toxic_active(
            fault_env,
            toxic_name=LATENCY_TOXIC_NAME,
        )
        hold_wait_started = time.monotonic()
        hold_deadline = hold_wait_started + hold_wait_bound_s
        while time.monotonic() < hold_deadline:
            pre_kill_held_wf_ids = await _find_between_phases_workflows(
                workflow_uuids,
                step_a_task_by_wf,
            )
            if pre_kill_held_wf_ids:
                pre_kill_phase2_pending_diag = fetch_phase2_pending_count(
                    fault_env.direct_db_url,
                    workflow_ids,
                )
                break
            await asyncio.sleep(POLL_INTERVAL_S)
        hold_wait_elapsed_s = time.monotonic() - hold_wait_started

        # Sever worker-pg BEFORE SIGKILL so Toxiproxy discards any phase-2 bytes buffered in
        # its upstream latency pipe instead of flushing them to Postgres when toxics clear.
        fault_env.toxiproxy.set_enabled('worker-pg', False)
        t_kill_wall = time.time()
        fault_env.mark_fault_injected(
            f'L38 SIGKILL worker parent between phase 1 and phase 2 '
            f'(latency={hold_latency_ms}ms, held={len(pre_kill_held_wf_ids)})',
        )
        exit_state = fault_env.kill_service('worker', signal_name='SIGKILL')
        worker_exit_code = exit_state.exit_code
    finally:
        fault_env.toxiproxy.clear_toxics('worker-pg')
        fault_env.toxiproxy.set_enabled('worker-pg', True)

    # Settle briefly after SIGKILL + proxy cleanup to prove no buffered phase-2 write landed,
    # then verify before reaper starts that phase 2 is still pending.
    await asyncio.sleep(POST_KILL_SETTLE_S)
    post_kill_held_wf_ids = await _find_between_phases_workflows(
        [UUID(wid) for wid in pre_kill_held_wf_ids],
        step_a_task_by_wf,
    )
    post_kill_phase2_pending_diag = fetch_phase2_pending_count(
        fault_env.direct_db_url,
        workflow_ids,
    )
    # No worker runs now, so the state of each held wake-up is the state at the kill.
    entries_at_kill = {
        wid: read_wake_up_entry(fault_env.direct_db_url, wid) for wid in post_kill_held_wf_ids
    }

    # Start reaper (distinct worker) while keeping worker stopped so reaper recovers phase 2
    # and drives all remaining nodes to completion.
    await fault_env.start_reaper_ready()

    wait_bound_s = max(
        WF_WAIT_MIN_S,
        fault_env.timing.running_stale_s
        + fault_env.timing.crashed_worker_recovery_grace_s
        + fault_env.timing.check_interval_s * WF_REAPER_CYCLES
        + WF_WAIT_MARGIN_S,
    )
    results = await asyncio.gather(
        *(
            wait_workflow_handle_detail(instance.app, handle, timeout_s=wait_bound_s)
            for _, handle in handles
        ),
    )
    t_done = time.monotonic()
    reaper_running_after = fault_env.docker.inspect('reaper').running

    wf_detail_by_id: dict[str, WorkflowRunDetail] = {}
    completed_workflows = 0
    output_mismatches: list[str] = []
    for (label, handle), (read, wf_detail) in zip(handles, results, strict=True):
        wf_detail_by_id[str(handle.workflow_id)] = wf_detail
        if wf_detail.run.status == 'COMPLETED':
            completed_workflows += 1
        expected = f'{label}:joined:{label}:B+{label}:C'
        if not (isinstance(read, Succeeded) and read.value == expected):
            output_mismatches.append(f'{label}: got={read!r} expected={expected!r}')

    all_wf_task_ids = (
        await list_task_ids_by_name(instance.app, task_name='fault_l4_step')
        + await list_task_ids_by_name(instance.app, task_name='fault_l4_join')
    )
    all_task_details = list(
        await asyncio.gather(
            *(require_task_detail(instance.app, UUID(tid)) for tid in all_wf_task_ids),
        ),
    )
    test_task_details = [td for td in all_task_details if td.workflow_id in workflow_id_set]
    tasks_by_wf_idx: dict[tuple[str, int], TaskDetail] = {
        (td.workflow_id, td.workflow_node_index): td
        for td in test_task_details
        if td.workflow_id is not None and td.workflow_node_index is not None
    }
    failed_task_count = sum(1 for td in test_task_details if td.task_row.status != 'COMPLETED')

    # Check the advance and the once-execution on every post-kill held workflow.
    held_step_a_single_attempt = bool(post_kill_held_wf_ids)
    held_phase2_completed_after_kill = bool(post_kill_held_wf_ids)
    held_dependents_enqueued_after_kill = bool(post_kill_held_wf_ids)
    observed_advance_delays_s: list[float] = []
    held_advances: list[L38HeldAdvance] = []
    held_phase2_diagnostics: list[dict[str, object]] = []

    for wid in post_kill_held_wf_ids:
        wf_detail = wf_detail_by_id.get(wid)
        if wf_detail is None:
            held_step_a_single_attempt = False
            held_phase2_completed_after_kill = False
            held_dependents_enqueued_after_kill = False
            continue
        nodes = {n.node_id: n for n in wf_detail.nodes}
        node_a = nodes.get('step_a')
        node_b = nodes.get('step_b')
        node_c = nodes.get('step_c')
        if node_a is None or node_b is None or node_c is None:
            held_step_a_single_attempt = False
            held_phase2_completed_after_kill = False
            held_dependents_enqueued_after_kill = False
            continue
        td_a = tasks_by_wf_idx.get((wid, node_a.node_index))
        td_b = tasks_by_wf_idx.get((wid, node_b.node_index))
        td_c = tasks_by_wf_idx.get((wid, node_c.node_index))
        if td_a is None or td_a.task_row.completed_at is None or len(td_a.attempts) != 1:
            held_step_a_single_attempt = False
        held_phase2_diagnostics.append(
            {
                'wid': wid,
                'node_a_index': node_a.node_index,
                'td_a_found': td_a is not None,
                'td_a_completed_at': (
                    td_a.task_row.completed_at.timestamp()
                    if td_a is not None and td_a.task_row.completed_at is not None
                    else None
                ),
                'node_a_completed_at': (
                    node_a.completed_at.timestamp() if node_a.completed_at is not None else None
                ),
                't_kill_wall': round(t_kill_wall, 6),
            },
        )
        if (
            td_a is None
            or td_a.task_row.completed_at is None
            or node_a.completed_at is None
            or node_a.completed_at.timestamp() <= t_kill_wall
        ):
            held_phase2_completed_after_kill = False
        else:
            delay_s = round(
                (node_a.completed_at - td_a.task_row.completed_at).total_seconds(),
                3,
            )
            observed_advance_delays_s.append(delay_s)
            entry = entries_at_kill[wid]
            if entry is not None:
                held_advances.append(
                    L38HeldAdvance(
                        at_kill=_wake_up_at_kill(fault_env, entry),
                        advanced_epoch=node_a.completed_at.timestamp(),
                    ),
                )
        for dep_td in (td_b, td_c):
            if (
                dep_td is None
                or dep_td.task_row.enqueued_at is None
                or dep_td.task_row.enqueued_at.timestamp() <= t_kill_wall
                or len(dep_td.attempts) != 1
            ):
                held_dependents_enqueued_after_kill = False

    expected_total_tasks = WORKFLOW_COUNT * NODES_PER_DIAMOND
    obs = L38Observation(
        workflow_count=WORKFLOW_COUNT,
        expected_total_tasks=expected_total_tasks,
        observed_total_tasks=len(test_task_details),
        latency_toxic_proven=latency_toxic_proven,
        pre_kill_between_phases_count=len(pre_kill_held_wf_ids),
        post_kill_between_phases_count=len(post_kill_held_wf_ids),
        worker_exit_code=worker_exit_code,
        completed_workflows=completed_workflows,
        output_mismatch_count=len(output_mismatches),
        failed_task_count=failed_task_count,
        held_step_a_single_attempt=held_step_a_single_attempt,
        held_phase2_completed_after_kill=held_phase2_completed_after_kill,
        held_advances=tuple(held_advances),
        held_dependents_enqueued_after_kill=held_dependents_enqueued_after_kill,
        reaper_running_after=reaper_running_after,
    )
    decision = decide_l38_verdict(obs)

    record = RowRecord(
        row='L38',
        fault=fault_label,
        invariant=invariant_label,
        clients='Python',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{completed_workflows}/{WORKFLOW_COUNT} workflows COMPLETED '
            f'(tasks={len(test_task_details)}/{expected_total_tasks}, '
            f'held_pre_kill={len(pre_kill_held_wf_ids)}, '
            f'inconclusive_gate={decision.reason}, '
            f'hold_wait_s={round(hold_wait_elapsed_s, 2)}/{round(hold_wait_bound_s, 2)}, '
            f'held_post_kill={len(post_kill_held_wf_ids)}, '
            f'worker_exit={worker_exit_code}, '
            f'advance_delays_s={observed_advance_delays_s}, '
            f'reaper_up={reaper_running_after}, '
            f'elapsed_s={round(t_done - started, 2)})'
        ),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'profile': fault_env.timing.name,
            'hold_latency_ms': hold_latency_ms,
            'latency_toxic_proven': latency_toxic_proven,
            'hold_wait_bound_s': round(hold_wait_bound_s, 3),
            'hold_wait_elapsed_s': round(hold_wait_elapsed_s, 3),
            'inconclusive_gate': decision.reason,
            'pre_kill_held_wf_ids': pre_kill_held_wf_ids,
            'post_kill_held_wf_ids': post_kill_held_wf_ids,
            'pre_kill_phase2_pending_diag': pre_kill_phase2_pending_diag,
            'post_kill_phase2_pending_diag': post_kill_phase2_pending_diag,
            'worker_exit_code': worker_exit_code,
            't_kill_wall': round(t_kill_wall, 6),
            'observed_advance_delays_s': observed_advance_delays_s,
            'wake_ups_at_kill': {wid: repr(entry) for wid, entry in entries_at_kill.items()},
            'held_advances': [repr(advance) for advance in held_advances],
            'held_phase2_diagnostics': held_phase2_diagnostics,
            'held_step_a_single_attempt': held_step_a_single_attempt,
            'held_phase2_completed_after_kill': held_phase2_completed_after_kill,
            'held_dependents_enqueued_after_kill': held_dependents_enqueued_after_kill,
            'completed_workflows': completed_workflows,
            'observed_total_tasks': len(test_task_details),
            'expected_total_tasks': expected_total_tasks,
            'failed_task_count': failed_task_count,
            'output_mismatches': output_mismatches,
            'reaper_running_after': reaper_running_after,
        },
    )
    final_exit_expectation = (
        ExitExpectation.CLEAN_STOP
        if decision.verdict is not Verdict.INCONCLUSIVE
        else ExitExpectation.CLEAN_OR_FAIL_CLOSED
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=all_wf_task_ids,
        expected_workflow_ids=[*warmup_wf_ids, *workflow_ids],
        reaper_settle_s=fault_env.timing.check_interval_s + REAPER_SETTLE_MARGIN_S,
        final_exit_expectation=final_exit_expectation,
    )
