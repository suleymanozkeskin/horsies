"""Tier 2 fault row: synchronous replication under live load across a lost standby.

Steady work runs on live workers while the synchronous standby is lost twice:
first by stopping ``pg-standby`` and then by disabling the ``pg-repl`` proxy.
During each hold, staged gated task ends and a gated durable workflow advance
must cancel their ``SyncRep`` commits inside the stated end-write deadline,
producer sends and workflow starts must return typed outcomes inside their
caller deadline, and live workers must stay alive. After each return the staged
work completes once. A final fenced failover to the promoted standby checks that
every acknowledged send and start survives with its exact result and passes the
shared invariants and the history check.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.config import ProfileTiming
from faults.tier1.harness.db import (
    ensure_external_tables,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.public_api import (
    db_uuid_of,
    read_task_detail,
    read_workflow_detail,
    wait_task_detail,
    wait_workflow_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.app import instance as tier2_instance
from faults.tier2.harness.observations import wait_held_ends_zero
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    SyncRepWaiterSample,
    SyncRepWaiterTracker,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_sync_standby_absent,
    is_synchronous_primary_ready,
    parse_sync_rep_waiter_sample,
    promote_standby,
    wait_sync_standby_absent,
    wait_sync_standby_ready,
)
from faults.tier2.harness.verdicts import (
    L27_PRODUCER_STATEMENT_BOUND_S,
    SyncReplicationLoadBounds,
    SyncReplicationLoadObservation,
    SyncReplicationWaiterPhaseObservation,
    decide_sync_replication_load_verdict,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    STANDBY_READY_TIMEOUT_S,
    STANDBY_UPSTREAM,
    SYNC_READY_TIMEOUT_S,
    Tier2FaultEnv,
)

ALL_PROXIES_TO_CLIENT: Final[tuple[str, ...]] = (
    'worker-pg',
    'producer-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
)
STANDBY_STOP_VERIFY_TIMEOUT_S: Final = 20.0
PRIMARY_KILL_WAIT_S: Final = 15.0
PROMOTE_WAIT_S: Final = 30
MARKER_TIMEOUT_S: Final = 45.0
POLL_S: Final = 0.05
SAMPLE_POLL_S: Final = 0.05
WAITER_DEADLINE_CHECK_SLACK_S: Final = 0.2
WAITER_LOWER_TOLERANCE_S: Final = 0.45
WORST_END_AFTER_DEADLINE_S: Final = 10.0
LOAD_CALL_RETURN_ALLOWANCE_S: Final = 10.0
# The wait of a load call for a connection. The bound of its statement is `L27_PRODUCER_STATEMENT_BOUND_S`.
LOAD_ACQUIRE_TIMEOUT_S: Final = 1.0
HOLD_EXTRA_S: Final = 1.5
STAGED_TASKS_PER_PHASE: Final = 2
SEND_INTERVAL_S: Final = 0.2
START_INTERVAL_S: Final = 0.7
STAGED_TIMEOUT_S: Final = 60.0
READ_TIMEOUT_S: Final = 60.0
LOAD_POOL_SIZE: Final = 8

_SYNC_REP_WAITERS_SQL: Final = """
WITH sample AS (
    SELECT (EXTRACT(EPOCH FROM now()) * 1000000)::bigint AS server_now_us
)
SELECT s.server_now_us, a.pid,
       (EXTRACT(EPOCH FROM a.query_start) * 1000000)::bigint AS query_start_us,
       COALESCE(a.query, '') AS query,
       COALESCE(EXISTS (
           SELECT 1
           FROM pg_locks l
           JOIN pg_class c ON c.oid = l.relation
           WHERE l.pid = a.pid
             AND l.locktype = 'relation'
             AND c.relname LIKE 'perennial_task_run_ends%%'
       ), false) AS is_end_write
FROM sample s
LEFT JOIN pg_stat_activity a
  ON a.datname = current_database()
 AND a.pid <> pg_backend_pid()
 AND a.wait_event = 'SyncRep'
 AND a.application_name = ANY(%s)
ORDER BY a.query_start NULLS LAST, a.pid NULLS LAST
"""

_PRODUCER_WAITERS_SQL: Final = """
WITH sample AS (
    SELECT (EXTRACT(EPOCH FROM now()) * 1000000)::bigint AS server_now_us
)
SELECT s.server_now_us, a.pid,
       (EXTRACT(EPOCH FROM a.query_start) * 1000000)::bigint AS query_start_us,
       COALESCE(a.query, '') AS query
FROM sample s
LEFT JOIN pg_stat_activity a
  ON a.datname = current_database()
 AND a.pid <> pg_backend_pid()
 AND a.wait_event = 'SyncRep'
 AND a.application_name = %s
ORDER BY a.query_start NULLS LAST, a.pid NULLS LAST
"""


@dataclass(slots=True)
class _LoadOutcomes:
    """Mutable record of steady load calls and acknowledged runs."""

    task_refs: dict[str, tuple[Any, str]]
    workflow_refs: dict[str, tuple[Any, str]]
    send_outcomes: int = 0
    send_unexpected: int = 0
    start_outcomes: int = 0
    start_unexpected: int = 0
    max_call_s: float = 0.0
    errors: list[str] = field(default_factory=list)


def _hold_s(timing: ProfileTiming) -> float:
    """How long the standby stays away: past the end of every waiter, a worker end and a producer call.

    The workers of the fast profile stop themselves before a producer call ends. There the hold covers only the worker
    ends, and the row reports `producer_waiters_not_proven`.
    """
    after_deadline_s = WORST_END_AFTER_DEADLINE_S + HOLD_EXTRA_S
    every_waiter_s = max(timing.runner_heartbeat_s, L27_PRODUCER_STATEMENT_BOUND_S) + after_deadline_s
    if every_waiter_s < timing.fail_closed_window_s:
        return every_waiter_s
    return timing.runner_heartbeat_s + after_deadline_s


def _make_load_app(url: str, definitions: perennial.Definitions) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(
            url=url,
            pool_size=LOAD_POOL_SIZE,
            acquire_timeout=timedelta(seconds=LOAD_ACQUIRE_TIMEOUT_S),
        ),
        give_up_after=timedelta(0),
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'load app create refused: {created.error}')
    return created.value


def _make_read_app(url: str, definitions: perennial.Definitions, *, pool_size: int = 4) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=url, pool_size=pool_size),
        give_up_after=timedelta(0),
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'read app create refused: {created.error}')
    return created.value


def _sample_waiters(
    cur: psycopg.Cursor[tuple[object, ...]],
) -> tuple[SyncRepWaiterSample, SyncRepWaiterSample]:
    cur.execute(_SYNC_REP_WAITERS_SQL, (['fault_worker', 'fault_reaper'],))
    rows = cur.fetchall()
    if not rows:
        raise ValueError('empty SyncRep waiter sample')
    server_now_us = rows[0][0]
    end_rows = [row for row in rows if row[1] is not None and bool(row[4])]
    worker_sample = parse_sync_rep_waiter_sample(
        ((server_now_us, None, None, ''), *[(row[0], row[1], row[2], row[3]) for row in end_rows]),
    )
    cur.execute(_PRODUCER_WAITERS_SQL, ('fault_producer_proxy',))
    producer_rows = cur.fetchall()
    return (
        worker_sample,
        parse_sync_rep_waiter_sample(producer_rows),
    )


def _waiter_phase_observation(
    worker: SyncRepWaiterTracker,
    producer: SyncRepWaiterTracker,
    *,
    bounds: SyncReplicationLoadBounds,
) -> SyncReplicationWaiterPhaseObservation:
    worker_summary = worker.summarize(
        deadline_s=bounds.end_write_deadline_s,
        lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
        worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
    )
    producer_summary = producer.summarize(
        deadline_s=bounds.producer_deadline_s,
        lower_tolerance_s=bounds.waiter_deadline_lower_tolerance_s,
        worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
    )
    waits = (*worker_summary.wait_durations_s, *producer_summary.wait_durations_s)
    return SyncReplicationWaiterPhaseObservation(
        worker_samples=worker_summary.sample_count,
        worker_cancelled_bounded=worker_summary.bounded_cancelled_waiters_count,
        worker_cancelled_too_early=worker_summary.ended_too_early_count,
        worker_exceeded_deadline=worker_summary.exceeded_deadline_plus_e_count,
        producer_samples=producer_summary.sample_count,
        producer_cancelled_bounded=producer_summary.bounded_cancelled_waiters_count,
        producer_cancelled_too_early=producer_summary.ended_too_early_count,
        producer_exceeded_deadline=producer_summary.exceeded_deadline_plus_e_count,
        max_waiter_wait_s=max(waits) if waits else None,
    )


async def _sender_loop(
    load_app: perennial.AsyncPerennial,
    outcomes: _LoadOutcomes,
    stop: asyncio.Event,
    *,
    run_prefix: str,
) -> None:
    index = 0
    while not stop.is_set():
        label = f'{run_prefix}_send_{index}'
        index += 1
        started = time.monotonic()
        try:
            outcome = await load_app.send(tier1_instance.fault_echo, {'label': label})
        except Exception as exc:
            outcomes.send_unexpected += 1
            outcomes.errors.append(f'send {label}: {type(exc).__name__}: {exc}')
        else:
            elapsed = time.monotonic() - started
            outcomes.max_call_s = max(outcomes.max_call_s, elapsed)
            outcomes.send_outcomes += 1
            match outcome:
                case perennial.Sent(run=run):
                    tid = db_uuid_of(run)
                    if tid not in outcomes.task_refs:
                        outcomes.task_refs[tid] = (run, label)
                case perennial.NotSent() | perennial.MaybeSent():
                    pass
                case other:
                    outcomes.send_unexpected += 1
                    outcomes.errors.append(f'send {label}: unexpected {other!r}')
        try:
            await asyncio.wait_for(stop.wait(), timeout=SEND_INTERVAL_S)
        except TimeoutError:
            pass


async def _starter_loop(
    load_app: perennial.AsyncPerennial,
    outcomes: _LoadOutcomes,
    stop: asyncio.Event,
    *,
    run_prefix: str,
) -> None:
    index = 0
    while not stop.is_set():
        label = f'{run_prefix}_start_{index}'
        index += 1
        started = time.monotonic()
        try:
            outcome = await load_app.start(
                tier2_instance.fault_l26_pair,
                tier2_instance.L26PairInput(
                    run_id=run_prefix,
                    wf_label=label,
                    step_b_gate='',
                    hold_timeout_s=30.0,
                ),
            )
        except Exception as exc:
            outcomes.start_unexpected += 1
            outcomes.errors.append(f'start {label}: {type(exc).__name__}: {exc}')
        else:
            elapsed = time.monotonic() - started
            outcomes.max_call_s = max(outcomes.max_call_s, elapsed)
            outcomes.start_outcomes += 1
            match outcome:
                case perennial.Started(run=run):
                    wid = db_uuid_of(run)
                    if wid not in outcomes.workflow_refs:
                        outcomes.workflow_refs[wid] = (run, label)
                case perennial.NotStarted() | perennial.MaybeStarted():
                    pass
                case other:
                    outcomes.start_unexpected += 1
                    outcomes.errors.append(f'start {label}: unexpected {other!r}')
        try:
            await asyncio.wait_for(stop.wait(), timeout=START_INTERVAL_S)
        except TimeoutError:
            pass


async def _stage_gated_work(
    tier2_env: Tier2FaultEnv,
    *,
    run_id: str,
    phase_tag: str,
    stage_index: int,
    accepted_tasks: dict[str, tuple[Any, str]],
    accepted_workflows: dict[str, tuple[Any, str]],
) -> tuple[list[str], list[str], str, str]:
    """Stage started/end-gated tasks and one gated diamond workflow; wait ready markers."""
    case_ids: list[str] = []
    task_gates: list[str] = []
    for index in range(STAGED_TASKS_PER_PHASE):
        cid = f'{run_id}_{phase_tag}_task_{stage_index}_{index}'
        case_ids.append(cid)
        task_gates.append(f'{cid}_go')
    for cid in case_ids:
        sent = await tier2_instance.app.send(
            tier1_instance.fault_l1_finalize,
            {'run_id': run_id, 'case_id': cid, 'hold_timeout_s': 60.0},
        )
        if not isinstance(sent, perennial.Sent):
            raise RuntimeError(f'staged task send refused: {sent}')
        tid = db_uuid_of(sent.run)
        accepted_tasks[tid] = (sent.run, f'l1_ok:{cid}')
        await tier2_env.wait_marker_async(run_id, f'{cid}_ready.json', timeout_s=MARKER_TIMEOUT_S)
    wf_label = f'{run_id}_{phase_tag}_wf_{stage_index}'
    step_a_gate = f'{wf_label}_a_go'
    started = await tier2_instance.app.start(
        tier2_instance.fault_l24_diamond,
        tier2_instance.L24DiamondInput(
            run_id=run_id,
            wf_label=wf_label,
            step_a_gate=step_a_gate,
            hold_timeout_s=60.0,
        ),
    )
    if not isinstance(started, perennial.Started):
        raise RuntimeError(f'staged workflow start refused: {started}')
    accepted_workflows[db_uuid_of(started.run)] = (started.run, wf_label)
    await tier2_env.wait_marker_async(run_id, f'{wf_label}_A_ready.json', timeout_s=MARKER_TIMEOUT_S)
    return case_ids, task_gates, wf_label, step_a_gate


async def _wait_staged_completions(
    read_app: perennial.AsyncPerennial,
    *,
    accepted_tasks: dict[str, tuple[Any, str]],
    case_ids: list[str],
    workflow_label: str,
    accepted_workflows: dict[str, tuple[Any, str]],
) -> tuple[int, bool]:
    tasks_ok = 0
    for cid in case_ids:
        tid = next(tid for tid, (_, label) in accepted_tasks.items() if label == f'l1_ok:{cid}')
        ref = accepted_tasks[tid][0]
        try:
            detail = await wait_task_detail(read_app, tid, timeout_s=STAGED_TIMEOUT_S)
            read = await read_app.wait(ref, max_wait=timedelta(seconds=2))
        except TimeoutError:
            continue
        if (
            detail.task_row.status == 'COMPLETED'
            and len(detail.attempts) == 1
            and isinstance(read, perennial.Completed)
            and read.value == f'l1_ok:{cid}'
        ):
            tasks_ok += 1
    wf_ok = False
    wf_entry = next(
        ((wid, ref) for wid, (ref, label) in accepted_workflows.items() if label == workflow_label),
        None,
    )
    if wf_entry is not None:
        wid, ref = wf_entry
        try:
            _, detail = await wait_workflow_handle_detail(read_app, ref, timeout_s=STAGED_TIMEOUT_S)
        except TimeoutError:
            detail = None
        if detail is not None and detail.run.status == 'COMPLETED':
            wf_ok = True
    return tasks_ok, wf_ok


def _sample_loop_sync(
    db_url: str,
    *,
    hold_s: float,
    worker_tracker: SyncRepWaiterTracker,
    producer_tracker: SyncRepWaiterTracker,
) -> int:
    sample_failures = 0
    deadline = time.monotonic() + hold_s
    try:
        with psycopg.connect(db_url, connect_timeout=5, autocommit=True) as conn:
            while time.monotonic() < deadline:
                try:
                    with conn.cursor() as cur:
                        worker_sample, producer_sample = _sample_waiters(cur)
                    worker_tracker.record_sample(worker_sample)
                    producer_tracker.record_sample(producer_sample)
                except psycopg.Error:
                    sample_failures += 1
                time.sleep(SAMPLE_POLL_S)
    except psycopg.Error:
        return sample_failures + 1
    return sample_failures


async def _wait_held_ends_drained(tier2_env: Tier2FaultEnv) -> bool:
    clients = (
        WorkerMetricsClient(tier2_env.worker_metrics_url, timeout_s=1.0),
        WorkerMetricsClient(tier2_env.reaper_metrics_url, timeout_s=1.0),
    )
    for client in clients:
        result = await wait_held_ends_zero(client, timeout_s=15.0, poll_s=0.1)
        if result.held_ends != 0:
            return False
    return True


async def _sample_phase(
    tier2_env: Tier2FaultEnv,
    *,
    bounds: SyncReplicationLoadBounds,
) -> tuple[SyncRepWaiterTracker, SyncRepWaiterTracker, int]:
    worker_tracker = SyncRepWaiterTracker(query_substring='')
    producer_tracker = SyncRepWaiterTracker(query_substring='')
    sample_failures = await asyncio.to_thread(
        _sample_loop_sync,
        tier2_env.primary_direct_db_url,
        hold_s=bounds.hold_s,
        worker_tracker=worker_tracker,
        producer_tracker=producer_tracker,
    )
    return worker_tracker, producer_tracker, sample_failures


def _lsn_caught_up(primary_db: str, standby_db: str, *, timeout_s: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(primary_db, autocommit=True, connect_timeout=5) as pconn:
            with pconn.cursor() as cur:
                cur.execute('SELECT pg_current_wal_flush_lsn()::text')
                row = cur.fetchone()
        if row is not None and row[0] is not None:
            with psycopg.connect(standby_db, autocommit=True, connect_timeout=5) as sconn:
                with sconn.cursor() as cur:
                    cur.execute('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (str(row[0]),))
                    reached = cur.fetchone()
            if reached is not None and bool(reached[0]):
                return True
        time.sleep(0.2)
    return False


async def _verify_history(
    db_url: str,
    *,
    task_ids: list[str],
    workflow_ids: list[str],
) -> bool:
    if not task_ids and not workflow_ids:
        return True
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            if task_ids:
                cur.execute(
                    'SELECT COUNT(*)::int, COUNT(DISTINCT id)::int FROM perennial.perennial_task_runs '
                    'WHERE id = ANY(%s::uuid[])',
                    (task_ids,),
                )
                row = cur.fetchone()
                if row is None or int(row[0]) != len(task_ids) or int(row[1]) != len(task_ids):
                    return False
                cur.execute(
                    'SELECT COUNT(*)::int FROM perennial.perennial_task_run_ends '
                    'WHERE task_run_id = ANY(%s::uuid[])',
                    (task_ids,),
                )
                row = cur.fetchone()
                if row is None or int(row[0]) != len(task_ids):
                    return False
            if workflow_ids:
                cur.execute(
                    'SELECT COUNT(*)::int FROM perennial.perennial_workflow_runs '
                    'WHERE id = ANY(%s::uuid[]) AND ended_at IS NOT NULL',
                    (workflow_ids,),
                )
                row = cur.fetchone()
                if row is None or int(row[0]) != len(workflow_ids):
                    return False
                cur.execute(
                    'SELECT COUNT(*)::int FROM perennial.perennial_task_runs t '
                    'WHERE t.workflow_run_id = ANY(%s::uuid[]) '
                    'AND NOT EXISTS (SELECT 1 FROM perennial.perennial_task_run_ends e '
                    'WHERE e.task_run_id = t.id)',
                    (workflow_ids,),
                )
                row = cur.fetchone()
                if row is None or int(row[0]) != 0:
                    return False
    return True


@pytest.mark.fault_row('B1')
@pytest.mark.asyncio(loop_scope='session')
async def test_sync_standby_loss_and_proxy_cut_under_live_load(
    tier2_env: Tier2FaultEnv,
) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = SyncReplicationLoadBounds(
        end_write_deadline_ms=timing.runner_heartbeat_interval_ms,
        end_write_deadline_s=timing.runner_heartbeat_s,
        producer_deadline_s=L27_PRODUCER_STATEMENT_BOUND_S,
        waiter_deadline_lower_tolerance_s=WAITER_LOWER_TOLERANCE_S,
        worst_end_after_deadline_s=WORST_END_AFTER_DEADLINE_S,
        load_call_return_allowance_s=LOAD_CALL_RETURN_ALLOWANCE_S,
        hold_s=_hold_s(timing),
    )
    run_id = tier2_env.new_run_id('sync_load')
    primary_db = tier2_env.primary_direct_db_url
    standby_db = tier2_env.standby_direct_db_url
    producer_url = tier2_env.producer_proxy_db_url
    tier2_env.reset_fault_state()
    definitions = tier2_instance.build_definitions()

    setup_error: str | None = None
    post_fault_error: str | None = None
    fault_phase_started = False
    cleanup_errors: list[str] = []
    load_app: perennial.AsyncPerennial | None = None
    read_app: perennial.AsyncPerennial | None = None
    verify_app: perennial.AsyncPerennial | None = None
    stop_event = asyncio.Event()
    load_tasks: list[asyncio.Task[None]] = []
    outcomes = _LoadOutcomes(task_refs={}, workflow_refs={})
    accepted_tasks: dict[str, tuple[Any, str]] = {}
    accepted_workflows: dict[str, tuple[Any, str]] = {}
    worker_base: Any = None
    reaper_base: Any = None
    pre_timeline = 0

    sync_ready_before = False
    standby_stopped_proven = False
    standby_absent_during_stop_hold = False
    standby_returned_after_stop = False
    proxy_cut_proven = False
    proxy_absent_during_cut_hold = False
    proxy_returned_after_cut = False
    stopped_phase = SyncReplicationWaiterPhaseObservation(0, 0, 0, 0, 0, 0, 0, 0, None)
    cut_phase = SyncReplicationWaiterPhaseObservation(0, 0, 0, 0, 0, 0, 0, 0, None)
    stopped_tasks_done = 0
    stopped_wf_done = False
    cut_tasks_done = 0
    cut_wf_done = False
    sample_failures_total = 0
    workers_alive_zero_restarts = False
    primary_killed_fenced = False
    standby_promoted_new_timeline = False
    acked_tasks_preserved = 0
    acked_workflows_preserved = 0
    acknowledged_results_exact = False
    history_check_passed = False

    try:
        try:
            for svc in ('worker', 'reaper', 'scheduler-l19', 'worker-l12', 'worker-l41', 'pgbouncer-l41'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            repointed = await asyncio.to_thread(tier2_env.repoint_all_to_primary)
            if not repointed:
                raise RuntimeError('failed to repoint all proxies to primary')
            tier2_env.active_direct_db_url = primary_db
            await asyncio.to_thread(set_current_database_idle_timeout, primary_db)
            await asyncio.to_thread(ensure_external_tables, primary_db)
            snap = await asyncio.to_thread(fetch_sync_replication_snapshot, primary_db)
            sync_ready_before = is_synchronous_primary_ready(
                snap,
                standby_app_name=SYNC_STANDBY_APP_NAME,
                expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
            )
            _, pre_timeline = await asyncio.to_thread(fetch_node_role_and_timeline, primary_db)
            if not sync_ready_before:
                raise RuntimeError(f'sync replication precondition not ready: {snap}')
            await tier2_env.start_worker_ready()
            await tier2_env.start_reaper_ready()
            worker_base = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            reaper_base = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
            load_app = _make_load_app(producer_url, definitions)
            read_app = _make_read_app(producer_url, definitions)
            warm = await load_app.ops.health()
            if not isinstance(warm, perennial.Found):
                raise RuntimeError(f'load app health read failed: {warm}')
        except Exception as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            assert load_app is not None and read_app is not None
            tier2_env.mark_fault_injected(
                f'B1 synchronous standby stopped then proxy-cut under live load '
                f'(end_deadline={bounds.end_write_deadline_ms}ms, hold={bounds.hold_s:g}s)',
            )
            fault_phase_started = True
            try:
                stop_event.clear()
                load_tasks = [
                    asyncio.create_task(_sender_loop(load_app, outcomes, stop_event, run_prefix=run_id)),
                    asyncio.create_task(_starter_loop(load_app, outcomes, stop_event, run_prefix=run_id)),
                ]

                # Phase 1: stop the synchronous standby.
                case_ids, task_gates, wf_label, wf_gate = await _stage_gated_work(
                    tier2_env,
                    run_id=run_id,
                    phase_tag='stop',
                    stage_index=1,
                    accepted_tasks=accepted_tasks,
                    accepted_workflows=accepted_workflows,
                )
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
                absent_snap = await asyncio.to_thread(
                    wait_sync_standby_absent,
                    primary_db,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                    timeout_s=STANDBY_STOP_VERIFY_TIMEOUT_S,
                    poll_s=0.2,
                )
                standby_stopped_proven = absent_snap is not None
                for gate in task_gates:
                    tier2_env.write_gate(run_id, gate)
                tier2_env.write_gate(run_id, wf_gate)
                worker_tr, producer_tr, stop_failures = await _sample_phase(
                    tier2_env,
                    bounds=bounds,
                )
                sample_failures_total += stop_failures
                stopped_phase = _waiter_phase_observation(worker_tr, producer_tr, bounds=bounds)
                hold_snap = await asyncio.to_thread(fetch_sync_replication_snapshot, primary_db)
                standby_absent_during_stop_hold = is_sync_standby_absent(
                    hold_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-standby')
                await asyncio.to_thread(wait_postgres, standby_db, timeout_s=STANDBY_READY_TIMEOUT_S)
                return_snap = await asyncio.to_thread(
                    wait_sync_standby_ready,
                    primary_db,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    timeout_s=SYNC_READY_TIMEOUT_S,
                )
                standby_returned_after_stop = is_synchronous_primary_ready(
                    return_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                stopped_tasks_done, stopped_wf_done = await _wait_staged_completions(
                    read_app,
                    accepted_tasks=accepted_tasks,
                    case_ids=case_ids,
                    workflow_label=wf_label,
                    accepted_workflows=accepted_workflows,
                )
                if not await _wait_held_ends_drained(tier2_env):
                    raise RuntimeError('held ends did not drain after the standby returned')

                # Phase 2: cut the standby by disabling the replication proxy.
                case_ids, task_gates, wf_label, wf_gate = await _stage_gated_work(
                    tier2_env,
                    run_id=run_id,
                    phase_tag='cut',
                    stage_index=2,
                    accepted_tasks=accepted_tasks,
                    accepted_workflows=accepted_workflows,
                )
                await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, 'pg-repl', False)
                proxy = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, 'pg-repl')
                proxy_cut_proven = not bool(proxy.get('enabled', True))
                absent_snap = await asyncio.to_thread(
                    wait_sync_standby_absent,
                    primary_db,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                    timeout_s=STANDBY_STOP_VERIFY_TIMEOUT_S,
                    poll_s=0.2,
                )
                proxy_cut_proven = proxy_cut_proven and absent_snap is not None
                for gate in task_gates:
                    tier2_env.write_gate(run_id, gate)
                tier2_env.write_gate(run_id, wf_gate)
                cut_worker_tr, cut_producer_tr, cut_failures = await _sample_phase(
                    tier2_env,
                    bounds=bounds,
                )
                sample_failures_total += cut_failures
                cut_phase = _waiter_phase_observation(cut_worker_tr, cut_producer_tr, bounds=bounds)
                cut_hold_snap = await asyncio.to_thread(fetch_sync_replication_snapshot, primary_db)
                proxy_absent_during_cut_hold = is_sync_standby_absent(
                    cut_hold_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, 'pg-repl', True)
                proxy_back = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, 'pg-repl')
                proxy_enabled_back = bool(proxy_back.get('enabled', False))
                cut_return_snap = await asyncio.to_thread(
                    wait_sync_standby_ready,
                    primary_db,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    timeout_s=SYNC_READY_TIMEOUT_S,
                )
                proxy_returned_after_cut = proxy_enabled_back and is_synchronous_primary_ready(
                    cut_return_snap,
                    standby_app_name=SYNC_STANDBY_APP_NAME,
                    expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
                )
                cut_tasks_done, cut_wf_done = await _wait_staged_completions(
                    read_app,
                    accepted_tasks=accepted_tasks,
                    case_ids=case_ids,
                    workflow_label=wf_label,
                    accepted_workflows=accepted_workflows,
                )
                if not await _wait_held_ends_drained(tier2_env):
                    raise RuntimeError('held ends did not drain after the proxy returned')

                # Stop load and let all acknowledged steady work settle before failover.
                stop_event.set()
                await asyncio.gather(*load_tasks, return_exceptions=True)
                load_tasks = []
                worker_end = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
                reaper_end = await asyncio.to_thread(tier2_env.docker.inspect, 'reaper')
                workers_alive_zero_restarts = (
                    worker_end.running
                    and reaper_end.running
                    and worker_end.started_at == worker_base.started_at
                    and reaper_end.started_at == reaper_base.started_at
                    and worker_end.restart_count == 0
                    and reaper_end.restart_count == 0
                )
                for tid, (ref, expected) in list(outcomes.task_refs.items()):
                    try:
                        detail = await wait_task_detail(read_app, tid, timeout_s=READ_TIMEOUT_S)
                        read = await read_app.wait(ref, max_wait=timedelta(seconds=2))
                    except TimeoutError:
                        continue
                    if (
                        detail.task_row.status == 'COMPLETED'
                        and len(detail.attempts) == 1
                        and isinstance(read, perennial.Completed)
                        and read.value == expected
                    ):
                        accepted_tasks[tid] = (ref, expected)
                for wid, (ref, expected) in list(outcomes.workflow_refs.items()):
                    try:
                        _, detail = await wait_workflow_handle_detail(
                            read_app,
                            ref,
                            timeout_s=READ_TIMEOUT_S,
                        )
                    except TimeoutError:
                        continue
                    if detail.run.status == 'COMPLETED':
                        accepted_workflows[wid] = (ref, expected)

                # Fenced failover to the synchronous standby after it caught up.
                caught_up = await asyncio.to_thread(_lsn_caught_up, primary_db, standby_db)
                if not caught_up:
                    raise RuntimeError('synchronous standby did not catch up before failover')
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'worker')
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'reaper')
                await asyncio.to_thread(
                    tier2_env.docker.kill,
                    'pg-primary',
                    signal_name='SIGKILL',
                    allow_not_running=False,
                )
                primary_state = await asyncio.to_thread(
                    tier2_env.docker.wait_exit,
                    'pg-primary',
                    timeout_s=PRIMARY_KILL_WAIT_S,
                )
                primary_killed_fenced = (
                    primary_state is not None
                    and not primary_state.running
                    and primary_state.restart_count == 0
                )
                promoted_ok, new_timeline = await asyncio.to_thread(
                    promote_standby,
                    standby_db,
                    wait_seconds=PROMOTE_WAIT_S,
                )
                await asyncio.to_thread(wait_postgres, standby_db, timeout_s=STANDBY_READY_TIMEOUT_S)
                post_recovery, post_timeline = await asyncio.to_thread(
                    fetch_node_role_and_timeline,
                    standby_db,
                )
                standby_promoted_new_timeline = (
                    promoted_ok
                    and not post_recovery
                    and post_timeline > pre_timeline
                )
                tier2_env.active_direct_db_url = standby_db
                repointed_after = await asyncio.to_thread(
                    tier2_env.repoint_proxies,
                    ALL_PROXIES_TO_CLIENT,
                    upstream=STANDBY_UPSTREAM,
                    enabled=True,
                )
                if not repointed_after:
                    raise RuntimeError('failed to repoint proxies to the promoted standby')
                verify_app = _make_read_app(producer_url, definitions, pool_size=8)
                exact_all = True
                for tid, (ref, expected) in accepted_tasks.items():
                    try:
                        detail = await read_task_detail(verify_app, tid)
                        read = await verify_app.wait(ref, max_wait=timedelta(seconds=2))
                    except Exception:
                        exact_all = False
                        continue
                    if (
                        detail is not None
                        and detail.task_row.status == 'COMPLETED'
                        and len(detail.attempts) == 1
                        and isinstance(read, perennial.Completed)
                        and read.value == expected
                    ):
                        acked_tasks_preserved += 1
                    else:
                        exact_all = False
                for wid, (ref, _label) in accepted_workflows.items():
                    try:
                        found = await read_workflow_detail(verify_app, wid)
                        read = await verify_app.wait(ref, max_wait=timedelta(seconds=2))
                    except Exception:
                        continue
                    if (
                        found is not None
                        and found.run.status == 'COMPLETED'
                        and isinstance(read, perennial.Completed)
                    ):
                        acked_workflows_preserved += 1
                acknowledged_results_exact = exact_all
                history_check_passed = await _verify_history(
                    standby_db,
                    task_ids=list(accepted_tasks),
                    workflow_ids=list(accepted_workflows),
                )
            except Exception as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        stop_event.set()
        if load_tasks:
            await asyncio.gather(*load_tasks, return_exceptions=True)
        for app_obj in (verify_app, read_app, load_app):
            if app_obj is not None:
                try:
                    await app_obj.close()
                except CLEANUP_OPERATIONAL_ERRORS as exc:
                    cleanup_errors.append(f'close app: {type(exc).__name__}: {exc}')
        for svc in ('worker', 'reaper'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'stop {svc}: {type(exc).__name__}: {exc}')

    obs = SyncReplicationLoadObservation(
        bounds=bounds,
        sync_ready_before_faults=sync_ready_before,
        standby_stopped_proven=standby_stopped_proven,
        standby_absent_during_stop_hold=standby_absent_during_stop_hold,
        standby_returned_after_stop=standby_returned_after_stop,
        proxy_cut_proven=proxy_cut_proven,
        proxy_stuck_absent_during_cut_hold=proxy_absent_during_cut_hold,
        proxy_returned_after_cut=proxy_returned_after_cut,
        stopped_phase=stopped_phase,
        cut_phase=cut_phase,
        staged_tasks_per_phase=STAGED_TASKS_PER_PHASE,
        stopped_staged_tasks_completed=stopped_tasks_done,
        stopped_staged_workflow_completed=stopped_wf_done,
        cut_staged_tasks_completed=cut_tasks_done,
        cut_staged_workflow_completed=cut_wf_done,
        load_send_outcomes=outcomes.send_outcomes,
        load_send_unexpected=outcomes.send_unexpected,
        load_start_outcomes=outcomes.start_outcomes,
        load_start_unexpected=outcomes.start_unexpected,
        load_max_call_s=round(outcomes.max_call_s, 4),
        workers_alive_zero_restarts=workers_alive_zero_restarts,
        acknowledged_tasks=len(accepted_tasks),
        acknowledged_workflows=len(accepted_workflows),
        primary_killed_fenced=primary_killed_fenced,
        standby_promoted_new_timeline=standby_promoted_new_timeline,
        acknowledged_tasks_preserved=acked_tasks_preserved,
        acknowledged_workflows_preserved=acked_workflows_preserved,
        acknowledged_results_exact=acknowledged_results_exact,
        history_check_passed=history_check_passed,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_sync_replication_load_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    precondition = (
        'Linux Docker host (Docker socket); PostgreSQL synchronous streaming '
        f'standby ({REQUIRED_SYNC_STANDBY_NAMES!r}); live worker and reaper; '
        f'profile={timing.name} end_write_deadline={bounds.end_write_deadline_ms}ms '
        f'producer_deadline={bounds.producer_deadline_s:g}s'
    )
    record = RowRecord(
        row='B1',
        fault=(
            'synchronous standby stopped, then cut by the pg-repl proxy, held under '
            'steady sends, claims, task ends and durable workflow steps, then returned '
            'and failed over'
        ),
        invariant=(
            'every tracked worker end-write and producer SyncRep waiter cancels within its '
            'stated deadline bounds or returns a typed outcome after the standby returns, no '
            'worker stalls past its bound, no acknowledged write is lost after failover to the '
            'standby, and the shared invariants and history check pass'
        ),
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{decision.verdict.value} ({decision.reason}): '
            f'{decision.fault_proof or setup_error or post_fault_error or ""}'
        ),
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'hold_s': bounds.hold_s,
            'sample_failures': sample_failures_total,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'load_errors': outcomes.errors[:10],
            'verdict_reason': decision.reason,
        },
    )

    try:
        if setup_error is not None:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='B1',
                expected_task_ids=list(accepted_tasks),
                expected_workflow_ids=list(accepted_workflows),
                extra_violations=cleanup_errors,
            )
    finally:
        if cleanup_errors:
            tier2_env.teardown_errors.extend(cleanup_errors)
            pytest.fail(f'B1 cleanup errors: {cleanup_errors}')
