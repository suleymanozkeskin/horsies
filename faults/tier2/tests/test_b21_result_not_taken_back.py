"""Tier 2 fault row B21: a failover does not take back a result that a program read.

The synchronous standby stops, and then the body of a task ends. The commit of its end waits for the standby, and
PostgreSQL shows a commit to other sessions only when that wait ended. A reader asks ``app.wait`` all the time. Then the
primary is killed and the standby is promoted. The new primary does not have the end.

- ``B21``: the core does not cancel the wait, also after the deadline of the end write. So ``app.wait`` never gives
  ``Completed`` before the failover. The worker stores the end that it held once on the new primary.
- ``B21-control``: an operator cancels the wait with ``pg_cancel_backend``. ``app.wait`` gives ``Completed``, and the new
  primary does not have the end: the result is taken back. This proves that the reader of ``B21`` would see the fault.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field, fields
from datetime import timedelta
from enum import Enum
from typing import Final
from uuid import UUID

import psycopg
import pytest

import perennial

from faults.tier1.app.config import ProfileTiming
from faults.tier1.app.instance import app, fault_l1_finalize
from faults.tier1.harness.compat_api import Ok, Succeeded, TaskHandle, is_ok, send_task
from faults.tier1.harness.db import wait_postgres
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.observations import read_task_detail_retry, wait_task_read_bounded
from faults.tier2.harness.replication import (
    DB_CONNECT_TIMEOUT_S,
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    SyncRepWaiterTracker,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_sync_standby_absent,
    is_synchronous_primary_ready,
    promote_standby,
    wait_sync_standby_absent,
)
from faults.tier2.harness.verdicts import (
    B21Observation,
    decide_b21_control_verdict,
    decide_b21_verdict,
    derive_b21_read_s,
    derive_l27_standby_lost_bounds,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    STANDBY_READY_TIMEOUT_S,
    STANDBY_UPSTREAM,
    Tier2FaultEnv,
)
from faults.tier2.tests.test_l27_standby_lost import (
    ALL_PROXIES,
    COMPLETE_TASKS_QUERY_SUBSTRING,
    DIRECT_OBS_POOL_SIZE,
    DIRECT_OBS_POOL_TIMEOUT_S,
    L27_WORKER_APP_NAME,
    MARKER_READY_TIMEOUT_S,
    PRODUCER_PROXIES,
    STANDBY_PROMOTE_WAIT_S,
    STANDBY_STOP_POLL_S,
    STANDBY_STOP_VERIFY_TIMEOUT_S,
    WORKER_PROXIES,
    _build_warm_app,
    _close_app_safely,
    _disable_proxies,
    _kill_and_fence_primary,
    _OPERATIONAL_ERRORS,
    _PreFaultSetupError,
    _sample_waiters_once_on_conn,
)

READ_WAIT: Final = timedelta(seconds=1)
READ_PAUSE_S: Final = 0.2
END_WAIT_TIMEOUT_S: Final = 30.0
# The control reads for this long before the cancel, and at most this long after it.
CONTROL_READ_S: Final = 5.0
CONTROL_COMPLETED_TIMEOUT_S: Final = 15.0

_CANCEL_WAITS_SQL: Final = """
SELECT count(*) FILTER (WHERE pg_cancel_backend(pid))
FROM pg_stat_activity
WHERE wait_event = 'SyncRep' AND application_name = %s
"""


class WhoEndsTheWait(Enum):
    """The two cases of the row."""

    NOBODY = 'B21'
    AN_OPERATOR = 'B21-control'


@dataclass(slots=True)
class _Seen:
    """What the run saw so far; the fields are those of ``B21Observation``."""

    setup_failed: bool = False
    post_fault_error: str | None = None
    pre_sync_primary_ready: bool = False
    standby_stopped_proven: bool = False
    standby_absent_during_reads: bool = False
    end_wait_observed: bool = False
    end_waits_ended: int = 0
    read_s: float = 0.0
    end_write_deadline_s: float = 0.0
    worst_end_after_deadline_s: float = 0.0
    operator_cancels: int = 0
    reads: int = 0
    reads_failed: int = 0
    completed_read_after_s: float | None = None
    primary_killed_fenced: bool = False
    standby_promoted_new_timeline: bool = False
    completed_on_new_primary: bool = False
    final_completed: bool = False
    final_result_exact: bool = False
    final_attempt_count: int = 0
    worker_alive_zero_restarts: bool = False
    cleanup_errors: list[str] = field(default_factory=list)

    def observation(self) -> B21Observation:
        return B21Observation(**{part.name: getattr(self, part.name) for part in fields(B21Observation)})


@dataclass(frozen=True, slots=True)
class _Staged:
    """The task whose body waits at its gate, and the reader on the old primary."""

    handle: TaskHandle
    gate: str
    expected_result: str
    reader: perennial.AsyncPerennial
    primary_timeline: int
    worker_restarts: int


async def _stage(tier2_env: Tier2FaultEnv, run_id: str, seen: _Seen, *, hold_timeout_s: float) -> _Staged:
    snapshot = await asyncio.to_thread(fetch_sync_replication_snapshot, tier2_env.primary_direct_db_url)
    standby_in_recovery, _ = await asyncio.to_thread(fetch_node_role_and_timeline, tier2_env.standby_direct_db_url)
    seen.pre_sync_primary_ready = standby_in_recovery and is_synchronous_primary_ready(
        snapshot,
        standby_app_name=SYNC_STANDBY_APP_NAME,
        expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
    )
    if not seen.pre_sync_primary_ready:
        raise _PreFaultSetupError(f'sync replication not ready: {snapshot}')
    await tier2_env.start_worker_ready()
    worker = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
    case_id = f'{run_id}_end'
    sent = await send_task(fault_l1_finalize, run_id=run_id, case_id=case_id, hold_timeout_s=hold_timeout_s)
    if not is_ok(sent):
        raise _PreFaultSetupError(f'the send of the staged task failed: {sent}')
    await tier2_env.wait_marker_async(run_id, f'{case_id}_ready.json', timeout_s=MARKER_READY_TIMEOUT_S)
    reader = await _build_warm_app(
        tier2_env.primary_direct_db_url,
        pool_size=DIRECT_OBS_POOL_SIZE,
        pool_timeout_seconds=DIRECT_OBS_POOL_TIMEOUT_S,
    )
    return _Staged(
        handle=sent.ok_value,
        gate=f'{case_id}_go',
        expected_result=f'l1_ok:{case_id}',
        reader=reader,
        primary_timeline=snapshot.timeline_id,
        worker_restarts=worker.restart_count,
    )


async def _stop_standby(tier2_env: Tier2FaultEnv, seen: _Seen) -> None:
    await asyncio.to_thread(tier2_env.docker.ensure_stopped, 'pg-standby')
    absent = await asyncio.to_thread(
        wait_sync_standby_absent,
        tier2_env.primary_direct_db_url,
        standby_app_name=SYNC_STANDBY_APP_NAME,
        expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
        timeout_s=STANDBY_STOP_VERIFY_TIMEOUT_S,
        poll_s=STANDBY_STOP_POLL_S,
    )
    seen.standby_stopped_proven = absent is not None


async def _sample_until_the_end_waits(
    conn: psycopg.Connection[tuple[object, ...]],
    tracker: SyncRepWaiterTracker,
    seen: _Seen,
) -> None:
    deadline = time.monotonic() + END_WAIT_TIMEOUT_S
    while time.monotonic() < deadline and not seen.end_wait_observed:
        await _sample(conn, tracker)
        seen.end_wait_observed = tracker.total_waiters_seen > 0
        await asyncio.sleep(READ_PAUSE_S)


async def _sample(conn: psycopg.Connection[tuple[object, ...]], tracker: SyncRepWaiterTracker) -> None:
    sampled = await asyncio.to_thread(
        _sample_waiters_once_on_conn,
        conn,
        query_substrings=(COMPLETE_TASKS_QUERY_SUBSTRING,),
        trackers=(tracker,),
    )
    if not sampled:
        raise RuntimeError('a sample of the sessions that wait for the standby failed')


async def _read_for(
    staged: _Staged,
    seen: _Seen,
    conn: psycopg.Connection[tuple[object, ...]],
    tracker: SyncRepWaiterTracker,
    *,
    started: float,
    seconds: float,
) -> None:
    """Asks for the result until it is there or ``seconds`` passed."""
    until = time.monotonic() + seconds
    while time.monotonic() < until and seen.completed_read_after_s is None:
        answer = await staged.reader.wait(staged.handle.ref, max_wait=READ_WAIT)
        seen.reads += 1
        match answer:
            case perennial.Completed():
                seen.completed_read_after_s = round(time.monotonic() - started, 3)
            case perennial.StillOpen():
                pass
            case perennial.NotRead():
                seen.reads_failed += 1
            case other:
                raise RuntimeError(f'app.wait gave {other!r} for a run whose body returned')
        await _sample(conn, tracker)
        await asyncio.sleep(READ_PAUSE_S)


async def _read_while_the_standby_is_away(
    tier2_env: Tier2FaultEnv,
    staged: _Staged,
    seen: _Seen,
    who: WhoEndsTheWait,
) -> None:
    tracker = SyncRepWaiterTracker(query_substring=COMPLETE_TASKS_QUERY_SUBSTRING)
    conn = await asyncio.to_thread(
        psycopg.connect,
        tier2_env.primary_direct_db_url,
        connect_timeout=DB_CONNECT_TIMEOUT_S,
        autocommit=True,
    )
    try:
        await _sample_until_the_end_waits(conn, tracker, seen)
        started = time.monotonic()
        match who:
            case WhoEndsTheWait.NOBODY:
                await _read_for(staged, seen, conn, tracker, started=started, seconds=seen.read_s)
            case WhoEndsTheWait.AN_OPERATOR:
                await _read_for(staged, seen, conn, tracker, started=started, seconds=CONTROL_READ_S)
                row = await asyncio.to_thread(
                    lambda: conn.execute(_CANCEL_WAITS_SQL, (L27_WORKER_APP_NAME,)).fetchone(),
                )
                seen.operator_cancels = int(str(row[0])) if row is not None else 0
                await _read_for(staged, seen, conn, tracker, started=started, seconds=CONTROL_COMPLETED_TIMEOUT_S)
        seen.end_waits_ended = tracker.summarize(
            deadline_s=seen.end_write_deadline_s,
            lower_tolerance_s=0.0,
            worst_end_after_deadline_s=seen.worst_end_after_deadline_s,
        ).cancelled_waiters_count
    finally:
        await asyncio.to_thread(conn.close)
    after = await asyncio.to_thread(fetch_sync_replication_snapshot, tier2_env.primary_direct_db_url)
    seen.standby_absent_during_reads = is_sync_standby_absent(
        after,
        standby_app_name=SYNC_STANDBY_APP_NAME,
        expected_sync_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
    )


async def _fail_over(tier2_env: Tier2FaultEnv, staged: _Staged, seen: _Seen) -> None:
    await _disable_proxies(tier2_env, ALL_PROXIES)
    seen.primary_killed_fenced, _state = await _kill_and_fence_primary(tier2_env)
    await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-standby')
    await asyncio.to_thread(wait_postgres, tier2_env.standby_direct_db_url, timeout_s=STANDBY_READY_TIMEOUT_S)
    promoted, timeline = await asyncio.to_thread(
        promote_standby,
        tier2_env.standby_direct_db_url,
        wait_seconds=STANDBY_PROMOTE_WAIT_S,
    )
    in_recovery, _ = await asyncio.to_thread(fetch_node_role_and_timeline, tier2_env.standby_direct_db_url)
    seen.standby_promoted_new_timeline = promoted and not in_recovery and timeline > staged.primary_timeline
    tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url


async def _repoint(tier2_env: Tier2FaultEnv, proxies: tuple[str, ...]) -> None:
    repointed = await asyncio.to_thread(
        tier2_env.repoint_proxies,
        proxies,
        upstream=STANDBY_UPSTREAM,
        enabled=True,
    )
    if not repointed:
        raise RuntimeError(f'the proxies {proxies} did not take the new primary')


async def _read_the_new_primary(
    tier2_env: Tier2FaultEnv,
    staged: _Staged,
    seen: _Seen,
    *,
    read_timeout_s: float,
    terminal_wait_s: float,
) -> None:
    # The worker is still cut off: what the new primary says now is what the standby had.
    await _repoint(tier2_env, PRODUCER_PROXIES)
    detail = await read_task_detail_retry(app, UUID(staged.handle.task_id), timeout_s=read_timeout_s)
    if detail is None:
        raise RuntimeError('the new primary does not have the run, which was sent before the standby stopped')
    seen.completed_on_new_primary = detail.task_row.status == 'COMPLETED'
    await _repoint(tier2_env, WORKER_PROXIES)
    final = await wait_task_read_bounded(app, staged.handle, timeout_s=terminal_wait_s)
    if final.detail is not None:
        seen.final_completed = final.detail.task_row.status == 'COMPLETED'
        seen.final_attempt_count = len(final.detail.attempts)
    seen.final_result_exact = (
        isinstance(final.read, Ok)
        and isinstance(final.read.ok_value, Succeeded)
        and final.read.ok_value.value == staged.expected_result
    )
    worker = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
    seen.worker_alive_zero_restarts = worker.running and worker.restart_count == staged.worker_restarts


async def _clean_up(tier2_env: Tier2FaultEnv, run_id: str, staged: _Staged | None, seen: _Seen) -> None:
    if staged is not None:
        try:
            tier2_env.write_gate(run_id, staged.gate)
        except OSError as exc:
            seen.cleanup_errors.append(f'gate: {type(exc).__name__}: {exc}')
        await _close_app_safely(staged.reader, seen.cleanup_errors, label='reader')
    try:
        await asyncio.to_thread(
            tier2_env.stop_service_recorded,
            'worker',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        seen.cleanup_errors.append(f'stop worker: {type(exc).__name__}: {exc}')
    if seen.primary_killed_fenced and not seen.standby_promoted_new_timeline:
        return
    try:
        leftovers = await asyncio.to_thread(tier2_env.wait_worker_backends_gone)
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        seen.cleanup_errors.append(f'leftover backends: {type(exc).__name__}: {exc}')
        return
    if leftovers:
        seen.cleanup_errors.append(f'leftover backends: {leftovers}')


def _record(who: WhoEndsTheWait, timing: ProfileTiming, seen: _Seen, *, duration_s: float) -> RowRecord:
    obs = seen.observation()
    match who:
        case WhoEndsTheWait.NOBODY:
            decision = decide_b21_verdict(obs)
            fault = 'The synchronous standby stops, a task body ends, a reader asks for the result, then a failover'
            invariant = (
                'app.wait does not give Completed for an end that no standby has, also after the deadline of the end '
                'write; the worker stores the end once on the new primary'
            )
        case WhoEndsTheWait.AN_OPERATOR:
            decision = decide_b21_control_verdict(obs)
            fault = 'The same, and an operator cancels the wait of the end write with pg_cancel_backend'
            invariant = 'The control of B21: app.wait gives Completed, and the new primary does not have the end'
    errors = [text for text in (obs.post_fault_error, *seen.cleanup_errors) if text is not None]
    summary = decision.fault_proof or decision.reason
    return RowRecord(
        row=who.value,
        fault=fault,
        invariant=invariant,
        clients='Python',
        precondition=(
            f'Linux Docker host (Docker socket); synchronous_standby_names={REQUIRED_SYNC_STANDBY_NAMES!r}; '
            f'profile={timing.name} (reads for {obs.read_s:g}s, end write deadline {obs.end_write_deadline_s:g}s)'
        ),
        verdict=decision.verdict,
        calibrated=timing.name == 'default-bounds',
        summary=f'{summary} [reason={decision.reason}]' + (f' | {"; ".join(errors)}' if errors else ''),
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'verdict_reason': decision.reason,
            'cleanup_errors': seen.cleanup_errors,
            **{part.name: getattr(obs, part.name) for part in fields(B21Observation)},
        },
    )


async def _run_case(tier2_env: Tier2FaultEnv, who: WhoEndsTheWait) -> None:
    began = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l27_standby_lost_bounds(timing)
    run_id = tier2_env.new_run_id(who.value.lower().replace('-', '_'))
    seen = _Seen(
        read_s=derive_b21_read_s(timing),
        end_write_deadline_s=bounds.end_write_deadline_s,
        worst_end_after_deadline_s=bounds.worst_end_after_deadline_s,
    )
    staged: _Staged | None = None
    try:
        try:
            staged = await _stage(tier2_env, run_id, seen, hold_timeout_s=timing.held_span_s)
        except (_PreFaultSetupError, *_OPERATIONAL_ERRORS) as exc:
            seen.setup_failed = True
            seen.post_fault_error = f'setup: {type(exc).__name__}: {exc}'
        if staged is not None:
            tier2_env.mark_fault_injected(f'{who.value}: stop pg-standby, reads for {seen.read_s:g}s')
            try:
                await _stop_standby(tier2_env, seen)
                tier2_env.write_gate(run_id, staged.gate)
                await _read_while_the_standby_is_away(tier2_env, staged, seen, who)
                await _fail_over(tier2_env, staged, seen)
                await _read_the_new_primary(
                    tier2_env,
                    staged,
                    seen,
                    read_timeout_s=bounds.primary_local_commit_poll_timeout_s,
                    terminal_wait_s=bounds.terminal_wait_s,
                )
            except _OPERATIONAL_ERRORS as exc:
                seen.post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await _clean_up(tier2_env, run_id, staged, seen)
    record = _record(who, timing, seen, duration_s=round(time.monotonic() - began, 2))
    await tier2_env.verify_and_record_many(
        (record,),
        log_prefix=who.value,
        expected_task_ids=[] if staged is None else [str(staged.handle.task_id)],
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if seen.cleanup_errors:
        pytest.fail(f'{who.value} cleanup errors beside verdict {record.verdict.value}: {seen.cleanup_errors}')


@pytest.mark.fault_row('B21')
@pytest.mark.asyncio(loop_scope='session')
async def test_b21_a_result_that_was_read_is_not_taken_back(tier2_env: Tier2FaultEnv) -> None:
    await _run_case(tier2_env, WhoEndsTheWait.NOBODY)


@pytest.mark.fault_row('B21-control')
@pytest.mark.asyncio(loop_scope='session')
async def test_b21_control_a_cancelled_wait_shows_a_result_that_is_taken_back(tier2_env: Tier2FaultEnv) -> None:
    await _run_case(tier2_env, WhoEndsTheWait.AN_OPERATOR)
