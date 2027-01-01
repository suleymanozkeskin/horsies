"""Tier 2 Fault Rows L50 and L51: signals across a failover, and two primaries at once.

- ``L50-signals`` (``P13/signals``): each signal whose call answered ``Signaled`` before the kill of the
  synchronous primary is taken once by its run on the promoted standby. The replication is late by a proven time D: each
  call takes that long, and the kill comes less than D after the first answer, so a commit that did not wait is lost.
- ``L50-signals-async`` (``P13/async-signals``): the control. Replication is asynchronous and cut before
  the signals; the same calls answer ``Signaled``, and after the promotion every run still waits.
- ``L51-two-primaries`` (``P13/two-primaries``): the standby is promoted while the old primary lives,
  takes writes and still serves a worker. The worker acknowledges no end there and stops itself, and each run ends once on
  the new primary.

No worker runs while the signals are sent, so a signal can only be accepted and stored before the kill, never taken.
"""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from pathlib import Path
from typing import Any, Final, LiteralString

import psycopg
import pytest

import perennial
from faults.tier1.app.instance import (
    ATTEMPT_COMPLETED_EVENTS_FILE,
    EVENTS_DIR_NAME,
    app,
    fault_l36_end_shared_async,
)
from faults.tier1.harness.compat_api import is_ok, send_task
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import db_uuid_of, wait_task_detail
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.verdicts import LIVENESS_LOCK_LOST_EXIT_CODE
from faults.tier2.app import instance as tier2_instance
from faults.tier2.app.instance import FaultRelease, WaitForReleaseInput, fault_waits_for_release
from faults.tier2.harness.failover_forms import (
    SignalFailoverObservation,
    SignalsWaitedForTheStandby,
    TwoPrimariesObservation,
    decide_signal_failover_verdict,
    decide_two_primaries_verdict,
)
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    promote_standby,
    set_primary_synchronous_standby_names,
    wait_async_standby_ready,
    wait_sync_standby_ready,
)
from faults.tier2.harness.verdicts import (
    Tier2VerdictDecision,
    derive_l25_outage_window,
    derive_sync_repl_latency_bounds,
    lost_attempt_end_wait_s,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    STANDBY_UPSTREAM,
    SYNC_READY_TIMEOUT_S,
    Tier2FaultEnv,
)
from faults.tier2.tests.test_l24_l25_sync_failover import _install_repl_latency_proven

WAITING_RUNS: Final = 6
GATED_TASKS: Final = 2
PROMOTE_WAIT_S: Final = 30
PRIMARY_KILL_WAIT_S: Final = 15.0
RUN_WAIT_S: Final = 90.0
"""From the start of a worker on the promoted standby to the end of a run that has its signal."""
CONTROL_WATCH_S: Final = 20.0
"""How long the control watches the runs whose signals are lost. A run that has its signal ends within some seconds."""
MARKER_TIMEOUT_S: Final = 45.0
EXIT_WATCH_EXTRA_S: Final = 20.0
"""How long the row waits for the exit of the worker past its bound, so that a late exit is seen as late."""
POLL_S: Final = 0.25
CLIENT_PROXIES: Final = ('worker-pg', 'producer-pg', 'worker-session-pg', 'reaper-pg', 'reaper-session-pg')
NEW_SIDE_PROXIES: Final = ('producer-pg', 'reaper-pg', 'reaper-session-pg')
"""The proxies that go to the promoted standby in L51. The worker keeps its two proxies to the old primary."""

type ReleaseRun = perennial.DurableRunRef[WaitForReleaseInput, str, Any]

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (TimeoutError, psycopg.Error, OSError, RuntimeError)


def _count(db_url: str, statement: LiteralString, values: tuple[object, ...]) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as connection:
        row = connection.execute(statement, values).fetchone()
    return int(row[0]) if row is not None else 0


def _suspended_waits(db_url: str, run_ids: list[str]) -> int:
    """The runs that have an open wait and whose wake-up no worker holds."""
    return _count(
        db_url,
        'SELECT count(DISTINCT w.workflow_run_id) FROM perennial.perennial_workflow_run_open_waits w '
        'LEFT JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = w.workflow_run_id '
        'WHERE w.workflow_run_id = ANY(%s::uuid[]) AND coalesce(q.state, 1) = 1',
        (run_ids,),
    )


def _signals_consumed_more_than_once(db_url: str, run_ids: list[str]) -> int:
    return _count(
        db_url,
        'SELECT count(*) FROM (SELECT workflow_run_id FROM perennial.perennial_workflow_run_signals '
        'WHERE workflow_run_id = ANY(%s::uuid[]) AND consumed_by_step_seq IS NOT NULL '
        'GROUP BY workflow_run_id HAVING count(*) > 1) more',
        (run_ids,),
    )


async def _cut_replication(tier2_env: Tier2FaultEnv) -> bool:
    await asyncio.to_thread(tier2_env.toxiproxy.set_enabled, 'pg-repl', False)
    proxy = await asyncio.to_thread(tier2_env.toxiproxy.get_proxy, 'pg-repl')
    return not bool(proxy.get('enabled', True))


def _app_with_a_connection_for_each_signal(db_url: str) -> perennial.AsyncPerennial:
    """With fewer connections, a call that waits for one begins its commit only after another call answered."""
    created = perennial.AsyncPerennial.create(
        tier2_instance.build_definitions(), database=perennial.Database(url=db_url, pool_size=WAITING_RUNS),
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'the app that signals: {created.error}')
    return created.value


async def _signal_each(app_that_signals: perennial.AsyncPerennial, runs: list[ReleaseRun]) -> tuple[int, float, float]:
    """Signal all runs at once: the accepted signals, the shortest call in seconds, and the time of the first answer."""

    async def one(number: int, run: ReleaseRun) -> tuple[bool, float, float]:
        begun = time.monotonic()
        answer = await app_that_signals.signal(run, FaultRelease(text=f'go-{number}'))
        answered = time.monotonic()
        return isinstance(answer, perennial.Signaled), answered - begun, answered

    calls = await asyncio.gather(*(one(number, run) for number, run in enumerate(runs)))
    return sum(ok for ok, _, _ in calls), min(took for _, took, _ in calls), min(answered for _, _, answered in calls)


async def _promote(tier2_env: Tier2FaultEnv, proxies: tuple[str, ...]) -> bool:
    promoted, timeline = await asyncio.to_thread(
        promote_standby, tier2_env.standby_direct_db_url, wait_seconds=PROMOTE_WAIT_S,
    )
    in_recovery, _ = await asyncio.to_thread(fetch_node_role_and_timeline, tier2_env.standby_direct_db_url)
    tier2_env.active_direct_db_url = tier2_env.standby_direct_db_url
    repointed = await asyncio.to_thread(tier2_env.repoint_proxies, proxies, upstream=STANDBY_UPSTREAM, enabled=True)
    return promoted and timeline > 1 and not in_recovery and repointed


async def _started_and_suspended_runs(tier2_env: Tier2FaultEnv) -> list[ReleaseRun]:
    runs: list[ReleaseRun] = []
    for number in range(WAITING_RUNS):
        started = await tier2_instance.app.start(fault_waits_for_release, WaitForReleaseInput(label=f'run-{number}'))
        if not isinstance(started, perennial.Started):
            raise RuntimeError(f'start of a waiting run: {started}')
        runs.append(started.run)
    ids = [db_uuid_of(run) for run in runs]
    deadline = time.monotonic() + RUN_WAIT_S
    while await asyncio.to_thread(_suspended_waits, tier2_env.primary_direct_db_url, ids) < WAITING_RUNS:
        if time.monotonic() >= deadline:
            raise TimeoutError('the runs did not suspend at their wait')
        await asyncio.sleep(POLL_S)
    return runs


async def _record(
    tier2_env: Tier2FaultEnv, *, row: str, fault: str, invariant: str, precondition: str, decision: Tier2VerdictDecision,
    started: float, metrics: dict[str, Any], setup_failed: bool, task_ids: list[str], workflow_ids: list[str],
) -> None:
    record = RowRecord(
        row=row, fault=fault, invariant=invariant, clients='Python', precondition=precondition, verdict=decision.verdict,
        calibrated=tier2_env.timing.name == 'default-bounds',
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or metrics.get("cell_error") or ""}',
        duration_s=round(time.monotonic() - started, 2), invariants_ok=True, fault_proof=decision.fault_proof, metrics=metrics,
    )
    if setup_failed:
        tier2_env.reporter.record(record)
        tier2_env.reporter.flush()
        return
    await tier2_env.verify_and_record(record, expected_task_ids=task_ids, expected_workflow_ids=workflow_ids)


async def _signal_failover(tier2_env: Tier2FaultEnv, *, row: str, synchronous: bool) -> None:
    started = time.monotonic()
    tier2_env.reset_fault_state()
    setup_error: str | None = None
    post_fault_error: str | None = None
    runs: list[ReleaseRun] = []
    replication_as_wanted = replication_cut = killed = promoted = False
    accepted = completed = still_waiting = repeated = 0
    waits: SignalsWaitedForTheStandby | None = None
    latency = derive_sync_repl_latency_bounds(tier2_env.timing)

    try:
        if synchronous:
            await asyncio.to_thread(
                wait_sync_standby_ready, tier2_env.primary_direct_db_url,
                standby_app_name=SYNC_STANDBY_APP_NAME, timeout_s=SYNC_READY_TIMEOUT_S,
            )
        else:
            await asyncio.to_thread(set_primary_synchronous_standby_names, tier2_env.primary_direct_db_url, value='')
            await asyncio.to_thread(
                wait_async_standby_ready, tier2_env.primary_direct_db_url,
                standby_app_name=SYNC_STANDBY_APP_NAME, timeout_s=SYNC_READY_TIMEOUT_S,
            )
        replication_as_wanted = True
        await tier2_env.start_worker_ready()
        runs = await _started_and_suspended_runs(tier2_env)
        # The runs suspended before this stop, and their waits must reach the standby before the cut of the control.
        await asyncio.to_thread(tier2_env.stop_service_recorded, 'worker')
        await asyncio.sleep(2.0)
    except _OPERATIONAL_ERRORS as exc:
        setup_error = f'setup: {type(exc).__name__}: {exc}'

    ids = [db_uuid_of(run) for run in runs]
    waiting_before = len(ids)
    if setup_error is None:
        tier2_env.mark_fault_injected(f'{row}: kill of the primary after {WAITING_RUNS} accepted signals')
        try:
            if not synchronous:
                replication_cut = await _cut_replication(tier2_env)
            elif not await _install_repl_latency_proven(tier2_env, latency_ms=latency.repl_latency_ms):
                raise RuntimeError('the delay of the replication is not in place')
            async with _app_with_a_connection_for_each_signal(tier2_env.producer_proxy_db_url) as app_that_signals:
                accepted, shortest_call_s, first_answer = await _signal_each(app_that_signals, runs)
                await asyncio.to_thread(tier2_env.docker.kill, 'pg-primary', signal_name='SIGKILL', allow_not_running=False)
                if synchronous:
                    waits = SignalsWaitedForTheStandby(
                        latency_s=latency.repl_latency_s, least_wait_s=latency.min_sync_ack_wait_s,
                        shortest_call_s=round(shortest_call_s, 3), first_answer_to_kill_s=round(time.monotonic() - first_answer, 3),
                    )
            exited = await asyncio.to_thread(tier2_env.docker.wait_exit, 'pg-primary', timeout_s=PRIMARY_KILL_WAIT_S)
            killed = exited is not None and not exited.running
            promoted = await _promote(tier2_env, CLIENT_PROXIES)
            await tier2_env.start_worker_ready()

            wait = timedelta(seconds=RUN_WAIT_S if synchronous else CONTROL_WATCH_S)
            ends = await asyncio.gather(*(tier2_instance.app.wait(run, max_wait=wait) for run in runs))
            completed = sum(
                end == perennial.Completed(f'run-{number}:go-{number}') for number, end in enumerate(ends)
            )
            still_waiting = sum(isinstance(end, perennial.StillOpen) for end in ends)
            repeated = await asyncio.to_thread(_signals_consumed_more_than_once, tier2_env.standby_direct_db_url, ids)
            if not synchronous:
                # The clean end of the control: the same call again, now on the promoted standby, ends each run.
                for number, run in enumerate(runs):
                    again = await tier2_instance.app.signal(run, FaultRelease(text=f'again-{number}'))
                    if not isinstance(again, perennial.Signaled):
                        raise RuntimeError(f'the repeated signal was not accepted: {again}')
                    await tier2_instance.app.wait(run, max_wait=timedelta(seconds=RUN_WAIT_S))
        except _OPERATIONAL_ERRORS as exc:
            post_fault_error = f'{type(exc).__name__}: {exc}'

    decision = decide_signal_failover_verdict(SignalFailoverObservation(
        synchronous=synchronous, replication_as_wanted=replication_as_wanted, runs=WAITING_RUNS,
        runs_waiting_before=waiting_before, signals_accepted=accepted, replication_cut=replication_cut, waits=waits,
        primary_killed=killed, promoted=promoted, runs_completed_with_their_signal=completed, runs_still_waiting=still_waiting,
        signals_consumed_more_than_once=repeated, setup_failed=setup_error is not None, post_fault_error=post_fault_error,
    ))
    await _record(
        tier2_env, row=row, decision=decision, started=started, setup_failed=setup_error is not None,
        fault='SIGKILL of the primary after accepted signals to suspended durable runs, and promotion of its standby',
        invariant=(
            'Each accepted signal is taken once by its run on the promoted standby' if synchronous
            else 'Control: with cut asynchronous replication the accepted signals are lost and each run still waits'
        ),
        precondition='PostgreSQL primary with a ' + ('synchronous standby' if synchronous else 'cut asynchronous standby'),
        metrics={'profile': tier2_env.timing.name, 'cell_error': setup_error or post_fault_error}, task_ids=[], workflow_ids=ids,
    )


@pytest.mark.fault_row('L50-signals')
@pytest.mark.asyncio(loop_scope='session')
async def test_l50_signals_survive_a_synchronous_failover(tier2_env: Tier2FaultEnv) -> None:
    await _signal_failover(tier2_env, row='L50-signals', synchronous=True)


@pytest.mark.fault_row('L50-signals-async')
@pytest.mark.asyncio(loop_scope='session')
async def test_l50_signals_are_lost_by_an_asynchronous_failover(tier2_env: Tier2FaultEnv) -> None:
    await _signal_failover(tier2_env, row='L50-signals-async', synchronous=False)


def _local_write(db_url: str) -> bool:
    """A write that waits for no standby: it commits only on a server that lives and takes writes."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as connection:
        connection.execute('SET synchronous_commit = local')
        connection.execute('CREATE TABLE IF NOT EXISTS public.fault_two_primaries (written_at timestamptz)')
        connection.execute('INSERT INTO public.fault_two_primaries VALUES (clock_timestamp())')
        row = connection.execute('SELECT count(*) FROM public.fault_two_primaries').fetchone()
    return row is not None and int(row[0]) == 1


def _acknowledged_ends(shared_dir: Path, task_ids: list[str]) -> int:
    """The ends that a worker reported as committed (the notices of `faults/tier2/app/instance.py`)."""
    path = shared_dir / EVENTS_DIR_NAME / ATTEMPT_COMPLETED_EVENTS_FILE
    text = path.read_text(encoding='utf-8') if path.exists() else ''
    return sum(task_id in text for task_id in task_ids)


@pytest.mark.fault_row('L51-two-primaries')
@pytest.mark.asyncio(loop_scope='session')
async def test_l51_two_primaries(tier2_env: Tier2FaultEnv) -> None:
    started = time.monotonic()
    tier2_env.reset_fault_state()
    run_id = tier2_env.new_run_id('l51')
    window = derive_l25_outage_window(tier2_env.timing)
    old_db, new_db = tier2_env.primary_direct_db_url, tier2_env.standby_direct_db_url
    setup_error: str | None = None
    post_fault_error: str | None = None
    task_ids: list[str] = []
    replication_cut = promoted = local_write = primary_at_the_end = False
    returned = acknowledged = ended = by_recovery = end_rows = 0
    exit_code: int | None = None
    exit_s: float | None = None

    try:
        await asyncio.to_thread(
            wait_sync_standby_ready, old_db, standby_app_name=SYNC_STANDBY_APP_NAME, timeout_s=SYNC_READY_TIMEOUT_S,
        )
        await tier2_env.start_worker_ready()
        for index in range(GATED_TASKS):
            sent = await send_task(
                fault_l36_end_shared_async, run_id=run_id, case_id='l51', item_idx=index,
                hold_timeout_s=window.exit_upper_bound_s + RUN_WAIT_S,
            )
            if not is_ok(sent):
                raise RuntimeError(f'send of a gated task: {sent}')
            task_ids.append(str(sent.ok_value.task_id))
        for index in range(GATED_TASKS):
            await tier2_env.wait_marker_async(run_id, f'l51_{index:02d}_ready.json', timeout_s=MARKER_TIMEOUT_S)
        await asyncio.sleep(1.0)  # the begins of the attempts reach the standby
    except _OPERATIONAL_ERRORS as exc:
        setup_error = f'setup: {type(exc).__name__}: {exc}'

    if setup_error is None:
        tier2_env.mark_fault_injected('L51: promotion of the standby while the old primary lives and serves a worker')
        try:
            replication_cut = await _cut_replication(tier2_env)
            promoted = await _promote(tier2_env, NEW_SIDE_PROXIES)
            local_write = await asyncio.to_thread(_local_write, old_db)

            tier2_env.write_gate(run_id, 'l51_go')
            for index in range(GATED_TASKS):
                await tier2_env.wait_marker_async(run_id, f'l51_{index:02d}_returning.json', timeout_s=MARKER_TIMEOUT_S)
                returned += 1
            bodies_returned_at = time.monotonic()
            # No recovering worker runs yet, so each notice in this time comes from the worker on the old primary.
            state = await asyncio.to_thread(
                tier2_env.docker.wait_exit, 'worker', timeout_s=window.exit_upper_bound_s + EXIT_WATCH_EXTRA_S,
            )
            acknowledged = _acknowledged_ends(tier2_env.shared_dir, task_ids)
            if state is not None and not state.running:
                exit_code, exit_s = state.exit_code, round(time.monotonic() - bodies_returned_at, 2)
                tier2_env.record_worker_exit('worker', state, expectation=ExitExpectation.FAIL_CLOSED)
            in_recovery, _ = await asyncio.to_thread(fetch_node_role_and_timeline, old_db)
            primary_at_the_end = not in_recovery

            await tier2_env.start_reaper_ready()
            for task_id in task_ids:
                detail = await wait_task_detail(app, task_id, timeout_s=lost_attempt_end_wait_s(tier2_env.timing) + RUN_WAIT_S)
                ended += 1
                by_recovery += int(detail.task_row.status == 'FAILED')
            end_rows = await asyncio.to_thread(
                _count, new_db, 'SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = ANY(%s::uuid[])',
                (task_ids,),
            )
        except _OPERATIONAL_ERRORS as exc:
            post_fault_error = f'{type(exc).__name__}: {exc}'

    decision = decide_two_primaries_verdict(TwoPrimariesObservation(
        tasks=GATED_TASKS, bodies_running_before=len(task_ids), replication_cut=replication_cut, promoted=promoted,
        old_primary_took_a_local_write=local_write, old_primary_is_primary_at_the_end=primary_at_the_end,
        bodies_returned=returned, ends_acknowledged_by_the_old_worker=acknowledged, worker_exit_code=exit_code,
        worker_exit_s=exit_s, worker_exit_upper_bound_s=window.exit_upper_bound_s,
        self_stop_exit_code=LIVENESS_LOCK_LOST_EXIT_CODE, ends_on_new_primary=ended, ends_by_recovery=by_recovery,
        end_rows_on_new_primary=end_rows, setup_failed=setup_error is not None, post_fault_error=post_fault_error,
    ))
    try:
        await _record(
            tier2_env, row='L51-two-primaries', decision=decision, started=started, setup_failed=setup_error is not None,
            fault='Promotion of the synchronous standby while the old primary lives, takes local writes and serves a worker',
            invariant='No end is acknowledged on the old primary, its worker stops itself, and each run ends once on the new one',
            precondition='PostgreSQL primary with a synchronous standby; replication cut before the promotion',
            metrics={
                'profile': tier2_env.timing.name, 'cell_error': setup_error or post_fault_error,
                'worker_exit_code': exit_code, 'worker_exit_s': exit_s,
            },
            task_ids=task_ids, workflow_ids=[],
        )
    finally:
        for service in ('worker', 'reaper'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, service)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                tier2_env.teardown_errors.append(f'stop {service}: {type(exc).__name__}: {exc}')
