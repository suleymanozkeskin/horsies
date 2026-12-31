"""Tier 2 rows L55: an asynchronous failover loses the end of attempts, and the worker that ran them lives on.

Promise: a begun attempt ends as long as any worker lives, also when the commit of its end was lost and its own worker
lives on. ``L46`` loses an end too, but it stops its worker before the failover, so there the reaper ends the attempt.

- ``L55-worker-lives``: the replication is cut, four bodies end on the old primary, a fifth one still runs. The primary
  dies and the standby takes over. The same worker process then ends the four attempts. A policy with the process-loss
  codes does not run the body again, a policy that names the code does, the capped queue goes on, and the workflow gets the end of its step. The fifth body ends once, with its result.
- ``L55-worker-stops``: the same loss, and the worker gets SIGTERM as soon as it beats on the new primary. The attempts
  end at its stop, and its row says that it stopped.
- ``L55-nothing-lost`` (known good): the standby has every end. No attempt is ended as lost.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field, replace
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial

from faults.tier1.harness.db import wait_postgres
from faults.tier1.harness.public_api import (
    TERMINAL_WORKFLOW_STATUSES,
    db_uuid_of,
    read_task_detail,
    read_workflow_detail,
    worker_db_id_of,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.app import instance
from faults.tier2.harness.lost_end import (
    INLINE_LABEL,
    LostEndObservation,
    decide_lost_end_verdict,
    lost_end_wait_s,
    read_begun_runs,
    read_open_turns,
    read_task_end,
    read_worker_row,
    wait_for_beats,
)
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    fetch_node_role_and_timeline,
    fetch_sync_replication_snapshot,
    is_async_primary_ready,
    promote_standby,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    STANDBY_UPSTREAM,
    Tier2FaultEnv,
)

app = instance.app
WORKER_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'worker-session-pg',
    'producer-pg',
)
END_GATE: Final = 'l55_end'
RUNNING_GATE: Final = 'l55_running'
PROMOTE_WAIT_S: Final = 30
PRIMARY_KILL_WAIT_S: Final = 15.0
STAGE_TIMEOUT_S: Final = 45.0
STAGED: Final = 4
POLL_S: Final = 0.25
BEATS_AFTER_FAILOVER: Final = 2
# The worker ends a lost attempt itself at its second look, at least one beat interval after the first one. The stop must
# come before that, so the row waits for the first beat on the new primary only.
BEATS_BEFORE_STOP: Final = 1

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    TimeoutError,
    psycopg.Error,
    OSError,
    RuntimeError,
)

_NOTHING_SEEN: Final = LostEndObservation(
    setup_error=None,
    post_fault_error=None,
    ends_are_lost=True,
    worker_stops=False,
    completed_before_failover=False,
    begun_on_new_primary=0,
    staged=STAGED,
    worker_same_process=False,
    worker_beats_on_new_primary=False,
    no_retry_code=None,
    retry_completed=False,
    retry_body_runs=0,
    next_capped_completed=False,
    workflow_ended=False,
    inline_turn_on_new_primary=False,
    inline_output=None,
    inline_body_runs=0,
    running_body_completed=False,
    running_body_runs=0,
    begun_at_stop=0,
    worker_row_stopped=False,
    begun_left=0,
    healed_after_s=None,
)


@dataclass(slots=True)
class Staged:
    """The runs of a row. ``lost`` holds the task runs whose ends the row loses, the step of the workflow too."""

    files: str
    """The folder of the gates and of the body log."""
    worker_id: int
    no_retry: Any
    retry: Any
    capped: Any
    workflow: Any
    inline: Any
    running: Any
    lost: frozenset[str] = field(default_factory=frozenset)


async def _wait_until(what: str, check: Any, *, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if await check():
            return
        await asyncio.sleep(POLL_S)
    raise TimeoutError(f'{what} did not happen within {timeout_s} s')


async def _send(task: Any, run_id: str, label: str, gate: str) -> Any:
    sent = await app.send(task, {'run_id': run_id, 'label': label, 'gate': gate})
    if not isinstance(sent, perennial.Sent):
        raise RuntimeError(f'the send of {label} failed: {sent}')
    return sent.run


def _body_runs(env: Tier2FaultEnv, run_id: str, label: str) -> int:
    path = env.shared_dir / run_id / instance.L55_BODY_LOG
    return path.read_text(encoding='utf-8').splitlines().count(label) if path.exists() else 0


async def _began(env: Tier2FaultEnv, run_id: str, label: str) -> bool:
    return await asyncio.to_thread(_body_runs, env, run_id, label) > 0


async def _output_of(run: Any) -> str | None:
    """The output of a workflow run that completed, or none while it is open."""
    detail = await read_workflow_detail(app, run)
    if detail is None or detail.run.status != 'COMPLETED':
        return None
    match await app.wait(run, max_wait=timedelta(seconds=10)):
        case perennial.Completed(value=output):
            return str(output)
        case other:
            raise RuntimeError(f'the completed run gave {other!r}')


async def _completed(ref: Any) -> bool:
    detail = await read_task_detail(app, ref)
    return detail is not None and detail.task_row.status == 'COMPLETED'


def _replicated(primary_db: str, standby_db: str) -> bool:
    """Whether the standby has replayed everything that the primary has written until now."""
    with psycopg.connect(primary_db, autocommit=True, connect_timeout=5) as conn:
        row = conn.execute('SELECT pg_current_wal_flush_lsn()::text').fetchone()
    with psycopg.connect(standby_db, autocommit=True, connect_timeout=5) as conn:
        reached = conn.execute('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn', (row[0] if row else None,)).fetchone()
    return reached is not None and bool(reached[0])


async def _start_asynchronous_cluster(env: Tier2FaultEnv) -> int:
    """Make the standby asynchronous, start the worker, and return its database id."""
    primary_db, standby_db = env.primary_direct_db_url, env.standby_direct_db_url
    for service in (
        'worker',
        'reaper',
        'scheduler-l19',
        'worker-l12',
        'worker-l41',
        'pgbouncer-l41',
    ):
        await asyncio.to_thread(env.docker.ensure_stopped, service)
    for url in (primary_db, standby_db):
        await asyncio.to_thread(wait_postgres, url, timeout_s=POSTGRES_READY_TIMEOUT_S)
    with psycopg.connect(primary_db, autocommit=True) as conn:
        conn.execute("ALTER SYSTEM SET synchronous_standby_names = ''")
        conn.execute('SELECT pg_reload_conf()')

    async def asynchronous() -> bool:
        snapshot = await asyncio.to_thread(fetch_sync_replication_snapshot, primary_db)
        return is_async_primary_ready(snapshot, standby_app_name=SYNC_STANDBY_APP_NAME)

    await _wait_until('the asynchronous standby', asynchronous, timeout_s=STAGE_TIMEOUT_S)
    return worker_db_id_of(await env.start_worker_ready())


async def _stage(env: Tier2FaultEnv, run_id: str, worker_id: int) -> Staged:
    """Begin the five bodies, and wait until the standby has their begins."""
    started = await app.start(
        instance.fault_l55_one_step,
        instance.L55StepInput(run_id=run_id, label='step', gate=END_GATE),
    )
    if not isinstance(started, perennial.Started):
        raise RuntimeError(f'the start of the workflow failed: {started}')
    no_retry = await _send(instance.l55_retry_on_process_loss, run_id, 'no_retry', END_GATE)
    retry = await _send(instance.l55_retry_on_lost_end, run_id, 'retry', END_GATE)
    capped = await _send(instance.l55_capped, run_id, 'capped', END_GATE)
    running = await _send(instance.l55_retry_on_process_loss, run_id, 'running', RUNNING_GATE)

    async def begun() -> bool:
        return len(await asyncio.to_thread(read_begun_runs, env.standby_direct_db_url, worker_id)) == STAGED + 1

    await _wait_until('the begin of the five bodies on the standby', begun, timeout_s=STAGE_TIMEOUT_S)
    # The inline step begins last: its timeout is below the wake-up time limit, so its body can wait for the gate only for a short time.
    inline = await app.start(instance.fault_l55_inline_step, instance.L55StepInput(run_id=run_id, label=INLINE_LABEL, gate=END_GATE))
    if not isinstance(inline, perennial.Started):
        raise RuntimeError(f'the start of the durable function failed: {inline}')
    await _wait_until('the inline step', lambda: _began(env, run_id, INLINE_LABEL), timeout_s=STAGE_TIMEOUT_S)
    await _wait_until(
        'the turn of the inline step on the standby',
        lambda: asyncio.to_thread(_replicated, env.primary_direct_db_url, env.standby_direct_db_url),
        timeout_s=STAGE_TIMEOUT_S,
    )
    runs = await asyncio.to_thread(read_begun_runs, env.standby_direct_db_url, worker_id)
    return Staged(
        files=run_id,
        worker_id=worker_id,
        no_retry=no_retry,
        retry=retry,
        capped=capped,
        workflow=started.run,
        inline=inline.run,
        running=running,
        lost=runs - {db_uuid_of(running)},
    )


async def _end_the_bodies(env: Tier2FaultEnv, staged: Staged, *, lose: bool) -> None:
    """Let the four bodies end on the old primary. ``lose``: the standby does not get their ends."""
    if lose:
        await asyncio.to_thread(env.toxiproxy.set_enabled, 'pg-repl', False)
        await asyncio.sleep(1.0)
    env.write_gate(staged.files, END_GATE)

    async def ended() -> bool:
        workflow = await read_workflow_detail(app, staged.workflow)
        tasks = [await _completed(ref) for ref in (staged.no_retry, staged.retry, staged.capped)]
        inline = await _output_of(staged.inline)
        return all(tasks) and workflow is not None and workflow.run.status == 'COMPLETED' and inline == INLINE_LABEL

    await _wait_until(
        'the end of the four bodies on the old primary',
        ended,
        timeout_s=STAGE_TIMEOUT_S,
    )
    if not lose:
        await _wait_until(
            'the ends on the standby',
            lambda: asyncio.to_thread(_replicated, env.primary_direct_db_url, env.standby_direct_db_url),
            timeout_s=STAGE_TIMEOUT_S,
        )


async def _fail_over(env: Tier2FaultEnv, staged: Staged, seen: LostEndObservation) -> LostEndObservation:
    """Kill the primary, promote the standby, count the lost ends there, and only then let the worker reach it."""
    standby_db = env.standby_direct_db_url
    # Toxiproxy can block on a link whose server was killed, so each link closes before the kill.
    for proxy in ('pg-repl', *WORKER_PROXIES):
        await asyncio.to_thread(env.toxiproxy.set_enabled, proxy, False)
    await asyncio.to_thread(env.docker.kill, 'pg-primary', signal_name='SIGKILL', allow_not_running=False)
    exited = await asyncio.to_thread(env.docker.wait_exit, 'pg-primary', timeout_s=PRIMARY_KILL_WAIT_S)
    if exited is None or exited.running:
        raise RuntimeError('pg-primary did not stop')
    promoted, _timeline = await asyncio.to_thread(promote_standby, standby_db, wait_seconds=PROMOTE_WAIT_S)
    in_recovery, _ = await asyncio.to_thread(fetch_node_role_and_timeline, standby_db)
    if not promoted or in_recovery:
        raise RuntimeError('the standby was not promoted')
    begun = await asyncio.to_thread(read_begun_runs, standby_db, staged.worker_id)
    turns = await asyncio.to_thread(read_open_turns, standby_db, staged.worker_id)
    env.active_direct_db_url = standby_db
    if not await asyncio.to_thread(env.repoint_proxies, WORKER_PROXIES, upstream=STANDBY_UPSTREAM, enabled=True):
        raise RuntimeError('the proxies were not pointed to the new primary')
    return replace(seen, begun_on_new_primary=len(begun & staged.lost), inline_turn_on_new_primary=turns > 0)


async def _stop_the_worker(env: Tier2FaultEnv, staged: Staged, seen: LostEndObservation) -> LostEndObservation:
    """Stop the worker while the lost attempts are begun, look at what it left, and start another one."""
    standby_db = env.standby_direct_db_url
    begun = await asyncio.to_thread(read_begun_runs, standby_db, staged.worker_id)
    env.write_gate(staged.files, RUNNING_GATE)  # the running body ends in the drain
    await asyncio.to_thread(env.stop_service_recorded, 'worker')
    left = await asyncio.to_thread(read_begun_runs, standby_db, staged.worker_id)
    row = await asyncio.to_thread(read_worker_row, standby_db, staged.worker_id)
    seen = replace(
        seen,
        begun_at_stop=len(begun & staged.lost),
        begun_left=len(left & staged.lost),
        worker_row_stopped=row is not None and row.stopped,
    )
    await env.start_worker_ready()
    return seen


async def _observe_the_ends(env: Tier2FaultEnv, staged: Staged, seen: LostEndObservation) -> LostEndObservation:
    """Wait for every wanted end on the new primary, or for the time after which nobody ends them."""
    standby_db = env.standby_direct_db_url
    next_capped = await _send(instance.l55_capped, staged.files, 'next_capped', END_GATE)
    started = time.monotonic()
    deadline = started + lost_end_wait_s(env.timing)
    while True:
        end = await asyncio.to_thread(read_task_end, standby_db, db_uuid_of(staged.no_retry))
        workflow = await read_workflow_detail(app, staged.workflow)
        left = await asyncio.to_thread(read_begun_runs, standby_db, staged.worker_id)
        seen = replace(
            seen,
            no_retry_code=None if end is None else end.code,
            retry_completed=await _completed(staged.retry),
            retry_body_runs=_body_runs(env, staged.files, 'retry'),
            next_capped_completed=await _completed(next_capped),
            inline_output=await _output_of(staged.inline),
            inline_body_runs=_body_runs(env, staged.files, INLINE_LABEL),
            workflow_ended=workflow is not None and workflow.run.status in TERMINAL_WORKFLOW_STATUSES,
            begun_left=seen.begun_left if seen.worker_stops else len(left & staged.lost),
        )
        done = (
            (end is not None)
            and seen.retry_completed
            and seen.next_capped_completed
            and seen.workflow_ended
            and seen.inline_output is not None
        )
        if done or time.monotonic() > deadline:
            break
        await asyncio.sleep(POLL_S)
    healed = round(time.monotonic() - started, 2) if done else None
    env.write_gate(staged.files, RUNNING_GATE)
    if not seen.worker_stops:
        await _wait_until(
            'the end of the running body',
            lambda: _completed(staged.running),
            timeout_s=STAGE_TIMEOUT_S,
        )
    return replace(
        seen,
        healed_after_s=healed,
        running_body_completed=await _completed(staged.running),
        running_body_runs=_body_runs(env, staged.files, 'running'),
    )


async def _run_row(env: Tier2FaultEnv, row: str, *, lose: bool, stop: bool) -> None:
    started = time.monotonic()
    run_id = env.new_run_id('l55')
    env.reset_fault_state()
    seen = replace(_NOTHING_SEEN, ends_are_lost=lose, worker_stops=stop)
    staged: Staged | None = None
    process: tuple[str, int] | None = None
    try:
        try:
            worker_id = await _start_asynchronous_cluster(env)
            state = await asyncio.to_thread(env.docker.inspect, 'worker')
            process = (state.started_at, state.restart_count)
            staged = await _stage(env, run_id, worker_id)
        except _OPERATIONAL_ERRORS as error:
            seen = replace(seen, setup_error=f'{type(error).__name__}: {error}')
        if staged is not None:
            env.mark_fault_injected(f'{row}: asynchronous failover, ends lost: {lose}')
            try:
                await _end_the_bodies(env, staged, lose=lose)
                seen = replace(seen, completed_before_failover=True)
                seen = await _fail_over(env, staged, seen)
                beats = await asyncio.to_thread(
                    wait_for_beats,
                    env.standby_direct_db_url,
                    staged.worker_id,
                    beats=BEATS_BEFORE_STOP if stop else BEATS_AFTER_FAILOVER,
                    timeout_s=env.timing.self_stop_after_s,
                )
                state = await asyncio.to_thread(env.docker.inspect, 'worker')
                same = state.running and process == (
                    state.started_at,
                    state.restart_count,
                )
                seen = replace(seen, worker_beats_on_new_primary=beats, worker_same_process=same)
                if stop:
                    seen = await _stop_the_worker(env, staged, seen)
                seen = await _observe_the_ends(env, staged, seen)
            except _OPERATIONAL_ERRORS as error:
                seen = replace(seen, post_fault_error=f'{type(error).__name__}: {error}')
    finally:
        env.write_gate(run_id, END_GATE)
        env.write_gate(run_id, RUNNING_GATE)

    decision = decide_lost_end_verdict(seen)
    record = RowRecord(
        row=row,
        fault='Asynchronous failover that loses the end of attempts whose worker lives' if lose else 'Asynchronous failover without a loss',
        invariant='A begun attempt ends as long as any worker lives, and an attempt that still runs is not ended',
        clients='Python',
        precondition='Linux Docker host; PostgreSQL primary with asynchronous standby and Toxiproxy replication cut',
        verdict=decision.verdict,
        calibrated=(env.timing.name == 'default-bounds'),
        summary=f'{decision.verdict.value} ({decision.reason}): {decision.fault_proof or seen.setup_error or seen.post_fault_error or ""}',
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': env.timing.name,
            'healed_after_s': seen.healed_after_s,
            'error': seen.setup_error or seen.post_fault_error,
        },
    )
    try:
        if staged is None:
            env.capture_logs(row)
            env.reporter.record(record)
            env.reporter.flush()
        else:
            runs = (staged.no_retry, staged.retry, staged.capped, staged.running)
            await env.verify_and_record(record, expected_task_ids=[db_uuid_of(ref) for ref in runs])
    finally:
        for service in ('worker', 'reaper'):
            try:
                await asyncio.to_thread(env.docker.ensure_stopped, service)
            except CLEANUP_OPERATIONAL_ERRORS as error:
                env.teardown_errors.append(f'stop {service}: {type(error).__name__}: {error}')


@pytest.mark.fault_row('L55-worker-lives')
@pytest.mark.asyncio(loop_scope='session')
async def test_l55_the_worker_lives(tier2_env: Tier2FaultEnv) -> None:
    await _run_row(tier2_env, 'L55-worker-lives', lose=True, stop=False)


@pytest.mark.fault_row('L55-worker-stops')
@pytest.mark.asyncio(loop_scope='session')
async def test_l55_the_worker_stops(tier2_env: Tier2FaultEnv) -> None:
    await _run_row(tier2_env, 'L55-worker-stops', lose=True, stop=True)


@pytest.mark.fault_row('L55-nothing-lost')
@pytest.mark.asyncio(loop_scope='session')
async def test_l55_nothing_is_lost(tier2_env: Tier2FaultEnv) -> None:
    await _run_row(tier2_env, 'L55-nothing-lost', lose=False, stop=False)
