"""Tier 2 Fault Row L28: statement cancel through PgBouncer transaction mode, with and without peering.

Proves ``P12/cancel`` as two independent row verdicts so neither sub-case colors the other:
- ``L28-peered``: runs two transaction-mode PgBouncer v1.24.1 instances with ``[peers]`` configured
  (``pgbouncer-peer-1`` / ``pgbouncer-peer-2``, proven via ``SHOW CONFIG`` / ``SHOW PEERS``) behind a
  deterministic wire-level ``PgBouncerCancelRouter`` routing 100% of query connections to peer 1 and
  100% of ``CancelRequest`` packets to peer 2. Holds ``LOCK TABLE perennial.perennial_task_runs IN ACCESS
  EXCLUSIVE MODE``. A read (``app.state``) waits for it on the warmed connection, the ``CancelRequest``
  goes to peer 2, the waiter leaves ``pg_locks`` while the table is still locked, and the read ends within
  ``[P - 0.25s, P + CANCEL_GRACE - 1.0s]`` with ``NotRead(TransientError(DATABASE_STATEMENT_TIMED_OUT))``. Its
  connection is not used again. Then a send waits for the same lock. The core sends no cancel for it: it answers
  ``MaybeSent`` at ``P``, still waits in ``pg_locks``, and commits once when the lock is free.
- ``L28-unpeered``: the same read against two unpeered transaction-mode PgBouncer v1.24.1 instances
  (``pgbouncer-nopeer-1`` / ``pgbouncer-nopeer-2``, ``peer_id=0`` and empty ``SHOW PEERS``). The cancel goes to peer 2,
  which drops it: the waiter stays in ``pg_locks``, the read ends within ``[P + CANCEL_GRACE - 0.25s,
  P + WORST_END_AFTER_DEADLINE + 2.0s]`` with ``NotRead(TransientError(...))``, and the next send opens a new
  connection.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from datetime import timedelta
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

import perennial

from faults.tier1.app import instance as tier1_instance
from faults.tier1.app.instance import app, fault_echo
from faults.tier1.harness.compat_api import Succeeded, TaskHandle, is_ok
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    db_uuid_of,
    wait_task_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.pgbouncer import (
    PgBouncerAdminSnapshot,
    PgBouncerCancelRouter,
    wait_pgbouncer_ready,
)
from faults.tier2.harness.verdicts import (
    L28_ACQUIRE_TIMEOUT_S,
    L28PeeredObservation,
    L28ErrorKind,
    L28UnpeeredObservation,
    classify_l28_outcome,
    decide_l28_peered_verdict,
    decide_l28_unpeered_verdict,
    derive_l28_cancel_bounds,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    TIER2_WORKER_CLIENT_APP_NAMES,
    Tier2FaultEnv,
)

PEERED_SERVICES: Final[tuple[str, ...]] = ('pgbouncer-peer-1', 'pgbouncer-peer-2')
UNPEERED_SERVICES: Final[tuple[str, ...]] = ('pgbouncer-nopeer-1', 'pgbouncer-nopeer-2')
PEERED_PROBE_APP_NAME: Final = 'l28_peered_probe'
UNPEERED_PROBE_APP_NAME: Final = 'l28_unpeered_probe'
PGBOUNCER_PORT: Final = 6432
PGBOUNCER_READY_TIMEOUT_S: Final = 30.0
LOCK_WAITER_POLL_S: Final = 0.05
LOCK_WAITER_OBSERVE_TIMEOUT_S: Final = 10.0
LOCK_CLEAR_SETTLE_TIMEOUT_S: Final = 2.0
UNPEERED_CANCEL_SETTLE_S: Final = 0.6
SEND_SAFETY_EXTRA_S: Final = 10.0
TASK_COMPLETE_TIMEOUT_S: Final = 45.0
ORPHAN_SETTLE_S: Final = 1.0
READ_RETRY_TIMEOUT_S: Final = 15.0
READ_RETRY_SLEEP_S: Final = 0.25

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    TimeoutError,
    psycopg.Error,
    OSError,
    http.client.HTTPException,
    RuntimeError,
    json.JSONDecodeError,
)

L28_CLOCK_DOCUMENTATION: Final[dict[str, tuple[str, ...]]] = {
    'runner_monotonic': (
        'duration_s',
        'elapsed_s',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L28 preconditions fail before fault injection begins."""


def _acquire_tasks_exclusive_lock(db_url: str) -> psycopg.Connection[Any]:
    """Open a dedicated transaction holding ``ACCESS EXCLUSIVE`` on ``perennial.perennial_task_runs``.

    The transaction stays idle for longer than the deadline of a send, so it turns off the
    ``idle_in_transaction_session_timeout`` that the fault database sets for every session.
    """
    conn = psycopg.connect(db_url, autocommit=False, connect_timeout=5)
    try:
        with conn.cursor() as cur:
            cur.execute('SET LOCAL idle_in_transaction_session_timeout = 0')
            cur.execute('LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE')
    except BaseException:
        conn.close()
        raise
    return conn


def _release_lock_connection(
    conn: psycopg.Connection[Any] | None,
    cleanup_errors: list[str],
    *,
    label: str,
) -> None:
    if conn is None:
        return
    try:
        try:
            conn.rollback()
        finally:
            conn.close()
    except psycopg.Error as exc:
        cleanup_errors.append(f'{label}: release lock connection: {type(exc).__name__}: {exc}')


def _count_tasks_lock_waiters(db_url: str) -> int:
    """Count the other sessions that wait (``NOT granted``) for ``perennial.perennial_task_runs`` or a partition of it.

    ``LOCK TABLE`` locks the partitions too, and a read by run id names the partition of its day. The partitions come
    from ``pg_inherits``: ``pg_partition_tree`` would wait for the lock itself.
    """
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH RECURSIVE tree(relation) AS (
                    SELECT 'perennial.perennial_task_runs'::regclass::oid
                    UNION ALL
                    SELECT i.inhrelid FROM pg_inherits i JOIN tree ON i.inhparent = tree.relation
                )
                SELECT count(DISTINCT a.pid)
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE l.relation IN (SELECT relation FROM tree)
                  AND NOT l.granted
                  AND a.pid <> pg_backend_pid()
                """,
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _count_task_rows_by_id(db_url: str, task_id: UUID) -> int:
    """Count live rows for ``task_id`` in ``perennial.perennial_task_runs`` (read-only)."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM perennial.perennial_task_runs WHERE id = %s', (task_id,))
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _build_pgbouncer_probe_app(
    *,
    router_port: int,
    session_db_url: str,
    pool_timeout_seconds: int,
    application_name: str,
) -> perennial.AsyncPerennial:
    """Build a single-connection transaction-mode PgBouncer producer app with ``give_up_after=0``."""
    db_url = (
        f'postgresql://perennial:perennial@127.0.0.1:{router_port}/perennial_faults'
        f'?sslmode=disable&application_name={application_name}'
    )
    created = perennial.AsyncPerennial.create(
        tier1_instance.definitions,
        database=perennial.Database(
            url=db_url,
            pool_size=1,
            acquire_timeout=timedelta(seconds=pool_timeout_seconds),
            pooler_session_url=session_db_url,
        ),
        give_up_after=timedelta(0),
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'l28 probe_app create refused: {created.error}')
    return created.value


def _verify_peered_snapshots(
    peer1: PgBouncerAdminSnapshot,
    peer2: PgBouncerAdminSnapshot,
) -> bool:
    return (
        peer1.pool_mode == 'transaction'
        and peer2.pool_mode == 'transaction'
        and peer1.peer_id == 1
        and peer2.peer_id == 2
        and peer1.peer_ids == (1, 2)
        and peer2.peer_ids == (1, 2)
    )


def _verify_unpeered_snapshots(
    nopeer1: PgBouncerAdminSnapshot,
    nopeer2: PgBouncerAdminSnapshot,
) -> bool:
    return (
        nopeer1.pool_mode == 'transaction'
        and nopeer2.pool_mode == 'transaction'
        and nopeer1.peer_id == 0
        and nopeer2.peer_id == 0
        and nopeer1.peer_ids == ()
        and nopeer2.peer_ids == ()
    )


async def _wait_lock_waiter_present(
    db_url: str,
    read_task: asyncio.Task[Any],
    *,
    timeout_s: float = LOCK_WAITER_OBSERVE_TIMEOUT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and not read_task.done():
        waiters = await asyncio.to_thread(_count_tasks_lock_waiters, db_url)
        if waiters >= 1:
            return True
        await asyncio.sleep(LOCK_WAITER_POLL_S)
    return (await asyncio.to_thread(_count_tasks_lock_waiters, db_url)) >= 1


async def _wait_lock_waiters_cleared(
    db_url: str,
    *,
    timeout_s: float = LOCK_CLEAR_SETTLE_TIMEOUT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        waiters = await asyncio.to_thread(_count_tasks_lock_waiters, db_url)
        if waiters == 0:
            return True
        await asyncio.sleep(LOCK_WAITER_POLL_S)
    return (await asyncio.to_thread(_count_tasks_lock_waiters, db_url)) == 0


async def _wait_task_completed_exact(
    ref: Any,
    expected_label: str,
) -> bool:
    detail = await wait_task_detail(
        app,
        ref,
        timeout_s=TASK_COMPLETE_TIMEOUT_S,
    )
    if detail.task_row.status != 'COMPLETED':
        return False
    res = await TaskHandle(ref).get_async(wait_ms=5_000)
    return is_ok(res) and isinstance(res.ok_value, Succeeded) and res.ok_value.value == expected_label


async def _cleanup_pgbouncer_and_backends(
    tier2_env: Tier2FaultEnv,
    *,
    services: tuple[str, ...],
    probe_app_name: str,
    cleanup_errors: list[str],
    label: str,
) -> None:
    """Stop PgBouncer services, stop worker, and assert zero leftover probe/worker backends."""
    for svc in services:
        try:
            await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            state = await asyncio.to_thread(tier2_env.docker.inspect, svc)
            if state.running:
                cleanup_errors.append(f'{label}: {svc} remained running after cleanup stop')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'{label}: stop {svc}: {type(exc).__name__}: {exc}')

    try:
        await asyncio.to_thread(
            tier2_env.stop_service_recorded,
            'worker',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'{label}: stop worker: {type(exc).__name__}: {exc}')

    try:
        leftovers = await asyncio.to_thread(
            tier2_env.wait_worker_backends_gone,
            db_url=tier2_env.primary_direct_db_url,
            app_names=(*TIER2_WORKER_CLIENT_APP_NAMES, probe_app_name),
        )
        if leftovers:
            cleanup_errors.append(f'{label}: leftover probe/worker backends on primary: {leftovers}')
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'{label}: leftover backend check: {type(exc).__name__}: {exc}')


# --------------------------------------------------------------------------- #
# L28-peered (P12/cancel with PgBouncer peering)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L28-peered')
@pytest.mark.asyncio(loop_scope='session')
async def test_l28_pgbouncer_cancel_peered(tier2_env: Tier2FaultEnv) -> None:
    """L28-peered: cross-peer PgBouncer cancel -> 57014, 0 rows committed, connection discarded."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l28_cancel_bounds()
    run_id = tier2_env.new_run_id('l28_peered')

    tier2_env.reset_fault_state()
    if tier2_env.cluster_needs_reinit:
        await tier2_env.reset_replication_cluster()

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    cfg_verified = False
    warmup_send_ok = False
    lock_waiter_observed = False
    blocked_read_new_connections = -1
    cancel_packets_routed = 0
    lock_waiter_cleared_while_locked = False
    read_timed_out_past_safety = False
    read_returned_error = False
    error_retryable = False
    read_error_kind = L28ErrorKind.NOT_AN_ERROR
    cause_class: str | None = None
    cause_sqlstate: str | None = None
    elapsed_s: float | None = None
    blocked_task_id: UUID | None = None
    blocked_send_maybe_sent = False
    blocked_send_cancel_packets = -1
    blocked_send_elapsed_s: float | None = None
    blocked_send_waiter_persisted = False
    blocked_send_committed_rows = -1
    followup_send_ok = False
    followup_task_completed_ok = False
    followup_new_connections = 0
    worker_alive_zero_restarts = False
    all_committed_tasks_drained = False

    peer1_snap: PgBouncerAdminSnapshot | None = None
    peer2_snap: PgBouncerAdminSnapshot | None = None
    committed_tasks: list[tuple[UUID, Any, str]] = []
    expected_task_ids: list[str] = []
    conns_after_warmup = 0
    conns_during_blocked = 0
    error_message_sample = ''

    router = PgBouncerCancelRouter(
        query_host='pgbouncer-peer-1',
        query_port=PGBOUNCER_PORT,
        cancel_host='pgbouncer-peer-2',
        cancel_port=PGBOUNCER_PORT,
    )
    probe_app: perennial.AsyncPerennial | None = None
    lock_conn: psycopg.Connection[Any] | None = None

    try:
        try:
            for svc in ('worker', 'reaper'):
                tier2_env.stop_service_recorded(
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            tier2_env.reset_fault_state()

            for svc in PEERED_SERVICES:
                await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, svc)

            peer1_snap = await asyncio.to_thread(
                wait_pgbouncer_ready,
                'pgbouncer-peer-1',
                PGBOUNCER_PORT,
                timeout_s=PGBOUNCER_READY_TIMEOUT_S,
            )
            peer2_snap = await asyncio.to_thread(
                wait_pgbouncer_ready,
                'pgbouncer-peer-2',
                PGBOUNCER_PORT,
                timeout_s=PGBOUNCER_READY_TIMEOUT_S,
            )
            cfg_verified = _verify_peered_snapshots(peer1_snap, peer2_snap)

            router_port = await router.start()
            probe_app = _build_pgbouncer_probe_app(
                router_port=router_port,
                session_db_url=tier2_env.producer_proxy_db_url,
                pool_timeout_seconds=L28_ACQUIRE_TIMEOUT_S,
                application_name=PEERED_PROBE_APP_NAME,
            )

            warmup_label = f'{run_id}_warmup'
            warmup_res = await probe_app.send(fault_echo, {'label': warmup_label})
            if not isinstance(warmup_res, perennial.Sent):
                raise _PreFaultSetupError(f'the warm-up send failed: {warmup_res!r}')
            else:
                warmup_send_ok = True
                committed_tasks.append((UUID(db_uuid_of(warmup_res.run)), warmup_res.run, warmup_label))
            conns_after_warmup = router.query_connections_opened
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        tier2_env.mark_fault_injected('L28-peered cross-peer PgBouncer cancel under ACCESS EXCLUSIVE lock')

        lock_conn = await asyncio.to_thread(
            _acquire_tasks_exclusive_lock,
            tier2_env.primary_direct_db_url,
        )
        t0 = time.monotonic()
        read_task = asyncio.create_task(probe_app.state(warmup_res.run))
        lock_waiter_observed = await _wait_lock_waiter_present(
            tier2_env.primary_direct_db_url,
            read_task,
        )
        # Reuse gate: the blocked read must reuse the single warmed pooled connection (0 new conns).
        conns_during_blocked = router.query_connections_opened
        blocked_read_new_connections = conns_during_blocked - conns_after_warmup

        read_result: Any = None
        try:
            read_result = await asyncio.wait_for(
                read_task,
                timeout=bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S,
            )
            elapsed_s = round(time.monotonic() - t0, 3)
        except TimeoutError:
            read_timed_out_past_safety = True
            elapsed_s = round(time.monotonic() - t0, 3)
            read_task.cancel()
            await asyncio.gather(read_task, return_exceptions=True)

        cancel_packets_routed = router.cancel_packets_routed_to_peer2

        # While the table lock is STILL held, verify the cancelled backend cleared from pg_locks.
        if not read_timed_out_past_safety:
            lock_waiter_cleared_while_locked = await _wait_lock_waiters_cleared(
                tier2_env.primary_direct_db_url,
            )

        # A send can write, so the core sends no cancel for it. It waits for the lock also after its deadline.
        if not read_timed_out_past_safety:
            t_send = time.monotonic()
            blocked_send = await asyncio.wait_for(
                probe_app.send(fault_echo, {'label': f'{run_id}_blocked'}),
                timeout=bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S,
            )
            blocked_send_elapsed_s = round(time.monotonic() - t_send, 3)
            blocked_send_cancel_packets = router.cancel_packets_routed_to_peer2 - cancel_packets_routed
            blocked_send_waiter_persisted = (
                await asyncio.to_thread(_count_tasks_lock_waiters, tier2_env.primary_direct_db_url)
            ) >= 1
            if isinstance(blocked_send, perennial.MaybeSent):
                blocked_send_maybe_sent = True
                blocked_task_id = UUID(db_uuid_of(blocked_send.run))
                committed_tasks.append((blocked_task_id, blocked_send.run, f'{run_id}_blocked'))

        await asyncio.to_thread(
            _release_lock_connection,
            lock_conn,
            cleanup_errors,
            label='L28-peered',
        )
        lock_conn = None

        if not read_timed_out_past_safety:
            if isinstance(read_result, perennial.NotRead):
                read_returned_error = True
                error_message_sample = getattr(read_result.reason, 'detail', repr(read_result.reason))
                classified = classify_l28_outcome(read_result)
                read_error_kind = classified.kind
                error_retryable = classified.retryable
                cause_class = classified.cause_class
                cause_sqlstate = classified.cause_sqlstate

            if blocked_task_id is not None:
                # The lock is free: the server ends the statement of the send, and it commits.
                await asyncio.sleep(ORPHAN_SETTLE_S)
                blocked_send_committed_rows = await asyncio.to_thread(
                    _count_task_rows_by_id,
                    tier2_env.primary_direct_db_url,
                    blocked_task_id,
                )

            # Follow-up send on the exact same pool_size=1 client must open a fresh connection (discard proof).
            followup_label = f'{run_id}_followup'
            followup_res = await probe_app.send(fault_echo, {'label': followup_label})
            if isinstance(followup_res, perennial.Sent):
                followup_send_ok = True
                committed_tasks.append((UUID(db_uuid_of(followup_res.run)), followup_res.run, followup_label))
            followup_new_connections = router.query_connections_opened - conns_during_blocked

            await tier2_env.start_worker_ready()
            all_done = True
            for task_id, ref, label in committed_tasks:
                expected_task_ids.append(str(task_id))
                ok = await _wait_task_completed_exact(ref, label)
                if not ok:
                    all_done = False
                if label == followup_label:
                    followup_task_completed_ok = ok
            worker_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            worker_alive_zero_restarts = worker_state.running and worker_state.restart_count == 0
            all_committed_tasks_drained = all_done
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _release_lock_connection,
            lock_conn,
            cleanup_errors,
            label='L28-peered finally',
        )
        if probe_app is not None:
            try:
                await probe_app.close()
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L28-peered close probe_app: {type(exc).__name__}: {exc}')
        await router.stop()
        await _cleanup_pgbouncer_and_backends(
            tier2_env,
            services=PEERED_SERVICES,
            probe_app_name=PEERED_PROBE_APP_NAME,
            cleanup_errors=cleanup_errors,
            label='L28-peered',
        )

    obs = L28PeeredObservation(
        bounds=bounds,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
        pgbouncer_config_verified=cfg_verified,
        warmup_send_ok=warmup_send_ok,
        lock_waiter_observed=lock_waiter_observed,
        blocked_read_new_connections=blocked_read_new_connections,
        cancel_packets_routed_to_peer2=cancel_packets_routed,
        lock_waiter_cleared_while_locked=lock_waiter_cleared_while_locked,
        read_timed_out_past_safety=read_timed_out_past_safety,
        read_returned_error=read_returned_error,
        error_retryable=error_retryable,
        read_error_kind=read_error_kind,
        cause_class=cause_class,
        cause_sqlstate=cause_sqlstate,
        elapsed_s=elapsed_s,
        blocked_send_maybe_sent=blocked_send_maybe_sent,
        blocked_send_cancel_packets=blocked_send_cancel_packets,
        blocked_send_elapsed_s=blocked_send_elapsed_s,
        blocked_send_waiter_persisted=blocked_send_waiter_persisted,
        blocked_send_committed_rows=blocked_send_committed_rows,
        followup_send_ok=followup_send_ok,
        followup_task_completed_ok=followup_task_completed_ok,
        followup_new_connections=followup_new_connections,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        all_committed_tasks_drained=all_committed_tasks_drained,
    )
    decision = decide_l28_peered_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    summary = (
        f'{decision.verdict.value} ({decision.reason}): P={bounds.send_deadline_s:g}s '
        f'reused={blocked_read_new_connections == 0} cancel_peer2={cancel_packets_routed} '
        f'cleared={lock_waiter_cleared_while_locked} hung={read_timed_out_past_safety} '
        f'elapsed={elapsed_s}s kind={read_error_kind.value} sqlstate={cause_sqlstate} '
        f'send(maybe={blocked_send_maybe_sent} cancels={blocked_send_cancel_packets} committed={blocked_send_committed_rows}) followup_new_conns={followup_new_connections}'
    )
    if post_fault_error:
        summary = f'{summary} | error={post_fault_error}'
    if cleanup_errors:
        summary = f'{summary} | cleanup_errors={"; ".join(cleanup_errors)}'

    record = RowRecord(
        row='L28-peered',
        fault='Statement cancel through two peered PgBouncer transaction-mode processes (CancelRequest routed to peer 2)',
        invariant=(
            'With peering: a blocked read is cancelled (57014) within [P - 0.25s, P + CANCEL_GRACE - 1s], leaves the '
            'lock queue while the table is locked, and its connection is not used again. A blocked send gets no '
            'cancel: MaybeSent at P, and one commit when the lock is free'
        ),
        clients='Python',
        precondition=(
            f'Linux Docker host (Docker socket); PgBouncer v1.24.1 transaction mode with [peers] '
            f'(peer_id=1/2, peers=(1,2)), split URLs, deterministic CancelRequest router; '
            f'profile={timing.name} (P={bounds.send_deadline_s:g}s)'
        ),
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'clocks': {k: list(v) for k, v in L28_CLOCK_DOCUMENTATION.items()},
            'bounds': {
                'send_deadline_s': bounds.send_deadline_s,
                'cancel_request_bound_s': bounds.cancel_request_bound_s,
                'cancel_grace_s': bounds.cancel_grace_s,
                'cancelled_write_end_s': bounds.cancelled_write_end_s,
                'peered_lower_s': bounds.peered_lower_s,
                'peered_upper_s': bounds.peered_upper_s,
            },
            'peer1': (
                {'pool_mode': peer1_snap.pool_mode, 'peer_id': peer1_snap.peer_id, 'peer_ids': list(peer1_snap.peer_ids)}
                if peer1_snap is not None
                else None
            ),
            'peer2': (
                {'pool_mode': peer2_snap.pool_mode, 'peer_id': peer2_snap.peer_id, 'peer_ids': list(peer2_snap.peer_ids)}
                if peer2_snap is not None
                else None
            ),
            'conns_after_warmup': conns_after_warmup,
            'conns_during_blocked': conns_during_blocked,
            'blocked_read_new_connections': blocked_read_new_connections,
            'followup_new_connections': followup_new_connections,
            'cancel_packets_routed_to_peer2': cancel_packets_routed,
            'lock_waiter_observed': lock_waiter_observed,
            'lock_waiter_cleared_while_locked': lock_waiter_cleared_while_locked,
            'read_timed_out_past_safety': read_timed_out_past_safety,
            'elapsed_s': elapsed_s,
            'read_error_kind': read_error_kind.value,
            'cause_class': cause_class,
            'cause_sqlstate': cause_sqlstate,
            'error_retryable': error_retryable,
            'blocked_send_maybe_sent': blocked_send_maybe_sent,
            'blocked_send_cancel_packets': blocked_send_cancel_packets,
            'blocked_send_elapsed_s': blocked_send_elapsed_s,
            'blocked_send_waiter_persisted': blocked_send_waiter_persisted,
            'blocked_send_committed_rows': blocked_send_committed_rows,
            'followup_send_ok': followup_send_ok,
            'followup_task_completed_ok': followup_task_completed_ok,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'all_committed_tasks_drained': all_committed_tasks_drained,
            'error_message_sample': error_message_sample[:240],
            'decision_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )

    if setup_failed:
        tier2_env.capture_logs('L28-peered')
        tier2_env.reporter.record(record)
    else:
        await tier2_env.verify_and_record(
            record,
            expected_task_ids=expected_task_ids,
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
    if cleanup_errors:
        pytest.fail(f'L28-peered cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


# --------------------------------------------------------------------------- #
# L28-unpeered (P12/cancel without PgBouncer peering)
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L28-unpeered')
@pytest.mark.asyncio(loop_scope='session')
async def test_l28_pgbouncer_cancel_unpeered(tier2_env: Tier2FaultEnv) -> None:
    """L28-unpeered: unpeered PgBouncer cancel drop -> OutcomeUnknown within P + E and discard."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l28_cancel_bounds()
    run_id = tier2_env.new_run_id('l28_unpeered')

    tier2_env.reset_fault_state()
    if tier2_env.cluster_needs_reinit:
        await tier2_env.reset_replication_cluster()

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    cfg_verified = False
    warmup_send_ok = False
    lock_waiter_observed = False
    blocked_read_new_connections = -1
    cancel_packets_routed = 0
    lock_waiter_persisted_after_cancel = False
    read_timed_out_past_safety = False
    read_returned_error = False
    error_retryable = False
    read_error_kind = L28ErrorKind.NOT_AN_ERROR
    cause_class: str | None = None
    cause_sqlstate: str | None = None
    elapsed_s: float | None = None
    followup_send_ok = False
    followup_task_completed_ok = False
    followup_new_connections = 0
    worker_alive_zero_restarts = False
    all_committed_tasks_drained = False

    nopeer1_snap: PgBouncerAdminSnapshot | None = None
    nopeer2_snap: PgBouncerAdminSnapshot | None = None
    committed_tasks: list[tuple[UUID, Any, str]] = []
    expected_task_ids: list[str] = []
    conns_after_warmup = 0
    conns_during_blocked = 0
    error_message_sample = ''

    router = PgBouncerCancelRouter(
        query_host='pgbouncer-nopeer-1',
        query_port=PGBOUNCER_PORT,
        cancel_host='pgbouncer-nopeer-2',
        cancel_port=PGBOUNCER_PORT,
    )
    probe_app: perennial.AsyncPerennial | None = None
    lock_conn: psycopg.Connection[Any] | None = None

    try:
        try:
            for svc in ('worker', 'reaper'):
                tier2_env.stop_service_recorded(
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            tier2_env.reset_fault_state()

            for svc in UNPEERED_SERVICES:
                await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, svc)

            nopeer1_snap = await asyncio.to_thread(
                wait_pgbouncer_ready,
                'pgbouncer-nopeer-1',
                PGBOUNCER_PORT,
                timeout_s=PGBOUNCER_READY_TIMEOUT_S,
            )
            nopeer2_snap = await asyncio.to_thread(
                wait_pgbouncer_ready,
                'pgbouncer-nopeer-2',
                PGBOUNCER_PORT,
                timeout_s=PGBOUNCER_READY_TIMEOUT_S,
            )
            cfg_verified = _verify_unpeered_snapshots(nopeer1_snap, nopeer2_snap)

            router_port = await router.start()
            probe_app = _build_pgbouncer_probe_app(
                router_port=router_port,
                session_db_url=tier2_env.producer_proxy_db_url,
                pool_timeout_seconds=L28_ACQUIRE_TIMEOUT_S,
                application_name=UNPEERED_PROBE_APP_NAME,
            )

            warmup_label = f'{run_id}_warmup'
            warmup_res = await probe_app.send(fault_echo, {'label': warmup_label})
            if not isinstance(warmup_res, perennial.Sent):
                raise _PreFaultSetupError(f'the warm-up send failed: {warmup_res!r}')
            else:
                warmup_send_ok = True
                committed_tasks.append((UUID(db_uuid_of(warmup_res.run)), warmup_res.run, warmup_label))
            conns_after_warmup = router.query_connections_opened
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        tier2_env.mark_fault_injected('L28-unpeered unpeered PgBouncer cancel drop under ACCESS EXCLUSIVE lock')

        lock_conn = await asyncio.to_thread(
            _acquire_tasks_exclusive_lock,
            tier2_env.primary_direct_db_url,
        )
        t0 = time.monotonic()
        read_task = asyncio.create_task(probe_app.state(warmup_res.run))
        lock_waiter_observed = await _wait_lock_waiter_present(
            tier2_env.primary_direct_db_url,
            read_task,
        )
        # Reuse gate: the blocked read must reuse the single warmed pooled connection (0 new conns).
        conns_during_blocked = router.query_connections_opened
        blocked_read_new_connections = conns_during_blocked - conns_after_warmup

        # Wait until CancelRequest routes to unpeered peer 2, then confirm the PG waiter persists.
        cancel_deadline = time.monotonic() + bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S
        while time.monotonic() < cancel_deadline and not read_task.done():
            if router.cancel_packets_routed_to_peer2 >= 1:
                await asyncio.sleep(UNPEERED_CANCEL_SETTLE_S)
                if not read_task.done():
                    waiters = await asyncio.to_thread(
                        _count_tasks_lock_waiters,
                        tier2_env.primary_direct_db_url,
                    )
                    lock_waiter_persisted_after_cancel = waiters >= 1
                break
            await asyncio.sleep(LOCK_WAITER_POLL_S)

        read_result: Any = None
        remaining_safety = max(0.1, (t0 + bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S) - time.monotonic())
        try:
            read_result = await asyncio.wait_for(read_task, timeout=remaining_safety)
            elapsed_s = round(time.monotonic() - t0, 3)
        except TimeoutError:
            read_timed_out_past_safety = True
            elapsed_s = round(time.monotonic() - t0, 3)
            read_task.cancel()
            await asyncio.gather(read_task, return_exceptions=True)

        cancel_packets_routed = router.cancel_packets_routed_to_peer2

        await asyncio.to_thread(
            _release_lock_connection,
            lock_conn,
            cleanup_errors,
            label='L28-unpeered',
        )
        lock_conn = None
        await asyncio.sleep(ORPHAN_SETTLE_S)

        if not read_timed_out_past_safety:
            if isinstance(read_result, perennial.NotRead):
                read_returned_error = True
                error_message_sample = getattr(read_result.reason, 'detail', repr(read_result.reason))
                classified = classify_l28_outcome(read_result)
                read_error_kind = classified.kind
                error_retryable = classified.retryable
                cause_class = classified.cause_class
                cause_sqlstate = classified.cause_sqlstate

            # Follow-up on the exact same pool_size=1 client must discard & open a fresh TCP connection.
            followup_label = f'{run_id}_followup'
            followup_res = await probe_app.send(fault_echo, {'label': followup_label})
            if isinstance(followup_res, perennial.Sent):
                followup_send_ok = True
                committed_tasks.append((UUID(db_uuid_of(followup_res.run)), followup_res.run, followup_label))
            followup_new_connections = router.query_connections_opened - conns_during_blocked

            await tier2_env.start_worker_ready()
            all_done = True
            for task_id, ref, label in committed_tasks:
                expected_task_ids.append(str(task_id))
                ok = await _wait_task_completed_exact(ref, label)
                if not ok:
                    all_done = False
                if label == followup_label:
                    followup_task_completed_ok = ok

            worker_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
            worker_alive_zero_restarts = worker_state.running and worker_state.restart_count == 0
            all_committed_tasks_drained = all_done
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _release_lock_connection,
            lock_conn,
            cleanup_errors,
            label='L28-unpeered finally',
        )
        if probe_app is not None:
            try:
                await probe_app.close()
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L28-unpeered close probe_app: {type(exc).__name__}: {exc}')
        await router.stop()
        await _cleanup_pgbouncer_and_backends(
            tier2_env,
            services=UNPEERED_SERVICES,
            probe_app_name=UNPEERED_PROBE_APP_NAME,
            cleanup_errors=cleanup_errors,
            label='L28-unpeered',
        )

    obs = L28UnpeeredObservation(
        bounds=bounds,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
        pgbouncer_config_verified=cfg_verified,
        warmup_send_ok=warmup_send_ok,
        lock_waiter_observed=lock_waiter_observed,
        blocked_read_new_connections=blocked_read_new_connections,
        cancel_packets_routed_to_peer2=cancel_packets_routed,
        lock_waiter_persisted_after_cancel=lock_waiter_persisted_after_cancel,
        read_timed_out_past_safety=read_timed_out_past_safety,
        read_returned_error=read_returned_error,
        error_retryable=error_retryable,
        read_error_kind=read_error_kind,
        cause_class=cause_class,
        cause_sqlstate=cause_sqlstate,
        elapsed_s=elapsed_s,
        followup_send_ok=followup_send_ok,
        followup_task_completed_ok=followup_task_completed_ok,
        followup_new_connections=followup_new_connections,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        all_committed_tasks_drained=all_committed_tasks_drained,
    )
    decision = decide_l28_unpeered_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    summary = (
        f'{decision.verdict.value} ({decision.reason}): P={bounds.send_deadline_s:g}s '
        f'reused={blocked_read_new_connections == 0} cancel_peer2={cancel_packets_routed} '
        f'persisted={lock_waiter_persisted_after_cancel} hung={read_timed_out_past_safety} '
        f'elapsed={elapsed_s}s kind={read_error_kind.value} cause={cause_class} '
        f'followup_new_conns={followup_new_connections}'
    )
    if post_fault_error:
        summary = f'{summary} | error={post_fault_error}'
    if cleanup_errors:
        summary = f'{summary} | cleanup_errors={"; ".join(cleanup_errors)}'

    record = RowRecord(
        row='L28-unpeered',
        fault='Statement cancel through two unpeered PgBouncer transaction-mode processes (CancelRequest dropped at peer 2)',
        invariant=(
            'Without peering: a blocked read stays in the lock queue after the cancel, a transient refusal '
            '(no reply) within [P + CANCEL_GRACE - 0.25s, P + WORST_END_AFTER_DEADLINE + 2s], '
            'warm-connection reuse followed by connection discard on follow-up'
        ),
        clients='Python',
        precondition=(
            f'Linux Docker host (Docker socket); PgBouncer v1.24.1 transaction mode without peering '
            f'(peer_id=0, peers=()), split URLs, deterministic CancelRequest router; '
            f'profile={timing.name} (P={bounds.send_deadline_s:g}s)'
        ),
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'clocks': {k: list(v) for k, v in L28_CLOCK_DOCUMENTATION.items()},
            'bounds': {
                'send_deadline_s': bounds.send_deadline_s,
                'cancel_request_bound_s': bounds.cancel_request_bound_s,
                'cancel_grace_s': bounds.cancel_grace_s,
                'cancelled_write_end_s': bounds.cancelled_write_end_s,
                'unpeered_lower_s': bounds.unpeered_lower_s,
                'unpeered_upper_s': bounds.unpeered_upper_s,
            },
            'nopeer1': (
                {'pool_mode': nopeer1_snap.pool_mode, 'peer_id': nopeer1_snap.peer_id, 'peer_ids': list(nopeer1_snap.peer_ids)}
                if nopeer1_snap is not None
                else None
            ),
            'nopeer2': (
                {'pool_mode': nopeer2_snap.pool_mode, 'peer_id': nopeer2_snap.peer_id, 'peer_ids': list(nopeer2_snap.peer_ids)}
                if nopeer2_snap is not None
                else None
            ),
            'conns_after_warmup': conns_after_warmup,
            'conns_during_blocked': conns_during_blocked,
            'blocked_read_new_connections': blocked_read_new_connections,
            'followup_new_connections': followup_new_connections,
            'cancel_packets_routed_to_peer2': cancel_packets_routed,
            'lock_waiter_observed': lock_waiter_observed,
            'lock_waiter_persisted_after_cancel': lock_waiter_persisted_after_cancel,
            'read_timed_out_past_safety': read_timed_out_past_safety,
            'elapsed_s': elapsed_s,
            'read_error_kind': read_error_kind.value,
            'cause_class': cause_class,
            'cause_sqlstate': cause_sqlstate,
            'error_retryable': error_retryable,
            'followup_send_ok': followup_send_ok,
            'followup_task_completed_ok': followup_task_completed_ok,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'all_committed_tasks_drained': all_committed_tasks_drained,
            'error_message_sample': error_message_sample[:240],
            'decision_reason': decision.reason,
            'cleanup_errors': cleanup_errors,
        },
    )

    if setup_failed:
        tier2_env.capture_logs('L28-unpeered')
        tier2_env.reporter.record(record)
    else:
        await tier2_env.verify_and_record(
            record,
            expected_task_ids=expected_task_ids,
            final_exit_expectation=ExitExpectation.CLEAN_STOP,
        )
    if cleanup_errors:
        pytest.fail(f'L28-unpeered cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')
