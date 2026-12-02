"""Tier 2 Fault Row L28: statement cancel through PgBouncer transaction mode, with and without peering.

Proves ``pooler-support/cancel``:
- Runs two transaction-mode PgBouncer pairs against PostgreSQL through a deterministic wire-level
  ``PgBouncerCancelRouter`` that routes 100% of startup/query connections to peer 1 and 100% of
  PostgreSQL ``CancelRequest`` packets (``len=16, code=80877102``) to peer 2.
- Verifies public PgBouncer ``SHOW CONFIG`` / ``SHOW PEERS`` preconditions on all four instances
  (``pool_mode=transaction``, ``peer_id=1/2`` + ``peers=(1, 2)`` for peered; ``peer_id=0`` +
  ``peers=()`` for unpeered).
- Sub-case A (with peering): holds ``LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`` so a send
  from a pre-warmed ``pool_size=1, max_overflow=0`` client crosses deadline ``P``. Proves the
  blocked waiter appears in ``pg_locks``, ``CancelRequest`` routes to peer 2, peer 2 forwards to
  peer 1, the waiter clears from ``pg_locks`` while the table lock is still held, the send returns
  retryable SQLSTATE ``57014`` (``CancelledAfterBound``) strictly within
  ``[P - 0.25s, P + CANCEL_GRACE - 1.0s]``, zero rows committed, and the next send on the exact
  same client succeeds on a fresh connection without being cancelled.
- Sub-case B (without peering): repeats against the unpeered pair. Proves the blocked waiter
  appears in ``pg_locks``, ``CancelRequest`` routes to unpeered peer 2 and is dropped (waiter
  persists in ``pg_locks`` after cancel), the client abandons strictly within
  ``[P + CANCEL_GRACE - 0.25s, P + CANCELLED_WRITE_END + 2.0s]`` with retryable
  ``OutcomeUnknown`` (``NoReplyWithinBound``), discards the timed-out connection (proven by
  ``query_connections_opened`` incrementing on the ``pool_size=1, max_overflow=0`` follow-up), and
  the next send on the exact same client succeeds cleanly.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import time
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

from horsies import Err, Horsies, Ok, Result, Succeeded, TaskError, TaskSendEnqueueFailed, is_ok

from faults.tier1.app.config import build_app_config
from faults.tier1.app.instance import app
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    read_task_detail,
    wait_task_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier2.harness.pgbouncer import (
    PgBouncerAdminSnapshot,
    PgBouncerCancelRouter,
    wait_pgbouncer_ready,
)
from faults.tier2.harness.verdicts import (
    L28CancelBounds,
    L28Observation,
    L28PeeredObservation,
    L28UnpeeredObservation,
    classify_l28_send_error_message,
    decide_l28_verdict,
    derive_l28_cancel_bounds,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    Tier2FaultEnv,
)

PGBOUNCER_SERVICES: Final[tuple[str, ...]] = (
    'pgbouncer-peer-1',
    'pgbouncer-peer-2',
    'pgbouncer-nopeer-1',
    'pgbouncer-nopeer-2',
)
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
        'peered_elapsed_s',
        'unpeered_elapsed_s',
    ),
    'postgres_server_clock': (
        'task.started_at',
        'task.terminal_at',
    ),
}


class _PreFaultSetupError(RuntimeError):
    """Raised when L28 preconditions fail before fault injection begins."""


def _acquire_tasks_exclusive_lock(db_url: str) -> psycopg.Connection[Any]:
    """Open a dedicated transaction holding ``ACCESS EXCLUSIVE`` on ``horsies_tasks``."""
    conn = psycopg.connect(db_url, autocommit=False, connect_timeout=5)
    try:
        with conn.cursor() as cur:
            cur.execute('LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE')
    except BaseException:
        conn.close()
        raise
    return conn


def _release_lock_connection(conn: psycopg.Connection[Any] | None) -> None:
    if conn is None:
        return
    try:
        try:
            conn.rollback()
        finally:
            conn.close()
    except psycopg.Error:
        pass


def _count_tasks_lock_waiters(db_url: str) -> int:
    """Count non-self PostgreSQL sessions currently waiting (``NOT granted``) on ``horsies_tasks``."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*)
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE l.relation = 'horsies_tasks'::regclass
                  AND NOT l.granted
                  AND a.pid <> pg_backend_pid()
                """,
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _count_task_rows_by_id(db_url: str, task_id: UUID) -> int:
    """Count live rows for ``task_id`` in ``horsies_tasks`` (read-only)."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM horsies_tasks WHERE id = %s', (task_id,))
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _build_pgbouncer_probe_app(
    *,
    router_port: int,
    session_db_url: str,
    pool_timeout_seconds: int,
    application_name: str,
) -> tuple[Horsies, Any]:
    """Build a single-connection transaction-mode PgBouncer producer app with ``fault_echo``."""
    db_url = (
        f'postgresql://horsies:horsies@127.0.0.1:{router_port}/horsies_faults'
        f'?sslmode=disable&application_name={application_name}'
    )
    cfg = build_app_config(
        db_url=db_url,
        session_db_url=session_db_url,
        pool_size=1,
        max_overflow=0,
        pool_timeout_seconds=pool_timeout_seconds,
        pgbouncer_transaction_mode=True,
    )
    probe_app = Horsies(cfg)

    @probe_app.task(name='fault_echo')
    def _l28_probe_echo(*, label: str) -> Result[str, TaskError]:
        return Ok(label)

    return probe_app, _l28_probe_echo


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
    send_task: asyncio.Task[Any],
    *,
    timeout_s: float = LOCK_WAITER_OBSERVE_TIMEOUT_S,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and not send_task.done():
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
    task_id: UUID,
    expected_label: str,
) -> bool:
    detail = await wait_task_detail(
        app,
        task_id,
        timeout_s=TASK_COMPLETE_TIMEOUT_S,
    )
    if detail.task_row.status != 'COMPLETED':
        return False
    res = await app.get_result_async(task_id, wait_ms=5_000)
    return is_ok(res) and isinstance(res.ok_value, Succeeded) and res.ok_value.value == expected_label


async def _read_task_detail_retry(task_id: UUID) -> Any:
    deadline = time.monotonic() + READ_RETRY_TIMEOUT_S
    last_err: BaseException | None = None
    while True:
        try:
            return await read_task_detail(app, task_id)
        except (MonitoringReadError, OSError, TimeoutError) as exc:
            last_err = exc
            if time.monotonic() >= deadline:
                raise last_err
            await asyncio.sleep(READ_RETRY_SLEEP_S)


async def _run_peered_subcase(
    *,
    tier2_env: Tier2FaultEnv,
    bounds: L28CancelBounds,
    run_id: str,
    peer1_snap: PgBouncerAdminSnapshot,
    peer2_snap: PgBouncerAdminSnapshot,
) -> tuple[
    L28PeeredObservation,
    list[tuple[UUID, str]],
    dict[str, Any],
]:
    """Exercise cross-peer cancel forwarding through ``pgbouncer-peer-1`` + ``pgbouncer-peer-2``."""
    cfg_verified = _verify_peered_snapshots(peer1_snap, peer2_snap)
    router = PgBouncerCancelRouter(
        query_host='pgbouncer-peer-1',
        query_port=PGBOUNCER_PORT,
        cancel_host='pgbouncer-peer-2',
        cancel_port=PGBOUNCER_PORT,
    )
    probe_app: Horsies | None = None
    lock_conn: psycopg.Connection[Any] | None = None
    committed_tasks: list[tuple[UUID, str]] = []

    warmup_send_ok = False
    lock_waiter_observed = False
    lock_waiter_cleared_while_locked = False
    send_returned_error = False
    error_retryable = False
    error_is_57014 = False
    elapsed_s: float | None = None
    committed_rows_for_cancelled_task = -1
    followup_send_ok = False
    query_conns_delta = 0
    error_message_sample = ''
    cancelled_task_id: UUID | None = None
    conns_after_warmup = 0

    try:
        router_port = await router.start()
        probe_app, probe_echo = _build_pgbouncer_probe_app(
            router_port=router_port,
            session_db_url=tier2_env.producer_proxy_db_url,
            pool_timeout_seconds=bounds.send_deadline_s,
            application_name='l28_peered_probe',
        )

        # Warm up the single pooled connection (pool_size=1, max_overflow=0) before locking.
        warmup_label = f'{run_id}_peered_warmup'
        warmup_res = await probe_echo.send_async(label=warmup_label)
        if is_ok(warmup_res):
            warmup_send_ok = True
            committed_tasks.append((warmup_res.ok_value.task_id, warmup_label))
        conns_after_warmup = router.query_connections_opened

        # Acquire ACCESS EXCLUSIVE on horsies_tasks, then send a blocked write through peer 1.
        lock_conn = await asyncio.to_thread(
            _acquire_tasks_exclusive_lock,
            tier2_env.primary_direct_db_url,
        )
        t0 = time.monotonic()
        send_task = asyncio.create_task(
            probe_echo.send_async(label=f'{run_id}_peered_cancelled'),
        )
        lock_waiter_observed = await _wait_lock_waiter_present(
            tier2_env.primary_direct_db_url,
            send_task,
        )
        send_result = await asyncio.wait_for(
            send_task,
            timeout=bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S,
        )
        elapsed_s = round(time.monotonic() - t0, 3)

        # While the table lock is STILL held, verify the cancelled backend cleared from pg_locks.
        lock_waiter_cleared_while_locked = await _wait_lock_waiters_cleared(
            tier2_env.primary_direct_db_url,
        )

        # Release the table lock before post-cancel checks and follow-up send.
        await asyncio.to_thread(_release_lock_connection, lock_conn)
        lock_conn = None

        if isinstance(send_result, Err):
            send_returned_error = True
            err_val = send_result.err_value
            if isinstance(err_val, TaskSendEnqueueFailed):
                error_retryable = bool(err_val.retryable)
                error_message_sample = err_val.message
                cancelled_task_id = err_val.task_id
                error_is_57014, _ = classify_l28_send_error_message(err_val.message)
        elif is_ok(send_result):
            cancelled_task_id = send_result.ok_value.task_id
            committed_tasks.append((send_result.ok_value.task_id, f'{run_id}_peered_cancelled'))

        # Verify zero rows committed for the cancelled task.
        if cancelled_task_id is not None:
            sql_count = await asyncio.to_thread(
                _count_task_rows_by_id,
                tier2_env.primary_direct_db_url,
                cancelled_task_id,
            )
            detail = await _read_task_detail_retry(cancelled_task_id)
            committed_rows_for_cancelled_task = max(sql_count, 1 if detail is not None else 0)
        else:
            committed_rows_for_cancelled_task = 0

        # Send a follow-up task on the exact same client: must succeed and not be cancelled.
        followup_label = f'{run_id}_peered_followup'
        followup_res = await probe_echo.send_async(label=followup_label)
        if is_ok(followup_res):
            followup_send_ok = True
            committed_tasks.append((followup_res.ok_value.task_id, followup_label))
        query_conns_delta = router.query_connections_opened - conns_after_warmup

        obs = L28PeeredObservation(
            pgbouncer_config_verified=cfg_verified,
            warmup_send_ok=warmup_send_ok,
            lock_waiter_observed=lock_waiter_observed,
            cancel_packets_routed_to_peer2=router.cancel_packets_routed_to_peer2,
            lock_waiter_cleared_while_locked=lock_waiter_cleared_while_locked,
            send_returned_error=send_returned_error,
            error_retryable=error_retryable,
            error_is_57014_cancelled_after_bound=error_is_57014,
            elapsed_s=elapsed_s,
            committed_rows_for_cancelled_task=committed_rows_for_cancelled_task,
            followup_send_ok=followup_send_ok,
            followup_task_completed_ok=False,
            query_connections_opened_delta=query_conns_delta,
        )
        diag = {
            'peer1': {
                'pool_mode': peer1_snap.pool_mode,
                'peer_id': peer1_snap.peer_id,
                'peer_ids': list(peer1_snap.peer_ids),
            },
            'peer2': {
                'pool_mode': peer2_snap.pool_mode,
                'peer_id': peer2_snap.peer_id,
                'peer_ids': list(peer2_snap.peer_ids),
            },
            'conns_after_warmup': conns_after_warmup,
            'query_connections_opened': router.query_connections_opened,
            'query_connections_opened_delta': query_conns_delta,
            'cancel_packets_routed_to_peer2': router.cancel_packets_routed_to_peer2,
            'elapsed_s': elapsed_s,
            'lock_waiter_observed': lock_waiter_observed,
            'lock_waiter_cleared_while_locked': lock_waiter_cleared_while_locked,
            'error_retryable': error_retryable,
            'error_is_57014': error_is_57014,
            'committed_rows_for_cancelled_task': committed_rows_for_cancelled_task,
            'followup_send_ok': followup_send_ok,
            'error_message_sample': error_message_sample[:240],
        }
        return obs, committed_tasks, diag
    finally:
        await asyncio.to_thread(_release_lock_connection, lock_conn)
        if probe_app is not None:
            try:
                await probe_app.get_broker().close_async()
            except Exception:
                pass
        await router.stop()


async def _run_unpeered_subcase(
    *,
    tier2_env: Tier2FaultEnv,
    bounds: L28CancelBounds,
    run_id: str,
    nopeer1_snap: PgBouncerAdminSnapshot,
    nopeer2_snap: PgBouncerAdminSnapshot,
) -> tuple[
    L28UnpeeredObservation,
    list[tuple[UUID, str]],
    UUID | None,
    dict[str, Any],
]:
    """Exercise unpeered two-PgBouncer cancel drop -> OutcomeUnknown + connection discard."""
    cfg_verified = _verify_unpeered_snapshots(nopeer1_snap, nopeer2_snap)
    router = PgBouncerCancelRouter(
        query_host='pgbouncer-nopeer-1',
        query_port=PGBOUNCER_PORT,
        cancel_host='pgbouncer-nopeer-2',
        cancel_port=PGBOUNCER_PORT,
    )
    probe_app: Horsies | None = None
    lock_conn: psycopg.Connection[Any] | None = None
    committed_tasks: list[tuple[UUID, str]] = []

    warmup_send_ok = False
    lock_waiter_observed = False
    lock_waiter_persisted_after_cancel = False
    send_returned_error = False
    error_retryable = False
    error_is_outcome_unknown = False
    elapsed_s: float | None = None
    followup_send_ok = False
    query_conns_delta = 0
    error_message_sample = ''
    unknown_task_id: UUID | None = None
    conns_after_warmup = 0

    try:
        router_port = await router.start()
        probe_app, probe_echo = _build_pgbouncer_probe_app(
            router_port=router_port,
            session_db_url=tier2_env.producer_proxy_db_url,
            pool_timeout_seconds=bounds.send_deadline_s,
            application_name='l28_unpeered_probe',
        )

        # Warm up the single pooled connection (pool_size=1, max_overflow=0) before locking.
        warmup_label = f'{run_id}_unpeered_warmup'
        warmup_res = await probe_echo.send_async(label=warmup_label)
        if is_ok(warmup_res):
            warmup_send_ok = True
            committed_tasks.append((warmup_res.ok_value.task_id, warmup_label))
        conns_after_warmup = router.query_connections_opened

        # Acquire ACCESS EXCLUSIVE on horsies_tasks, then send a blocked write through nopeer 1.
        lock_conn = await asyncio.to_thread(
            _acquire_tasks_exclusive_lock,
            tier2_env.primary_direct_db_url,
        )
        t0 = time.monotonic()
        send_task = asyncio.create_task(
            probe_echo.send_async(label=f'{run_id}_unpeered_unknown'),
        )
        lock_waiter_observed = await _wait_lock_waiter_present(
            tier2_env.primary_direct_db_url,
            send_task,
        )

        # Wait until CancelRequest is routed to unpeered peer 2, then confirm the PG waiter persists.
        cancel_deadline = time.monotonic() + bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S
        while time.monotonic() < cancel_deadline and not send_task.done():
            if router.cancel_packets_routed_to_peer2 >= 1:
                await asyncio.sleep(UNPEERED_CANCEL_SETTLE_S)
                if not send_task.done():
                    waiters = await asyncio.to_thread(
                        _count_tasks_lock_waiters,
                        tier2_env.primary_direct_db_url,
                    )
                    lock_waiter_persisted_after_cancel = waiters >= 1
                break
            await asyncio.sleep(LOCK_WAITER_POLL_S)

        send_result = await asyncio.wait_for(
            send_task,
            timeout=bounds.unpeered_upper_s + SEND_SAFETY_EXTRA_S,
        )
        elapsed_s = round(time.monotonic() - t0, 3)

        # Release the table lock and give any orphaned backend a brief settle window.
        await asyncio.to_thread(_release_lock_connection, lock_conn)
        lock_conn = None
        await asyncio.sleep(ORPHAN_SETTLE_S)

        if isinstance(send_result, Err):
            send_returned_error = True
            err_val = send_result.err_value
            if isinstance(err_val, TaskSendEnqueueFailed):
                error_retryable = bool(err_val.retryable)
                error_message_sample = err_val.message
                unknown_task_id = err_val.task_id
                _, error_is_outcome_unknown = classify_l28_send_error_message(err_val.message)
        elif is_ok(send_result):
            unknown_task_id = send_result.ok_value.task_id
            committed_tasks.append((send_result.ok_value.task_id, f'{run_id}_unpeered_unknown'))

        # Send a follow-up task on the exact same pool_size=1, max_overflow=0 client:
        # must discard the timed-out connection (opening a new TCP connection through router) and succeed.
        followup_label = f'{run_id}_unpeered_followup'
        followup_res = await probe_echo.send_async(label=followup_label)
        if is_ok(followup_res):
            followup_send_ok = True
            committed_tasks.append((followup_res.ok_value.task_id, followup_label))
        query_conns_delta = router.query_connections_opened - conns_after_warmup

        obs = L28UnpeeredObservation(
            pgbouncer_config_verified=cfg_verified,
            warmup_send_ok=warmup_send_ok,
            lock_waiter_observed=lock_waiter_observed,
            cancel_packets_routed_to_peer2=router.cancel_packets_routed_to_peer2,
            lock_waiter_persisted_after_cancel=lock_waiter_persisted_after_cancel,
            send_returned_error=send_returned_error,
            error_retryable=error_retryable,
            error_is_outcome_unknown_no_reply=error_is_outcome_unknown,
            elapsed_s=elapsed_s,
            followup_send_ok=followup_send_ok,
            followup_task_completed_ok=False,
            query_connections_opened_delta=query_conns_delta,
        )
        diag = {
            'nopeer1': {
                'pool_mode': nopeer1_snap.pool_mode,
                'peer_id': nopeer1_snap.peer_id,
                'peer_ids': list(nopeer1_snap.peer_ids),
            },
            'nopeer2': {
                'pool_mode': nopeer2_snap.pool_mode,
                'peer_id': nopeer2_snap.peer_id,
                'peer_ids': list(nopeer2_snap.peer_ids),
            },
            'conns_after_warmup': conns_after_warmup,
            'query_connections_opened': router.query_connections_opened,
            'query_connections_opened_delta': query_conns_delta,
            'cancel_packets_routed_to_peer2': router.cancel_packets_routed_to_peer2,
            'elapsed_s': elapsed_s,
            'lock_waiter_observed': lock_waiter_observed,
            'lock_waiter_persisted_after_cancel': lock_waiter_persisted_after_cancel,
            'error_retryable': error_retryable,
            'error_is_outcome_unknown': error_is_outcome_unknown,
            'followup_send_ok': followup_send_ok,
            'unknown_task_id': str(unknown_task_id) if unknown_task_id is not None else None,
            'error_message_sample': error_message_sample[:240],
        }
        return obs, committed_tasks, unknown_task_id, diag
    finally:
        await asyncio.to_thread(_release_lock_connection, lock_conn)
        if probe_app is not None:
            try:
                await probe_app.get_broker().close_async()
            except Exception:
                pass
        await router.stop()


@pytest.mark.fault_row('L28')
@pytest.mark.asyncio(loop_scope='session')
async def test_l28_pgbouncer_cancel(tier2_env: Tier2FaultEnv) -> None:
    """L28: statement cancel through two PgBouncer transaction-mode processes with and without peering."""
    started = time.monotonic()
    timing = tier2_env.timing
    bounds = derive_l28_cancel_bounds(timing)
    run_id = tier2_env.new_run_id('l28')

    tier2_env.reset_fault_state()
    if tier2_env.cluster_needs_reinit:
        await tier2_env.reset_replication_cluster()

    setup_failed = False
    post_fault_error: str | None = None
    cleanup_errors: list[str] = []

    peered_obs = L28PeeredObservation(
        pgbouncer_config_verified=False,
        warmup_send_ok=False,
        lock_waiter_observed=False,
        cancel_packets_routed_to_peer2=0,
        lock_waiter_cleared_while_locked=False,
        send_returned_error=False,
        error_retryable=False,
        error_is_57014_cancelled_after_bound=False,
        elapsed_s=None,
        committed_rows_for_cancelled_task=-1,
        followup_send_ok=False,
        followup_task_completed_ok=False,
        query_connections_opened_delta=0,
    )
    unpeered_obs = L28UnpeeredObservation(
        pgbouncer_config_verified=False,
        warmup_send_ok=False,
        lock_waiter_observed=False,
        cancel_packets_routed_to_peer2=0,
        lock_waiter_persisted_after_cancel=False,
        send_returned_error=False,
        error_retryable=False,
        error_is_outcome_unknown_no_reply=False,
        elapsed_s=None,
        followup_send_ok=False,
        followup_task_completed_ok=False,
        query_connections_opened_delta=0,
    )
    peered_diag: dict[str, Any] = {}
    unpeered_diag: dict[str, Any] = {}
    worker_alive_zero_restarts = False
    all_committed_tasks_drained = False
    expected_task_ids: list[str] = []
    unpeered_orphan_committed = False

    try:
        try:
            # Stop worker & reaper so only the PgBouncer probe touches horsies_tasks during LOCK TABLE.
            for svc in ('worker', 'reaper'):
                tier2_env.stop_service_recorded(
                    svc,
                    running_expectation=ExitExpectation.CLEAN_STOP,
                    spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
                )
            tier2_env.reset_fault_state()

            # Start all 4 PgBouncer services fresh and verify SHOW CONFIG + SHOW PEERS.
            for svc in PGBOUNCER_SERVICES:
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
        except _OPERATIONAL_ERRORS as exc:
            raise _PreFaultSetupError(f'{type(exc).__name__}: {exc}') from exc

        tier2_env.mark_fault_injected('L28 PgBouncer cancel with and without peering')

        peered_raw, peered_tasks, peered_diag = await _run_peered_subcase(
            tier2_env=tier2_env,
            bounds=bounds,
            run_id=run_id,
            peer1_snap=peer1_snap,
            peer2_snap=peer2_snap,
        )
        unpeered_raw, unpeered_tasks, unknown_task_id, unpeered_diag = await _run_unpeered_subcase(
            tier2_env=tier2_env,
            bounds=bounds,
            run_id=run_id,
            nopeer1_snap=nopeer1_snap,
            nopeer2_snap=nopeer2_snap,
        )

        # Start worker to execute and drain every committed task cleanly (INV-1..INV-8).
        await tier2_env.start_worker_ready()

        peered_followup_done = False
        unpeered_followup_done = False
        all_done = True

        for task_id, label in peered_tasks:
            expected_task_ids.append(str(task_id))
            ok = await _wait_task_completed_exact(task_id, label)
            if not ok:
                all_done = False
            if label == f'{run_id}_peered_followup':
                peered_followup_done = ok

        for task_id, label in unpeered_tasks:
            expected_task_ids.append(str(task_id))
            ok = await _wait_task_completed_exact(task_id, label)
            if not ok:
                all_done = False
            if label == f'{run_id}_unpeered_followup':
                unpeered_followup_done = ok

        # If the unpeered OutcomeUnknown query happened to commit after lock release, wait for it too.
        if unknown_task_id is not None and str(unknown_task_id) not in expected_task_ids:
            detail = await _read_task_detail_retry(unknown_task_id)
            if detail is not None:
                unpeered_orphan_committed = True
                expected_task_ids.append(str(unknown_task_id))
                orphan_deadline = time.monotonic() + TASK_COMPLETE_TIMEOUT_S
                while (
                    detail is not None
                    and detail.task_row.status != 'COMPLETED'
                    and time.monotonic() < orphan_deadline
                ):
                    await asyncio.sleep(READ_RETRY_SLEEP_S)
                    detail = await _read_task_detail_retry(unknown_task_id)
                if detail is None or detail.task_row.status != 'COMPLETED':
                    all_done = False

        worker_state = await asyncio.to_thread(tier2_env.docker.inspect, 'worker')
        worker_alive_zero_restarts = worker_state.running and worker_state.restart_count == 0
        all_committed_tasks_drained = all_done

        peered_obs = L28PeeredObservation(
            pgbouncer_config_verified=peered_raw.pgbouncer_config_verified,
            warmup_send_ok=peered_raw.warmup_send_ok,
            lock_waiter_observed=peered_raw.lock_waiter_observed,
            cancel_packets_routed_to_peer2=peered_raw.cancel_packets_routed_to_peer2,
            lock_waiter_cleared_while_locked=peered_raw.lock_waiter_cleared_while_locked,
            send_returned_error=peered_raw.send_returned_error,
            error_retryable=peered_raw.error_retryable,
            error_is_57014_cancelled_after_bound=peered_raw.error_is_57014_cancelled_after_bound,
            elapsed_s=peered_raw.elapsed_s,
            committed_rows_for_cancelled_task=peered_raw.committed_rows_for_cancelled_task,
            followup_send_ok=peered_raw.followup_send_ok,
            followup_task_completed_ok=peered_followup_done,
            query_connections_opened_delta=peered_raw.query_connections_opened_delta,
        )
        unpeered_obs = L28UnpeeredObservation(
            pgbouncer_config_verified=unpeered_raw.pgbouncer_config_verified,
            warmup_send_ok=unpeered_raw.warmup_send_ok,
            lock_waiter_observed=unpeered_raw.lock_waiter_observed,
            cancel_packets_routed_to_peer2=unpeered_raw.cancel_packets_routed_to_peer2,
            lock_waiter_persisted_after_cancel=unpeered_raw.lock_waiter_persisted_after_cancel,
            send_returned_error=unpeered_raw.send_returned_error,
            error_retryable=unpeered_raw.error_retryable,
            error_is_outcome_unknown_no_reply=unpeered_raw.error_is_outcome_unknown_no_reply,
            elapsed_s=unpeered_raw.elapsed_s,
            followup_send_ok=unpeered_raw.followup_send_ok,
            followup_task_completed_ok=unpeered_followup_done,
            query_connections_opened_delta=unpeered_raw.query_connections_opened_delta,
        )
    except _PreFaultSetupError as exc:
        setup_failed = True
        post_fault_error = f'setup: {exc}'
    except _OPERATIONAL_ERRORS as exc:
        post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        for svc in PGBOUNCER_SERVICES:
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
                state = await asyncio.to_thread(tier2_env.docker.inspect, svc)
                if state.running:
                    cleanup_errors.append(f'{svc} remained running after cleanup stop')
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'stop {svc}: {type(exc).__name__}: {exc}')

    obs = L28Observation(
        bounds=bounds,
        peered=peered_obs,
        unpeered=unpeered_obs,
        worker_alive_zero_restarts=worker_alive_zero_restarts,
        all_committed_tasks_drained=all_committed_tasks_drained,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )
    decision = decide_l28_verdict(obs)

    duration_s = round(time.monotonic() - started, 2)
    summary = (
        f'{decision.verdict.value} ({decision.reason}): '
        f'P={bounds.send_deadline_s}s; '
        f'peered(elapsed={peered_obs.elapsed_s}s,57014={peered_obs.error_is_57014_cancelled_after_bound},'
        f'cleared={peered_obs.lock_waiter_cleared_while_locked},'
        f'committed={peered_obs.committed_rows_for_cancelled_task},'
        f'conn_delta={peered_obs.query_connections_opened_delta}); '
        f'unpeered(elapsed={unpeered_obs.elapsed_s}s,unknown={unpeered_obs.error_is_outcome_unknown_no_reply},'
        f'persisted={unpeered_obs.lock_waiter_persisted_after_cancel},'
        f'conn_delta={unpeered_obs.query_connections_opened_delta})'
    )
    if post_fault_error:
        summary = f'{summary} | error={post_fault_error}'
    if cleanup_errors:
        summary = f'{summary} | cleanup_errors={"; ".join(cleanup_errors)}'

    record = RowRecord(
        row='L28',
        fault='Statement cancel through PgBouncer transaction mode (two processes, peered vs unpeered)',
        invariant=(
            'With peering: 57014, nothing committed, next statement not cancelled; '
            'without peering: OutcomeUnknown by P + E, connection discarded'
        ),
        clients='Python',
        precondition='PgBouncer v1.24.1 transaction mode split URLs; deterministic CancelRequest router',
        verdict=decision.verdict,
        calibrated=(timing.name == 'default-bounds'),
        summary=summary,
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'bounds': {
                'send_deadline_s': bounds.send_deadline_s,
                'cancel_request_bound_s': bounds.cancel_request_bound_s,
                'cancel_grace_s': bounds.cancel_grace_s,
                'cancelled_write_end_s': bounds.cancelled_write_end_s,
                'peered_lower_s': bounds.peered_lower_s,
                'peered_upper_s': bounds.peered_upper_s,
                'unpeered_lower_s': bounds.unpeered_lower_s,
                'unpeered_upper_s': bounds.unpeered_upper_s,
            },
            'peered': peered_diag,
            'unpeered': unpeered_diag,
            'unpeered_orphan_committed': unpeered_orphan_committed,
            'worker_alive_zero_restarts': worker_alive_zero_restarts,
            'all_committed_tasks_drained': all_committed_tasks_drained,
            'clocks': {k: list(v) for k, v in L28_CLOCK_DOCUMENTATION.items()},
            'cleanup_errors': cleanup_errors,
            'decision_reason': decision.reason,
        },
    )

    if setup_failed:
        tier2_env.reporter.record(record)
        pytest.fail(f'L28 SETUP_FAILED: {summary}')

    await tier2_env.verify_and_record(
        record,
        expected_task_ids=expected_task_ids,
        extra_violations=cleanup_errors,
    )
    if post_fault_error is not None:
        pytest.fail(f'L28 INCONCLUSIVE ({decision.reason}): {post_fault_error}')
