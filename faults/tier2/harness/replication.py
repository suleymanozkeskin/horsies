"""PostgreSQL synchronous replication, promotion, and worker liveness lock probes for Tier 2."""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

import psycopg

SYNC_STANDBY_APP_NAME: Final = 'pg_standby'
REQUIRED_FSYNC: Final = 'on'
REQUIRED_SYNC_COMMIT_VALUES: Final[frozenset[str]] = frozenset({'on', 'remote_apply'})
SYNC_STATE_SYNC: Final = 'sync'
REPL_STATE_STREAMING: Final = 'streaming'
DEFAULT_SYNC_READY_TIMEOUT_S: Final = 60.0
DEFAULT_PROMOTE_WAIT_S: Final = 30
DEFAULT_POLL_INTERVAL_S: Final = 0.25
DB_CONNECT_TIMEOUT_S: Final = 5

# Mirrors core/src/worker/liveness/tests.rs::HOLDER_SQL.
_WORKER_LIVENESS_SQL: Final = """
SELECT
    r.worker_id,
    r.generation,
    EXISTS (
        SELECT 1
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.granted
          AND l.objsubid = 1
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
          AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_worker_liveness_key(r.worker_id)
    ) AS lock_held
FROM horsies_worker_liveness r
ORDER BY r.worker_id
"""


@dataclass(frozen=True, slots=True)
class ReplicaStatus:
    """One row from ``pg_stat_replication``."""

    application_name: str
    state: str
    sync_state: str
    sent_lsn: str | None
    write_lsn: str | None
    flush_lsn: str | None
    replay_lsn: str | None


@dataclass(frozen=True, slots=True)
class SyncReplicationSnapshot:
    """Observed synchronous replication preconditions on a PostgreSQL node."""

    in_recovery: bool
    timeline_id: int
    fsync: str
    synchronous_commit: str
    synchronous_standby_names: str
    replicas: tuple[ReplicaStatus, ...]


@dataclass(frozen=True, slots=True)
class WorkerLivenessRow:
    """Observed ``horsies_worker_liveness`` row and current advisory lock grant."""

    worker_id: str
    generation: int
    lock_held: bool


def parse_replica_status_rows(
    rows: Sequence[tuple[object, ...]],
) -> tuple[ReplicaStatus, ...]:
    """Convert raw ``pg_stat_replication`` rows into typed ``ReplicaStatus`` entries. Pure."""
    parsed: list[ReplicaStatus] = []
    for row in rows:
        if len(row) < 7:
            raise ValueError(f'Expected 7 columns from pg_stat_replication, got {len(row)}')
        parsed.append(
            ReplicaStatus(
                application_name=str(row[0] or ''),
                state=str(row[1] or ''),
                sync_state=str(row[2] or ''),
                sent_lsn=str(row[3]) if row[3] is not None else None,
                write_lsn=str(row[4]) if row[4] is not None else None,
                flush_lsn=str(row[5]) if row[5] is not None else None,
                replay_lsn=str(row[6]) if row[6] is not None else None,
            ),
        )
    return tuple(parsed)


def is_synchronous_primary_ready(
    snapshot: SyncReplicationSnapshot,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
) -> bool:
    """Return True iff the node meets all synchronous-primary preconditions (deployment-topology.md:68-76). Pure."""
    if snapshot.in_recovery:
        return False
    if snapshot.fsync != REQUIRED_FSYNC:
        return False
    if snapshot.synchronous_commit not in REQUIRED_SYNC_COMMIT_VALUES:
        return False
    if standby_app_name not in snapshot.synchronous_standby_names:
        return False
    return any(
        replica.application_name == standby_app_name
        and replica.state == REPL_STATE_STREAMING
        and replica.sync_state == SYNC_STATE_SYNC
        for replica in snapshot.replicas
    )


def parse_worker_liveness_rows(
    rows: Sequence[tuple[object, ...]],
) -> tuple[WorkerLivenessRow, ...]:
    """Convert raw liveness/pg_locks query rows into typed ``WorkerLivenessRow`` entries. Pure."""
    parsed: list[WorkerLivenessRow] = []
    for row in rows:
        if len(row) < 3:
            raise ValueError(f'Expected 3 columns from worker liveness query, got {len(row)}')
        worker_id = str(row[0])
        if not isinstance(row[1], int) or isinstance(row[1], bool):
            raise ValueError(f'Expected integer generation for worker {worker_id!r}, got {row[1]!r}')
        parsed.append(
            WorkerLivenessRow(
                worker_id=worker_id,
                generation=row[1],
                lock_held=bool(row[2]),
            ),
        )
    return tuple(parsed)


def liveness_by_worker_id(
    rows: Sequence[WorkerLivenessRow],
) -> dict[str, WorkerLivenessRow]:
    """Index liveness rows by ``worker_id``. Pure."""
    return {row.worker_id: row for row in rows}


def all_workers_regained_new_generation(
    before: Mapping[str, WorkerLivenessRow],
    after: Mapping[str, WorkerLivenessRow],
    *,
    expected_worker_ids: Sequence[str],
) -> bool:
    """Return True iff every expected worker held a lock before and holds a strictly newer generation after. Pure."""
    if not expected_worker_ids:
        return False
    for wid in expected_worker_ids:
        prev = before.get(wid)
        curr = after.get(wid)
        if prev is None or curr is None:
            return False
        if not prev.lock_held or not curr.lock_held:
            return False
        if curr.generation <= prev.generation:
            return False
    return True


def fetch_sync_replication_snapshot(db_url: str) -> SyncReplicationSnapshot:
    """Read replication role, timeline, durability GUCs, and ``pg_stat_replication``."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_is_in_recovery()')
            rec_row = cur.fetchone()
            in_recovery = bool(rec_row[0]) if rec_row else True

            cur.execute('SELECT timeline_id FROM pg_control_checkpoint()')
            tl_row = cur.fetchone()
            timeline_id = int(tl_row[0]) if tl_row else 0

            cur.execute('SHOW fsync')
            fsync_row = cur.fetchone()
            fsync = str(fsync_row[0]) if fsync_row else ''

            cur.execute('SHOW synchronous_commit')
            sc_row = cur.fetchone()
            synchronous_commit = str(sc_row[0]) if sc_row else ''

            cur.execute('SHOW synchronous_standby_names')
            ssn_row = cur.fetchone()
            synchronous_standby_names = str(ssn_row[0]) if ssn_row else ''

            cur.execute(
                """
                SELECT
                    application_name,
                    state,
                    sync_state,
                    sent_lsn::text,
                    write_lsn::text,
                    flush_lsn::text,
                    replay_lsn::text
                FROM pg_stat_replication
                ORDER BY application_name
                """,
            )
            replica_rows = cur.fetchall()

    return SyncReplicationSnapshot(
        in_recovery=in_recovery,
        timeline_id=timeline_id,
        fsync=fsync,
        synchronous_commit=synchronous_commit,
        synchronous_standby_names=synchronous_standby_names,
        replicas=parse_replica_status_rows(replica_rows),
    )


def wait_sync_standby_ready(
    primary_db_url: str,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
    timeout_s: float = DEFAULT_SYNC_READY_TIMEOUT_S,
    poll_s: float = DEFAULT_POLL_INTERVAL_S,
) -> SyncReplicationSnapshot:
    """Wait until ``primary_db_url`` reports a streaming synchronous standby."""
    deadline = time.monotonic() + timeout_s
    last_snapshot: SyncReplicationSnapshot | None = None
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            snap = fetch_sync_replication_snapshot(primary_db_url)
            last_snapshot = snap
            if is_synchronous_primary_ready(snap, standby_app_name=standby_app_name):
                return snap
        except psycopg.Error as exc:
            last_err = exc
        time.sleep(poll_s)
    raise TimeoutError(
        f'Synchronous standby {standby_app_name!r} did not reach streaming+sync within '
        f'{timeout_s}s (last_snapshot={last_snapshot}, last_err={last_err})',
    )


def fetch_node_role_and_timeline(db_url: str) -> tuple[bool, int]:
    """Return ``(pg_is_in_recovery(), timeline_id)`` from ``db_url``."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_is_in_recovery(), (SELECT timeline_id FROM pg_control_checkpoint())')
            row = cur.fetchone()
            if row is None:
                raise RuntimeError('Empty result reading node recovery status and timeline')
            return bool(row[0]), int(row[1])


def promote_standby(
    standby_db_url: str,
    *,
    wait_seconds: int = DEFAULT_PROMOTE_WAIT_S,
    poll_s: float = DEFAULT_POLL_INTERVAL_S,
) -> tuple[bool, int]:
    """Promote ``standby_db_url`` to primary, flush end-of-recovery checkpoint, and return timeline."""
    with psycopg.connect(standby_db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_promote(true, %s)', (wait_seconds,))
            row = cur.fetchone()
            promoted = bool(row[0]) if row else False

    deadline = time.monotonic() + float(wait_seconds)
    last_in_recovery = True
    last_timeline = 0
    while time.monotonic() < deadline:
        try:
            last_in_recovery, last_timeline = fetch_node_role_and_timeline(standby_db_url)
            if not last_in_recovery:
                # PostgreSQL fast promotion exits recovery before the spread
                # end-of-recovery checkpoint completes, so pg_control_checkpoint()
                # continues reporting the old timeline until CHECKPOINT flushes pg_control.
                with psycopg.connect(
                    standby_db_url,
                    connect_timeout=DB_CONNECT_TIMEOUT_S,
                    autocommit=True,
                ) as ckpt_conn:
                    with ckpt_conn.cursor() as ckpt_cur:
                        ckpt_cur.execute('CHECKPOINT')
                last_in_recovery, last_timeline = fetch_node_role_and_timeline(standby_db_url)
                return promoted, last_timeline
        except psycopg.Error:
            pass
        time.sleep(poll_s)
    raise TimeoutError(
        f'Standby promotion did not leave recovery within {wait_seconds}s '
        f'(pg_promote={promoted}, in_recovery={last_in_recovery}, timeline={last_timeline})',
    )


def fetch_worker_liveness_rows(db_url: str) -> tuple[WorkerLivenessRow, ...]:
    """Query ``horsies_worker_liveness`` and granted advisory locks on ``db_url``."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(_WORKER_LIVENESS_SQL)
            rows = cur.fetchall()
    return parse_worker_liveness_rows(rows)
