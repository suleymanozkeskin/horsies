"""PostgreSQL synchronous replication, promotion, function-stats, and worker liveness probes."""

from __future__ import annotations

import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

import psycopg

SYNC_STANDBY_APP_NAME: Final = 'pg_standby'
REQUIRED_SYNC_STANDBY_NAMES: Final = f'FIRST 1 ({SYNC_STANDBY_APP_NAME})'
REQUIRED_FSYNC: Final = 'on'
REQUIRED_SYNC_COMMIT_VALUES: Final[frozenset[str]] = frozenset({'on', 'remote_apply'})
SYNC_STATE_SYNC: Final = 'sync'
SYNC_STATE_ASYNC: Final = 'async'
REPL_STATE_STREAMING: Final = 'streaming'
DEFAULT_SYNC_READY_TIMEOUT_S: Final = 60.0
DEFAULT_CONFIG_RELOAD_TIMEOUT_S: Final = 15.0
DEFAULT_PROMOTE_WAIT_S: Final = 30
DEFAULT_POLL_INTERVAL_S: Final = 0.25
DB_CONNECT_TIMEOUT_S: Final = 5
PUBLIC_SCHEMA_NAME: Final = 'public'

_WALFILE_RE: Final = re.compile(r'^[0-9A-Fa-f]{24}$')
_LSN_RE: Final = re.compile(r'^([0-9A-Fa-f]+)/([0-9A-Fa-f]+)$')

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
    """Observed replication preconditions on a PostgreSQL node."""

    in_recovery: bool
    timeline_id: int
    fsync: str
    synchronous_commit: str
    synchronous_standby_names: str
    replicas: tuple[ReplicaStatus, ...]
    current_wal_flush_lsn: str | None = None
    server_now_epoch: float | None = None


@dataclass(frozen=True, slots=True)
class WorkerLivenessRow:
    """Observed ``horsies_worker_liveness`` row and current advisory lock grant."""

    worker_id: str
    generation: int
    lock_held: bool


def parse_timeline_from_walfile(walfile: str) -> int:
    """Extract the PostgreSQL timeline ID from the first 8 hex digits of ``pg_walfile_name()``. Pure."""
    cleaned = walfile.strip()
    if _WALFILE_RE.fullmatch(cleaned) is None:
        raise ValueError(f'Invalid PostgreSQL WAL file name: {walfile!r}')
    return int(cleaned[:8], 16)


def parse_pg_lsn(lsn: str | None) -> int | None:
    """Parse a PostgreSQL ``pg_lsn`` text value (``hi/lo`` hex) into a 64-bit integer. Pure."""
    if lsn is None:
        return None
    match = _LSN_RE.fullmatch(lsn.strip())
    if match is None:
        raise ValueError(f'Invalid PostgreSQL LSN: {lsn!r}')
    return (int(match.group(1), 16) << 32) | int(match.group(2), 16)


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


def find_replica_status(
    snapshot: SyncReplicationSnapshot,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
) -> ReplicaStatus | None:
    """Return the matching ``ReplicaStatus`` entry for ``standby_app_name``, if any. Pure."""
    for replica in snapshot.replicas:
        if replica.application_name == standby_app_name:
            return replica
    return None


def is_standby_flushed_to_primary(
    snapshot: SyncReplicationSnapshot,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
) -> bool:
    """Return True iff the streaming sync standby's ``flush_lsn >= current_wal_flush_lsn``. Pure."""
    primary_lsn = parse_pg_lsn(snapshot.current_wal_flush_lsn)
    if primary_lsn is None:
        return False
    replica = find_replica_status(snapshot, standby_app_name=standby_app_name)
    if replica is None or replica.state != REPL_STATE_STREAMING:
        return False
    standby_flush = parse_pg_lsn(replica.flush_lsn)
    return standby_flush is not None and standby_flush >= primary_lsn


def is_standby_flushed_past_lsn(
    snapshot: SyncReplicationSnapshot,
    *,
    min_lsn: str | None,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
) -> bool:
    """Return True iff the streaming standby's ``flush_lsn`` strictly exceeds ``min_lsn``. Pure."""
    floor = parse_pg_lsn(min_lsn)
    if floor is None:
        return False
    replica = find_replica_status(snapshot, standby_app_name=standby_app_name)
    if replica is None or replica.state != REPL_STATE_STREAMING:
        return False
    standby_flush = parse_pg_lsn(replica.flush_lsn)
    return standby_flush is not None and standby_flush > floor


def is_synchronous_primary_ready(
    snapshot: SyncReplicationSnapshot,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
    expected_sync_standby_names: str = REQUIRED_SYNC_STANDBY_NAMES,
    require_flushed_to_current: bool = False,
) -> bool:
    """Return True iff the node meets all synchronous-primary preconditions (deployment-topology.md:68-76). Pure."""
    if snapshot.in_recovery:
        return False
    if snapshot.fsync != REQUIRED_FSYNC:
        return False
    if snapshot.synchronous_commit not in REQUIRED_SYNC_COMMIT_VALUES:
        return False
    if snapshot.synchronous_standby_names.strip() != expected_sync_standby_names:
        return False
    replica = find_replica_status(snapshot, standby_app_name=standby_app_name)
    if replica is None:
        return False
    if replica.state != REPL_STATE_STREAMING or replica.sync_state != SYNC_STATE_SYNC:
        return False
    if require_flushed_to_current and not is_standby_flushed_to_primary(
        snapshot,
        standby_app_name=standby_app_name,
    ):
        return False
    return True


def is_async_primary_ready(
    snapshot: SyncReplicationSnapshot,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
) -> bool:
    """Return True iff the primary is configured for async replication with a streaming async standby. Pure."""
    if snapshot.in_recovery:
        return False
    if snapshot.fsync != REQUIRED_FSYNC:
        return False
    if snapshot.synchronous_standby_names.strip() != '':
        return False
    replica = find_replica_status(snapshot, standby_app_name=standby_app_name)
    if replica is None:
        return False
    return replica.state == REPL_STATE_STREAMING and replica.sync_state == SYNC_STATE_ASYNC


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


def parse_plpgsql_function_calls_result(
    setting_row: tuple[object, ...] | None,
    calls_row: tuple[object, ...] | None,
) -> tuple[bool, int]:
    """Parse ``SHOW track_functions`` and schema-qualified ``pg_stat_user_functions`` sum rows. Pure."""
    setting = (
        str(setting_row[0]).strip().lower()
        if (setting_row is not None and setting_row[0] is not None)
        else 'none'
    )
    enabled = setting in ('pl', 'all')
    calls = int(calls_row[0]) if (calls_row is not None and calls_row[0] is not None) else 0
    return enabled, calls


def _read_timeline_id_on_cursor(cur: psycopg.Cursor[tuple[object, ...]], *, in_recovery: bool) -> int:
    """Read active timeline without forcing CHECKPOINT.

    On a primary or newly promoted standby (``in_recovery=False``), read the first
    8 hex digits of ``pg_walfile_name(pg_current_wal_lsn())`` so fast promotion
    reflects timeline ``N+1`` immediately without changing failover I/O. On a
    standby still in recovery, read ``pg_control_checkpoint().timeline_id``.
    """
    if not in_recovery:
        cur.execute('SELECT pg_walfile_name(pg_current_wal_lsn())')
        wf_row = cur.fetchone()
        if wf_row is None or wf_row[0] is None:
            raise RuntimeError('Empty result reading pg_walfile_name(pg_current_wal_lsn())')
        return parse_timeline_from_walfile(str(wf_row[0]))
    cur.execute('SELECT timeline_id FROM pg_control_checkpoint()')
    tl_row = cur.fetchone()
    if tl_row is None or tl_row[0] is None:
        raise RuntimeError('Empty result reading pg_control_checkpoint().timeline_id')
    return int(tl_row[0])


def fetch_sync_replication_snapshot(db_url: str) -> SyncReplicationSnapshot:
    """Read replication role, timeline, durability GUCs, WAL flush LSN, and ``pg_stat_replication``."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_is_in_recovery()')
            rec_row = cur.fetchone()
            in_recovery = bool(rec_row[0]) if rec_row else True

            timeline_id = _read_timeline_id_on_cursor(cur, in_recovery=in_recovery)

            current_wal_flush_lsn: str | None = None
            if not in_recovery:
                cur.execute('SELECT pg_current_wal_flush_lsn()::text')
                lsn_row = cur.fetchone()
                if lsn_row is not None and lsn_row[0] is not None:
                    current_wal_flush_lsn = str(lsn_row[0])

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

            cur.execute('SELECT EXTRACT(EPOCH FROM now())::double precision')
            now_row = cur.fetchone()
            server_now_epoch = (
                float(str(now_row[0]))
                if (now_row is not None and now_row[0] is not None)
                else None
            )

    return SyncReplicationSnapshot(
        in_recovery=in_recovery,
        timeline_id=timeline_id,
        fsync=fsync,
        synchronous_commit=synchronous_commit,
        synchronous_standby_names=synchronous_standby_names,
        replicas=parse_replica_status_rows(replica_rows),
        current_wal_flush_lsn=current_wal_flush_lsn,
        server_now_epoch=server_now_epoch,
    )


def wait_sync_standby_ready(
    primary_db_url: str,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
    expected_sync_standby_names: str = REQUIRED_SYNC_STANDBY_NAMES,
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
            if is_synchronous_primary_ready(
                snap,
                standby_app_name=standby_app_name,
                expected_sync_standby_names=expected_sync_standby_names,
            ):
                return snap
        except psycopg.Error as exc:
            last_err = exc
        time.sleep(poll_s)
    raise TimeoutError(
        f'Synchronous standby {standby_app_name!r} did not reach streaming+sync within '
        f'{timeout_s}s (last_snapshot={last_snapshot}, last_err={last_err})',
    )


def set_primary_synchronous_standby_names(
    primary_db_url: str,
    *,
    value: str,
    timeout_s: float = DEFAULT_CONFIG_RELOAD_TIMEOUT_S,
    poll_s: float = DEFAULT_POLL_INTERVAL_S,
) -> None:
    """Update ``synchronous_standby_names`` on ``primary_db_url`` via ``ALTER SYSTEM`` + reload."""
    if value not in ('', REQUIRED_SYNC_STANDBY_NAMES):
        raise ValueError(f'Unsupported synchronous_standby_names value: {value!r}')
    sql_value = '' if value == '' else value
    with psycopg.connect(primary_db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(f"ALTER SYSTEM SET synchronous_standby_names = '{sql_value}'")
            cur.execute('SELECT pg_reload_conf()')

    deadline = time.monotonic() + timeout_s
    last_seen = '<unreadable>'
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(
                primary_db_url,
                connect_timeout=DB_CONNECT_TIMEOUT_S,
                autocommit=True,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute('SHOW synchronous_standby_names')
                    row = cur.fetchone()
                    last_seen = str(row[0]).strip() if (row is not None and row[0] is not None) else ''
                    if last_seen == value:
                        return
        except psycopg.Error:
            pass
        time.sleep(poll_s)
    raise TimeoutError(
        f'synchronous_standby_names did not reload to {value!r} within {timeout_s}s '
        f'(last_seen={last_seen!r})',
    )


def wait_async_standby_ready(
    primary_db_url: str,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
    timeout_s: float = DEFAULT_SYNC_READY_TIMEOUT_S,
    poll_s: float = DEFAULT_POLL_INTERVAL_S,
) -> SyncReplicationSnapshot:
    """Wait until ``primary_db_url`` reports a streaming asynchronous standby."""
    deadline = time.monotonic() + timeout_s
    last_snapshot: SyncReplicationSnapshot | None = None
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            snap = fetch_sync_replication_snapshot(primary_db_url)
            last_snapshot = snap
            if is_async_primary_ready(snap, standby_app_name=standby_app_name):
                return snap
        except psycopg.Error as exc:
            last_err = exc
        time.sleep(poll_s)
    raise TimeoutError(
        f'Asynchronous standby {standby_app_name!r} did not reach streaming+async within '
        f'{timeout_s}s (last_snapshot={last_snapshot}, last_err={last_err})',
    )


def fetch_node_role_and_timeline(db_url: str) -> tuple[bool, int]:
    """Return ``(pg_is_in_recovery(), active_timeline_id)`` from ``db_url`` without CHECKPOINT."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_is_in_recovery()')
            row = cur.fetchone()
            if row is None:
                raise RuntimeError('Empty result reading pg_is_in_recovery()')
            in_recovery = bool(row[0])
            timeline_id = _read_timeline_id_on_cursor(cur, in_recovery=in_recovery)
            return in_recovery, timeline_id


def promote_standby(
    standby_db_url: str,
    *,
    wait_seconds: int = DEFAULT_PROMOTE_WAIT_S,
    poll_s: float = DEFAULT_POLL_INTERVAL_S,
) -> tuple[bool, int]:
    """Promote ``standby_db_url`` to primary and return ``(pg_promote_ok, new_timeline_id)``.

    Reads the promoted timeline from ``pg_walfile_name(pg_current_wal_lsn())``
    without forcing a manual ``CHECKPOINT`` at client-reconnect time.
    """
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


def fetch_schema_plpgsql_function_calls(
    db_url: str,
    *,
    funcname: str,
    schemaname: str = PUBLIC_SCHEMA_NAME,
) -> tuple[bool, int]:
    """Read schema-qualified ``pg_stat_user_functions`` call count after clearing snapshot."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SHOW track_functions')
            setting_row = cur.fetchone()
            cur.execute('SELECT pg_stat_clear_snapshot()')
            cur.execute(
                'SELECT COALESCE(SUM(calls), 0)::bigint '
                'FROM pg_stat_user_functions '
                'WHERE schemaname = %s AND funcname = %s',
                (schemaname, funcname),
            )
            calls_row = cur.fetchone()
    return parse_plpgsql_function_calls_result(setting_row, calls_row)


def fetch_app_backend_pids(
    db_url: str,
    *,
    app_names: Sequence[str],
) -> list[tuple[int, str]]:
    """Return ``[(pid, application_name), ...]`` of active backends matching ``app_names``."""
    if not app_names:
        return []
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT pid, application_name '
                'FROM pg_stat_activity '
                'WHERE datname = current_database() '
                '  AND application_name = ANY(%s) '
                '  AND pid <> pg_backend_pid() '
                'ORDER BY pid',
                (list(app_names),),
            )
            rows = cur.fetchall()
    return [(int(row[0]), str(row[1])) for row in rows]


def parse_active_query_count(row: tuple[object, ...] | None) -> int:
    """Parse ``COUNT(*)`` row from ``pg_stat_activity`` active-query probe. Pure."""
    if row is None or len(row) < 1 or row[0] is None:
        return 0
    return int(str(row[0]))


def has_non_heartbeat_sync_rep_waiters(db_url: str) -> bool:
    """Return True iff any non-heartbeat backend is blocked inside ``SyncRepWaitForLSN``."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*)::bigint "
                "FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() "
                "  AND wait_event = 'SyncRep' "
                "  AND COALESCE(query, '') NOT LIKE '%horsies_heartbeats%'",
            )
            row = cur.fetchone()
    return parse_active_query_count(row) > 0


def has_sync_rep_waiter_matching(db_url: str, *, query_substring: str) -> bool:
    """Return True iff any backend matching ``query_substring`` is waiting on ``SyncRep``."""
    pattern = f'%{query_substring}%'
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*)::bigint "
                "FROM pg_stat_activity "
                "WHERE datname = current_database() "
                "  AND pid <> pg_backend_pid() "
                "  AND wait_event = 'SyncRep' "
                "  AND COALESCE(query, '') LIKE %s",
                (pattern,),
            )
            row = cur.fetchone()
    return parse_active_query_count(row) > 0


# --------------------------------------------------------------------------- #
# Strict standby-absence verification & server-clock SyncRep waiter tracking
# --------------------------------------------------------------------------- #


def is_sync_standby_absent(
    snapshot: SyncReplicationSnapshot,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
    expected_sync_standby_names: str = REQUIRED_SYNC_STANDBY_NAMES,
) -> bool:
    """Return True iff the primary still requires sync commit AND has zero ``pg_stat_replication`` row for ``standby_app_name``. Pure."""
    if snapshot.in_recovery:
        return False
    if snapshot.synchronous_commit not in REQUIRED_SYNC_COMMIT_VALUES:
        return False
    if snapshot.synchronous_standby_names.strip() != expected_sync_standby_names:
        return False
    return find_replica_status(snapshot, standby_app_name=standby_app_name) is None


def wait_sync_standby_absent(
    primary_db_url: str,
    *,
    standby_app_name: str = SYNC_STANDBY_APP_NAME,
    expected_sync_standby_names: str = REQUIRED_SYNC_STANDBY_NAMES,
    timeout_s: float = DEFAULT_CONFIG_RELOAD_TIMEOUT_S,
    poll_s: float = DEFAULT_POLL_INTERVAL_S,
) -> SyncReplicationSnapshot | None:
    """Poll ``primary_db_url`` until ``standby_app_name`` disappears from ``pg_stat_replication``.

    Returns the first absent ``SyncReplicationSnapshot`` (carrying ``server_now_epoch``,
    ``synchronous_standby_names``, and ``synchronous_commit``) or ``None`` if the standby
    remained present through ``timeout_s``.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        snap = fetch_sync_replication_snapshot(primary_db_url)
        if is_sync_standby_absent(
            snap,
            standby_app_name=standby_app_name,
            expected_sync_standby_names=expected_sync_standby_names,
        ):
            return snap
        if time.monotonic() >= deadline:
            return None
        time.sleep(poll_s)


_SYNC_REP_WAITERS_WITH_NOW_SQL: Final = """
WITH sample AS (
    SELECT (EXTRACT(EPOCH FROM now()) * 1000000)::bigint AS sample_now_us
)
SELECT
    s.sample_now_us,
    a.pid,
    (EXTRACT(EPOCH FROM a.query_start) * 1000000)::bigint AS query_start_us,
    a.query
FROM sample s
LEFT JOIN pg_stat_activity a
  ON a.datname = current_database()
 AND a.pid <> pg_backend_pid()
 AND a.wait_event = 'SyncRep'
 AND COALESCE(a.query, '') LIKE ANY(%s)
ORDER BY a.query_start NULLS LAST, a.pid NULLS LAST
"""


@dataclass(frozen=True, slots=True)
class ActiveSyncRepWaiter:
    """One active ``SyncRep`` backend sample keyed by ``(pid, query_start_us)`` on PostgreSQL's clock."""

    pid: int
    query_start_us: int
    query: str


@dataclass(frozen=True, slots=True)
class SyncRepWaiterSample:
    """One atomic PostgreSQL server-clock snapshot of matching ``SyncRep`` waiters."""

    server_now_us: int
    waiters: tuple[ActiveSyncRepWaiter, ...]


def parse_sync_rep_waiter_sample(rows: Sequence[tuple[object, ...]]) -> SyncRepWaiterSample:
    """Parse rows of ``_SYNC_REP_WAITERS_WITH_NOW_SQL`` into a typed ``SyncRepWaiterSample``. Pure."""
    if not rows:
        raise ValueError('Empty result reading server now() for SyncRep waiter sample')
    first = rows[0]
    if len(first) < 4 or first[0] is None:
        raise ValueError(f'Invalid SyncRep waiter sample row: {first!r}')
    server_now_us = int(str(first[0]))
    waiters: list[ActiveSyncRepWaiter] = []
    for row in rows:
        if len(row) < 4:
            raise ValueError(f'Expected 4 columns from SyncRep waiter query, got {len(row)}')
        if row[1] is None or row[2] is None:
            continue
        waiters.append(
            ActiveSyncRepWaiter(
                pid=int(str(row[1])),
                query_start_us=int(str(row[2])),
                query=str(row[3] or ''),
            ),
        )
    return SyncRepWaiterSample(server_now_us=server_now_us, waiters=tuple(waiters))


def fetch_sync_rep_waiter_sample_on_cursor(
    cur: psycopg.Cursor[tuple[object, ...]],
    *,
    query_substrings: Sequence[str],
) -> SyncRepWaiterSample:
    """Execute ``_SYNC_REP_WAITERS_WITH_NOW_SQL`` on an open cursor for ``query_substrings``."""
    patterns = [f'%{sub}%' for sub in query_substrings]
    cur.execute(_SYNC_REP_WAITERS_WITH_NOW_SQL, (patterns,))
    return parse_sync_rep_waiter_sample(cur.fetchall())


def fetch_sync_rep_waiter_sample(
    db_url: str,
    *,
    query_substrings: Sequence[str],
) -> SyncRepWaiterSample:
    """Read one atomic server-clock sample of ``SyncRep`` waiters matching ``query_substrings``."""
    with psycopg.connect(db_url, connect_timeout=DB_CONNECT_TIMEOUT_S, autocommit=True) as conn:
        with conn.cursor() as cur:
            return fetch_sync_rep_waiter_sample_on_cursor(
                cur,
                query_substrings=query_substrings,
            )


@dataclass(slots=True)
class _TrackedWaiterState:
    pid: int
    query_start_us: int
    first_seen_us: int
    last_seen_us: int
    gone_at_us: int | None = None


@dataclass(frozen=True, slots=True)
class SyncRepWaiterRecord:
    """Evaluated server-clock lifecycle of one ``(pid, query_start_us)`` ``SyncRep`` waiter."""

    pid: int
    query_start_epoch: float
    gone_at_epoch: float | None
    wait_s: float
    cancel_to_reply_s: float | None
    within_bounds: bool | None
    ended_too_early: bool
    exceeded_deadline_plus_e: bool

    def to_metric_dict(self) -> dict[str, Any]:
        return {
            'pid': self.pid,
            'query_start_epoch': round(self.query_start_epoch, 6),
            'gone_at_epoch': round(self.gone_at_epoch, 6) if self.gone_at_epoch is not None else None,
            'wait_s': round(self.wait_s, 4),
            'cancel_to_reply_s': (
                round(self.cancel_to_reply_s, 4) if self.cancel_to_reply_s is not None else None
            ),
            'within_bounds': self.within_bounds,
            'ended_too_early': self.ended_too_early,
            'exceeded_deadline_plus_e': self.exceeded_deadline_plus_e,
        }


@dataclass(frozen=True, slots=True)
class SyncRepWaiterSummary:
    """Aggregated server-clock proof for all ``SyncRep`` waiters of one statement kind."""

    sample_count: int
    total_waiters_seen: int
    cancelled_waiters_count: int
    bounded_cancelled_waiters_count: int
    ended_too_early_count: int
    exceeded_deadline_plus_e_count: int
    still_active_count: int
    earliest_query_start_epoch: float | None
    last_sample_epoch: float | None
    wait_durations_s: tuple[float, ...]
    cancel_to_reply_samples_s: tuple[float, ...]
    max_cancel_to_reply_s: float | None
    max_active_wait_s: float | None
    records: tuple[SyncRepWaiterRecord, ...]


class SyncRepWaiterTracker:
    """Pure server-clock tracker keying ``SyncRep`` waiters by ``(pid, query_start_us)``."""

    def __init__(self, *, query_substring: str) -> None:
        self._query_substring = query_substring
        self._waiters: dict[tuple[int, int], _TrackedWaiterState] = {}
        self._sample_count = 0
        self._last_sample_us: int | None = None

    @property
    def sample_count(self) -> int:
        return self._sample_count

    @property
    def total_waiters_seen(self) -> int:
        return len(self._waiters)

    def record_sample(self, sample: SyncRepWaiterSample) -> None:
        """Ingest one server-clock ``SyncRepWaiterSample`` and close waiters that disappeared."""
        self._sample_count += 1
        self._last_sample_us = sample.server_now_us
        present_keys: set[tuple[int, int]] = set()
        for waiter in sample.waiters:
            if self._query_substring not in waiter.query:
                continue
            key = (waiter.pid, waiter.query_start_us)
            present_keys.add(key)
            existing = self._waiters.get(key)
            if existing is None:
                self._waiters[key] = _TrackedWaiterState(
                    pid=waiter.pid,
                    query_start_us=waiter.query_start_us,
                    first_seen_us=sample.server_now_us,
                    last_seen_us=sample.server_now_us,
                )
            else:
                existing.last_seen_us = sample.server_now_us
        for key, state in self._waiters.items():
            if state.gone_at_us is None and key not in present_keys:
                state.gone_at_us = sample.server_now_us

    def has_active_waiter_past_deadline(self, *, deadline_s: float) -> bool:
        """Return True iff any still-active waiter has ``last_sample - query_start > deadline_s``."""
        if self._last_sample_us is None:
            return False
        for state in self._waiters.values():
            if state.gone_at_us is None:
                wait_s = (self._last_sample_us - state.query_start_us) / 1_000_000.0
                if wait_s > deadline_s:
                    return True
        return False

    def summarize(
        self,
        *,
        deadline_s: float,
        lower_tolerance_s: float,
        worst_end_after_deadline_s: float,
    ) -> SyncRepWaiterSummary:
        """Evaluate every tracked waiter against ``[deadline_s - lower_tolerance_s, deadline_s + E]``. Pure."""
        min_s = deadline_s - lower_tolerance_s
        max_s = deadline_s + worst_end_after_deadline_s
        records: list[SyncRepWaiterRecord] = []
        wait_durations: list[float] = []
        cancel_to_reply: list[float] = []
        cancelled = 0
        bounded = 0
        too_early = 0
        exceeded = 0
        still_active = 0
        max_active_wait_s: float | None = None
        earliest_qs_us: int | None = None

        ordered = sorted(self._waiters.values(), key=lambda s: (s.query_start_us, s.pid))
        for state in ordered:
            if earliest_qs_us is None or state.query_start_us < earliest_qs_us:
                earliest_qs_us = state.query_start_us
            qs_epoch = state.query_start_us / 1_000_000.0
            if state.gone_at_us is not None:
                cancelled += 1
                wait_s = (state.gone_at_us - state.query_start_us) / 1_000_000.0
                c2r_s = round(wait_s - deadline_s, 4)
                wait_durations.append(round(wait_s, 4))
                cancel_to_reply.append(c2r_s)
                is_early = wait_s < min_s
                is_over = wait_s > max_s
                is_within = (not is_early) and (not is_over)
                if is_within:
                    bounded += 1
                if is_early:
                    too_early += 1
                if is_over:
                    exceeded += 1
                records.append(
                    SyncRepWaiterRecord(
                        pid=state.pid,
                        query_start_epoch=qs_epoch,
                        gone_at_epoch=state.gone_at_us / 1_000_000.0,
                        wait_s=wait_s,
                        cancel_to_reply_s=c2r_s,
                        within_bounds=is_within,
                        ended_too_early=is_early,
                        exceeded_deadline_plus_e=is_over,
                    ),
                )
            else:
                still_active += 1
                end_us = self._last_sample_us if self._last_sample_us is not None else state.last_seen_us
                wait_s = (end_us - state.query_start_us) / 1_000_000.0
                if max_active_wait_s is None or wait_s > max_active_wait_s:
                    max_active_wait_s = round(wait_s, 4)
                is_over = wait_s > max_s
                if is_over:
                    exceeded += 1
                records.append(
                    SyncRepWaiterRecord(
                        pid=state.pid,
                        query_start_epoch=qs_epoch,
                        gone_at_epoch=None,
                        wait_s=wait_s,
                        cancel_to_reply_s=None,
                        within_bounds=None,
                        ended_too_early=False,
                        exceeded_deadline_plus_e=is_over,
                    ),
                )

        return SyncRepWaiterSummary(
            sample_count=self._sample_count,
            total_waiters_seen=len(records),
            cancelled_waiters_count=cancelled,
            bounded_cancelled_waiters_count=bounded,
            ended_too_early_count=too_early,
            exceeded_deadline_plus_e_count=exceeded,
            still_active_count=still_active,
            earliest_query_start_epoch=(
                earliest_qs_us / 1_000_000.0 if earliest_qs_us is not None else None
            ),
            last_sample_epoch=(
                self._last_sample_us / 1_000_000.0 if self._last_sample_us is not None else None
            ),
            wait_durations_s=tuple(wait_durations),
            cancel_to_reply_samples_s=tuple(cancel_to_reply),
            max_cancel_to_reply_s=max(cancel_to_reply) if cancel_to_reply else None,
            max_active_wait_s=max_active_wait_s,
            records=tuple(records),
        )
