"""Direct PostgreSQL control and external-observable helpers for the fault harness.

Always connects directly to ``postgres:5432`` (bypassing Toxiproxy) so test
setup, cleanup, ``pg_stat_activity`` fault checks, external fenced table
inspection, and post-test SQL invariant checks are unaffected by proxy faults
on worker or producer paths.

Task/workflow waiting and attempt/status inspection use public ``Horsies``
handles and ``horsies.monitoring`` in ``public_api.py`` — this module holds no
custom decoders of internal columns and no wait helpers.
"""

from __future__ import annotations

import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

POSTGRES_CONNECT_TIMEOUT_S: Final = 3
POSTGRES_READY_POLL_S: Final = 0.3
APP_CONNECTION_POLL_S: Final = 0.2
LISTEN_GONE_POLL_S: Final = 0.02

EXTERNAL_TABLES_DDL: Final = """
CREATE TABLE IF NOT EXISTS fault_fenced_state (
    task_id uuid PRIMARY KEY,
    fencing_token integer NOT NULL,
    owner_attempt integer NOT NULL,
    owner_host text NOT NULL,
    committed boolean NOT NULL,
    committed_attempt integer,
    updated_at timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS fault_fenced_committed (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    fencing_token integer NOT NULL,
    case_id text NOT NULL,
    worker_host text NOT NULL,
    written_at timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS fault_fenced_refusals (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    fencing_token integer NOT NULL,
    case_id text NOT NULL,
    worker_host text NOT NULL,
    refused_at timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS fault_unfenced_writes (
    id bigserial PRIMARY KEY,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    case_id text NOT NULL,
    note text NOT NULL,
    worker_host text NOT NULL,
    written_at timestamp with time zone NOT NULL
);
"""


def wait_postgres(db_url: str, *, timeout_s: float = 45.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(
                db_url,
                connect_timeout=POSTGRES_CONNECT_TIMEOUT_S,
                autocommit=True,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute('SELECT 1')
                    cur.fetchone()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(POSTGRES_READY_POLL_S)
    raise RuntimeError(f'PostgreSQL did not become ready within {timeout_s}s: {last_err}')


def ensure_external_tables(db_url: str) -> None:
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(EXTERNAL_TABLES_DDL)


def truncate_all(db_url: str) -> None:
    """Truncate Horsies runtime/history tables and external fault tables between tests."""
    with psycopg.connect(db_url, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE
                    horsies_tasks,
                    horsies_task_history,
                    horsies_workflow_tasks,
                    horsies_workflows,
                    horsies_workflow_phase2_pending,
                    horsies_workflow_phase2_quarantine,
                    horsies_workflow_recovery_failures,
                    horsies_workflow_events,
                    horsies_schedule_state,
                    horsies_heartbeats,
                    horsies_worker_states,
                    horsies_worker_liveness,
                    horsies_key_reservations,
                    fault_fenced_state,
                    fault_fenced_committed,
                    fault_fenced_refusals,
                    fault_unfenced_writes
                CASCADE
                """,
            )
        conn.commit()


def fetch_live_finalizing_at_set(db_url: str, *, task_id: str) -> bool:
    """Return whether a live ``horsies_tasks`` row currently has ``finalizing_at IS NOT NULL``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT finalizing_at IS NOT NULL FROM horsies_tasks WHERE id = %s::uuid',
                (task_id,),
            )
            row = cur.fetchone()
            return bool(row[0]) if row is not None else False


def has_waiting_lock_on_table(
    db_url: str,
    *,
    table_name: str,
    application_name: str,
) -> bool:
    """Return whether any backend with ``application_name`` is waiting on ``table_name`` (``pg_locks``)."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE l.relation = to_regclass(%s)
                      AND NOT l.granted
                      AND a.application_name = %s
                )
                """,
                (table_name, application_name),
            )
            row = cur.fetchone()
            return bool(row[0]) if row is not None else False


def fetch_phase2_pending_count(db_url: str, workflow_ids: Sequence[str]) -> int:
    """Count unresolved ``horsies_workflow_phase2_pending`` rows for ``workflow_ids``."""
    if not workflow_ids:
        return 0
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM horsies_workflow_phase2_pending
                WHERE workflow_id = ANY(%s::uuid[])
                """,
                (list(workflow_ids),),
            )
            row = cur.fetchone()
            return int(row[0]) if row is not None else 0


def fetch_external_write_summary(db_url: str, task_id: str) -> dict[str, Any]:
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT * FROM fault_fenced_state WHERE task_id = %s::uuid',
                (task_id,),
            )
            state = cur.fetchone()
            cur.execute(
                'SELECT attempt, fencing_token, case_id, worker_host FROM fault_fenced_committed '
                'WHERE task_id = %s::uuid ORDER BY id',
                (task_id,),
            )
            committed = list(cur.fetchall())
            cur.execute(
                'SELECT attempt, fencing_token, case_id, worker_host FROM fault_fenced_refusals '
                'WHERE task_id = %s::uuid ORDER BY id',
                (task_id,),
            )
            refusals = list(cur.fetchall())
            cur.execute(
                'SELECT attempt, case_id, note, worker_host FROM fault_unfenced_writes '
                'WHERE task_id = %s::uuid ORDER BY id',
                (task_id,),
            )
            unfenced = list(cur.fetchall())
    return {
        'state': dict(state) if state is not None else None,
        'committed': [dict(r) for r in committed],
        'refusals': [dict(r) for r in refusals],
        'unfenced': [dict(r) for r in unfenced],
    }


def list_app_backend_pids(
    db_url: str,
    *,
    application_name: str,
) -> set[int]:
    """Return all active PostgreSQL backend PIDs currently connected as ``application_name``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pid
                FROM pg_stat_activity
                WHERE application_name = %s
                  AND pid <> pg_backend_pid()
                """,
                (application_name,),
            )
            return {int(r[0]) for r in cur.fetchall()}


def wait_for_app_connection(
    db_url: str,
    *,
    application_name: str,
    since_epoch: float | None = None,
    timeout_s: float = 30.0,
) -> list[int]:
    """Wait until at least one Postgres backend with ``application_name`` is connected."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(db_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                if since_epoch is not None:
                    cur.execute(
                        """
                        SELECT pid
                        FROM pg_stat_activity
                        WHERE application_name = %s
                          AND pid <> pg_backend_pid()
                          AND backend_start >= to_timestamp(%s)
                        """,
                        (application_name, since_epoch),
                    )
                else:
                    cur.execute(
                        """
                        SELECT pid
                        FROM pg_stat_activity
                        WHERE application_name = %s AND pid <> pg_backend_pid()
                        """,
                        (application_name,),
                    )
                pids = [int(r[0]) for r in cur.fetchall()]
        if pids:
            return pids
        time.sleep(APP_CONNECTION_POLL_S)
    raise RuntimeError(
        f'No PostgreSQL connection with application_name={application_name!r} within {timeout_s}s',
    )


def find_worker_listen_backends(
    db_url: str,
    *,
    session_app_name: str = 'fault_worker_session',
    require_listen_query: bool = False,
) -> list[dict[str, Any]]:
    """Find the worker's non-advisory-lock session backends (optionally strictly LISTEN)."""
    listen_clause = "AND a.query ILIKE 'LISTEN %%'" if require_listen_query else ''
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT a.pid, a.state, a.query, a.application_name
                FROM pg_stat_activity a
                WHERE a.application_name = %s
                  AND a.pid <> pg_backend_pid()
                  {listen_clause}
                  AND NOT EXISTS (
                      SELECT 1
                      FROM pg_locks l
                      WHERE l.pid = a.pid AND l.locktype = 'advisory'
                  )
                ORDER BY a.pid
                """,
                (session_app_name,),
            )
            return [dict(r) for r in cur.fetchall()]


def wait_listen_backends_gone(
    db_url: str,
    *,
    session_app_name: str = 'fault_worker_session',
    pids: Sequence[int] | None = None,
    timeout_s: float = 5.0,
) -> bool:
    """Wait until specified backend PIDs (or all LISTEN backends) disappear from ``pg_stat_activity``."""
    deadline = time.monotonic() + timeout_s
    target_pids = set(pids) if pids is not None else None
    while time.monotonic() < deadline:
        if target_pids is not None:
            with psycopg.connect(db_url, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        'SELECT pid FROM pg_stat_activity WHERE pid = ANY(%s)',
                        (list(target_pids),),
                    )
                    still_alive = {int(r[0]) for r in cur.fetchall()}
            if not still_alive:
                return True
        else:
            remaining = find_worker_listen_backends(
                db_url,
                session_app_name=session_app_name,
                require_listen_query=False,
            )
            if not remaining:
                return True
        time.sleep(LISTEN_GONE_POLL_S)
    return False


def terminate_backends(db_url: str, pids: Sequence[int]) -> list[tuple[int, bool]]:
    results: list[tuple[int, bool]] = []
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            for pid in pids:
                cur.execute('SELECT pg_terminate_backend(%s)', (pid,))
                row = cur.fetchone()
                ok = bool(row[0]) if row is not None else False
                results.append((pid, ok))
    return results


def terminate_app_backends(db_url: str, *, application_names: Sequence[str]) -> int:
    """Terminate all active PostgreSQL backends matching ``application_names``."""
    names = [name for name in application_names if name]
    if not names:
        return 0
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM (
                    SELECT pg_terminate_backend(pid) AS terminated
                    FROM pg_stat_activity
                    WHERE application_name = ANY(%s)
                      AND pid <> pg_backend_pid()
                ) t
                WHERE t.terminated IS TRUE
                """,
                (names,),
            )
            row = cur.fetchone()
            return int(row[0]) if row is not None else 0


def terminate_app_backends_and_wait(
    db_url: str,
    *,
    application_names: Sequence[str],
    timeout_s: float = 5.0,
    poll_s: float = 0.1,
) -> set[int]:
    """Terminate matching backends and wait until they exit ``pg_stat_activity``; returns remaining PIDs."""
    names = [name for name in application_names if name]
    if not names:
        return set()
    terminate_app_backends(db_url, application_names=names)
    deadline = time.monotonic() + timeout_s
    remaining: set[int] = set()
    while True:
        remaining = set()
        for app_name in names:
            remaining |= list_app_backend_pids(db_url, application_name=app_name)
        if not remaining or time.monotonic() >= deadline:
            return remaining
        time.sleep(poll_s)


def fetch_pg_clock_epoch(db_url: str) -> float:
    """Read PostgreSQL server wall-clock epoch seconds via ``clock_timestamp()``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())')
            row = cur.fetchone()
            if row is None or row[0] is None:
                raise RuntimeError('PostgreSQL clock_timestamp() returned no row')
            return float(row[0])


def list_advisory_lock_backend_pids(
    db_url: str,
    *,
    application_name: str,
) -> set[int]:
    """Return active backend PIDs holding a granted advisory lock for ``application_name``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT a.pid
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE l.locktype = 'advisory'
                  AND l.granted IS TRUE
                  AND a.application_name = %s
                  AND a.pid <> pg_backend_pid()
                """,
                (application_name,),
            )
            return {int(r[0]) for r in cur.fetchall()}


_PG_DURATION_RE: Final = re.compile(r'^\s*(\d+(?:\.\d+)?)\s*(us|ms|s|min|h|d)?\s*$')
_PG_DURATION_UNIT_TO_MS: Final[dict[str, float]] = {
    'us': 0.001,
    'ms': 1.0,
    's': 1_000.0,
    'min': 60_000.0,
    'h': 3_600_000.0,
    'd': 86_400_000.0,
}
DEFAULT_OS_TCP_KEEPALIVE_MIN_IDLE_MS: Final = 3_600_000.0


class ServerKeepaliveResetError(RuntimeError):
    """Raised when resetting PostgreSQL server TCP keepalive GUCs fails or does not take effect."""


def parse_pg_duration_ms(raw: str, *, default_unit: str = 'ms') -> float:
    """Parse PostgreSQL ``SHOW`` duration strings (e.g. ``'0'``, ``'500us'``, ``'1.5s'``) to ms. Pure."""
    match = _PG_DURATION_RE.match(raw)
    if match is None:
        raise ValueError(f'Unparseable PostgreSQL duration value: {raw!r}')
    value = float(match.group(1))
    unit = match.group(2) or default_unit
    factor = _PG_DURATION_UNIT_TO_MS.get(unit)
    if factor is None:
        raise ValueError(f'Unsupported PostgreSQL duration unit {unit!r} in {raw!r}')
    return value * factor


@dataclass(frozen=True, slots=True)
class ServerTcpKeepaliveSettings:
    """Effective server-side TCP keepalive / user-timeout values in milliseconds."""

    idle_ms: float
    interval_ms: float
    count: int
    user_timeout_ms: float


def read_server_tcp_keepalives(db_url: str) -> ServerTcpKeepaliveSettings:
    """Open a fresh harness TCP connection to PostgreSQL and read effective TCP keepalives.

    This proves the reloaded server GUC values on a fresh harness TCP session;
    application to the worker's own backend is confirmed separately by the
    measured advisory-lock release during the disconnect.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SHOW tcp_keepalives_idle')
            idle_raw = str((cur.fetchone() or ('0',))[0])
            cur.execute('SHOW tcp_keepalives_interval')
            interval_raw = str((cur.fetchone() or ('0',))[0])
            cur.execute('SHOW tcp_keepalives_count')
            count_raw = str((cur.fetchone() or ('0',))[0])
            cur.execute('SHOW tcp_user_timeout')
            user_timeout_raw = str((cur.fetchone() or ('0',))[0])
    return ServerTcpKeepaliveSettings(
        idle_ms=parse_pg_duration_ms(idle_raw, default_unit='s'),
        interval_ms=parse_pg_duration_ms(interval_raw, default_unit='s'),
        count=int(count_raw.strip()),
        user_timeout_ms=parse_pg_duration_ms(user_timeout_raw, default_unit='ms'),
    )


def configure_server_tcp_keepalives(
    db_url: str,
    *,
    idle_s: int,
    interval_s: int,
    count: int,
    user_timeout_ms: int,
) -> ServerTcpKeepaliveSettings:
    """Apply server-side PostgreSQL TCP keepalive settings via ``ALTER SYSTEM`` + reload.

    Writes ``postgresql.auto.conf`` on the shared server, reloads configuration,
    and reads back the effective settings on a fresh harness TCP session.
    """
    if idle_s < 0 or interval_s < 0 or count < 0 or user_timeout_ms < 0:
        raise ValueError(
            f'TCP keepalive values must be non-negative: '
            f'idle_s={idle_s}, interval_s={interval_s}, count={count}, '
            f'user_timeout_ms={user_timeout_ms}',
        )
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(f'ALTER SYSTEM SET tcp_keepalives_idle = {int(idle_s)}')
            cur.execute(f'ALTER SYSTEM SET tcp_keepalives_interval = {int(interval_s)}')
            cur.execute(f'ALTER SYSTEM SET tcp_keepalives_count = {int(count)}')
            cur.execute(f'ALTER SYSTEM SET tcp_user_timeout = {int(user_timeout_ms)}')
            cur.execute('SELECT pg_reload_conf()')
            row = cur.fetchone()
            if not (row and row[0] is True):
                raise RuntimeError(f'pg_reload_conf() returned {row!r} after ALTER SYSTEM')
    return read_server_tcp_keepalives(db_url)


def reset_server_tcp_keepalives(db_url: str) -> ServerTcpKeepaliveSettings:
    """Reset PostgreSQL server-side TCP keepalive GUCs to defaults, reload, and verify."""
    try:
        with psycopg.connect(db_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute('ALTER SYSTEM RESET tcp_keepalives_idle')
                cur.execute('ALTER SYSTEM RESET tcp_keepalives_interval')
                cur.execute('ALTER SYSTEM RESET tcp_keepalives_count')
                cur.execute('ALTER SYSTEM RESET tcp_user_timeout')
                cur.execute('SELECT pg_reload_conf()')
                row = cur.fetchone()
                if not (row and row[0] is True):
                    raise RuntimeError(
                        f'pg_reload_conf() returned {row!r} after ALTER SYSTEM RESET',
                    )
        effective = read_server_tcp_keepalives(db_url)
    except Exception as exc:
        raise ServerKeepaliveResetError(
            f'Failed to reset PostgreSQL server TCP keepalive settings: {exc}',
        ) from exc

    if (
        effective.idle_ms < DEFAULT_OS_TCP_KEEPALIVE_MIN_IDLE_MS
        or effective.user_timeout_ms != 0.0
    ):
        raise ServerKeepaliveResetError(
            'PostgreSQL server TCP keepalive reset did not restore defaults: '
            f'effective={effective!r} '
            f'(expected idle_ms >= {DEFAULT_OS_TCP_KEEPALIVE_MIN_IDLE_MS} and user_timeout_ms == 0)',
        )
    return effective
