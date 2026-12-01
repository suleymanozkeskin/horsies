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


PG_TOO_MANY_CONNECTIONS_SQLSTATE: Final = '53300'
HOG_CONNECT_TIMEOUT_S: Final = 2
HOG_APP_NAME: Final = 'fault_l40_conn_hog'
HOG_EVICT_ROUNDS: Final = 4
HOG_EVICT_SETTLE_S: Final = 0.05


@dataclass(frozen=True, slots=True)
class ConnectionExhaustionSnapshot:
    """Observed PostgreSQL ``max_connections`` saturation state."""

    max_connections: int
    active_connections: int
    hog_connections: int
    exhaustion_sqlstate: str | None
    worker_backends_remaining: int


def _with_application_name(db_url: str, app_name: str) -> str:
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name={app_name}')
    return f'{base}?{"&".join(parts)}'


def _extract_exhaustion_sqlstate(exc: BaseException) -> str | None:
    sqlstate = getattr(exc, 'sqlstate', None)
    if isinstance(sqlstate, str) and sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE:
        return sqlstate
    msg = str(exc).lower()
    if 'too many clients' in msg or '53300' in msg:
        return PG_TOO_MANY_CONNECTIONS_SQLSTATE
    return None


class ConnectionExhaustionHog:
    """Saturates PostgreSQL ``max_connections`` while retaining one control connection."""

    def __init__(self, db_url: str, *, hog_app_name: str = HOG_APP_NAME) -> None:
        self._db_url = db_url
        self._hog_url = _with_application_name(db_url, hog_app_name)
        self._control_conn: psycopg.Connection[Any] | None = None
        self._hog_conns: list[psycopg.Connection[Any]] = []
        self._max_connections: int = 0

    def _ensure_control(self) -> psycopg.Connection[Any]:
        if self._control_conn is None or self._control_conn.closed:
            self._control_conn = psycopg.connect(
                _with_application_name(self._db_url, 'fault_l40_control'),
                connect_timeout=POSTGRES_CONNECT_TIMEOUT_S,
                autocommit=True,
            )
            with self._control_conn.cursor() as cur:
                cur.execute('SHOW max_connections')
                row = cur.fetchone()
                self._max_connections = int(row[0]) if row is not None else 0
        return self._control_conn

    def _fill_until_53300(self) -> str | None:
        cap = max(self._max_connections + 16, 256)
        while len(self._hog_conns) < cap:
            try:
                conn = psycopg.connect(
                    self._hog_url,
                    connect_timeout=HOG_CONNECT_TIMEOUT_S,
                    autocommit=True,
                )
            except psycopg.OperationalError as exc:
                state = _extract_exhaustion_sqlstate(exc)
                if state is not None:
                    return state
                raise
            self._hog_conns.append(conn)
        return None

    def probe_exhausted_sqlstate(self) -> str | None:
        """Attempt one fresh connection; return ``'53300'`` if refused, else ``None``."""
        try:
            with psycopg.connect(
                _with_application_name(self._db_url, 'fault_l40_probe'),
                connect_timeout=HOG_CONNECT_TIMEOUT_S,
                autocommit=True,
            ):
                return None
        except psycopg.OperationalError as exc:
            return _extract_exhaustion_sqlstate(exc)

    def top_up(self) -> str | None:
        """Claim any slots freed by unrelated idle sessions to keep ``53300`` pinned."""
        self._ensure_control()
        return self._fill_until_53300()

    def active_counts(self, worker_app_names: Sequence[str]) -> tuple[int, int]:
        """Return ``(total_active_connections, matching_worker_backends)`` via control conn."""
        ctrl = self._ensure_control()
        with ctrl.cursor() as cur:
            cur.execute('SELECT COUNT(*) FROM pg_stat_activity')
            total = int((cur.fetchone() or (0,))[0])
            cur.execute(
                'SELECT COUNT(*) FROM pg_stat_activity WHERE application_name = ANY(%s)',
                (list(worker_app_names),),
            )
            worker_count = int((cur.fetchone() or (0,))[0])
        return total, worker_count

    def fill_and_evict_worker(
        self,
        *,
        worker_app_names: Sequence[str],
    ) -> ConnectionExhaustionSnapshot:
        """Fill all PostgreSQL slots, terminate existing worker backends, and claim their slots."""
        ctrl = self._ensure_control()
        sqlstate = self._fill_until_53300()
        names = list(worker_app_names)
        for _ in range(HOG_EVICT_ROUNDS):
            if names:
                with ctrl.cursor() as cur:
                    cur.execute(
                        """
                        SELECT pg_terminate_backend(pid)
                        FROM pg_stat_activity
                        WHERE application_name = ANY(%s)
                          AND pid <> pg_backend_pid()
                        """,
                        (names,),
                    )
                    cur.fetchall()
            time.sleep(HOG_EVICT_SETTLE_S)
            sqlstate = self._fill_until_53300() or sqlstate
            _, worker_rem = self.active_counts(names)
            if worker_rem == 0 and sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE:
                break
        probe_state = self.probe_exhausted_sqlstate()
        total, worker_rem = self.active_counts(names)
        return ConnectionExhaustionSnapshot(
            max_connections=self._max_connections,
            active_connections=total,
            hog_connections=len(self._hog_conns),
            exhaustion_sqlstate=probe_state or sqlstate,
            worker_backends_remaining=worker_rem,
        )

    def release_all(self) -> int:
        """Close all hog connections and the control connection; returns count closed."""
        closed = 0
        for conn in self._hog_conns:
            if not conn.closed:
                conn.close()
                closed += 1
        self._hog_conns.clear()
        if self._control_conn is not None:
            if not self._control_conn.closed:
                self._control_conn.close()
            self._control_conn = None
        return closed


def fetch_runner_heartbeat_timestamps(
    db_url: str,
    *,
    task_ids: Sequence[str],
) -> dict[str, list[float]]:
    """Return per-task ordered UTC epoch timestamps of ``role = 'runner'`` heartbeats."""
    if not task_ids:
        return {}
    by_task: dict[str, list[float]] = {tid: [] for tid in task_ids}
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_id::text, EXTRACT(EPOCH FROM sent_at)::double precision
                FROM horsies_heartbeats
                WHERE role = 'runner'
                  AND task_id = ANY(%s::uuid[])
                ORDER BY task_id, sent_at
                """,
                (list(task_ids),),
            )
            for tid, ts in cur.fetchall():
                by_task.setdefault(str(tid), []).append(float(ts))
    return by_task
