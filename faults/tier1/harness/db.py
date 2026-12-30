"""Direct PostgreSQL control and external-observable helpers for the fault harness.

Always connects directly to ``postgres:5432`` (bypassing Toxiproxy) so test
setup, cleanup, ``pg_stat_activity`` fault checks, external fenced table
inspection, and post-test SQL invariant checks are unaffected by proxy faults
on worker or producer paths.

Task/workflow waiting and attempt/status inspection use public ``Perennial``
handles and ``perennial.monitoring`` in ``public_api.py`` — this module holds no
custom decoders of internal columns and no wait helpers.
"""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Any, Final

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from faults.tier1.harness.caller_tx import BackendRow

IDLE_IN_TRANSACTION_SESSION_TIMEOUT: Final = '30s'
"""The `idle_in_transaction_session_timeout` of each fault database.

The source is the default worker `wake_up_time_limit` of 60 s (the fault workers declare no override;
`DEFAULT_WAKE_UP_TIME_LIMIT_MICROS` of `core/model/src/core/defaults.rs`). `check_live` requires the timeout strictly below
that limit (`IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). The server setting stays untouched; the harness
sets this value per database with `ALTER DATABASE ... SET`."""

POSTGRES_CONNECT_TIMEOUT_S: Final = 3
POSTGRES_READY_POLL_S: Final = 0.3
APP_CONNECTION_POLL_S: Final = 0.2
LISTEN_GONE_POLL_S: Final = 0.02
PG_QUERY_CANCELED_SQLSTATE: Final = '57014'
DEFAULT_PROBE_CONNECT_TIMEOUT_S: Final = 1
DEFAULT_PROBE_STATEMENT_TIMEOUT_MS: Final = 1_000
DEFAULT_PROBE_WALL_TIMEOUT_S: Final = 2.0


class PostgresProbeResult(str, Enum):
    """Closed classification of a database-protocol ``SELECT 1`` liveness probe."""

    ANSWERED = 'ANSWERED'
    NO_ANSWER_WITHIN_TIMEOUT = 'NO_ANSWER_WITHIN_TIMEOUT'
    CONNECTION_REFUSED = 'CONNECTION_REFUSED'
    PROBE_ERROR = 'PROBE_ERROR'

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

CREATE TABLE IF NOT EXISTS fault_send_in_orders (
    order_key text PRIMARY KEY,
    created_at timestamp with time zone NOT NULL DEFAULT now()
);
"""


def set_database_idle_timeout(admin_db_url: str, db_name: str) -> None:
    """Set the fault harness idle-in-transaction timeout on the database `db_name` through `admin_db_url`."""
    with psycopg.connect(admin_db_url, autocommit=True) as conn:
        conn.execute(
            sql.SQL('ALTER DATABASE {} SET idle_in_transaction_session_timeout = {}').format(
                sql.Identifier(db_name),
                sql.Literal(IDLE_IN_TRANSACTION_SESSION_TIMEOUT),
            )
        )


def set_current_database_idle_timeout(db_url: str) -> None:
    """Set the fault harness idle-in-transaction timeout on the database that `db_url` names."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute('SELECT current_database()').fetchone()
        if row is None:
            raise RuntimeError('current_database() returned no row')
        db_name = str(row[0])
        conn.execute(
            sql.SQL('ALTER DATABASE {} SET idle_in_transaction_session_timeout = {}').format(
                sql.Identifier(db_name),
                sql.Literal(IDLE_IN_TRANSACTION_SESSION_TIMEOUT),
            )
        )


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


def classify_postgres_probe_error(exc: BaseException) -> PostgresProbeResult:
    """Classify a PostgreSQL probe exception into a closed ``PostgresProbeResult``. Pure.

    Only hang / connect-timeout / ``statement_timeout`` errors map to
    ``NO_ANSWER_WITHIN_TIMEOUT``. TCP connection refusal maps to
    ``CONNECTION_REFUSED``. Wrong URL, authentication, DNS, or unexpected errors
    map to ``PROBE_ERROR`` so they never masquerade as a paused server.
    """
    if isinstance(exc, TimeoutError):
        return PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    sqlstate = getattr(exc, 'sqlstate', None)
    if not isinstance(sqlstate, str):
        diag = getattr(exc, 'diag', None)
        sqlstate = getattr(diag, 'sqlstate', None) if diag is not None else None
    if isinstance(sqlstate, str) and sqlstate == PG_QUERY_CANCELED_SQLSTATE:
        return PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    if isinstance(exc, psycopg.OperationalError):
        msg = str(exc).lower()
        if 'timeout expired' in msg or 'timed out' in msg:
            return PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
        if 'connection refused' in msg:
            return PostgresProbeResult.CONNECTION_REFUSED
    return PostgresProbeResult.PROBE_ERROR


async def probe_postgres_liveness(
    db_url: str,
    *,
    connect_timeout_s: int = DEFAULT_PROBE_CONNECT_TIMEOUT_S,
    statement_timeout_ms: int = DEFAULT_PROBE_STATEMENT_TIMEOUT_MS,
    wall_timeout_s: float = DEFAULT_PROBE_WALL_TIMEOUT_S,
) -> PostgresProbeResult:
    """Prove at the database protocol layer whether PostgreSQL answers ``SELECT 1``.

    Uses ``psycopg.AsyncConnection`` with libpq ``connect_timeout``, PostgreSQL
    ``statement_timeout``, and an ``asyncio.wait_for`` wall bound so a frozen
    container (TCP handshake accepted by the kernel, PostgreSQL process paused)
    never leaks a blocked helper thread and returns
    ``PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT``.
    """
    if connect_timeout_s < 1:
        raise ValueError(f'connect_timeout_s must be >= 1, got {connect_timeout_s}')
    if statement_timeout_ms < 1:
        raise ValueError(f'statement_timeout_ms must be >= 1, got {statement_timeout_ms}')
    if wall_timeout_s <= 0.0:
        raise ValueError(f'wall_timeout_s must be > 0, got {wall_timeout_s}')

    async def _run() -> PostgresProbeResult:
        conn: psycopg.AsyncConnection[Any] | None = None
        try:
            conn = await psycopg.AsyncConnection.connect(
                db_url,
                connect_timeout=connect_timeout_s,
                options=f'-c statement_timeout={statement_timeout_ms}',
                autocommit=True,
            )
            async with conn.cursor() as cur:
                await cur.execute('SELECT 1')
                await cur.fetchone()
            return PostgresProbeResult.ANSWERED
        finally:
            if conn is not None and not conn.closed:
                await conn.close()

    try:
        return await asyncio.wait_for(_run(), timeout=wall_timeout_s)
    except Exception as exc:
        return classify_postgres_probe_error(exc)


DDL_GUARD_TRIGGER_NAME: Final = 'fault_l15_ddl_guard'


def install_ddl_guard(db_url: str) -> bool:
    """Install a PostgreSQL ``ddl_command_start`` event trigger on ``db_url`` to prove zero DDL.

    Creates ``fault_ddl_events`` and ``fault_l15_record_ddl()`` before enabling the trigger so
    harness setup itself records zero rows, then reads back ``pg_event_trigger`` to confirm
    the guard is enabled.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(f'DROP EVENT TRIGGER IF EXISTS {DDL_GUARD_TRIGGER_NAME}')
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS fault_ddl_events (
                    id BIGSERIAL PRIMARY KEY,
                    command_tag TEXT NOT NULL,
                    event_name TEXT NOT NULL,
                    app_name TEXT NOT NULL,
                    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
                """,
            )
            cur.execute('TRUNCATE fault_ddl_events')
            cur.execute(
                """
                CREATE OR REPLACE FUNCTION fault_l15_record_ddl() RETURNS event_trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    INSERT INTO fault_ddl_events (command_tag, event_name, app_name)
                    VALUES (TG_TAG, TG_EVENT, COALESCE(current_setting('application_name', true), ''));
                END;
                $$
                """,
            )
            cur.execute(
                f'CREATE EVENT TRIGGER {DDL_GUARD_TRIGGER_NAME} ON ddl_command_start '
                'EXECUTE FUNCTION fault_l15_record_ddl()',
            )
            cur.execute(
                """
                SELECT COUNT(*)
                FROM pg_event_trigger
                WHERE evtname = %s
                  AND evtenabled <> 'D'
                """,
                (DDL_GUARD_TRIGGER_NAME,),
            )
            row = cur.fetchone()
            return bool(row is not None and int(row[0]) == 1)


def read_ddl_events(db_url: str) -> list[dict[str, str]]:
    """Return every DDL command captured by ``fault_l15_ddl_guard`` since installation."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT command_tag, event_name, app_name, occurred_at::text
                FROM fault_ddl_events
                ORDER BY id
                """,
            )
            return [
                {
                    'command_tag': str(r[0]),
                    'event_name': str(r[1]),
                    'app_name': str(r[2]),
                    'occurred_at': str(r[3]),
                }
                for r in cur.fetchall()
            ]


def remove_ddl_guard(db_url: str) -> bool:
    """Drop ``fault_l15_ddl_guard`` and read back ``pg_event_trigger`` to verify removal."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(f'DROP EVENT TRIGGER IF EXISTS {DDL_GUARD_TRIGGER_NAME}')
            cur.execute('DROP FUNCTION IF EXISTS fault_l15_record_ddl()')
            cur.execute(
                'SELECT COUNT(*) FROM pg_event_trigger WHERE evtname = %s',
                (DDL_GUARD_TRIGGER_NAME,),
            )
            row = cur.fetchone()
            return bool(row is not None and int(row[0]) == 0)


def ensure_external_tables(db_url: str) -> None:
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(EXTERNAL_TABLES_DDL)


def truncate_all(db_url: str) -> None:
    """Truncate Perennial runtime/history tables and external fault tables between tests."""
    with psycopg.connect(db_url, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regnamespace('perennial') IS NOT NULL")
            row = cur.fetchone()
            if row is None or not bool(row[0]):
                return
            cur.execute(
                """
                TRUNCATE
                    perennial.perennial_attempt_queue,
                    perennial.perennial_task_runs,
                    perennial.perennial_task_run_ends,
                    perennial.perennial_task_run_superseded_attempts,
                    perennial.perennial_task_run_output,
                    perennial.perennial_task_run_published_values,
                    perennial.perennial_attempt_drain_releases,
                    perennial.perennial_workflow_runs,
                    perennial.perennial_workflow_run_events,
                    perennial.perennial_workflow_run_steps,
                    perennial.perennial_workflow_run_step_outcomes,
                    perennial.perennial_workflow_run_ready_steps,
                    perennial.perennial_workflow_run_wake_ups,
                    perennial.perennial_workflow_run_signals,
                    perennial.perennial_workflow_run_signal_replies,
                    perennial.perennial_workflow_run_inbox,
                    perennial.perennial_workflow_run_open_waits,
                    perennial.perennial_workflow_run_published_values,
                    perennial.perennial_workflow_run_quarantines,
                    perennial.perennial_workflow_run_wait_answers,
                    perennial.perennial_run_change_notices,
                    perennial.perennial_run_change_waiters,
                    perennial.perennial_wake_up_queue,
                    perennial.perennial_schedule_state,
                    perennial.perennial_schedule_fire_refusals,
                    perennial.perennial_workers,
                    perennial.perennial_worker_states,
                    perennial.perennial_worker_workflow_versions,
                    perennial.perennial_idempotency_keys,
                    perennial.perennial_caller_commands,
                    perennial.perennial_operator_commands,
                    perennial.perennial_child_process_incidents,
                    fault_fenced_state,
                    fault_fenced_committed,
                    fault_fenced_refusals,
                    fault_unfenced_writes,
                    fault_send_in_orders
                CASCADE
                """,
            )
        conn.commit()


def _db_uuid_text(value: object) -> str:
    from faults.tier1.harness.public_api import db_uuid_of

    return db_uuid_of(value)


def fetch_live_finalizing_at_set(db_url: str, *, task_id: object) -> bool:
    """Return whether the task run still has a live entry in ``perennial_attempt_queue``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT EXISTS (SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = %s::uuid)',
                (_db_uuid_text(task_id),),
            )
            row = cur.fetchone()
            return bool(row[0]) if row is not None else False


@dataclass(frozen=True, slots=True)
class TableLockWaiter:
    """One ungranted ``pg_locks`` waiter joined with ``pg_stat_activity`` on PostgreSQL's clock."""

    pid: int
    application_name: str
    mode: str
    query_start_epoch: float | None
    xact_start_epoch: float | None
    pg_clock_epoch: float
    query: str = ''


def list_table_lock_waiters(
    db_url: str,
    *,
    table_name: str,
    application_name: str | None = None,
    lock_mode: str | None = None,
    query_contains: str | None = None,
    query_any_contains: Sequence[str] | None = None,
) -> tuple[float, list[TableLockWaiter]]:
    """Return ``(pg_clock_epoch, waiters)`` for ungranted lock requests on ``table_name``."""
    clauses = ['l.relation = to_regclass(%s)', 'NOT l.granted', 'a.pid <> pg_backend_pid()']
    params: list[Any] = [table_name]
    if application_name is not None:
        clauses.append('a.application_name = %s')
        params.append(application_name)
    if lock_mode is not None:
        clauses.append('l.mode = %s')
        params.append(lock_mode)
    if query_contains is not None:
        clauses.append('a.query ILIKE %s')
        params.append(f'%{query_contains}%')
    if query_any_contains:
        or_clauses: list[str] = []
        for fragment in query_any_contains:
            or_clauses.append('a.query ILIKE %s')
            params.append(f'%{fragment}%')
        clauses.append('(' + ' OR '.join(or_clauses) + ')')
    where_sql = ' AND '.join(clauses)
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision')
            clock_row = cur.fetchone()
            if clock_row is None or clock_row[0] is None:
                raise RuntimeError('PostgreSQL clock_timestamp() returned no row')
            now_epoch = float(clock_row[0])
            cur.execute(
                f"""
                SELECT
                    a.pid,
                    a.application_name,
                    l.mode,
                    EXTRACT(EPOCH FROM a.query_start)::double precision,
                    EXTRACT(EPOCH FROM a.xact_start)::double precision,
                    COALESCE(a.query, '')
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE {where_sql}
                ORDER BY a.pid
                """,
                params,
            )
            waiters = [
                TableLockWaiter(
                    pid=int(r[0]),
                    application_name=str(r[1] or ''),
                    mode=str(r[2] or ''),
                    query_start_epoch=float(r[3]) if r[3] is not None else None,
                    xact_start_epoch=float(r[4]) if r[4] is not None else None,
                    pg_clock_epoch=now_epoch,
                    query=str(r[5] or ''),
                )
                for r in cur.fetchall()
            ]
    return now_epoch, waiters


def has_granted_table_lock(
    db_url: str,
    *,
    table_name: str,
    pid: int,
    lock_mode: str,
) -> bool:
    """Return whether backend ``pid`` holds a granted ``lock_mode`` lock on ``table_name``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks
                    WHERE relation = to_regclass(%s)
                      AND pid = %s
                      AND mode = %s
                      AND granted IS TRUE
                )
                """,
                (table_name, pid, lock_mode),
            )
            row = cur.fetchone()
            return bool(row is not None and row[0])


def fetch_worker_beat_state_on_connection(
    conn: psycopg.Connection[Any],
    *,
    hostname: str,
) -> dict[str, Any]:
    """Read the latest worker beat row for ``hostname`` on an open connection."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT worker_id,
                   beat_count,
                   EXTRACT(EPOCH FROM alive_at)::double precision AS alive_at_epoch,
                   EXTRACT(EPOCH FROM dead_at)::double precision AS dead_at_epoch,
                   EXTRACT(EPOCH FROM stopped_at)::double precision AS stopped_at_epoch,
                   EXTRACT(EPOCH FROM clock_timestamp())::double precision AS read_at_epoch
            FROM perennial.perennial_workers
            WHERE hostname = %s
            ORDER BY booted_at DESC, worker_id DESC
            LIMIT 1
            """,
            (hostname,),
        )
        row = cur.fetchone()
    if row is None:
        return {
            'worker_id': None,
            'beat_count': 0,
            'alive_at_epoch': None,
            'dead_at_epoch': None,
            'stopped_at_epoch': None,
            'read_at_epoch': None,
        }
    return {
        'worker_id': int(row[0]),
        'beat_count': int(row[1]),
        'alive_at_epoch': float(row[2]) if row[2] is not None else None,
        'dead_at_epoch': float(row[3]) if row[3] is not None else None,
        'stopped_at_epoch': float(row[4]) if row[4] is not None else None,
        'read_at_epoch': float(row[5]) if row[5] is not None else None,
    }


def fetch_worker_beat_state(db_url: str, *, hostname: str) -> dict[str, Any]:
    """Return the latest worker row for ``hostname``: beat count and beat timestamps."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        return fetch_worker_beat_state_on_connection(conn, hostname=hostname)


def list_live_worker_liveness_rows(db_url: str) -> list[tuple[str, str]]:
    """Return ``(worker_id, application_name)`` for every live worker in ``perennial_workers``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT w.worker_id, COALESCE(a.application_name, w.process_name)
                FROM perennial.perennial_workers w
                LEFT JOIN pg_stat_activity a ON a.pid = w.pid
                WHERE w.dead_at IS NULL
                  AND w.stopped_at IS NULL
                  AND a.pid IS DISTINCT FROM pg_backend_pid()
                ORDER BY w.worker_id
                """,
            )
            return [(str(r[0]), str(r[1])) for r in cur.fetchall()]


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


ATTEMPT_RECORD_TEXT_LIMIT: Final = 2_000
"""Engine tuning: the most characters of one attempt record in a report. More keeps longer error texts."""


def read_attempt_records(db_url: str, task_ids: Sequence[str]) -> list[str]:
    """Each stored attempt and end of the runs `task_ids` as JSON text, for the report of a row. No verdict reads it.

    A failed read gives one text that says why: a diagnostic never changes the outcome of a row.
    """
    query = """
        SELECT 'superseded attempt ' || to_jsonb(a)::text FROM perennial.perennial_task_run_superseded_attempts a
        WHERE a.task_run_id::text = ANY(%(ids)s)
        UNION ALL
        SELECT 'open attempt ' || to_jsonb(q)::text FROM perennial.perennial_attempt_queue q
        WHERE q.task_run_id::text = ANY(%(ids)s)
        UNION ALL
        SELECT 'run end ' || to_jsonb(e)::text FROM perennial.perennial_task_run_ends e
        WHERE e.task_run_id::text = ANY(%(ids)s)
    """
    try:
        with psycopg.connect(db_url, autocommit=True) as conn:
            rows = conn.execute(query, {'ids': list(task_ids)}).fetchall()
    except psycopg.Error as exc:
        return [f'the attempt records were not read: {type(exc).__name__}: {exc}']
    return [str(row[0])[:ATTEMPT_RECORD_TEXT_LIMIT] for row in rows]


@dataclass(frozen=True, slots=True)
class WakeUpEntry:
    """The wake-up of one workflow run as the database holds it. The times are epoch seconds of the database clock."""

    claimed_by: int | None
    begun: bool
    lease_ends_epoch: float | None


def read_wake_up_entry(db_url: str, workflow_id: str) -> WakeUpEntry | None:
    """The wake-up entry of the run `workflow_id`, or None when the queue holds none.

    A claimed entry is begun when the run row holds a running wake-up of the same claim generation.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute(
            """
            SELECT q.worker_id,
                   COALESCE(r.wake_up_state = 2 AND r.wake_up_generation = q.claim_generation, false),
                   EXTRACT(EPOCH FROM greatest(q.claimed_at, w.alive_at) + w.claim_lease)::double precision
            FROM perennial.perennial_wake_up_queue q
            JOIN perennial.perennial_workflow_runs r
              ON r.id = q.workflow_run_id AND r.retention_class_id = q.retention_class_id
            LEFT JOIN perennial.perennial_workers w ON w.worker_id = q.worker_id
            WHERE q.workflow_run_id = %s::uuid
            """,
            (_db_uuid_text(workflow_id),),
        ).fetchone()
    if row is None:
        return None
    return WakeUpEntry(
        claimed_by=None if row[0] is None else int(row[0]),
        begun=bool(row[1]),
        lease_ends_epoch=None if row[2] is None else float(row[2]),
    )


def read_worker_dead_at(db_url: str, worker_id: int) -> float | None:
    """When a reaper declared the worker dead (epoch seconds, database clock), or None."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute(
            'SELECT EXTRACT(EPOCH FROM dead_at)::double precision FROM perennial.perennial_workers WHERE worker_id = %s',
            (worker_id,),
        ).fetchone()
    return None if row is None or row[0] is None else float(row[0])


def fetch_phase2_pending_count(db_url: str, workflow_ids: Sequence[str]) -> int:
    """Count pending wake-up queue rows for ``workflow_ids`` in ``perennial_wake_up_queue``."""
    if not workflow_ids:
        return 0
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM perennial.perennial_wake_up_queue
                WHERE workflow_run_id = ANY(%s::uuid[])
                """,
                ([_db_uuid_text(item) for item in workflow_ids],),
            )
            row = cur.fetchone()
            return int(row[0]) if row is not None else 0


def fetch_external_write_summary(db_url: str, task_id: object) -> dict[str, Any]:
    db_task_id = _db_uuid_text(task_id)
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT * FROM fault_fenced_state WHERE task_id = %s::uuid',
                (db_task_id,),
            )
            state = cur.fetchone()
            cur.execute(
                'SELECT attempt, fencing_token, case_id, worker_host FROM fault_fenced_committed '
                'WHERE task_id = %s::uuid ORDER BY id',
                (db_task_id,),
            )
            committed = list(cur.fetchall())
            cur.execute(
                'SELECT attempt, fencing_token, case_id, worker_host FROM fault_fenced_refusals '
                'WHERE task_id = %s::uuid ORDER BY id',
                (db_task_id,),
            )
            refusals = list(cur.fetchall())
            cur.execute(
                'SELECT attempt, case_id, note, worker_host FROM fault_unfenced_writes '
                'WHERE task_id = %s::uuid ORDER BY id',
                (db_task_id,),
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


PG_TOO_MANY_CONNECTIONS_SQLSTATE: Final = '53300'
HOG_CONNECT_TIMEOUT_S: Final = 2
HOG_APP_NAME: Final = 'fault_l40_conn_hog'
HOG_CONTROL_APP_NAME: Final = 'fault_l40_control'
HOG_PROBE_APP_NAME: Final = 'fault_l40_probe'
HOG_ALL_APP_NAMES: Final[tuple[str, ...]] = (
    HOG_APP_NAME,
    HOG_CONTROL_APP_NAME,
    HOG_PROBE_APP_NAME,
)
HOG_EVICT_ROUNDS: Final = 4
HOG_EVICT_SETTLE_S: Final = 0.05
HOG_CAP_EXTRA_SLOTS: Final = 16
HOG_CAP_MIN_SLOTS: Final = 256
HOG_CLEANUP_WAIT_S: Final = 5.0
HOG_CLEANUP_POLL_S: Final = 0.1


class HogBackendsCleanupError(RuntimeError):
    """Raised when L40 connection-exhaustion hog backends remain active after release."""


def ensure_hog_backends_cleared(
    db_url: str,
    *,
    phase: str,
    app_names: Sequence[str] = HOG_ALL_APP_NAMES,
    wait_timeout_s: float = HOG_CLEANUP_WAIT_S,
) -> None:
    """Verify no L40 hog/control/probe backends remain in ``pg_stat_activity``; terminate any leftovers."""
    names = [name for name in app_names if name]
    if not names:
        return
    try:
        with psycopg.connect(db_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT pid
                    FROM pg_stat_activity
                    WHERE application_name = ANY(%s)
                      AND pid <> pg_backend_pid()
                    """,
                    (names,),
                )
                leftover = [int(r[0]) for r in cur.fetchall()]
                if not leftover:
                    return
                for pid in leftover:
                    cur.execute('SELECT pg_terminate_backend(%s)', (pid,))
                deadline = time.monotonic() + wait_timeout_s
                remaining = leftover
                while time.monotonic() < deadline:
                    cur.execute(
                        """
                        SELECT pid
                        FROM pg_stat_activity
                        WHERE application_name = ANY(%s)
                          AND pid <> pg_backend_pid()
                        """,
                        (names,),
                    )
                    remaining = [int(r[0]) for r in cur.fetchall()]
                    if not remaining:
                        return
                    time.sleep(HOG_CLEANUP_POLL_S)
    except Exception as exc:
        raise HogBackendsCleanupError(
            f'Failed to verify/clear L40 hog backends during {phase}: {exc}',
        ) from exc
    raise HogBackendsCleanupError(
        f'L40 hog backends remained in pg_stat_activity during {phase} after terminate: {sorted(remaining)}',
    )


@dataclass(frozen=True, slots=True)
class ConnectionExhaustionSnapshot:
    """Observed PostgreSQL ``max_connections`` saturation state."""

    max_connections: int
    reserved_connections: int
    active_connections: int
    hog_connections: int
    exhaustion_sqlstate: str | None
    exhaustion_match_source: str
    worker_backends_remaining: int


WORKER_SESSION_QUERY_LIMIT: Final = 500
"""Engine tuning: the most characters of a statement that a report keeps for a worker session."""


@dataclass(frozen=True, slots=True)
class WorkerSession:
    """One session of the worker that held a slot when the harness wanted all of them, as `pg_stat_activity` shows it."""

    application_name: str
    state: str
    backend_start: str
    query: str


def _with_application_name(db_url: str, app_name: str) -> str:
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name={app_name}')
    return f'{base}?{"&".join(parts)}'


def _extract_exhaustion_sqlstate(exc: BaseException) -> tuple[str | None, str]:
    """Classify a PostgreSQL 53300 connect error, returning ``(sqlstate, match_source)``. Pure.

    Prefers structured ``exc.sqlstate`` and ``exc.diag.sqlstate``; falls back to
    the PostgreSQL startup message ``'too many clients'`` (never matching bare
    ``'53300'`` substrings) and labels the match source explicitly.
    """
    sqlstate = getattr(exc, 'sqlstate', None)
    if isinstance(sqlstate, str) and sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE:
        return sqlstate, 'sqlstate'
    diag = getattr(exc, 'diag', None)
    diag_sqlstate = getattr(diag, 'sqlstate', None) if diag is not None else None
    if isinstance(diag_sqlstate, str) and diag_sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE:
        return diag_sqlstate, 'diag_sqlstate'
    msg = str(exc).lower()
    if 'too many clients' in msg:
        return PG_TOO_MANY_CONNECTIONS_SQLSTATE, 'message_text'
    return None, 'none'


class ConnectionExhaustionHog:
    """Saturates PostgreSQL ``max_connections`` while retaining one control connection."""

    def __init__(
        self,
        db_url: str,
        *,
        set_worker_proxies: Callable[[bool], None],
        hog_app_name: str = HOG_APP_NAME,
    ) -> None:
        """`set_worker_proxies(False)` closes the only way of the worker to the server; `True` opens it."""
        self._set_worker_proxies = set_worker_proxies
        self._worker_sessions_that_stayed: list[WorkerSession] = []
        self._db_url = db_url
        self._hog_url = _with_application_name(db_url, hog_app_name)
        self._control_conn: psycopg.Connection[Any] | None = None
        self._hog_conns: list[psycopg.Connection[Any]] = []
        self._max_connections: int = 0
        self._reserved_connections: int = 0

    def _ensure_control(self) -> psycopg.Connection[Any]:
        if self._control_conn is None or self._control_conn.closed:
            self._control_conn = psycopg.connect(
                _with_application_name(self._db_url, HOG_CONTROL_APP_NAME),
                connect_timeout=POSTGRES_CONNECT_TIMEOUT_S,
                autocommit=True,
            )
            with self._control_conn.cursor() as cur:
                cur.execute('SHOW max_connections')
                row = cur.fetchone()
                self._max_connections = int(row[0]) if row is not None else 0
                cur.execute('SHOW superuser_reserved_connections')
                su_row = cur.fetchone()
                su_reserved = int(su_row[0]) if su_row is not None else 0
                cur.execute(
                    """
                    SELECT setting
                    FROM pg_settings
                    WHERE name = 'reserved_connections'
                    """,
                )
                res_row = cur.fetchone()
                extra_reserved = int(res_row[0]) if res_row is not None else 0
                self._reserved_connections = su_reserved + extra_reserved
        return self._control_conn

    @property
    def max_connections(self) -> int:
        return self._max_connections

    @property
    def reserved_connections(self) -> int:
        return self._reserved_connections

    def fetch_pg_clock_epoch(self) -> float:
        """Read PostgreSQL ``clock_timestamp()`` over the held control connection."""
        ctrl = self._ensure_control()
        with ctrl.cursor() as cur:
            cur.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())')
            row = cur.fetchone()
            if row is None or row[0] is None:
                raise RuntimeError('PostgreSQL clock_timestamp() returned no row')
            return float(row[0])

    def _fill_until_53300(self) -> tuple[str | None, str]:
        cap = max(self._max_connections + HOG_CAP_EXTRA_SLOTS, HOG_CAP_MIN_SLOTS)
        while len(self._hog_conns) < cap:
            try:
                conn = psycopg.connect(
                    self._hog_url,
                    connect_timeout=HOG_CONNECT_TIMEOUT_S,
                    autocommit=True,
                )
            except psycopg.OperationalError as exc:
                state, source = _extract_exhaustion_sqlstate(exc)
                if state is not None:
                    return state, source
                raise
            self._hog_conns.append(conn)
        return None, 'none'

    def probe_exhausted_sqlstate(self) -> tuple[str | None, str]:
        """Attempt one fresh connection; return ``('53300', source)`` if refused, else ``(None, 'none')``."""
        try:
            with psycopg.connect(
                _with_application_name(self._db_url, HOG_PROBE_APP_NAME),
                connect_timeout=HOG_CONNECT_TIMEOUT_S,
                autocommit=True,
            ):
                return None, 'none'
        except psycopg.OperationalError as exc:
            return _extract_exhaustion_sqlstate(exc)

    def top_up(self) -> tuple[str | None, str]:
        """Claim any slots freed by unrelated idle sessions to keep ``53300`` pinned."""
        self._ensure_control()
        return self._fill_until_53300()

    @property
    def worker_sessions_that_stayed(self) -> tuple[WorkerSession, ...]:
        """Each worker session that was still there after the eviction rounds of a call."""
        return tuple(self._worker_sessions_that_stayed)

    @contextmanager
    def _worker_path_closed(self) -> Iterator[None]:
        """No new worker session can start while the slots change hands; the way opens again, also after an error."""
        try:
            self._set_worker_proxies(False)
            yield
        finally:
            self._set_worker_proxies(True)

    def _record_worker_sessions(self, worker_app_names: Sequence[str]) -> None:
        with self._ensure_control().cursor() as cur:
            cur.execute(
                """
                SELECT application_name, COALESCE(state, 'not reported'), COALESCE(backend_start::text, 'not reported'),
                       COALESCE(left(query, %s), '')
                FROM pg_stat_activity
                WHERE application_name = ANY(%s)
                """,
                (WORKER_SESSION_QUERY_LIMIT, list(worker_app_names)),
            )
            self._worker_sessions_that_stayed.extend(
                WorkerSession(str(row[0]), str(row[1]), str(row[2]), str(row[3])) for row in cur.fetchall()
            )

    def top_up_evicting_worker(self, *, worker_app_names: Sequence[str]) -> int:
        """Claim freed slots and evict any worker backend that reconnected, until none remain.

        Returns the worker backend count after the bounded eviction rounds.
        """
        ctrl = self._ensure_control()
        names = list(worker_app_names)
        self._fill_until_53300()
        _, remaining = self.active_counts(names)
        if remaining == 0:
            return 0
        with self._worker_path_closed():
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
                self._fill_until_53300()
                _, remaining = self.active_counts(names)
                if remaining == 0:
                    break
        if remaining:
            self._record_worker_sessions(names)
        return remaining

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
        sqlstate, match_source = self._fill_until_53300()
        names = list(worker_app_names)
        with self._worker_path_closed():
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
                fill_state, fill_src = self._fill_until_53300()
                if fill_state is not None:
                    sqlstate, match_source = fill_state, fill_src
                _, worker_rem = self.active_counts(names)
                if worker_rem == 0 and sqlstate == PG_TOO_MANY_CONNECTIONS_SQLSTATE:
                    break
        probe_state, probe_src = self.probe_exhausted_sqlstate()
        total, worker_rem = self.active_counts(names)
        if worker_rem:
            self._record_worker_sessions(names)
        if probe_state is not None:
            final_state, final_src = probe_state, probe_src
        else:
            final_state, final_src = sqlstate, match_source
        return ConnectionExhaustionSnapshot(
            max_connections=self._max_connections,
            reserved_connections=self._reserved_connections,
            active_connections=total,
            hog_connections=len(self._hog_conns),
            exhaustion_sqlstate=final_state,
            exhaustion_match_source=final_src,
            worker_backends_remaining=worker_rem,
        )

    def release_all(self) -> int:
        """Close every hog connection and the control connection even if one close raises."""
        closed = 0
        close_errors: list[str] = []
        conns = list(self._hog_conns)
        self._hog_conns.clear()
        for idx, conn in enumerate(conns):
            try:
                if not conn.closed:
                    conn.close()
                    closed += 1
            except Exception as exc:
                close_errors.append(f'hog[{idx}]: {exc}')
        ctrl = self._control_conn
        self._control_conn = None
        if ctrl is not None:
            try:
                if not ctrl.closed:
                    ctrl.close()
            except Exception as exc:
                close_errors.append(f'control: {exc}')
        if close_errors:
            raise RuntimeError(f'Errors while releasing hog connections: {"; ".join(close_errors)}')
        return closed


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


APP_BACKENDS_GONE_DEFAULT_TIMEOUT_S: Final = 10.0
APP_BACKENDS_GONE_POLL_S: Final = 0.05


def count_send_in_orders(db_url: str, *, order_key: str) -> int:
    """Count rows in external ``fault_send_in_orders`` matching ``order_key``."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT count(*) FROM fault_send_in_orders WHERE order_key = %s',
                (order_key,),
            )
            row = cur.fetchone()
            return int(row[0]) if row else 0


def sample_app_backends(db_url: str, *, application_name: str) -> tuple[BackendRow, ...]:
    """Read ``state`` and ``host(client_addr)`` of every backend of ``application_name`` in the
    current database, in pid order, on PostgreSQL's ``pg_stat_activity``. One read; no wait."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=POSTGRES_CONNECT_TIMEOUT_S) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT state, host(client_addr)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND application_name = %s
                  AND pid <> pg_backend_pid()
                ORDER BY pid
                """,
                (application_name,),
            )
            rows = cur.fetchall()
    return tuple(BackendRow(state=row[0], client_addr=row[1]) for row in rows)


def wait_app_backends_gone(
    db_url: str,
    *,
    application_name: str,
    timeout_s: float = APP_BACKENDS_GONE_DEFAULT_TIMEOUT_S,
    poll_s: float = APP_BACKENDS_GONE_POLL_S,
) -> bool:
    """Wait until PostgreSQL reports zero ``pg_stat_activity`` backends for ``application_name``."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        with psycopg.connect(db_url, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT count(*)
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                      AND application_name = %s
                      AND pid <> pg_backend_pid()
                    """,
                    (application_name,),
                )
                row = cur.fetchone()
                if row is not None and int(row[0]) == 0:
                    return True
        time.sleep(poll_s)
    return False
