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

import asyncio
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, Final

import psycopg
from psycopg.rows import dict_row

from faults.tier1.harness.caller_tx import BackendRow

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


ONLINE_DDL_LOCK_TARGET_TABLE: Final = 'horsies_key_reservations'
ONLINE_DDL_READER_LOCK_TIMEOUT_MS: Final = 10_000


def _with_application_name(db_url: str, application_name: str) -> str:
    base, sep, qs = db_url.partition('?')
    parts = [
        p
        for p in (qs.split('&') if sep and qs else [])
        if p and not p.startswith('application_name=')
    ]
    parts.append(f'application_name={application_name}')
    return f'{base}?{"&".join(parts)}'


def open_online_ddl_access_share_lock(
    db_url: str,
    *,
    application_name: str,
    lock_timeout_ms: int = ONLINE_DDL_READER_LOCK_TIMEOUT_MS,
) -> tuple[psycopg.Connection[Any], int, bool]:
    """Open a reader transaction holding ``AccessShareLock`` on migration 1014's target table.

    Uses bounded ``SET LOCAL lock_timeout`` and ``LOCK TABLE ... IN ACCESS SHARE MODE`` (zero row
    reads) so L23 blocks migration 1014's ``ALTER TABLE ... DROP CONSTRAINT``
    (``AccessExclusiveLock``) while remaining strictly black-box with respect to table rows and
    columns and never hanging unboundedly if another session holds a conflicting lock.
    """
    if lock_timeout_ms < 1:
        raise ValueError(f'lock_timeout_ms must be >= 1, got {lock_timeout_ms}')
    conn = psycopg.connect(_with_application_name(db_url, application_name), autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_backend_pid()')
            pid_row = cur.fetchone()
            pid = int(pid_row[0]) if pid_row is not None else 0
            cur.execute(f'SET LOCAL lock_timeout = {int(lock_timeout_ms)}')
            cur.execute(f'LOCK TABLE {ONLINE_DDL_LOCK_TARGET_TABLE} IN ACCESS SHARE MODE')
        granted = has_granted_table_lock(
            db_url,
            table_name=ONLINE_DDL_LOCK_TARGET_TABLE,
            pid=pid,
            lock_mode='AccessShareLock',
        )
        return conn, pid, granted
    except BaseException:
        try:
            conn.rollback()
        finally:
            conn.close()
        raise


def list_online_ddl_lock_waiters(
    db_url: str,
    *,
    application_name: str | None = None,
    lock_mode: str | None = None,
) -> tuple[float, list[TableLockWaiter]]:
    """Return ungranted ``pg_locks`` waiters on migration 1014's target table."""
    return list_table_lock_waiters(
        db_url,
        table_name=ONLINE_DDL_LOCK_TARGET_TABLE,
        application_name=application_name,
        lock_mode=lock_mode,
    )


def truncate_all(db_url: str) -> None:
    """Truncate Horsies runtime/history tables and external fault tables between tests."""
    with psycopg.connect(db_url, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE
                    horsies_tasks,
                    horsies_task_history,
                    horsies_graph_nodes,
                    horsies_runs,
                    horsies_run_phase2_pending,
                    horsies_run_phase2_quarantine,
                    horsies_run_recovery_failures,
                    horsies_run_events,
                    horsies_schedule_state,
                    horsies_heartbeats,
                    horsies_worker_states,
                    horsies_worker_liveness,
                    horsies_worker_capabilities,
                    horsies_key_reservations,
                    horsies_command_answers,
                    fault_fenced_state,
                    fault_fenced_committed,
                    fault_fenced_refusals,
                    fault_unfenced_writes,
                    fault_send_in_orders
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


def fetch_migration_max_version(db_url: str) -> int:
    """Return ``MAX(version)`` recorded in ``horsies_migrations`` (0 if empty)."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT COALESCE(MAX(version), 0) FROM horsies_migrations')
            row = cur.fetchone()
            return int(row[0]) if row is not None and row[0] is not None else 0


# A statement that renames a table, an index or a sequence. A rename cannot be undone by a drop
# list, so the L23 rewind never reaches the migration that holds one.
RENAME_STATEMENT_RE: Final = re.compile(
    r'^\s*ALTER\s+(?:TABLE|INDEX|SEQUENCE)\s+(?:IF\s+EXISTS\s+)?[a-zA-Z_][a-zA-Z0-9_]*\s+RENAME\b',
    re.IGNORECASE | re.MULTILINE,
)


def rewind_floor_version(
    migrations: Sequence[tuple[int, str]],
    *,
    first_version: int,
) -> int:
    """Return the newest migration version that the L23 rewind may reach. Pure.

    ``migrations`` is ``(version, text)`` of every migration of the chain. The floor is the
    version just before the first migration at or after ``first_version`` that renames a table,
    an index or a sequence. A chain with no such migration has its newest version as floor.
    """
    ordered = sorted(migrations)
    floor = first_version - 1
    for version, text in ordered:
        if version < first_version:
            continue
        if RENAME_STATEMENT_RE.search(text) is not None:
            return floor
        floor = version
    return floor


def l23_rewind_floor() -> int:
    """Return the L23 rewind floor of the chain that this build embeds (``horsies._core``)."""
    from horsies import _core
    from faults.tier1.app.config import MIGRATION_ONLINE_LOCK_VERSION

    texts: dict[int, str] = {}
    for version, _name, text in _core.migration_sql_files():
        texts[version] = texts.get(version, '') + text
    return rewind_floor_version(list(texts.items()), first_version=MIGRATION_ONLINE_LOCK_VERSION)


REWIND_DROP_TABLES: Final[tuple[tuple[int, str], ...]] = (
    (1019, 'horsies_command_answers'),
    (1020, 'horsies_worker_capabilities'),
)
REWIND_DROP_COLUMNS: Final[tuple[tuple[int, str, str], ...]] = (
    (1020, 'horsies_worker_liveness', 'capability_hash'),
    (1020, 'horsies_worker_liveness', 'draining'),
    (1020, 'horsies_worker_liveness', 'lock_free_seen_at'),
    (1021, 'horsies_command_answers', 'answer_detail'),
    (1021, 'horsies_command_answers', 'source_task_id'),
    (1024, 'horsies_release_line', 'holder_free_seen_at'),
    (1024, 'horsies_release_line', 'migration_failed_at'),
    (1024, 'horsies_release_line', 'migration_failed_version'),
    (1024, 'horsies_release_line', 'migration_failed_sqlstate'),
    (1024, 'horsies_release_line', 'migration_failure'),
    (1028, 'horsies_schedule_state', 'refused_slot_at'),
    (1028, 'horsies_schedule_state', 'refused_fires'),
)
REWIND_DROP_FUNCTIONS: Final[tuple[tuple[int, str], ...]] = (
    (1016, 'horsies_release_unstarted_attempt'),
    (1017, 'horsies_workflow_settle_ended_node'),
    (1018, 'horsies_charge_refused_start'),
    (1019, 'horsies_send_in'),
    (1019, 'horsies_command_result'),
    (1019, 'horsies_command_answer_cleanup'),
    (1020, 'horsies_take_worker_liveness'),
    (1020, 'horsies_mark_worker_draining'),
    (1020, 'horsies_claim_plan'),
    (1020, 'horsies_claim_candidates'),
    (1020, 'horsies_claim'),
    (1020, 'horsies_release_unregistered_claims'),
    (1021, 'horsies_rerun_in_read'),
    (1021, 'horsies_rerun_in'),
    (1021, 'horsies_rerun_in_refusal'),
    (1021, 'horsies_rerun_command_result'),
    (1024, 'horsies_release_line_records'),
    (1024, 'horsies_withdraw_abandoned_line_advance'),
    (1024, 'horsies_record_line_migration_failure'),
    # 1026 drops the 1020 forms of the three claim functions without IF EXISTS and creates them
    # again; a rewind from 1014 re-creates the 1020 forms through migration 1020, so no stub is needed.
    (1026, 'horsies_claim_plan'),
    (1026, 'horsies_claim_candidates'),
    (1026, 'horsies_claim'),
    (1027, 'horsies_commit_waits_for_replication'),
)
# Pre-1014 function overloads dropped without IF EXISTS by migrations >= 1014.
# Re-created as minimal no-op stubs during full object rewind (only while no workers are running)
# so re-applying the embedded chain drops and replaces them cleanly; verify_l23_restored_objects_present
# confirms none of these stub overloads remain after restoration.
REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS: Final[tuple[tuple[int, str, str], ...]] = (
    (1020, 'horsies_take_worker_liveness', 'text, integer, bigint, bigint, bigint'),
    (
        1020,
        'horsies_claim',
        'text, jsonb, jsonb, jsonb, boolean, jsonb, jsonb, integer, integer, integer, integer, bigint, jsonb',
    ),
    (
        1020,
        'horsies_claim_candidates',
        'integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer, text, bigint',
    ),
    (
        1020,
        'horsies_claim_plan',
        'integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer',
    ),
)
# Indexes introduced at version >= 1014 (verified back in PostgreSQL catalogs after restore).
RESTORE_VERIFY_INDEXES: Final[tuple[tuple[int, str], ...]] = (
    (1019, 'horsies_command_answers_expiry_idx'),
)


def verify_l23_restored_objects_present(db_url: str, *, min_version: int) -> list[str]:
    """Read PostgreSQL catalogs to confirm every rewound table, column, index, and function was restored."""
    missing: list[str] = []
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            for ver, table_name in REWIND_DROP_TABLES:
                if ver < min_version:
                    continue
                cur.execute(
                    """
                    SELECT 1
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = current_schema()
                      AND c.relname = %s
                      AND c.relkind IN ('r', 'p')
                    """,
                    (table_name,),
                )
                if cur.fetchone() is None:
                    missing.append(f'table:{table_name}')

            for ver, table_name, col_name in REWIND_DROP_COLUMNS:
                if ver < min_version:
                    continue
                cur.execute(
                    """
                    SELECT 1
                    FROM pg_attribute a
                    WHERE a.attrelid = to_regclass(%s)
                      AND a.attname = %s
                      AND NOT a.attisdropped
                    """,
                    (table_name, col_name),
                )
                if cur.fetchone() is None:
                    missing.append(f'column:{table_name}.{col_name}')

            for ver, index_name in RESTORE_VERIFY_INDEXES:
                if ver < min_version:
                    continue
                cur.execute(
                    """
                    SELECT 1
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = current_schema()
                      AND c.relname = %s
                      AND c.relkind IN ('i', 'I')
                    """,
                    (index_name,),
                )
                if cur.fetchone() is None:
                    missing.append(f'index:{index_name}')

            for ver, func_name in REWIND_DROP_FUNCTIONS:
                if ver < min_version:
                    continue
                cur.execute(
                    """
                    SELECT 1
                    FROM pg_proc p
                    JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE n.nspname = current_schema()
                      AND p.proname = %s
                    """,
                    (func_name,),
                )
                if cur.fetchone() is None:
                    missing.append(f'function:{func_name}')

            for ver, func_name, args_sql in REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS:
                if ver < min_version:
                    continue
                sig = f'{func_name}({args_sql})'
                cur.execute('SELECT to_regprocedure(%s) IS NOT NULL', (sig,))
                row = cur.fetchone()
                if row is not None and bool(row[0]):
                    missing.append(f'stale_stub:{sig}')
    return missing


def rewind_migrations_from(
    db_url: str,
    *,
    min_version: int,
    drop_objects: bool = True,
) -> list[int]:
    """Rewind ``horsies_migrations`` rows with ``version >= min_version`` for L23 setup.

    When ``drop_objects=True`` (used only while no live workers are connected, e.g. L23 retry
    and cleanup), drops every non-idempotent table, column, and function introduced at
    ``version >= min_version`` and installs minimal stubs for pre-``min_version`` overloads that
    later migrations drop without ``IF EXISTS``, so re-applying the embedded chain via
    ``Horsies.install_schema_async()`` runs cleanly end-to-end.

    When ``drop_objects=False`` (used while live workers remain running and migration 1014 is
    blocked behind an ``AccessShareLock`` reader so later migrations never execute), deletes only
    the ``horsies_migrations`` bookkeeping rows so live workers keep calling current functions
    without interruption. A unit test pins all rewind lists against ``core/migrations/*.sql``.

    Errors: ``RuntimeError`` (a harness defect, nothing changed) when ``drop_objects`` is set and
    the database holds a migration above ``l23_rewind_floor()``. The lists name only migrations
    up to the floor.
    """
    if drop_objects:
        newest = fetch_migration_max_version(db_url)
        floor = l23_rewind_floor()
        if newest > floor:
            raise RuntimeError(
                f'L23 rewind refused: the database holds migration {newest}, above the rewind '
                f'floor {floor} (a migration after the floor renames objects; the rewind lists '
                'cannot undo it). Build the row database at the floor first.',
            )
    with psycopg.connect(db_url, autocommit=False) as conn:
        with conn.cursor() as cur:
            if drop_objects:
                for ver, func_name in REWIND_DROP_FUNCTIONS:
                    if ver < min_version:
                        continue
                    cur.execute(
                        """
                        SELECT pg_get_function_identity_arguments(p.oid)
                        FROM pg_proc p
                        JOIN pg_namespace n ON n.oid = p.pronamespace
                        WHERE n.nspname = current_schema()
                          AND p.proname = %s
                        """,
                        (func_name,),
                    )
                    for (identity_args,) in cur.fetchall():
                        cur.execute(f'DROP FUNCTION IF EXISTS {func_name}({identity_args})')
                for ver, table_name, col_name in REWIND_DROP_COLUMNS:
                    if ver < min_version:
                        continue
                    cur.execute(
                        f'ALTER TABLE {table_name} DROP COLUMN IF EXISTS {col_name}',
                    )
                for ver, table_name in REWIND_DROP_TABLES:
                    if ver < min_version:
                        continue
                    cur.execute(f'DROP TABLE IF EXISTS {table_name} CASCADE')
                for ver, func_name, args_sql in REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS:
                    if ver < min_version:
                        continue
                    cur.execute(
                        f'CREATE OR REPLACE FUNCTION {func_name}({args_sql}) '
                        'RETURNS void LANGUAGE plpgsql AS $$ BEGIN RETURN; END; $$',
                    )
            cur.execute(
                """
                DELETE FROM horsies_migrations
                WHERE version >= %s
                RETURNING version
                """,
                (min_version,),
            )
            rewound = sorted(int(r[0]) for r in cur.fetchall())
        conn.commit()
    return rewound


def list_live_worker_liveness_rows(db_url: str) -> list[tuple[str, str]]:
    """Return ``(worker_id, application_name)`` for every worker holding a live liveness lock."""
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT wl.worker_id, COALESCE(a.application_name, '')
                FROM horsies_worker_liveness wl
                JOIN pg_locks l
                  ON l.locktype = 'advisory'
                 AND l.granted IS TRUE
                 AND l.objsubid = 1
                 AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
                 AND ((l.classid::bigint << 32) | l.objid::bigint)
                     = horsies_worker_liveness_key(wl.worker_id)
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE a.pid <> pg_backend_pid()
                ORDER BY wl.worker_id
                """,
            )
            return [(str(r[0]), str(r[1])) for r in cur.fetchall()]


def fetch_live_worker_outage_tolerances_ms(
    db_url: str,
    *,
    session_app_name: str | None = None,
) -> list[int | None]:
    """Return ``outage_tolerance_ms`` for every live worker whose liveness advisory lock is held."""
    app_clause = 'AND a.application_name = %s' if session_app_name is not None else ''
    params: list[Any] = [session_app_name] if session_app_name is not None else []
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT wl.outage_tolerance_ms
                FROM horsies_worker_liveness wl
                JOIN pg_locks l
                  ON l.locktype = 'advisory'
                 AND l.granted IS TRUE
                 AND l.objsubid = 1
                 AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
                 AND ((l.classid::bigint << 32) | l.objid::bigint)
                     = horsies_worker_liveness_key(wl.worker_id)
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE a.pid <> pg_backend_pid()
                  {app_clause}
                ORDER BY wl.worker_id
                """,
                params,
            )
            return [int(r[0]) if r[0] is not None else None for r in cur.fetchall()]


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
    """Count unresolved ``horsies_run_phase2_pending`` rows for ``workflow_ids``."""
    if not workflow_ids:
        return 0
    with psycopg.connect(db_url, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM horsies_run_phase2_pending
                WHERE run_id = ANY(%s::uuid[])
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

    def __init__(self, db_url: str, *, hog_app_name: str = HOG_APP_NAME) -> None:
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


def parse_plpgsql_function_calls_result(
    setting_row: tuple[Any, ...] | None,
    calls_row: tuple[Any, ...] | None,
) -> tuple[bool, int]:
    """Parse ``SHOW track_functions`` and ``pg_stat_user_functions`` sum rows. Pure."""
    setting = str(setting_row[0]).strip().lower() if (setting_row is not None and setting_row[0] is not None) else 'none'
    enabled = setting in ('pl', 'all')
    calls = int(calls_row[0]) if (calls_row is not None and calls_row[0] is not None) else 0
    return enabled, calls


def fetch_plpgsql_function_calls(
    db_url: str,
    *,
    funcname: str,
    schemaname: str = 'public',
) -> tuple[bool, int]:
    """Read PostgreSQL ``pg_stat_user_functions`` call count for ``schemaname.funcname``.

    Returns ``(tracking_enabled, total_calls)``. Calls ``pg_stat_clear_snapshot()``
    first so the session reads fresh shared-memory stats without stale caching.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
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
