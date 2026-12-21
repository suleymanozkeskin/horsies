"""Helpers of the release-line rows (L14, L29-L35): builds, row databases,
processes of one build, and reads of the stored release line.

- **Builds.** The harness image holds the build under test in ``/opt/venv``
  and other builds in ``/opt/release-line/<build>`` (``faults/tier1/Dockerfile``):
  the fault harness build variants (``core/src/fault_harness_build.rs``) and
  horsies 0.8.2, the last release before the release line.
- **Row databases.** Each row runs on a database of its own on the Compose
  PostgreSQL, created at the row start and dropped at its end, so a row that
  advances the line never touches ``horsies_faults`` of the other rows.
- **Processes.** Workers, ``horsies upgrade`` and the verifier of a row run as
  child processes of the runner (the pinned Compose ``runner`` container) with
  the venv of their build. Their output goes to files under the report log
  directory (diagnostics only, never a verdict input), so no pipe can block
  them.
- **Reads.** The stored line, the migration bookkeeping and the liveness rows
  are database rows and timestamps on the PostgreSQL clock (public data).
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Final

import psycopg
from psycopg import sql

from faults.tier1.harness.db import set_database_idle_timeout

UNDER_TEST_VENV: Final = Path('/opt/venv')
RELEASE_LINE_VENV_ROOT: Final = Path('/opt/release-line')
WORKER_APP_LOCATOR: Final = 'faults.tier1.app.release_line_app:app'
LEGACY_APP_LOCATOR: Final = 'faults.tier1.app.release_line_legacy:app'
# The worker profile of the 0.8.2 app (``faults/tier1/app/release_line_legacy.py``), which only
# the 0.8.2 venv imports.
LEGACY_PROFILE: Final = 'rl-legacy'
VERIFIER_MODULE: Final = 'faults.tier1.harness.release_line_verify'
ROW_DATABASE_PREFIX: Final = 'fault_rl_'
ROW_DATABASE_NAME_MAX: Final = 63
MAINTENANCE_DATABASE: Final = 'postgres'
PROCESS_STOP_TIMEOUT_S: Final = 30.0
PROCESS_KILL_WAIT_S: Final = 10.0
UPGRADE_REPORT_PREFIX: Final = 'horsies upgrade: '
# The report line of ``horsies upgrade`` (``website/src/content/docs/cli.md``):
# ``horsies upgrade: <OUTCOME>: <text>``.
UPGRADE_REPORT_RE: Final = re.compile(r'^horsies upgrade: (?P<outcome>[A-Z][A-Z_]*): (?P<text>.*)$')
# The line of a refused worker start (``website/src/content/docs/migrations/migration-to-0-8-0.md``):
# ``Worker start failed (<CAUSE>): <message>``.
WORKER_START_FAILED_RE: Final = re.compile(r'Worker start failed \((?P<cause>[A-Z][A-Z_]*)\)')
OUTPUT_TAIL_CHARS: Final = 4_000
# The exit code of the verifier when its own logic failed (a defect of the harness, never a verdict).
VERIFIER_DEFECT_EXIT_CODE: Final = 3


class LineBuild(str, Enum):
    """A build of the harness image, by its venv."""

    UNDER_TEST = 'under-test'
    NEXT_LINE = 'next-line'
    NEXT_LINE_EXCLUSIVE_MIGRATION = 'next-line-exclusive-migration'
    SAME_LINE_ONLINE_MIGRATION = 'same-line-online-migration'
    BEFORE_LINE_0_8_2 = 'v0-8-2'


def build_venv(build: LineBuild) -> Path:
    """The venv of ``build`` in the harness image. Pure."""
    match build:
        case LineBuild.UNDER_TEST:
            return UNDER_TEST_VENV
        case (
            LineBuild.NEXT_LINE
            | LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION
            | LineBuild.SAME_LINE_ONLINE_MIGRATION
            | LineBuild.BEFORE_LINE_0_8_2
        ):
            return RELEASE_LINE_VENV_ROOT / build.value


def build_present(build: LineBuild) -> bool:
    """Whether the image holds the venv of ``build`` with its ``horsies`` command."""
    return (build_venv(build) / 'bin' / 'horsies').is_file()


# ---- Row databases ----


@dataclass(frozen=True, slots=True)
class RowDatabase:
    """A database of one row on the Compose PostgreSQL server."""

    name: str
    server_url: str

    def url(self, application_name: str) -> str:
        """The URL of this database with ``application_name``. Pure."""
        return database_url(self.server_url, database=self.name, application_name=application_name)


def database_url(server_url: str, *, database: str, application_name: str) -> str:
    """``server_url`` with its database path set to ``database`` and its
    ``application_name`` set; other query parameters kept. Pure."""
    parts = urllib.parse.urlsplit(server_url)
    query = [
        (key, value)
        for key, value in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
        if key != 'application_name'
    ]
    query.append(('application_name', application_name))
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, f'/{database}', urllib.parse.urlencode(query), parts.fragment),
    )


def row_database_name(row_tag: str, run_id: str) -> str:
    """The database name of one row run: ``fault_rl_<tag>_<run>``, lowercase
    letters, digits and ``_`` only, at most ``ROW_DATABASE_NAME_MAX``. Pure."""
    raw = f'{ROW_DATABASE_PREFIX}{row_tag}_{run_id}'.lower()
    cleaned = re.sub(r'[^a-z0-9_]', '_', raw)
    return cleaned[:ROW_DATABASE_NAME_MAX]


def create_row_database(server_url: str, *, name: str) -> RowDatabase:
    """Create the empty database ``name`` (dropped first when it exists).

    Raises:
        psycopg.Error: the server refused a statement.
    """
    if not name.startswith(ROW_DATABASE_PREFIX):
        raise ValueError(f'row database {name!r} must start with {ROW_DATABASE_PREFIX!r}')
    admin_url = database_url(server_url, database=MAINTENANCE_DATABASE, application_name='fault_rl_admin')
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(sql.SQL('DROP DATABASE IF EXISTS {} WITH (FORCE)').format(sql.Identifier(name)))
        conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    set_database_idle_timeout(admin_url, name)
    return RowDatabase(name=name, server_url=server_url)


def drop_row_database(database: RowDatabase) -> None:
    """Drop the row database, ending its sessions.

    Raises:
        psycopg.Error: the server refused the statement.
    """
    admin_url = database_url(
        database.server_url,
        database=MAINTENANCE_DATABASE,
        application_name='fault_rl_admin',
    )
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(
            sql.SQL('DROP DATABASE IF EXISTS {} WITH (FORCE)').format(sql.Identifier(database.name)),
        )


def row_database_exists(server_url: str, *, name: str) -> bool:
    """Whether the server holds the database ``name`` (a cleanup check)."""
    admin_url = database_url(server_url, database=MAINTENANCE_DATABASE, application_name='fault_rl_admin')
    with psycopg.connect(admin_url, autocommit=True) as conn:
        row = conn.execute('SELECT 1 FROM pg_database WHERE datname = %s', (name,)).fetchone()
        return row is not None


# ---- Reads of the stored line, the bookkeeping and the liveness rows ----


@dataclass(frozen=True, slots=True)
class StoredLine:
    """The row of ``horsies_release_line``; times on the PostgreSQL clock (epoch seconds)."""

    state: str
    settled_line: int
    target_line: int | None
    settled_at: float
    requested_at: float | None
    migrating_at: float | None
    holder_free_seen_at: float | None
    read_at: float


@dataclass(frozen=True, slots=True)
class LineTableAbsent:
    """The database has no ``horsies_release_line``: empty, or a schema before the line."""

    read_at: float


@dataclass(frozen=True, slots=True)
class LineRowAbsent:
    """The table holds no row: no line settled."""

    read_at: float


type LineRead = StoredLine | LineTableAbsent | LineRowAbsent


def _epoch(value: Any) -> float | None:
    return None if value is None else float(value)


def read_line(db_url: str) -> LineRead:
    """One read of the stored release line.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        head = conn.execute(
            "SELECT EXTRACT(EPOCH FROM clock_timestamp()), to_regclass('horsies_release_line') IS NOT NULL",
        ).fetchone()
        if head is None:
            raise RuntimeError('clock and catalog read returned no row')
        read_at = float(head[0])
        if not bool(head[1]):
            return LineTableAbsent(read_at=read_at)
        row = conn.execute(
            """
            SELECT state, settled_line, target_line,
                   EXTRACT(EPOCH FROM settled_at), EXTRACT(EPOCH FROM requested_at),
                   EXTRACT(EPOCH FROM migrating_at),
                   EXTRACT(EPOCH FROM (to_jsonb(r) ->> 'holder_free_seen_at')::timestamptz)
            FROM horsies_release_line r
            """,
        ).fetchone()
        if row is None:
            return LineRowAbsent(read_at=read_at)
        return StoredLine(
            state=str(row[0]),
            settled_line=int(row[1]),
            target_line=None if row[2] is None else int(row[2]),
            settled_at=float(row[3]),
            requested_at=_epoch(row[4]),
            migrating_at=_epoch(row[5]),
            holder_free_seen_at=_epoch(row[6]),
            read_at=read_at,
        )


def read_migration_versions(db_url: str) -> tuple[int, ...]:
    """The versions recorded in ``horsies_migrations``, ascending; empty when
    the table does not exist.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        exists = conn.execute("SELECT to_regclass('horsies_migrations') IS NOT NULL").fetchone()
        if exists is None or not bool(exists[0]):
            return ()
        rows = conn.execute('SELECT version FROM horsies_migrations ORDER BY version').fetchall()
        return tuple(int(r[0]) for r in rows)


def read_migration_installed_on(db_url: str, *, version: int) -> float | None:
    """The ``installed_on`` of migration ``version`` (PostgreSQL clock), or
    ``None`` when it is not recorded.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute(
            'SELECT EXTRACT(EPOCH FROM installed_on) FROM horsies_migrations WHERE version = %s',
            (version,),
        ).fetchone()
        return None if row is None else float(row[0])


def read_task_row_counts(db_url: str, *, task_ids: Sequence[str]) -> list[tuple[str, int, int]]:
    """``(task_id, live rows, history rows)`` of each task id (shared invariant 1
    on a schema that this build cannot read through its monitoring API).

    Raises:
        psycopg.Error: connect or read failed.
    """
    counts: list[tuple[str, int, int]] = []
    with psycopg.connect(db_url, autocommit=True) as conn:
        for task_id in task_ids:
            live = conn.execute('SELECT COUNT(*) FROM horsies_tasks WHERE id = %s::uuid', (task_id,)).fetchone()
            hist = conn.execute(
                'SELECT COUNT(*) FROM horsies_task_history WHERE task_id = %s::uuid',
                (task_id,),
            ).fetchone()
            counts.append((task_id, 0 if live is None else int(live[0]), 0 if hist is None else int(hist[0])))
    return counts


def read_migration_presence(db_url: str, *, version: int) -> tuple[float, bool]:
    """The PostgreSQL clock of one read and whether ``horsies_migrations``
    holds ``version`` at it. The clock is read after the statement snapshot,
    so a row found was committed no later than the clock.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute(
            """
            SELECT EXISTS (SELECT 1 FROM horsies_migrations WHERE version = %s),
                   EXTRACT(EPOCH FROM clock_timestamp())
            """,
            (version,),
        ).fetchone()
        if row is None:
            raise RuntimeError('the read of horsies_migrations returned no row')
        return float(row[1]), bool(row[0])


def read_table_column_names(db_url: str, *, table: str) -> frozenset[str]:
    """The column names of ``table`` (``pg_attribute``, dropped columns excluded).

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT a.attname FROM pg_attribute a
            WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
            """,
            (table,),
        ).fetchall()
        return frozenset(str(r[0]) for r in rows)


def read_table_constraint_names(db_url: str, *, table: str) -> frozenset[str]:
    """The constraint names of ``table`` (``pg_constraint``).

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT c.conname FROM pg_constraint c
            WHERE c.conrelid = to_regclass(%s)
            """,
            (table,),
        ).fetchall()
        return frozenset(str(r[0]) for r in rows)


@dataclass(frozen=True, slots=True)
class LivenessRow:
    """One ``horsies_worker_liveness`` row and whether its advisory lock is
    granted. ``draining`` is the drain flag of the row (``None`` on a schema
    without the column)."""

    worker_id: str
    release_line: int | None
    regain_bound_ms: int | None
    draining: bool | None
    lock_held: bool
    holder_application_name: str | None


@dataclass(frozen=True, slots=True)
class LivenessSample:
    """One read of the liveness rows between two PostgreSQL clock reads on its
    connection: a lock seen held was held at a time no earlier than
    ``read_from``; a lock seen free was free at a time no later than
    ``read_to``."""

    read_from: float
    read_to: float
    rows: tuple[LivenessRow, ...]


def read_liveness(db_url: str) -> tuple[LivenessRow, ...]:
    """Every liveness row with its lock state (``pg_locks``); none while the
    table does not exist yet (a worker still installs its schema). The columns
    of the release line are read through ``to_jsonb``, so a schema before the
    line (no such columns) reads as ``None``.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        return _read_liveness_on(conn)


def read_liveness_sample(db_url: str) -> LivenessSample:
    """One read of the liveness rows between two clock reads on one connection.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        read_from = _clock_on(conn)
        rows = _read_liveness_on(conn)
        read_to = _clock_on(conn)
        return LivenessSample(read_from=read_from, read_to=read_to, rows=rows)


def _clock_on(conn: psycopg.Connection[Any]) -> float:
    row = conn.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())').fetchone()
    if row is None:
        raise RuntimeError('clock_timestamp() returned no row')
    return float(row[0])


def _read_liveness_on(conn: psycopg.Connection[Any]) -> tuple[LivenessRow, ...]:
    exists = conn.execute("SELECT to_regclass('horsies_worker_liveness') IS NOT NULL").fetchone()
    if exists is None or not bool(exists[0]):
        return ()
    rows = conn.execute(
            """
            SELECT wl.worker_id,
                   (to_jsonb(wl) ->> 'release_line')::integer,
                   (to_jsonb(wl) ->> 'regain_bound_ms')::bigint,
                   (to_jsonb(wl) ->> 'draining')::boolean,
                   held.application_name
            FROM horsies_worker_liveness wl
            LEFT JOIN LATERAL (
                SELECT a.application_name
                FROM pg_locks l
                JOIN pg_stat_activity a ON a.pid = l.pid
                WHERE l.locktype = 'advisory'
                  AND l.granted IS TRUE
                  AND l.objsubid = 1
                  AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
                  AND ((l.classid::bigint << 32) | l.objid::bigint)
                      = horsies_worker_liveness_key(wl.worker_id)
                LIMIT 1
            ) held ON TRUE
            ORDER BY wl.worker_id
            """,
    ).fetchall()
    return tuple(
        LivenessRow(
            worker_id=str(r[0]),
            release_line=None if r[1] is None else int(r[1]),
            regain_bound_ms=None if r[2] is None else int(r[2]),
            draining=None if r[3] is None else bool(r[3]),
            lock_held=r[4] is not None,
            holder_application_name=None if r[4] is None else str(r[4]),
        )
        for r in rows
    )


def advisory_lock_holder_pids(db_url: str, *, application_name: str) -> frozenset[int]:
    """Backends of ``application_name`` that hold a granted advisory lock.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT DISTINCT a.pid FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
            WHERE l.locktype = 'advisory' AND l.granted IS TRUE AND a.application_name = %s
              AND a.datname = current_database() AND a.pid <> pg_backend_pid()
            """,
            (application_name,),
        ).fetchall()
        return frozenset(int(r[0]) for r in rows)


def backend_pids(db_url: str, *, application_name: str) -> frozenset[int]:
    """Backends of ``application_name`` on this database.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT pid FROM pg_stat_activity
            WHERE application_name = %s AND datname = current_database() AND pid <> pg_backend_pid()
            """,
            (application_name,),
        ).fetchall()
        return frozenset(int(r[0]) for r in rows)


def terminate_backend(db_url: str, *, pid: int) -> tuple[bool, float]:
    """``pg_terminate_backend(pid)``; returns whether it was signalled and the
    PostgreSQL clock just before the call.

    Raises:
        psycopg.Error: connect or statement failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute(
            'SELECT EXTRACT(EPOCH FROM clock_timestamp()), pg_terminate_backend(%s)',
            (pid,),
        ).fetchone()
        if row is None:
            raise RuntimeError('pg_terminate_backend returned no row')
        return bool(row[1]), float(row[0])


def table_lock_waiters(db_url: str, *, table: str, application_names: Sequence[str]) -> int:
    """How many backends of ``application_names`` wait (not granted) for a lock on ``table``.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute(
            """
            SELECT COUNT(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
            WHERE l.locktype = 'relation' AND l.granted IS FALSE
              AND l.relation = to_regclass(%s) AND a.application_name = ANY(%s)
            """,
            (table, list(application_names)),
        ).fetchone()
        return 0 if row is None else int(row[0])


def statement_tries(db_url: str, *, statement_text: str, window_s: float) -> tuple[str, ...]:
    """The application names of the backends of this database whose last
    statement holds ``statement_text`` and started within ``window_s`` before
    the read (``pg_stat_activity.query`` and ``query_start``). An installer
    that waits for the install lock runs one ``pg_try_advisory_lock`` every
    poll interval and never queues in ``pg_locks``, so its tries are what a
    read can see.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT a.application_name FROM pg_stat_activity a
            WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
              AND position(%s IN a.query) > 0
              AND a.query_start >= clock_timestamp() - make_interval(secs => %s)
            ORDER BY a.application_name
            """,
            (statement_text, window_s),
        ).fetchall()
        return tuple(str(r[0]) for r in rows)


@dataclass(frozen=True, slots=True)
class BackendSample:
    """The application names of the backends that match a set of prefixes,
    read between two PostgreSQL clock reads on one connection."""

    read_from: float
    read_to: float
    application_names: tuple[str, ...]


def read_backends_with_prefixes(db_url: str, *, prefixes: Sequence[str]) -> BackendSample:
    """The backends of this database whose application name starts with one of
    ``prefixes`` (the reading session excluded).

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        read_from = _clock_on(conn)
        rows = conn.execute(
            """
            SELECT a.application_name FROM pg_stat_activity a
            WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
              AND EXISTS (SELECT 1 FROM unnest(%s::text[]) AS p(prefix)
                          WHERE starts_with(a.application_name, p.prefix))
            ORDER BY a.application_name
            """,
            (list(prefixes),),
        ).fetchall()
        read_to = _clock_on(conn)
        return BackendSample(
            read_from=read_from,
            read_to=read_to,
            application_names=tuple(str(r[0]) for r in rows),
        )


def pg_clock_epoch(db_url: str) -> float:
    """The PostgreSQL clock (``clock_timestamp()``), epoch seconds.

    Raises:
        psycopg.Error: connect or read failed.
    """
    with psycopg.connect(db_url, autocommit=True) as conn:
        row = conn.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())').fetchone()
        if row is None:
            raise RuntimeError('clock_timestamp() returned no row')
        return float(row[0])


# ---- The upgrade report ----


@dataclass(frozen=True, slots=True)
class UpgradeReport:
    """The report line of ``horsies upgrade``: its outcome name and its text."""

    outcome: str
    text: str


def parse_upgrade_report(output: str) -> UpgradeReport | None:
    """The last ``horsies upgrade: <OUTCOME>: <text>`` report line of
    ``output`` (the CLI prints it last on stdout or stderr); ``None`` when no
    line has the form. Pure."""
    found: UpgradeReport | None = None
    for line in output.splitlines():
        match = UPGRADE_REPORT_RE.match(line.strip())
        if match is not None:
            found = UpgradeReport(outcome=match.group('outcome'), text=match.group('text'))
    return found


def parse_upgrade_outcome(output: str) -> str | None:
    """The outcome name of the last report line of ``output``. Pure."""
    report = parse_upgrade_report(output)
    return None if report is None else report.outcome


def parse_worker_start_cause(output: str) -> str | None:
    """The cause of the last ``Worker start failed (<CAUSE>)`` line of
    ``output`` (the documented line of a refused worker start); ``None`` when
    no line has the form. Pure."""
    found: str | None = None
    for line in output.splitlines():
        match = WORKER_START_FAILED_RE.search(line)
        if match is not None:
            found = match.group('cause')
    return found


# ---- Processes of one build ----


@dataclass(slots=True)
class LineProcess:
    """A child process of the runner that runs one build."""

    label: str
    build: LineBuild
    process: asyncio.subprocess.Process
    stdout_path: Path
    stderr_path: Path
    started_epoch: float
    started_monotonic: float
    exited_epoch: float | None = None
    exited_monotonic: float | None = None
    _watch: asyncio.Task[None] | None = field(default=None, repr=False)

    @property
    def returncode(self) -> int | None:
        return self.process.returncode

    @property
    def running(self) -> bool:
        return self.process.returncode is None

    def runtime_s(self) -> float | None:
        """Seconds from spawn to exit (runner monotonic clock); ``None`` while it runs."""
        if self.exited_monotonic is None:
            return None
        return self.exited_monotonic - self.started_monotonic

    def output(self) -> str:
        """The stdout and stderr text written so far (diagnostics and the upgrade report)."""
        parts: list[str] = []
        for path in (self.stdout_path, self.stderr_path):
            if path.is_file():
                parts.append(path.read_text(encoding='utf-8', errors='replace'))
        return '\n'.join(parts)

    def output_tail(self) -> str:
        return self.output()[-OUTPUT_TAIL_CHARS:]

    async def wait_exit(self, *, timeout_s: float) -> int | None:
        """The exit code within ``timeout_s``, else ``None`` (still running)."""
        if self._watch is None:
            raise RuntimeError(f'{self.label}: process has no exit watch')
        try:
            await asyncio.wait_for(asyncio.shield(self._watch), timeout=timeout_s)
        except TimeoutError:
            return None
        return self.process.returncode

    def signal(self, signum: signal.Signals) -> bool:
        """Send ``signum`` when it runs; returns whether it was sent."""
        if self.process.returncode is not None:
            return False
        try:
            self.process.send_signal(signum)
        except ProcessLookupError:
            return False
        return True

    async def stop(self, *, timeout_s: float = PROCESS_STOP_TIMEOUT_S) -> int:
        """``SIGTERM``, then ``SIGKILL`` past ``timeout_s``; returns the exit code."""
        _ = self.signal(signal.SIGTERM)
        code = await self.wait_exit(timeout_s=timeout_s)
        if code is not None:
            return code
        _ = self.signal(signal.SIGKILL)
        killed = await self.wait_exit(timeout_s=PROCESS_KILL_WAIT_S)
        if killed is None:
            raise RuntimeError(f'{self.label}: did not exit after SIGKILL within {PROCESS_KILL_WAIT_S}s')
        return killed


async def _watch_exit(proc: LineProcess) -> None:
    await proc.process.wait()
    proc.exited_epoch = time.time()
    proc.exited_monotonic = time.monotonic()


def build_env(
    build: LineBuild,
    *,
    overrides: Mapping[str, str],
) -> dict[str, str]:
    """The environment of a child of ``build``: the runner's, with the venv of
    the build first on ``PATH`` and ``overrides`` applied. Pure (reads
    ``os.environ``)."""
    env = dict(os.environ)
    venv = build_venv(build)
    env['VIRTUAL_ENV'] = str(venv)
    path_rest = [p for p in env.get('PATH', '').split(':') if p and p != str(UNDER_TEST_VENV / 'bin')]
    env['PATH'] = ':'.join([str(venv / 'bin'), *path_rest])
    env.update(overrides)
    return env


async def spawn_line_process(
    *,
    label: str,
    build: LineBuild,
    argv: Sequence[str],
    env: Mapping[str, str],
    log_dir: Path,
) -> LineProcess:
    """Start ``argv`` (its first item a command of the build's venv ``bin``)
    with output to files under ``log_dir``.

    Raises:
        OSError: the process did not start.
    """
    if not build_present(build):
        raise RuntimeError(f'{label}: the image holds no venv of build {build.value!r}')
    command = build_venv(build) / 'bin' / argv[0]
    log_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = log_dir / f'{label}.out'
    stderr_path = log_dir / f'{label}.err'
    with stdout_path.open('wb') as out, stderr_path.open('wb') as err:
        process = await asyncio.create_subprocess_exec(
            str(command),
            *argv[1:],
            env=dict(env),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=out,
            stderr=err,
            cwd='/workspace',
        )
    proc = LineProcess(
        label=label,
        build=build,
        process=process,
        stdout_path=stdout_path,
        stderr_path=stderr_path,
        started_epoch=time.time(),
        started_monotonic=time.monotonic(),
    )
    proc._watch = asyncio.create_task(_watch_exit(proc))  # pyright: ignore[reportPrivateUsage]
    return proc


def worker_env(
    build: LineBuild,
    *,
    database: RowDatabase,
    application_name: str,
    profile_name: str,
) -> dict[str, str]:
    """The environment of a worker of ``build`` on ``database``: the main
    and the session URL each with its own application name. Pure."""
    return build_env(
        build,
        overrides={
            'FAULT_PROFILE': profile_name,
            'FAULT_DB_URL': database.url(application_name),
            'FAULT_SESSION_DB_URL': database.url(f'{application_name}_session'),
            'FAULT_DIRECT_DB_URL': database.url(f'{application_name}_direct'),
        },
    )


async def spawn_worker(
    *,
    label: str,
    build: LineBuild,
    database: RowDatabase,
    profile_name: str,
    worker_profile: str,
    log_dir: Path,
    app_locator: str = WORKER_APP_LOCATOR,
) -> LineProcess:
    """Start ``horsies worker`` of ``build`` on ``database``; its application
    names are ``label`` and ``<label>_session``.

    Raises:
        OSError: the process did not start.
    """
    return await spawn_line_process(
        label=label,
        build=build,
        argv=('horsies', 'worker', app_locator, '--profile', worker_profile),
        env=worker_env(build, database=database, application_name=label, profile_name=profile_name),
        log_dir=log_dir,
    )


async def spawn_upgrade(
    *,
    label: str,
    build: LineBuild,
    database: RowDatabase,
    profile_name: str,
    log_dir: Path,
) -> LineProcess:
    """Start ``horsies upgrade`` of ``build`` on ``database`` (application name ``label``).

    Raises:
        OSError: the process did not start.
    """
    return await spawn_line_process(
        label=label,
        build=build,
        argv=('horsies', 'upgrade', WORKER_APP_LOCATOR),
        env=worker_env(build, database=database, application_name=label, profile_name=profile_name),
        log_dir=log_dir,
    )


# ---- The verifier of a row, run by the build of the database's line ----


@dataclass(frozen=True, slots=True)
class VerifyRequest:
    """What the verifier reads: the task ids of the row and the task name to list."""

    db_url: str
    profile_name: str
    task_ids: tuple[str, ...]
    task_name: str
    wait_terminal_s: float

    def to_json(self) -> str:
        return json.dumps(
            {
                'db_url': self.db_url,
                'profile_name': self.profile_name,
                'task_ids': list(self.task_ids),
                'task_name': self.task_name,
                'wait_terminal_s': self.wait_terminal_s,
            },
        )

    @staticmethod
    def from_json(text: str) -> VerifyRequest:
        raw = json.loads(text)
        return VerifyRequest(
            db_url=str(raw['db_url']),
            profile_name=str(raw['profile_name']),
            task_ids=tuple(str(t) for t in raw['task_ids']),
            task_name=str(raw['task_name']),
            wait_terminal_s=float(raw['wait_terminal_s']),
        )


@dataclass(frozen=True, slots=True)
class VerifiedTask:
    """One task as the public monitoring read gives it: ``claimed_at`` is the
    claim of its last attempt (``AttemptPhasesCapturedInfo.claimed_at``),
    ``worker_id`` the claiming worker (``TaskSummary.worker_id``); PostgreSQL
    clock times."""

    task_id: str
    found: bool
    status: str | None
    error_code: str | None
    attempts: int
    first_started_at: float | None
    terminal_at: float | None
    result_value: str | None
    claimed_at: float | None
    worker_id: str | None


@dataclass(frozen=True, slots=True)
class VerifyReport:
    """The verifier's answer: the shared invariants (1-4, 6) and each task."""

    invariant_violations: tuple[str, ...]
    tasks: tuple[VerifiedTask, ...]
    listed_task_ids: tuple[str, ...]
    error: str | None

    def to_json(self) -> str:
        return json.dumps(
            {
                'invariant_violations': list(self.invariant_violations),
                'tasks': [
                    {
                        'task_id': t.task_id,
                        'found': t.found,
                        'status': t.status,
                        'error_code': t.error_code,
                        'attempts': t.attempts,
                        'first_started_at': t.first_started_at,
                        'terminal_at': t.terminal_at,
                        'result_value': t.result_value,
                        'claimed_at': t.claimed_at,
                        'worker_id': t.worker_id,
                    }
                    for t in self.tasks
                ],
                'listed_task_ids': list(self.listed_task_ids),
                'error': self.error,
            },
        )

    @staticmethod
    def from_json(text: str) -> VerifyReport:
        raw = json.loads(text)
        return VerifyReport(
            invariant_violations=tuple(str(v) for v in raw['invariant_violations']),
            tasks=tuple(
                VerifiedTask(
                    task_id=str(t['task_id']),
                    found=bool(t['found']),
                    status=None if t['status'] is None else str(t['status']),
                    error_code=None if t['error_code'] is None else str(t['error_code']),
                    attempts=int(t['attempts']),
                    first_started_at=None if t['first_started_at'] is None else float(t['first_started_at']),
                    terminal_at=None if t['terminal_at'] is None else float(t['terminal_at']),
                    result_value=None if t['result_value'] is None else str(t['result_value']),
                    claimed_at=None if t['claimed_at'] is None else float(t['claimed_at']),
                    worker_id=None if t['worker_id'] is None else str(t['worker_id']),
                )
                for t in raw['tasks']
            ),
            listed_task_ids=tuple(str(t) for t in raw['listed_task_ids']),
            error=None if raw['error'] is None else str(raw['error']),
        )


VERIFY_TIMEOUT_MARGIN_S: Final = 120.0


class VerifierDefect(Exception):
    """The verifier's own logic failed (exit ``VERIFIER_DEFECT_EXIT_CODE``): a
    defect of the harness. Not an operational error, so no row turns it into a
    verdict; it fails the test loud."""


async def run_verifier(
    *,
    build: LineBuild,
    request: VerifyRequest,
    log_dir: Path,
    label: str,
) -> VerifyReport:
    """Run the verifier with ``build`` (the build of the database's line) and
    return its report.

    Raises:
        RuntimeError: the verifier did not end, or ended with no report.
        VerifierDefect: the verifier's own logic failed.
    """
    log_dir.mkdir(parents=True, exist_ok=True)
    request_path = log_dir / f'{label}.request.json'
    report_path = log_dir / f'{label}.report.json'
    request_path.write_text(request.to_json(), encoding='utf-8')
    if report_path.exists():
        report_path.unlink()
    proc = await spawn_line_process(
        label=label,
        build=build,
        argv=('python', '-m', VERIFIER_MODULE, str(request_path), str(report_path)),
        env=build_env(build, overrides={'FAULT_PROFILE': request.profile_name}),
        log_dir=log_dir,
    )
    code = await proc.wait_exit(timeout_s=request.wait_terminal_s + VERIFY_TIMEOUT_MARGIN_S)
    if code is None:
        await proc.stop()
        raise RuntimeError(f'{label}: verifier did not end: {proc.output_tail()}')
    if code == VERIFIER_DEFECT_EXIT_CODE:
        raise VerifierDefect(f'{label}: the verifier failed in its own logic: {proc.output_tail()}')
    if not report_path.is_file():
        raise RuntimeError(f'{label}: verifier exited {code} with no report: {proc.output_tail()}')
    return VerifyReport.from_json(report_path.read_text(encoding='utf-8'))
