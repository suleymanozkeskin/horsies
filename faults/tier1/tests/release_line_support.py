"""Shared machinery of the release-line rows (L14, L29-L35): the identity of
each build, the run of one row on a database of its own, the older-line
producer, the install lock hold and the timeline of the stored line.

Not a test module: ``test_l14_l29_l35_release_line.py`` drives it.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final, assert_never

import psycopg

from horsies import (
    AppDatabase,
    Horsies,
    Ok,
    Succeeded,
    TaskSendReleaseLineAdvanced,
    is_ok,
)

from faults.tier1.app.config import ProfileTiming, build_app_config
from faults.tier1.app.release_line_app import (
    ReleaseLineTasks,
    expected_work_result,
    register_release_line_tasks,
)
from faults.tier1.harness.db import ensure_external_tables
from faults.tier1.harness.invariants import (
    ExitExpectation,
    InvariantReport,
    WorkerExitObservation,
    check_worker_exits,
)
from faults.tier1.harness.release_line import (
    LineBuild,
    LineProcess,
    LineRead,
    LineRowAbsent,
    LineTableAbsent,
    RowDatabase,
    StoredLine,
    VerifiedTask,
    VerifyReport,
    VerifyRequest,
    WORKER_APP_LOCATOR,
    build_present,
    create_row_database,
    drop_row_database,
    parse_upgrade_outcome,
    read_line,
    read_liveness,
    read_migration_versions,
    read_table_constraint_names,
    row_database_exists,
    row_database_name,
    run_verifier,
    spawn_upgrade,
    spawn_worker,
)
from faults.tier1.harness.release_line_verdicts import (
    SendOutcome,
    SendRecord,
    TaskEnd,
)
from faults.tier1.tests.conftest import FaultEnv

# Mirrors core/src/broker/migrations.rs (INSTALL_LOCK_NAME, INSTALL_LOCK_WAIT) and
# core/src/broker/release_line/boot.rs (ADVANCE_ABANDONMENT_GRACE); pinned in
# faults/tier1/tests_unit/test_release_line_rows.py.
INSTALL_LOCK_NAME: Final = 'horsies:schema:v1'
INSTALL_LOCK_WAIT_S: Final = 300.0
ADVANCE_ABANDONMENT_GRACE_S: Final = 600.0
FAULT_EXCLUSIVE_CONSTRAINT: Final = 'horsies_fault_harness_exclusive'
FAULT_ONLINE_CONSTRAINT: Final = 'horsies_fault_harness_online'
TASKS_TABLE: Final = 'horsies_tasks'

# Harness bounds of the release-line rows.
WORKER_PROFILE: Final = 'fault-reaper'
LOAD_HOLD_MS: Final = 300
SEND_INTERVAL_S: Final = 0.2
MAX_SENDS: Final = 2_000
MONITOR_POLL_S: Final = 0.1
LOCK_HELD_TIMEOUT_S: Final = 60.0
# Interpreter start, app import and process end of one CLI process: the part of a refused
# start that is not one connect and one statement.
PROCESS_START_ALLOWANCE_S: Final = 20.0
INSTALL_HOLD_MARGIN_S: Final = 60.0
# The default pool_timeout_seconds (core/src/core/config/broker.rs): the caller work bound P
# of every process of the rows (the harness sets no pool timeout for them).
CALLER_WORK_BOUND_S: Final = 30.0
TASK_WAIT_SLICE_MS: Final = 5_000
CLOCK_READ_TOLERANCE_S: Final = 0.05


def install_lock_key() -> int:
    """The session advisory lock key of every installer: the first 8 bytes of
    SHA-256 of ``INSTALL_LOCK_NAME``, big-endian, signed (the core's
    ``install_lock_key``). Pure."""
    digest = hashlib.sha256(INSTALL_LOCK_NAME.encode('utf-8')).digest()
    return int.from_bytes(digest[:8], 'big', signed=True)


def refusal_bound_s(timing: ProfileTiming, *, caller_work_bound_s: float) -> float:
    """The bound of a start refused at once: the process allowance, one connect
    and one statement within the caller work bound. Pure."""
    return PROCESS_START_ALLOWANCE_S + timing.effective_connect_timeout_s + caller_work_bound_s


# ---- The identity of each build ----


@dataclass(frozen=True, slots=True)
class BuildIdentity:
    """What a build installs on an empty database: its line, its chain and the
    constraints of ``horsies_tasks``."""

    line: int
    migrations: tuple[int, ...]
    task_constraints: frozenset[str]


def identity_mismatch(
    build: LineBuild,
    *,
    under_test: BuildIdentity,
    found: BuildIdentity,
) -> str | None:
    """Why ``found`` is not the identity that ``build`` must have next to the
    build under test, or ``None``. Pure."""
    next_version = (under_test.migrations[-1] + 1) if under_test.migrations else None
    match build:
        case LineBuild.UNDER_TEST | LineBuild.BEFORE_LINE_0_8_2:
            return None
        case LineBuild.NEXT_LINE:
            if found.line != under_test.line + 1:
                return f'line {found.line}, expected {under_test.line + 1}'
            if found.migrations != under_test.migrations:
                return 'chain differs from the build under test'
            return None
        case LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION:
            if found.line != under_test.line + 1:
                return f'line {found.line}, expected {under_test.line + 1}'
            if found.migrations != (*under_test.migrations, next_version):
                return f'chain does not end with the one appended migration {next_version}'
            if FAULT_EXCLUSIVE_CONSTRAINT not in found.task_constraints:
                return f'no {FAULT_EXCLUSIVE_CONSTRAINT} on {TASKS_TABLE}'
            return None
        case LineBuild.SAME_LINE_ONLINE_MIGRATION:
            if found.line != under_test.line:
                return f'line {found.line}, expected {under_test.line}'
            if found.migrations != (*under_test.migrations, next_version):
                return f'chain does not end with the one appended migration {next_version}'
            if FAULT_ONLINE_CONSTRAINT not in found.task_constraints:
                return f'no {FAULT_ONLINE_CONSTRAINT} on {TASKS_TABLE}'
            return None
        case _ as unreachable:
            assert_never(unreachable)


_IDENTITIES: dict[LineBuild, BuildIdentity] = {}
IDENTITY_UPGRADE_TIMEOUT_S: Final = 120.0


async def probe_build_identity(env: FaultEnv, build: LineBuild) -> BuildIdentity:
    """Install ``build`` with ``horsies upgrade`` on an empty scratch database
    and read its line, chain and task-table constraints (cached per session).

    Raises:
        RuntimeError: the command did not settle a first line.
        psycopg.Error, OSError: an operational failure.
    """
    cached = _IDENTITIES.get(build)
    if cached is not None:
        return cached
    name = row_database_name(f'id_{build.value}', f'{int(time.time())}')
    database = create_row_database(env.direct_db_url, name=name)
    try:
        proc = await spawn_upgrade(
            label=f'rl_identity_{build.name.lower()}',
            build=build,
            database=database,
            profile_name=env.timing.name,
            log_dir=env.reporter.logs_dir / 'release_line_identity',
        )
        code = await proc.wait_exit(timeout_s=IDENTITY_UPGRADE_TIMEOUT_S)
        if code != 0:
            raise RuntimeError(f'{build.value}: horsies upgrade on an empty database ended {code}: {proc.output_tail()}')
        read = read_line(database.url('fault_rl_identity'))
        match read:
            case StoredLine(state='SETTLED', settled_line=line):
                pass
            case StoredLine() | LineTableAbsent() | LineRowAbsent():
                raise RuntimeError(f'{build.value}: no settled line after the first install: {read}')
        identity = BuildIdentity(
            line=line,
            migrations=read_migration_versions(database.url('fault_rl_identity')),
            task_constraints=read_table_constraint_names(database.url('fault_rl_identity'), table=TASKS_TABLE),
        )
    finally:
        drop_row_database(database)
    _IDENTITIES[build] = identity
    return identity


class BuildMissing(RuntimeError):
    """The image holds no venv of a build that a row needs (NOT_EXERCISED)."""


async def require_builds(env: FaultEnv, builds: Sequence[LineBuild]) -> dict[LineBuild, BuildIdentity]:
    """The identity of the build under test and of each of ``builds``, each
    checked against its rule.

    Raises:
        BuildMissing: a venv is missing.
        RuntimeError: an identity does not match its rule, or a probe failed.
    """
    for build in (LineBuild.UNDER_TEST, *builds):
        if not build_present(build):
            raise BuildMissing(f'the harness image holds no venv of build {build.value!r}')
    under_test = await probe_build_identity(env, LineBuild.UNDER_TEST)
    found: dict[LineBuild, BuildIdentity] = {LineBuild.UNDER_TEST: under_test}
    for build in builds:
        if build is LineBuild.BEFORE_LINE_0_8_2:
            continue
        identity = await probe_build_identity(env, build)
        mismatch = identity_mismatch(build, under_test=under_test, found=identity)
        if mismatch is not None:
            raise RuntimeError(f'build {build.value}: {mismatch}')
        found[build] = identity
    return found


# ---- One row run ----


@dataclass(slots=True)
class RowRun:
    """The database, processes and apps of one row run, with their cleanup."""

    env: FaultEnv
    tag: str
    database: RowDatabase
    log_dir: Path
    processes: list[LineProcess] = field(default_factory=list[LineProcess])
    apps: list[Horsies] = field(default_factory=list[Horsies])
    exits: list[WorkerExitObservation] = field(default_factory=list[WorkerExitObservation])
    lock_holds: list[psycopg.Connection[Any]] = field(default_factory=list[psycopg.Connection[Any]])

    def url(self, application_name: str) -> str:
        return self.database.url(application_name)

    @property
    def observer_url(self) -> str:
        return self.database.url(f'{self.tag}_observer')

    async def start_worker(
        self,
        label: str,
        build: LineBuild,
        *,
        app_locator: str = WORKER_APP_LOCATOR,
        worker_profile: str = WORKER_PROFILE,
    ) -> LineProcess:
        proc = await spawn_worker(
            label=label,
            build=build,
            database=self.database,
            profile_name=self.env.timing.name,
            worker_profile=worker_profile,
            log_dir=self.log_dir,
            app_locator=app_locator,
        )
        self.processes.append(proc)
        return proc

    async def start_upgrade(self, label: str, build: LineBuild) -> LineProcess:
        proc = await spawn_upgrade(
            label=label,
            build=build,
            database=self.database,
            profile_name=self.env.timing.name,
            log_dir=self.log_dir,
        )
        self.processes.append(proc)
        return proc

    def record_exit(self, proc: LineProcess, expectation: ExitExpectation) -> None:
        if proc.returncode is not None:
            self.exits.append(
                WorkerExitObservation(service=proc.label, exit_code=proc.returncode, expectation=expectation),
            )

    async def producer(
        self,
        *,
        app_databases: dict[str, AppDatabase] | None = None,
    ) -> tuple[Horsies, ReleaseLineTasks]:
        """An app of the build under test on the row database, its schema installed."""
        url = self.url(f'{self.tag}_producer')
        app = Horsies(
            build_app_config(
                db_url=url,
                session_db_url=url,
                pool_size=4,
                max_overflow=4,
                app_databases=app_databases,
            ),
        )
        self.apps.append(app)
        tasks = register_release_line_tasks(app)
        install = await app.install_schema_async()
        if not is_ok(install):
            raise RuntimeError(f'{self.tag}: producer install_schema_async refused: {install.err_value!r}')
        return app, tasks

    def hold_install_lock(self) -> float:
        """Take the install lock on a session of the harness; returns the
        PostgreSQL clock at the take.

        Raises:
            RuntimeError: another session holds it.
        """
        conn = psycopg.connect(self.url(f'{self.tag}_install_hold'), autocommit=True)
        row = conn.execute(
            'SELECT pg_try_advisory_lock(%s), EXTRACT(EPOCH FROM clock_timestamp())',
            (install_lock_key(),),
        ).fetchone()
        if row is None or not bool(row[0]):
            conn.close()
            raise RuntimeError(f'{self.tag}: the install lock is held by another session')
        self.lock_holds.append(conn)
        return float(row[1])

    def release_install_lock(self) -> None:
        while self.lock_holds:
            conn = self.lock_holds.pop()
            try:
                conn.execute('SELECT pg_advisory_unlock_all()')
            finally:
                conn.close()

    async def cleanup(self) -> list[str]:
        """Stop every process, close apps and holds, drop the database; the
        errors are reported beside the verdict."""
        errors: list[str] = []
        try:
            self.release_install_lock()
        except psycopg.Error as exc:
            errors.append(f'install lock release: {exc}')
        for proc in self.processes:
            if proc.running:
                try:
                    _ = await proc.stop()
                except (RuntimeError, OSError) as exc:
                    errors.append(f'{proc.label} stop: {exc}')
        for app in self.apps:
            try:
                await app.get_broker().close_async()
            except Exception as exc:  # cleanup of a closed or failed broker: reported, not raised
                errors.append(f'producer close: {type(exc).__name__}: {exc}')
        try:
            drop_row_database(self.database)
            if row_database_exists(self.database.server_url, name=self.database.name):
                errors.append(f'database {self.database.name} still exists after the drop')
        except psycopg.Error as exc:
            errors.append(f'drop database {self.database.name}: {exc}')
        return errors


async def open_row(env: FaultEnv, tag: str) -> RowRun:
    """A row run on a new empty database with the harness tables.

    Raises:
        psycopg.Error: the server refused a statement.
    """
    run_id = env.new_run_id(tag)
    database = create_row_database(env.direct_db_url, name=row_database_name(tag, run_id[-10:]))
    ensure_external_tables(database.url(f'{tag}_setup'))
    return RowRun(env=env, tag=tag, database=database, log_dir=env.reporter.logs_dir / tag)


# ---- Waits on public data ----


async def wait_lock_held(
    run: RowRun,
    proc: LineProcess,
    *,
    timeout_s: float = LOCK_HELD_TIMEOUT_S,
    session_name: str | None = None,
) -> bool:
    """Whether the worker ``proc`` holds its liveness lock (its session holds
    the lock of a liveness row) within ``timeout_s``; ``False`` when it exits.
    The session is ``<label>_session`` unless ``session_name`` names another
    (the 0.8.2 app holds its lock on its main URL)."""
    session_name = f'{proc.label}_session' if session_name is None else session_name
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not proc.running:
            return False
        rows = await asyncio.to_thread(read_liveness, run.observer_url)
        if any(row.holder_application_name == session_name for row in rows):
            return True
        await asyncio.sleep(MONITOR_POLL_S)
    return False


def lock_held_by(run: RowRun, label: str) -> bool:
    """Whether the worker ``label`` holds a liveness lock now."""
    session_name = f'{label}_session'
    return any(row.holder_application_name == session_name for row in read_liveness(run.observer_url))


def liveness_rows_of(run: RowRun, *, release_line: int) -> tuple[str, ...]:
    """The worker ids of the liveness rows recorded at ``release_line``."""
    return tuple(row.worker_id for row in read_liveness(run.observer_url) if row.release_line == release_line)


async def wait_task_succeeded(handle: Any, *, timeout_s: float) -> bool:
    """Whether the task of ``handle`` succeeded within ``timeout_s`` (public handle read)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        read = await handle.get_async(wait_ms=TASK_WAIT_SLICE_MS)
        match read:
            case Ok(ok_value=Succeeded()):
                return True
            case Ok():
                return False
            case _:
                await asyncio.sleep(MONITOR_POLL_S)
    return False


# ---- The older-line producer ----


async def send_work(tasks: ReleaseLineTasks, *, label: str, hold_ms: int) -> SendRecord:
    """One plain send, classified by its public result."""
    started = time.time()
    sent = await tasks.work.send_async(label=label, hold_ms=hold_ms)
    ended = time.time()
    if is_ok(sent):
        return SendRecord(
            label=label,
            task_id=str(sent.ok_value.task_id),
            outcome=SendOutcome.APPLIED,
            code=None,
            started_at=started,
            ended_at=ended,
        )
    err = sent.err_value
    match err:
        case TaskSendReleaseLineAdvanced(task_id=task_id):
            return SendRecord(
                label=label,
                task_id=str(task_id),
                outcome=SendOutcome.REFUSED_ADVANCED,
                code=err.code.value,
                started_at=started,
                ended_at=ended,
            )
        case _:
            task_id_value = getattr(err, 'task_id', None)
            return SendRecord(
                label=label,
                task_id=None if task_id_value is None else str(task_id_value),
                outcome=SendOutcome.REFUSED_OTHER,
                code=type(err).__name__,
                started_at=started,
                ended_at=ended,
            )


@dataclass(slots=True)
class ProducerLoop:
    """Sends one task every ``SEND_INTERVAL_S`` until stopped (at most ``MAX_SENDS``)."""

    tasks: ReleaseLineTasks
    tag: str
    sends: list[SendRecord] = field(default_factory=list[SendRecord])
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None
    error: str | None = None

    def start(self) -> None:
        self.task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        for index in range(MAX_SENDS):
            if self.stop_event.is_set():
                return
            try:
                record = await send_work(self.tasks, label=f'{self.tag}-{index:05d}', hold_ms=LOAD_HOLD_MS)
            except Exception as exc:  # an operational error of the producer: kept as the loop's error
                self.error = f'{type(exc).__name__}: {exc}'
                return
            self.sends.append(record)
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=SEND_INTERVAL_S)
            except TimeoutError:
                pass

    async def stop(self) -> None:
        self.stop_event.set()
        if self.task is not None:
            await self.task

    def count(self, outcome: SendOutcome) -> int:
        return sum(1 for send in self.sends if send.outcome is outcome)


# ---- The timeline of the stored line ----


@dataclass(slots=True)
class LineTimeline:
    """The stages of the stored line as the polls saw them (PostgreSQL clock)."""

    requested_at: float | None = None
    requested_observed_at: float | None = None
    last_requested_observed_at: float | None = None
    migrating_at: float | None = None
    migrating_observed_at: float | None = None
    settled_observed_at: float | None = None
    settled_line: int | None = None
    holder_free_seen_at: float | None = None
    last: LineRead | None = None

    @property
    def drain_end_at(self) -> float | None:
        """The write of ``MIGRATING`` when a read found it, else the last read
        that still found the request (``MIGRATING`` was written no earlier)."""
        if self.migrating_at is not None:
            return self.migrating_at
        return self.last_requested_observed_at

    @property
    def post_drain_observed_at(self) -> float | None:
        """The first read of ``MIGRATING`` or, when no read found it, of the new
        settled line (``MIGRATING`` committed no later)."""
        if self.migrating_observed_at is not None:
            return self.migrating_observed_at
        return self.settled_observed_at

    def observe(self, read: LineRead, *, older_line: int) -> None:
        self.last = read
        match read:
            case StoredLine(state='ADVANCE_REQUESTED', requested_at=requested_at):
                if self.requested_observed_at is None:
                    self.requested_observed_at = read.read_at
                    self.requested_at = requested_at
                self.last_requested_observed_at = read.read_at
                if read.holder_free_seen_at is not None:
                    self.holder_free_seen_at = read.holder_free_seen_at
            case StoredLine(state='MIGRATING', requested_at=requested_at, migrating_at=migrating_at):
                if self.requested_at is None:
                    self.requested_at = requested_at
                if self.migrating_observed_at is None:
                    self.migrating_observed_at = read.read_at
                    self.migrating_at = migrating_at
            case StoredLine(state='SETTLED', settled_line=line):
                if line != older_line and self.settled_observed_at is None:
                    self.settled_observed_at = read.read_at
                    self.settled_line = line
            case StoredLine() | LineTableAbsent() | LineRowAbsent():
                pass


def stored_state(read: LineRead | None) -> tuple[str, int | None, int | None]:
    """``(state, settled_line, target_line)`` of a read; absent table or row as names. Pure."""
    match read:
        case StoredLine(state=state, settled_line=line, target_line=target):
            return state, line, target
        case LineTableAbsent():
            return 'NO_TABLE', None, None
        case LineRowAbsent():
            return 'NO_ROW', None, None
        case None:
            return 'NOT_READ', None, None


# ---- Verification after the row ----


async def verify_row(
    run: RowRun,
    *,
    build: LineBuild,
    task_ids: Sequence[str],
    wait_terminal_s: float,
) -> VerifyReport:
    """Run the verifier with ``build`` (the build of the database's line)."""
    return await run_verifier(
        build=build,
        request=VerifyRequest(
            db_url=run.url(f'{run.tag}_verifier'),
            profile_name=run.env.timing.name,
            task_ids=tuple(task_ids),
            task_name='fault_rl_work',
            wait_terminal_s=wait_terminal_s,
        ),
        log_dir=run.log_dir,
        label=f'{run.tag}_verifier',
    )


def task_ends(report: VerifyReport, labels: dict[str, str]) -> tuple[TaskEnd, ...]:
    """Each verified task with the value its label must return. Pure."""
    by_id: dict[str, VerifiedTask] = {task.task_id: task for task in report.tasks}
    ends: list[TaskEnd] = []
    for task_id, label in labels.items():
        verified = by_id.get(task_id)
        if verified is None:
            ends.append(
                TaskEnd(
                    task_id=task_id,
                    found=False,
                    status=None,
                    error_code=None,
                    attempts=0,
                    first_started_at=None,
                    result_value=None,
                    expected_value=expected_work_result(label),
                ),
            )
            continue
        ends.append(
            TaskEnd(
                task_id=task_id,
                found=verified.found,
                status=verified.status,
                error_code=verified.error_code,
                attempts=verified.attempts,
                first_started_at=verified.first_started_at,
                result_value=verified.result_value,
                expected_value=expected_work_result(label),
            ),
        )
    return tuple(ends)


def invariant_report(report: VerifyReport | None, exits: Sequence[WorkerExitObservation]) -> InvariantReport:
    """Shared invariants 1-4 and 6 from the verifier, and 5 (exit codes) here."""
    inv = InvariantReport()
    if report is not None:
        inv.violations.extend(report.invariant_violations)
        inv.checked_task_count = len(report.tasks)
    inv.violations.extend(check_worker_exits(exits))
    inv.checked_worker_exit_count = len(exits)
    return inv


def upgrade_outcome(proc: LineProcess) -> str | None:
    """The outcome name of the command's report line."""
    return parse_upgrade_outcome(proc.output())


def worker_log_count(procs: Sequence[LineProcess], text: str) -> int:
    """How many output lines of ``procs`` hold ``text`` (a diagnostic metric only)."""
    return sum(proc.output().count(text) for proc in procs)
