"""Tier 2 fault row: partition and retention boundaries across compressed days.

The row runs the engine on ``pg-faketime`` with daily and two-day retention
classes. It steps the database clock across UTC leaf boundaries and checks:

- two interval schedules fire across the boundary with unique deterministic
  fire IDs and no lost or doubled slot;
- a due fire in a leaf whose range is not open is deferred, then fires once
  after coverage opens the range;
- a range with an open graph run and its open child attempt is not closed or
  dropped while the run stays open, while a range with only ended work closes;
- a step of the clock past the retention of that closed range drops nothing:
  retention counts only time that a worker saw go by. Then the clock goes on in
  steps that a worker sees, and the range drops after its retention period;
- the held run completes once after the gate opens, with workers alive.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final
from uuid import UUID

import psycopg
import pytest

from faults.tier1.harness.db import (
    ensure_external_tables,
    set_current_database_idle_timeout,
    wait_postgres,
)
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.report import RowRecord
from faults.tier2.app import partition_instance
from faults.tier2.harness.faketime import (
    FAKETIME_RC_FILENAME,
    LEAVES_AHEAD,
    REINIT_FAKETIME_MARKER,
    ScheduleSlotRow,
    fetch_pg_clock_epoch,
    fetch_pg_postmaster_start_time,
    fetch_schedule_slot_rows,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    PartitionDaysBounds,
    PartitionDaysObservation,
    decide_partition_days_verdict,
)
from faults.tier2.tests.conftest import (
    CLEANUP_OPERATIONAL_ERRORS,
    POSTGRES_READY_TIMEOUT_S,
    PRIMARY_UPSTREAM,
    Tier2FaultEnv,
    _write_atomic_marker,
)

FAKETIME_UPSTREAM: Final = 'pg-faketime:5432'
CLIENT_PROXIES: Final[tuple[str, ...]] = (
    'worker-pg',
    'worker-session-pg',
    'reaper-pg',
    'reaper-session-pg',
    'producer-pg',
)
DEFAULT_FAKETIME_DIRECT_DB_URL: Final = (
    'postgresql://perennial:perennial@pg-faketime:5432/perennial_faults'
    '?application_name=fault_faketime_admin'
)
PARTITION_SERVICES: Final[tuple[str, ...]] = (
    'worker-partition',
    'reaper-partition',
    'scheduler-partition',
)
STOPPED_SHARED_SERVICES: Final[tuple[str, ...]] = (
    'scheduler-l19',
    'worker',
    'reaper',
    'worker-l12',
    'worker-l41',
    'pgbouncer-l41',
)
SCHEDULE_NAMES: Final[tuple[str, ...]] = (
    partition_instance.PARTITION_SCHEDULE_LATEST_NAME,
    partition_instance.PARTITION_SCHEDULE_CATCH_UP_NAME,
)
SCHEDULE_TASKS: Final[dict[str, str]] = {
    partition_instance.PARTITION_SCHEDULE_LATEST_NAME: partition_instance.PARTITION_SCHEDULE_LATEST_TASK,
    partition_instance.PARTITION_SCHEDULE_CATCH_UP_NAME: partition_instance.PARTITION_SCHEDULE_CATCH_UP_TASK,
}
ALIGNED_DAYS_PERIOD: Final = 6
START_LEAD_S: Final = 240
PRE_BOUNDARY_LEAD_S: Final = 24
CLOSE_SKEW_S: Final = 300
POLL_S: Final = 0.2
POLL_FAST_S: Final = 0.05
READY_TIMEOUT_S: Final = 60.0
SCHEDULE_WAIT_S: Final = 45.0
MAINTENANCE_WAIT_S: Final = 90.0
DRAIN_WAIT_S: Final = 60.0
EXTRA_SLOTS_WAIT_S: Final = 30.0
CLOCK_SETTLE_S: Final = 5.0
WORKFLOW_TIMEOUT_S: Final = 60.0
TASK_TIMEOUT_S: Final = 45.0
FAST_SCHEDULE_INTERVAL_S: Final = 10
# A step that retention counts: below RETENTION_CLOCK_TRUSTED_SECS (core/model/src/core/defaults.rs, 3600 s) by more than the
# time between two passes of the workers (at most 30 s on default-bounds), because that time counts into the same gap.
COUNTED_STEP_S: Final = 3_400
# The passes of the workers that could drop the range by mistake after the long step.
PASSES_AFTER_LONG_STEP: Final = 3
# core/model/src/core/defaults.rs:434 LOCK_NS_PARTITION_DDL, the namespace of the
# partition DDL advisory lock that coverage tries before creating one leaf.
PARTITION_DDL_LOCK_NS: Final = 1_213_354_833
TASK_FACT_TABLE: Final = 'perennial_task_runs'

_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    OSError,
    TimeoutError,
    RuntimeError,
    json.JSONDecodeError,
)


def _skewed_client_env(shared_dir: Path) -> dict[str, str]:
    env = dict(os.environ)
    env.update(
        {
            'LD_PRELOAD': '/usr/local/lib/libfaketime.so.1',
            'FAKETIME_TIMESTAMP_FILE': str(shared_dir / FAKETIME_RC_FILENAME),
            'FAKETIME_DONT_FAKE_MONOTONIC': '1',
            'FAKETIME_NO_CACHE': '1',
            'FAKETIME_DISABLE_SHM': '1',
        },
    )
    return env


async def _client_call(shared_dir: Path, *args: str, timeout_s: float = 90.0) -> dict[str, Any]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        '-m',
        'faults.tier2.app.partition_client',
        *args,
        env=_skewed_client_env(shared_dir),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        raise RuntimeError(f'partition_client {args[0]} timed out after {timeout_s}s')
    text_out = out.decode('utf-8', 'replace')
    text_err = err.decode('utf-8', 'replace')
    lines = [line for line in text_out.splitlines() if line.strip()]
    if proc.returncode != 0 or not lines:
        raise RuntimeError(
            f'partition_client {args[0]} failed rc={proc.returncode} '
            f'out={text_out[-300:]!r} err={text_err[-300:]!r}',
        )
    return json.loads(lines[-1])


def _worker_row_alive(db_url: str, *, hostname: str, since_utc: datetime) -> bool:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            try:
                cur.execute(
                    'SELECT COUNT(*)::int FROM perennial.perennial_workers '
                    'WHERE hostname = %s AND booted_at >= %s AND dead_at IS NULL AND stopped_at IS NULL',
                    (hostname, since_utc),
                )
            except psycopg.errors.UndefinedTable:
                # The first worker connects before it has installed the schema: no row yet, and the caller reads again.
                return False
            row = cur.fetchone()
    return bool(row is not None and int(row[0]) >= 1)


async def _start_partition_service(
    tier2_env: Tier2FaultEnv,
    *,
    service: str,
    application_name: str,
    session_application_name: str,
    db_url: str,
    timeout_s: float = READY_TIMEOUT_S,
) -> None:
    tier2_env.stop_service_recorded(
        service,
        running_expectation=ExitExpectation.CLEAN_STOP,
        spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    )
    since_epoch = time.time() - 2.0
    since_utc = datetime.now(timezone.utc) - timedelta(seconds=2)
    await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, service)
    tier2_env.started_services.add(service)
    state = await asyncio.to_thread(tier2_env.docker.inspect, service)
    await asyncio.to_thread(
        tier2_env.wait_service_connected,
        service,
        application_name=application_name,
        since_epoch=since_epoch,
        timeout_s=timeout_s,
    )
    await asyncio.to_thread(
        tier2_env.wait_service_connected,
        service,
        application_name=session_application_name,
        since_epoch=since_epoch,
        timeout_s=timeout_s,
    )
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if await asyncio.to_thread(_worker_row_alive, db_url, hostname=state.hostname, since_utc=since_utc):
            return
        await asyncio.sleep(POLL_S)
    raise TimeoutError(f'{service} did not register a live worker row within {timeout_s}s')


@dataclass(frozen=True, slots=True)
class RangeRow:
    range_id: int
    retention_class_id: int
    family: int
    period_days: int
    leaf_days: int
    state: int
    lower_date: date
    upper_date: date
    closed_at: datetime | None
    dropped_at: datetime | None


@dataclass(frozen=True, slots=True)
class ScheduleStateRow:
    next_fire_at: datetime
    fire_deferred: bool
    fire_count: int
    last_fire_at: datetime | None
    last_fire_subject_id: str | None


@dataclass(frozen=True, slots=True)
class BoundaryAudit:
    pre_slots: int
    post_slots: int
    duplicate_ids: int
    duplicate_slots: int
    mismatched_ids: int
    missing_boundary_slots: int


def _uuid_ms_date(value: str) -> date:
    raw = UUID(value)
    millis = int(raw.hex[:12], 16)
    return datetime.fromtimestamp(millis / 1000.0, tz=timezone.utc).date()


def _choose_boundary_date(now_epoch: float) -> date:
    """The next UTC date whose epoch day index is a multiple of six."""
    candidate = datetime.fromtimestamp(now_epoch, tz=timezone.utc).date() + timedelta(days=1)
    epoch = date(1970, 1, 1)
    while (candidate - epoch).days % ALIGNED_DAYS_PERIOD != 0:
        candidate += timedelta(days=1)
    return candidate


def _epoch_of(day: date, hour: int = 0, minute: int = 0, second: int = 0) -> float:
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=timezone.utc).timestamp()


async def _set_pg_clock(db_url: str, shared_dir: Path, target_epoch: float) -> None:
    offset = int(round(target_epoch - time.time()))
    write_faketime_offset(shared_dir, offset)
    deadline = time.monotonic() + CLOCK_SETTLE_S
    while time.monotonic() < deadline:
        now = await asyncio.to_thread(fetch_pg_clock_epoch, db_url)
        if now >= target_epoch - 2.0:
            return
        await asyncio.sleep(POLL_FAST_S)
    raise TimeoutError(f'pg clock did not reach {target_epoch:.3f} within {CLOCK_SETTLE_S}s')


def _read_ranges(db_url: str) -> tuple[RangeRow, ...]:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT r.range_id, c.retention_class_id, c.family, c.period_days, c.leaf_days, r.state,
                       r.lower_id::text, r.upper_id::text, r.closed_at, r.dropped_at
                FROM perennial.perennial_partition_ranges r
                JOIN perennial.perennial_retention_classes c
                  ON c.retention_class_id = r.retention_class_id
                WHERE c.kind = 1
                ORDER BY r.range_id
                """,
            )
            rows = cur.fetchall()
    return tuple(
        RangeRow(
            range_id=int(row[0]),
            retention_class_id=int(row[1]),
            family=int(row[2]),
            period_days=int(row[3]),
            leaf_days=int(row[4]),
            state=int(row[5]),
            lower_date=_uuid_ms_date(str(row[6])),
            upper_date=_uuid_ms_date(str(row[7])),
            closed_at=row[8],
            dropped_at=row[9],
        )
        for row in rows
    )


def _last_retention_pass(db_url: str) -> float | None:
    """The time of the last pass of a worker that wrote the clock of retention; ``None`` before the first one."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        row = conn.execute(
            'SELECT extract(epoch FROM seen_at)::double precision FROM perennial.perennial_retention_clock',
        ).fetchone()
    return float(row[0]) if row is not None else None


def _retention_passed(db_url: str, *, closed_at: datetime, period_days: int) -> bool:
    """Whether ``period_days`` have gone by since ``closed_at`` in the time that retention counts."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        row = conn.execute(
            'SELECT %s <= perennial.perennial_retention_cutoff(make_interval(days => %s))',
            (closed_at, period_days),
        ).fetchone()
    return row is not None and row[0] is True


async def _wait_for_retention_passes(db_url: str, *, since_epoch: float, passes: int, timeout_s: float) -> None:
    """Waits until ``passes`` passes of the workers wrote the clock of retention at or after ``since_epoch``."""
    deadline = time.monotonic() + timeout_s
    seen: set[float] = set()
    while len(seen) < passes:
        last = await asyncio.to_thread(_last_retention_pass, db_url)
        if last is not None and last >= since_epoch:
            seen.add(last)
        if time.monotonic() >= deadline:
            raise TimeoutError(f'{len(seen)} of {passes} retention passes after {since_epoch:.0f} within {timeout_s:g}s')
        await asyncio.sleep(POLL_FAST_S)


def _find_range(
    rows: tuple[RangeRow, ...],
    *,
    family: int,
    period_days: int,
    lower_date: date,
) -> RangeRow | None:
    for row in rows:
        if row.family == family and row.period_days == period_days and row.lower_date == lower_date:
            return row
    return None


def _find_class_range(
    rows: tuple[RangeRow, ...],
    *,
    retention_class_id: int,
    lower_date: date,
) -> RangeRow | None:
    for row in rows:
        if row.retention_class_id == retention_class_id and row.lower_date == lower_date:
            return row
    return None


def _run_retention_class(db_url: str, *, table: str, run_id: str) -> int | None:
    if table not in ('perennial.perennial_task_runs', 'perennial.perennial_workflow_runs'):
        raise ValueError(f'unsupported run table {table}')
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(f'SELECT retention_class_id FROM {table} WHERE id = %s::uuid', (run_id,))
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else None


def _read_schedule_state(db_url: str, schedule_name: str) -> ScheduleStateRow | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT s.next_fire_at, s.fire_deferred, s.fire_count, s.last_fire_at,
                       s.last_fire_subject_id::text
                FROM perennial.perennial_schedule_state s
                JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = s.schedule_name_id
                WHERE n.name = %s
                """,
                (schedule_name,),
            )
            row = cur.fetchone()
    if row is None:
        return None
    return ScheduleStateRow(
        next_fire_at=row[0],
        fire_deferred=bool(row[1]),
        fire_count=int(row[2]),
        last_fire_at=row[3],
        last_fire_subject_id=str(row[4]) if row[4] is not None else None,
    )


def _schedule_fire_refusal_count(db_url: str, schedule_name: str, fire_time: datetime) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)::int
                FROM perennial.perennial_schedule_fire_refusals f
                JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = f.schedule_name_id
                WHERE n.name = %s AND f.fire_time = %s
                """,
                (schedule_name, fire_time),
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _open_child_task_count(db_url: str, task_name: str) -> int:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)::int
                FROM perennial.perennial_task_runs t
                JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id
                LEFT JOIN perennial.perennial_task_run_ends e ON e.task_run_id = t.id
                WHERE n.name = %s AND e.task_run_id IS NULL
                """,
                (task_name,),
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def _open_child_task_id(db_url: str, task_name: str) -> str | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.id::text
                FROM perennial.perennial_task_runs t
                JOIN perennial.perennial_task_names n ON n.task_name_id = t.task_name_id
                LEFT JOIN perennial.perennial_task_run_ends e ON e.task_run_id = t.id
                WHERE n.name = %s AND e.task_run_id IS NULL
                ORDER BY t.id
                LIMIT 1
                """,
                (task_name,),
            )
            row = cur.fetchone()
    return str(row[0]) if row is not None and row[0] is not None else None


async def _wait_for_schedule_states(db_url: str, *, timeout_s: float) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        states = await asyncio.gather(
            *(asyncio.to_thread(_read_schedule_state, db_url, name) for name in SCHEDULE_NAMES),
        )
        if all(state is not None for state in states):
            return True
        await asyncio.sleep(POLL_S)
    return False


def _retention_class_id(db_url: str, *, family: int, period_days: int) -> int | None:
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                'SELECT retention_class_id FROM perennial.perennial_retention_classes '
                'WHERE family = %s AND kind = 1 AND period_days = %s',
                (family, period_days),
            )
            row = cur.fetchone()
    return int(row[0]) if row is not None and row[0] is not None else None


def _hold_leaf_ddl_lock(db_url: str, *, class_id: int, leaf_date: date) -> psycopg.Connection[Any]:
    relation = f'{TASK_FACT_TABLE}_c{class_id}_{leaf_date:%Y%m%d}'
    conn = psycopg.connect(db_url, autocommit=True, connect_timeout=5)
    with conn.cursor() as cur:
        cur.execute(
            'SELECT pg_try_advisory_lock(%s::integer, hashtext(%s::text))',
            (PARTITION_DDL_LOCK_NS, relation),
        )
        row = cur.fetchone()
    if row is None or not bool(row[0]):
        conn.close()
        raise RuntimeError(f'could not hold partition DDL lock of {relation}')
    return conn


def _release_leaf_ddl_lock(conn: psycopg.Connection[Any] | None) -> None:
    if conn is not None:
        conn.close()


async def _wait_for_open_ranges(db_url: str, *, lower_dates: tuple[date, ...], timeout_s: float) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rows = await asyncio.to_thread(_read_ranges, db_url)
        present = {row.lower_date for row in rows if row.state == 1}
        if all(day in present for day in lower_dates):
            return True
        await asyncio.sleep(POLL_S)
    return False


async def _wait_for_schedule_slots(
    db_url: str,
    *,
    schedule_name: str,
    task_name: str,
    min_pre_boundary: int,
    min_post_boundary: int,
    boundary_epoch: float,
    timeout_s: float,
) -> tuple[ScheduleSlotRow, ...]:
    deadline = time.monotonic() + timeout_s
    last_rows: tuple[ScheduleSlotRow, ...] = ()
    while time.monotonic() < deadline:
        last_rows = await asyncio.to_thread(
            fetch_schedule_slot_rows,
            db_url,
            schedule_name=schedule_name,
            task_name=task_name,
        )
        pre = sum(1 for row in last_rows if row.sent_at.timestamp() < boundary_epoch)
        post = sum(1 for row in last_rows if row.sent_at.timestamp() >= boundary_epoch)
        if pre >= min_pre_boundary and post >= min_post_boundary:
            return last_rows
        await asyncio.sleep(POLL_S)
    raise TimeoutError(
        f'schedule {schedule_name} did not reach pre={min_pre_boundary}/post={min_post_boundary} slots '
        f'within {timeout_s}s (rows={len(last_rows)})',
    )


def _audit_boundary_slots(
    rows: tuple[ScheduleSlotRow, ...],
    *,
    boundary_epoch: float,
    interval_s: int,
) -> BoundaryAudit:
    slot_epochs = sorted(row.sent_at.timestamp() for row in rows)
    pre = [epoch for epoch in slot_epochs if epoch < boundary_epoch]
    post = [epoch for epoch in slot_epochs if epoch >= boundary_epoch]
    ids = [row.task_id for row in rows]
    duplicate_ids = len(ids) - len(set(ids))
    duplicate_slots = len(slot_epochs) - len(set(slot_epochs))
    mismatched = sum(1 for row in rows if not row.matches_deterministic_slot_id)
    missing = 0
    if pre and post:
        last_pre = max(pre)
        first_post = min(post)
        span_s = first_post - last_pre
        expected_steps = int(round(span_s / interval_s))
        if expected_steps > 1:
            observed = {
                int(round((epoch - last_pre) / interval_s))
                for epoch in slot_epochs
                if last_pre <= epoch <= first_post
            }
            missing = sum(1 for step in range(expected_steps + 1) if step not in observed)
    return BoundaryAudit(
        pre_slots=len(pre),
        post_slots=len(post),
        duplicate_ids=duplicate_ids,
        duplicate_slots=duplicate_slots,
        mismatched_ids=mismatched,
        missing_boundary_slots=missing,
    )


async def _wait_for_range_state(
    db_url: str,
    *,
    family: int,
    period_days: int,
    lower_date: date,
    states: tuple[int, ...],
    timeout_s: float,
) -> RangeRow | None:
    deadline = time.monotonic() + timeout_s
    last: RangeRow | None = None
    while time.monotonic() < deadline:
        rows = await asyncio.to_thread(_read_ranges, db_url)
        row = _find_range(rows, family=family, period_days=period_days, lower_date=lower_date)
        last = row
        if row is not None and row.state in states:
            return row
        await asyncio.sleep(POLL_S)
    return last


async def _wait_schedule_tasks_drained(db_url: str, *, timeout_s: float) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        total = 0
        for name in SCHEDULE_NAMES:
            rows = await asyncio.to_thread(
                fetch_schedule_slot_rows,
                db_url,
                schedule_name=name,
                task_name=SCHEDULE_TASKS[name],
            )
            if any(row.status not in ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') for row in rows):
                total += 1
        if total == 0:
            return True
        await asyncio.sleep(POLL_S)
    return False


def _deferred_fire_details(
    rows: tuple[ScheduleSlotRow, ...],
    *,
    fire_time_epoch: float,
) -> tuple[int, bool]:
    matching = [
        row
        for row in rows
        if abs(row.sent_at.timestamp() - fire_time_epoch) < 1.0
    ]
    deterministic = all(row.matches_deterministic_slot_id for row in matching)
    return len(matching), deterministic


@pytest.mark.fault_row('B6')
@pytest.mark.asyncio(loop_scope='session')
async def test_partition_boundaries_keep_open_runs_and_drop_closed_ranges(
    tier2_env: Tier2FaultEnv,
) -> None:
    started = time.monotonic()
    timing = tier2_env.timing
    run_id = tier2_env.new_run_id('partition')
    faketime_db_url = DEFAULT_FAKETIME_DIRECT_DB_URL
    tier2_env.reset_fault_state()
    bounds = PartitionDaysBounds(
        interval_s=FAST_SCHEDULE_INTERVAL_S,
        leaf_days=1,
        close_skew_s=CLOSE_SKEW_S,
        period_days_open_class=1,
        period_days_dropped_class=2,
    )

    boundary_day = _choose_boundary_date(time.time())
    boundary_epoch = _epoch_of(boundary_day)
    day_zero = boundary_day - timedelta(days=1)
    day_one = boundary_day
    day_three = boundary_day + timedelta(days=2)
    start_epoch = boundary_epoch - START_LEAD_S

    setup_error: str | None = None
    post_fault_error: str | None = None
    fault_phase_started = False
    held_alive_after_close = False
    cleanup_errors: list[str] = []
    leaf_lock_conn: psycopg.Connection[Any] | None = None
    accepted_task_ids: list[str] = []
    held_started = False
    held_workflow_id: str | None = None
    held_child_task_id: str | None = None
    held_task_class: int | None = None
    held_workflow_class: int | None = None
    gate_name = 'partition_gate_go'

    clock_jumps = 0
    latest_audit = BoundaryAudit(0, 0, 0, 0, 0, 0)
    catch_up_audit = BoundaryAudit(0, 0, 0, 0, 0, 0)
    deferred_fire_observed = False
    deferred_range_closed = False
    deferred_fire_time_epoch: float | None = None
    deferred_fire_count = 0
    deferred_fire_deterministic = False
    deferred_fire_refused = 0
    deferred_cleared_after_fire = False
    closed_class_range_closed = False
    closed_class_range_dropped = False
    closed_class_range_kept_after_step = False
    counted_steps = 0
    closed_class_rows_absent = False
    open_class_close_eligible = False
    open_work_ranges_open = False
    open_work_ranges_not_dropped = False
    held_run_open_at_drop = False
    held_run_completed_once = False
    workers_alive_zero_restarts = False
    worker_bases: dict[str, Any] = {}

    try:
        try:
            for svc in (*PARTITION_SERVICES, *STOPPED_SHARED_SERVICES, 'pg-faketime'):
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)

            start_offset = int(round(start_epoch - time.time()))
            write_faketime_offset(tier2_env.shared_dir, start_offset)
            _write_atomic_marker(tier2_env.shared_dir / REINIT_FAKETIME_MARKER)
            await asyncio.to_thread(tier2_env.docker.ensure_running_fresh, 'pg-faketime')
            await asyncio.to_thread(wait_postgres, faketime_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
            await asyncio.to_thread(set_current_database_idle_timeout, faketime_db_url)
            repointed = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=FAKETIME_UPSTREAM,
                enabled=True,
            )
            if not repointed:
                raise RuntimeError('failed to repoint proxies to pg-faketime')
            tier2_env.active_direct_db_url = faketime_db_url
            await asyncio.to_thread(ensure_external_tables, faketime_db_url)

            await _start_partition_service(
                tier2_env,
                service='worker-partition',
                application_name='fault_worker',
                session_application_name='fault_worker_session',
                db_url=faketime_db_url,
            )
            await _start_partition_service(
                tier2_env,
                service='reaper-partition',
                application_name='fault_reaper',
                session_application_name='fault_reaper_session',
                db_url=faketime_db_url,
            )
            await _start_partition_service(
                tier2_env,
                service='scheduler-partition',
                application_name='fault_partition_scheduler',
                session_application_name='fault_partition_scheduler_session',
                db_url=faketime_db_url,
            )
            health = await _client_call(tier2_env.shared_dir, 'healthcheck', timeout_s=60.0)
            if not health.get('ok'):
                raise RuntimeError(f'partition worker healthcheck failed: {health}')
            if not await _wait_for_schedule_states(faketime_db_url, timeout_s=READY_TIMEOUT_S):
                raise RuntimeError('partition schedules were not registered within the ready bound')
            if not await _wait_for_open_ranges(
                faketime_db_url,
                lower_dates=(day_zero, day_one, boundary_day + timedelta(days=1)),
                timeout_s=READY_TIMEOUT_S,
            ):
                raise RuntimeError('initial partition open ranges were not created')
            for svc in PARTITION_SERVICES:
                worker_bases[svc] = await asyncio.to_thread(tier2_env.docker.inspect, svc)

            # Open a graph run and hold its child across the coming boundary.
            graph_start = await _client_call(
                tier2_env.shared_dir,
                'start_graph',
                run_id,
                f'{run_id}_held',
                gate_name,
                timeout_s=60.0,
            )
            if not graph_start.get('started'):
                raise RuntimeError(f'held graph start failed: {graph_start}')
            held_started = True
            held_workflow_id = str(graph_start['workflow_id'])
            held_detail = await _client_call(tier2_env.shared_dir, 'read_workflow', held_workflow_id, timeout_s=60.0)
            if not held_detail.get('exists') or held_detail.get('status') == 'COMPLETED':
                raise RuntimeError('held graph did not start open')
            step_deadline = time.monotonic() + TASK_TIMEOUT_S
            while time.monotonic() < step_deadline:
                open_children = await asyncio.to_thread(
                    _open_child_task_count,
                    faketime_db_url,
                    partition_instance.PARTITION_GATE_TASK_NAME,
                )
                if open_children >= 1:
                    break
                await asyncio.sleep(POLL_S)
            if open_children < 1:
                raise RuntimeError('held child task did not stay open before the boundary')
            held_child_task_id = await asyncio.to_thread(
                _open_child_task_id,
                faketime_db_url,
                partition_instance.PARTITION_GATE_TASK_NAME,
            )
            if held_child_task_id is not None:
                accepted_task_ids.append(held_child_task_id)
            held_task_class = await asyncio.to_thread(
                _run_retention_class,
                faketime_db_url,
                table='perennial.perennial_task_runs',
                run_id=held_child_task_id,
            )
            held_workflow_class = await asyncio.to_thread(
                _run_retention_class,
                faketime_db_url,
                table='perennial.perennial_workflow_runs',
                run_id=held_workflow_id,
            )

            # Place the clock just before the boundary and let both schedules fire across it.
            tier2_env.mark_fault_injected(
                f'B6 libfaketime steps across UTC boundaries from {boundary_day.isoformat()}',
            )
            fault_phase_started = True
            await _set_pg_clock(faketime_db_url, tier2_env.shared_dir, boundary_epoch - PRE_BOUNDARY_LEAD_S)
            clock_jumps += 1
            latest_rows = await _wait_for_schedule_slots(
                faketime_db_url,
                schedule_name=partition_instance.PARTITION_SCHEDULE_LATEST_NAME,
                task_name=SCHEDULE_TASKS[partition_instance.PARTITION_SCHEDULE_LATEST_NAME],
                min_pre_boundary=1,
                min_post_boundary=2,
                boundary_epoch=boundary_epoch,
                timeout_s=SCHEDULE_WAIT_S,
            )
            catch_up_rows = await _wait_for_schedule_slots(
                faketime_db_url,
                schedule_name=partition_instance.PARTITION_SCHEDULE_CATCH_UP_NAME,
                task_name=SCHEDULE_TASKS[partition_instance.PARTITION_SCHEDULE_CATCH_UP_NAME],
                min_pre_boundary=1,
                min_post_boundary=2,
                boundary_epoch=boundary_epoch,
                timeout_s=SCHEDULE_WAIT_S,
            )
            latest_audit = _audit_boundary_slots(
                latest_rows,
                boundary_epoch=boundary_epoch,
                interval_s=FAST_SCHEDULE_INTERVAL_S,
            )
            catch_up_audit = _audit_boundary_slots(
                catch_up_rows,
                boundary_epoch=boundary_epoch,
                interval_s=FAST_SCHEDULE_INTERVAL_S,
            )
            if not await _wait_schedule_tasks_drained(faketime_db_url, timeout_s=DRAIN_WAIT_S):
                raise RuntimeError('scheduled tasks did not drain after the boundary')

            # Jump past the close-skew window: daily ranges of day_zero become close-eligible.
            close_epoch = _epoch_of(day_one, 0, 10, 0)
            await _set_pg_clock(faketime_db_url, tier2_env.shared_dir, close_epoch)
            clock_jumps += 1
            closed_range = await _wait_for_range_state(
                faketime_db_url,
                family=1,
                period_days=bounds.period_days_dropped_class,
                lower_date=day_zero,
                states=(2, 3, 4),
                timeout_s=MAINTENANCE_WAIT_S,
            )
            closed_class_range_closed = (
                closed_range is not None
                and closed_range.state in (2, 3, 4)
                and closed_range.closed_at is not None
            )
            open_ranges_now = await asyncio.to_thread(_read_ranges, faketime_db_url)
            open_class_one_task = (
                _find_class_range(
                    open_ranges_now,
                    retention_class_id=held_task_class,
                    lower_date=day_zero,
                )
                if held_task_class is not None
                else None
            )
            open_class_one_workflow = (
                _find_class_range(
                    open_ranges_now,
                    retention_class_id=held_workflow_class,
                    lower_date=day_zero,
                )
                if held_workflow_class is not None
                else None
            )
            open_class_close_eligible = (
                open_class_one_task is not None
                and open_class_one_workflow is not None
                and await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url)
                >= _epoch_of(day_one) + CLOSE_SKEW_S
            )
            open_work_ranges_open = (
                open_class_one_task is not None
                and open_class_one_task.state in (1, 5)
                and open_class_one_task.closed_at is None
                and open_class_one_workflow is not None
                and open_class_one_workflow.state in (1, 5)
                and open_class_one_workflow.closed_at is None
            )
            held_detail_close = await _client_call(
                tier2_env.shared_dir,
                'read_workflow',
                held_workflow_id,
                timeout_s=60.0,
            )
            open_children_close = await asyncio.to_thread(
                _open_child_task_count,
                faketime_db_url,
                partition_instance.PARTITION_GATE_TASK_NAME,
            )
            held_alive_after_close = (
                bool(held_detail_close.get('exists'))
                and held_detail_close.get('status') == 'ACTIVE'
                and open_children_close >= 1
            )
            if not held_alive_after_close:
                open_work_ranges_open = False

            # One step past the two-day retention of the closed range: no worker saw that time go by, so the range stays.
            long_step_epoch = _epoch_of(day_three, 1, 0, 0)
            await _set_pg_clock(faketime_db_url, tier2_env.shared_dir, long_step_epoch)
            clock_jumps += 1
            await _wait_for_retention_passes(
                faketime_db_url,
                since_epoch=long_step_epoch,
                passes=PASSES_AFTER_LONG_STEP,
                timeout_s=MAINTENANCE_WAIT_S,
            )
            stepped_range = _find_range(
                await asyncio.to_thread(_read_ranges, faketime_db_url),
                family=1,
                period_days=bounds.period_days_dropped_class,
                lower_date=day_zero,
            )
            closed_class_range_kept_after_step = (
                stepped_range is not None and stepped_range.state == 2 and stepped_range.dropped_at is None
            )

            # Steps that retention counts, with a pass of a worker after each, until the two days have gone by.
            if closed_range is None or closed_range.closed_at is None:
                raise RuntimeError('the range of the two-day class did not close, so its retention has no start')
            counted_steps_max = 2 + bounds.period_days_dropped_class * 86_400 // COUNTED_STEP_S
            while not await asyncio.to_thread(
                _retention_passed,
                faketime_db_url,
                closed_at=closed_range.closed_at,
                period_days=bounds.period_days_dropped_class,
            ):
                if counted_steps >= counted_steps_max:
                    raise RuntimeError(f'the retention did not pass after {counted_steps} steps of {COUNTED_STEP_S}s')
                step_epoch = await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url) + COUNTED_STEP_S
                await _set_pg_clock(faketime_db_url, tier2_env.shared_dir, step_epoch)
                counted_steps += 1
                await _wait_for_retention_passes(
                    faketime_db_url,
                    since_epoch=step_epoch,
                    passes=1,
                    timeout_s=MAINTENANCE_WAIT_S,
                )
            dropped_range = await _wait_for_range_state(
                faketime_db_url,
                family=1,
                period_days=bounds.period_days_dropped_class,
                lower_date=day_zero,
                states=(4,),
                timeout_s=MAINTENANCE_WAIT_S,
            )
            closed_class_range_dropped = (
                dropped_range is not None
                and dropped_range.state == 4
                and dropped_range.dropped_at is not None
            )
            sample_rows = await asyncio.to_thread(
                fetch_schedule_slot_rows,
                faketime_db_url,
                schedule_name=partition_instance.PARTITION_SCHEDULE_CATCH_UP_NAME,
                task_name=partition_instance.PARTITION_SCHEDULE_CATCH_UP_TASK,
            )
            old_day_rows = [
                row for row in sample_rows if row.sent_at.date() == day_zero and row.sent_at.timestamp() < boundary_epoch
            ]
            if dropped_range is not None:
                if not old_day_rows:
                    closed_class_rows_absent = True
                else:
                    task_read = await _client_call(
                        tier2_env.shared_dir,
                        'read_task',
                        old_day_rows[0].task_id,
                        timeout_s=60.0,
                    )
                    closed_class_rows_absent = not bool(task_read.get('exists'))
            child_count_at_drop = await asyncio.to_thread(
                _open_child_task_count,
                faketime_db_url,
                partition_instance.PARTITION_GATE_TASK_NAME,
            )
            held_detail_drop = await _client_call(
                tier2_env.shared_dir,
                'read_workflow',
                held_workflow_id,
                timeout_s=60.0,
            )
            held_run_open_at_drop = (
                child_count_at_drop >= 1
                and bool(held_detail_drop.get('exists'))
                and held_detail_drop.get('status') == 'ACTIVE'
            )
            ranges_at_drop = await asyncio.to_thread(_read_ranges, faketime_db_url)
            held_range_task = (
                _find_class_range(
                    ranges_at_drop,
                    retention_class_id=held_task_class,
                    lower_date=day_zero,
                )
                if held_task_class is not None
                else None
            )
            held_range_workflow = (
                _find_class_range(
                    ranges_at_drop,
                    retention_class_id=held_workflow_class,
                    lower_date=day_zero,
                )
                if held_workflow_class is not None
                else None
            )
            open_work_ranges_not_dropped = (
                held_range_task is not None
                and held_range_task.state in (1, 5)
                and held_range_task.closed_at is None
                and held_range_task.dropped_at is None
                and held_range_workflow is not None
                and held_range_workflow.state in (1, 5)
                and held_range_workflow.closed_at is None
                and held_range_workflow.dropped_at is None
            )

            # Hold the DDL lock of the daily leaf of the far day so coverage cannot open its range,
            # then jump there and prove the due fire is deferred and fires once after unlock. The far day is the first
            # one that the coverage of the present day does not reach.
            present_day = datetime.fromtimestamp(
                await asyncio.to_thread(fetch_pg_clock_epoch, faketime_db_url),
                tz=timezone.utc,
            ).date()
            far_day = present_day + timedelta(days=LEAVES_AHEAD + 1)
            class_id_one = await asyncio.to_thread(
                _retention_class_id,
                faketime_db_url,
                family=1,
                period_days=bounds.period_days_open_class,
            )
            if class_id_one is not None:
                leaf_lock_conn = await asyncio.to_thread(
                    _hold_leaf_ddl_lock,
                    faketime_db_url,
                    class_id=class_id_one,
                    leaf_date=far_day,
                )
            far_epoch = _epoch_of(far_day, 0, 0, 20)
            await _set_pg_clock(faketime_db_url, tier2_env.shared_dir, far_epoch)
            clock_jumps += 1
            deadline = time.monotonic() + EXTRA_SLOTS_WAIT_S
            deferred_row: ScheduleStateRow | None = None
            while time.monotonic() < deadline:
                state = await asyncio.to_thread(
                    _read_schedule_state,
                    faketime_db_url,
                    partition_instance.PARTITION_SCHEDULE_LATEST_NAME,
                )
                if state is not None and state.fire_deferred:
                    deferred_row = state
                    break
                await asyncio.sleep(POLL_FAST_S)
            if deferred_row is not None:
                deferred_fire_observed = True
                deferred_fire_time_epoch = deferred_row.next_fire_at.timestamp()
                ranges_deferred = await asyncio.to_thread(_read_ranges, faketime_db_url)
                far_range = _find_range(
                    ranges_deferred,
                    family=1,
                    period_days=bounds.period_days_open_class,
                    lower_date=far_day,
                )
                deferred_range_closed = far_range is None or far_range.state not in (1, 5)
                await asyncio.to_thread(_release_leaf_ddl_lock, leaf_lock_conn)
                leaf_lock_conn = None
                wait_deadline = time.monotonic() + MAINTENANCE_WAIT_S
                while time.monotonic() < wait_deadline:
                    far_range = _find_range(
                        await asyncio.to_thread(_read_ranges, faketime_db_url),
                        family=1,
                        period_days=bounds.period_days_open_class,
                        lower_date=far_day,
                    )
                    if far_range is not None and far_range.state in (1, 5):
                        break
                    await asyncio.sleep(POLL_S)
                fire_deadline = time.monotonic() + EXTRA_SLOTS_WAIT_S
                while time.monotonic() < fire_deadline:
                    state = await asyncio.to_thread(
                        _read_schedule_state,
                        faketime_db_url,
                        partition_instance.PARTITION_SCHEDULE_LATEST_NAME,
                    )
                    if state is not None and not state.fire_deferred:
                        deferred_cleared_after_fire = True
                        break
                    await asyncio.sleep(POLL_S)
                rows_after = await asyncio.to_thread(
                    fetch_schedule_slot_rows,
                    faketime_db_url,
                    schedule_name=partition_instance.PARTITION_SCHEDULE_LATEST_NAME,
                    task_name=partition_instance.PARTITION_SCHEDULE_LATEST_TASK,
                )
                deferred_fire_count, deferred_fire_deterministic = _deferred_fire_details(
                    rows_after,
                    fire_time_epoch=deferred_fire_time_epoch,
                )
                deferred_fire_refused = await asyncio.to_thread(
                    _schedule_fire_refusal_count,
                    faketime_db_url,
                    partition_instance.PARTITION_SCHEDULE_LATEST_NAME,
                    deferred_row.next_fire_at,
                )
            await asyncio.to_thread(_release_leaf_ddl_lock, leaf_lock_conn)
            leaf_lock_conn = None

            # Release the held child and let the run complete once.
            tier2_env.write_gate(run_id, gate_name)
            held_final = await _client_call(
                tier2_env.shared_dir,
                'wait_workflow',
                held_workflow_id,
                str(WORKFLOW_TIMEOUT_S),
                timeout_s=WORKFLOW_TIMEOUT_S + 30.0,
            )
            held_run_completed_once = (
                bool(held_final.get('completed'))
                and held_final.get('status') == 'COMPLETED'
                and open_children_close >= 1
            )
            if held_child_task_id is not None:
                await _client_call(
                    tier2_env.shared_dir,
                    'wait_task',
                    held_child_task_id,
                    str(TASK_TIMEOUT_S),
                    timeout_s=TASK_TIMEOUT_S + 30.0,
                )
            if not await _wait_schedule_tasks_drained(faketime_db_url, timeout_s=DRAIN_WAIT_S):
                raise RuntimeError('scheduled tasks did not drain after the deferred fire')

            alive = True
            for svc in PARTITION_SERVICES:
                end_state = await asyncio.to_thread(tier2_env.docker.inspect, svc)
                base = worker_bases.get(svc)
                if (
                    not end_state.running
                    or base is None
                    or end_state.started_at != base.started_at
                    or end_state.restart_count != 0
                ):
                    alive = False
            workers_alive_zero_restarts = alive
            pg_end = await asyncio.to_thread(tier2_env.docker.inspect, 'pg-faketime')
            pg_postmaster = await asyncio.to_thread(fetch_pg_postmaster_start_time, faketime_db_url)
            if not pg_end.running or pg_postmaster == '':
                raise RuntimeError('pg-faketime did not stay up')
            for svc in PARTITION_SERVICES:
                try:
                    await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
                except CLEANUP_OPERATIONAL_ERRORS as exc:
                    cleanup_errors.append(f'quiesce {svc}: {type(exc).__name__}: {exc}')
        except _OPERATIONAL_ERRORS as exc:
            if fault_phase_started:
                post_fault_error = f'{type(exc).__name__}: {exc}'
            else:
                setup_error = f'{type(exc).__name__}: {exc}'
    finally:
        if held_started and held_workflow_id is not None:
            try:
                tier2_env.write_gate(run_id, gate_name)
            except OSError as exc:
                cleanup_errors.append(f'write held gate: {type(exc).__name__}: {exc}')
        try:
            _release_leaf_ddl_lock(leaf_lock_conn)
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(f'release leaf DDL lock: {type(exc).__name__}: {exc}')

    obs = PartitionDaysObservation(
        bounds=bounds,
        boundary_epoch=boundary_epoch,
        clock_jumps=clock_jumps,
        latest_pre_boundary_slots=latest_audit.pre_slots,
        latest_post_boundary_slots=latest_audit.post_slots,
        catch_up_pre_boundary_slots=catch_up_audit.pre_slots,
        catch_up_post_boundary_slots=catch_up_audit.post_slots,
        latest_duplicate_ids=latest_audit.duplicate_ids,
        latest_duplicate_slots=latest_audit.duplicate_slots,
        latest_mismatched_ids=latest_audit.mismatched_ids,
        latest_missing_boundary_slots=latest_audit.missing_boundary_slots,
        catch_up_duplicate_ids=catch_up_audit.duplicate_ids,
        catch_up_duplicate_slots=catch_up_audit.duplicate_slots,
        catch_up_mismatched_ids=catch_up_audit.mismatched_ids,
        catch_up_missing_boundary_slots=catch_up_audit.missing_boundary_slots,
        deferred_fire_observed=deferred_fire_observed,
        deferred_range_closed=deferred_range_closed,
        deferred_fire_count=deferred_fire_count,
        deferred_fire_deterministic_id=deferred_fire_deterministic,
        deferred_fire_refused=deferred_fire_refused,
        deferred_cleared_after_fire=deferred_cleared_after_fire,
        closed_class_range_closed=closed_class_range_closed,
        closed_class_range_dropped=closed_class_range_dropped,
        closed_class_range_kept_after_step=closed_class_range_kept_after_step,
        counted_steps=counted_steps,
        closed_class_rows_absent=closed_class_rows_absent,
        open_class_close_eligible=open_class_close_eligible,
        open_work_ranges_open=open_work_ranges_open,
        open_work_ranges_not_dropped=open_work_ranges_not_dropped,
        held_run_open_at_drop=held_run_open_at_drop,
        held_run_completed_once=held_run_completed_once,
        workers_alive_zero_restarts=workers_alive_zero_restarts,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_partition_days_verdict(obs)
    duration_s = round(time.monotonic() - started, 2)
    precondition = (
        'Linux Docker host (Docker socket); PostgreSQL with libfaketime; '
        'daily and two-day retention classes; interval schedules every '
        f'{FAST_SCHEDULE_INTERVAL_S}s; close skew {CLOSE_SKEW_S}s'
    )
    record = RowRecord(
        row='B6',
        fault=(
            'libfaketime clock steps across UTC leaf boundaries, close skew and '
            'retention drop horizons while schedules and an open graph run are live'
        ),
        invariant=(
            'Schedule fires across a boundary are unique and never lost or doubled, '
            'a due fire of a closed range retries once the range opens, a range with '
            'open work is not closed or dropped, a clock step past the period drops no closed range, and the range drops '
            'after its period in steps that a worker sees'
        ),
        clients='Python',
        precondition=precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=(
            f'{decision.verdict.value} ({decision.reason}): '
            f'{decision.fault_proof or setup_error or post_fault_error or ""}'
        ),
        duration_s=duration_s,
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        metrics={
            'profile': timing.name,
            'boundary_day': boundary_day.isoformat(),
            'boundary_epoch': boundary_epoch,
            'clock_jumps': clock_jumps,
            'latest_slots_pre': latest_audit.pre_slots,
            'latest_slots_post': latest_audit.post_slots,
            'catch_up_slots_pre': catch_up_audit.pre_slots,
            'catch_up_slots_post': catch_up_audit.post_slots,
            'deferred_fire_time_epoch': deferred_fire_time_epoch,
            'deferred_fire_count': deferred_fire_count,
            'deferred_fire_refused': deferred_fire_refused,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'verdict_reason': decision.reason,
        },
    )

    teardown_errors: list[str] = []
    try:
        if setup_error is not None:
            tier2_env.reporter.record(record)
            tier2_env.reporter.flush()
        else:
            await tier2_env.verify_and_record_many(
                (record,),
                log_prefix='B6',
                expected_task_ids=accepted_task_ids,
                expected_workflow_ids=(held_workflow_id,) if held_workflow_id else (),
                extra_violations=cleanup_errors,
            )
    finally:
        for svc in (*PARTITION_SERVICES, 'pg-faketime'):
            try:
                await asyncio.to_thread(tier2_env.docker.ensure_stopped, svc)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                teardown_errors.append(f'stop {svc}: {type(exc).__name__}: {exc}')
        try:
            write_faketime_offset(tier2_env.shared_dir, 0)
        except OSError as exc:
            teardown_errors.append(f'reset faketime offset: {type(exc).__name__}: {exc}')
        try:
            restored = await asyncio.to_thread(
                tier2_env.repoint_proxies,
                CLIENT_PROXIES,
                upstream=PRIMARY_UPSTREAM,
                enabled=True,
            )
            if not restored:
                teardown_errors.append('repoint proxies to primary readback mismatch')
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            teardown_errors.append(f'repoint proxies to primary: {type(exc).__name__}: {exc}')
        tier2_env.active_direct_db_url = tier2_env.primary_direct_db_url
        if cleanup_errors or teardown_errors:
            joined = '; '.join((*cleanup_errors, *teardown_errors))
            tier2_env.teardown_errors.append(joined)
            pytest.fail(f'partition boundary row cleanup errors: {joined}')
