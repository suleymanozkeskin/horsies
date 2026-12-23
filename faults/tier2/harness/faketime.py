"""Helpers for ``libfaketime`` PostgreSQL clock stepping, metrics scraping, and slot auditing (L19)."""

from __future__ import annotations

import hashlib
import http.client
import os
import struct
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final

import psycopg

from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.metrics import WorkerMetricsClient, parse_recovery_tasks

FAKETIME_RC_FILENAME: Final = 'l19_faketime.rc'
REINIT_FAKETIME_MARKER: Final = '.tier2_reinit_faketime'
L19_SCHEDULE_INTERVAL_S: Final = 5
ONE_DAY_S: Final = 86_400
# core/src/core/defaults.rs LEAF_LEAD_TIME_LEAVES: the leaves that a coverage
# pass keeps ahead of the current leaf of each retention class.
LEAVES_AHEAD: Final = 3
# core/src/core/defaults.rs LEAF_LEAD_TIME_REQUIRED_LEAVES: the health check
# FUTURE_ID_RANGES fails below this count of leaves ahead.
LEAVES_AHEAD_REQUIRED: Final = 2

_FAILED_OR_ABORTED_STATUSES: Final[frozenset[str]] = frozenset(
    {'FAILED', 'CANCELLED', 'EXPIRED'},
)
_METRICS_SCRAPE_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    ValueError,
)


def format_faketime_offset_seconds(offset_s: int) -> str:
    """Format an integer second offset for ``libfaketime`` ``FAKETIME_TIMESTAMP_FILE``. Pure."""
    if offset_s >= 0:
        return f'+{offset_s}s\n'
    return f'{offset_s}s\n'


def write_faketime_offset(shared_dir: Path, offset_s: int) -> Path:
    """Atomically write ``offset_s`` (``0644``) to ``<shared_dir>/l19_faketime.rc``."""
    rc_path = shared_dir / FAKETIME_RC_FILENAME
    rc_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = rc_path.parent / f'.{FAKETIME_RC_FILENAME}.tmp'
    tmp_path.write_text(format_faketime_offset_seconds(offset_s), encoding='utf-8')
    os.chmod(tmp_path, 0o644)
    os.replace(tmp_path, rc_path)
    return rc_path


def fetch_pg_clock_epoch(db_url: str, *, timeout_s: int = 5) -> float:
    """Read PostgreSQL's current ``clock_timestamp()`` as Unix epoch seconds."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=timeout_s) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision')
            row = cur.fetchone()
    if row is None or row[0] is None:
        raise RuntimeError('PostgreSQL returned no row for clock_timestamp()')
    return float(row[0])


def fetch_pg_postmaster_start_time(db_url: str, *, timeout_s: int = 5) -> str:
    """Read PostgreSQL's ``pg_postmaster_start_time()::text`` to prove server stayed up without restart."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=timeout_s) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT pg_postmaster_start_time()::text')
            row = cur.fetchone()
    if row is None or row[0] is None:
        raise RuntimeError('PostgreSQL returned no row for pg_postmaster_start_time()')
    return str(row[0])


def wait_pg_clock_jump(
    db_url: str,
    *,
    baseline_pg_epoch: float,
    min_delta_s: float,
    timeout_s: float = 5.0,
    poll_s: float = 0.05,
) -> tuple[bool, float, float]:
    """Wait until ``clock_timestamp()`` advances by at least ``min_delta_s``.

    Returns ``(reached, observed_pg_epoch, wall_elapsed_s)``.
    """
    t0 = time.monotonic()
    deadline = t0 + timeout_s
    last_epoch = baseline_pg_epoch
    while True:
        last_epoch = fetch_pg_clock_epoch(db_url)
        wall_dt = time.monotonic() - t0
        if (last_epoch - baseline_pg_epoch) >= min_delta_s:
            return True, last_epoch, round(wall_dt, 3)
        if time.monotonic() >= deadline:
            return False, last_epoch, round(wall_dt, 3)
        time.sleep(poll_s)


def task_attempt_finished_epoch(detail: Any, *, attempt: int = 1) -> float | None:
    """Return PostgreSQL UTC epoch when ``attempt`` finished from public ``TaskDetail``. Pure."""
    for att in detail.attempts:
        if att.attempt == attempt and att.finished_at is not None:
            return float(att.finished_at.timestamp())
    if attempt == 1:
        row = detail.task_row
        terminal_dt = row.failed_at or row.completed_at
        if terminal_dt is not None:
            return float(terminal_dt.timestamp())
    return None


@dataclass(frozen=True, slots=True)
class RecoveryTotalsScraped:
    """Successful scrape of ``horsies_recovery_tasks_total`` across all required services."""

    running_failed: int
    running_retried: int


@dataclass(frozen=True, slots=True)
class RecoveryTotalsScrapeFailed:
    """One or more required metrics scrapes failed; never substituted with zero."""

    error: str


type RecoveryTotalsResult = RecoveryTotalsScraped | RecoveryTotalsScrapeFailed


def scrape_recovery_totals(
    worker_metrics: WorkerMetricsClient,
    reaper_metrics: WorkerMetricsClient,
    *,
    include_reaper: bool,
) -> RecoveryTotalsResult:
    """Scrape ``running_failed`` and ``running_retried`` counters as a closed result."""
    failed = 0
    retried = 0
    clients: tuple[tuple[str, WorkerMetricsClient], ...] = (
        (('worker', worker_metrics), ('reaper', reaper_metrics))
        if include_reaper
        else (('worker', worker_metrics),)
    )
    for label, client in clients:
        try:
            text = client.get_metrics_text()
            failed += parse_recovery_tasks(text, action='running_failed')
            retried += parse_recovery_tasks(text, action='running_retried')
        except _METRICS_SCRAPE_ERRORS as exc:
            return RecoveryTotalsScrapeFailed(error=f'{label}: {type(exc).__name__}: {exc}')
    return RecoveryTotalsScraped(running_failed=failed, running_retried=retried)


@dataclass(frozen=True, slots=True)
class RedesignedRecoveryTotalsScraped:
    """Successful scrape of redesigned recovery rows across worker and reaper."""

    claim_lease_expired: int
    worker_declared_dead: int
    dead_worker_claim_released: int


@dataclass(frozen=True, slots=True)
class RedesignedRecoveryTotalsScrapeFailed:
    """One or more required metrics scrapes failed; never substituted with zero."""

    error: str


type RedesignedRecoveryTotalsResult = (
    RedesignedRecoveryTotalsScraped | RedesignedRecoveryTotalsScrapeFailed
)


def scrape_redesigned_recovery_totals(
    worker_metrics: WorkerMetricsClient,
    reaper_metrics: WorkerMetricsClient,
) -> RedesignedRecoveryTotalsResult:
    """Scrape the redesigned recovery actions that could show a false claim loss."""
    lease_expired = 0
    declared_dead = 0
    claim_released = 0
    for label, client in (('worker', worker_metrics), ('reaper', reaper_metrics)):
        try:
            text = client.get_metrics_text()
            lease_expired += parse_recovery_tasks(text, action='claim_lease_expired')
            declared_dead += parse_recovery_tasks(text, action='worker_declared_dead')
            claim_released += parse_recovery_tasks(text, action='dead_worker_claim_released')
        except _METRICS_SCRAPE_ERRORS as exc:
            return RedesignedRecoveryTotalsScrapeFailed(
                error=f'{label}: {type(exc).__name__}: {exc}',
            )
    return RedesignedRecoveryTotalsScraped(
        claim_lease_expired=lease_expired,
        worker_declared_dead=declared_dead,
        dead_worker_claim_released=claim_released,
    )


@dataclass
class ChildGoneTracker:
    """Tracks conclusive ``/proc/<pid>/stat`` samples for one child PID on ``pg-faketime``'s clock.

    Separates:
    - ``first_gone_pg_before``: PostgreSQL clock read immediately before the ``GONE`` sample
      (conservative for lower bounds).
    - ``first_gone_pg_after``: PostgreSQL clock read immediately after the ``GONE`` sample
      (conservative for upper bounds).
    - ``last_conclusive_state`` / ``last_running_pg_epoch``: proves whether the child was
      conclusively ``RUNNING`` after the kill bound (``RED``) vs probe errors leaving no
      conclusive sample after the bound (``INCONCLUSIVE``).
    """

    pid: int
    first_gone_pg_before: float | None = None
    first_gone_pg_after: float | None = None
    last_conclusive_state: ChildProcState | None = None
    last_conclusive_pg_epoch: float | None = None
    last_running_pg_epoch: float | None = None
    saw_running: bool = False
    probe_failures: int = 0

    def record_sample(
        self,
        state: ChildProcState,
        *,
        pg_before: float | None,
        pg_after: float | None = None,
    ) -> None:
        if state is ChildProcState.RUNNING:
            self.saw_running = True
            self.last_conclusive_state = ChildProcState.RUNNING
            if pg_before is not None:
                self.last_conclusive_pg_epoch = pg_before
                if self.last_running_pg_epoch is None or pg_before > self.last_running_pg_epoch:
                    self.last_running_pg_epoch = pg_before
        elif state is ChildProcState.STOPPED_OR_ZOMBIE:
            self.last_conclusive_state = ChildProcState.STOPPED_OR_ZOMBIE
            if pg_before is not None:
                self.last_conclusive_pg_epoch = pg_before
        elif state is ChildProcState.GONE:
            self.last_conclusive_state = ChildProcState.GONE
            if self.first_gone_pg_after is None:
                self.first_gone_pg_before = pg_before
                self.first_gone_pg_after = pg_after if pg_after is not None else pg_before
            if self.first_gone_pg_after is not None:
                self.last_conclusive_pg_epoch = self.first_gone_pg_after
        else:
            self.probe_failures += 1

    @property
    def is_gone(self) -> bool:
        return self.first_gone_pg_after is not None

    def running_after_bound(
        self,
        *,
        recovery_pg_epoch: float | None,
        kill_upper_s: float,
    ) -> bool:
        """Return True iff the child was conclusively seen RUNNING after ``recovery + kill_upper_s``. Pure."""
        if self.is_gone or recovery_pg_epoch is None or self.last_running_pg_epoch is None:
            return False
        return (self.last_running_pg_epoch - recovery_pg_epoch) > kill_upper_s


@dataclass(frozen=True, slots=True)
class ScheduleSlotRow:
    """One scheduled task run observed in ``horsies_task_runs`` and ``horsies_task_run_ends``."""

    task_id: str
    sent_at: datetime
    status: str
    matches_deterministic_slot_id: bool


@dataclass(frozen=True, slots=True)
class ScheduleSlotAudit:
    """Pure slot-uniqueness, gap-backlog, and completion audit for one schedule."""

    total_rows: int
    unique_task_ids: int
    unique_slot_timestamps: int
    duplicate_task_ids: int
    duplicate_slot_timestamps: int
    mismatched_slot_ids: int
    failed_or_aborted_rows: int
    pending_or_active_rows: int
    non_completed_rows: int
    earliest_slot_epoch: float | None
    latest_slot_epoch: float | None
    post_jump_slots: int
    missed_gap_slots: int


def analyze_schedule_slots(
    rows: Sequence[ScheduleSlotRow],
    *,
    post_jump_floor_epoch: float | None = None,
    gap_start_epoch: float | None = None,
    gap_end_epoch: float | None = None,
) -> ScheduleSlotAudit:
    """Compute slot uniqueness, deterministic ID match, gap-backlog count, and status counts. Pure.

    ``missed_gap_slots`` counts rows whose ``sent_at`` lies strictly inside
    ``(gap_start_epoch, gap_end_epoch)`` (between the last pre-jump slot and the first
    post-jump slot): a latest-only schedule (``catch_up_missed=False``) must have 0 rows in
    that jumped gap regardless of how long the test runs after the jump.
    """
    task_ids = [r.task_id for r in rows]
    slot_epochs = [r.sent_at.timestamp() for r in rows]
    slot_iso = [r.sent_at.isoformat() for r in rows]

    unique_ids = len(set(task_ids))
    unique_slots = len(set(slot_iso))
    mismatched = sum(1 for r in rows if not r.matches_deterministic_slot_id)
    failed_or_aborted = sum(1 for r in rows if r.status in _FAILED_OR_ABORTED_STATUSES)
    pending_or_active = sum(
        1
        for r in rows
        if r.status != 'COMPLETED' and r.status not in _FAILED_OR_ABORTED_STATUSES
    )
    non_completed = failed_or_aborted + pending_or_active
    post_jump = (
        sum(1 for ts in slot_epochs if ts >= post_jump_floor_epoch)
        if post_jump_floor_epoch is not None
        else 0
    )
    missed_gap = (
        sum(1 for ts in slot_epochs if gap_start_epoch < ts < gap_end_epoch)
        if gap_start_epoch is not None and gap_end_epoch is not None and gap_end_epoch > gap_start_epoch
        else 0
    )
    return ScheduleSlotAudit(
        total_rows=len(rows),
        unique_task_ids=unique_ids,
        unique_slot_timestamps=unique_slots,
        duplicate_task_ids=len(rows) - unique_ids,
        duplicate_slot_timestamps=len(rows) - unique_slots,
        mismatched_slot_ids=mismatched,
        failed_or_aborted_rows=failed_or_aborted,
        pending_or_active_rows=pending_or_active,
        non_completed_rows=non_completed,
        earliest_slot_epoch=min(slot_epochs) if slot_epochs else None,
        latest_slot_epoch=max(slot_epochs) if slot_epochs else None,
        post_jump_slots=post_jump,
        missed_gap_slots=missed_gap,
    )


@dataclass(frozen=True, slots=True)
class ClockJumpBracket:
    """The two PostgreSQL clock reads around one forward jump, the jump size and the slot interval.

    ``pre_epoch`` is read before the offset write (old clock). ``post_epoch`` is read after the
    write (jumped clock). The old clock at the write, ``w``, satisfies
    ``pre_epoch <= w <= post_epoch - offset_s``.
    """

    pre_epoch: float
    post_epoch: float
    offset_s: int
    interval_s: int


@dataclass(frozen=True, slots=True)
class GapWindow:
    """Open interval ``(start_epoch, end_epoch)`` that holds only rows from the skipped gap."""

    start_epoch: float
    end_epoch: float


@dataclass(frozen=True, slots=True)
class GapWindowUnmeasured:
    """The bracket is too loose to name any slot as skipped: no gap row can be proven."""


def gap_window(bracket: ClockJumpBracket) -> GapWindow | GapWindowUnmeasured:
    """Return the slot-time interval inside the skipped gap for every allowed ``w``. Pure.

    A latest-only fire sets ``sent_at`` to the latest grid slot at or before the fire time, so
    a slot can lag its fire time by up to ``interval_s``:

    - a fire on the old clock has ``sent_at <= w <= post_epoch - offset_s``;
    - a fire on the jumped clock has a slot at or after ``pre_epoch + offset_s - interval_s``.

    The window therefore starts at ``post_epoch - offset_s + interval_s`` and ends at
    ``pre_epoch + offset_s - interval_s``. An empty or reversed bracket gives
    ``GapWindowUnmeasured``.
    """
    if bracket.post_epoch < bracket.pre_epoch:
        return GapWindowUnmeasured()
    start_epoch = bracket.post_epoch - bracket.offset_s + bracket.interval_s
    end_epoch = bracket.pre_epoch + bracket.offset_s - bracket.interval_s
    if end_epoch <= start_epoch:
        return GapWindowUnmeasured()
    return GapWindow(start_epoch=start_epoch, end_epoch=end_epoch)


@dataclass(frozen=True, slots=True)
class PostJumpSlotCounts:
    """Rows of each L19 schedule whose ``sent_at`` is at or after the post-jump floor."""

    latest: int
    catchup: int

    def reached(self, min_slots: int) -> bool:
        """Return whether both schedules hold at least ``min_slots`` post-jump rows. Pure."""
        return self.latest >= min_slots and self.catchup >= min_slots


def count_post_jump_slots(
    latest_rows: Sequence[ScheduleSlotRow],
    catchup_rows: Sequence[ScheduleSlotRow],
    *,
    post_jump_floor_epoch: float,
) -> PostJumpSlotCounts:
    """Count the rows of each schedule with ``sent_at >= post_jump_floor_epoch``. Pure.

    This is the measure that ``decide_l19_schedule_slot_verdict`` checks. A run counter is not:
    a pre-jump fire after the setup read also increments it.
    """
    return PostJumpSlotCounts(
        latest=analyze_schedule_slots(
            latest_rows,
            post_jump_floor_epoch=post_jump_floor_epoch,
        ).post_jump_slots,
        catchup=analyze_schedule_slots(
            catchup_rows,
            post_jump_floor_epoch=post_jump_floor_epoch,
        ).post_jump_slots,
    )


@dataclass(frozen=True, slots=True)
class PostJumpSlotsReached:
    """Both schedules held the required post-jump rows before the wait bound."""

    counts: PostJumpSlotCounts


@dataclass(frozen=True, slots=True)
class PostJumpSlotsTimedOut:
    """The wait bound passed; ``counts`` is the last successful read."""

    counts: PostJumpSlotCounts


@dataclass(frozen=True, slots=True)
class PostJumpSlotsUnread:
    """No slot-row read succeeded before the wait bound; ``error`` is the last read error."""

    error: str


type PostJumpSlotWaitResult = PostJumpSlotsReached | PostJumpSlotsTimedOut | PostJumpSlotsUnread


DOMAIN_SCHEDULE_FIRE_ID: Final = b'horsies:0.9:schedule_fire_id'
_SCHEDULE_SLOT_STATUS_BY_OUTCOME: Final = {1: 'COMPLETED', 2: 'FAILED', 3: 'CANCELLED', 4: 'EXPIRED'}


def schedule_slot_task_id(schedule_name: str, fire_time: datetime) -> str:
    """Deterministic schedule fire UUIDv7 for ``(schedule_name, fire_time)``. Pure.

    Mirrors ``try_mint_schedule_fire_id`` in ``core/src/core/history/identity/uuid7.rs``.
    """
    timestamp_ms = int(fire_time.timestamp() * 1000)
    ts_bytes = struct.pack('>q', timestamp_ms)
    hasher = hashlib.sha256()
    hasher.update(struct.pack('>Q', len(DOMAIN_SCHEDULE_FIRE_ID)))
    hasher.update(DOMAIN_SCHEDULE_FIRE_ID)
    hasher.update(struct.pack('>Q', 2))
    encoded = schedule_name.encode('utf-8')
    hasher.update(struct.pack('>Q', len(encoded)))
    hasher.update(encoded)
    hasher.update(struct.pack('>Q', len(ts_bytes)))
    hasher.update(ts_bytes)
    digest = hasher.digest()
    value = bytearray(16)
    value[0:6] = ts_bytes[2:8]
    value[6] = 0x70 | (digest[0] & 0x0F)
    value[7] = digest[1]
    value[8] = 0x80 | (digest[2] & 0x3F)
    value[9:16] = digest[3:10]
    return str(uuid.UUID(bytes=bytes(value)))


def fetch_schedule_slot_rows(
    db_url: str,
    *,
    schedule_name: str,
    task_name: str,
) -> tuple[ScheduleSlotRow, ...]:
    """Read every scheduled task run for ``task_name`` and compare its ID to the deterministic slot ID."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    t.id::text,
                    horsies.horsies_uuid_time(t.id) AS fire_time,
                    COALESCE(
                        CASE e.outcome
                            WHEN 1 THEN 'COMPLETED'
                            WHEN 2 THEN 'FAILED'
                            WHEN 3 THEN 'CANCELLED'
                            WHEN 4 THEN 'EXPIRED'
                        END,
                        'PENDING'
                    ) AS status
                FROM horsies.horsies_task_runs t
                JOIN horsies.horsies_task_names n ON n.task_name_id = t.task_name_id
                JOIN horsies.horsies_schedule_names sn ON sn.schedule_name_id = t.schedule_name_id
                LEFT JOIN horsies.horsies_task_run_ends e ON e.task_run_id = t.id
                WHERE n.name = %s
                  AND sn.name = %s
                  AND t.origin = 2
                ORDER BY fire_time ASC, t.id ASC
                """,
                (task_name, schedule_name),
            )
            raw_rows = cur.fetchall()
    return tuple(
        ScheduleSlotRow(
            task_id=str(row[0]),
            sent_at=row[1],
            status=str(row[2]),
            matches_deterministic_slot_id=str(row[0]) == schedule_slot_task_id(schedule_name, row[1]),
        )
        for row in raw_rows
    )
