"""Helpers for ``libfaketime`` PostgreSQL clock stepping and schedule-slot auditing (L19)."""

from __future__ import annotations

import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

import psycopg

FAKETIME_RC_FILENAME: Final = 'l19_faketime.rc'
REINIT_FAKETIME_MARKER: Final = '.tier2_reinit_faketime'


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


@dataclass(frozen=True, slots=True)
class ScheduleSlotRow:
    """One scheduled task row observed across ``horsies_tasks`` and ``horsies_task_history``."""

    task_id: str
    sent_at: datetime
    status: str
    matches_deterministic_slot_id: bool


@dataclass(frozen=True, slots=True)
class ScheduleSlotAudit:
    """Pure slot-uniqueness and completion audit for one schedule."""

    total_rows: int
    unique_task_ids: int
    unique_slot_timestamps: int
    duplicate_task_ids: int
    duplicate_slot_timestamps: int
    mismatched_slot_ids: int
    non_completed_rows: int
    earliest_slot_epoch: float | None
    latest_slot_epoch: float | None
    post_jump_slots: int


def analyze_schedule_slots(
    rows: Sequence[ScheduleSlotRow],
    *,
    post_jump_floor_epoch: float | None = None,
) -> ScheduleSlotAudit:
    """Compute slot uniqueness, deterministic ID match, and completion counts. Pure."""
    task_ids = [r.task_id for r in rows]
    slot_epochs = [r.sent_at.timestamp() for r in rows]
    slot_iso = [r.sent_at.isoformat() for r in rows]

    unique_ids = len(set(task_ids))
    unique_slots = len(set(slot_iso))
    mismatched = sum(1 for r in rows if not r.matches_deterministic_slot_id)
    non_completed = sum(1 for r in rows if r.status != 'COMPLETED')
    post_jump = (
        sum(1 for ts in slot_epochs if ts >= post_jump_floor_epoch)
        if post_jump_floor_epoch is not None
        else 0
    )
    return ScheduleSlotAudit(
        total_rows=len(rows),
        unique_task_ids=unique_ids,
        unique_slot_timestamps=unique_slots,
        duplicate_task_ids=len(rows) - unique_ids,
        duplicate_slot_timestamps=len(rows) - unique_slots,
        mismatched_slot_ids=mismatched,
        non_completed_rows=non_completed,
        earliest_slot_epoch=min(slot_epochs) if slot_epochs else None,
        latest_slot_epoch=max(slot_epochs) if slot_epochs else None,
        post_jump_slots=post_jump,
    )


def fetch_schedule_slot_rows(
    db_url: str,
    *,
    schedule_name: str,
    task_name: str,
) -> tuple[ScheduleSlotRow, ...]:
    """Read every live + history task row for ``task_name`` and compare its ID to ``horsies_schedule_slot_task_id``."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    t.id::text,
                    t.sent_at,
                    t.status,
                    (t.id = horsies_schedule_slot_task_id(%s, t.sent_at)) AS id_matches
                FROM horsies_tasks t
                WHERE t.task_name = %s
                UNION ALL
                SELECT
                    h.task_id::text,
                    h.sent_at,
                    h.status,
                    (h.task_id = horsies_schedule_slot_task_id(%s, h.sent_at)) AS id_matches
                FROM horsies_task_history h
                WHERE h.task_name = %s
                ORDER BY 2 ASC, 1 ASC
                """,
                (schedule_name, task_name, schedule_name, task_name),
            )
            raw_rows = cur.fetchall()
    return tuple(
        ScheduleSlotRow(
            task_id=str(row[0]),
            sent_at=row[1],
            status=str(row[2]),
            matches_deterministic_slot_id=bool(row[3]),
        )
        for row in raw_rows
    )
