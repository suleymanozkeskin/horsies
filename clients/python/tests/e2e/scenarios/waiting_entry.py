"""The queue entry of a task run that waits for a claim, read from the Perennial tables of the scenario database."""

from __future__ import annotations

from datetime import datetime
from typing import Final

import psycopg

import perennial
from tests.ss_support import uuid_of

WAITING: Final = 1
"""The state of a queue entry that waits for a claim (`perennial_attempt_queue.state` in core/store/baseline/0001_schema.sql)."""


def waiting_since(url: str, run: perennial.AnyTaskRunRef, attempt: int) -> datetime | None:
    """The due time of the queue entry of `run` while its attempt `attempt` waits for a claim; `None` while it does not wait."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT due_at FROM perennial.perennial_attempt_queue WHERE task_run_id = %s AND attempt = %s AND state = %s',
            (uuid_of(run), attempt, WAITING),
        ).fetchone()
    if row is None:
        return None
    due_at = row[0]
    assert isinstance(due_at, datetime), due_at
    return due_at


def waiting_due_at(url: str, run: perennial.AnyTaskRunRef, attempt: int = 1) -> datetime:
    """The due time of the queue entry of `run`, whose attempt `attempt` waits for a claim. A run that does not wait fails."""
    due_at = waiting_since(url, run, attempt)
    assert due_at is not None, f'attempt {attempt} of {run.id} does not wait for a claim'
    return due_at
