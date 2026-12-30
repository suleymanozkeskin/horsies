"""Observables and verdict of the L55 rows: an asynchronous failover loses the end of attempts, and their worker lives on."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Final

import psycopg

import perennial

from faults.tier1.app.config import ProfileTiming
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    Tier2VerdictDecision,
    Tier2VerdictReason,
    lost_attempt_end_wait_s,
)

DB_CONNECT_TIMEOUT_S: Final = 5
BEGUN_STATES: Final = (3, 5)

INLINE_LABEL: Final = 'inline'
"""The label of the inline step of the rows, which its body returns."""

LOST_END_CODE: Final = perennial.BuiltInCode.ATTEMPT_LOST_NOT_HELD_BY_WORKER
"""The code of an attempt that its living worker does not hold."""


@dataclass(frozen=True, slots=True)
class WorkerRow:
    """The row of a worker in ``perennial_workers``."""

    beat_count: int
    declared_dead: bool
    stopped: bool


@dataclass(frozen=True, slots=True)
class TaskEnd:
    """The end of a task run: its error code (none for a success) and its last attempt."""

    code: str | None
    final_attempt: int | None
    ended_epoch: float


def read_begun_runs(db_url: str, worker_id: int) -> frozenset[str]:
    """The task runs whose attempts the database shows as begun by ``worker_id``."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=DB_CONNECT_TIMEOUT_S) as conn:
        rows = conn.execute(
            'SELECT task_run_id::text FROM perennial.perennial_attempt_queue WHERE worker_id = %s AND state = ANY(%s)',
            (worker_id, list(BEGUN_STATES)),
        ).fetchall()
    return frozenset(str(row[0]) for row in rows)


def read_open_turns(db_url: str, worker_id: int) -> int:
    """How many turns of workflow runs the database gives to ``worker_id``."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=DB_CONNECT_TIMEOUT_S) as conn:
        row = conn.execute(
            'SELECT count(*) FROM perennial.perennial_wake_up_queue WHERE worker_id = %s',
            (worker_id,),
        ).fetchone()
    return 0 if row is None else int(row[0])


def read_worker_row(db_url: str, worker_id: int) -> WorkerRow | None:
    """The row of ``worker_id``, or none when the database does not know the worker."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=DB_CONNECT_TIMEOUT_S) as conn:
        row = conn.execute(
            'SELECT beat_count, dead_at IS NOT NULL, stopped_at IS NOT NULL FROM perennial.perennial_workers WHERE worker_id = %s',
            (worker_id,),
        ).fetchone()
    return None if row is None else WorkerRow(int(row[0]), bool(row[1]), bool(row[2]))


def read_task_end(db_url: str, task_run_id: str) -> TaskEnd | None:
    """The end of ``task_run_id``, or none while the run is open."""
    with psycopg.connect(db_url, autocommit=True, connect_timeout=DB_CONNECT_TIMEOUT_S) as conn:
        row = conn.execute(
            'SELECT c.code, e.final_attempt, extract(epoch FROM e.ended_at)::float8 '
            'FROM perennial.perennial_task_run_ends e '
            'LEFT JOIN perennial.perennial_error_codes c USING (error_code_id) WHERE e.task_run_id = %s::uuid',
            (task_run_id,),
        ).fetchone()
    if row is None:
        return None
    return TaskEnd(
        code=None if row[0] is None else str(row[0]),
        final_attempt=None if row[1] is None else int(row[1]),
        ended_epoch=float(row[2]),
    )


def wait_for_beats(db_url: str, worker_id: int, *, beats: int, timeout_s: float) -> bool:
    """Whether ``worker_id`` writes ``beats`` more beats into ``db_url`` within ``timeout_s``."""
    deadline = time.monotonic() + timeout_s
    first: int | None = None
    while time.monotonic() < deadline:
        try:
            row = read_worker_row(db_url, worker_id)
        except psycopg.Error:
            row = None
        if row is not None and not row.declared_dead:
            first = row.beat_count if first is None else first
            if row.beat_count >= first + beats:
                return True
        time.sleep(0.2)
    return False


def lost_end_wait_s(timing: ProfileTiming) -> float:
    """How long a row waits for the ends, in seconds. Pure.

    It is the time after which a reaper has ended the attempts of a dead worker. An attempt that is still open then is
    not ended by anybody.
    """
    return lost_attempt_end_wait_s(timing)


@dataclass(frozen=True, slots=True)
class LostEndObservation:
    """What one L55 row saw."""

    setup_error: str | None
    post_fault_error: str | None
    ends_are_lost: bool
    """Whether the row cuts the replication before the bodies end; false in the known good row."""
    worker_stops: bool
    """Whether the row stops the worker after the failover."""
    completed_before_failover: bool
    begun_on_new_primary: int
    """The staged attempts that the new primary shows as begun by the worker before the worker reached it."""
    staged: int
    worker_same_process: bool
    worker_beats_on_new_primary: bool
    no_retry_code: str | None
    retry_completed: bool
    retry_body_runs: int
    next_capped_completed: bool
    workflow_ended: bool
    inline_turn_on_new_primary: bool
    """Whether the new primary shows the turn of the inline step open and held by the worker."""
    inline_output: str | None
    """What the durable function returned: the label of its inline step, or the code of its failure."""
    inline_body_runs: int
    running_body_completed: bool
    running_body_runs: int
    begun_at_stop: int
    """The staged attempts that were still begun right before the stop: the stop has something to end."""
    worker_row_stopped: bool
    begun_left: int
    healed_after_s: float | None


def _fault_fired(obs: LostEndObservation) -> bool:
    """Whether the row reached the state that it tests. Pure."""
    begun = obs.staged if obs.ends_are_lost else 0
    return (
        obs.completed_before_failover
        and obs.begun_on_new_primary == begun
        and obs.worker_same_process
        and obs.worker_beats_on_new_primary
        and obs.inline_turn_on_new_primary == obs.ends_are_lost
        and (not obs.worker_stops or obs.begun_at_stop == obs.staged)
    )


def _ends_are_right(obs: LostEndObservation) -> bool:
    """Whether every staged run ended as wanted. Pure."""
    return (
        obs.no_retry_code == (LOST_END_CODE.value if obs.ends_are_lost else None)
        and obs.retry_completed
        and obs.retry_body_runs == (2 if obs.ends_are_lost else 1)
        and obs.next_capped_completed
        and obs.workflow_ended
        and obs.inline_output == (LOST_END_CODE.value if obs.ends_are_lost else INLINE_LABEL)
        and obs.inline_body_runs == 1
        and obs.begun_left == 0
    )


def decide_lost_end_verdict(obs: LostEndObservation) -> Tier2VerdictDecision:
    """The verdict of an L55 row. Pure.

    INCONCLUSIVE when the fault did not fire. RED when an attempt whose end was lost stays open, when an attempt that
    still runs is ended, or when the worker that stops leaves its row live.
    """
    if obs.setup_error is not None:
        return Tier2VerdictDecision(Verdict.SETUP_FAILED, Tier2VerdictReason.SETUP_FAILED.value)
    if obs.post_fault_error is not None:
        return Tier2VerdictDecision(Verdict.INCONCLUSIVE, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value)
    proof = (
        f'completed_before={obs.completed_before_failover}, begun_on_new_primary={obs.begun_on_new_primary}/{obs.staged}, '
        f'worker=same_process:{obs.worker_same_process}/beats:{obs.worker_beats_on_new_primary}, '
        f'no_retry_code={obs.no_retry_code}, retry=completed:{obs.retry_completed}/bodies:{obs.retry_body_runs}, '
        f'next_capped={obs.next_capped_completed}, workflow_ended={obs.workflow_ended}, '
        f'inline=turn_on_new_primary:{obs.inline_turn_on_new_primary}/output:{obs.inline_output}/bodies:{obs.inline_body_runs}, '
        f'running_body=completed:{obs.running_body_completed}/bodies:{obs.running_body_runs}, '
        f'stop=begun:{obs.begun_at_stop}/row_stopped:{obs.worker_row_stopped}, begun_left={obs.begun_left}, '
        f'healed_after_s={obs.healed_after_s}'
    )
    if not _fault_fired(obs):
        return Tier2VerdictDecision(
            Verdict.INCONCLUSIVE,
            Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN.value,
            fault_proof=proof,
        )
    running_is_right = obs.worker_stops or (obs.running_body_completed and obs.running_body_runs == 1)
    stop_is_right = not obs.worker_stops or obs.worker_row_stopped
    if _ends_are_right(obs) and running_is_right and stop_is_right:
        return Tier2VerdictDecision(Verdict.GREEN, Tier2VerdictReason.ALL_CHECKS_PASSED.value, fault_proof=proof)
    return Tier2VerdictDecision(Verdict.RED, Tier2VerdictReason.PRODUCT_DEFECT.value, fault_proof=proof)
