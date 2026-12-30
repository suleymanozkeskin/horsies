"""The writes that a worker makes under a claim, made by a scenario with claim facts that it read before.

A worker that lost its claim (it froze and another worker replaced it) can still send such a write. When it runs again its
own liveness ends it within about 100 ms, so a scenario cannot rely on a late write of the worker itself. Each function here
calls the SQL function that the worker calls for the same write, with every value that the worker sends:

- `end_attempt`: the end of a queued attempt (`core/store/src/broker/terminalization.rs`). Its claim fence is in the function.
- `end_wake_up`: the end of a wake-up (`core/durable/src/durable/wake_up.rs`). Its claim fence is in the function.
- `release_attempt`: the release of a claim that reached no child process (`core/store/src/broker/claims.rs`). Its claim fence is
  in the function. A worker sends it for each claim that it holds at its stop, and for a claim that it held for more than
  180 s (`MAX_CLAIM_RENEW_AGE_MICROS` of core/model/src/core/defaults.rs).

The begin of an attempt is not here: it is a statement of the core, not an SQL function, so only a worker can send it.
- `end_inline_attempt`: the end of an inline step attempt. The worker checks the claim of its wake-up first, in the same
  transaction (`core/durable/src/durable/inline_step.rs`; `claim_fence_tests.rs` beside it observes that check).
  Here the second guard answers: recovery recorded an end of this attempt already.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Final, LiteralString

import psycopg
from psycopg import sql
from psycopg.rows import TupleRow

import perennial
from tests.ss_support import uuid_of

BODY_ENDED: Final = 19
"""`SeatEndCode::BodyEnded`: the body of the attempt returned."""
SUSPENDED: Final = 1
"""`SeatEndCode::Suspended`: the wake-up ended because the run waits."""


class ClaimState(Enum):
    """The state of a queue row that a worker holds."""

    CLAIMED = 2
    """Claimed, not begun."""
    BEGUN = 3


class WriteAnswer(Enum):
    """The answer of Perennial to a write under a claim."""

    APPLIED = 'APPLIED'
    ALREADY_APPLIED = 'ALREADY_APPLIED'
    RELEASED = 'RELEASED'
    STOP_REQUESTED = 'STOP_REQUESTED'
    SUSPENDED = 'SUSPENDED'
    LOST_CLAIM = 'LOST_CLAIM'
    """The row is held by another claim: the write changed nothing."""
    SOURCE_STATE_CONFLICT = 'SOURCE_STATE_CONFLICT'
    TASK_ABSENT = 'TASK_ABSENT'
    WAKE_UP_ABSENT = 'WAKE_UP_ABSENT'
    RUN_ABSENT = 'RUN_ABSENT'
    ALREADY_ENDED = 'ALREADY_ENDED'
    QUARANTINED = 'QUARANTINED'
    DEFECT = 'DEFECT'


@dataclass(frozen=True)
class AttemptClaim:
    """The claim of a queued attempt: the facts that its worker sends with each write of the attempt."""

    task_run_id: uuid.UUID
    retention_class_id: int
    state: ClaimState
    worker_id: int
    claim_generation: int
    attempt: int


@dataclass(frozen=True)
class InlineAttempt:
    """An inline step attempt that runs now: the facts that its worker sends with the end of the attempt."""

    task_run_id: uuid.UUID
    workflow_run_id: uuid.UUID
    retention_class_id: int
    task_name_id: int
    worker_id: int
    claim_generation: int
    attempt: int
    claimed_at: datetime
    began_at: datetime


@dataclass(frozen=True)
class WakeUpClaim:
    """The claim of a begun wake-up: the facts that its worker sends with the end of the wake-up."""

    workflow_run_id: uuid.UUID
    retention_class_id: int
    worker_id: int
    claim_generation: int


@dataclass(frozen=True)
class QueueRow:
    """The queue row of a task run, waiting or held. The claim lease is left out, because the worker renews it."""

    state: int
    worker_id: int | None
    claim_generation: int | None
    claimed_at: datetime | None
    begun_at: datetime | None
    due_at: datetime
    attempt: int
    claims: int


@dataclass(frozen=True)
class SeenRelease:
    """The answer to a release, and the queue row just before and just after it."""

    answer: WriteAnswer
    before: QueueRow
    after: QueueRow


def attempt_claim(url: str, run: perennial.AnyTaskRunRef) -> AttemptClaim:
    """The claim that holds the attempt of `run` now; a run whose attempt no worker holds fails."""
    claim = find_attempt_claim(url, run)
    assert claim is not None, f'no worker holds the attempt of {run.id}'
    return claim


def find_attempt_claim(url: str, run: perennial.AnyTaskRunRef) -> AttemptClaim | None:
    """The claim that holds the attempt of `run` now, or `None` while no worker holds it."""
    task_run_id = uuid_of(run)
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT retention_class_id, state, worker_id, claim_generation, attempt FROM perennial.perennial_attempt_queue'
            ' WHERE task_run_id = %s AND state IN (2, 3)',
            (task_run_id,),
        ).fetchone()
    if row is None:
        return None
    return AttemptClaim(
        task_run_id=task_run_id, retention_class_id=row[0], state=ClaimState(row[1]), worker_id=row[2],
        claim_generation=row[3], attempt=row[4],
    )


def wake_up_claim(url: str, run: perennial.AnyWorkflowRunRef) -> WakeUpClaim:
    """The claim that holds the begun wake-up of `run` now."""
    workflow_run_id = uuid_of(run)
    row = _one_row(
        url,
        'SELECT r.retention_class_id, q.worker_id, q.claim_generation FROM perennial.perennial_wake_up_queue q'
        ' JOIN perennial.perennial_workflow_runs r ON r.id = q.workflow_run_id'
        ' WHERE q.workflow_run_id = %s AND q.state = 2 AND r.wake_up_state = 2',
        (workflow_run_id,),
        what=f'the claim of the wake-up of {run.id}',
    )
    return WakeUpClaim(
        workflow_run_id=workflow_run_id, retention_class_id=row[0], worker_id=row[1], claim_generation=row[2]
    )


def inline_attempt(url: str, wake_up: WakeUpClaim, number: int) -> InlineAttempt:
    """Attempt `number` of the inline step that the wake-up of `wake_up` runs now."""
    row = _one_row(
        url,
        'SELECT s.task_run_id, t.task_name_id, s.inline_attempt_claimed_at, s.inline_attempt_began_at'
        ' FROM perennial.perennial_workflow_run_steps s JOIN perennial.perennial_task_runs t ON t.id = s.task_run_id'
        ' WHERE s.workflow_run_id = %s AND s.inline_attempt_claim_generation = %s',
        (wake_up.workflow_run_id, wake_up.claim_generation),
        what=f'the inline step that wake-up {wake_up.claim_generation} of {wake_up.workflow_run_id} runs',
    )
    return InlineAttempt(
        task_run_id=row[0], workflow_run_id=wake_up.workflow_run_id, retention_class_id=wake_up.retention_class_id,
        task_name_id=row[1], worker_id=wake_up.worker_id, claim_generation=wake_up.claim_generation, attempt=number,
        claimed_at=row[2], began_at=row[3],
    )


def end_attempt(url: str, claim: AttemptClaim) -> WriteAnswer:
    """The end of a queued attempt whose body returned with success, sent under `claim`."""
    return _answer(
        url,
        'SELECT write_status FROM perennial.perennial_end_task_run_batch(p_task_run_ids => ARRAY[%s::uuid],'
        ' p_retention_class_ids => ARRAY[%s::smallint], p_ended_bys => ARRAY[1::smallint],'
        ' p_outcomes => ARRAY[1::smallint], p_worker_ids => ARRAY[%s::integer],'
        ' p_claim_generations => ARRAY[%s::bigint], p_attempts => ARRAY[%s::smallint],'
        ' p_ended_hows => ARRAY[%s::smallint])',
        (
            claim.task_run_id, claim.retention_class_id, claim.worker_id, claim.claim_generation, claim.attempt,
            BODY_ENDED,
        ),
    )


def end_inline_attempt(url: str, attempt: InlineAttempt) -> WriteAnswer:
    """The end of an inline step attempt whose body returned with success, sent with the facts of `attempt`."""
    return _answer(
        url,
        'SELECT write_status FROM perennial.perennial_end_task_run_batch(p_task_run_ids => ARRAY[%s::uuid],'
        ' p_retention_class_ids => ARRAY[%s::smallint], p_ended_bys => ARRAY[1::smallint],'
        ' p_outcomes => ARRAY[1::smallint], p_worker_ids => ARRAY[%s::integer],'
        ' p_claim_generations => ARRAY[%s::bigint], p_attempts => ARRAY[%s::smallint],'
        ' p_ended_hows => ARRAY[%s::smallint], p_lookup_key_digests => ARRAY[false],'
        ' p_direct_invocations => ARRAY[2::smallint], p_direct_claimed_ats => ARRAY[%s::timestamptz],'
        ' p_direct_began_ats => ARRAY[%s::timestamptz], p_direct_task_name_ids => ARRAY[%s::integer],'
        ' p_direct_workflow_run_ids => ARRAY[%s::uuid])',
        (
            attempt.task_run_id, attempt.retention_class_id, attempt.worker_id, attempt.claim_generation,
            attempt.attempt, BODY_ENDED, attempt.claimed_at, attempt.began_at, attempt.task_name_id,
            attempt.workflow_run_id,
        ),
    )


def end_wake_up(url: str, claim: WakeUpClaim) -> WriteAnswer:
    """The end of a wake-up whose run waits, sent under `claim`."""
    return _answer(
        url,
        'SELECT perennial.perennial_release_wake_up(%s::uuid, %s::smallint, %s::integer, %s::bigint, %s::smallint)',
        (claim.workflow_run_id, claim.retention_class_id, claim.worker_id, claim.claim_generation, SUSPENDED),
    )


def release_function(url: str) -> str:
    """The SQL function with which a worker gives back a claim that reached no child process. A core that has no
    `perennial_release_unreached_attempt` uses `perennial_release_attempt`."""
    (has_newer,) = _one_row(
        url, "SELECT to_regproc('perennial.perennial_release_unreached_attempt') IS NOT NULL", (), what='the release function'
    )
    return 'perennial_release_unreached_attempt' if has_newer else 'perennial_release_attempt'


def release_attempt(url: str, claim: AttemptClaim) -> SeenRelease:
    """The release of a claim that reached no child process, with no delay, sent under `claim`. One transaction holds the
    queue row from the first read to the second one, so no other write comes between them."""
    release = sql.SQL('SELECT perennial.{}(%s::uuid, %s::integer, %s::bigint, NULL)').format(
        sql.Identifier(release_function(url))
    )
    with psycopg.connect(url) as connection:
        before = _held_queue_row(connection, claim.task_run_id)
        answer = connection.execute(release, (claim.task_run_id, claim.worker_id, claim.claim_generation)).fetchone()
        after = _held_queue_row(connection, claim.task_run_id)
    assert answer is not None, 'the release gave no answer'
    return SeenRelease(answer=WriteAnswer(answer[0]), before=before, after=after)


def _held_queue_row(connection: psycopg.Connection[TupleRow], task_run_id: uuid.UUID) -> QueueRow:
    """The queue row of `task_run_id`, locked until the transaction of `connection` ends."""
    row = connection.execute(
        'SELECT state, worker_id, claim_generation, claimed_at, begun_at, due_at, attempt, claims'
        ' FROM perennial.perennial_attempt_queue WHERE task_run_id = %s FOR UPDATE',
        (task_run_id,),
    ).fetchone()
    assert row is not None, f'the queue holds no row of {task_run_id}'
    return QueueRow(
        state=row[0], worker_id=row[1], claim_generation=row[2], claimed_at=row[3], begun_at=row[4], due_at=row[5],
        attempt=row[6], claims=row[7],
    )


def _answer(url: str, statement: LiteralString, values: tuple[object, ...]) -> WriteAnswer:
    return WriteAnswer(_one_row(url, statement, values, what='the answer of the write')[0])


def _one_row(url: str, statement: LiteralString, values: tuple[object, ...], *, what: str) -> TupleRow:
    """The one row that `statement` gives; each caller names its columns and their types in its statement."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(statement, values).fetchall()
    assert len(rows) == 1, f'{what}: {len(rows)} rows, expected 1'
    return rows[0]
