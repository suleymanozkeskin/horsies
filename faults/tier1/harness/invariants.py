"""Shared durability invariant checker executed after every fault row.

The checker reads the redesigned v5.7 fact tables through schema-qualified SQL and the public app where needed:

1. Single task end: each task run has zero rows in ``horsies_attempt_queue`` and exactly one row in
   ``horsies_task_run_ends``.
2. Dense bounded attempts: attempts per task run are at most ``max_attempts`` and numbered ``1..N`` across
   ``horsies_attempt_queue``, ``horsies_task_run_superseded_attempts`` and ``horsies_task_run_ends``.
3. External fence safety: at most one commit per task run in the external fenced table, matching its state row.
4. Workflow completion: no ended workflow run keeps a wake-up queue row or an open step attempt entry; no active
   workflow run with no work stays without a wake-up queue row; expected workflow runs are terminal.
5. Closed worker exit codes: every worker exit code is in the redesigned 0..5 set.
6. Key, schedule and REFUSE limit uniqueness: keyed calls resolve to one run; schedule fire IDs are unique; every
   REFUSE limit holds at most ``max_open`` places and writes zero waiter rows.
7. Feed density: ``horsies_feed_events`` positions are dense from ``max(1, dropped_below)`` to
   ``next_position - 1`` and each writing transaction owns one contiguous block.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Final, assert_never
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from horsies import (
    AsyncHorsies,
    DurableRunRef,
    GraphRunRef,
    Ok,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)

CLEAN_STOP_EXIT_CODES: Final[frozenset[int]] = frozenset({0})
FAIL_CLOSED_EXIT_CODES: Final[frozenset[int]] = frozenset({1, 2, 3, 4, 5})
DOCUMENTED_WORKER_EXIT_CODES: Final[frozenset[int]] = frozenset({0, 1, 2, 3, 4, 5})
SIGKILL_EXIT_CODE: Final = 137
BOOT_REFUSED_EXIT_CODE: Final = 1


class HarnessCheckError(RuntimeError):
    """Raised when an invariant check itself cannot read the fact tables."""


class ExitExpectation(str, Enum):
    """Allowed worker exit code set for a specific observed stop."""

    CLEAN_STOP = 'CLEAN_STOP'
    FAIL_CLOSED = 'FAIL_CLOSED'
    CLEAN_OR_FAIL_CLOSED = 'CLEAN_OR_FAIL_CLOSED'
    INJECTED_SIGKILL = 'INJECTED_SIGKILL'
    BOOT_REFUSED = 'BOOT_REFUSED'


@dataclass(frozen=True, slots=True)
class WorkerExitObservation:
    service: str
    exit_code: int
    expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED


@dataclass(frozen=True, slots=True)
class KeyedSendCheck:
    key_label: str
    observed_task_ids: tuple[str, ...]
    replay_probe: Callable[[], Awaitable[str]] | None = None


@dataclass(frozen=True, slots=True)
class TaskAttemptRow:
    task_run_id: str
    max_attempts: int
    attempts: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class WorkflowStateRow:
    workflow_id: str
    ended: bool


@dataclass(frozen=True, slots=True)
class ScheduleFireFact:
    schedule_name: str
    last_subject_id: str | None
    fire_count: int
    subject_found: bool


@dataclass(frozen=True, slots=True)
class FeedDensityFacts:
    dropped_below: int
    next_position: int
    position_count: int
    min_position: int
    max_position: int
    outside_position_count: int
    distinct_xact_count: int
    xact_group_count: int


@dataclass(slots=True)
class InvariantReport:
    checked_task_count: int = 0
    checked_workflow_count: int = 0
    checked_fenced_task_count: int = 0
    checked_worker_exit_count: int = 0
    checked_keyed_send_count: int = 0
    checked_schedule_count: int = 0
    checked_feed_event_count: int = 0
    violations: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.violations) == 0


def _db_id_of(value: object) -> str:
    """Return the database UUID text of an old UUID text or a new public run id."""
    if isinstance(value, (TaskRunRef, DurableRunRef, GraphRunRef)):
        return str(value.id._uuid)  # pyright: ignore[reportPrivateUsage]
    if isinstance(value, (TaskRunId, WorkflowRunId)):
        return str(value._uuid)  # pyright: ignore[reportPrivateUsage]
    text = str(value)
    try:
        return str(UUID(text))
    except ValueError:
        pass
    parsed_task = TaskRunId.parse(text)
    if isinstance(parsed_task, Ok):
        return str(parsed_task.value._uuid)  # pyright: ignore[reportPrivateUsage]
    parsed_workflow = WorkflowRunId.parse(text)
    if isinstance(parsed_workflow, Ok):
        return str(parsed_workflow.value._uuid)  # pyright: ignore[reportPrivateUsage]
    raise HarnessCheckError(f'{value!r} is neither a UUID nor a public TaskRunId or WorkflowRunId text')


def check_worker_exits(worker_exits: Sequence[WorkerExitObservation]) -> list[str]:
    """Validate observed worker exit codes against invariant 5. Pure."""
    violations: list[str] = []
    for obs in worker_exits:
        match obs.expectation:
            case ExitExpectation.CLEAN_STOP:
                if obs.exit_code not in CLEAN_STOP_EXIT_CODES:
                    violations.append(
                        f'INV-5 clean stop for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {sorted(CLEAN_STOP_EXIT_CODES)})',
                    )
            case ExitExpectation.FAIL_CLOSED:
                if obs.exit_code not in FAIL_CLOSED_EXIT_CODES:
                    violations.append(
                        f'INV-5 fail-closed exit for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {sorted(FAIL_CLOSED_EXIT_CODES)})',
                    )
            case ExitExpectation.CLEAN_OR_FAIL_CLOSED:
                if obs.exit_code not in DOCUMENTED_WORKER_EXIT_CODES:
                    violations.append(
                        f'INV-5 undocumented exit code for {obs.service!r}: exit_code={obs.exit_code} '
                        f'(documented={sorted(DOCUMENTED_WORKER_EXIT_CODES)})',
                    )
            case ExitExpectation.INJECTED_SIGKILL:
                if obs.exit_code != SIGKILL_EXIT_CODE:
                    violations.append(
                        f'INV-5 injected SIGKILL for {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {SIGKILL_EXIT_CODE})',
                    )
            case ExitExpectation.BOOT_REFUSED:
                if obs.exit_code != BOOT_REFUSED_EXIT_CODE:
                    violations.append(
                        f'INV-5 refused start of {obs.service!r} produced exit_code={obs.exit_code} '
                        f'(expected {BOOT_REFUSED_EXIT_CODE})',
                    )
            case unreachable:
                assert_never(unreachable)
    for obs in worker_exits:
        if obs.exit_code < 0 and obs.expectation is not ExitExpectation.INJECTED_SIGKILL:
            violations.append(f'INV-5 worker {obs.service!r} has negative exit code={obs.exit_code}')
    return violations


def evaluate_inv1_task_ends(
    *,
    duplicate_end_counts: Sequence[tuple[str, int]],
    live_attempt_queue_ids: Sequence[str],
    expected_end_counts: Sequence[tuple[str, int]],
) -> list[str]:
    """Pure evaluator for INV-1 single task end rules."""
    violations: list[str] = []
    for tid, count in duplicate_end_counts:
        violations.append(f'INV-1 duplicate task_run_ends rows for task_run_id={tid} (count={count})')
    for tid in live_attempt_queue_ids:
        violations.append(f'INV-1 ended task_run_id={tid} still has a horsies_attempt_queue row')
    for label, count in expected_end_counts:
        if count != 1:
            violations.append(f'INV-1 expected task_id={label} has {count} task_run_ends rows (expected 1)')
    return violations


def evaluate_inv2_attempts(rows: Sequence[TaskAttemptRow]) -> list[str]:
    """Pure evaluator for INV-2 bounded dense attempt numbers."""
    violations: list[str] = []
    for row in rows:
        attempts = list(row.attempts)
        if len(attempts) > row.max_attempts:
            violations.append(
                f'INV-2 task_id={row.task_run_id} recorded {len(attempts)} attempts > max_attempts ({row.max_attempts})',
            )
        expected_dense = list(range(1, len(attempts) + 1))
        if attempts != expected_dense:
            violations.append(
                f'INV-2 task_id={row.task_run_id} attempts {attempts} are not dense 1..N (expected {expected_dense})',
            )
    return violations


def evaluate_inv3_fenced_commits(
    *,
    commit_counts: Sequence[tuple[str, int, Sequence[int]]],
    mismatch_rows: Sequence[tuple[str, int, int | None]],
) -> list[str]:
    """Pure evaluator for INV-3 external fenced write uniqueness."""
    violations: list[str] = []
    for task_id, count, attempts in commit_counts:
        if count > 1:
            violations.append(
                f'INV-3 fenced table double-write for task_id={task_id}: count={count}, attempts={list(attempts)}',
            )
    for task_id, attempt, committed in mismatch_rows:
        violations.append(
            f'INV-3 fenced commit mismatch for task_id={task_id}: '
            f'committed row attempt={attempt} vs state committed_attempt={committed}',
        )
    return violations


def evaluate_inv4_workflows(
    *,
    ended_runs_with_wake_up_queue: Sequence[str],
    ended_runs_with_open_step_entries: Sequence[str],
    open_runs_without_work: Sequence[str],
    expected_workflow_states: Sequence[WorkflowStateRow],
) -> list[str]:
    """Pure evaluator for INV-4 workflow completion and zero orphan open work."""
    violations: list[str] = []
    for wf_id in ended_runs_with_wake_up_queue:
        violations.append(f'INV-4 ended workflow {wf_id} still has a horsies_wake_up_queue row')
    for wf_id in ended_runs_with_open_step_entries:
        violations.append(f'INV-4 ended workflow {wf_id} still has an open step entry in horsies_attempt_queue')
    for wf_id in open_runs_without_work:
        violations.append(f'INV-4 open workflow {wf_id} has no work and no queued wake-up')
    for row in expected_workflow_states:
        if not row.ended:
            violations.append(f'INV-4 expected workflow {row.workflow_id} is not ended')
    return violations


def evaluate_inv6_keyed_and_schedules(
    *,
    keyed_results: Sequence[tuple[str, Sequence[str], str | None]],
    schedules: Sequence[ScheduleFireFact],
    duplicate_fire_runs: Sequence[tuple[str, str, int]],
    refuse_limit_holders: Sequence[tuple[str, int, int]],
    refuse_limit_waiters: Sequence[tuple[str, int]],
) -> list[str]:
    """Pure evaluator for INV-6 keyed calls, schedules and REFUSE limits."""
    violations: list[str] = []
    for key_label, observed_ids, replayed_id in keyed_results:
        distinct_ids = sorted(set(observed_ids))
        if len(distinct_ids) != 1:
            violations.append(
                f'INV-6 keyed send {key_label!r} produced {len(distinct_ids)} distinct task ids: {distinct_ids}',
            )
            continue
        if replayed_id is not None and replayed_id != distinct_ids[0]:
            violations.append(
                f'INV-6 keyed send {key_label!r} replay returned task_id={replayed_id} '
                f'(expected {distinct_ids[0]})',
            )
    for sched in schedules:
        if sched.last_subject_id is None:
            continue
        if sched.fire_count < 1:
            violations.append(
                f'INV-6 schedule {sched.schedule_name!r} has last subject {sched.last_subject_id} '
                f'but fire_count={sched.fire_count}',
            )
        if not sched.subject_found:
            violations.append(
                f'INV-6 schedule {sched.schedule_name!r} last subject {sched.last_subject_id} '
                'was not found in the task or workflow runs',
            )
    for schedule_name, fire_id, count in duplicate_fire_runs:
        violations.append(
            f'INV-6 schedule {schedule_name!r} has {count} runs for fire id {fire_id} (expected 1)',
        )
    for limit_name, holders, max_open in refuse_limit_holders:
        if holders > max_open:
            violations.append(
                f'INV-6 REFUSE limit {limit_name!r} holds {holders} places > max_open ({max_open})',
            )
    for limit_name, waiter_count in refuse_limit_waiters:
        if waiter_count != 0:
            violations.append(
                f'INV-6 REFUSE limit {limit_name!r} has {waiter_count} waiter rows (expected 0)',
            )
    return violations


def evaluate_inv7_feed_density(facts: FeedDensityFacts) -> list[str]:
    """Pure evaluator for INV-7 dense feed positions and contiguous transaction blocks."""
    violations: list[str] = []
    if facts.dropped_below < 1 or facts.next_position < facts.dropped_below:
        violations.append(
            f'INV-7 feed counter invalid: dropped_below={facts.dropped_below}, next_position={facts.next_position}',
        )
        return violations
    start = max(1, facts.dropped_below)
    expected_count = facts.next_position - start
    if facts.outside_position_count != 0:
        violations.append(
            f'INV-7 {facts.outside_position_count} feed events lie outside '
            f'[{start}, {facts.next_position})',
        )
    if facts.position_count != expected_count:
        violations.append(
            f'INV-7 feed has {facts.position_count} events from position {start} '
            f'(expected {expected_count} to next_position={facts.next_position})',
        )
    if expected_count > 0 and (facts.min_position != start or facts.max_position != facts.next_position - 1):
        violations.append(
            f'INV-7 feed position range [{facts.min_position}, {facts.max_position}] '
            f'does not equal [{start}, {facts.next_position - 1}]',
        )
    if facts.distinct_xact_count != facts.xact_group_count:
        violations.append(
            f'INV-7 feed transactions are not contiguous: {facts.distinct_xact_count} distinct '
            f'xact_id values in {facts.xact_group_count} blocks',
        )
    return violations


def _read_task_attempt_rows(cur: psycopg.Cursor[Any]) -> list[TaskAttemptRow]:
    cur.execute(
        """
        WITH attempts AS (
            SELECT task_run_id, attempt
            FROM horsies.horsies_attempt_queue
            UNION ALL
            SELECT task_run_id, attempt
            FROM horsies.horsies_task_run_superseded_attempts
            UNION ALL
            SELECT task_run_id, final_attempt AS attempt
            FROM horsies.horsies_task_run_ends
            WHERE final_attempt IS NOT NULL
        ),
        grouped AS (
            SELECT task_run_id, array_agg(attempt ORDER BY attempt) AS values
            FROM attempts
            GROUP BY task_run_id
        )
        SELECT t.id::text AS task_run_id, t.max_attempts,
               COALESCE(g.values, ARRAY[]::smallint[]) AS attempts
        FROM horsies.horsies_task_runs t
        LEFT JOIN grouped g ON g.task_run_id = t.id
        ORDER BY t.id
        """,
    )
    return [
        TaskAttemptRow(
            task_run_id=str(row['task_run_id']),
            max_attempts=int(row['max_attempts']),
            attempts=tuple(int(value) for value in row['attempts']),
        )
        for row in cur.fetchall()
    ]


def _read_inv4_facts(cur: psycopg.Cursor[Any]) -> tuple[list[str], list[str], list[str]]:
    cur.execute(
        """
        SELECT w.id::text AS workflow_id
        FROM horsies.horsies_workflow_runs w
        WHERE w.state BETWEEN 7 AND 10
          AND EXISTS (SELECT 1 FROM horsies.horsies_wake_up_queue q WHERE q.workflow_run_id = w.id)
        ORDER BY w.id
        """,
    )
    ended_with_queue = [str(row['workflow_id']) for row in cur.fetchall()]
    cur.execute(
        """
        SELECT DISTINCT w.id::text AS workflow_id
        FROM horsies.horsies_workflow_runs w
        JOIN horsies.horsies_attempt_queue a ON a.workflow_run_id = w.id
        JOIN horsies.horsies_task_runs t
          ON t.id = a.task_run_id
         AND t.retention_class_id = a.retention_class_id
         AND t.origin = 4
        WHERE w.state BETWEEN 7 AND 10
        ORDER BY w.id
        """,
    )
    ended_with_steps = [str(row['workflow_id']) for row in cur.fetchall()]
    cur.execute(
        """
        SELECT w.id::text AS workflow_id
        FROM horsies.horsies_workflow_runs w
        WHERE w.state BETWEEN 1 AND 6
          AND w.pause_reason IS NULL
          AND w.quarantine_reason IS NULL
          AND w.open_steps = 0
          AND w.wake_up_state = 1
          AND NOT EXISTS (SELECT 1 FROM horsies.horsies_wake_up_queue q WHERE q.workflow_run_id = w.id)
        ORDER BY w.id
        """,
    )
    open_without_work = [str(row['workflow_id']) for row in cur.fetchall()]
    return ended_with_queue, ended_with_steps, open_without_work


def _read_inv7_facts(cur: psycopg.Cursor[Any]) -> FeedDensityFacts:
    cur.execute('SELECT dropped_below, next_position FROM horsies.horsies_feed_counter')
    counter_rows = cur.fetchall()
    if len(counter_rows) != 1:
        raise HarnessCheckError(f'INV-7 horsies_feed_counter has {len(counter_rows)} rows (expected 1)')
    dropped_below = int(counter_rows[0]['dropped_below'])
    next_position = int(counter_rows[0]['next_position'])
    if dropped_below < 1 or next_position < dropped_below:
        return FeedDensityFacts(
            dropped_below=dropped_below,
            next_position=next_position,
            position_count=0,
            min_position=0,
            max_position=0,
            outside_position_count=0,
            distinct_xact_count=0,
            xact_group_count=0,
        )
    start = max(1, dropped_below)
    cur.execute(
        """
        SELECT COUNT(*)::bigint AS total_count,
               COALESCE(MIN(position), 0)::bigint AS min_position,
               COALESCE(MAX(position), 0)::bigint AS max_position,
               COUNT(*) FILTER (WHERE position < %s OR position >= %s)::bigint AS outside_count
        FROM horsies.horsies_feed_events
        """,
        (start, next_position),
    )
    row = cur.fetchone()
    assert row is not None
    cur.execute('SELECT COUNT(DISTINCT xact_id)::bigint AS distinct_xacts FROM horsies.horsies_feed_events')
    distinct_row = cur.fetchone()
    assert distinct_row is not None
    cur.execute(
        """
        WITH ordered AS (
            SELECT xact_id, LAG(xact_id) OVER (ORDER BY position) AS previous_xact
            FROM horsies.horsies_feed_events
        )
        SELECT COUNT(*)::bigint AS groups
        FROM ordered
        WHERE previous_xact IS NULL OR previous_xact <> xact_id
        """,
    )
    group_row = cur.fetchone()
    assert group_row is not None
    return FeedDensityFacts(
        dropped_below=dropped_below,
        next_position=next_position,
        position_count=int(row['total_count']),
        min_position=int(row['min_position']),
        max_position=int(row['max_position']),
        outside_position_count=int(row['outside_count']),
        distinct_xact_count=int(distinct_row['distinct_xacts']),
        xact_group_count=int(group_row['groups']),
    )


async def check_all_invariants(
    app: AsyncHorsies,
    db_url: str,
    *,
    expected_task_ids: Sequence[object] | None = None,
    expected_workflow_ids: Sequence[object] | None = None,
    allow_live_task_ids: set[str] | None = None,
    worker_exits: Sequence[WorkerExitObservation] = (),
    keyed_send_checks: Sequence[KeyedSendCheck] = (),
    reaper_settle_s: float = 0.0,
) -> InvariantReport:
    """Run all seven shared invariants and return an ``InvariantReport``."""
    _ = app
    _ = allow_live_task_ids
    if reaper_settle_s > 0.0:
        await asyncio.sleep(reaper_settle_s)

    report = InvariantReport()
    expected_task_ids_seq = list(expected_task_ids or ())
    expected_workflow_ids_seq = list(expected_workflow_ids or ())

    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_run_id::text AS task_run_id, COUNT(*)::int AS cnt
                FROM horsies.horsies_task_run_ends
                GROUP BY task_run_id
                HAVING COUNT(*) > 1
                ORDER BY task_run_id
                """,
            )
            duplicate_ends = [(str(row['task_run_id']), int(row['cnt'])) for row in cur.fetchall()]
            cur.execute(
                """
                SELECT DISTINCT a.task_run_id::text AS task_run_id
                FROM horsies.horsies_attempt_queue a
                JOIN horsies.horsies_task_run_ends e ON e.task_run_id = a.task_run_id
                ORDER BY a.task_run_id
                """,
            )
            live_after_end = [str(row['task_run_id']) for row in cur.fetchall()]
            expected_end_counts: list[tuple[str, int]] = []
            for item in expected_task_ids_seq:
                db_task_id = _db_id_of(item)
                cur.execute(
                    'SELECT COUNT(*)::int AS cnt FROM horsies.horsies_task_run_ends WHERE task_run_id = %s::uuid',
                    (db_task_id,),
                )
                row = cur.fetchone()
                expected_end_counts.append((str(item), int(row['cnt']) if row is not None else 0))
            report.violations.extend(
                evaluate_inv1_task_ends(
                    duplicate_end_counts=duplicate_ends,
                    live_attempt_queue_ids=live_after_end,
                    expected_end_counts=expected_end_counts,
                ),
            )

            attempt_rows = _read_task_attempt_rows(cur)
            report.checked_task_count = len(attempt_rows)
            report.violations.extend(evaluate_inv2_attempts(attempt_rows))

            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*)::int AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                ORDER BY task_id
                """,
            )
            fenced_counts = [
                (str(row['task_id']), int(row['cnt']), tuple(int(value) for value in row['attempts']))
                for row in cur.fetchall()
            ]
            report.checked_fenced_task_count = len(fenced_counts)
            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                ORDER BY c.task_id
                """,
            )
            mismatches = [
                (
                    str(row['task_id']),
                    int(row['attempt']),
                    int(row['committed_attempt']) if row['committed_attempt'] is not None else None,
                )
                for row in cur.fetchall()
            ]
            report.violations.extend(
                evaluate_inv3_fenced_commits(commit_counts=fenced_counts, mismatch_rows=mismatches),
            )

            ended_with_queue, ended_with_steps, open_without_work = _read_inv4_facts(cur)
            expected_workflow_states: list[WorkflowStateRow] = []
            for item in expected_workflow_ids_seq:
                cur.execute(
                    'SELECT state BETWEEN 7 AND 10 AS ended FROM horsies.horsies_workflow_runs WHERE id = %s::uuid',
                    (_db_id_of(item),),
                )
                row = cur.fetchone()
                expected_workflow_states.append(
                    WorkflowStateRow(
                        workflow_id=str(item),
                        ended=bool(row['ended']) if row is not None else False,
                    ),
                )
            report.checked_workflow_count = len(expected_workflow_ids_seq)
            report.violations.extend(
                evaluate_inv4_workflows(
                    ended_runs_with_wake_up_queue=ended_with_queue,
                    ended_runs_with_open_step_entries=ended_with_steps,
                    open_runs_without_work=open_without_work,
                    expected_workflow_states=expected_workflow_states,
                ),
            )

            cur.execute(
                """
                SELECT n.name AS schedule_name,
                       s.last_fire_subject_id::text AS subject_id,
                       s.fire_count,
                       (
                           EXISTS (SELECT 1 FROM horsies.horsies_task_runs t WHERE t.id = s.last_fire_subject_id)
                           OR EXISTS (
                               SELECT 1 FROM horsies.horsies_workflow_runs w WHERE w.id = s.last_fire_subject_id
                           )
                       ) AS subject_found
                FROM horsies.horsies_schedule_state s
                LEFT JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = s.schedule_name_id
                WHERE s.last_fire_subject_id IS NOT NULL
                ORDER BY n.name
                """,
            )
            schedule_facts = [
                ScheduleFireFact(
                    schedule_name=str(row['schedule_name']),
                    last_subject_id=str(row['subject_id']) if row['subject_id'] is not None else None,
                    fire_count=int(row['fire_count']),
                    subject_found=bool(row['subject_found']),
                )
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT schedule_name, fire_id::text AS fire_id, COUNT(*)::int AS cnt
                FROM (
                    SELECT n.name AS schedule_name, t.id AS fire_id
                    FROM horsies.horsies_task_runs t
                    JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = t.schedule_name_id
                    WHERE t.origin = 2
                    UNION ALL
                    SELECT n.name AS schedule_name, w.id AS fire_id
                    FROM horsies.horsies_workflow_runs w
                    JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = w.schedule_name_id
                    WHERE w.origin = 2
                ) fired
                GROUP BY schedule_name, fire_id
                HAVING COUNT(*) > 1
                ORDER BY schedule_name, fire_id
                """,
            )
            duplicate_fire_runs = [
                (str(row['schedule_name']), str(row['fire_id']), int(row['cnt']))
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT l.name AS limit_name, COUNT(p.holder_id)::int AS holders, l.max_open
                FROM horsies.horsies_run_limits l
                LEFT JOIN horsies.horsies_run_limit_places p ON p.run_limit_id = l.run_limit_id
                WHERE l.when_full = 2
                GROUP BY l.run_limit_id, l.name, l.max_open
                HAVING COUNT(p.holder_id) > l.max_open
                ORDER BY l.name
                """,
            )
            refuse_limit_holders = [
                (str(row['limit_name']), int(row['holders']), int(row['max_open']))
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT l.name AS limit_name, COUNT(*)::int AS waiter_count
                FROM horsies.horsies_run_limit_waiters w
                JOIN horsies.horsies_run_limits l ON l.run_limit_id = w.run_limit_id
                WHERE l.when_full = 2
                GROUP BY l.name
                HAVING COUNT(*) > 0
                ORDER BY l.name
                """,
            )
            refuse_limit_waiters = [
                (str(row['limit_name']), int(row['waiter_count'])) for row in cur.fetchall()
            ]
            feed_facts = _read_inv7_facts(cur)
            report.checked_feed_event_count = feed_facts.position_count
            report.violations.extend(evaluate_inv7_feed_density(feed_facts))

    report.checked_worker_exit_count = len(worker_exits)
    report.violations.extend(check_worker_exits(worker_exits))

    report.checked_keyed_send_count = len(keyed_send_checks)
    keyed_results: list[tuple[str, Sequence[str], str | None]] = []
    for kcheck in keyed_send_checks:
        replayed_id: str | None = None
        if kcheck.replay_probe is not None:
            replayed_id = await kcheck.replay_probe()
        keyed_results.append((kcheck.key_label, kcheck.observed_task_ids, replayed_id))
    report.checked_schedule_count = len(schedule_facts)
    report.violations.extend(
        evaluate_inv6_keyed_and_schedules(
            keyed_results=keyed_results,
            schedules=schedule_facts,
            duplicate_fire_runs=duplicate_fire_runs,
            refuse_limit_holders=refuse_limit_holders,
            refuse_limit_waiters=refuse_limit_waiters,
        ),
    )
    return report


def check_client_db_invariants(
    db_url: str,
    *,
    client_label: str,
    expected_task_ids: Sequence[object],
) -> list[str]:
    """Check INV-1, INV-2 and INV-3 on an isolated client database."""
    violations: list[str] = []
    with psycopg.connect(db_url, row_factory=dict_row, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT task_run_id::text AS task_run_id, COUNT(*)::int AS cnt
                FROM horsies.horsies_task_run_ends
                GROUP BY task_run_id
                HAVING COUNT(*) > 1
                ORDER BY task_run_id
                """,
            )
            duplicate_ends = [(str(row['task_run_id']), int(row['cnt'])) for row in cur.fetchall()]
            cur.execute(
                """
                SELECT DISTINCT a.task_run_id::text AS task_run_id
                FROM horsies.horsies_attempt_queue a
                JOIN horsies.horsies_task_run_ends e ON e.task_run_id = a.task_run_id
                ORDER BY a.task_run_id
                """,
            )
            live_after_end = [str(row['task_run_id']) for row in cur.fetchall()]
            expected_end_counts: list[tuple[str, int]] = []
            for item in expected_task_ids:
                cur.execute(
                    'SELECT COUNT(*)::int AS cnt FROM horsies.horsies_task_run_ends WHERE task_run_id = %s::uuid',
                    (_db_id_of(item),),
                )
                row = cur.fetchone()
                expected_end_counts.append((str(item), int(row['cnt']) if row is not None else 0))
            violations.extend(
                f'[{client_label}] {msg}'
                for msg in evaluate_inv1_task_ends(
                    duplicate_end_counts=duplicate_ends,
                    live_attempt_queue_ids=live_after_end,
                    expected_end_counts=expected_end_counts,
                )
            )
            attempt_rows = _read_task_attempt_rows(cur)
            violations.extend(f'[{client_label}] {msg}' for msg in evaluate_inv2_attempts(attempt_rows))
            cur.execute(
                """
                SELECT task_id::text AS task_id, COUNT(*)::int AS cnt,
                       array_agg(attempt ORDER BY id) AS attempts
                FROM fault_fenced_committed
                GROUP BY task_id
                ORDER BY task_id
                """,
            )
            fenced_counts = [
                (str(row['task_id']), int(row['cnt']), tuple(int(value) for value in row['attempts']))
                for row in cur.fetchall()
            ]
            cur.execute(
                """
                SELECT c.task_id::text AS task_id, c.attempt, s.committed_attempt
                FROM fault_fenced_committed c
                LEFT JOIN fault_fenced_state s ON s.task_id = c.task_id
                WHERE s.committed_attempt IS DISTINCT FROM c.attempt
                ORDER BY c.task_id
                """,
            )
            mismatches = [
                (
                    str(row['task_id']),
                    int(row['attempt']),
                    int(row['committed_attempt']) if row['committed_attempt'] is not None else None,
                )
                for row in cur.fetchall()
            ]
            violations.extend(
                f'[{client_label}] {msg}'
                for msg in evaluate_inv3_fenced_commits(commit_counts=fenced_counts, mismatch_rows=mismatches)
            )
    return violations
