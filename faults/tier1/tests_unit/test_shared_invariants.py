"""Unit tests for the seven shared v9 fault invariants with planted bad values."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from typing import Any, cast

import psycopg
import pytest

from faults.tier1.harness.invariants import (
    ExitExpectation,
    FeedDensityFacts,
    ScheduleFireFact,
    TaskAttemptRow,
    WorkerExitObservation,
    WorkflowStateRow,
    _read_inv7_facts,
    check_worker_exits,
    evaluate_inv1_task_ends,
    evaluate_inv2_attempts,
    evaluate_inv3_fenced_commits,
    evaluate_inv4_workflows,
    evaluate_inv6_keyed_and_schedules,
    evaluate_inv7_feed_density,
)


def test_inv1_accepts_single_end_and_planted_duplicate_or_live_row_fails() -> None:
    assert evaluate_inv1_task_ends(
        duplicate_end_counts=(),
        live_attempt_queue_ids=(),
        expected_end_counts=(('t1', 1),),
    ) == []
    duplicate = evaluate_inv1_task_ends(
        duplicate_end_counts=(('t1', 2),),
        live_attempt_queue_ids=(),
        expected_end_counts=(('t1', 1),),
    )
    assert duplicate == ['INV-1 duplicate task_run_ends rows for task_run_id=t1 (count=2)']
    live = evaluate_inv1_task_ends(
        duplicate_end_counts=(),
        live_attempt_queue_ids=('t2',),
        expected_end_counts=(('t1', 1),),
    )
    assert live == ['INV-1 ended task_run_id=t2 still has a perennial_attempt_queue row']
    missing = evaluate_inv1_task_ends(
        duplicate_end_counts=(),
        live_attempt_queue_ids=(),
        expected_end_counts=(('t3', 0),),
    )
    assert missing == ['INV-1 expected task_id=t3 has 0 task_run_ends rows (expected 1)']


def test_inv2_accepts_dense_bounded_attempts_and_planted_gap_or_excess_fails() -> None:
    assert evaluate_inv2_attempts((TaskAttemptRow('t1', max_attempts=3, attempts=(1, 2, 3)),)) == []
    gap = evaluate_inv2_attempts((TaskAttemptRow('t1', max_attempts=3, attempts=(1, 3)),))
    assert gap == ['INV-2 task_id=t1 attempts [1, 3] are not dense 1..N (expected [1, 2])']
    excess = evaluate_inv2_attempts((TaskAttemptRow('t1', max_attempts=1, attempts=(1, 2)),))
    assert excess == ['INV-2 task_id=t1 recorded 2 attempts > max_attempts (1)']


def test_inv3_accepts_single_fenced_commit_and_planted_double_or_mismatch_fails() -> None:
    assert evaluate_inv3_fenced_commits(
        commit_counts=(('t1', 1, (2,)),),
        mismatch_rows=(),
    ) == []
    double = evaluate_inv3_fenced_commits(
        commit_counts=(('t1', 2, (1, 2)),),
        mismatch_rows=(),
    )
    assert double == ['INV-3 fenced table double-write for task_id=t1: count=2, attempts=[1, 2]']
    mismatch = evaluate_inv3_fenced_commits(
        commit_counts=(('t1', 1, (1,)),),
        mismatch_rows=(('t1', 1, 2),),
    )
    assert mismatch == [
        'INV-3 fenced commit mismatch for task_id=t1: committed row attempt=1 vs state committed_attempt=2',
    ]


def test_inv4_accepts_clean_ended_workflow_and_planted_orphans_fail() -> None:
    assert evaluate_inv4_workflows(
        ended_runs_with_wake_up_queue=(),
        ended_runs_with_open_step_entries=(),
        open_runs_without_work=(),
        expected_workflow_states=(WorkflowStateRow('w1', ended=True),),
    ) == []
    queue = evaluate_inv4_workflows(
        ended_runs_with_wake_up_queue=('w1',),
        ended_runs_with_open_step_entries=(),
        open_runs_without_work=(),
        expected_workflow_states=(WorkflowStateRow('w1', ended=True),),
    )
    assert queue == ['INV-4 ended workflow w1 still has a perennial_wake_up_queue row']
    steps = evaluate_inv4_workflows(
        ended_runs_with_wake_up_queue=(),
        ended_runs_with_open_step_entries=('w1',),
        open_runs_without_work=(),
        expected_workflow_states=(WorkflowStateRow('w1', ended=True),),
    )
    assert steps == ['INV-4 ended workflow w1 still has an open step entry in perennial_attempt_queue']
    orphan = evaluate_inv4_workflows(
        ended_runs_with_wake_up_queue=(),
        ended_runs_with_open_step_entries=(),
        open_runs_without_work=('w2',),
        expected_workflow_states=(WorkflowStateRow('w1', ended=True),),
    )
    assert orphan == ['INV-4 open workflow w2 has no work and no queued wake-up']
    open_expected = evaluate_inv4_workflows(
        ended_runs_with_wake_up_queue=(),
        ended_runs_with_open_step_entries=(),
        open_runs_without_work=(),
        expected_workflow_states=(WorkflowStateRow('w3', ended=False),),
    )
    assert open_expected == ['INV-4 expected workflow w3 is not ended']


def test_inv5_accepts_documented_codes_and_planted_undocumented_or_wrong_exit_fails() -> None:
    assert check_worker_exits(
        (
            WorkerExitObservation('worker', 0, ExitExpectation.CLEAN_STOP),
            WorkerExitObservation('worker', 5, ExitExpectation.FAIL_CLOSED),
            WorkerExitObservation('worker', 2, ExitExpectation.CLEAN_OR_FAIL_CLOSED),
            WorkerExitObservation('worker', 137, ExitExpectation.INJECTED_SIGKILL),
            WorkerExitObservation('worker', 1, ExitExpectation.BOOT_REFUSED),
        ),
    ) == []
    undocumented = check_worker_exits(
        (WorkerExitObservation('worker', 6, ExitExpectation.CLEAN_OR_FAIL_CLOSED),),
    )
    assert undocumented == [
        "INV-5 undocumented exit code for 'worker': exit_code=6 (documented=[0, 1, 2, 3, 4, 5])",
    ]
    wrong_clean = check_worker_exits(
        (WorkerExitObservation('worker', 5, ExitExpectation.CLEAN_STOP),),
    )
    assert wrong_clean == [
        "INV-5 clean stop for 'worker' produced exit_code=5 (expected [0])",
    ]
    wrong_fail_closed = check_worker_exits(
        (WorkerExitObservation('reaper', 0, ExitExpectation.FAIL_CLOSED),),
    )
    assert wrong_fail_closed == [
        "INV-5 fail-closed exit for 'reaper' produced exit_code=0 (expected [1, 2, 3, 4, 5])",
    ]
    negative = check_worker_exits(
        (WorkerExitObservation('worker', -9, ExitExpectation.CLEAN_OR_FAIL_CLOSED),),
    )
    assert negative == [
        "INV-5 undocumented exit code for 'worker': exit_code=-9 (documented=[0, 1, 2, 3, 4, 5])",
        "INV-5 worker 'worker' has negative exit code=-9",
    ]


def test_inv6_accepts_unique_keyed_and_clean_refuse_and_planted_violations_fail() -> None:
    assert evaluate_inv6_keyed_and_schedules(
        keyed_results=(('k1', ('t1', 't1'), 't1'),),
        schedules=(ScheduleFireFact('s1', 't1', 2, True),),
        duplicate_fire_runs=(),
        refuse_limit_holders=(('limit1', 2, 2),),
        refuse_limit_waiters=(('limit1', 0),),
    ) == []
    keyed = evaluate_inv6_keyed_and_schedules(
        keyed_results=(('k1', ('t1', 't2'), None),),
        schedules=(),
        duplicate_fire_runs=(),
        refuse_limit_holders=(),
        refuse_limit_waiters=(),
    )
    assert keyed == ["INV-6 keyed send 'k1' produced 2 distinct task ids: ['t1', 't2']"]
    replay = evaluate_inv6_keyed_and_schedules(
        keyed_results=(('k1', ('t1',), 't2'),),
        schedules=(),
        duplicate_fire_runs=(),
        refuse_limit_holders=(),
        refuse_limit_waiters=(),
    )
    assert replay == ["INV-6 keyed send 'k1' replay returned task_id=t2 (expected t1)"]
    schedule = evaluate_inv6_keyed_and_schedules(
        keyed_results=(),
        schedules=(ScheduleFireFact('s1', 't1', 1, False),),
        duplicate_fire_runs=(),
        refuse_limit_holders=(),
        refuse_limit_waiters=(),
    )
    assert schedule == [
        "INV-6 schedule 's1' last subject t1 was not found in the task or workflow runs",
    ]
    duplicate_fire = evaluate_inv6_keyed_and_schedules(
        keyed_results=(),
        schedules=(),
        duplicate_fire_runs=(('s1', 'f1', 2),),
        refuse_limit_holders=(),
        refuse_limit_waiters=(),
    )
    assert duplicate_fire == ["INV-6 schedule 's1' has 2 runs for fire id f1 (expected 1)"]
    holders = evaluate_inv6_keyed_and_schedules(
        keyed_results=(),
        schedules=(),
        duplicate_fire_runs=(),
        refuse_limit_holders=(('limit1', 3, 2),),
        refuse_limit_waiters=(),
    )
    assert holders == ["INV-6 REFUSE limit 'limit1' holds 3 places > max_open (2)"]
    waiters = evaluate_inv6_keyed_and_schedules(
        keyed_results=(),
        schedules=(),
        duplicate_fire_runs=(),
        refuse_limit_holders=(),
        refuse_limit_waiters=(('limit1', 1),),
    )
    assert waiters == ["INV-6 REFUSE limit 'limit1' has 1 waiter rows (expected 0)"]


def test_inv7_accepts_dense_contiguous_feed_and_planted_gap_or_split_fails() -> None:
    good = FeedDensityFacts(
        dropped_below=1,
        next_position=4,
        position_count=3,
        min_position=1,
        max_position=3,
        outside_position_count=0,
        distinct_xact_count=2,
        xact_group_count=2,
    )
    assert evaluate_inv7_feed_density(good) == []
    gap = FeedDensityFacts(
        dropped_below=1,
        next_position=5,
        position_count=3,
        min_position=1,
        max_position=4,
        outside_position_count=0,
        distinct_xact_count=2,
        xact_group_count=2,
    )
    assert evaluate_inv7_feed_density(gap) == [
        'INV-7 feed has 3 events from position 1 (expected 4 to next_position=5)',
    ]
    split = FeedDensityFacts(
        dropped_below=1,
        next_position=4,
        position_count=3,
        min_position=1,
        max_position=3,
        outside_position_count=0,
        distinct_xact_count=2,
        xact_group_count=3,
    )
    assert evaluate_inv7_feed_density(split) == [
        'INV-7 feed transactions are not contiguous: 2 distinct xact_id values in 3 blocks',
    ]
    outside = FeedDensityFacts(
        dropped_below=2,
        next_position=4,
        position_count=2,
        min_position=1,
        max_position=3,
        outside_position_count=1,
        distinct_xact_count=2,
        xact_group_count=2,
    )
    assert evaluate_inv7_feed_density(outside) == [
        'INV-7 1 feed events lie outside [2, 4)',
        'INV-7 feed position range [1, 3] does not equal [2, 3]',
    ]
    bad_counter = FeedDensityFacts(
        dropped_below=0,
        next_position=4,
        position_count=0,
        min_position=0,
        max_position=0,
        outside_position_count=0,
        distinct_xact_count=0,
        xact_group_count=0,
    )
    assert evaluate_inv7_feed_density(bad_counter) == [
        'INV-7 feed counter invalid: dropped_below=0, next_position=4',
    ]


@pytest.mark.parametrize('bad', [6, 64, 77, 79, 82, 83])
def test_inv5_rejects_old_and_newer_undocumented_worker_exit_codes(bad: int) -> None:
    assert check_worker_exits(
        (WorkerExitObservation('worker', bad, ExitExpectation.CLEAN_OR_FAIL_CLOSED),),
    )


class _FeedDatabase:
    """A feed to which a sequencer adds the events of one transaction after each statement of the reader.

    As in PostgreSQL, a statement outside a transaction, or under READ COMMITTED, sees the last commit. Under REPEATABLE
    READ every statement sees what the first one saw.
    """

    def __init__(self) -> None:
        self.committed_events = 14
        self.repeatable_read = False
        self.snapshot: int | None = None
        self.rows: list[dict[str, int]] = []

    @property
    def connection(self) -> _FeedDatabase:
        return self

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        yield
        self.repeatable_read = False
        self.snapshot = None

    def execute(self, sql: str, params: tuple[int, int] | None = None) -> None:
        if sql.startswith('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ'):
            self.repeatable_read = True
            return
        if self.repeatable_read and self.snapshot is None:
            self.snapshot = self.committed_events
        seen = self.committed_events if self.snapshot is None else self.snapshot
        self.committed_events += 2
        if 'perennial_feed_counter' in sql:
            self.rows = [{'dropped_below': 1, 'next_position': seen + 1}]
        elif 'outside_count' in sql:
            assert params is not None
            outside = sum(not params[0] <= position < params[1] for position in range(1, seen + 1))
            self.rows = [{'total_count': seen, 'min_position': 1, 'max_position': seen, 'outside_count': outside}]
        elif 'distinct_xacts' in sql:
            self.rows = [{'distinct_xacts': seen // 2}]
        else:
            assert 'AS groups' in sql, sql
            self.rows = [{'groups': seen // 2}]

    def fetchall(self) -> list[dict[str, int]]:
        return self.rows

    def fetchone(self) -> dict[str, int] | None:
        return self.rows[0] if self.rows else None


def test_inv7_reads_the_counter_and_the_events_of_one_moment() -> None:
    database = _FeedDatabase()
    facts = _read_inv7_facts(cast('psycopg.Cursor[Any]', database))
    assert evaluate_inv7_feed_density(facts) == []
    assert facts.position_count == 14
    assert database.committed_events > 14, 'the sequencer added events between the statements'
