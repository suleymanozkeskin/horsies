"""The verdicts and result-wait timeout handling of L52 (server kill) and L1-lock."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import replace
from types import SimpleNamespace

import pytest

from faults.tier1.harness.server_kill import (
    ServerKillObservation,
    collect_server_kill_task_outcomes,
    decide_server_kill_verdict,
)
from faults.tier1.harness.verdicts import (
    L1LockObservation,
    TimedOutTask,
    Verdict,
    collect_l01_lock_wait_details,
    decide_l01_lock_verdict,
)

RIGHT = ServerKillObservation(
    tasks=2, end_statements_waiting_before=1, end_rows_before=0, server_exit_code=137, server_started_again=True,
    completed_exact=2, single_attempts=2, end_rows_after=2, worker_running=True, post_fault_error=None,
    timed_out_tasks=(),
)

L1_LOCK_RIGHT = L1LockObservation(
    profile_name='default-bounds',
    total_tasks=3,
    lock_granted_initial=True,
    lock_still_held_before_unlock=True,
    returning_count=3,
    metrics_scraped=True,
    held_ends_max=2,
    span_delta=0,
    all_completed=True,
    single_attempt=True,
    results_match=True,
    worker_running=True,
    worker_restarts=0,
    post_fault_error=None,
    timed_out_tasks=(),
)


@pytest.mark.parametrize(
    ('obs', 'verdict'),
    [
        (RIGHT, Verdict.GREEN),
        (replace(RIGHT, completed_exact=1), Verdict.RED),
        (replace(RIGHT, single_attempts=1), Verdict.RED),
        (replace(RIGHT, end_rows_after=3), Verdict.RED),
        (replace(RIGHT, worker_running=False), Verdict.RED),
        (replace(RIGHT, timed_out_tasks=(TimedOutTask(task_id='tid-0', last_state='RUNNING'),)), Verdict.RED),
        (replace(RIGHT, end_statements_waiting_before=0), Verdict.INCONCLUSIVE),
        (replace(RIGHT, end_rows_before=1), Verdict.INCONCLUSIVE),
        (replace(RIGHT, server_exit_code=0), Verdict.INCONCLUSIVE),
        (replace(RIGHT, server_started_again=False), Verdict.INCONCLUSIVE),
        (replace(RIGHT, post_fault_error='x'), Verdict.INCONCLUSIVE),
    ],
)
def test_the_server_kill_verdict(obs: ServerKillObservation, verdict: Verdict) -> None:
    assert decide_server_kill_verdict(obs).verdict is verdict


def test_l52_timeout_on_wait_records_task_state_and_gives_red() -> None:
    async def _wait_detail(ref: object) -> object:
        if ref == 'ref-0':
            raise TimeoutError('Task tid-0 did not reach terminal status within 90.0s (status=RUNNING)')
        return SimpleNamespace(attempts=(SimpleNamespace(attempt=1),))

    async def _read_end(ref: object) -> object:
        return f'done:{ref}'

    async def _read_last_state(ref: object) -> str:
        assert ref == 'ref-0'
        return 'RUNNING'

    outcomes = asyncio.run(
        collect_server_kill_task_outcomes(
            [('ref-0', 'tid-0'), ('ref-1', 'tid-1')],
            wait_detail=_wait_detail,
            read_end=_read_end,
            read_last_state=_read_last_state,
            expected_end=lambda index: f'done:ref-{index}',
        ),
    )

    assert outcomes.completed_exact == 1
    assert outcomes.single_attempts == 1
    assert outcomes.timed_out_tasks == (TimedOutTask(task_id='tid-0', last_state='RUNNING'),)
    assert 'TIMED_OUT(task_id=tid-0, status=RUNNING)' in outcomes.ends

    decision = decide_server_kill_verdict(
        replace(
            RIGHT,
            completed_exact=outcomes.completed_exact,
            single_attempts=outcomes.single_attempts,
            end_rows_after=1,
            post_fault_error=None,
            timed_out_tasks=outcomes.timed_out_tasks,
        ),
    )
    assert decision.verdict is Verdict.RED
    assert decision.reason == 'product_defect'
    assert decision.fault_proof is not None
    assert 'tid-0:RUNNING' in decision.fault_proof


def test_l52_non_timeout_error_propagates_to_inconclusive() -> None:
    async def _wait_detail(_ref: object) -> object:
        raise RuntimeError('db connection dropped')

    async def _read_end(_ref: object) -> object:
        return None

    async def _read_last_state(_ref: object) -> str:
        return 'TIMED_OUT'

    with pytest.raises(RuntimeError, match='db connection dropped'):
        asyncio.run(
            collect_server_kill_task_outcomes(
                [('ref-0', 'tid-0')],
                wait_detail=_wait_detail,
                read_end=_read_end,
                read_last_state=_read_last_state,
                expected_end=lambda index: index,
            ),
        )

    decision = decide_server_kill_verdict(replace(RIGHT, post_fault_error='RuntimeError: db connection dropped'))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == 'post_fault_harness_error'


@pytest.mark.parametrize(
    ('obs', 'verdict'),
    [
        (L1_LOCK_RIGHT, Verdict.GREEN),
        (replace(L1_LOCK_RIGHT, all_completed=False), Verdict.RED),
        (replace(L1_LOCK_RIGHT, single_attempt=False), Verdict.RED),
        (replace(L1_LOCK_RIGHT, results_match=False), Verdict.RED),
        (replace(L1_LOCK_RIGHT, worker_running=False), Verdict.RED),
        (replace(L1_LOCK_RIGHT, worker_restarts=1), Verdict.RED),
        (
            replace(L1_LOCK_RIGHT, timed_out_tasks=(TimedOutTask(task_id='tid-1', last_state='RUNNING'),)),
            Verdict.RED,
        ),
        (replace(L1_LOCK_RIGHT, lock_granted_initial=False), Verdict.INCONCLUSIVE),
        (replace(L1_LOCK_RIGHT, lock_still_held_before_unlock=False), Verdict.INCONCLUSIVE),
        (replace(L1_LOCK_RIGHT, returning_count=2), Verdict.INCONCLUSIVE),
        (replace(L1_LOCK_RIGHT, metrics_scraped=False), Verdict.INCONCLUSIVE),
        (replace(L1_LOCK_RIGHT, held_ends_max=0), Verdict.INCONCLUSIVE),
        (replace(L1_LOCK_RIGHT, post_fault_error='RuntimeError: harness failure'), Verdict.INCONCLUSIVE),
    ],
)
def test_l01_lock_verdict(obs: L1LockObservation, verdict: Verdict) -> None:
    assert decide_l01_lock_verdict(obs).verdict is verdict


def test_l01_lock_timeout_on_wait_records_task_state_and_gives_red() -> None:
    details_by_id: dict[object, object | None] = {
        'tid-0': SimpleNamespace(task_row=SimpleNamespace(task_id='tid-0', status='COMPLETED')),
        'tid-1': SimpleNamespace(task_row=SimpleNamespace(task_id='tid-1', status='RUNNING')),
        'tid-2': None,
    }

    async def _wait_all(_ids: Sequence[object]) -> Sequence[object]:
        raise TimeoutError('Task tid-1 did not reach terminal status within 60.0s (status=RUNNING)')

    async def _read_one(task_id: object) -> object | None:
        return details_by_id[task_id]

    outcome = asyncio.run(
        collect_l01_lock_wait_details(
            ['tid-0', 'tid-1', 'tid-2'],
            wait_all=_wait_all,
            read_one=_read_one,
        ),
    )

    assert len(outcome.details) == 2
    assert outcome.timeout_error_message is not None
    assert outcome.timed_out_tasks == (
        TimedOutTask(task_id='tid-1', last_state='RUNNING'),
        TimedOutTask(task_id='tid-2', last_state='NOT_FOUND'),
    )

    decision = decide_l01_lock_verdict(
        replace(
            L1_LOCK_RIGHT,
            all_completed=False,
            results_match=False,
            post_fault_error=None,
            timed_out_tasks=outcome.timed_out_tasks,
        ),
    )
    assert decision.verdict is Verdict.RED
    assert decision.reason == 'product_defect'
    assert decision.fault_proof is not None
    assert 'tid-1:RUNNING' in decision.fault_proof
    assert 'tid-2:NOT_FOUND' in decision.fault_proof


def test_l01_lock_timeout_when_tasks_finish_in_race_still_gives_red() -> None:
    async def _wait_all(_ids: Sequence[object]) -> Sequence[object]:
        raise TimeoutError('Task tid-0 did not reach terminal status within 60.0s')

    async def _read_one(task_id: object) -> object:
        return SimpleNamespace(task_row=SimpleNamespace(task_id=str(task_id), status='COMPLETED'))

    outcome = asyncio.run(
        collect_l01_lock_wait_details(
            ['tid-0'],
            wait_all=_wait_all,
            read_one=_read_one,
        ),
    )

    assert outcome.timed_out_tasks == (TimedOutTask(task_id='timeout', last_state='TIMED_OUT'),)
    decision = decide_l01_lock_verdict(
        replace(L1_LOCK_RIGHT, all_completed=False, post_fault_error=None, timed_out_tasks=outcome.timed_out_tasks),
    )
    assert decision.verdict is Verdict.RED
    assert decision.fault_proof is not None
    assert 'timeout:TIMED_OUT' in decision.fault_proof


def test_l01_lock_non_timeout_error_propagates_to_inconclusive() -> None:
    async def _wait_all(_ids: Sequence[object]) -> Sequence[object]:
        raise RuntimeError('db connection lost')

    async def _read_one(_task_id: object) -> object | None:
        return None

    with pytest.raises(RuntimeError, match='db connection lost'):
        asyncio.run(
            collect_l01_lock_wait_details(
                ['tid-0'],
                wait_all=_wait_all,
                read_one=_read_one,
            ),
        )

    decision = decide_l01_lock_verdict(replace(L1_LOCK_RIGHT, post_fault_error='RuntimeError: db connection lost'))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == 'post_fault_harness_error'
