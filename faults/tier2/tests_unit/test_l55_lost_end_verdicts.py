"""Unit tests for the verdict of the L55 rows."""

from __future__ import annotations

from dataclasses import replace
from typing import Final

import pytest

from perennial import BuiltInCode

from faults.tier1.harness.report import Verdict
from faults.tier2.harness.lost_end import (
    INLINE_LABEL,
    LOST_END_CODE,
    LostEndObservation,
    decide_lost_end_verdict,
)

LIVES: Final = LostEndObservation(
    setup_error=None,
    post_fault_error=None,
    ends_are_lost=True,
    worker_stops=False,
    completed_before_failover=True,
    begun_on_new_primary=4,
    staged=4,
    worker_same_process=True,
    worker_beats_on_new_primary=True,
    no_retry_code=LOST_END_CODE.value,
    retry_completed=True,
    retry_body_runs=2,
    next_capped_completed=True,
    workflow_ended=True,
    inline_turn_on_new_primary=True,
    inline_output=LOST_END_CODE.value,
    inline_body_runs=1,
    running_body_completed=True,
    running_body_runs=1,
    begun_at_stop=0,
    worker_row_stopped=False,
    begun_left=0,
    healed_after_s=7.0,
)
STOPS: Final = replace(LIVES, worker_stops=True, begun_at_stop=4, worker_row_stopped=True)
NOTHING_LOST: Final = replace(
    LIVES,
    ends_are_lost=False,
    begun_on_new_primary=0,
    no_retry_code=None,
    retry_body_runs=1,
    inline_turn_on_new_primary=False,
    inline_output=INLINE_LABEL,
)


@pytest.mark.parametrize('seen', [LIVES, STOPS, NOTHING_LOST], ids=['lives', 'stops', 'nothing-lost'])
def test_the_wanted_end_of_each_row_is_green(seen: LostEndObservation) -> None:
    assert decide_lost_end_verdict(seen).verdict is Verdict.GREEN


@pytest.mark.parametrize(
    'seen',
    [
        replace(LIVES, begun_on_new_primary=3),
        replace(LIVES, inline_turn_on_new_primary=False),
        replace(LIVES, worker_same_process=False),
        replace(LIVES, worker_beats_on_new_primary=False),
        replace(LIVES, completed_before_failover=False),
        replace(STOPS, begun_at_stop=0),
        replace(NOTHING_LOST, begun_on_new_primary=1),
    ],
    ids=[
        'an-end-was-not-lost',
        'the-turn-was-not-lost',
        'another-process',
        'no-beat',
        'no-end-before',
        'nothing-to-end-at-the-stop',
        'a-loss',
    ],
)
def test_a_row_whose_fault_did_not_fire_decides_nothing(
    seen: LostEndObservation,
) -> None:
    assert decide_lost_end_verdict(seen).verdict is Verdict.INCONCLUSIVE


@pytest.mark.parametrize(
    'seen',
    [
        replace(LIVES, no_retry_code=None, begun_left=4, healed_after_s=None),
        replace(LIVES, no_retry_code='TASK_CANCELLED'),
        replace(LIVES, retry_completed=False),
        replace(LIVES, retry_body_runs=1),
        replace(LIVES, next_capped_completed=False),
        replace(LIVES, workflow_ended=False),
        replace(LIVES, begun_left=1),
        replace(LIVES, inline_output=BuiltInCode.ATTEMPT_LOST_WITH_WORKER.value),
        replace(LIVES, inline_output=INLINE_LABEL, inline_body_runs=2),
        replace(LIVES, running_body_completed=False),
        replace(LIVES, running_body_runs=2),
        replace(STOPS, worker_row_stopped=False),
        replace(STOPS, begun_left=4),
        replace(NOTHING_LOST, no_retry_code=LOST_END_CODE.value),
        replace(NOTHING_LOST, retry_body_runs=2),
    ],
)
def test_each_wrong_end_is_red(seen: LostEndObservation) -> None:
    assert decide_lost_end_verdict(seen).verdict is Verdict.RED


def test_a_failed_setup_and_a_failed_observation_are_no_verdict_on_the_engine() -> None:
    assert decide_lost_end_verdict(replace(LIVES, setup_error='x')).verdict is Verdict.SETUP_FAILED
    assert decide_lost_end_verdict(replace(LIVES, post_fault_error='x')).verdict is Verdict.INCONCLUSIVE
