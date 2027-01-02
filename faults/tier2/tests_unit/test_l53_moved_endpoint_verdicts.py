"""Unit tests of the verdicts of ``L53`` and its control."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    L53_REACH_BOUND_S,
    L53Observation,
    Tier2VerdictReason,
    decide_l53_control_verdict,
    decide_l53_verdict,
)


def _reached() -> L53Observation:
    return L53Observation(
        setup_failed=False,
        post_fault_error=None,
        primary_paused_proven=True,
        primary_remained_paused=True,
        standby_promoted_new_timeline=True,
        endpoint_moved=True,
        first_send_unknown=True,
        first_send_elapsed_s=30.02,
        send_deadline_s=30.0,
        old_connections_open_after_first_send=1,
        connections_opened_after_first_send=2,
        other_answers=('DATABASE_POOL_WAIT_TIMED_OUT',) * 5,
        reached_after_s=10.4,
        watched_s=10.4,
        tasks_completed=True,
    )


def _stayed() -> L53Observation:
    return replace(
        _reached(), endpoint_moved=False, reached_after_s=None, watched_s=35.1, connections_opened_after_first_send=2
    )


def test_the_two_clean_observations_are_green() -> None:
    assert decide_l53_verdict(_reached()).verdict is Verdict.GREEN
    assert decide_l53_control_verdict(_stayed()).verdict is Verdict.GREEN


@pytest.mark.parametrize(
    'seen',
    [{'reached_after_s': None}, {'reached_after_s': L53_REACH_BOUND_S + 0.1}, {'tasks_completed': False}],
)
def test_a_client_that_does_not_follow_is_red(seen: dict[str, Any]) -> None:
    assert decide_l53_verdict(replace(_reached(), **seen)).verdict is Verdict.RED


@pytest.mark.parametrize('seen', [{'reached_after_s': 12.0}, {'other_answers': ('DATABASE_UNREACHABLE',)}])
def test_a_place_that_comes_back_with_no_move_is_red(seen: dict[str, Any]) -> None:
    assert decide_l53_control_verdict(replace(_stayed(), **seen)).verdict is Verdict.RED


@pytest.mark.parametrize('seen', [{'watched_s': 20.0}, {'connections_opened_after_first_send': 0}])
def test_a_control_with_no_look_proves_nothing(seen: dict[str, Any]) -> None:
    assert decide_l53_control_verdict(replace(_stayed(), **seen)).verdict is Verdict.INCONCLUSIVE


@pytest.mark.parametrize(
    ('seen', 'reason'),
    [
        ({'post_fault_error': 'x'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ({'primary_paused_proven': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ({'primary_remained_paused': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ({'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
        ({'first_send_unknown': False}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ({'first_send_elapsed_s': 3.0}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ({'old_connections_open_after_first_send': 0}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
    ],
)
def test_a_fault_that_did_not_hold_is_inconclusive_in_both(seen: dict[str, Any], reason: Tier2VerdictReason) -> None:
    for decide, clean in ((decide_l53_verdict, _reached()), (decide_l53_control_verdict, _stayed())):
        decision = decide(replace(clean, **seen))
        assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, reason.value)
