"""Unit tests of the verdicts of ``B21`` and its control."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from faults.tier1.app.config import load_profile_timing
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    B21_FAILOVER_RESERVE_S,
    B21_READ_S,
    B21Observation,
    Tier2VerdictReason,
    decide_b21_control_verdict,
    decide_b21_verdict,
    derive_b21_read_s,
)


def _never_read() -> B21Observation:
    return B21Observation(
        setup_failed=False,
        post_fault_error=None,
        pre_sync_primary_ready=True,
        standby_stopped_proven=True,
        standby_absent_during_reads=True,
        end_wait_observed=True,
        end_waits_ended=0,
        read_s=B21_READ_S,
        end_write_deadline_s=30.0,
        worst_end_after_deadline_s=10.0,
        operator_cancels=0,
        reads=79,
        reads_failed=0,
        completed_read_after_s=None,
        primary_killed_fenced=True,
        standby_promoted_new_timeline=True,
        completed_on_new_primary=False,
        final_completed=True,
        final_result_exact=True,
        final_attempt_count=1,
        worker_alive_zero_restarts=True,
    )


def _taken_back() -> B21Observation:
    return replace(_never_read(), operator_cancels=1, end_waits_ended=1, completed_read_after_s=5.4)


def test_the_two_clean_observations_are_green() -> None:
    assert decide_b21_verdict(_never_read()).verdict is Verdict.GREEN
    assert decide_b21_control_verdict(_taken_back()).verdict is Verdict.GREEN


@pytest.mark.parametrize(
    'seen',
    [
        {'completed_read_after_s': 30.3},
        {'end_waits_ended': 1},
        {'completed_on_new_primary': True},
        {'final_completed': False},
        {'final_result_exact': False},
        {'final_attempt_count': 2},
        {'worker_alive_zero_restarts': False},
    ],
)
def test_a_broken_promise_is_red(seen: dict[str, Any]) -> None:
    assert decide_b21_verdict(replace(_never_read(), **seen)).verdict is Verdict.RED


@pytest.mark.parametrize(
    'seen',
    [{'operator_cancels': 0}, {'completed_read_after_s': None}, {'completed_on_new_primary': True}],
)
def test_a_control_that_does_not_show_the_fault_proves_nothing(seen: dict[str, Any]) -> None:
    decision = decide_b21_control_verdict(replace(_taken_back(), **seen))
    assert decision.verdict is Verdict.INCONCLUSIVE


@pytest.mark.parametrize(
    ('seen', 'reason'),
    [
        ({'post_fault_error': 'x'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ({'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
        ({'standby_stopped_proven': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ({'standby_absent_during_reads': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ({'end_wait_observed': False}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ({'reads_failed': 79}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ({'primary_killed_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ({'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
    ],
)
def test_a_fault_that_did_not_hold_is_inconclusive_in_both(seen: dict[str, Any], reason: Tier2VerdictReason) -> None:
    for decide, clean in ((decide_b21_verdict, _never_read()), (decide_b21_control_verdict, _taken_back())):
        decision = decide(replace(clean, **seen))
        assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, reason.value)


def test_a_read_that_ends_before_the_deadline_of_the_end_write_proves_nothing() -> None:
    decision = decide_b21_verdict(replace(_never_read(), read_s=20.0))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value


def test_only_the_default_times_let_the_reader_ask_for_the_whole_time() -> None:
    default = load_profile_timing('default-bounds')
    assert derive_b21_read_s(default) == B21_READ_S > default.runner_heartbeat_s
    # The worker beats again before it stops itself, also when its last beat was a whole interval before the stop.
    assert B21_READ_S + B21_FAILOVER_RESERVE_S <= default.survivable_outage_s
    assert derive_b21_read_s(load_profile_timing('fast')) < B21_READ_S
