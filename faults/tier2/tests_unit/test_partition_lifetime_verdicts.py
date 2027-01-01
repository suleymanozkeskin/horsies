"""Unit tests for the partition lifetime boundary verdict decision."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    PartitionDaysBounds,
    PartitionDaysObservation,
    PartitionDaysReason,
    decide_partition_days_verdict,
)

Mutate = Callable[[PartitionDaysObservation], PartitionDaysObservation]


def _bounds() -> PartitionDaysBounds:
    return PartitionDaysBounds(
        interval_s=10,
        leaf_days=1,
        close_skew_s=300,
        period_days_open_class=2,
        period_days_dropped_class=2,
    )


def _clean_observation() -> PartitionDaysObservation:
    return PartitionDaysObservation(
        bounds=_bounds(),
        boundary_epoch=1_798_330_000.0,
        clock_jumps=4,
        latest_pre_boundary_slots=5,
        latest_post_boundary_slots=2,
        catch_up_pre_boundary_slots=23,
        catch_up_post_boundary_slots=2,
        latest_duplicate_ids=0,
        latest_duplicate_slots=0,
        latest_mismatched_ids=0,
        latest_missing_boundary_slots=0,
        catch_up_duplicate_ids=0,
        catch_up_duplicate_slots=0,
        catch_up_mismatched_ids=0,
        catch_up_missing_boundary_slots=0,
        deferred_fire_observed=True,
        deferred_range_closed=True,
        deferred_fire_count=1,
        deferred_fire_deterministic_id=True,
        deferred_fire_refused=0,
        deferred_cleared_after_fire=True,
        closed_class_range_closed=True,
        closed_class_range_dropped=True,
        closed_class_range_kept_after_step=True,
        counted_steps=51,
        closed_class_rows_absent=True,
        open_class_close_eligible=True,
        open_work_ranges_open=True,
        open_work_ranges_not_dropped=True,
        held_run_open_at_drop=True,
        held_run_completed_once=True,
        workers_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


_PARTITION_DAYS_CASES: tuple[tuple[Verdict, PartitionDaysReason, Mutate], ...] = (
    (
        Verdict.SETUP_FAILED,
        PartitionDaysReason.SETUP_FAILED,
        lambda obs: replace(obs, setup_failed=True),
    ),
    (
        Verdict.INCONCLUSIVE,
        PartitionDaysReason.POST_FAULT_HARNESS_ERROR,
        lambda obs: replace(obs, post_fault_error='RuntimeError: clock step timeout'),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.SCHEDULE_FIRE_NOT_ACROSS_BOUNDARY,
        lambda obs: replace(obs, latest_pre_boundary_slots=0),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.SCHEDULE_FIRE_DUPLICATED,
        lambda obs: replace(obs, catch_up_duplicate_slots=1),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.SCHEDULE_FIRE_MISSED,
        lambda obs: replace(obs, latest_missing_boundary_slots=1),
    ),
    (
        Verdict.INCONCLUSIVE,
        PartitionDaysReason.DEFERRED_FIRE_NOT_PROVEN,
        lambda obs: replace(obs, deferred_fire_observed=False),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.DEFERRED_FIRE_LOST,
        lambda obs: replace(obs, deferred_fire_count=0),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.DEFERRED_FIRE_DUPLICATED,
        lambda obs: replace(obs, deferred_fire_count=2),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.DEFERRED_FIRE_REFUSED,
        lambda obs: replace(obs, deferred_fire_refused=1),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.CLOSED_RANGE_DROPPED_BY_A_CLOCK_STEP,
        lambda obs: replace(obs, closed_class_range_kept_after_step=False),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.CLOSED_RANGE_NOT_DROPPED,
        lambda obs: replace(obs, closed_class_range_dropped=False),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.RANGE_CLOSED_UNDER_OPEN_RUN,
        lambda obs: replace(obs, open_work_ranges_open=False),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.OPEN_RUN_ROWS_DROPPED,
        lambda obs: replace(obs, open_work_ranges_not_dropped=False),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.OPEN_RUN_DID_NOT_SURVIVE,
        lambda obs: replace(obs, held_run_completed_once=False),
    ),
    (
        Verdict.RED,
        PartitionDaysReason.WORKER_STALLED,
        lambda obs: replace(obs, workers_alive_zero_restarts=False),
    ),
)


def test_clean_partition_days_observation_is_green() -> None:
    decision = decide_partition_days_verdict(_clean_observation())
    assert decision.verdict is Verdict.GREEN
    assert decision.reason == PartitionDaysReason.ALL_CHECKS_PASSED.value
    assert 'deferred(observed=True,range_closed=True,fired=1' in (decision.fault_proof or '')


@pytest.mark.parametrize(('expected_verdict', 'expected_reason', 'mutate'), _PARTITION_DAYS_CASES)
def test_partition_days_verdict_catalog(
    expected_verdict: Verdict,
    expected_reason: PartitionDaysReason,
    mutate: Mutate,
) -> None:
    decision = decide_partition_days_verdict(mutate(_clean_observation()))
    assert decision.verdict is expected_verdict
    assert decision.reason == expected_reason.value


def test_partition_days_reason_catalog_is_covered() -> None:
    covered = {reason for _, reason, _ in _PARTITION_DAYS_CASES}
    covered.add(PartitionDaysReason.ALL_CHECKS_PASSED)
    assert covered == set(PartitionDaysReason)


def test_a_counted_step_and_the_time_between_two_passes_stay_below_the_trusted_time_of_the_core() -> None:
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING
    from faults.tier2.tests.test_partition_lifetimes import COUNTED_STEP_S

    defaults_rs = (Path(__file__).resolve().parents[3] / 'core/model/src/core/defaults.rs').read_text(encoding='utf-8')
    trusted = re.search(r'RETENTION_CLOCK_TRUSTED_SECS: u64 = ([0-9_]+);', defaults_rs)
    assert trusted is not None
    # The gap holds the step, the time since the pass before it, and the time up to the pass after it.
    assert COUNTED_STEP_S + 2 * DEFAULT_BOUNDS_TIMING.runner_heartbeat_s < int(trusted[1].replace('_', ''))
