"""Unit tests for Tier 2 verdicts L12, L8, L46, L43, and L41 when the fault did not fire."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

import pytest

from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    L8Observation,
    L12Observation,
    L41Observation,
    L43Observation,
    L46Observation,
    Tier2VerdictReason,
    decide_l8_clock_skew_verdict,
    decide_l12_partition_lapse_verdict,
    decide_l41_pgbouncer_restart_verdict,
    decide_l43_standby_clock_failover_verdict,
    decide_l46_async_failover_verdict,
)

L12Mutate = Callable[[L12Observation], L12Observation]
L8Mutate = Callable[[L8Observation], L8Observation]
L46Mutate = Callable[[L46Observation], L46Observation]
L43Mutate = Callable[[L43Observation], L43Observation]
L41Mutate = Callable[[L41Observation], L41Observation]


def _clean_l12() -> L12Observation:
    return L12Observation(
        create_revoked_role_worker=True,
        ranges_ahead_before=1,
        health_alarm_before_lapse=True,
        alarm_detail='1 future leaf ahead, need 2',
        work_before_lapse_completed_exact=True,
        ranges_ahead_after=0,
        send_refused_id_range_not_open=True,
        send_error_code='ID_RANGE_NOT_OPEN',
        committed_tasks_before=4,
        committed_tasks_after_exact=4,
        task_run_count_unchanged=True,
        worker_alive_zero_restarts=True,
        pg_no_restart=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l8() -> L8Observation:
    return L8Observation(
        worker_skews_s=(-600, 600),
        workers_alive=True,
        beats_advanced=True,
        leases_held_attempt1_exact=True,
        retries_attempt2_delay_s=1.2,
        retries_due_delay_s=1.0,
        retries_within_db_bound=True,
        retries_completed_exact=True,
        schedules_fired_on_db_clock=True,
        schedule_duplicate_slots=0,
        schedule_duplicate_ids=0,
        schedule_mismatched_ids=0,
        schedule_failed_or_pending=0,
        producer_plus_600_kind='NotSent',
        producer_plus_600_code='CLIENT_CLOCK_SKEW_TOO_LARGE',
        producer_minus_600_kind='NotSent',
        producer_minus_600_code='CLIENT_CLOCK_SKEW_TOO_LARGE',
        producer_over_bound_no_write=True,
        producer_plus_60_exact=True,
        producer_minus_60_exact=True,
        key_window_db_clock_ok=True,
        relative_deadline_delta_s=10.1,
        absolute_deadline_delta_s=250.2,
        producer_deadline_skew_s=240,
        relative_deadline_unaffected=True,
        absolute_deadline_drift_matches_skew=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l46() -> L46Observation:
    return L46Observation(
        async_replication_ready=True,
        baseline_replicated=True,
        baseline_echo_preserved=True,
        baseline_keyed_replay_preserved=True,
        baseline_workflow_preserved=True,
        baseline_cancel_preserved=True,
        baseline_feed_events=12,
        standby_feed_events_before_replay=12,
        replication_cut=True,
        lost_plain_send_absent=True,
        lost_keyed_send_absent=True,
        lost_keyed_send_repeat_new_run=True,
        lost_workflow_start_absent=True,
        lost_workflow_start_repeat_new_run=True,
        lost_cancel_commit_lost=True,
        lost_cancel_applied_after_failover=True,
        lost_lease_renewal_kept_post_cut=True,
        lost_lease_renewal_reverted=True,
        lost_claim_task_pending_on_standby=True,
        lost_claim_body_runs=2,
        lost_end_running_on_standby=True,
        lost_end_recovered_worker_crashed=True,
        lost_progress_workflow_replayed_completed=True,
        followup_completed_exact=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l43() -> L43Observation:
    return L43Observation(
        standby_offset_s=90.2,
        expected_offset_s=90,
        standby_offset_exceeds_stale=True,
        pre_sync_ready=True,
        failover_promoted=True,
        pre_echo_preserved=True,
        pre_schedules_fired=True,
        gated_task_count=4,
        gated_running_before=True,
        gated_still_open_after_promote=True,
        leases_held=True,
        recovery_deltas_zero=True,
        worker_alive_zero_restarts=True,
        reaper_alive_zero_restarts=True,
        scheduler_alive_zero_restarts=True,
        worker_beat_advanced=True,
        reaper_beat_advanced=True,
        post_latest_slots=3,
        post_catchup_slots=3,
        duplicate_slots=0,
        duplicate_ids=0,
        mismatched_ids=0,
        schedule_failed_or_pending=0,
        gated_completed_attempt1_exact=True,
        followup_completed_exact=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l41() -> L41Observation:
    return L41Observation(
        split_session_url_configured=True,
        session_listener_connected=True,
        pgbouncer_transaction_mode=True,
        pgbouncer_clients_before=4,
        load_task_count=8,
        load_tasks_running_before=True,
        pgbouncer_stopped_during_fault=True,
        tasks_still_open_during_outage=True,
        downtime_s=4.5,
        below_tself=True,
        pgbouncer_restarted=True,
        load_tasks_completed_exact=8,
        worker_alive_zero_restarts=True,
        worker_beats_advanced=True,
        pgbouncer_clients_after=4,
        followup_completed_exact=True,
        setup_failed=False,
        post_fault_error=None,
    )


# --------------------------------------------------------------------------- #
# L12: partition lapse
# --------------------------------------------------------------------------- #


_L12_INCONCLUSIVE_CASES: tuple[tuple[str, L12Mutate, Tier2VerdictReason], ...] = (
    (
        'post_fault_error',
        lambda obs: replace(obs, post_fault_error='TimeoutError: clock step'),
        Tier2VerdictReason.POST_FAULT_HARNESS_ERROR,
    ),
    (
        'create_revoked_role_worker_false',
        lambda obs: replace(obs, create_revoked_role_worker=False),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'no_committed_tasks_before',
        lambda obs: replace(obs, committed_tasks_before=0, committed_tasks_after_exact=0),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'pg_restarted',
        lambda obs: replace(obs, pg_no_restart=False),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'ranges_ahead_before_none',
        lambda obs: replace(obs, ranges_ahead_before=None),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'ranges_ahead_before_not_below_2',
        lambda obs: replace(obs, ranges_ahead_before=2),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'ranges_ahead_after_none',
        lambda obs: replace(obs, ranges_ahead_after=None),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'ranges_ahead_after_not_zero',
        lambda obs: replace(obs, ranges_ahead_after=1),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
)

_L12_RED_CASES: tuple[L12Mutate, ...] = (
    lambda obs: replace(obs, health_alarm_before_lapse=False),
    lambda obs: replace(obs, work_before_lapse_completed_exact=False),
    lambda obs: replace(obs, send_refused_id_range_not_open=False),
    lambda obs: replace(obs, send_error_code='OTHER_ERROR'),
    lambda obs: replace(obs, committed_tasks_after_exact=3),
    lambda obs: replace(obs, task_run_count_unchanged=False),
    lambda obs: replace(obs, worker_alive_zero_restarts=False),
)


def test_l12_green_and_setup_failed() -> None:
    green = decide_l12_partition_lapse_verdict(_clean_l12())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof

    setup_failed = decide_l12_partition_lapse_verdict(replace(_clean_l12(), setup_failed=True))
    assert setup_failed.verdict is Verdict.SETUP_FAILED
    assert setup_failed.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_id', 'mutate', 'expected_reason'),
    _L12_INCONCLUSIVE_CASES,
    ids=[case_id for case_id, _, _ in _L12_INCONCLUSIVE_CASES],
)
def test_l12_missing_fault_proof_is_inconclusive_even_with_broken_product(
    case_id: str,
    mutate: L12Mutate,
    expected_reason: Tier2VerdictReason,
) -> None:
    _ = case_id
    broken_product = replace(
        _clean_l12(),
        health_alarm_before_lapse=False,
        send_refused_id_range_not_open=False,
        send_error_code='UNEXPECTED',
        worker_alive_zero_restarts=False,
    )
    decision = decide_l12_partition_lapse_verdict(mutate(broken_product))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == expected_reason.value


@pytest.mark.parametrize('mutate', _L12_RED_CASES)
def test_l12_product_defect_after_proven_fault_is_red(mutate: L12Mutate) -> None:
    decision = decide_l12_partition_lapse_verdict(mutate(_clean_l12()))
    assert decision.verdict is Verdict.RED
    assert decision.reason == Tier2VerdictReason.PRODUCT_DEFECT.value


# --------------------------------------------------------------------------- #
# L8: clock skew
# --------------------------------------------------------------------------- #


_L8_INCONCLUSIVE_CASES: tuple[tuple[str, L8Mutate, Tier2VerdictReason], ...] = (
    (
        'post_fault_error',
        lambda obs: replace(obs, post_fault_error='RuntimeError: skew probe failed'),
        Tier2VerdictReason.POST_FAULT_HARNESS_ERROR,
    ),
    (
        'worker_skews_empty',
        lambda obs: replace(obs, worker_skews_s=()),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'worker_skews_zero',
        lambda obs: replace(obs, worker_skews_s=(0, 0)),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'worker_skews_negative_only',
        lambda obs: replace(obs, worker_skews_s=(-600,)),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'worker_skews_positive_only',
        lambda obs: replace(obs, worker_skews_s=(600,)),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'producer_deadline_skew_zero',
        lambda obs: replace(obs, producer_deadline_skew_s=0),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'producer_plus_600_missing',
        lambda obs: replace(obs, producer_plus_600_kind='', producer_plus_600_code=''),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'producer_minus_600_missing',
        lambda obs: replace(obs, producer_minus_600_kind='', producer_minus_600_code=''),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
)

_L8_RED_CASES: tuple[L8Mutate, ...] = (
    lambda obs: replace(obs, workers_alive=False),
    lambda obs: replace(obs, leases_held_attempt1_exact=False),
    lambda obs: replace(obs, retries_within_db_bound=False),
    lambda obs: replace(obs, schedule_duplicate_slots=1),
    lambda obs: replace(obs, producer_plus_600_kind='Sent', producer_plus_600_code=''),
    lambda obs: replace(obs, producer_minus_600_kind='Sent', producer_minus_600_code=''),
    lambda obs: replace(obs, relative_deadline_unaffected=False),
    lambda obs: replace(obs, absolute_deadline_drift_matches_skew=False),
)


def test_l8_green_and_setup_failed() -> None:
    green = decide_l8_clock_skew_verdict(_clean_l8())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof

    setup_failed = decide_l8_clock_skew_verdict(replace(_clean_l8(), setup_failed=True))
    assert setup_failed.verdict is Verdict.SETUP_FAILED
    assert setup_failed.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_id', 'mutate', 'expected_reason'),
    _L8_INCONCLUSIVE_CASES,
    ids=[case_id for case_id, _, _ in _L8_INCONCLUSIVE_CASES],
)
def test_l8_missing_fault_proof_is_inconclusive_even_with_broken_product(
    case_id: str,
    mutate: L8Mutate,
    expected_reason: Tier2VerdictReason,
) -> None:
    _ = case_id
    broken_product = replace(
        _clean_l8(),
        workers_alive=False,
        leases_held_attempt1_exact=False,
        producer_plus_600_kind='Sent',
        producer_plus_600_code='',
        producer_minus_600_kind='Sent',
        producer_minus_600_code='',
    )
    decision = decide_l8_clock_skew_verdict(mutate(broken_product))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == expected_reason.value


@pytest.mark.parametrize('mutate', _L8_RED_CASES)
def test_l8_product_defect_after_proven_fault_is_red(mutate: L8Mutate) -> None:
    decision = decide_l8_clock_skew_verdict(mutate(_clean_l8()))
    assert decision.verdict is Verdict.RED
    assert decision.reason == Tier2VerdictReason.PRODUCT_DEFECT.value


# --------------------------------------------------------------------------- #
# L46: async failover negative control
# --------------------------------------------------------------------------- #


_L46_INCONCLUSIVE_CASES: tuple[tuple[str, L46Mutate, Tier2VerdictReason], ...] = (
    (
        'post_fault_error',
        lambda obs: replace(obs, post_fault_error='RuntimeError: failover harness error'),
        Tier2VerdictReason.POST_FAULT_HARNESS_ERROR,
    ),
    (
        'async_replication_not_ready',
        lambda obs: replace(obs, async_replication_ready=False),
        Tier2VerdictReason.ASYNC_CONTROL_NOT_PROVEN,
    ),
    (
        'baseline_not_replicated',
        lambda obs: replace(obs, baseline_replicated=False),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'baseline_feed_events_zero',
        lambda obs: replace(obs, baseline_feed_events=0, standby_feed_events_before_replay=0),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'replication_not_cut',
        lambda obs: replace(obs, replication_cut=False),
        Tier2VerdictReason.ASYNC_CONTROL_NOT_PROVEN,
    ),
)

_L46_RED_CASES: tuple[L46Mutate, ...] = (
    lambda obs: replace(obs, baseline_echo_preserved=False),
    lambda obs: replace(obs, standby_feed_events_before_replay=11),
    lambda obs: replace(obs, lost_plain_send_absent=False),
    lambda obs: replace(obs, lost_claim_body_runs=1),
    lambda obs: replace(obs, lost_end_recovered_worker_crashed=False),
    lambda obs: replace(obs, followup_completed_exact=False),
)


def test_l46_green_and_setup_failed() -> None:
    green = decide_l46_async_failover_verdict(_clean_l46())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof

    setup_failed = decide_l46_async_failover_verdict(replace(_clean_l46(), setup_failed=True))
    assert setup_failed.verdict is Verdict.SETUP_FAILED
    assert setup_failed.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_id', 'mutate', 'expected_reason'),
    _L46_INCONCLUSIVE_CASES,
    ids=[case_id for case_id, _, _ in _L46_INCONCLUSIVE_CASES],
)
def test_l46_missing_fault_proof_is_inconclusive_even_with_broken_product(
    case_id: str,
    mutate: L46Mutate,
    expected_reason: Tier2VerdictReason,
) -> None:
    _ = case_id
    broken_product = replace(
        _clean_l46(),
        baseline_echo_preserved=False,
        lost_plain_send_absent=False,
        lost_claim_body_runs=1,
        followup_completed_exact=False,
    )
    decision = decide_l46_async_failover_verdict(mutate(broken_product))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == expected_reason.value


@pytest.mark.parametrize('mutate', _L46_RED_CASES)
def test_l46_product_defect_after_proven_fault_is_red(mutate: L46Mutate) -> None:
    decision = decide_l46_async_failover_verdict(mutate(_clean_l46()))
    assert decision.verdict is Verdict.RED
    assert decision.reason == Tier2VerdictReason.PRODUCT_DEFECT.value


# --------------------------------------------------------------------------- #
# L43: standby clock offset + synchronous failover
# --------------------------------------------------------------------------- #


_L43_INCONCLUSIVE_CASES: tuple[tuple[str, L43Mutate, Tier2VerdictReason], ...] = (
    (
        'post_fault_error',
        lambda obs: replace(obs, post_fault_error='RuntimeError: scrape failed'),
        Tier2VerdictReason.POST_FAULT_HARNESS_ERROR,
    ),
    (
        'pre_sync_not_ready',
        lambda obs: replace(obs, pre_sync_ready=False),
        Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET,
    ),
    (
        'standby_offset_none',
        lambda obs: replace(obs, standby_offset_s=None),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'standby_offset_out_of_tolerance',
        lambda obs: replace(obs, standby_offset_s=70.0),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'standby_offset_not_exceeding_stale',
        lambda obs: replace(obs, standby_offset_exceeds_stale=False),
        Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN,
    ),
    (
        'gated_task_count_zero',
        lambda obs: replace(obs, gated_task_count=0),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'gated_not_running_before',
        lambda obs: replace(obs, gated_running_before=False),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'pre_schedules_not_fired',
        lambda obs: replace(obs, pre_schedules_fired=False),
        Tier2VerdictReason.SCHEDULE_PRECONDITION_NOT_MET,
    ),
    (
        'failover_not_promoted',
        lambda obs: replace(obs, failover_promoted=False),
        Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN,
    ),
)

_L43_RED_CASES: tuple[L43Mutate, ...] = (
    lambda obs: replace(obs, pre_echo_preserved=False),
    lambda obs: replace(obs, gated_still_open_after_promote=False),
    lambda obs: replace(obs, leases_held=False),
    lambda obs: replace(obs, recovery_deltas_zero=False),
    lambda obs: replace(obs, duplicate_slots=1),
    lambda obs: replace(obs, gated_completed_attempt1_exact=False),
    lambda obs: replace(obs, followup_completed_exact=False),
)


def test_l43_green_and_setup_failed() -> None:
    green = decide_l43_standby_clock_failover_verdict(_clean_l43())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof

    setup_failed = decide_l43_standby_clock_failover_verdict(replace(_clean_l43(), setup_failed=True))
    assert setup_failed.verdict is Verdict.SETUP_FAILED
    assert setup_failed.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_id', 'mutate', 'expected_reason'),
    _L43_INCONCLUSIVE_CASES,
    ids=[case_id for case_id, _, _ in _L43_INCONCLUSIVE_CASES],
)
def test_l43_missing_fault_proof_is_inconclusive_even_with_broken_product(
    case_id: str,
    mutate: L43Mutate,
    expected_reason: Tier2VerdictReason,
) -> None:
    _ = case_id
    broken_product = replace(
        _clean_l43(),
        leases_held=False,
        recovery_deltas_zero=False,
        duplicate_slots=2,
        gated_completed_attempt1_exact=False,
    )
    decision = decide_l43_standby_clock_failover_verdict(mutate(broken_product))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == expected_reason.value


@pytest.mark.parametrize('mutate', _L43_RED_CASES)
def test_l43_product_defect_after_proven_fault_is_red(mutate: L43Mutate) -> None:
    decision = decide_l43_standby_clock_failover_verdict(mutate(_clean_l43()))
    assert decision.verdict is Verdict.RED
    assert decision.reason == Tier2VerdictReason.PRODUCT_DEFECT.value


# --------------------------------------------------------------------------- #
# L41: PgBouncer restart under load
# --------------------------------------------------------------------------- #


_L41_INCONCLUSIVE_CASES: tuple[tuple[str, L41Mutate, Tier2VerdictReason], ...] = (
    (
        'post_fault_error',
        lambda obs: replace(obs, post_fault_error='RuntimeError: pgbouncer inspect failed'),
        Tier2VerdictReason.POST_FAULT_HARNESS_ERROR,
    ),
    (
        'split_session_url_not_configured',
        lambda obs: replace(obs, split_session_url_configured=False),
        Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN,
    ),
    (
        'session_listener_not_connected',
        lambda obs: replace(obs, session_listener_connected=False),
        Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN,
    ),
    (
        'pgbouncer_not_transaction_mode',
        lambda obs: replace(obs, pgbouncer_transaction_mode=False),
        Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN,
    ),
    (
        'pgbouncer_clients_before_zero',
        lambda obs: replace(obs, pgbouncer_clients_before=0),
        Tier2VerdictReason.PGBOUNCER_CONFIG_NOT_PROVEN,
    ),
    (
        'load_task_count_zero',
        lambda obs: replace(obs, load_task_count=0),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'load_tasks_not_running_before',
        lambda obs: replace(obs, load_tasks_running_before=False),
        Tier2VerdictReason.PRE_WORKLOAD_NOT_READY,
    ),
    (
        'pgbouncer_not_stopped',
        lambda obs: replace(obs, pgbouncer_stopped_during_fault=False),
        Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN,
    ),
    (
        'pgbouncer_not_restarted',
        lambda obs: replace(obs, pgbouncer_restarted=False),
        Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN,
    ),
    (
        'tasks_not_open_during_outage',
        lambda obs: replace(obs, tasks_still_open_during_outage=False),
        Tier2VerdictReason.HELD_ENDS_NOT_PROVEN,
    ),
    (
        'downtime_none',
        lambda obs: replace(obs, downtime_s=None),
        Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS,
    ),
    (
        'downtime_zero',
        lambda obs: replace(obs, downtime_s=0.0),
        Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS,
    ),
    (
        'downtime_not_below_tself',
        lambda obs: replace(obs, below_tself=False),
        Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS,
    ),
)

_L41_RED_CASES: tuple[L41Mutate, ...] = (
    lambda obs: replace(obs, load_tasks_completed_exact=7),
    lambda obs: replace(obs, worker_alive_zero_restarts=False),
    lambda obs: replace(obs, worker_beats_advanced=False),
    lambda obs: replace(obs, pgbouncer_clients_after=0),
    lambda obs: replace(obs, followup_completed_exact=False),
)


def test_l41_green_and_setup_failed() -> None:
    green = decide_l41_pgbouncer_restart_verdict(_clean_l41())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof

    setup_failed = decide_l41_pgbouncer_restart_verdict(replace(_clean_l41(), setup_failed=True))
    assert setup_failed.verdict is Verdict.SETUP_FAILED
    assert setup_failed.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_id', 'mutate', 'expected_reason'),
    _L41_INCONCLUSIVE_CASES,
    ids=[case_id for case_id, _, _ in _L41_INCONCLUSIVE_CASES],
)
def test_l41_missing_fault_proof_is_inconclusive_even_with_broken_product(
    case_id: str,
    mutate: L41Mutate,
    expected_reason: Tier2VerdictReason,
) -> None:
    _ = case_id
    broken_product = replace(
        _clean_l41(),
        load_tasks_completed_exact=0,
        worker_alive_zero_restarts=False,
        worker_beats_advanced=False,
        pgbouncer_clients_after=0,
        followup_completed_exact=False,
    )
    decision = decide_l41_pgbouncer_restart_verdict(mutate(broken_product))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == expected_reason.value


@pytest.mark.parametrize('mutate', _L41_RED_CASES)
def test_l41_product_defect_after_proven_fault_is_red(mutate: L41Mutate) -> None:
    decision = decide_l41_pgbouncer_restart_verdict(mutate(_clean_l41()))
    assert decision.verdict is Verdict.RED
    assert decision.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
