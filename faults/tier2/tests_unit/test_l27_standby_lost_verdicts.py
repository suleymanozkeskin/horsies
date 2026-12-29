"""Unit tests for L27 standby-lost verdicts, bounds, harness helpers, and manifest contracts."""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from perennial import (
    CallName,
    ReplyLost,
    LostReply,
    MaybeSent,
    NotSent,
    ReasonSubject,
    RetryCondition,
    TransientCode,
    TransientError,
)

from faults.tier1.harness.compat_api import (
    Err,
    Ok,
    ReadWaitTimeout,
    Succeeded,
)

from faults.runner.manifest import load_manifest
from faults.runner.model import Ok as ManifestOk
from faults.runner.model import Requirement, RunnerKind
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import (
    END_SEND_LONGEST_WAIT_MS,
    FINALIZING_MARKER_END_S,
    WORST_END_AFTER_DEADLINE_MS,
    end_send_wait_s,
    load_profile_timing,
)
from faults.tier1.harness.report import Verdict
from faults.tier2.harness import observations as obs_mod
from faults.tier2.harness import replication as repl_mod
from faults.tier2.harness.observations import (
    AttemptEventNotSeen,
    AttemptEventReadFailed,
    AttemptEventSeen,
    FinalizeCountersReadFailed,
    FinalizeCountersSample,
    ProducerSendOutcomeKind,
    classify_producer_send_result,
    parse_attempt_completed_events_text,
    parse_finalize_counters_text,
    read_attempt_completed_event,
    scrape_finalize_counters,
    wait_held_ends_zero,
    wait_task_read_bounded,
)
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    SYNC_STANDBY_APP_NAME,
    ActiveSyncRepWaiter,
    ReplicaStatus,
    SyncReplicationSnapshot,
    SyncRepWaiterSample,
    SyncRepWaiterTracker,
    is_sync_standby_absent,
    parse_sync_rep_waiter_sample,
    wait_sync_standby_absent,
)
from faults.tier2.harness.verdicts import (
    L27_END_TASK_COUNT,
    L27_PRODUCER_SEND_COUNT,
    L27_STANDBY_RETURN_SETTLE_S,
    L27StandbyLostObservation,
    L27TaskEndObservation,
    Tier2VerdictReason,
    decide_l27_standby_lost_verdict,
    decide_l27_task_end_verdict,
    derive_l27_standby_lost_bounds,
    l27_run_needs_recovery,
    lost_attempt_end_wait_s,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clean_l27_task_end_obs() -> L27TaskEndObservation:
    return L27TaskEndObservation(
        setup_failed=False,
        post_fault_error=None,
        pre_sync_primary_ready=True,
        expected_tasks=L27_END_TASK_COUNT,
        end_write_deadline_ms=1_000,
        standby_stopped_proven=True,
        syncrep_wait_observed=True,
        standby_absent_during_observe=True,
        waiter_sample_count=40,
        waiter_sample_failed=False,
        cancelled_waiters_count=2,
        bounded_cancelled_waiters_count=2,
        waiters_ended_too_early_count=0,
        waiters_exceeded_deadline_plus_e_count=0,
        cancel_to_reply_samples_s=(0.04, 0.05),
        primary_locally_committed_count=L27_END_TASK_COUNT,
        end_window_metrics_scraped=True,
        finalize_retries_delta=2 * L27_END_TASK_COUNT,
        held_ends_while_stopped=L27_END_TASK_COUNT,
        span_ended_delta=0,
        event_read_failed_while_stopped=False,
        ack_while_standby_stopped=0,
        standby_returned_sync=True,
        child_unbeat_span_s=10.2,
        max_child_unbeat_span_s=24.0,
        held_outage_span_s=11.5,
        held_span_s=25.0,
        worker_alive_zero_restarts=True,
        terminal_wait_timed_out_count=0,
        final_task_statuses=('COMPLETED', 'COMPLETED'),
        final_completed_count=L27_END_TASK_COUNT,
        final_exact_result_count=L27_END_TASK_COUNT,
        final_single_attempt_count=L27_END_TASK_COUNT,
        final_worker_recorded_count=L27_END_TASK_COUNT,
        event_read_failed_after_return=False,
        ack_after_return_count=L27_END_TASK_COUNT,
        post_return_metrics_scraped=True,
        held_ends_after_return=0,
    )


def _clean_l27_standby_lost_obs() -> L27StandbyLostObservation:
    return L27StandbyLostObservation(
        setup_failed=False,
        post_fault_error=None,
        pre_sync_primary_ready=True,
        expected_producer_sends=L27_PRODUCER_SEND_COUNT,
        end_write_deadline_ms=1_000,
        standby_stopped_proven=True,
        standby_absent_during_observe=True,
        syncrep_wait_observed=True,
        end_waiter_sample_count=50,
        end_waiter_sample_failed=False,
        end_cancelled_waiters_count=1,
        end_bounded_cancelled_waiters_count=1,
        end_waiters_ended_too_early_count=0,
        end_waiters_exceeded_deadline_plus_e_count=0,
        end_cancel_to_reply_samples_s=(0.04,),
        producer_waiter_sample_count=50,
        producer_waiter_sample_failed=False,
        producer_cancelled_waiters_count=L27_PRODUCER_SEND_COUNT,
        producer_bounded_cancelled_waiters_count=L27_PRODUCER_SEND_COUNT,
        producer_waiters_ended_too_early_count=0,
        producer_waiters_exceeded_deadline_plus_e_count=0,
        producer_cancel_to_reply_samples_s=(0.03, 0.04, 0.05),
        producer_sends_attempted=L27_PRODUCER_SEND_COUNT,
        producer_sends_succeeded=0,
        producer_sends_retryable_errors=L27_PRODUCER_SEND_COUNT,
        producer_sends_non_retryable_errors=0,
        producer_sends_other_errors=0,
        producer_error_causes=('NoCause', 'NoCause', 'NoCause'),
        producer_primary_committed_count=L27_PRODUCER_SEND_COUNT,
        end_primary_committed_locally=True,
        end_window_metrics_scraped=True,
        finalize_retries_delta=2,
        held_ends_pre_kill=1,
        span_ended_delta=0,
        event_read_failed_pre_kill=False,
        end_ack_before_kill=False,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        pre_primary_timeline=1,
        post_standby_timeline=2,
        standby_had_unacked_send_count=0,
        pre_repoint_end_completed=False,
        proxy_repoint_verified=True,
        child_unbeat_span_s=10.3,
        max_child_unbeat_span_s=24.0,
        proxy_outage_s=5.4,
        liveness_regain_bound_s=25.0,
        end_held_total_s=7.2,
        held_span_s=25.0,
        worker_alive_zero_restarts=True,
        terminal_wait_timed_out=False,
        final_task_status='COMPLETED',
        final_completed=True,
        final_result_exact=True,
        final_attempt_count=1,
        final_recorded_by_recovery=False,
        event_read_failed_after_promotion=False,
        end_ack_after_promotion=True,
        post_promotion_metrics_scraped=True,
        held_ends_after_promotion=0,
    )


def test_derive_l27_standby_lost_bounds_both_profiles() -> None:
    fast_t = load_profile_timing('fast')
    fast = derive_l27_standby_lost_bounds(fast_t)
    assert fast.end_write_deadline_ms == 1_000
    assert fast.end_write_deadline_s == 1.0
    assert fast.worst_end_after_deadline_s == WORST_END_AFTER_DEADLINE_MS / 1_000.0
    assert fast.end_send_longest_wait_s == END_SEND_LONGEST_WAIT_MS / 1_000.0
    assert fast.held_span_s == fast_t.held_span_s == 25.0
    assert fast.fail_closed_window_s == fast_t.fail_closed_window_s == 25.0
    assert fast.max_child_unbeat_span_s == 24.0
    assert fast.end_waiter_min_s == 0.6
    assert fast.end_waiter_max_s == 11.0
    assert fast.producer_waiter_min_s == 29.6
    assert fast.producer_waiter_max_s == 40.0
    assert fast.task_end_observe_s == round(2.0 * 1.0 + end_send_wait_s(1) + end_send_wait_s(2) + 4.0, 3)
    assert fast.failover_end_observe_s == 2.5
    assert fast.task_end_observe_s <= fast.held_span_s - fast.min_span_headroom_s
    assert fast.failover_end_observe_s <= fast.held_span_s - fast.min_span_headroom_s
    assert fast.syncrep_wait_timeout_s == FINALIZING_MARKER_END_S + 15.0
    assert fast.terminal_wait_s == round(
        fast.end_write_deadline_s
        + fast.worst_end_after_deadline_s
        + fast.end_send_longest_wait_s
        + L27_STANDBY_RETURN_SETTLE_S,
        3,
    )

    def_t = load_profile_timing('default-bounds')
    default = derive_l27_standby_lost_bounds(def_t)
    assert default.end_write_deadline_ms == 30_000
    assert default.end_write_deadline_s == 30.0
    assert default.held_span_s == def_t.held_span_s == 95.0
    assert default.max_child_unbeat_span_s == 120.0
    assert default.end_waiter_min_s == 29.6
    assert default.end_waiter_max_s == 40.0
    assert default.task_end_observe_s == round(2.0 * 30.0 + end_send_wait_s(1) + end_send_wait_s(2) + 4.0, 3)
    assert default.failover_end_observe_s == 31.5
    assert default.task_end_observe_s <= default.held_span_s - default.min_span_headroom_s
    assert default.failover_end_observe_s <= default.held_span_s - default.min_span_headroom_s

    too_tight = replace(fast_t, finalizing_stale_threshold_ms=10_000)
    with pytest.raises(ValueError, match='task_end_observe_s'):
        derive_l27_standby_lost_bounds(too_tight)


def test_decide_l27_task_end_green_and_setup_failed() -> None:
    green = decide_l27_task_end_verdict(_clean_l27_task_end_obs())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'standby_stopped=True' in green.fault_proof
    assert 'c2r_s=[0.04, 0.05]' in green.fault_proof

    sf = decide_l27_task_end_verdict(replace(_clean_l27_task_end_obs(), setup_failed=True))
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value
    assert sf.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'TimeoutError: wait'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ('sync_not_ready', {'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
        ('standby_not_stopped', {'standby_stopped_proven': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ('standby_reappeared_early', {'standby_absent_during_observe': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ('zero_waiter_samples', {'waiter_sample_count': 0}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ('waiter_sample_failed', {'waiter_sample_failed': True}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ('no_syncrep_wait', {'syncrep_wait_observed': False}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('event_read_failed_stopped', {'event_read_failed_while_stopped': True}, Tier2VerdictReason.EVENT_FILE_READ_FAILED),
        ('event_read_failed_return', {'event_read_failed_after_return': True}, Tier2VerdictReason.EVENT_FILE_READ_FAILED),
        ('no_primary_local_commit', {'primary_locally_committed_count': 1}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('end_window_scrape_failed', {'end_window_metrics_scraped': False}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('standby_did_not_return', {'standby_returned_sync': False}, Tier2VerdictReason.STANDBY_RETURN_NOT_PROVEN),
        ('post_return_scrape_failed', {'post_return_metrics_scraped': False}, Tier2VerdictReason.POST_FAULT_METRICS_NOT_PROVEN),
        ('held_ends_after_missing', {'held_ends_after_return': None}, Tier2VerdictReason.POST_FAULT_METRICS_NOT_PROVEN),
        ('child_unbeat_missing', {'child_unbeat_span_s': None}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('child_unbeat_exceeds_w_minus_i', {'child_unbeat_span_s': 24.5}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('held_outage_missing', {'held_outage_span_s': None}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('held_outage_exceeds_span', {'held_outage_span_s': 25.5}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    ],
)
def test_decide_l27_task_end_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    # Pair every INCONCLUSIVE condition with RED defects (including span_ended / worker restart / early ack).
    obs = replace(
        _clean_l27_task_end_obs(),
        ack_while_standby_stopped=1,
        span_ended_delta=1,
        worker_alive_zero_restarts=False,
        **overrides,
    )
    out = decide_l27_task_end_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('waiter_exceeded_deadline_plus_e', {'waiters_exceeded_deadline_plus_e_count': 1}),
        ('waiter_ended_too_early', {'waiters_ended_too_early_count': 1}),
        ('only_one_bounded_waiter', {'bounded_cancelled_waiters_count': 1}),
        ('retries_met_only_first_sends', {'finalize_retries_delta': L27_END_TASK_COUNT}),
        ('retries_below_per_task_replay', {'finalize_retries_delta': 2 * L27_END_TASK_COUNT - 1}),
        ('ack_while_standby_stopped', {'ack_while_standby_stopped': 1}),
        ('held_ends_dropped', {'held_ends_while_stopped': 1}),
        ('span_ended_inside_bounds', {'span_ended_delta': 1}),
        ('worker_restarted_inside_bounds', {'worker_alive_zero_restarts': False}),
        ('terminal_wait_timed_out', {'terminal_wait_timed_out_count': 1, 'final_task_statuses': ('COMPLETED', 'FINALIZING')}),
        ('incomplete_after_return', {'final_completed_count': 1}),
        ('wrong_result', {'final_exact_result_count': 1}),
        ('multiple_attempts', {'final_single_attempt_count': 1}),
        ('recorded_by_recovery', {'final_worker_recorded_count': 1}),
        ('missing_ack_after_return', {'ack_after_return_count': 1}),
        ('held_ends_not_cleared', {'held_ends_after_return': 1}),
    ],
)
def test_decide_l27_task_end_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l27_task_end_verdict(replace(_clean_l27_task_end_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None
    if case_name == 'terminal_wait_timed_out':
        assert 'FINALIZING' in out.fault_proof


def test_decide_l27_standby_lost_green_and_setup_failed() -> None:
    green = decide_l27_standby_lost_verdict(_clean_l27_standby_lost_obs())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'timeline=1->2' in green.fault_proof

    sf = decide_l27_standby_lost_verdict(replace(_clean_l27_standby_lost_obs(), setup_failed=True))
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value


def test_decide_l27_standby_lost_post_fault_error_precedes_fence_check() -> None:
    obs = replace(
        _clean_l27_standby_lost_obs(),
        post_fault_error='RuntimeError: early failure',
        primary_killed_fenced=False,
        standby_promoted_new_timeline=False,
    )
    out = decide_l27_standby_lost_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE
    assert out.reason == Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value


def test_decide_l27_standby_lost_acknowledged_loss_is_red_even_if_retries_zero() -> None:
    obs_end = replace(
        _clean_l27_standby_lost_obs(),
        end_ack_before_kill=True,
        pre_repoint_end_completed=False,
        finalize_retries_delta=0,
        held_ends_pre_kill=0,
    )
    out_end = decide_l27_standby_lost_verdict(obs_end)
    assert out_end.verdict is Verdict.RED
    assert out_end.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out_end.fault_proof is not None

    obs_send = replace(
        _clean_l27_standby_lost_obs(),
        producer_sends_succeeded=1,
        producer_sends_retryable_errors=2,
        standby_had_unacked_send_count=0,
    )
    out_send = decide_l27_standby_lost_verdict(obs_send)
    assert out_send.verdict is Verdict.RED
    assert out_send.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out_send.fault_proof is not None


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'RuntimeError: proxy'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ('sync_not_ready', {'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
        ('standby_not_stopped', {'standby_stopped_proven': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ('standby_not_absent', {'standby_absent_during_observe': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ('primary_not_killed', {'primary_killed_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ('primary_fence_broken', {'primary_remained_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ('standby_not_promoted', {'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
        ('event_read_failed_pre_kill', {'event_read_failed_pre_kill': True}, Tier2VerdictReason.EVENT_FILE_READ_FAILED),
        ('event_read_failed_post_prom', {'event_read_failed_after_promotion': True}, Tier2VerdictReason.EVENT_FILE_READ_FAILED),
        ('end_already_on_standby', {'pre_repoint_end_completed': True}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('send_already_on_standby', {'standby_had_unacked_send_count': 1}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('end_waiter_samples_zero', {'end_waiter_sample_count': 0}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ('end_waiter_sample_failed', {'end_waiter_sample_failed': True}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ('producer_waiter_samples_zero', {'producer_waiter_sample_count': 0}, Tier2VerdictReason.WAITER_SAMPLE_NOT_PROVEN),
        ('sends_not_attempted', {'producer_sends_attempted': 2}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('sends_not_committed_locally', {'producer_primary_committed_count': 2}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('no_syncrep_wait', {'syncrep_wait_observed': False}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('end_not_committed_locally', {'end_primary_committed_locally': False}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('end_window_scrape_failed', {'end_window_metrics_scraped': False}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('proxy_repoint_failed', {'proxy_repoint_verified': False}, Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
        ('post_prom_scrape_failed', {'post_promotion_metrics_scraped': False}, Tier2VerdictReason.POST_FAULT_METRICS_NOT_PROVEN),
        ('held_ends_missing_post_prom', {'held_ends_after_promotion': None}, Tier2VerdictReason.POST_FAULT_METRICS_NOT_PROVEN),
        ('child_unbeat_over_bound', {'child_unbeat_span_s': 24.5}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('proxy_outage_over_rb', {'proxy_outage_s': 25.5}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('end_held_over_span', {'end_held_total_s': 26.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
    ],
)
def test_decide_l27_standby_lost_inconclusive_paths(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    obs = replace(
        _clean_l27_standby_lost_obs(),
        final_completed=False,
        span_ended_delta=1,
        worker_alive_zero_restarts=False,
        **overrides,
    )
    out = decide_l27_standby_lost_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('send_non_retryable_err', {'producer_sends_retryable_errors': 2, 'producer_sends_non_retryable_errors': 1}),
        ('send_other_err', {'producer_sends_retryable_errors': 2, 'producer_sends_other_errors': 1}),
        ('producer_waiter_over_deadline_plus_e', {'producer_waiters_exceeded_deadline_plus_e_count': 1}),
        ('producer_waiter_too_early', {'producer_waiters_ended_too_early_count': 1}),
        ('producer_waiters_fewer_than_sends', {'producer_bounded_cancelled_waiters_count': 2}),
        ('end_waiter_over_deadline_plus_e', {'end_waiters_exceeded_deadline_plus_e_count': 1}),
        ('end_waiter_too_early', {'end_waiters_ended_too_early_count': 1}),
        ('end_waiter_not_bounded', {'end_bounded_cancelled_waiters_count': 0}),
        ('retries_zero', {'finalize_retries_delta': 0}),
        ('held_ends_zero', {'held_ends_pre_kill': 0}),
        ('span_ended', {'span_ended_delta': 1}),
        ('worker_restarted', {'worker_alive_zero_restarts': False}),
        ('terminal_wait_timed_out', {'terminal_wait_timed_out': True, 'final_task_status': 'FINALIZING'}),
        ('not_completed', {'final_completed': False}),
        ('wrong_result', {'final_result_exact': False}),
        ('two_attempts', {'final_attempt_count': 2}),
        ('recorded_by_recovery', {'final_recorded_by_recovery': True}),
        ('no_ack_after_prom', {'end_ack_after_promotion': False}),
        ('held_ends_remaining', {'held_ends_after_promotion': 1}),
    ],
)
def test_decide_l27_standby_lost_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l27_standby_lost_verdict(replace(_clean_l27_standby_lost_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None
    if case_name == 'terminal_wait_timed_out':
        assert 'status=FINALIZING' in out.fault_proof


# --------------------------------------------------------------------------- #
# Unit tests for moved harness helpers (replication & observations)
# --------------------------------------------------------------------------- #


def test_is_sync_standby_absent_and_wait_sync_standby_absent() -> None:
    base = SyncReplicationSnapshot(
        in_recovery=False,
        timeline_id=1,
        fsync='on',
        synchronous_commit='on',
        synchronous_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
        replicas=(),
        server_now_epoch=1700000000.5,
    )
    assert is_sync_standby_absent(base)
    # Any pg_stat_replication row for pg_standby (even async) fails strict absence.
    with_async = replace(
        base,
        replicas=(ReplicaStatus(SYNC_STANDBY_APP_NAME, 'streaming', 'async', None, None, None, None),),
    )
    assert not is_sync_standby_absent(with_async)
    # Unrelated standby row does not fail absence for pg_standby.
    with_other = replace(
        base,
        replicas=(ReplicaStatus('other_replica', 'streaming', 'async', None, None, None, None),),
    )
    assert is_sync_standby_absent(with_other)
    assert not is_sync_standby_absent(replace(base, synchronous_commit='off'))
    assert not is_sync_standby_absent(replace(base, synchronous_standby_names=''))
    assert not is_sync_standby_absent(replace(base, in_recovery=True))

    orig_fetch = repl_mod.fetch_sync_replication_snapshot
    seq = iter([with_async, base])
    try:
        repl_mod.fetch_sync_replication_snapshot = lambda _url: next(seq)  # type: ignore[assignment]
        found = wait_sync_standby_absent('postgresql://unused', timeout_s=2.0, poll_s=0.001)
        assert found is base and found.server_now_epoch == 1700000000.5

        repl_mod.fetch_sync_replication_snapshot = lambda _url: with_async  # type: ignore[assignment]
        missed = wait_sync_standby_absent('postgresql://unused', timeout_s=0.01, poll_s=0.001)
        assert missed is None
    finally:
        repl_mod.fetch_sync_replication_snapshot = orig_fetch


def test_sync_rep_waiter_parser_and_tracker_all_paths() -> None:
    empty_sample = parse_sync_rep_waiter_sample([(1_000_000, None, None, None)])
    assert empty_sample.server_now_us == 1_000_000
    assert empty_sample.waiters == ()

    with pytest.raises(ValueError, match='Empty result'):
        parse_sync_rep_waiter_sample([])
    with pytest.raises(ValueError, match='Invalid SyncRep'):
        parse_sync_rep_waiter_sample([(None, None, None, None)])

    parsed = parse_sync_rep_waiter_sample(
        [
            (2_000_000, 42, 1_500_000, 'SELECT * FROM perennial_complete_tasks_fused($1)'),
            (2_000_000, 43, 1_600_000, 'SELECT outcome, task_id FROM perennial_enqueue_task($1)'),
        ],
    )
    assert len(parsed.waiters) == 2

    end_tracker = SyncRepWaiterTracker(query_substring='perennial_complete_tasks_fused')
    prod_tracker = SyncRepWaiterTracker(query_substring='perennial_enqueue_task')
    t0 = 100_000_000  # 100.0 s in microseconds
    # Sample 1: initial end waiter (pid 10) + producer waiter (pid 20)
    s1 = SyncRepWaiterSample(
        server_now_us=t0 + 200_000,
        waiters=(
            ActiveSyncRepWaiter(10, t0, 'SELECT * FROM perennial_complete_tasks_fused($1)'),
            ActiveSyncRepWaiter(20, t0 + 100_000, 'SELECT * FROM perennial_enqueue_task($1)'),
        ),
    )
    end_tracker.record_sample(s1)
    prod_tracker.record_sample(s1)

    # Sample 2 at t0 + 1.04 s: pid 10 disappeared (wait_s = 1.04 s, c2r = +0.04 s), pid 20 still waiting
    s2 = SyncRepWaiterSample(
        server_now_us=t0 + 1_040_000,
        waiters=(
            ActiveSyncRepWaiter(20, t0 + 100_000, 'SELECT * FROM perennial_enqueue_task($1)'),
        ),
    )
    end_tracker.record_sample(s2)
    prod_tracker.record_sample(s2)

    # Sample 3 at t0 + 1.15 s: pid 20 disappeared (wait_s = 1.05 s, c2r = +0.05 s); replay pid 11 enters
    s3 = SyncRepWaiterSample(
        server_now_us=t0 + 1_150_000,
        waiters=(
            ActiveSyncRepWaiter(11, t0 + 1_100_000, 'SELECT * FROM perennial_complete_tasks_fused($1)'),
        ),
    )
    end_tracker.record_sample(s3)
    prod_tracker.record_sample(s3)

    # Sample 4 at t0 + 2.16 s: replay pid 11 disappeared (wait_s = 1.06 s, c2r = +0.06 s);
    # a 3rd waiter pid 12 just started 0.1 s ago (still active < deadline -> NOT an error).
    s4 = SyncRepWaiterSample(
        server_now_us=t0 + 2_160_000,
        waiters=(
            ActiveSyncRepWaiter(12, t0 + 2_060_000, 'SELECT * FROM perennial_complete_tasks_fused($1)'),
        ),
    )
    end_tracker.record_sample(s4)
    prod_tracker.record_sample(s4)

    end_sum = end_tracker.summarize(deadline_s=1.0, lower_tolerance_s=0.4, worst_end_after_deadline_s=10.0)
    assert end_sum.sample_count == 4
    assert end_sum.cancelled_waiters_count == 2
    assert end_sum.bounded_cancelled_waiters_count == 2
    assert end_sum.ended_too_early_count == 0
    assert end_sum.exceeded_deadline_plus_e_count == 0
    assert end_sum.still_active_count == 1
    assert end_sum.cancel_to_reply_samples_s == (0.04, 0.06)
    assert not end_tracker.has_active_waiter_past_deadline(deadline_s=1.0)

    prod_sum = prod_tracker.summarize(deadline_s=1.0, lower_tolerance_s=0.4, worst_end_after_deadline_s=10.0)
    assert prod_sum.cancelled_waiters_count == 1
    assert prod_sum.bounded_cancelled_waiters_count == 1
    assert prod_sum.cancel_to_reply_samples_s == (0.05,)

    # Stuck waiter exceeding deadline + E (e.g. NoReplyWithinBound leaving backend in SyncRep) -> flagged.
    stuck = SyncRepWaiterTracker(query_substring='perennial_complete_tasks_fused')
    stuck.record_sample(
        SyncRepWaiterSample(
            server_now_us=t0 + 100_000,
            waiters=(ActiveSyncRepWaiter(99, t0, 'perennial_complete_tasks_fused'),),
        ),
    )
    stuck.record_sample(
        SyncRepWaiterSample(
            server_now_us=t0 + 11_200_000,
            waiters=(ActiveSyncRepWaiter(99, t0, 'perennial_complete_tasks_fused'),),
        ),
    )
    assert stuck.has_active_waiter_past_deadline(deadline_s=1.0)
    stuck_sum = stuck.summarize(deadline_s=1.0, lower_tolerance_s=0.4, worst_end_after_deadline_s=10.0)
    assert stuck_sum.exceeded_deadline_plus_e_count == 1
    assert stuck_sum.bounded_cancelled_waiters_count == 0

    # Waiter ending too early (< deadline - tol) -> flagged.
    early = SyncRepWaiterTracker(query_substring='perennial_complete_tasks_fused')
    early.record_sample(
        SyncRepWaiterSample(
            server_now_us=t0 + 50_000,
            waiters=(ActiveSyncRepWaiter(77, t0, 'perennial_complete_tasks_fused'),),
        ),
    )
    early.record_sample(SyncRepWaiterSample(server_now_us=t0 + 200_000, waiters=()))
    early_sum = early.summarize(deadline_s=1.0, lower_tolerance_s=0.4, worst_end_after_deadline_s=10.0)
    assert early_sum.ended_too_early_count == 1
    assert early_sum.bounded_cancelled_waiters_count == 0


def test_attempt_completed_event_reader_closed_outcomes(tmp_path: Path) -> None:
    # Missing file -> NotSeen.
    missing = tmp_path / 'events.jsonl'
    assert isinstance(
        read_attempt_completed_event(missing, task_id='t1', allow_partial_last_line=False),
        AttemptEventNotSeen,
    )

    # Complete JSONL -> Seen / NotSeen.
    seen_text = '{"task_id": "t1"}\n{"task_id": "t2"}\n'
    assert isinstance(
        parse_attempt_completed_events_text(seen_text, task_id='t2', allow_partial_last_line=False),
        AttemptEventSeen,
    )
    assert isinstance(
        parse_attempt_completed_events_text(seen_text, task_id='t3', allow_partial_last_line=False),
        AttemptEventNotSeen,
    )

    # Partial unterminated last line: NotSeen during poll, ReadFailed on strict final read.
    partial_text = '{"task_id": "t1"}\n{"task_id": "t2'
    poll_out = parse_attempt_completed_events_text(
        partial_text,
        task_id='t2',
        allow_partial_last_line=True,
    )
    assert isinstance(poll_out, AttemptEventNotSeen) and poll_out.partial_last_line_ignored
    strict_out = parse_attempt_completed_events_text(
        partial_text,
        task_id='t2',
        allow_partial_last_line=False,
    )
    assert isinstance(strict_out, AttemptEventReadFailed)

    # Malformed interior line fails even when allow_partial_last_line=True.
    bad_mid = '{"task_id": "t1"}\nnot-json\n{"task_id": "t2"}\n'
    assert isinstance(
        parse_attempt_completed_events_text(bad_mid, task_id='t2', allow_partial_last_line=True),
        AttemptEventReadFailed,
    )

    # Non-object JSON fails.
    assert isinstance(
        parse_attempt_completed_events_text('[1, 2, 3]\n', task_id='t1', allow_partial_last_line=False),
        AttemptEventReadFailed,
    )

    # Unreadable path (directory triggers OSError) -> ReadFailed (never silent NotSeen).
    as_dir = tmp_path / 'dir_not_file'
    as_dir.mkdir()
    assert isinstance(
        read_attempt_completed_event(as_dir, task_id='t1', allow_partial_last_line=False, final_retries=1),
        AttemptEventReadFailed,
    )


def test_finalize_counters_scraper_and_wait_held_ends_zero() -> None:
    sample_text = (
        'perennial_end_path_retries_total{cause="send_failed"} 4\n'
        'perennial_end_path_held_ends 2\n'
        'perennial_end_path_span_ended_total 0\n'
    )
    parsed = parse_finalize_counters_text(sample_text)
    assert parsed == FinalizeCountersSample(phase1_retries=4, held_ends=2, span_ended=0)
    assert isinstance(parse_finalize_counters_text(''), FinalizeCountersReadFailed)

    class _FakeMetricsClient:
        def __init__(self, responses: list[str | Exception]) -> None:
            self._responses = list(responses)
            self._idx = 0

        def get_metrics_text(self) -> str:
            val = self._responses[min(self._idx, len(self._responses) - 1)]
            self._idx += 1
            if isinstance(val, Exception):
                raise val
            return val

    ok_client = _FakeMetricsClient([sample_text])
    assert scrape_finalize_counters(ok_client) == FinalizeCountersSample(4, 2, 0)  # type: ignore[arg-type]

    err_client = _FakeMetricsClient([OSError('connection refused')])
    assert isinstance(scrape_finalize_counters(err_client), FinalizeCountersReadFailed)  # type: ignore[arg-type]

    # wait_held_ends_zero: drains to 0 cleanly.
    drain_client = _FakeMetricsClient(
        [
            sample_text,
            'perennial_end_path_retries_total{cause="send_failed"} 4\n'
            'perennial_end_path_held_ends 0\n'
            'perennial_end_path_span_ended_total 0\n',
        ],
    )
    drained = asyncio.run(
        wait_held_ends_zero(drain_client, timeout_s=1.0, poll_s=0.001),  # type: ignore[arg-type]
    )
    assert drained.held_ends == 0 and drained.sample_count == 2

    # wait_held_ends_zero: zero scrapes succeed -> held_ends=None (INCONCLUSIVE, never RED).
    dead_client = _FakeMetricsClient([OSError('worker unreachable')])
    failed = asyncio.run(
        wait_held_ends_zero(dead_client, timeout_s=0.01, poll_s=0.001),  # type: ignore[arg-type]
    )
    assert failed.held_ends is None and failed.scrape_failures >= 1


def test_wait_task_read_bounded_returns_timeout_as_data() -> None:
    @dataclass
    class _FakeRow:
        status: str

    @dataclass
    class _FakeDetail:
        task_row: _FakeRow

    class _FakeHandle:
        def __init__(self, result: Any) -> None:
            self.task_id = uuid4()
            self._result = result

        async def get_async(self, *, wait_ms: int) -> Any:
            _ = wait_ms
            return self._result

    orig_read = obs_mod.read_task_detail_retry
    try:
        # Case 1: handle returns Ok -> timed_out=False.
        async def _read_completed(*_a: Any, **_kw: Any) -> Any:
            return _FakeDetail(_FakeRow('COMPLETED'))

        obs_mod.read_task_detail_retry = _read_completed  # type: ignore[assignment]
        ok_out = asyncio.run(
            wait_task_read_bounded(
                None,  # type: ignore[arg-type]
                _FakeHandle(Ok(Succeeded('val'))),  # type: ignore[arg-type]
                timeout_s=0.1,
            ),
        )
        assert not ok_out.timed_out and ok_out.last_status == 'COMPLETED'

        # Case 2: handle times out while row remains FINALIZING -> timed_out=True with status as data.
        async def _read_finalizing(*_a: Any, **_kw: Any) -> Any:
            return _FakeDetail(_FakeRow('FINALIZING'))

        obs_mod.read_task_detail_retry = _read_finalizing  # type: ignore[assignment]
        to_out = asyncio.run(
            wait_task_read_bounded(
                None,  # type: ignore[arg-type]
                _FakeHandle(Err(ReadWaitTimeout())),  # type: ignore[arg-type]
                timeout_s=0.01,
                min_slice_ms=5,
                slice_max_ms=10,
            ),
        )
        assert to_out.timed_out and to_out.last_status == 'FINALIZING'
    finally:
        obs_mod.read_task_detail_retry = orig_read


def test_classify_producer_send_result_variants() -> None:
    assert classify_producer_send_result(Ok('handle')).kind is ProducerSendOutcomeKind.SUCCEEDED

    subject = ReasonSubject(call=CallName.SEND, target=None)
    transient_err = NotSent(
        TransientError(
            code=TransientCode.DATABASE_STATEMENT_TIMED_OUT,
            subject=subject,
            detail='sync wait timed out',
        ),
    )
    retryable_cls = classify_producer_send_result(transient_err)
    assert retryable_cls.kind is ProducerSendOutcomeKind.RETRYABLE_ENQUEUE_FAILED
    assert retryable_cls.error_type == 'TransientError'

    lost_reply = MaybeSent(
        LostReply(
            retry=RetryCondition.ONLY_AS_REPEAT,
            why=ReplyLost(),
            subject=subject,
            detail='lost reply',
        ),
        None,  # type: ignore[arg-type]
    )
    lost_cls = classify_producer_send_result(lost_reply)
    assert lost_cls.kind is ProducerSendOutcomeKind.RETRYABLE_ENQUEUE_FAILED
    assert lost_cls.error_type == 'LostReply'

    class _OtherSendErr:
        pass

    other_cls = classify_producer_send_result(Err(_OtherSendErr()))  # type: ignore[arg-type]
    assert other_cls.kind is ProducerSendOutcomeKind.OTHER_SEND_ERROR
    assert other_cls.error_type == '_OtherSendErr'


def test_l27_manifest_markers_and_fault_plan_contract() -> None:
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, ManifestOk), loaded
    by_id = {e.id: e for e in loaded.value.entries if e.id in {'L27-task-end', 'L27-standby-lost'}}
    assert set(by_id.keys()) == {'L27-task-end', 'L27-standby-lost'}
    assert by_id['L27-task-end'].cell == 'task-end-survives-outage/standby-lost'
    assert by_id['L27-standby-lost'].cell == 'sync-replication-no-loss/standby-lost'
    for entry in by_id.values():
        assert entry.runner is RunnerKind.HARNESS_ROW

    assert by_id['L27-task-end'].requires == (Requirement.DOCKER_TIER2,)
    assert by_id['L27-standby-lost'].requires == (Requirement.DOCKER_TIER2, Requirement.PROFILE_DEFAULT_BOUNDS)

    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L27-task-end' in markers
    assert 'L27-standby-lost' in markers

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'L27-task-end' in readme_text
    assert 'L27-standby-lost' in readme_text

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    if script_path.is_file():
        mod_name = '_group_verify_l27_contract'
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        assert spec is not None and spec.loader is not None
        gv_mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = gv_mod
        try:
            spec.loader.exec_module(gv_mod)
            planned = gv_mod.plan_fault_rows(
                REPO_ROOT,
                'L27-task-end,L27-standby-lost',
                gv_mod.FaultProfileChoice.BOTH,
            )
            assert isinstance(planned, gv_mod.Ok), planned
            assert len(planned.value.entries) == 2
            for plan_entry in planned.value.entries:
                assert plan_entry.tier is gv_mod.FaultTier.TIER2
                assert plan_entry.targets == ('faults/tier2/tests/test_l27_standby_lost.py',)
                assert set(plan_entry.rows) == {'L27-task-end', 'L27-standby-lost'}
                assert dict(plan_entry.row_judges) == {
                    'L27-standby-lost': gv_mod.RowJudgePolicy(
                        gv_mod.DefaultBoundsOnly(frozenset({Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value})),
                        gv_mod.AmberRefused(),
                    ),
                }
        finally:
            sys.modules.pop(mod_name, None)


def test_l27_a_worker_that_stopped_itself_leaves_its_run_to_a_reaper() -> None:
    clean = _clean_l27_standby_lost_obs()
    stopped = replace(
        clean,
        worker_alive_zero_restarts=False,
        terminal_wait_timed_out=True,
        final_task_status='RUNNING',
        final_completed=False,
    )
    assert l27_run_needs_recovery(stopped)
    assert not l27_run_needs_recovery(clean), 'the worker stored the end itself'
    assert not l27_run_needs_recovery(replace(stopped, worker_alive_zero_restarts=True)), 'a live worker owes the end'
    assert not l27_run_needs_recovery(replace(stopped, standby_promoted_new_timeline=False)), 'no database to recover on'
    assert not l27_run_needs_recovery(replace(stopped, final_task_status='FAILED')), 'the run has its end'

    row = (REPO_ROOT / 'faults/tier2/tests/test_l27_standby_lost.py').read_text(encoding='utf-8')
    standby_lost = row[row.index("@pytest.mark.fault_row('L27-standby-lost')"):]
    assert standby_lost.index('_end_run_by_recovery(') < standby_lost.index('verify_and_record_many('), (
        'recovery ends the run before the shared invariants read it'
    )


@pytest.mark.parametrize('profile', ['fast', 'default-bounds'])
def test_l46_waits_for_the_end_of_a_lost_attempt_in_each_profile(profile: str) -> None:
    timing = load_profile_timing(profile)
    assert lost_attempt_end_wait_s(timing) > timing.lost_attempt_end_span_s + timing.check_interval_s
    row = (REPO_ROOT / 'faults/tier2/tests/test_l46_async_failover.py').read_text(encoding='utf-8')
    assert 'recovery_deadline = time.monotonic() + lost_attempt_end_wait_s(timing)' in row
