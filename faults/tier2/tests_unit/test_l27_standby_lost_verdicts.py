"""Unit tests for L27 standby-lost verdict deciders, bound derivation, and manifest contracts."""

from __future__ import annotations

import importlib.util
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from faults.runner.manifest import load_manifest
from faults.runner.model import Ok, Requirement, RunnerKind
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import load_profile_timing
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    L27_END_TASK_COUNT,
    L27_MIN_SPAN_HEADROOM_S,
    L27_PRODUCER_SEND_COUNT,
    L27StandbyLostObservation,
    L27TaskEndObservation,
    Tier2VerdictReason,
    decide_l27_standby_lost_verdict,
    decide_l27_task_end_verdict,
    derive_l27_standby_lost_bounds,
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
        primary_locally_committed_count=L27_END_TASK_COUNT,
        metrics_scraped_while_stopped=True,
        finalize_retries_delta=3,
        held_ends_while_stopped=L27_END_TASK_COUNT,
        span_ended_delta=0,
        ack_while_standby_stopped=0,
        standby_returned_sync=True,
        worker_alive_zero_restarts=True,
        final_completed_count=L27_END_TASK_COUNT,
        final_exact_result_count=L27_END_TASK_COUNT,
        final_single_attempt_count=L27_END_TASK_COUNT,
        final_worker_recorded_count=L27_END_TASK_COUNT,
        ack_after_return_count=L27_END_TASK_COUNT,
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
        producer_sends_attempted=L27_PRODUCER_SEND_COUNT,
        producer_sends_succeeded=0,
        producer_sends_retryable_errors=L27_PRODUCER_SEND_COUNT,
        producer_primary_committed_count=L27_PRODUCER_SEND_COUNT,
        end_primary_committed_locally=True,
        metrics_scraped_pre_kill=True,
        finalize_retries_delta=2,
        held_ends_pre_kill=1,
        span_ended_delta=0,
        end_ack_before_kill=False,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        pre_primary_timeline=1,
        post_standby_timeline=2,
        standby_had_unacked_send_count=0,
        pre_repoint_end_completed=False,
        proxy_repoint_verified=True,
        worker_alive_zero_restarts=True,
        final_completed=True,
        final_result_exact=True,
        final_attempt_count=1,
        final_recorded_by_recovery=False,
        end_ack_after_promotion=True,
        held_ends_after_promotion=0,
    )


def test_derive_l27_standby_lost_bounds_both_profiles() -> None:
    fast = derive_l27_standby_lost_bounds(load_profile_timing('fast'))
    assert fast.end_write_deadline_ms == 1_000
    assert fast.end_write_deadline_s == 1.0
    assert fast.held_span_s == 25.0
    assert fast.task_end_observe_s == 5.0
    assert fast.failover_end_observe_s == 2.5
    assert fast.task_end_observe_s <= fast.held_span_s - L27_MIN_SPAN_HEADROOM_S
    assert fast.failover_end_observe_s <= fast.held_span_s - L27_MIN_SPAN_HEADROOM_S

    default = derive_l27_standby_lost_bounds(load_profile_timing('default-bounds'))
    assert default.end_write_deadline_ms == 30_000
    assert default.end_write_deadline_s == 30.0
    assert default.held_span_s == 95.0
    assert default.task_end_observe_s == 63.0
    assert default.failover_end_observe_s == 31.5
    assert default.task_end_observe_s <= default.held_span_s - L27_MIN_SPAN_HEADROOM_S
    assert default.failover_end_observe_s <= default.held_span_s - L27_MIN_SPAN_HEADROOM_S

    too_tight = replace(load_profile_timing('fast'), finalizing_stale_threshold_ms=10_000)
    with pytest.raises(ValueError, match='task_end_observe_s'):
        derive_l27_standby_lost_bounds(too_tight)


def test_decide_l27_task_end_green_and_setup_failed() -> None:
    green = decide_l27_task_end_verdict(_clean_l27_task_end_obs())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'standby_stopped=True' in green.fault_proof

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
        ('no_syncrep_wait', {'syncrep_wait_observed': False}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('no_primary_local_commit', {'primary_locally_committed_count': 1}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('metrics_not_scraped', {'metrics_scraped_while_stopped': False}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('standby_did_not_return', {'standby_returned_sync': False}, Tier2VerdictReason.STANDBY_RETURN_NOT_PROVEN),
    ],
)
def test_decide_l27_task_end_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    # Pair every INCONCLUSIVE condition with a RED defect to verify strict INCONCLUSIVE precedence.
    obs = replace(_clean_l27_task_end_obs(), ack_while_standby_stopped=1, **overrides)
    out = decide_l27_task_end_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('ack_while_standby_stopped', {'ack_while_standby_stopped': 1}),
        ('retries_below_two', {'finalize_retries_delta': 1}),
        ('held_ends_dropped', {'held_ends_while_stopped': 1}),
        ('span_ended', {'span_ended_delta': 1}),
        ('worker_restarted', {'worker_alive_zero_restarts': False}),
        ('incomplete_after_return', {'final_completed_count': 1}),
        ('wrong_result', {'final_exact_result_count': 1}),
        ('multiple_attempts', {'final_single_attempt_count': 1}),
        ('recorded_by_recovery', {'final_worker_recorded_count': 1}),
        ('missing_ack_after_return', {'ack_after_return_count': 1}),
        ('held_ends_not_cleared', {'held_ends_after_return': 1}),
        ('held_ends_after_missing', {'held_ends_after_return': None}),
    ],
)
def test_decide_l27_task_end_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l27_task_end_verdict(replace(_clean_l27_task_end_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None


def test_decide_l27_standby_lost_green_and_setup_failed() -> None:
    green = decide_l27_standby_lost_verdict(_clean_l27_standby_lost_obs())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'timeline=1->2' in green.fault_proof

    sf = decide_l27_standby_lost_verdict(replace(_clean_l27_standby_lost_obs(), setup_failed=True))
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value


def test_decide_l27_standby_lost_acknowledged_loss_is_red_even_if_retries_zero() -> None:
    # Acknowledged end missing on promoted standby is RED even if held_ends/retries stayed 0.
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

    # Acknowledged producer send missing on promoted standby is RED immediately.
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
        ('sync_not_ready', {'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
        ('standby_not_stopped', {'standby_stopped_proven': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ('standby_not_absent', {'standby_absent_during_observe': False}, Tier2VerdictReason.STANDBY_LOSS_NOT_PROVEN),
        ('primary_not_killed', {'primary_killed_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ('primary_fence_broken', {'primary_remained_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ('standby_not_promoted', {'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
        ('post_fault_error', {'post_fault_error': 'RuntimeError: proxy'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ('end_already_on_standby', {'pre_repoint_end_completed': True}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('send_already_on_standby', {'standby_had_unacked_send_count': 1}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('sends_not_attempted', {'producer_sends_attempted': 2}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('sends_not_committed_locally', {'producer_primary_committed_count': 2}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('no_syncrep_wait', {'syncrep_wait_observed': False}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('end_not_committed_locally', {'end_primary_committed_locally': False}, Tier2VerdictReason.PRIMARY_LOCAL_COMMIT_NOT_PROVEN),
        ('metrics_not_scraped', {'metrics_scraped_pre_kill': False}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('proxy_repoint_failed', {'proxy_repoint_verified': False}, Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
    ],
)
def test_decide_l27_standby_lost_inconclusive_paths(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    obs = replace(_clean_l27_standby_lost_obs(), final_completed=False, **overrides)
    out = decide_l27_standby_lost_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('send_non_retryable_err', {'producer_sends_retryable_errors': 2}),
        ('retries_zero', {'finalize_retries_delta': 0}),
        ('held_ends_zero', {'held_ends_pre_kill': 0}),
        ('span_ended', {'span_ended_delta': 1}),
        ('worker_restarted', {'worker_alive_zero_restarts': False}),
        ('not_completed', {'final_completed': False}),
        ('wrong_result', {'final_result_exact': False}),
        ('two_attempts', {'final_attempt_count': 2}),
        ('recorded_by_recovery', {'final_recorded_by_recovery': True}),
        ('no_ack_after_prom', {'end_ack_after_promotion': False}),
        ('held_ends_remaining', {'held_ends_after_promotion': 1}),
        ('held_ends_missing', {'held_ends_after_promotion': None}),
    ],
)
def test_decide_l27_standby_lost_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l27_standby_lost_verdict(replace(_clean_l27_standby_lost_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None


def test_l27_manifest_markers_and_fault_plan_contract() -> None:
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    by_id = {e.id: e for e in loaded.value.entries if e.id in {'L27-task-end', 'L27-standby-lost'}}
    assert set(by_id.keys()) == {'L27-task-end', 'L27-standby-lost'}
    assert by_id['L27-task-end'].cell == 'task-end-survives-outage/standby-lost'
    assert by_id['L27-standby-lost'].cell == 'sync-replication-no-loss/standby-lost'
    for entry in by_id.values():
        assert entry.runner is RunnerKind.HARNESS_ROW
        assert entry.requires == (Requirement.DOCKER_TIER2,)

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
            entries = planned.value.entries
            assert len(entries) == 2
            for entry in entries:
                assert entry.tier is gv_mod.FaultTier.TIER2
                assert entry.targets == ('faults/tier2/tests/test_l27_standby_lost.py',)
                assert set(entry.rows) == {'L27-task-end', 'L27-standby-lost'}
                assert entry.default_bounds_rows == ()
        finally:
            sys.modules.pop(mod_name, None)
