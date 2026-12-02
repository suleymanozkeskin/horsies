"""Unit tests for L26 frozen-old-primary verdict decider, bound derivation, and manifest contracts."""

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
    L26_HELD_TASK_COUNT,
    L26_TOTAL_HELD_ENDS,
    L26_WF_NODE_COUNT,
    L26FrozenPrimaryObservation,
    Tier2VerdictReason,
    decide_l26_frozen_primary_verdict,
    derive_l26_frozen_primary_bounds,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clean_l26_obs() -> L26FrozenPrimaryObservation:
    return L26FrozenPrimaryObservation(
        setup_failed=False,
        post_fault_error=None,
        pre_sync_primary_ready=True,
        pre_standby_flushed_to_primary=True,
        pre_worker_lock_held=True,
        pre_reaper_lock_held=True,
        pre_worker_generation=1,
        pre_reaper_generation=2,
        pre_completed_task_ok=True,
        pre_keyed_send_ok=True,
        pre_completed_workflow_ok=True,
        held_tasks_started_before_fault=True,
        inflight_wf_started_before_fault=True,
        primary_paused_proven=True,
        primary_remained_paused=True,
        standby_promoted_new_timeline=True,
        pre_primary_timeline=1,
        post_standby_timeline=2,
        proxies_repointed_verified=True,
        metrics_scraped_during_pause=True,
        held_ends_observed_during_pause=L26_TOTAL_HELD_ENDS,
        expected_held_ends=L26_TOTAL_HELD_ENDS,
        actual_worker_outage_s=6.05,
        target_worker_outage_s=6.0,
        regain_bound_s=25.0,
        stmt_min_elapsed_s=0.75,
        stmt_max_elapsed_s=13.0,
        frozen_stmt_elapsed_s=6.12,
        frozen_stmt_succeeded=False,
        frozen_stmt_failed_retryable=True,
        post_repoint_same_handle_send_ok=True,
        post_repoint_task_completed=True,
        post_repoint_task_exact=True,
        pre_completed_task_preserved=True,
        pre_keyed_send_preserved=True,
        pre_completed_workflow_preserved=True,
        expected_held_tasks=L26_HELD_TASK_COUNT,
        held_tasks_completed_count=L26_HELD_TASK_COUNT,
        held_tasks_exact_result_count=L26_HELD_TASK_COUNT,
        held_tasks_single_attempt_count=L26_HELD_TASK_COUNT,
        held_tasks_worker_recorded_count=L26_HELD_TASK_COUNT,
        inflight_wf_completed=True,
        inflight_wf_completed_nodes=L26_WF_NODE_COUNT,
        inflight_wf_duplicate_node_runs=0,
        inflight_wf_output_exact=True,
        worker_stayed_running=True,
        worker_restart_count=0,
        reaper_stayed_running=True,
        reaper_restart_count=0,
        post_worker_lock_held=True,
        post_reaper_lock_held=True,
        post_worker_generation=35,
        post_reaper_generation=34,
        liveness_regain_elapsed_s=7.2,
    )


def test_derive_l26_frozen_primary_bounds_both_profiles() -> None:
    fast = derive_l26_frozen_primary_bounds(load_profile_timing('fast'))
    assert fast.probe_pool_timeout_s == 1
    assert fast.stmt_min_elapsed_s == 0.75
    assert fast.stmt_max_elapsed_s == 13.0
    assert fast.target_worker_outage_s == 6.0
    assert fast.regain_bound_s == 25.0

    default = derive_l26_frozen_primary_bounds(load_profile_timing('default-bounds'))
    assert default.probe_pool_timeout_s == 5
    assert default.stmt_min_elapsed_s == 4.75
    assert default.stmt_max_elapsed_s == 17.0
    assert default.target_worker_outage_s == 47.5
    assert default.regain_bound_s == 95.0


def test_decide_l26_green_and_setup_failed() -> None:
    green = decide_l26_frozen_primary_verdict(_clean_l26_obs())
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'primary_paused=True' in green.fault_proof

    sf = decide_l26_frozen_primary_verdict(replace(_clean_l26_obs(), setup_failed=True))
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'OSError: reset'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR),
        ('sync_not_ready', {'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
        ('standby_not_flushed', {'pre_standby_flushed_to_primary': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET),
        ('worker_lock_not_held', {'pre_worker_lock_held': False}, Tier2VerdictReason.PRE_LIVENESS_NOT_HELD),
        ('reaper_lock_not_held', {'pre_reaper_lock_held': False}, Tier2VerdictReason.PRE_LIVENESS_NOT_HELD),
        ('pre_task_not_ok', {'pre_completed_task_ok': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY),
        ('held_not_started', {'held_tasks_started_before_fault': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY),
        ('wf_not_started', {'inflight_wf_started_before_fault': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY),
        ('primary_not_paused', {'primary_paused_proven': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ('primary_unpaused_early', {'primary_remained_paused': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN),
        ('standby_not_promoted', {'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN),
        ('proxies_not_repointed', {'proxies_repointed_verified': False}, Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN),
        ('metrics_not_scraped', {'metrics_scraped_during_pause': False}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('held_ends_low', {'held_ends_observed_during_pause': 2}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('outage_none', {'actual_worker_outage_s': None}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('outage_too_short', {'actual_worker_outage_s': 4.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('outage_past_rb', {'actual_worker_outage_s': 25.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('probe_failed_too_early', {'frozen_stmt_elapsed_s': 0.2}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
        ('probe_elapsed_none', {'frozen_stmt_elapsed_s': None}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN),
    ],
)
def test_decide_l26_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    obs = replace(_clean_l26_obs(), pre_completed_task_preserved=False, **overrides)
    out = decide_l26_frozen_primary_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('frozen_stmt_succeeded', {'frozen_stmt_succeeded': True, 'frozen_stmt_failed_retryable': False}),
        ('frozen_stmt_non_retryable', {'frozen_stmt_failed_retryable': False}),
        ('frozen_stmt_past_bound', {'frozen_stmt_elapsed_s': 13.5}),
        ('post_send_failed', {'post_repoint_same_handle_send_ok': False}),
        ('post_task_incomplete', {'post_repoint_task_completed': False}),
        ('post_task_wrong_value', {'post_repoint_task_exact': False}),
        ('pre_plain_lost', {'pre_completed_task_preserved': False}),
        ('pre_keyed_lost', {'pre_keyed_send_preserved': False}),
        ('pre_wf_lost', {'pre_completed_workflow_preserved': False}),
        ('held_incomplete', {'held_tasks_completed_count': 1}),
        ('held_wrong_result', {'held_tasks_exact_result_count': 1}),
        ('held_multi_attempt', {'held_tasks_single_attempt_count': 1}),
        ('held_not_worker_recorded', {'held_tasks_worker_recorded_count': 1}),
        ('wf_incomplete', {'inflight_wf_completed': False}),
        ('wf_missing_node', {'inflight_wf_completed_nodes': 1}),
        ('wf_dup_node', {'inflight_wf_duplicate_node_runs': 1}),
        ('wf_wrong_output', {'inflight_wf_output_exact': False}),
        ('worker_died', {'worker_stayed_running': False}),
        ('worker_restarted', {'worker_restart_count': 1}),
        ('reaper_died', {'reaper_stayed_running': False}),
        ('reaper_restarted', {'reaper_restart_count': 1}),
        ('worker_gen_not_newer', {'post_worker_generation': 1}),
        ('reaper_gen_not_newer', {'post_reaper_generation': 2}),
        ('regain_past_rb', {'liveness_regain_elapsed_s': 25.5}),
    ],
)
def test_decide_l26_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l26_frozen_primary_verdict(replace(_clean_l26_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None


def test_l26_manifest_markers_and_fault_plan_contract() -> None:
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = [e for e in loaded.value.entries if e.id == 'L26']
    assert len(entries) == 1
    entry = entries[0]
    assert entry.cell == 'sync-replication-no-loss/frozen-old-primary'
    assert entry.runner is RunnerKind.HARNESS_ROW
    assert entry.requires == (Requirement.DOCKER_TIER2,)

    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L26' in markers

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'L26' in readme_text

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    if script_path.is_file():
        mod_name = '_group_verify_l26_contract'
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        assert spec is not None and spec.loader is not None
        gv_mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = gv_mod
        try:
            spec.loader.exec_module(gv_mod)
            planned = gv_mod.plan_fault_rows(
                REPO_ROOT,
                'L26',
                gv_mod.FaultProfileChoice.BOTH,
            )
            assert isinstance(planned, gv_mod.Ok), planned
            planned_entries = planned.value.entries
            assert len(planned_entries) == 2
            for item in planned_entries:
                assert item.tier is gv_mod.FaultTier.TIER2
                assert item.targets == ('faults/tier2/tests/test_l26_frozen_old_primary.py',)
                assert item.rows == ('L26',)
                assert item.default_bounds_rows == ()
        finally:
            sys.modules.pop(mod_name, None)
