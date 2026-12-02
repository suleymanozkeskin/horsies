"""Unit tests for Tier 2 Fault Row L19 (libfaketime DB clock forward jump)."""

from __future__ import annotations

import importlib.util
import re
import stat
import sys
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from faults.runner.manifest import Ok, Requirement, RunnerKind, load_manifest
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import load_profile_timing
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.faketime import (
    ScheduleSlotRow,
    analyze_schedule_slots,
    format_faketime_offset_seconds,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L19ClaimLossObservation,
    L19ClockJumpProof,
    L19DbForwardObservation,
    L19ScheduleSlotObservation,
    Tier2VerdictReason,
    decide_l19_claim_loss_verdict,
    decide_l19_db_forward_verdict,
    decide_l19_schedule_slot_verdict,
    derive_l19_clock_forward_bounds,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
FAST_TIMING = load_profile_timing('fast')
DEFAULT_TIMING = load_profile_timing('default-bounds')


def _clean_jump(*, profile: str = 'fast') -> L19ClockJumpProof:
    timing = FAST_TIMING if profile == 'fast' else DEFAULT_TIMING
    bounds = derive_l19_clock_forward_bounds(timing)
    return L19ClockJumpProof(
        faketime_pg_no_restart=True,
        pg_jump_observed_s=float(bounds.step_jump_s) + 0.1,
        jump_wall_elapsed_s=0.1,
        step_count=1,
        total_offset_s=bounds.step_jump_s,
    )


def _clean_claim_loss_obs(*, profile: str = 'fast') -> L19ClaimLossObservation:
    timing = FAST_TIMING if profile == 'fast' else DEFAULT_TIMING
    bounds = derive_l19_clock_forward_bounds(timing)
    return L19ClaimLossObservation(
        bounds=bounds,
        jump=_clean_jump(profile=profile),
        pre_tasks_running_and_beating=True,
        pre_all_pids_distinct_running=True,
        imm_recovered_failed_crashed=True,
        imm_attempt_count=1,
        imm_recorded_by_recovery=True,
        grace_attempt2_started=True,
        grace_attempt2_completed_exact=True,
        grace_attempt_count=2,
        recovery_metric_failed_delta=3,
        recovery_metric_retried_delta=1,
        imm_child_gone_proven=True,
        imm_kill_after_recovery_s=1.2,
        imm_attempt1_wrote_finished=False,
        grace_cancel_cause_claim_lost=True,
        grace_child_gone_proven=True,
        grace_kill_after_recovery_s=3.2,
        grace_cancel_to_kill_s=2.05,
        grace_overlap_gone_minus_att2_start_s=1.5,
        grace_attempt1_wrote_finished=False,
        grace_attempt1_external_writes=0,
        grace_attempt2_fenced_committed=1,
        all_load_attempt1_children_gone=True,
        worker_alive_zero_restarts=True,
        reaper_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_db_forward_obs(*, profile: str = 'fast') -> L19DbForwardObservation:
    timing = FAST_TIMING if profile == 'fast' else DEFAULT_TIMING
    return L19DbForwardObservation(
        bounds=derive_l19_clock_forward_bounds(timing),
        jump=_clean_jump(profile=profile),
        pre_worker_livez_ok=True,
        during_worker_livez_all_ok=True,
        during_worker_livez_samples=4,
        post_worker_livez_ok=True,
        post_worker_readyz_ok=True,
        worker_alive_zero_restarts=True,
        reaper_alive_zero_restarts=True,
        followup_task_completed_exact=True,
        followup_started_on_jumped_clock=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_schedule_obs(*, profile: str = 'fast') -> L19ScheduleSlotObservation:
    timing = FAST_TIMING if profile == 'fast' else DEFAULT_TIMING
    return L19ScheduleSlotObservation(
        bounds=derive_l19_clock_forward_bounds(timing),
        jump=_clean_jump(profile=profile),
        pre_latest_runs=2,
        pre_catchup_runs=2,
        post_latest_runs=5,
        post_catchup_runs=20,
        latest_total_rows=5,
        latest_duplicate_slots=0,
        latest_duplicate_ids=0,
        latest_mismatched_slot_ids=0,
        latest_non_completed_rows=0,
        latest_post_jump_slots=3,
        latest_last_run_advanced_past_jump=True,
        catchup_total_rows=20,
        catchup_duplicate_slots=0,
        catchup_duplicate_ids=0,
        catchup_mismatched_slot_ids=0,
        catchup_non_completed_rows=0,
        catchup_post_jump_slots=4,
        catchup_last_run_advanced_past_jump=True,
        scheduler_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def test_derive_l19_bounds_both_profiles() -> None:
    fast = derive_l19_clock_forward_bounds(FAST_TIMING)
    assert fast.running_stale_s == 50.0
    assert fast.step_jump_s == 90
    assert fast.min_proven_jump_s == 60.0
    assert fast.detection_bound_s == 19.0
    assert fast.immediate_kill_upper_s == 22.1
    assert fast.grace_kill_upper_s == 24.1
    assert fast.overlap_upper_s == 21.0
    assert fast.grace_cancel_to_kill_lower_s == 1.75
    assert fast.grace_cancel_to_kill_upper_s == 3.0

    default = derive_l19_clock_forward_bounds(DEFAULT_TIMING)
    assert default.running_stale_s == 300.0
    assert default.step_jump_s == 360
    assert default.min_proven_jump_s == 310.0
    assert default.detection_bound_s == 77.0
    assert default.immediate_kill_upper_s == 80.1
    assert default.grace_kill_upper_s == 82.1
    assert default.overlap_upper_s == 79.0


def test_decide_l19_claim_loss_all_paths() -> None:
    for profile in ('fast', 'default-bounds'):
        res = decide_l19_claim_loss_verdict(_clean_claim_loss_obs(profile=profile))
        assert res.verdict is Verdict.GREEN
        assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
        assert res.fault_proof is not None and 'pg_jump=' in res.fault_proof

    # Negative overlap (killed before attempt 2 started) is zero-overlap GREEN.
    zero_overlap = decide_l19_claim_loss_verdict(
        replace(_clean_claim_loss_obs(), grace_overlap_gone_minus_att2_start_s=-0.5),
    )
    assert zero_overlap.verdict is Verdict.GREEN

    # SETUP_FAILED precedence.
    sf = decide_l19_claim_loss_verdict(
        replace(_clean_claim_loss_obs(), setup_failed=True, worker_alive_zero_restarts=False),
    )
    assert sf.verdict is Verdict.SETUP_FAILED and sf.fault_proof is None

    # INCONCLUSIVE strictly before RED.
    for overrides, expected_reason in (
        ({'post_fault_error': 'RuntimeError: boom'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
        ({'pre_tasks_running_and_beating': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value),
        ({'pre_all_pids_distinct_running': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value),
        ({'jump': replace(_clean_jump(), faketime_pg_no_restart=False)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'jump': replace(_clean_jump(), pg_jump_observed_s=40.0)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'jump': replace(_clean_jump(), jump_wall_elapsed_s=10.0)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'imm_recovered_failed_crashed': False}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'grace_attempt2_started': False}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'recovery_metric_failed_delta': 0}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'recovery_metric_retried_delta': 0}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'imm_kill_after_recovery_s': None}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
        ({'grace_overlap_gone_minus_att2_start_s': None}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
    ):
        res = decide_l19_claim_loss_verdict(
            replace(_clean_claim_loss_obs(), worker_alive_zero_restarts=False, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
        assert res.reason == expected_reason
        assert res.fault_proof is None

    # RED paths when fault held.
    for overrides in (
        {'imm_attempt_count': 2},
        {'imm_recorded_by_recovery': False},
        {'imm_child_gone_proven': False},
        {'imm_kill_after_recovery_s': 25.0},
        {'imm_attempt1_wrote_finished': True},
        {'grace_attempt_count': 1},
        {'grace_attempt2_completed_exact': False},
        {'grace_cancel_cause_claim_lost': False},
        {'grace_child_gone_proven': False},
        {'grace_kill_after_recovery_s': 30.0},
        {'grace_cancel_to_kill_s': 1.0},
        {'grace_cancel_to_kill_s': 4.5},
        {'grace_overlap_gone_minus_att2_start_s': 25.0},
        {'grace_attempt1_wrote_finished': True},
        {'grace_attempt1_external_writes': 1},
        {'grace_attempt2_fenced_committed': 0},
        {'all_load_attempt1_children_gone': False},
        {'worker_alive_zero_restarts': False},
        {'reaper_alive_zero_restarts': False},
    ):
        res = decide_l19_claim_loss_verdict(replace(_clean_claim_loss_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
        assert res.fault_proof


def test_decide_l19_db_forward_all_paths() -> None:
    for profile in ('fast', 'default-bounds'):
        res = decide_l19_db_forward_verdict(_clean_db_forward_obs(profile=profile))
        assert res.verdict is Verdict.GREEN and res.fault_proof

    assert decide_l19_db_forward_verdict(
        replace(_clean_db_forward_obs(), setup_failed=True, worker_alive_zero_restarts=False),
    ).verdict is Verdict.SETUP_FAILED

    for overrides, expected_reason in (
        ({'post_fault_error': 'err'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
        ({'pre_worker_livez_ok': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value),
        ({'jump': replace(_clean_jump(), step_count=0)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'during_worker_livez_samples': 0}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
    ):
        res = decide_l19_db_forward_verdict(
            replace(_clean_db_forward_obs(), worker_alive_zero_restarts=False, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE and res.reason == expected_reason

    for overrides in (
        {'worker_alive_zero_restarts': False},
        {'reaper_alive_zero_restarts': False},
        {'during_worker_livez_all_ok': False},
        {'post_worker_livez_ok': False},
        {'post_worker_readyz_ok': False},
        {'followup_task_completed_exact': False},
        {'followup_started_on_jumped_clock': False},
    ):
        res = decide_l19_db_forward_verdict(replace(_clean_db_forward_obs(), **overrides))
        assert res.verdict is Verdict.RED and res.fault_proof


def test_decide_l19_schedule_slot_all_paths() -> None:
    for profile in ('fast', 'default-bounds'):
        res = decide_l19_schedule_slot_verdict(_clean_schedule_obs(profile=profile))
        assert res.verdict is Verdict.GREEN and res.fault_proof

    assert decide_l19_schedule_slot_verdict(
        replace(_clean_schedule_obs(), setup_failed=True, latest_duplicate_slots=1),
    ).verdict is Verdict.SETUP_FAILED

    for overrides, expected_reason in (
        ({'post_fault_error': 'err'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
        ({'pre_latest_runs': 1}, Tier2VerdictReason.SCHEDULE_PRECONDITION_NOT_MET.value),
        ({'pre_catchup_runs': 1}, Tier2VerdictReason.SCHEDULE_PRECONDITION_NOT_MET.value),
        ({'jump': replace(_clean_jump(), faketime_pg_no_restart=False)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
    ):
        res = decide_l19_schedule_slot_verdict(
            replace(_clean_schedule_obs(), latest_duplicate_slots=1, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE and res.reason == expected_reason

    for overrides in (
        {'post_latest_runs': 3},
        {'latest_duplicate_slots': 1},
        {'latest_duplicate_ids': 1},
        {'latest_mismatched_slot_ids': 1},
        {'latest_non_completed_rows': 1},
        {'latest_post_jump_slots': 1},
        {'latest_post_jump_slots': 18},  # failed to skip jumped backlog
        {'latest_last_run_advanced_past_jump': False},
        {'post_catchup_runs': 3},
        {'catchup_duplicate_slots': 1},
        {'catchup_duplicate_ids': 1},
        {'catchup_mismatched_slot_ids': 1},
        {'catchup_non_completed_rows': 1},
        {'catchup_post_jump_slots': 1},
        {'catchup_last_run_advanced_past_jump': False},
        {'scheduler_alive_zero_restarts': False},
    ):
        res = decide_l19_schedule_slot_verdict(replace(_clean_schedule_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.fault_proof


def test_faketime_helpers_and_slot_audit(tmp_path: Path) -> None:
    assert format_faketime_offset_seconds(0) == '+0s\n'
    assert format_faketime_offset_seconds(90) == '+90s\n'
    assert format_faketime_offset_seconds(-30) == '-30s\n'

    rc = write_faketime_offset(tmp_path, 360)
    assert rc.read_text(encoding='utf-8') == '+360s\n'
    assert stat.S_IMODE(rc.stat().st_mode) == 0o644

    base = datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc)
    rows = (
        ScheduleSlotRow('id-1', base, 'COMPLETED', True),
        ScheduleSlotRow('id-2', base + timedelta(seconds=5), 'COMPLETED', True),
        ScheduleSlotRow('id-3', base + timedelta(seconds=95), 'COMPLETED', True),
        ScheduleSlotRow('id-4', base + timedelta(seconds=95), 'PENDING', False),
    )
    audit = analyze_schedule_slots(rows, post_jump_floor_epoch=(base + timedelta(seconds=90)).timestamp())
    assert audit.total_rows == 4
    assert audit.unique_task_ids == 4
    assert audit.unique_slot_timestamps == 3
    assert audit.duplicate_slot_timestamps == 1
    assert audit.mismatched_slot_ids == 1
    assert audit.non_completed_rows == 1
    assert audit.post_jump_slots == 2


def test_l19_dockerfile_compose_manifest_plan_and_readme_contracts() -> None:
    df_text = (REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'Dockerfile.faketime').read_text(encoding='utf-8')
    assert 'docker.io/library/postgres:16@sha256:' in df_text
    assert 'libfaketime' in df_text

    ep_text = (REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'faketime-entrypoint.sh').read_text(encoding='utf-8')
    assert 'FAKETIME_DONT_FAKE_MONOTONIC=1' in ep_text
    assert 'FAKETIME_NO_CACHE=1' in ep_text

    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE)
    assert 'pg-faketime:' in compose_text
    assert 'scheduler-l19:' in compose_text

    expected_cells = {
        'L19-claim-loss': 'no-overlapping-attempts/db-clock-forward',
        'L19-db-forward': 'db-clock/db-forward',
        'L19-schedule-slot': 'schedule-slot-once/clock',
    }
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = {e.id: e for e in loaded.value.entries if e.id in expected_cells}
    assert set(entries.keys()) == set(expected_cells.keys())
    for row_id, cell in expected_cells.items():
        e = entries[row_id]
        assert e.cell == cell
        assert e.runner is RunnerKind.HARNESS_ROW
        assert e.requires == (Requirement.DOCKER_TIER2,)

    markers = _extract_fault_row_markers(REPO_ROOT)
    for row_id in expected_cells:
        assert row_id in markers

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    if script_path.is_file():
        mod_name = '_group_verify_l19_contract'
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        assert spec is not None and spec.loader is not None
        gv_mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = gv_mod
        try:
            spec.loader.exec_module(gv_mod)
            planned = gv_mod.plan_fault_rows(
                REPO_ROOT,
                'L19-claim-loss,L19-db-forward,L19-schedule-slot',
                gv_mod.FaultProfileChoice.BOTH,
            )
            assert isinstance(planned, gv_mod.Ok), planned
            assert len(planned.value.entries) == 2
            for plan_entry in planned.value.entries:
                assert plan_entry.tier is gv_mod.FaultTier.TIER2
                assert plan_entry.targets == ('faults/tier2/tests/test_l19_db_clock_forward.py',)
                assert set(plan_entry.rows) == set(expected_cells.keys())
        finally:
            sys.modules.pop(mod_name, None)

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    for row_id in expected_cells:
        assert row_id in readme_text
