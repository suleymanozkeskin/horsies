"""Unit tests for Tier 2 Fault Row L19 (libfaketime DB clock forward jump)."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import re
import shutil
import stat
import subprocess
import sys
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Final
from uuid import UUID

import psycopg
import pytest
from horsies import IntervalSchedule
from horsies.monitoring import (
    AttemptPhasesNotCapturedInfo,
    TaskAttemptDetail,
    TaskDetail,
    TaskRowInfo,
)

from faults.runner.manifest import Ok, Requirement, RunnerKind, load_manifest
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import WORKER_ISOLATED_COUNT, load_profile_timing
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.report import Verdict
from faults.tier2.app.l19_scheduler_instance import (
    L19_SCHEDULE_CATCHUP_NAME,
    L19_SCHEDULE_LATEST_NAME,
    build_l19_scheduler_app,
)
from faults.tier2.harness.faketime import (
    L19_SCHEDULE_INTERVAL_S,
    ChildGoneTracker,
    ClockJumpBracket,
    GapWindow,
    GapWindowUnmeasured,
    PostJumpSlotCounts,
    PostJumpSlotsReached,
    PostJumpSlotsTimedOut,
    PostJumpSlotsUnread,
    PostJumpSlotWaitResult,
    RecoveryTotalsScraped,
    RecoveryTotalsScrapeFailed,
    ScheduleSlotRow,
    analyze_schedule_slots,
    count_post_jump_slots,
    format_faketime_offset_seconds,
    gap_window,
    scrape_recovery_totals,
    task_attempt_finished_epoch,
    write_faketime_offset,
)
from faults.tier2.harness.verdicts import (
    L19_KILL_BEFORE_RECOVERY_TOLERANCE_S,
    L19_SCHEDULE_MIN_POST_JUMP_SLOTS,
    L19ClaimLossObservation,
    L19ClockJumpProof,
    L19DbForwardObservation,
    L19ScheduleSlotObservation,
    Tier2VerdictReason,
    decide_l19_claim_loss_verdict,
    decide_l19_db_forward_verdict,
    decide_l19_schedule_slot_verdict,
    derive_l19_clock_forward_bounds,
    derive_l19_schedule_drain_timeout_s,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
FAST_TIMING = load_profile_timing('fast')
DEFAULT_TIMING = load_profile_timing('default-bounds')
FAKETIME_ENTRYPOINT: Final = REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'faketime-entrypoint.sh'
FAKETIME_ENTRYPOINT_RUN_TIMEOUT_S: Final = 10.0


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
        recovery_metrics_scraped=True,
        imm_recovered_failed_crashed=True,
        imm_attempt_count=1,
        imm_recorded_by_recovery=True,
        grace_attempt2_started=True,
        grace_attempt2_completed_exact=True,
        grace_attempt_count=2,
        recovery_metric_failed_delta=3,
        recovery_metric_retried_delta=1,
        imm_child_gone_proven=True,
        imm_child_running_after_bound=False,
        imm_kill_lower_s=1.15,
        imm_kill_upper_s=1.2,
        imm_attempt1_external_writes=0,
        grace_cancel_cause_claim_lost=True,
        grace_child_gone_proven=True,
        grace_child_running_after_bound=False,
        grace_kill_lower_s=3.15,
        grace_kill_upper_s=3.2,
        grace_cancel_to_kill_lower_s=2.0,
        grace_cancel_to_kill_upper_s=2.05,
        grace_overlap_gone_minus_att2_start_s=1.5,
        grace_attempt1_external_writes=0,
        grace_attempt2_fenced_committed=1,
        all_load_attempt1_children_gone=True,
        any_load_child_running_after_bound=False,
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
        post_jump_wait_timed_out=False,
        latest_last_run_epoch=1_700_000_200.0,
        catchup_last_run_epoch=1_700_000_200.0,
        latest_total_rows=5,
        latest_duplicate_slots=0,
        latest_duplicate_ids=0,
        latest_mismatched_slot_ids=0,
        latest_failed_or_aborted_rows=0,
        latest_pending_or_active_rows=0,
        latest_post_jump_slots=3,
        latest_missed_gap_slots=0,
        gap_window_measured=True,
        latest_last_run_advanced_past_jump=True,
        catchup_total_rows=20,
        catchup_duplicate_slots=0,
        catchup_duplicate_ids=0,
        catchup_mismatched_slot_ids=0,
        catchup_failed_or_aborted_rows=0,
        catchup_pending_or_active_rows=0,
        catchup_post_jump_slots=4,
        catchup_last_run_advanced_past_jump=True,
        scheduler_alive_zero_restarts=True,
        setup_failed=False,
        post_fault_error=None,
    )


def test_derive_l19_bounds_and_drain_timeout() -> None:
    sched_src = (
        REPO_ROOT / 'faults' / 'tier2' / 'app' / 'l19_scheduler_instance.py'
    ).read_text(encoding='utf-8')
    assert 'from faults.tier2.harness.faketime import L19_SCHEDULE_INTERVAL_S' in sched_src
    assert not re.search(r'^L19_SCHEDULE_INTERVAL_S\s*[:=]', sched_src, re.MULTILINE)
    assert L19_SCHEDULE_INTERVAL_S == 5

    fast = derive_l19_clock_forward_bounds(FAST_TIMING)
    assert fast.running_stale_s == 50.0
    assert fast.step_jump_s == 90
    assert fast.min_proven_jump_s == 60.0
    assert fast.detection_bound_s == 19.0
    assert fast.kill_before_recovery_tolerance_s == L19_KILL_BEFORE_RECOVERY_TOLERANCE_S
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

    # Drain timeout scales with backlog rows and WORKER_ISOLATED_COUNT (4 seats).
    assert derive_l19_schedule_drain_timeout_s(0) == 33.0
    assert derive_l19_schedule_drain_timeout_s(WORKER_ISOLATED_COUNT) == 33.0
    assert derive_l19_schedule_drain_timeout_s(72) == 84.0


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

    # Slight negative lower bracket inside tolerance (-0.1 s >= -0.25 s) is GREEN.
    within_tol = decide_l19_claim_loss_verdict(
        replace(_clean_claim_loss_obs(), imm_kill_lower_s=-0.1, imm_kill_upper_s=0.05),
    )
    assert within_tol.verdict is Verdict.GREEN

    # SETUP_FAILED precedence.
    sf = decide_l19_claim_loss_verdict(
        replace(_clean_claim_loss_obs(), setup_failed=True, worker_alive_zero_restarts=False),
    )
    assert sf.verdict is Verdict.SETUP_FAILED and sf.fault_proof is None

    # INCONCLUSIVE strictly before RED (including missing metrics scrape and missing /proc samples).
    for overrides, expected_reason in (
        ({'post_fault_error': 'RuntimeError: boom'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
        ({'pre_tasks_running_and_beating': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value),
        ({'pre_all_pids_distinct_running': False}, Tier2VerdictReason.PRE_WORKLOAD_NOT_READY.value),
        ({'jump': replace(_clean_jump(), faketime_pg_no_restart=False)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'jump': replace(_clean_jump(), pg_jump_observed_s=40.0)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'jump': replace(_clean_jump(), jump_wall_elapsed_s=10.0)}, Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value),
        ({'recovery_metrics_scraped': False}, Tier2VerdictReason.METRICS_SCRAPE_FAILED.value),
        ({'imm_recovered_failed_crashed': False}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'grace_attempt2_started': False}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'recovery_metric_failed_delta': 0}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        ({'recovery_metric_retried_delta': 0}, Tier2VerdictReason.RECOVERY_NOT_TRIGGERED.value),
        # Missing GONE with NO conclusive RUNNING sample after bound -> INCONCLUSIVE (never RED!).
        ({'imm_child_gone_proven': False, 'imm_child_running_after_bound': False}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
        ({'grace_child_gone_proven': False, 'grace_child_running_after_bound': False}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
        ({'all_load_attempt1_children_gone': False, 'any_load_child_running_after_bound': False}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
        ({'imm_kill_lower_s': None}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
        ({'imm_kill_upper_s': None}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
        ({'grace_overlap_gone_minus_att2_start_s': None}, Tier2VerdictReason.PROC_SAMPLE_NOT_PROVEN.value),
    ):
        res = decide_l19_claim_loss_verdict(
            replace(_clean_claim_loss_obs(), worker_alive_zero_restarts=False, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
        assert res.reason == expected_reason, overrides
        assert res.fault_proof is None

    # RED paths when fault held and conclusive samples prove a product defect.
    for overrides in (
        {'imm_attempt_count': 2},
        {'imm_recorded_by_recovery': False},
        # Conclusively RUNNING after kill bound -> RED.
        {'imm_child_gone_proven': False, 'imm_child_running_after_bound': True, 'imm_kill_lower_s': None, 'imm_kill_upper_s': None},
        # Gone strictly before recovery (-0.5 s < -0.25 s tolerance) -> RED (non-vacuous lower bound!).
        {'imm_kill_lower_s': -0.5, 'imm_kill_upper_s': -0.4},
        {'imm_kill_upper_s': 25.0},
        {'imm_attempt1_external_writes': 1},
        {'grace_attempt_count': 1},
        {'grace_attempt2_completed_exact': False},
        {'grace_cancel_cause_claim_lost': False},
        {'grace_child_gone_proven': False, 'grace_child_running_after_bound': True, 'grace_kill_lower_s': None, 'grace_kill_upper_s': None, 'grace_overlap_gone_minus_att2_start_s': None},
        {'grace_kill_lower_s': -0.6, 'grace_kill_upper_s': -0.5},
        {'grace_kill_upper_s': 30.0},
        {'grace_cancel_to_kill_lower_s': 1.0},
        {'grace_cancel_to_kill_upper_s': 4.5},
        {'grace_overlap_gone_minus_att2_start_s': 25.0},
        {'grace_attempt1_external_writes': 1},
        {'grace_attempt2_fenced_committed': 0},
        {'all_load_attempt1_children_gone': False, 'any_load_child_running_after_bound': True},
        {'worker_alive_zero_restarts': False},
        {'reaper_alive_zero_restarts': False},
    ):
        res = decide_l19_claim_loss_verdict(replace(_clean_claim_loss_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value, overrides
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

    # Long run after jump with many post-jump slots and 0 gap slots stays GREEN (no false RED!).
    long_run = decide_l19_schedule_slot_verdict(
        replace(_clean_schedule_obs(), post_latest_runs=25, latest_total_rows=25, latest_post_jump_slots=23, latest_missed_gap_slots=0),
    )
    assert long_run.verdict is Verdict.GREEN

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

    # Rows still PENDING at derived drain bound with zero product defects -> INCONCLUSIVE.
    for overrides in (
        {'latest_pending_or_active_rows': 1},
        {'catchup_pending_or_active_rows': 3},
    ):
        pending_res = decide_l19_schedule_slot_verdict(replace(_clean_schedule_obs(), **overrides))
        assert pending_res.verdict is Verdict.INCONCLUSIVE
        assert pending_res.reason == Tier2VerdictReason.SCHEDULE_DRAIN_TIMED_OUT.value

    # Stopped scheduler (wait_timed_out=True with stalled counts), gap backlog on latest,
    # FAILED rows, or duplicates -> RED (even if PENDING rows also exist!).
    for overrides in (
        {'post_jump_wait_timed_out': True, 'post_latest_runs': 2, 'latest_post_jump_slots': 0, 'latest_last_run_advanced_past_jump': False},
        {'post_latest_runs': 3},
        {'latest_duplicate_slots': 1, 'latest_pending_or_active_rows': 1},
        {'latest_duplicate_ids': 1},
        {'latest_mismatched_slot_ids': 1},
        {'latest_failed_or_aborted_rows': 1, 'latest_pending_or_active_rows': 2},
        {'latest_post_jump_slots': 1},
        {'latest_missed_gap_slots': 1},  # latest-only fired inside the jumped gap -> RED!
        {'latest_last_run_advanced_past_jump': False},
        {'post_catchup_runs': 3},
        {'catchup_duplicate_slots': 1},
        {'catchup_duplicate_ids': 1},
        {'catchup_mismatched_slot_ids': 1},
        {'catchup_failed_or_aborted_rows': 1, 'catchup_pending_or_active_rows': 2},
        {'catchup_post_jump_slots': 1},
        {'catchup_last_run_advanced_past_jump': False},
        {'scheduler_alive_zero_restarts': False},
    ):
        res = decide_l19_schedule_slot_verdict(replace(_clean_schedule_obs(), **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.fault_proof and 'last_run=' in res.fault_proof


def test_child_gone_tracker_and_recovery_scraper() -> None:
    trk = ChildGoneTracker(pid=1234)
    # Probe errors never count as RUNNING or GONE.
    trk.record_sample(ChildProcState.PROBE_FAILED, pg_before=100.0)
    assert not trk.is_gone
    assert trk.probe_failures == 1
    assert not trk.running_after_bound(recovery_pg_epoch=90.0, kill_upper_s=5.0)

    # Conclusive RUNNING past recovery + bound -> running_after_bound=True.
    trk.record_sample(ChildProcState.RUNNING, pg_before=120.0)
    assert trk.running_after_bound(recovery_pg_epoch=90.0, kill_upper_s=22.1)

    # GONE records separate before (lower bound) and after (upper bound) clock reads.
    trk2 = ChildGoneTracker(pid=5678)
    trk2.record_sample(ChildProcState.STOPPED_OR_ZOMBIE, pg_before=101.0)
    assert not trk2.is_gone
    trk2.record_sample(ChildProcState.GONE, pg_before=101.5, pg_after=101.6)
    assert trk2.is_gone
    assert trk2.first_gone_pg_before == 101.5
    assert trk2.first_gone_pg_after == 101.6
    # Later samples do not overwrite earliest GONE.
    trk2.record_sample(ChildProcState.GONE, pg_before=105.0, pg_after=105.1)
    assert trk2.first_gone_pg_before == 101.5 and trk2.first_gone_pg_after == 101.6

    # Closed recovery scraper returns Scraped vs ScrapeFailed (never adds 0 on error).
    class _FakeMetrics:
        def __init__(self, payload: str | Exception) -> None:
            self._payload = payload

        def get_metrics_text(self) -> str:
            if isinstance(self._payload, Exception):
                raise self._payload
            return self._payload

    w_txt = (
        'horsies_recovery_tasks_total{action="running_failed"} 1\n'
        'horsies_recovery_tasks_total{action="running_retried"} 0\n'
    )
    r_txt = (
        'horsies_recovery_tasks_total{action="running_failed"} 2\n'
        'horsies_recovery_tasks_total{action="running_retried"} 1\n'
    )
    ok_res = scrape_recovery_totals(_FakeMetrics(w_txt), _FakeMetrics(r_txt), include_reaper=True)  # type: ignore[arg-type]
    assert ok_res == RecoveryTotalsScraped(running_failed=3, running_retried=1)

    err_res = scrape_recovery_totals(_FakeMetrics(w_txt), _FakeMetrics(OSError('down')), include_reaper=True)  # type: ignore[arg-type]
    assert isinstance(err_res, RecoveryTotalsScrapeFailed) and 'reaper' in err_res.error

    # task_attempt_finished_epoch reads attempt 1 finished_at from real TaskDetail.
    ts = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    tid = UUID('22222222-2222-4222-8222-222222222222')

    def _real_task_detail(
        *,
        attempt_finished_at: datetime | None,
        row_failed_at: datetime | None,
    ) -> TaskDetail:
        return TaskDetail(
            task_row=TaskRowInfo(
                task_id=tid,
                status='FAILED',
                error_code='WORKER_CRASHED',
                failed_reason='stale running recovery',
                retry_count=0,
                max_retries=0,
                enqueued_at=ts,
                started_at=ts,
                completed_at=None,
                failed_at=row_failed_at,
                queue_seconds=0.0,
                execution_seconds=1.0,
                worker_hostname='worker-1',
                good_until=None,
                execution=None,
                trace_id=None,
            ),
            task_name='fault_l18_kill_at_once',
            queue='default',
            priority=100,
            is_workflow_task=False,
            error_category='operational',
            attempts=[
                TaskAttemptDetail(
                    attempt=1,
                    outcome='FAILED',
                    will_retry=False,
                    error_code='WORKER_CRASHED',
                    error_message='stale running recovery',
                    failed_reason='stale running recovery',
                    worker_hostname='worker-1',
                    started_at=ts,
                    finished_at=attempt_finished_at,
                    phases=AttemptPhasesNotCapturedInfo(),
                ),
            ],
            workflow_id=None,
            workflow_node_index=None,
        )

    assert (
        task_attempt_finished_epoch(
            _real_task_detail(attempt_finished_at=ts, row_failed_at=None),
            attempt=1,
        )
        == ts.timestamp()
    )
    assert (
        task_attempt_finished_epoch(
            _real_task_detail(attempt_finished_at=None, row_failed_at=ts),
            attempt=1,
        )
        == ts.timestamp()
    )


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
        ScheduleSlotRow('id-gap', base + timedelta(seconds=45), 'COMPLETED', True),
        ScheduleSlotRow('id-3', base + timedelta(seconds=95), 'FAILED', True),
        ScheduleSlotRow('id-4', base + timedelta(seconds=95), 'PENDING', False),
    )
    audit = analyze_schedule_slots(
        rows,
        post_jump_floor_epoch=(base + timedelta(seconds=90)).timestamp(),
        gap_start_epoch=(base + timedelta(seconds=10)).timestamp(),
        gap_end_epoch=(base + timedelta(seconds=90)).timestamp(),
    )
    assert audit.total_rows == 5
    assert audit.unique_task_ids == 5
    assert audit.unique_slot_timestamps == 4
    assert audit.duplicate_slot_timestamps == 1
    assert audit.mismatched_slot_ids == 1
    assert audit.failed_or_aborted_rows == 1
    assert audit.pending_or_active_rows == 1
    assert audit.non_completed_rows == 2
    assert audit.post_jump_slots == 2
    assert audit.missed_gap_slots == 1


def _gap_bracket() -> ClockJumpBracket:
    """A 90 s jump read 10 ms apart: ``pre`` on the old clock, ``post`` on the jumped clock."""
    jump_s = 90
    pre = datetime(2026, 12, 2, 13, 7, 51, tzinfo=timezone.utc).timestamp()
    return ClockJumpBracket(
        pre_epoch=pre,
        post_epoch=pre + jump_s + 0.01,
        offset_s=jump_s,
        interval_s=L19_SCHEDULE_INTERVAL_S,
    )


def _count_gap_rows(bracket: ClockJumpBracket, *sent_at_offsets_s: float) -> int:
    window = gap_window(bracket)
    assert isinstance(window, GapWindow)
    rows = tuple(
        ScheduleSlotRow(
            f'slot-{i}',
            datetime.fromtimestamp(bracket.pre_epoch + offset_s, tz=timezone.utc),
            'COMPLETED',
            True,
        )
        for i, offset_s in enumerate(sent_at_offsets_s)
    )
    return analyze_schedule_slots(
        rows,
        gap_start_epoch=window.start_epoch,
        gap_end_epoch=window.end_epoch,
    ).missed_gap_slots


def test_gap_window_excludes_a_legitimate_latest_only_slot_that_lags_the_jumped_clock() -> None:
    # On the grid in (pre + offset - I, post - I): the first fire after the write can carry this slot.
    lagging_slot_s = 90 - L19_SCHEDULE_INTERVAL_S + 0.005
    assert _count_gap_rows(_gap_bracket(), lagging_slot_s) == 0


def test_gap_window_excludes_fires_next_to_the_clock_reads() -> None:
    assert _count_gap_rows(_gap_bracket(), 0.002, 0.004, 90.002) == 0


def test_gap_window_counts_a_slot_in_the_middle_of_the_gap() -> None:
    assert _count_gap_rows(_gap_bracket(), 45.0) == 1


def test_gap_window_is_unmeasured_when_the_bracket_is_too_loose() -> None:
    pre = _gap_bracket().pre_epoch
    short_jump = ClockJumpBracket(pre_epoch=pre, post_epoch=pre + 10.01, offset_s=10, interval_s=L19_SCHEDULE_INTERVAL_S)
    reversed_reads = ClockJumpBracket(pre_epoch=pre, post_epoch=pre - 1.0, offset_s=90, interval_s=L19_SCHEDULE_INTERVAL_S)
    assert gap_window(short_jump) == GapWindowUnmeasured()
    assert gap_window(reversed_reads) == GapWindowUnmeasured()


def test_schedule_slot_verdict_is_inconclusive_when_the_gap_window_is_unmeasured() -> None:
    decision = decide_l19_schedule_slot_verdict(replace(_clean_schedule_obs(), gap_window_measured=False))
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == Tier2VerdictReason.CLOCK_JUMP_NOT_PROVEN.value


def _slot_rows(prefix: str, slots: list[datetime]) -> tuple[ScheduleSlotRow, ...]:
    return tuple(ScheduleSlotRow(f'{prefix}-{i}', ts, 'COMPLETED', True) for i, ts in enumerate(slots))


def _first_tick_after_jump_rows() -> tuple[tuple[ScheduleSlotRow, ...], tuple[ScheduleSlotRow, ...], float]:
    """Slot rows one scheduler tick after a +90 s jump: three pre-jump fires (two at the setup
    read, one after it), then the latest-only fire and the catch-up burst."""
    jump_s = 90
    pg_before_jump = datetime(2026, 12, 2, 13, 7, 51, 500_000, tzinfo=timezone.utc)
    interval = timedelta(seconds=L19_SCHEDULE_INTERVAL_S)
    last_pre = pg_before_jump - timedelta(seconds=0.5)
    pre = [last_pre - 2 * interval, last_pre - interval, last_pre]
    catch_up = [last_pre + k * interval for k in range(1, jump_s // L19_SCHEDULE_INTERVAL_S + 1)]
    post_jump_floor = pg_before_jump.timestamp() + jump_s - L19_SCHEDULE_INTERVAL_S
    return _slot_rows('latest', [*pre, catch_up[-1]]), _slot_rows('catchup', [*pre, *catch_up]), post_jump_floor


def test_post_jump_slot_count_ignores_pre_jump_fires_after_the_setup_read() -> None:
    latest_rows, catchup_rows, floor = _first_tick_after_jump_rows()
    assert len(latest_rows) == 4

    counts = count_post_jump_slots(latest_rows, catchup_rows, post_jump_floor_epoch=floor)

    assert counts == PostJumpSlotCounts(latest=1, catchup=1)
    assert not counts.reached(L19_SCHEDULE_MIN_POST_JUMP_SLOTS)


def test_post_jump_slot_count_is_reached_after_the_second_post_jump_tick() -> None:
    latest_rows, catchup_rows, floor = _first_tick_after_jump_rows()
    next_slot = latest_rows[-1].sent_at + timedelta(seconds=L19_SCHEDULE_INTERVAL_S)
    at_floor = datetime.fromtimestamp(floor, tz=timezone.utc)

    counts = count_post_jump_slots(
        (*latest_rows, *_slot_rows('latest-next', [next_slot])),
        (*catchup_rows, *_slot_rows('catchup-next', [next_slot])),
        post_jump_floor_epoch=floor,
    )

    assert counts == PostJumpSlotCounts(latest=2, catchup=2)
    assert counts.reached(L19_SCHEDULE_MIN_POST_JUMP_SLOTS)
    assert count_post_jump_slots(_slot_rows('edge', [at_floor]), (), post_jump_floor_epoch=floor).latest == 1
    assert not PostJumpSlotCounts(latest=2, catchup=1).reached(L19_SCHEDULE_MIN_POST_JUMP_SLOTS)


def _run_post_jump_slot_wait(
    monkeypatch: pytest.MonkeyPatch,
    read_slot_rows: Callable[..., tuple[ScheduleSlotRow, ...]],
    *,
    post_jump_floor_epoch: float,
) -> PostJumpSlotWaitResult:
    import faults.tier2.tests.test_l19_db_clock_forward as l19_test_mod

    monkeypatch.setattr(l19_test_mod, 'fetch_schedule_slot_rows', read_slot_rows)
    return asyncio.run(
        l19_test_mod.wait_post_jump_slots(
            'postgresql://unused',
            post_jump_floor_epoch=post_jump_floor_epoch,
            timeout_s=0.0,
        ),
    )


def test_post_jump_slot_wait_returns_reached_on_two_post_jump_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    latest_rows, catchup_rows, floor = _first_tick_after_jump_rows()
    next_slot = latest_rows[-1].sent_at + timedelta(seconds=L19_SCHEDULE_INTERVAL_S)
    rows_by_schedule = {
        L19_SCHEDULE_LATEST_NAME: (*latest_rows, *_slot_rows('latest-next', [next_slot])),
        L19_SCHEDULE_CATCHUP_NAME: (*catchup_rows, *_slot_rows('catchup-next', [next_slot])),
    }

    def read(_db_url: str, *, schedule_name: str, task_name: str) -> tuple[ScheduleSlotRow, ...]:
        return rows_by_schedule[schedule_name]

    result = _run_post_jump_slot_wait(monkeypatch, read, post_jump_floor_epoch=floor)

    assert result == PostJumpSlotsReached(counts=PostJumpSlotCounts(latest=2, catchup=2))


def test_post_jump_slot_wait_returns_timed_out_with_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    latest_rows, catchup_rows, floor = _first_tick_after_jump_rows()
    rows_by_schedule = {L19_SCHEDULE_LATEST_NAME: latest_rows, L19_SCHEDULE_CATCHUP_NAME: catchup_rows}

    def read(_db_url: str, *, schedule_name: str, task_name: str) -> tuple[ScheduleSlotRow, ...]:
        return rows_by_schedule[schedule_name]

    result = _run_post_jump_slot_wait(monkeypatch, read, post_jump_floor_epoch=floor)

    assert result == PostJumpSlotsTimedOut(counts=PostJumpSlotCounts(latest=1, catchup=1))


def test_post_jump_slot_wait_returns_unread_with_the_read_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def read(_db_url: str, *, schedule_name: str, task_name: str) -> tuple[ScheduleSlotRow, ...]:
        raise psycopg.OperationalError('connection refused')

    result = _run_post_jump_slot_wait(monkeypatch, read, post_jump_floor_epoch=0.0)

    assert result == PostJumpSlotsUnread(error='OperationalError: connection refused')


def test_l19_dockerfile_compose_manifest_plan_and_readme_contracts() -> None:
    df_text = (REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'Dockerfile.faketime').read_text(encoding='utf-8')
    assert 'docker.io/library/postgres:16@sha256:' in df_text
    assert 'LIBFAKETIME_VERSION=' in df_text
    assert 'libfaketime=${LIBFAKETIME_VERSION}' in df_text

    ep_text = (REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'faketime-entrypoint.sh').read_text(encoding='utf-8')
    assert 'FAKETIME_DONT_FAKE_MONOTONIC=1' in ep_text
    assert 'FAKETIME_NO_CACHE=1' in ep_text

    compose_text = (REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml').read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE)
    assert 'pg-faketime:' in compose_text
    assert 'scheduler-l19:' in compose_text

    execute_text = (REPO_ROOT / 'faults' / 'runner' / 'execute.py').read_text(encoding='utf-8')
    assert 'pg-faketime' in execute_text and 'config' in execute_text and '--services' in execute_text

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
    assert script_path.is_file(), f'missing expected planner script: {script_path}'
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
        assert planned.value.needs_faketime_image is True
        for plan_entry in planned.value.entries:
            assert plan_entry.tier is gv_mod.FaultTier.TIER2
            assert plan_entry.targets == ('faults/tier2/tests/test_l19_db_clock_forward.py',)
            assert set(plan_entry.rows) == set(expected_cells.keys())
            assert plan_entry.needs_faketime is True
    finally:
        sys.modules.pop(mod_name, None)

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    for row_id in expected_cells:
        assert row_id in readme_text
    assert 'tier2/harness/faketime.py' in readme_text


def test_faketime_entrypoint_execs_postgres_with_libfaketime_shared_memory_off(tmp_path: Path) -> None:
    """The entrypoint execs docker-entrypoint.sh with libfaketime preloaded and its shared memory off.

    docker-entrypoint.sh runs as root and re-execs itself as postgres through gosu. With shared
    memory on, the root stage creates a 0600 semaphore that the postgres stage cannot open, and
    the postgres stage blocks before initdb.
    """
    bash_path = shutil.which('bash')
    assert bash_path is not None, 'bash is required to run faketime-entrypoint.sh'
    stub_dir = tmp_path / 'bin'
    stub_dir.mkdir()
    stub = stub_dir / 'docker-entrypoint.sh'
    stub.write_text(
        '#!/bin/sh\nenv > "$STUB_ENV_OUT"\nprintf \'%s\\n\' "$@" > "$STUB_ARGS_OUT"\n',
        encoding='utf-8',
    )
    stub.chmod(0o755)
    shared_dir = tmp_path / 'fault-shared'
    env_out = tmp_path / 'exec-env.txt'
    args_out = tmp_path / 'exec-args.txt'

    run = subprocess.run(
        [bash_path, str(FAKETIME_ENTRYPOINT), 'postgres', '-c', 'max_connections=200'],
        env={
            'PATH': f'{stub_dir}{os.pathsep}/usr/bin{os.pathsep}/bin',
            'FAULT_SHARED_DIR': str(shared_dir),
            'PGDATA': str(tmp_path / 'pgdata'),
            'STUB_ENV_OUT': str(env_out),
            'STUB_ARGS_OUT': str(args_out),
        },
        capture_output=True,
        text=True,
        timeout=FAKETIME_ENTRYPOINT_RUN_TIMEOUT_S,
        check=False,
    )

    assert run.returncode == 0, run.stdout + run.stderr
    exec_env = dict(
        line.split('=', 1) for line in env_out.read_text(encoding='utf-8').splitlines() if '=' in line
    )
    rc_file = shared_dir / 'l19_faketime.rc'
    assert exec_env.get('FAKETIME_DISABLE_SHM') == '1'
    assert exec_env.get('LD_PRELOAD') == '/usr/local/lib/libfaketime.so.1'
    assert exec_env.get('FAKETIME_DONT_FAKE_MONOTONIC') == '1'
    assert exec_env.get('FAKETIME_NO_CACHE') == '1'
    assert exec_env.get('FAKETIME_TIMESTAMP_FILE') == str(rc_file)
    assert rc_file.read_text(encoding='utf-8') == '+0s\n'
    assert args_out.read_text(encoding='utf-8').splitlines() == ['postgres', '-c', 'max_connections=200']


def test_l19_scheduler_app_and_test_module_validate_against_real_horsies() -> None:
    sched_app = build_l19_scheduler_app()
    report = sched_app.check(live=False)
    assert not report.refusals, report.format_diagnostic()
    assert sched_app.config.schedule is not None
    schedules = {s.name: s for s in sched_app.config.schedule.schedules}
    assert set(schedules.keys()) == {L19_SCHEDULE_LATEST_NAME, L19_SCHEDULE_CATCHUP_NAME}
    latest = schedules[L19_SCHEDULE_LATEST_NAME]
    catchup = schedules[L19_SCHEDULE_CATCHUP_NAME]
    assert isinstance(latest.pattern, IntervalSchedule)
    assert latest.pattern.every == timedelta(seconds=L19_SCHEDULE_INTERVAL_S)
    assert latest.catch_up_missed is False
    assert isinstance(catchup.pattern, IntervalSchedule)
    assert catchup.pattern.every == timedelta(seconds=L19_SCHEDULE_INTERVAL_S)
    assert catchup.catch_up_missed is True

    import faults.tier2.tests.test_l19_db_clock_forward as l19_test_mod

    assert callable(l19_test_mod.test_l19_db_clock_forward)
