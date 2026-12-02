"""Unit tests for L26 frozen-old-primary verdict decider, bound derivation, error classifier, and manifest contracts."""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from horsies import (
    CoreConnectionError,
    CoreServerError,
    Err as HorsiesErr,
    Failed,
    Ok as HorsiesOk,
    ReadWaitTimeout,
    Succeeded,
    TaskError,
)
from horsies.monitoring import (
    AttemptPhasesNotCapturedInfo,
    NodeEndpointNotTerminalInfo,
    NodeEndpointTerminalInfo,
    NodeTimingExactInfo,
    RunCoverageExactInfo,
    RunTimingComposedInfo,
    TaskAttemptDetail,
    WorkflowEdge,
    WorkflowNodeDetail,
    WorkflowNodeSummary,
    WorkflowRunDetail,
    WorkflowRunSummary,
)

from faults.runner.manifest import load_manifest
from faults.runner.model import Ok, Requirement, RunnerKind
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import (
    CANCEL_GRACE_MS,
    FINALIZING_MARKER_BOUND_MS,
    FINALIZING_MARKER_END_MS,
    WORST_END_AFTER_DEADLINE_MS,
    load_profile_timing,
)
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    L26_CANCEL_GRACE_S,
    L26_CANCELLED_WRITE_END_S,
    L26_FINALIZING_MARKER_BOUND_S,
    L26_FINALIZING_MARKER_END_S,
    L26_HELD_TASK_COUNT,
    L26_TOTAL_HELD_ENDS,
    L26_WF_NODE_COUNT,
    L26FrozenPrimaryObservation,
    L26FrozenStmtOutcomeKind,
    Tier2VerdictReason,
    classify_l26_send_error,
    decide_l26_frozen_primary_verdict,
    derive_l26_frozen_primary_bounds,
)
from faults.tier2.tests.test_l26_frozen_old_primary import (
    InflightWorkflowOutcomeSummary,
    summarize_inflight_workflow_outcome,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clean_l26_obs(*, profile: str = 'default-bounds') -> L26FrozenPrimaryObservation:
    timing = load_profile_timing(profile)
    bounds = derive_l26_frozen_primary_bounds(timing)
    is_default = profile == 'default-bounds'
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
        held_ends_observed_during_pause=L26_TOTAL_HELD_ENDS if is_default else 0,
        expected_held_ends=L26_TOTAL_HELD_ENDS,
        held_ends_reachable_below_tolerance=bounds.held_ends_reachable_below_tolerance,
        actual_worker_outage_s=bounds.target_worker_outage_s + 0.05,
        target_worker_outage_s=bounds.target_worker_outage_s,
        outage_lower_bound_s=bounds.outage_lower_bound_s,
        outage_upper_bound_s=bounds.outage_upper_bound_s,
        regain_bound_s=bounds.regain_bound_s,
        stmt_min_elapsed_s=bounds.stmt_min_elapsed_s,
        stmt_max_elapsed_s=bounds.stmt_max_elapsed_s,
        frozen_stmt_elapsed_s=bounds.probe_pool_timeout_s + 6.1,
        frozen_stmt_timed_out=False,
        frozen_stmt_succeeded=False,
        frozen_stmt_failed_retryable=True,
        frozen_stmt_outcome_kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
        frozen_stmt_cause_class='CoreConnectionError',
        discard_probe_min_elapsed_s=bounds.discard_probe_min_elapsed_s,
        discard_probe_max_elapsed_s=bounds.discard_probe_max_elapsed_s,
        discard_probe_elapsed_s=bounds.probe_pool_timeout_s + 0.05,
        discard_probe_timed_out=False,
        discard_probe_succeeded=False,
        discard_probe_failed_retryable=True,
        discard_probe_outcome_kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
        discard_probe_cause_class='CoreConnectionError',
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
        liveness_regain_elapsed_s=bounds.target_worker_outage_s + 2.0,
    )


def test_l26_constants_derived_from_core_pinned_config() -> None:
    assert L26_CANCEL_GRACE_S == CANCEL_GRACE_MS / 1_000.0
    assert L26_CANCELLED_WRITE_END_S == WORST_END_AFTER_DEADLINE_MS / 1_000.0
    assert L26_FINALIZING_MARKER_BOUND_S == FINALIZING_MARKER_BOUND_MS / 1_000.0
    assert L26_FINALIZING_MARKER_END_S == FINALIZING_MARKER_END_MS / 1_000.0


def test_derive_l26_frozen_primary_bounds_both_profiles() -> None:
    fast = derive_l26_frozen_primary_bounds(load_profile_timing('fast'))
    assert fast.probe_pool_timeout_s == 1
    assert fast.stmt_min_elapsed_s == 0.75
    assert fast.stmt_max_elapsed_s == 13.0
    assert fast.discard_probe_min_elapsed_s == 0.75
    assert fast.discard_probe_max_elapsed_s == 4.5
    assert fast.target_worker_outage_s == 6.0
    assert fast.outage_lower_bound_s == 5.75
    assert fast.outage_upper_bound_s == 8.0
    assert fast.regain_bound_s == 25.0
    assert fast.held_ends_reachable_below_tolerance is False

    default = derive_l26_frozen_primary_bounds(load_profile_timing('default-bounds'))
    assert default.probe_pool_timeout_s == 5
    assert default.stmt_min_elapsed_s == 4.75
    assert default.stmt_max_elapsed_s == 17.0
    assert default.discard_probe_min_elapsed_s == 4.75
    assert default.discard_probe_max_elapsed_s == 8.5
    assert default.target_worker_outage_s == 47.5
    assert default.outage_lower_bound_s == 40.0
    assert default.outage_upper_bound_s == 60.0
    assert default.regain_bound_s == 95.0
    assert default.held_ends_reachable_below_tolerance is True


def test_classify_l26_send_error_uses_typed_core_causes() -> None:
    c_57014 = classify_l26_send_error(
        is_enqueue_failed=True,
        retryable=True,
        cause=CoreServerError(
            'enqueue_task',
            '57014',
            'canceling statement due to user request',
            True,
        ),
    )
    assert c_57014.kind is L26FrozenStmtOutcomeKind.REFUSED_AFTER_CANCEL
    assert c_57014.retryable is True
    assert c_57014.cause_class == 'CoreServerError'
    assert c_57014.cause_sqlstate == '57014'

    c_other_sql = classify_l26_send_error(
        is_enqueue_failed=True,
        retryable=True,
        cause=CoreServerError('enqueue_task', '55P03', 'lock not available', True),
    )
    assert c_other_sql.kind is L26FrozenStmtOutcomeKind.OTHER_SERVER_ERROR
    assert c_other_sql.cause_sqlstate == '55P03'

    c_conn = classify_l26_send_error(
        is_enqueue_failed=True,
        retryable=True,
        cause=CoreConnectionError('enqueue_task', 'no reply within bound', True),
    )
    assert c_conn.kind is L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN
    assert c_conn.retryable is True
    assert c_conn.cause_class == 'CoreConnectionError'
    assert c_conn.cause_sqlstate is None

    c_other_enq = classify_l26_send_error(
        is_enqueue_failed=True,
        retryable=False,
        cause=RuntimeError('unexpected'),
    )
    assert c_other_enq.kind is L26FrozenStmtOutcomeKind.OTHER_ENQUEUE_ERROR

    c_other_send = classify_l26_send_error(
        is_enqueue_failed=False,
        retryable=False,
        cause=ValueError('validation'),
    )
    assert c_other_send.kind is L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR


def test_decide_l26_green_fast_inconclusive_and_setup_failed() -> None:
    green = decide_l26_frozen_primary_verdict(_clean_l26_obs(profile='default-bounds'))
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'primary_paused=True' in green.fault_proof
    assert 'discard_probe=' in green.fault_proof
    assert 'outcome=outcome_unknown' in green.fault_proof

    # Refusal after cancel (57014) is also a valid bounded outcome for Probe 1.
    refused = decide_l26_frozen_primary_verdict(
        replace(
            _clean_l26_obs(profile='default-bounds'),
            frozen_stmt_outcome_kind=L26FrozenStmtOutcomeKind.REFUSED_AFTER_CANCEL,
            frozen_stmt_cause_class='CoreServerError',
        ),
    )
    assert refused.verdict is Verdict.GREEN

    # Clean fast run reports INCONCLUSIVE with structured reason (held ends unreachable inside T=8s).
    fast_clean = decide_l26_frozen_primary_verdict(_clean_l26_obs(profile='fast'))
    assert fast_clean.verdict is Verdict.INCONCLUSIVE
    assert fast_clean.reason == Tier2VerdictReason.PROFILE_CANNOT_PROVE_HELD_ENDS_BELOW_TOLERANCE.value
    assert fast_clean.fault_proof is None

    # A real product defect on fast STILL yields RED (not masked by fast INCONCLUSIVE).
    fast_red = decide_l26_frozen_primary_verdict(
        replace(_clean_l26_obs(profile='fast'), discard_probe_elapsed_s=6.2),
    )
    assert fast_red.verdict is Verdict.RED
    assert fast_red.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert fast_red.fault_proof is not None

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
        ('outage_too_short', {'actual_worker_outage_s': 39.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('outage_at_tolerance_T', {'actual_worker_outage_s': 60.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('probe1_succeeded_while_paused', {'frozen_stmt_succeeded': True, 'frozen_stmt_failed_retryable': False}, Tier2VerdictReason.FROZEN_SOCKET_PROBE_SUCCEEDED),
        ('probe2_succeeded_while_paused', {'discard_probe_succeeded': True, 'discard_probe_failed_retryable': False}, Tier2VerdictReason.FROZEN_SOCKET_PROBE_SUCCEEDED),
        ('probe1_failed_too_early', {'frozen_stmt_elapsed_s': 0.2}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ('probe1_elapsed_none', {'frozen_stmt_elapsed_s': None}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ('probe2_failed_too_early', {'discard_probe_elapsed_s': 0.2}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ('probe2_elapsed_none', {'discard_probe_elapsed_s': None}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
    ],
)
def test_decide_l26_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: Tier2VerdictReason,
) -> None:
    obs = replace(_clean_l26_obs(profile='default-bounds'), pre_completed_task_preserved=False, **overrides)
    out = decide_l26_frozen_primary_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason.value, case_name
    assert out.fault_proof is None


def test_outage_upper_bound_is_tolerance_not_regain_bound() -> None:
    # On fast, T = 8.0 s while RB = 25.0 s: an outage of 9.0 s (< RB, >= T) MUST be INCONCLUSIVE.
    obs = replace(_clean_l26_obs(profile='fast'), actual_worker_outage_s=9.0)
    out = decide_l26_frozen_primary_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE
    assert out.reason == Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS.value


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('probe1_hung_past_safety', {'frozen_stmt_timed_out': True, 'frozen_stmt_elapsed_s': 27.0, 'frozen_stmt_failed_retryable': False, 'frozen_stmt_outcome_kind': None, 'discard_probe_elapsed_s': None}),
        ('probe1_non_retryable', {'frozen_stmt_failed_retryable': False}),
        ('probe1_wrong_outcome_kind', {'frozen_stmt_outcome_kind': L26FrozenStmtOutcomeKind.OTHER_SERVER_ERROR}),
        ('probe1_past_bound', {'frozen_stmt_elapsed_s': 17.5}),
        ('probe2_hung_past_safety', {'discard_probe_timed_out': True, 'discard_probe_elapsed_s': 27.0, 'discard_probe_failed_retryable': False, 'discard_probe_outcome_kind': None}),
        ('probe2_kept_dead_conn_past_threshold', {'discard_probe_elapsed_s': 10.2}),
        ('probe2_non_retryable', {'discard_probe_failed_retryable': False}),
        ('probe2_wrong_outcome_kind', {'discard_probe_outcome_kind': L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR}),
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
        ('regain_past_rb', {'liveness_regain_elapsed_s': 95.5}),
    ],
)
def test_decide_l26_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l26_frozen_primary_verdict(replace(_clean_l26_obs(profile='default-bounds'), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value, case_name
    assert out.fault_proof is not None


def test_l26_manifest_markers_and_fault_plan_contract() -> None:
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    entries = [e for e in loaded.value.entries if e.id == 'L26']
    assert len(entries) == 1
    entry = entries[0]
    assert entry.cell == 'sync-replication-no-loss/frozen-old-primary'
    assert entry.runner is RunnerKind.HARNESS_ROW
    assert entry.requires == (Requirement.DOCKER_TIER2, Requirement.PROFILE_DEFAULT_BOUNDS)

    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L26' in markers

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'L26' in readme_text

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    assert script_path.is_file(), f'missing expected planner script: {script_path}'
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
            assert item.default_bounds_rows == ('L26',)
    finally:
        sys.modules.pop(mod_name, None)


def _real_attempt(attempt: int) -> TaskAttemptDetail:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    return TaskAttemptDetail(
        attempt=attempt,
        outcome='COMPLETED',
        will_retry=False,
        error_code=None,
        error_message=None,
        failed_reason=None,
        worker_hostname='worker-1',
        started_at=now,
        finished_at=now,
        phases=AttemptPhasesNotCapturedInfo(),
    )


def _real_workflow_detail(
    *,
    workflow_id: str = '11111111-1111-4111-8111-111111111111',
    run_status: str = 'COMPLETED',
    node_statuses: tuple[str, str] = ('COMPLETED', 'COMPLETED'),
) -> WorkflowRunDetail:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    nodes: list[WorkflowNodeSummary] = []
    for idx, (nid, status) in enumerate(zip(('step_a', 'step_b'), node_statuses, strict=True)):
        endpoint = (
            NodeEndpointTerminalInfo(status=status, at=now)
            if status in ('COMPLETED', 'FAILED', 'SKIPPED')
            else NodeEndpointNotTerminalInfo()
        )
        nodes.append(
            WorkflowNodeSummary(
                node_index=idx,
                node_id=nid,
                task_name='fault_l36_wf_step_shared_async',
                node_status=status,
                is_sub_workflow=False,
                sub_workflow_id=None,
                allow_failed_dependencies=False,
                started_at=now,
                completed_at=now if status == 'COMPLETED' else None,
                execution_seconds=0.1 if status == 'COMPLETED' else None,
                child_total=None,
                child_failed=None,
                timing=NodeTimingExactInfo(segments=[], endpoint=endpoint),
            ),
        )
    return WorkflowRunDetail(
        run=WorkflowRunSummary(
            workflow_id=workflow_id,
            workflow_name='fault_l26_wf_sample',
            definition_key='fault_l26_wf.sample.v1',
            status=run_status,
            created_at=now,
            completed_at=now if run_status == 'COMPLETED' else None,
            wall_seconds=1.0,
        ),
        nodes=nodes,
        edges=[WorkflowEdge(from_index=0, to_index=1)],
        failed_count=0,
        failed_indices=[],
        trace_id=None,
        timing=RunTimingComposedInfo(
            as_of=now,
            captured_since=now,
            coverage=RunCoverageExactInfo(),
            range_started_at=now,
            range_ended_at=now,
            open_segments=False,
            pauses=[],
        ),
    )


def _real_node_detail(node_index: int, *, attempt_count: int) -> WorkflowNodeDetail:
    return WorkflowNodeDetail(
        node_index=node_index,
        node_id='step_a' if node_index == 0 else 'step_b',
        task_name='fault_l36_wf_step_shared_async',
        node_status='COMPLETED',
        is_sub_workflow=False,
        node_error=None,
        task_row=None,
        attempts=[_real_attempt(i) for i in range(1, attempt_count + 1)],
    )


def test_summarize_inflight_workflow_outcome_with_real_horsies_models() -> None:
    wf_detail = _real_workflow_detail()
    assert not hasattr(wf_detail, 'tasks')
    node_map: dict[int, WorkflowNodeDetail | None] = {
        0: _real_node_detail(0, attempt_count=1),
        1: _real_node_detail(1, attempt_count=1),
    }
    seen_calls: list[tuple[str, int]] = []

    async def _read_node(workflow_id: str, node_index: int) -> WorkflowNodeDetail | None:
        seen_calls.append((workflow_id, node_index))
        return node_map[node_index]

    clean = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesOk(Succeeded(value='l26_wf_abc123:B')),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert clean == InflightWorkflowOutcomeSummary(
        completed=True,
        completed_nodes=L26_WF_NODE_COUNT,
        duplicate_node_runs=0,
        output_exact=True,
    )
    assert seen_calls == [
        ('11111111-1111-4111-8111-111111111111', 0),
        ('11111111-1111-4111-8111-111111111111', 1),
    ]

    # Wrong output, Failed outcome, or ReadError must all report output_exact=False.
    wrong_val = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesOk(Succeeded(value='l26_wf_abc123:A')),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert wrong_val.output_exact is False

    failed_outcome = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesOk(Failed(TaskError(code='L26_FAIL', message='failed'))),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert failed_outcome.output_exact is False

    read_err = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesErr(ReadWaitTimeout(message='timed out')),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert read_err.output_exact is False

    # Duplicate attempt count (>1) or missing node detail increments duplicate_node_runs.
    node_map[1] = _real_node_detail(1, attempt_count=2)
    dup = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesOk(Succeeded(value='l26_wf_abc123:B')),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert dup.duplicate_node_runs == 1

    node_map[0] = None
    missing_and_dup = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesOk(Succeeded(value='l26_wf_abc123:B')),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert missing_and_dup.duplicate_node_runs == 2

    # Incomplete workflow and non-terminal node report completed=False and completed_nodes=1.
    partial_detail = _real_workflow_detail(
        run_status='RUNNING',
        node_statuses=('COMPLETED', 'RUNNING'),
    )
    node_map[0] = _real_node_detail(0, attempt_count=1)
    node_map[1] = _real_node_detail(1, attempt_count=0)
    partial = asyncio.run(
        summarize_inflight_workflow_outcome(
            HorsiesOk(Succeeded(value='l26_wf_abc123:B')),
            partial_detail,
            expected_output='l26_wf_abc123:B',
            read_node_detail=_read_node,
        ),
    )
    assert partial.completed is False
    assert partial.completed_nodes == 1
    assert partial.duplicate_node_runs == 1
