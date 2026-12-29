"""Unit tests for the synchronous-replication under-load verdict decision."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from faults.runner.manifest import Ok, load_manifest
from faults.runner.model import CellKind, Requirement, RunnerKind
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.verdicts import (
    SyncReplicationLoadBounds,
    SyncReplicationLoadObservation,
    SyncReplicationLoadReason,
    SyncReplicationWaiterPhaseObservation,
    decide_sync_replication_load_verdict,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
Mutate = Callable[[SyncReplicationLoadObservation], SyncReplicationLoadObservation]


def _bounds() -> SyncReplicationLoadBounds:
    return SyncReplicationLoadBounds(
        end_write_deadline_ms=1000,
        end_write_deadline_s=1.0,
        producer_deadline_s=1.0,
        waiter_deadline_lower_tolerance_s=0.45,
        worst_end_after_deadline_s=10.0,
        load_call_return_allowance_s=10.0,
        hold_s=12.5,
    )


def _phase() -> SyncReplicationWaiterPhaseObservation:
    return SyncReplicationWaiterPhaseObservation(
        worker_samples=240,
        worker_cancelled_bounded=2,
        worker_cancelled_too_early=0,
        worker_exceeded_deadline=0,
        producer_samples=240,
        producer_cancelled_bounded=17,
        producer_cancelled_too_early=0,
        producer_exceeded_deadline=0,
        max_waiter_wait_s=1.04,
    )


def _clean_observation() -> SyncReplicationLoadObservation:
    return SyncReplicationLoadObservation(
        bounds=_bounds(),
        sync_ready_before_faults=True,
        standby_stopped_proven=True,
        standby_absent_during_stop_hold=True,
        standby_returned_after_stop=True,
        proxy_cut_proven=True,
        proxy_stuck_absent_during_cut_hold=True,
        proxy_returned_after_cut=True,
        stopped_phase=_phase(),
        cut_phase=_phase(),
        staged_tasks_per_phase=2,
        stopped_staged_tasks_completed=2,
        stopped_staged_workflow_completed=True,
        cut_staged_tasks_completed=2,
        cut_staged_workflow_completed=True,
        load_send_outcomes=54,
        load_send_unexpected=0,
        load_start_outcomes=26,
        load_start_unexpected=0,
        load_max_call_s=1.029,
        workers_alive_zero_restarts=True,
        acknowledged_tasks=35,
        acknowledged_workflows=11,
        primary_killed_fenced=True,
        standby_promoted_new_timeline=True,
        acknowledged_tasks_preserved=35,
        acknowledged_workflows_preserved=11,
        acknowledged_results_exact=True,
        history_check_passed=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _stop_phase(obs: SyncReplicationLoadObservation, **changes: object) -> SyncReplicationLoadObservation:
    return replace(obs, stopped_phase=replace(obs.stopped_phase, **changes))


def _cut_phase(obs: SyncReplicationLoadObservation, **changes: object) -> SyncReplicationLoadObservation:
    return replace(obs, cut_phase=replace(obs.cut_phase, **changes))


_SYNC_LOAD_CASES: tuple[tuple[Verdict, SyncReplicationLoadReason, Mutate], ...] = (
    (
        Verdict.SETUP_FAILED,
        SyncReplicationLoadReason.SETUP_FAILED,
        lambda obs: replace(obs, setup_failed=True),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.POST_FAULT_HARNESS_ERROR,
        lambda obs: replace(obs, post_fault_error='RuntimeError: marker timeout'),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.SYNC_PRECONDITION_NOT_MET,
        lambda obs: replace(obs, sync_ready_before_faults=False),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.STANDBY_STOP_NOT_PROVEN,
        lambda obs: replace(obs, standby_stopped_proven=False),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.STANDBY_RETURN_NOT_PROVEN,
        lambda obs: replace(obs, standby_returned_after_stop=False),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.PROXY_CUT_NOT_PROVEN,
        lambda obs: replace(obs, proxy_cut_proven=False),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.PROXY_RETURN_NOT_PROVEN,
        lambda obs: replace(obs, proxy_returned_after_cut=False),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.WAITER_SAMPLE_NOT_PROVEN,
        lambda obs: _stop_phase(obs, worker_samples=0),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.WORKLOAD_NOT_LOADED,
        lambda obs: replace(obs, load_send_outcomes=0),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.WAITER_EXCEEDED_STATED_DEADLINE,
        lambda obs: _stop_phase(obs, worker_exceeded_deadline=1),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.WAITER_CANCELLED_TOO_EARLY,
        lambda obs: _cut_phase(obs, producer_cancelled_too_early=1),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.END_WRITE_WAITERS_NOT_PROVEN,
        lambda obs: _stop_phase(obs, worker_cancelled_bounded=1),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.PRODUCER_WAITERS_NOT_PROVEN,
        lambda obs: _stop_phase(obs, producer_cancelled_bounded=0),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.LOAD_CALL_UNEXPECTED_EXCEPTION,
        lambda obs: replace(obs, load_send_unexpected=1),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.LOAD_CALL_EXCEEDED_DEADLINE,
        lambda obs: replace(obs, load_max_call_s=11.1),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.WORKER_STALLED_PAST_BOUND,
        lambda obs: replace(obs, workers_alive_zero_restarts=False),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.STAGED_WORK_NOT_COMPLETED,
        lambda obs: replace(obs, stopped_staged_tasks_completed=1),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.PRIMARY_FENCE_BROKEN,
        lambda obs: replace(obs, primary_killed_fenced=False),
    ),
    (
        Verdict.INCONCLUSIVE,
        SyncReplicationLoadReason.STANDBY_PROMOTION_NOT_PROVEN,
        lambda obs: replace(obs, standby_promoted_new_timeline=False),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.ACKNOWLEDGED_WRITE_LOST,
        lambda obs: replace(obs, acknowledged_tasks_preserved=34),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.ACKNOWLEDGED_RESULT_NOT_EXACT,
        lambda obs: replace(obs, acknowledged_results_exact=False),
    ),
    (
        Verdict.RED,
        SyncReplicationLoadReason.HISTORY_CHECK_FAILED,
        lambda obs: replace(obs, history_check_passed=False),
    ),
)


def test_clean_sync_replication_load_is_green() -> None:
    decision = decide_sync_replication_load_verdict(_clean_observation())
    assert decision.verdict is Verdict.GREEN
    assert decision.reason == SyncReplicationLoadReason.ALL_CHECKS_PASSED.value
    assert 'tasks=35/35' in (decision.fault_proof or '')
    assert 'workflows=11/11' in (decision.fault_proof or '')


@pytest.mark.parametrize(('expected_verdict', 'expected_reason', 'mutate'), _SYNC_LOAD_CASES)
def test_sync_replication_load_verdict_catalog(
    expected_verdict: Verdict,
    expected_reason: SyncReplicationLoadReason,
    mutate: Mutate,
) -> None:
    decision = decide_sync_replication_load_verdict(mutate(_clean_observation()))
    assert decision.verdict is expected_verdict
    assert decision.reason == expected_reason.value


def test_sync_replication_load_reason_catalog_is_covered() -> None:
    covered = {reason for _, reason, _ in _SYNC_LOAD_CASES}
    covered.add(SyncReplicationLoadReason.ALL_CHECKS_PASSED)
    assert covered == set(SyncReplicationLoadReason)


def test_release_row_manifest_entries_and_markers() -> None:
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    expected = {
        'B1': ('sync-replication-no-loss/under-load', (Requirement.DOCKER_TIER2, Requirement.PROFILE_DEFAULT_BOUNDS)),
        'B6': ('partition-coverage/days', (Requirement.DOCKER_TIER2,)),
    }
    for row_id, (cell, requires) in expected.items():
        entries = [entry for entry in loaded.value.entries if entry.id == row_id]
        assert len(entries) == 1, row_id
        entry = entries[0]
        assert entry.cell == cell
        assert entry.runner is RunnerKind.HARNESS_ROW
        assert entry.requires == requires
        assert entry.kind is CellKind.ROW
    markers = _extract_fault_row_markers(REPO_ROOT)
    assert set(expected) <= set(markers)
