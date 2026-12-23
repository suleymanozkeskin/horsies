"""Unit tests for Tier 2 replication parsers, L24/L25 per-cell verdicts, helpers, Compose, CI, and manifest."""

from __future__ import annotations

import asyncio
import re
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from faults.runner.manifest import load_manifest
from faults.runner.model import Ok, Requirement, RunnerKind
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import (
    DEFAULT_BOUNDS_TIMING,
    FAST_TIMING,
    LIVENESS_LOCK_LOST_EXIT_CODE,
)
from faults.tier1.harness.docker_ctl import ContainerState
from faults.tier1.harness.invariants import HarnessCheckError
from faults.tier1.harness.report import BaselineReporter, RowRecord, Verdict
from faults.tier1.harness.verdicts import RecoveryEvidenceKind
from faults.tier2.harness.held_ends import (
    HeldEndsBelowExpected,
    HeldEndsNotSampled,
    HeldEndsSample,
    HeldEndsWaitNotRun,
    HeldEndsWaitResult,
    summarize_held_ends_during_outage,
)
from faults.tier2.harness.replication import (
    REQUIRED_SYNC_STANDBY_NAMES,
    ReplicaStatus,
    SyncReplicationSnapshot,
    WorkerLivenessRow,
    all_workers_regained_new_generation,
    is_async_primary_ready,
    is_standby_flushed_past_lsn,
    is_standby_flushed_to_primary,
    is_synchronous_primary_ready,
    liveness_by_worker_id,
    parse_active_query_count,
    parse_pg_lsn,
    parse_plpgsql_function_calls_result,
    parse_replica_status_rows,
    parse_timeline_from_walfile,
    parse_worker_liveness_rows,
)
from faults.tier2.harness.verdicts import (
    ASYNC_MAX_ACK_WAIT_S,
    SYNC_MIN_ACK_WAIT_S,
    SYNC_REPL_LATENCY_MS,
    AsyncControlObservation,
    L24DeadlineBelowRttObservation,
    L24Observation,
    L25Observation,
    L25TerminalOrder,
    SyncCommitBurstObservation,
    Tier2VerdictReason,
    classify_l25_terminal_order,
    decide_l24_deadline_below_rtt_verdict,
    decide_l24_no_loss_verdict,
    decide_l24_owner_gone_verdict,
    decide_l24_regain_verdict,
    decide_l25_no_loss_verdict,
    decide_l25_past_bound_verdict,
    derive_l24_deadline_below_rtt_bounds,
    derive_l24_outage_window,
    derive_l25_outage_window,
    derive_sync_repl_latency_bounds,
    evaluate_l25_owner_gone_bounds,
    is_primary_fence_intact,
    is_task_completed_before_restore,
)
from faults.tier2.tests.conftest import (
    PRIMARY_UPSTREAM,
    STANDBY_UPSTREAM,
    TIER2_REPORT_TITLE,
    Tier2FaultEnv,
    record_pytest_outcome,
    teardown_tier2_session,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clean_sync_burst() -> SyncCommitBurstObservation:
    return SyncCommitBurstObservation(
        repl_latency_toxic_ms=SYNC_REPL_LATENCY_MS,
        repl_latency_toxic_verified=True,
        min_sync_ack_wait_s=SYNC_MIN_ACK_WAIT_S,
        plain_send_ack_wait_s=2.55,
        keyed_send_ack_wait_s=2.54,
        task_end_ack_wait_s=2.58,
        wf_advance_ack_wait_s=2.61,
        plain_send_before_kill_s=0.04,
        keyed_send_before_kill_s=0.04,
        task_end_before_kill_s=0.05,
        wf_advance_before_kill_s=0.06,
        pre_kill_sync_ready=True,
        pre_kill_standby_flushed_to_primary=True,
        pre_kill_flush_lsn='0/4000500',
        pre_kill_primary_flush_lsn='0/4000500',
        plain_send_survived=True,
        keyed_send_survived=True,
        task_end_survived=True,
        wf_advance_survived=True,
        all_sync_kills_fenced_and_promoted=True,
    )


def _clean_async_control() -> AsyncControlObservation:
    return AsyncControlObservation(
        control_executed=True,
        control_error=None,
        async_primary_verified=True,
        repl_latency_toxic_verified=True,
        max_async_ack_wait_s=ASYNC_MAX_ACK_WAIT_S,
        plain_send_ack_wait_s=0.02,
        keyed_send_ack_wait_s=0.03,
        task_end_ack_wait_s=0.08,
        wf_advance_ack_wait_s=0.09,
        all_commits_within_d_of_kill=True,
        primary_killed_fenced=True,
        standby_promoted_new_timeline=True,
        lost_plain_send=True,
        lost_keyed_send=True,
        lost_task_end=True,
        lost_wf_advance=True,
    )


def _clean_l24_obs() -> L24Observation:
    return L24Observation(
        expected_held_tasks=2,
        regain_overhead_s=35.0,
        outage_tolerance_s=60.0,
        outage_lower_bound_s=40.0,
        outage_upper_bound_s=60.0,
        regain_bound_s=95.0,
        tolerance_separable=True,
        actual_outage_s=50.6,
        pre_sync_primary_ready=True,
        pre_primary_timeline=1,
        pre_standby_in_recovery=True,
        pre_worker_lock_held=True,
        pre_reaper_lock_held=True,
        pre_worker_generation=1,
        pre_reaper_generation=2,
        pre_completed_task_ok=True,
        pre_keyed_send_ok=True,
        pre_completed_workflow_ok=True,
        held_tasks_started_before_fault=True,
        inflight_wf_step_a_started_before_fault=True,
        sync_burst=_clean_sync_burst(),
        async_control=_clean_async_control(),
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted=True,
        post_standby_in_recovery=False,
        post_standby_timeline=2,
        proxies_disabled_during_outage=True,
        reaper_proxies_repointed_verified=True,
        worker_proxies_repointed_verified=True,
        held_ends_during_outage=summarize_held_ends_during_outage(
            HeldEndsWaitResult(
                samples=(HeldEndsSample(started_s=1.2, worker_held_ends=1, reaper_held_ends=2),),
                failures=(),
            ),
            expected=3,
        ),
        reaper_min_probe_window_s=35.0,
        reaper_probe_window_s=46.2,
        reaper_unheld_owners_track_enabled=True,
        reaper_unheld_owners_baseline_zero=True,
        reaper_unheld_owners_baseline_clients_zero=True,
        reaper_unheld_owners_calls_delta=2,
        reaper_unheld_owners_stats_error=None,
        worker_stayed_running=True,
        worker_restart_count=0,
        reaper_stayed_running=True,
        reaper_restart_count=0,
        worker_regained_new_generation=True,
        reaper_regained_new_generation=True,
        post_worker_generation=34,
        post_reaper_generation=35,
        liveness_regain_elapsed_s=52.1,
        pre_completed_task_preserved=True,
        pre_keyed_send_preserved=True,
        pre_completed_workflow_preserved=True,
        held_tasks_completed_count=2,
        held_tasks_exact_result_count=2,
        held_tasks_single_attempt_count=2,
        held_tasks_worker_recorded_count=2,
        held_tasks_owner_gone_count=0,
        held_tasks_completed_before_restore_count=0,
        terminal_epochs_proven=True,
        inflight_wf_completed=True,
        inflight_wf_expected_nodes=4,
        inflight_wf_completed_nodes=4,
        inflight_wf_duplicate_node_runs=0,
        inflight_wf_join_output_exact=True,
        followup_healthcheck_ok=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l25_obs() -> L25Observation:
    return L25Observation(
        expected_held_tasks=2,
        regain_bound_s=95.0,
        owner_gone_span_s=110.0,
        exit_lower_bound_s=89.0,
        exit_upper_bound_s=97.75,
        actual_worker_outage_s=105.2,
        pre_sync_primary_ready=True,
        pre_primary_timeline=1,
        pre_standby_in_recovery=True,
        pre_worker_lock_held=True,
        pre_reaper_lock_held=True,
        pre_worker_generation=1,
        pre_reaper_generation=2,
        pre_completed_task_ok=True,
        pre_keyed_send_ok=True,
        pre_completed_workflow_ok=True,
        held_tasks_started_before_fault=True,
        returning_markers_match_sent=True,
        sync_burst=_clean_sync_burst(),
        async_control=_clean_async_control(),
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted=True,
        post_standby_in_recovery=False,
        post_standby_timeline=2,
        pg_promoted_epoch=1_700_000_003.0,
        worker_proxies_disabled_during_outage=True,
        reaper_proxies_repointed_verified=True,
        worker_proxies_repointed_verified=True,
        reaper_repointed_and_regained_lock=True,
        post_reaper_generation=35,
        metrics_scraped_before_exit=True,
        held_ends_before_exit=2,
        ended_bodies_count_before_exit=2,
        live_tasks_at_fault=2,
        worker_exited_during_fault=True,
        worker_exit_code=LIVENESS_LOCK_LOST_EXIT_CODE,
        worker_restart_count=0,
        time_to_worker_exit_s=91.4,
        pg_worker_exit_epoch=1_700_000_091.4,
        peer_recovered_while_worker_alive=False,
        recovered_before_exit_count=0,
        recovered_in_ambiguous_exit_slice_count=0,
        recovered_after_exit_count=2,
        terminal_epochs_proven=True,
        never_recovered_count=0,
        recovered_count=2,
        worker_crashed_count=2,
        single_attempt_tasks_count=2,
        recovery_recorded_tasks_count=2,
        owner_gone_evidence_count=2,
        owner_gone_lock_free_epochs_parsed_count=2,
        owner_gone_lock_free_after_promotion_count=2,
        owner_gone_not_eligible_before_exit_count=2,
        owner_gone_terminal_after_span_count=2,
        owner_gone_terminal_after_promotion_span_count=2,
        beat_age_evidence_count=0,
        evidence_kinds=(RecoveryEvidenceKind.OWNER_GONE, RecoveryEvidenceKind.OWNER_GONE),
        pre_completed_task_preserved=True,
        pre_keyed_send_preserved=True,
        pre_completed_workflow_preserved=True,
        reaper_running_after=True,
        reaper_restart_count=0,
        setup_failed=False,
        post_fault_error=None,
    )


# --------------------------------------------------------------------------- #
# Pure replication, LSN, WAL timeline, bound derivation, and ordering helpers
# --------------------------------------------------------------------------- #


def test_walfile_timeline_lsn_and_sync_async_readiness_rules() -> None:
    assert parse_timeline_from_walfile('000000010000000000000003') == 1
    assert parse_timeline_from_walfile('000000020000000000000004') == 2
    assert parse_timeline_from_walfile('000000100000000000000001') == 16
    with pytest.raises(ValueError, match='Invalid PostgreSQL WAL file name'):
        parse_timeline_from_walfile('00000002')

    assert parse_pg_lsn(None) is None
    assert parse_pg_lsn('0/3000148') == 0x3000148
    assert parse_pg_lsn('1/00000010') == (1 << 32) + 0x10
    with pytest.raises(ValueError, match='Invalid PostgreSQL LSN'):
        parse_pg_lsn('not-an-lsn')

    rows = parse_replica_status_rows(
        [('pg_standby', 'streaming', 'sync', '0/3000148', '0/3000148', '0/3000148', '0/3000148')],
    )
    assert len(rows) == 1
    with pytest.raises(ValueError, match='Expected 7 columns'):
        parse_replica_status_rows([('pg_standby', 'streaming')])

    ready = SyncReplicationSnapshot(
        in_recovery=False,
        timeline_id=1,
        fsync='on',
        synchronous_commit='on',
        synchronous_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
        replicas=rows,
        current_wal_flush_lsn='0/3000148',
    )
    assert is_synchronous_primary_ready(ready)
    assert is_synchronous_primary_ready(ready, require_flushed_to_current=True)
    assert is_synchronous_primary_ready(replace(ready, synchronous_commit='remote_apply'))
    assert is_standby_flushed_to_primary(ready)
    assert is_standby_flushed_past_lsn(ready, min_lsn='0/3000100')
    assert not is_standby_flushed_past_lsn(ready, min_lsn='0/3000148')

    # Exact synchronous_standby_names match rejects substring prefix matches like pg_standby2.
    for bad_snap in (
        replace(ready, in_recovery=True),
        replace(ready, fsync='off'),
        replace(ready, synchronous_commit='local'),
        replace(ready, synchronous_standby_names=''),
        replace(ready, synchronous_standby_names='FIRST 1 (pg_standby2)'),
        replace(
            ready,
            replicas=(ReplicaStatus('pg_standby', 'streaming', 'async', None, None, None, None),),
        ),
        replace(
            ready,
            replicas=(ReplicaStatus('pg_standby', 'catchup', 'sync', None, None, None, None),),
        ),
        replace(ready, replicas=()),
    ):
        assert not is_synchronous_primary_ready(bad_snap), bad_snap

    lagging = replace(ready, current_wal_flush_lsn='0/3000200')
    assert not is_standby_flushed_to_primary(lagging)
    assert not is_synchronous_primary_ready(lagging, require_flushed_to_current=True)

    async_ready = SyncReplicationSnapshot(
        in_recovery=False,
        timeline_id=1,
        fsync='on',
        synchronous_commit='on',
        synchronous_standby_names='',
        replicas=(ReplicaStatus('pg_standby', 'streaming', 'async', '0/3000100', '0/3000100', '0/3000100', '0/3000100'),),
        current_wal_flush_lsn='0/3000148',
    )
    assert is_async_primary_ready(async_ready)
    assert not is_async_primary_ready(ready)
    assert not is_async_primary_ready(replace(async_ready, synchronous_standby_names=REQUIRED_SYNC_STANDBY_NAMES))

    assert parse_plpgsql_function_calls_result(('pl',), (3,)) == (True, 3)
    assert parse_plpgsql_function_calls_result(('all',), (None,)) == (True, 0)
    assert parse_plpgsql_function_calls_result(('none',), (5,)) == (False, 5)
    assert parse_plpgsql_function_calls_result(None, None) == (False, 0)

    liveness_before = liveness_by_worker_id(parse_worker_liveness_rows([('w1', 1, True), ('w2', 2, True)]))
    liveness_after = liveness_by_worker_id(parse_worker_liveness_rows([('w1', 34, True), ('w2', 35, True)]))
    assert all_workers_regained_new_generation(liveness_before, liveness_after, expected_worker_ids=('w1', 'w2'))
    assert not all_workers_regained_new_generation(
        liveness_before,
        liveness_by_worker_id((WorkerLivenessRow('w1', 1, True), WorkerLivenessRow('w2', 35, True))),
        expected_worker_ids=('w1', 'w2'),
    )
    assert not all_workers_regained_new_generation(
        liveness_before,
        liveness_by_worker_id((WorkerLivenessRow('w1', 34, False), WorkerLivenessRow('w2', 35, True))),
        expected_worker_ids=('w1', 'w2'),
    )
    with pytest.raises(ValueError, match='Expected integer generation'):
        parse_worker_liveness_rows([('w1', True, True)])


def test_bound_derivations_fence_and_l25_order_helpers() -> None:
    fast_l24 = derive_l24_outage_window(FAST_TIMING)
    assert fast_l24.tolerance_separable is False
    assert fast_l24.outage_tolerance_s == 8.0
    assert fast_l24.regain_overhead_s == 17.0
    assert 0.0 < fast_l24.outage_lower_bound_s <= fast_l24.nominal_outage_s < fast_l24.outage_upper_bound_s

    def_l24 = derive_l24_outage_window(DEFAULT_BOUNDS_TIMING)
    assert def_l24.tolerance_separable is True
    assert def_l24.outage_lower_bound_s == 40.0
    assert 40.0 < def_l24.nominal_outage_s < 60.0
    assert def_l24.reaper_min_probe_window_s == 32.0
    assert parse_active_query_count(None) == 0
    assert parse_active_query_count((None,)) == 0
    assert parse_active_query_count((0,)) == 0
    assert parse_active_query_count((2,)) == 2

    for timing in (FAST_TIMING, DEFAULT_BOUNDS_TIMING):
        w25 = derive_l25_outage_window(timing)
        assert w25.exit_lower_bound_s < w25.regain_bound_s < w25.exit_upper_bound_s < w25.nominal_outage_s
        assert w25.owner_gone_span_s == timing.death_span_s
        assert w25.exit_wait_cutoff_s >= w25.nominal_outage_s

    fast_repl = derive_sync_repl_latency_bounds(FAST_TIMING)
    assert fast_repl.end_write_deadline_ms == 1_000
    assert fast_repl.repl_latency_ms == 650
    assert fast_repl.repl_latency_s == 0.65
    assert fast_repl.min_sync_ack_wait_s == 0.52
    assert fast_repl.max_async_ack_wait_s == 0.312
    assert fast_repl.repl_latency_ms < fast_repl.end_write_deadline_ms

    def_repl = derive_sync_repl_latency_bounds(DEFAULT_BOUNDS_TIMING)
    assert def_repl.end_write_deadline_ms == 30_000
    assert def_repl.repl_latency_ms == 2_500
    assert def_repl.repl_latency_s == 2.5
    assert def_repl.min_sync_ack_wait_s == 2.0
    assert def_repl.max_async_ack_wait_s == 1.2
    assert def_repl.repl_latency_ms < def_repl.end_write_deadline_ms

    with pytest.raises(ValueError, match='SYNC_REPL_LATENCY_MIN_MS'):
        derive_sync_repl_latency_bounds(replace(FAST_TIMING, runner_heartbeat_interval_ms=500))

    fast_drtt = derive_l24_deadline_below_rtt_bounds(FAST_TIMING)
    assert fast_drtt.end_write_deadline_ms == 1_000
    assert fast_drtt.repl_latency_ms == 3_500
    assert fast_drtt.observe_after_syncrep_s == 2.1
    assert fast_drtt.end_write_deadline_s < fast_drtt.observe_after_syncrep_s < fast_drtt.repl_latency_s

    def_drtt = derive_l24_deadline_below_rtt_bounds(DEFAULT_BOUNDS_TIMING)
    assert def_drtt.end_write_deadline_ms == 30_000
    assert def_drtt.repl_latency_ms == 32_500
    assert def_drtt.observe_after_syncrep_s == 31.1
    assert def_drtt.end_write_deadline_s < def_drtt.observe_after_syncrep_s < def_drtt.repl_latency_s

    stopped_1 = ContainerState(
        container_id='c1', name='pg-primary', hostname='h1', status='exited',
        running=False, paused=False, exit_code=137, pid=0,
        started_at='2026-12-02T00:00:01Z', finished_at='2026-12-02T00:01:00Z',
    )
    stopped_restarted = replace(stopped_1, started_at='2026-12-02T00:01:10Z', finished_at='2026-12-02T00:01:20Z')
    running_1 = replace(stopped_1, status='running', running=True)
    assert is_primary_fence_intact(stopped_1, stopped_1) is True
    assert is_primary_fence_intact(stopped_1, stopped_restarted) is False
    assert is_primary_fence_intact(stopped_1, running_1) is False
    assert is_primary_fence_intact(None, stopped_1) is False

    assert is_task_completed_before_restore(99.999, 100.0) is True
    assert is_task_completed_before_restore(100.0, 100.0) is False
    assert is_task_completed_before_restore(100.001, 100.0) is False

    assert classify_l25_terminal_order(
        90.0,
        pg_last_alive_epoch=90.5,
        pg_worker_exit_epoch=91.4,
    ) is L25TerminalOrder.BEFORE_EXIT
    assert classify_l25_terminal_order(
        91.0,
        pg_last_alive_epoch=90.5,
        pg_worker_exit_epoch=91.4,
    ) is L25TerminalOrder.AMBIGUOUS_EXIT_SLICE
    assert classify_l25_terminal_order(
        92.0,
        pg_last_alive_epoch=90.5,
        pg_worker_exit_epoch=91.4,
    ) is L25TerminalOrder.AFTER_EXIT
    assert classify_l25_terminal_order(
        91.0,
        pg_last_alive_epoch=None,
        pg_worker_exit_epoch=91.4,
    ) is L25TerminalOrder.AMBIGUOUS_EXIT_SLICE

    ok_bounds = evaluate_l25_owner_gone_bounds(
        lock_free_epoch=1005.0,
        term_epoch=1120.0,
        pg_promoted_epoch=1003.0,
        pg_worker_exit_epoch=1091.4,
        owner_gone_span_s=110.0,
    )
    assert ok_bounds.lock_free_after_promotion is True
    assert ok_bounds.eligible_after_exit is True
    assert ok_bounds.terminal_after_lock_free_span is True
    assert ok_bounds.terminal_after_promotion_span is True

    early_lf = evaluate_l25_owner_gone_bounds(
        lock_free_epoch=1000.0,
        term_epoch=1112.0,
        pg_promoted_epoch=1003.0,
        pg_worker_exit_epoch=1091.4,
        owner_gone_span_s=110.0,
    )
    assert early_lf.lock_free_after_promotion is False
    assert early_lf.terminal_after_promotion_span is False


# --------------------------------------------------------------------------- #
# L24 per-cell verdict tests (L24-no-loss, L24-regain, L24-owner-gone)
# --------------------------------------------------------------------------- #


def test_l24_green_and_setup_failed_across_all_three_cells() -> None:
    clean = _clean_l24_obs()
    for fn in (decide_l24_no_loss_verdict, decide_l24_regain_verdict, decide_l24_owner_gone_verdict):
        res = fn(clean)
        assert res.verdict is Verdict.GREEN
        assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
        assert res.fault_proof is not None and 'timeline=1->2' in res.fault_proof

        sf = fn(replace(clean, setup_failed=True))
        assert sf.verdict is Verdict.SETUP_FAILED
        assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value

        pf = fn(replace(clean, post_fault_error='RuntimeError: socket closed'))
        assert pf.verdict is Verdict.INCONCLUSIVE
        assert pf.reason == Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value


def test_l24_no_loss_accepts_reaper_held_ends_and_rejects_unproven() -> None:
    clean = _clean_l24_obs()
    reaper_held = replace(
        clean,
        held_ends_during_outage=summarize_held_ends_during_outage(
            HeldEndsWaitResult(
                samples=(HeldEndsSample(started_s=0.8, worker_held_ends=0, reaper_held_ends=3),),
                failures=(),
            ),
            expected=3,
        ),
    )
    green = decide_l24_no_loss_verdict(reaper_held)
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None
    assert 'held_ends=reached(3(worker=0,reaper=3)@0.8s>=3,samples=1)' in green.fault_proof

    not_sampled = decide_l24_no_loss_verdict(
        replace(clean, held_ends_during_outage=HeldEndsNotSampled(failed_scrapes=3)),
    )
    assert not_sampled.verdict is Verdict.INCONCLUSIVE
    assert not_sampled.reason == Tier2VerdictReason.HELD_ENDS_NOT_PROVEN.value


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('pre_sync_not_ready', {'pre_sync_primary_ready': False}),
        ('pre_primary_timeline_zero', {'pre_primary_timeline': 0}),
        ('pre_standby_not_in_recovery', {'pre_standby_in_recovery': False}),
        ('pre_worker_lock_not_held', {'pre_worker_lock_held': False}),
        ('pre_reaper_lock_not_held', {'pre_reaper_lock_held': False}),
        ('pre_worker_gen_none', {'pre_worker_generation': None}),
        ('pre_reaper_gen_none', {'pre_reaper_generation': None}),
        ('pre_completed_task_not_ok', {'pre_completed_task_ok': False}),
        ('pre_keyed_send_not_ok', {'pre_keyed_send_ok': False}),
        ('pre_completed_workflow_not_ok', {'pre_completed_workflow_ok': False}),
        ('held_tasks_not_started_before', {'held_tasks_started_before_fault': False}),
        ('inflight_wf_not_started_before', {'inflight_wf_step_a_started_before_fault': False}),
        ('primary_not_killed', {'primary_killed_fenced': False}),
        ('primary_fence_broken', {'primary_remained_fenced': False}),
        ('standby_not_promoted', {'standby_promoted': False}),
        ('post_standby_in_recovery', {'post_standby_in_recovery': True}),
        ('timeline_not_advanced', {'post_standby_timeline': 1}),
        ('proxies_not_disabled', {'proxies_disabled_during_outage': False}),
        ('reaper_repoint_not_verified', {'reaper_proxies_repointed_verified': False}),
        ('worker_repoint_not_verified', {'worker_proxies_repointed_verified': False}),
        ('metrics_not_scraped', {'held_ends_during_outage': HeldEndsNotSampled(failed_scrapes=2)}),
        ('held_ends_wait_not_run', {'held_ends_during_outage': HeldEndsWaitNotRun()}),
        (
            'held_ends_short',
            {
                'held_ends_during_outage': HeldEndsBelowExpected(
                    peak=HeldEndsSample(started_s=2.5, worker_held_ends=1, reaper_held_ends=1),
                    expected=3,
                    samples=4,
                    failed_scrapes=0,
                ),
            },
        ),
        ('outage_none', {'actual_outage_s': None}),
        ('outage_too_short', {'actual_outage_s': 10.0}),
        ('outage_past_tolerance', {'actual_outage_s': 61.0}),
        ('terminal_epochs_unproven', {'terminal_epochs_proven': False}),
        (
            'sync_burst_toxic_unverified',
            {'sync_burst': replace(_clean_sync_burst(), repl_latency_toxic_verified=False)},
        ),
        (
            'sync_burst_ack_too_fast',
            {'sync_burst': replace(_clean_sync_burst(), plain_send_ack_wait_s=0.2)},
        ),
        (
            'sync_burst_plain_outside_d_of_kill',
            {'sync_burst': replace(_clean_sync_burst(), plain_send_before_kill_s=2.5)},
        ),
        (
            'sync_burst_keyed_outside_d_of_kill',
            {'sync_burst': replace(_clean_sync_burst(), keyed_send_before_kill_s=2.51)},
        ),
        (
            'sync_burst_task_end_outside_d_of_kill',
            {'sync_burst': replace(_clean_sync_burst(), task_end_before_kill_s=3.0)},
        ),
        (
            'sync_burst_wf_outside_d_of_kill',
            {'sync_burst': replace(_clean_sync_burst(), wf_advance_before_kill_s=3.0)},
        ),
        (
            'sync_burst_probe_not_fenced_or_promoted',
            {'sync_burst': replace(_clean_sync_burst(), all_sync_kills_fenced_and_promoted=False)},
        ),
        (
            'sync_burst_commit_after_kill',
            {'sync_burst': replace(_clean_sync_burst(), plain_send_before_kill_s=-0.1)},
        ),
        (
            'sync_burst_pre_kill_not_sync',
            {'sync_burst': replace(_clean_sync_burst(), pre_kill_sync_ready=False)},
        ),
        (
            'sync_burst_pre_kill_not_flushed',
            {'sync_burst': replace(_clean_sync_burst(), pre_kill_standby_flushed_to_primary=False)},
        ),
        (
            'async_control_error',
            {'async_control': replace(_clean_async_control(), control_error='boom')},
        ),
        (
            'async_control_ack_slow',
            {'async_control': replace(_clean_async_control(), keyed_send_ack_wait_s=2.0)},
        ),
        (
            'async_control_did_not_lose_commit',
            {'async_control': replace(_clean_async_control(), lost_wf_advance=False)},
        ),
    ],
)
def test_decide_l24_no_loss_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
) -> None:
    # Pair every INCONCLUSIVE defect with a RED product defect to prove strict INCONCLUSIVE precedence.
    obs = replace(_clean_l24_obs(), pre_completed_task_preserved=False, **overrides)
    out = decide_l24_no_loss_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('burst_plain_lost', {'sync_burst': replace(_clean_sync_burst(), plain_send_survived=False)}),
        ('burst_keyed_lost', {'sync_burst': replace(_clean_sync_burst(), keyed_send_survived=False)}),
        ('burst_task_end_lost', {'sync_burst': replace(_clean_sync_burst(), task_end_survived=False)}),
        ('burst_wf_advance_lost', {'sync_burst': replace(_clean_sync_burst(), wf_advance_survived=False)}),
        ('pre_completed_task_lost', {'pre_completed_task_preserved': False}),
        ('pre_keyed_send_lost', {'pre_keyed_send_preserved': False}),
        ('pre_completed_workflow_lost', {'pre_completed_workflow_preserved': False}),
        ('held_tasks_incomplete', {'held_tasks_completed_count': 1}),
        ('held_tasks_wrong_result', {'held_tasks_exact_result_count': 1}),
        ('held_tasks_multi_attempt', {'held_tasks_single_attempt_count': 1}),
        ('held_tasks_not_worker_recorded', {'held_tasks_worker_recorded_count': 1}),
        ('held_tasks_before_restore', {'held_tasks_completed_before_restore_count': 1}),
        ('inflight_wf_incomplete', {'inflight_wf_completed': False}),
        ('inflight_wf_missing_node', {'inflight_wf_completed_nodes': 3}),
        ('inflight_wf_dup_node', {'inflight_wf_duplicate_node_runs': 1}),
        ('inflight_wf_wrong_join', {'inflight_wf_join_output_exact': False}),
        ('worker_died', {'worker_stayed_running': False}),
        ('worker_restarted', {'worker_restart_count': 1}),
        ('reaper_died', {'reaper_stayed_running': False}),
        ('reaper_restarted', {'reaper_restart_count': 1}),
    ],
)
def test_decide_l24_no_loss_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l24_no_loss_verdict(replace(_clean_l24_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof


def test_decide_l24_regain_and_owner_gone_fast_and_red_paths() -> None:
    clean = _clean_l24_obs()

    # Fast profile (T=8s <= O=17s): healthy L24-no-loss stays GREEN; L24-regain & L24-owner-gone are INCONCLUSIVE.
    fast_clean = replace(
        clean,
        regain_overhead_s=17.0,
        outage_tolerance_s=8.0,
        outage_lower_bound_s=5.75,
        outage_upper_bound_s=8.0,
        regain_bound_s=25.0,
        tolerance_separable=False,
        actual_outage_s=6.05,
        reaper_min_probe_window_s=6.0,
        reaper_probe_window_s=3.5,
        reaper_unheld_owners_calls_delta=1,
        liveness_regain_elapsed_s=7.2,
    )
    assert decide_l24_no_loss_verdict(fast_clean).verdict is Verdict.GREEN
    regain_fast = decide_l24_regain_verdict(fast_clean)
    assert regain_fast.verdict is Verdict.INCONCLUSIVE
    assert regain_fast.reason == Tier2VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value
    og_fast = decide_l24_owner_gone_verdict(fast_clean)
    assert og_fast.verdict is Verdict.INCONCLUSIVE
    assert og_fast.reason == Tier2VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value

    # Product defect on fast still gives RED (not hidden by profile INCONCLUSIVE).
    assert decide_l24_regain_verdict(replace(fast_clean, worker_stayed_running=False)).verdict is Verdict.RED
    assert decide_l24_owner_gone_verdict(replace(fast_clean, held_tasks_owner_gone_count=1)).verdict is Verdict.RED

    # Default-bounds outage <= O + 5s -> INCONCLUSIVE on regain & owner-gone.
    not_sep = replace(clean, actual_outage_s=40.0)
    assert decide_l24_regain_verdict(not_sep).verdict is Verdict.INCONCLUSIVE
    assert decide_l24_owner_gone_verdict(not_sep).verdict is Verdict.INCONCLUSIVE

    # Broken primary fence -> INCONCLUSIVE (not RED) on regain & owner-gone.
    assert decide_l24_regain_verdict(replace(clean, primary_remained_fenced=False)).verdict is Verdict.INCONCLUSIVE
    assert decide_l24_owner_gone_verdict(replace(clean, primary_remained_fenced=False)).verdict is Verdict.INCONCLUSIVE

    # L24-regain RED paths.
    for overrides in (
        {'worker_stayed_running': False},
        {'worker_restart_count': 1},
        {'reaper_stayed_running': False},
        {'reaper_restart_count': 1},
        {'worker_regained_new_generation': False},
        {'reaper_regained_new_generation': False},
        {'liveness_regain_elapsed_s': None},
        {'liveness_regain_elapsed_s': 96.0},
        {'followup_healthcheck_ok': False},
    ):
        res = decide_l24_regain_verdict(replace(clean, **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.fault_proof

    # L24-owner-gone reaper unheld-owners probe gates -> INCONCLUSIVE strictly before RED.
    for overrides in (
        {'reaper_unheld_owners_stats_error': 'OperationalError'},
        {'reaper_unheld_owners_track_enabled': False},
        {'reaper_unheld_owners_baseline_zero': False},
        {'reaper_unheld_owners_baseline_clients_zero': False},
        {'reaper_probe_window_s': None},
        {'reaper_unheld_owners_calls_delta': 0},
        {'reaper_unheld_owners_calls_delta': 1},
    ):
        res = decide_l24_owner_gone_verdict(
            replace(clean, held_tasks_owner_gone_count=1, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE, overrides

    # L24-owner-gone RED paths.
    for overrides in (
        {'held_tasks_owner_gone_count': 1},
        {'held_tasks_completed_count': 1},
        {'held_tasks_single_attempt_count': 1},
        {'held_tasks_worker_recorded_count': 1},
        {'worker_regained_new_generation': False},
        {'reaper_restart_count': 1},
    ):
        res = decide_l24_owner_gone_verdict(replace(clean, **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.fault_proof


# --------------------------------------------------------------------------- #
# L25 per-cell verdict tests (L25-no-loss, L25-past-bound)
# --------------------------------------------------------------------------- #


def test_l25_green_and_setup_failed_across_both_cells() -> None:
    clean = _clean_l25_obs()
    for fn in (decide_l25_no_loss_verdict, decide_l25_past_bound_verdict):
        res = fn(clean)
        assert res.verdict is Verdict.GREEN
        assert res.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
        assert res.fault_proof is not None and 'timeline=1->2' in res.fault_proof

        assert fn(replace(clean, setup_failed=True)).verdict is Verdict.SETUP_FAILED
        assert fn(replace(clean, post_fault_error='boom')).verdict is Verdict.INCONCLUSIVE


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('pre_sync_not_ready', {'pre_sync_primary_ready': False}),
        ('pre_standby_not_in_recovery', {'pre_standby_in_recovery': False}),
        ('pre_worker_lock_not_held', {'pre_worker_lock_held': False}),
        ('pre_reaper_lock_not_held', {'pre_reaper_lock_held': False}),
        ('pre_worker_gen_none', {'pre_worker_generation': None}),
        ('pre_reaper_gen_none', {'pre_reaper_generation': None}),
        ('pre_completed_task_not_ok', {'pre_completed_task_ok': False}),
        ('pre_keyed_send_not_ok', {'pre_keyed_send_ok': False}),
        ('pre_completed_wf_not_ok', {'pre_completed_workflow_ok': False}),
        ('held_tasks_not_started_before', {'held_tasks_started_before_fault': False}),
        ('returning_markers_mismatch', {'returning_markers_match_sent': False}),
        ('primary_not_killed', {'primary_killed_fenced': False}),
        ('primary_fence_broken', {'primary_remained_fenced': False}),
        ('standby_not_promoted', {'standby_promoted': False}),
        ('post_standby_in_recovery', {'post_standby_in_recovery': True}),
        ('pg_promoted_epoch_none', {'pg_promoted_epoch': None}),
        ('worker_proxies_not_disabled', {'worker_proxies_disabled_during_outage': False}),
        ('reaper_repoint_not_verified', {'reaper_proxies_repointed_verified': False}),
        ('worker_repoint_not_verified', {'worker_proxies_repointed_verified': False}),
        ('reaper_did_not_regain', {'reaper_repointed_and_regained_lock': False}),
        # Outage >= RB (95s) but < exit_upper_bound_s (97.75s) MUST be INCONCLUSIVE.
        ('outage_below_exit_upper_bound', {'actual_worker_outage_s': 96.0}),
        ('metrics_not_scraped', {'metrics_scraped_before_exit': False}),
        ('held_ends_mismatch', {'held_ends_before_exit': 1}),
        ('ended_bodies_mismatch', {'ended_bodies_count_before_exit': 1}),
        ('live_tasks_mismatch', {'live_tasks_at_fault': 3}),
        ('exit_time_none', {'time_to_worker_exit_s': None}),
        ('pg_worker_exit_epoch_none', {'pg_worker_exit_epoch': None}),
        ('terminal_epochs_unproven', {'terminal_epochs_proven': False}),
        ('ambiguous_exit_slice', {'recovered_in_ambiguous_exit_slice_count': 1}),
        ('lock_free_epoch_unparsed', {'owner_gone_lock_free_epochs_parsed_count': 1}),
    ],
)
def test_decide_l25_past_bound_inconclusive_before_red(
    case_name: str,
    overrides: dict[str, Any],
) -> None:
    obs = replace(_clean_l25_obs(), worker_exit_code=77, **overrides)
    out = decide_l25_past_bound_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('worker_did_not_exit', {'worker_exited_during_fault': False}),
        ('wrong_exit_code', {'worker_exit_code': 77}),
        ('worker_restarted', {'worker_restart_count': 1}),
        ('exit_too_early', {'time_to_worker_exit_s': 80.0}),
        ('exit_too_late', {'time_to_worker_exit_s': 105.0}),
        ('reaper_died', {'reaper_running_after': False}),
        ('reaper_restarted', {'reaper_restart_count': 1}),
        ('recovered_while_alive', {'peer_recovered_while_worker_alive': True}),
        ('recovered_before_exit', {'recovered_before_exit_count': 1}),
        ('never_recovered', {'never_recovered_count': 1}),
        ('recovered_count_short', {'recovered_count': 1}),
        ('worker_crashed_count_short', {'worker_crashed_count': 1}),
        ('single_attempt_short', {'single_attempt_tasks_count': 1}),
        ('recovery_recorded_short', {'recovery_recorded_tasks_count': 1}),
        ('beat_age_used', {'beat_age_evidence_count': 1}),
        ('owner_gone_short', {'owner_gone_evidence_count': 1}),
        ('lock_free_before_promotion', {'owner_gone_lock_free_after_promotion_count': 1}),
        ('eligible_before_exit', {'owner_gone_not_eligible_before_exit_count': 1}),
        ('terminal_before_lock_free_span', {'owner_gone_terminal_after_span_count': 1}),
        ('terminal_before_promotion_span', {'owner_gone_terminal_after_promotion_span_count': 1}),
        ('recovered_after_exit_short', {'recovered_after_exit_count': 1}),
    ],
)
def test_decide_l25_past_bound_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    out = decide_l25_past_bound_verdict(replace(_clean_l25_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.fault_proof


def test_decide_l25_no_loss_inconclusive_and_red_paths() -> None:
    clean = _clean_l25_obs()
    # Sync burst, async control, broken fence, short outage -> INCONCLUSIVE strictly before RED.
    for overrides in (
        {'primary_remained_fenced': False},
        {'actual_worker_outage_s': 96.0},
        {'sync_burst': replace(_clean_sync_burst(), repl_latency_toxic_verified=False)},
        {'sync_burst': replace(_clean_sync_burst(), plain_send_before_kill_s=2.5)},
        {'sync_burst': replace(_clean_sync_burst(), keyed_send_before_kill_s=2.6)},
        {'sync_burst': replace(_clean_sync_burst(), task_end_before_kill_s=3.0)},
        {'sync_burst': replace(_clean_sync_burst(), wf_advance_before_kill_s=2.5)},
        {'sync_burst': replace(_clean_sync_burst(), task_end_before_kill_s=None)},
        {'sync_burst': replace(_clean_sync_burst(), all_sync_kills_fenced_and_promoted=False)},
        {'async_control': replace(_clean_async_control(), lost_plain_send=False)},
    ):
        res = decide_l25_no_loss_verdict(
            replace(clean, pre_completed_task_preserved=False, **overrides),
        )
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
        assert res.fault_proof is None

    # Every single kind acked >= D before kill -> INCONCLUSIVE (never GREEN) on L24 & L25.
    for field_name in (
        'plain_send_before_kill_s',
        'keyed_send_before_kill_s',
        'task_end_before_kill_s',
        'wf_advance_before_kill_s',
    ):
        stale_burst = replace(_clean_sync_burst(), **{field_name: 2.5})
        l24_res = decide_l24_no_loss_verdict(replace(_clean_l24_obs(), sync_burst=stale_burst))
        l25_res = decide_l25_no_loss_verdict(replace(clean, sync_burst=stale_burst))
        assert l24_res.verdict is Verdict.INCONCLUSIVE and l24_res.reason == Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value
        assert l25_res.verdict is Verdict.INCONCLUSIVE and l25_res.reason == Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value

    # RED paths for L25-no-loss.
    for overrides in (
        {'sync_burst': replace(_clean_sync_burst(), plain_send_survived=False)},
        {'sync_burst': replace(_clean_sync_burst(), keyed_send_survived=False)},
        {'sync_burst': replace(_clean_sync_burst(), task_end_survived=False)},
        {'sync_burst': replace(_clean_sync_burst(), wf_advance_survived=False)},
        {'pre_completed_task_preserved': False},
        {'pre_keyed_send_preserved': False},
        {'pre_completed_workflow_preserved': False},
        {'never_recovered_count': 1},
        {'recovered_count': 1},
        {'single_attempt_tasks_count': 1},
    ):
        res = decide_l25_no_loss_verdict(replace(clean, **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.fault_proof


# --------------------------------------------------------------------------- #
# L24-deadline-below-rtt verdict tests (D > profile end-write deadline)
# --------------------------------------------------------------------------- #


def _clean_l24_deadline_below_rtt_obs() -> L24DeadlineBelowRttObservation:
    return L24DeadlineBelowRttObservation(
        setup_failed=False,
        post_fault_error=None,
        pre_sync_primary_ready=True,
        end_write_deadline_ms=1_000,
        repl_latency_ms=3_500,
        repl_latency_toxic_verified=True,
        syncrep_wait_observed=True,
        elapsed_syncrep_to_kill_s=2.15,
        metrics_scraped_pre_kill=True,
        finalize_retries_delta=1,
        held_ends_pre_kill=1,
        ack_before_kill=False,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted_new_timeline=True,
        pre_primary_timeline=1,
        post_standby_timeline=2,
        pre_repoint_completed=False,
        proxy_repoint_verified=True,
        worker_alive_zero_restarts=True,
        final_completed=True,
        final_result_exact=True,
        final_attempt_count=1,
        final_recorded_by_recovery=False,
        ack_after_promotion=True,
    )


def test_decide_l24_deadline_below_rtt_verdict_all_paths() -> None:
    clean = _clean_l24_deadline_below_rtt_obs()
    green = decide_l24_deadline_below_rtt_verdict(clean)
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'deadline=1000ms<repl_D=3500ms' in green.fault_proof

    # default-bounds shape also GREEN.
    green_def = decide_l24_deadline_below_rtt_verdict(
        replace(clean, end_write_deadline_ms=30_000, repl_latency_ms=32_500, elapsed_syncrep_to_kill_s=31.15),
    )
    assert green_def.verdict is Verdict.GREEN

    # SETUP_FAILED precedence.
    sf = decide_l24_deadline_below_rtt_verdict(replace(clean, setup_failed=True, ack_before_kill=True))
    assert sf.verdict is Verdict.SETUP_FAILED
    assert sf.reason == Tier2VerdictReason.SETUP_FAILED.value

    # Pre-failover and failover-mechanics INCONCLUSIVE gates (even paired with ack_before_kill=True).
    for overrides, expected_reason in (
        ({'post_fault_error': 'RuntimeError: broken pipe'}, Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value),
        (
            {'post_fault_error': 'RuntimeError: early failure', 'primary_killed_fenced': False},
            Tier2VerdictReason.POST_FAULT_HARNESS_ERROR.value,
        ),
        ({'pre_sync_primary_ready': False}, Tier2VerdictReason.SYNC_PRECONDITION_NOT_MET.value),
        ({'repl_latency_toxic_verified': False}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'repl_latency_ms': 1_000}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'syncrep_wait_observed': False}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'primary_killed_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value),
        ({'primary_remained_fenced': False}, Tier2VerdictReason.PRIMARY_FENCE_BROKEN.value),
        ({'standby_promoted_new_timeline': False}, Tier2VerdictReason.STANDBY_PROMOTION_NOT_PROVEN.value),
    ):
        res = decide_l24_deadline_below_rtt_verdict(replace(clean, ack_before_kill=True, **overrides))
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
        assert res.reason == expected_reason
        assert res.fault_proof is None

    # Primary durability defect: AttemptRecordCompleted emitted before primary SIGKILL while
    # promoted standby is missing the end -> RED even if buggy worker dropped held_ends to 0 and
    # even without finalize_retries_delta / elapsed check.
    acked_and_lost = decide_l24_deadline_below_rtt_verdict(
        replace(
            clean,
            ack_before_kill=True,
            pre_repoint_completed=False,
            held_ends_pre_kill=0,
            finalize_retries_delta=0,
            final_completed=False,
        ),
    )
    assert acked_and_lost.verdict is Verdict.RED
    assert acked_and_lost.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
    assert acked_and_lost.fault_proof is not None and 'ack_before_kill=True' in acked_and_lost.fault_proof

    # WAL already reached standby before SIGKILL -> INCONCLUSIVE (un-replicated kill not proven).
    for ack_flag in (False, True):
        arrived = decide_l24_deadline_below_rtt_verdict(
            replace(clean, ack_before_kill=ack_flag, pre_repoint_completed=True),
        )
        assert arrived.verdict is Verdict.INCONCLUSIVE
        assert arrived.reason == Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value

    # Post-kill fault-proof INCONCLUSIVE gates take strict precedence over post-promotion RED.
    for overrides, expected_reason in (
        ({'elapsed_syncrep_to_kill_s': None}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'elapsed_syncrep_to_kill_s': 0.0}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'elapsed_syncrep_to_kill_s': 3.5}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'metrics_scraped_pre_kill': False}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'finalize_retries_delta': 0}, Tier2VerdictReason.SYNC_BURST_NOT_PROVEN.value),
        ({'proxy_repoint_verified': False}, Tier2VerdictReason.PROXY_TRANSITION_NOT_PROVEN.value),
    ):
        res = decide_l24_deadline_below_rtt_verdict(replace(clean, final_completed=False, **overrides))
        assert res.verdict is Verdict.INCONCLUSIVE, overrides
        assert res.reason == expected_reason
        assert res.fault_proof is None

    # Post-promotion RED paths when fault held cleanly.
    for overrides in (
        {'held_ends_pre_kill': 0},
        {'worker_alive_zero_restarts': False},
        {'final_completed': False},
        {'final_result_exact': False},
        {'final_attempt_count': 0},
        {'final_attempt_count': 2},
        {'final_recorded_by_recovery': True},
        {'ack_after_promotion': False},
    ):
        res = decide_l24_deadline_below_rtt_verdict(replace(clean, **overrides))
        assert res.verdict is Verdict.RED, overrides
        assert res.reason == Tier2VerdictReason.PRODUCT_DEFECT.value
        assert res.fault_proof


# --------------------------------------------------------------------------- #
# Promotion (WAL-file timeline, no CHECKPOINT), timeouts, repoint read-back, hooks, teardown
# --------------------------------------------------------------------------- #


def test_promote_standby_reads_walfile_timeline_without_checkpoint_and_timeout_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import faults.tier2.harness.replication as repl_mod

    executed_sql: list[str] = []

    class _FakeCursor:
        def __init__(self, responses: list[tuple[object, ...]]) -> None:
            self._responses = list(responses)

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, sql: str, params: object = None) -> None:
            executed_sql.append(sql)

        def fetchone(self) -> tuple[object, ...]:
            return self._responses.pop(0)

    class _FakeConn:
        def __init__(self, responses: list[tuple[object, ...]]) -> None:
            self._responses = responses

        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self._responses)

    conn_responses: list[list[tuple[object, ...]]] = [
        [(True,)],  # pg_promote
        [(False,), ('000000020000000000000005',)],  # fetch_node_role_and_timeline
    ]
    monkeypatch.setattr(
        repl_mod.psycopg,
        'connect',
        lambda *_a, **_kw: _FakeConn(conn_responses.pop(0)),
    )

    promoted, timeline = repl_mod.promote_standby('postgresql://standby/test', wait_seconds=5, poll_s=0.01)
    assert promoted is True
    assert timeline == 2
    assert any('pg_promote' in sql for sql in executed_sql)
    assert any('pg_walfile_name(pg_current_wal_lsn())' in sql for sql in executed_sql)
    assert not any(sql.strip().upper() == 'CHECKPOINT' for sql in executed_sql)

    # Timeout path of promote_standby.
    monkeypatch.setattr(repl_mod.psycopg, 'connect', lambda *_a, **_kw: _FakeConn([(True,)]))
    monkeypatch.setattr(repl_mod, 'fetch_node_role_and_timeline', lambda _url: (True, 1))
    with pytest.raises(TimeoutError, match='Standby promotion did not leave recovery'):
        repl_mod.promote_standby('postgresql://standby/test', wait_seconds=0, poll_s=0.01)

    # Timeout path of wait_sync_standby_ready.
    not_ready = SyncReplicationSnapshot(
        in_recovery=False,
        timeline_id=1,
        fsync='on',
        synchronous_commit='on',
        synchronous_standby_names=REQUIRED_SYNC_STANDBY_NAMES,
        replicas=(),
        current_wal_flush_lsn='0/1000000',
    )
    monkeypatch.setattr(repl_mod, 'fetch_sync_replication_snapshot', lambda _url: not_ready)
    with pytest.raises(TimeoutError, match='did not reach streaming\\+sync'):
        repl_mod.wait_sync_standby_ready('postgresql://primary/test', timeout_s=0.02, poll_s=0.01)

    # has_sync_rep_waiter_matching queries pg_stat_activity for wait_event='SyncRep' + LIKE pattern.
    seen_queries: list[tuple[str, object]] = []

    class _PatternCursor:
        def __init__(self, row: tuple[object, ...] | None) -> None:
            self._row = row

        def __enter__(self) -> _PatternCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, sql: str, params: object = None) -> None:
            seen_queries.append((sql, params))

        def fetchone(self) -> tuple[object, ...] | None:
            return self._row

    class _PatternConn:
        def __init__(self, row: tuple[object, ...] | None) -> None:
            self._row = row

        def __enter__(self) -> _PatternConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def cursor(self) -> _PatternCursor:
            return _PatternCursor(self._row)

    rows_iter = iter([(1,), (0,)])
    monkeypatch.setattr(
        repl_mod.psycopg,
        'connect',
        lambda *_a, **_kw: _PatternConn(next(rows_iter)),
    )
    assert repl_mod.has_sync_rep_waiter_matching(
        'postgresql://primary/test',
        query_substring='horsies_complete_tasks_fused',
    ) is True
    assert repl_mod.has_sync_rep_waiter_matching(
        'postgresql://primary/test',
        query_substring='horsies_complete_tasks_fused',
    ) is False
    assert len(seen_queries) == 2
    assert "wait_event = 'SyncRep'" in seen_queries[0][0]
    assert seen_queries[0][1] == ('%horsies_complete_tasks_fused%',)


def test_repoint_readback_hook_inconclusive_harness_check_error_and_session_teardown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeDocker:
        def __init__(self, fail_stop: bool = False) -> None:
            self.stopped: list[str] = []
            self.restarted: list[str] = []
            self._fail_stop = fail_stop

        def ensure_stopped(self, svc: str) -> None:
            if self._fail_stop and svc == 'worker':
                raise RuntimeError('docker stop timeout')
            self.stopped.append(svc)

        def ensure_running_fresh(self, svc: str) -> None:
            self.restarted.append(svc)

        def inspect(self, svc: str) -> ContainerState:
            return ContainerState(
                container_id='c1', name=svc, hostname='h1', status='exited',
                running=False, paused=False, exit_code=0, pid=0, started_at='s', finished_at='f',
            )

        def diagnostic_logs(self, svc: str, tail: int = 100) -> str:
            return f'logs for {svc}'

    class _FakeToxiproxy:
        def __init__(self, mismatch_upstream: bool = False) -> None:
            self._mismatch = mismatch_upstream
            self.proxies: dict[str, dict[str, object]] = {}
            self.ready_checks = 0
            self.reset_calls = 0

        def wait_ready(self, *, timeout_s: float = 30.0) -> str:
            self.ready_checks += 1
            return '2.12.0'

        def reset_all(self) -> None:
            self.reset_calls += 1
            return None

        def repoint_proxy(self, name: str, *, listen: str, upstream: str, enabled: bool = True) -> dict[str, object]:
            stored_upstream = 'wrong:5432' if self._mismatch else upstream
            self.proxies[name] = {'name': name, 'listen': listen, 'upstream': stored_upstream, 'enabled': enabled}
            return self.proxies[name]

        def get_proxy(self, name: str) -> dict[str, object]:
            return self.proxies[name]

    reporter = BaselineReporter(
        out_dir=tmp_path,
        profile='fast',
        report_title=TIER2_REPORT_TITLE,
    )
    env = Tier2FaultEnv(
        docker=_FakeDocker(),  # type: ignore[arg-type]
        toxiproxy=_FakeToxiproxy(),  # type: ignore[arg-type]
        primary_direct_db_url='postgresql://p',
        standby_direct_db_url='postgresql://s',
        active_direct_db_url='postgresql://s',
        producer_proxy_db_url='postgresql://prod',
        timing=FAST_TIMING,
        reporter=reporter,
        shared_dir=tmp_path / 'shared',
        assert_all_green=False,
    )

    # repoint_proxies verifies read-back of upstream and enabled flags.
    assert env.repoint_proxies(('worker-pg', 'producer-pg'), upstream=STANDBY_UPSTREAM, enabled=True) is True
    env_bad = replace(env, toxiproxy=_FakeToxiproxy(mismatch_upstream=True))  # type: ignore[arg-type]
    assert env_bad.repoint_proxies(('worker-pg',), upstream=STANDBY_UPSTREAM, enabled=True) is False
    assert env_bad.repoint_all_to_primary() is False
    assert env.repoint_all_to_primary() is True
    assert env.toxiproxy.get_proxy('worker-pg')['upstream'] == PRIMARY_UPSTREAM

    # Post-injection unhandled exception records INCONCLUSIVE (never proof-less RED).
    env.mark_fault_injected('L24 sync failover')
    record_pytest_outcome(
        env,
        row_id='L24-no-loss',
        item_name='test_l24',
        when='call',
        failed=True,
        skipped=False,
        reason='KeyError: unexpected',
        duration_s=1.2,
    )
    assert (tmp_path / 'report.json').is_file()
    assert f'# {TIER2_REPORT_TITLE}' in (tmp_path / 'report.md').read_text(encoding='utf-8')
    import json

    payload = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    row_by_id = {r['row']: r for r in payload['rows']}
    assert row_by_id['L24-no-loss']['verdict'] == 'INCONCLUSIVE'
    assert row_by_id['L24-no-loss']['fault_proof'] is None

    # Pre-injection failure still records SETUP_FAILED.
    env.clear_fault_injected()
    record_pytest_outcome(
        env,
        row_id='L25-no-loss',
        item_name='test_l25',
        when='call',
        failed=True,
        skipped=False,
        reason='pre-fault error',
        duration_s=0.5,
    )
    payload2 = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    assert {r['row']: r['verdict'] for r in payload2['rows']}['L25-no-loss'] == 'SETUP_FAILED'

    # HarnessCheckError after injection becomes INCONCLUSIVE; before injection stays SETUP_FAILED.
    import faults.tier2.tests.conftest as conftest_mod

    async def _boom_inv(*_a: object, **_kw: object) -> Any:
        raise HarnessCheckError('db query failed')

    monkeypatch.setattr(conftest_mod, 'check_all_invariants', _boom_inv)
    rec_post = RowRecord(
        row='L24-regain', fault='f', invariant='i', clients='Python', precondition='p',
        verdict=Verdict.GREEN, calibrated=False, summary='ok', duration_s=1.0,
        invariants_ok=True, fault_proof='proof=True',
    )
    env.mark_fault_injected('L24')
    with pytest.raises(HarnessCheckError):
        asyncio.run(env.verify_and_record_many((rec_post,), log_prefix='L24'))
    assert rec_post.verdict is Verdict.INCONCLUSIVE

    rec_pre = RowRecord(
        row='L25-past-bound', fault='f', invariant='i', clients='Python', precondition='p',
        verdict=Verdict.INCONCLUSIVE, calibrated=False, summary='s', duration_s=1.0,
        invariants_ok=True,
    )
    env.clear_fault_injected()
    with pytest.raises(HarnessCheckError):
        asyncio.run(env.verify_and_record_many((rec_pre,), log_prefix='L25'))
    assert rec_pre.verdict is Verdict.SETUP_FAILED

    # Session teardown restarts toxiproxy fresh before repointing, flushes via reporter.flush(),
    # and reports operational errors cleanly.
    assert teardown_tier2_session(env) == []
    assert env.docker.restarted == ['toxiproxy']  # type: ignore[attr-defined]
    assert env.toxiproxy.ready_checks == 1  # type: ignore[attr-defined]
    env_err = replace(env, docker=_FakeDocker(fail_stop=True), teardown_errors=[])  # type: ignore[arg-type]
    errs = teardown_tier2_session(env_err)
    assert len(errs) == 1 and 'session stop worker' in errs[0]


def test_tier2_compose_workflow_manifest_and_readme_contracts() -> None:
    compose_path = REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml'
    compose_text = compose_path.read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE), (
        'faults/tier2/compose.yaml must declare zero host port bindings'
    )
    assert 'fsync=on' in compose_text
    assert 'synchronous_commit=on' in compose_text
    assert compose_text.count('- track_functions=pl') == 2
    assert 'ghcr.io/shopify/toxiproxy:2.12.0@sha256:' in compose_text
    assert 'docker.io/edoburu/pgbouncer:v1.24.1-p1@sha256:' in compose_text
    assert 'pg_isready -h 127.0.0.1 -p 5432' in compose_text

    primary_init_text = (REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'primary-init.sh').read_text(
        encoding='utf-8',
    )
    assert f"synchronous_standby_names = '{REQUIRED_SYNC_STANDBY_NAMES}'" in primary_init_text

    wf_path = REPO_ROOT / '.github' / 'workflows' / 'group-verify.yml'
    if wf_path.is_file():
        wf_text = wf_path.read_text(encoding='utf-8')
        assert 'fault_tier2_rows:' not in wf_text
        assert 'only_fault_tier2:' not in wf_text
        assert 'fault-plan:' in wf_text
        assert 'fault-collect-tier2' in wf_text
        assert 'if [ "${FAULT_TIER}" = "tier2" ]; then' in wf_text
        assert 'docker compose -f "${compose_file}" up -d pg-primary toxiproxy pg-standby' in wf_text
        assert 'group_verify.py fault-judge' in wf_text

    script_path = REPO_ROOT / '.github' / 'scripts' / 'group_verify.py'
    if script_path.is_file():
        import importlib.util
        import sys

        mod_name = '_group_verify_contract'
        spec = importlib.util.spec_from_file_location(mod_name, script_path)
        assert spec is not None and spec.loader is not None
        gv_mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = gv_mod
        try:
            spec.loader.exec_module(gv_mod)
            planned = gv_mod.plan_fault_rows(
                REPO_ROOT,
                'tier2',
                gv_mod.FaultProfileChoice.BOTH,
            )
            assert isinstance(planned, gv_mod.Ok), planned
            entries = [
                e
                for e in planned.value.entries
                if e.targets == ('faults/tier2/tests/test_l24_l25_sync_failover.py',)
            ]
            assert len(entries) == 2
            assert {e.profile for e in entries} == {
                gv_mod.FaultProfile.FAST,
                gv_mod.FaultProfile.DEFAULT_BOUNDS,
            }
            for entry in entries:
                assert entry.tier is gv_mod.FaultTier.TIER2
                assert set(entry.rows) == {
                    'L24-no-loss',
                    'L24-deadline-below-rtt',
                    'L24-regain',
                    'L24-owner-gone',
                    'L25-no-loss',
                    'L25-past-bound',
                }
                profile_limit = gv_mod.DefaultBoundsOnly(
                    frozenset({Tier2VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value}),
                )
                assert entry.row_judges == {
                    'L24-regain': gv_mod.RowJudgePolicy(profile_limit, gv_mod.AmberRefused()),
                    'L24-owner-gone': gv_mod.RowJudgePolicy(profile_limit, gv_mod.AmberRefused()),
                }
        finally:
            sys.modules.pop(mod_name, None)

    expected_ids = {
        'L24-no-loss',
        'L24-deadline-below-rtt',
        'L24-regain',
        'L24-owner-gone',
        'L25-no-loss',
        'L25-past-bound',
    }
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    tier2_entries = [e for e in loaded.value.entries if e.id in expected_ids]
    assert {e.id for e in tier2_entries} == expected_ids
    assert len(tier2_entries) == 6
    default_bounds_only = {'L24-regain', 'L24-owner-gone'}
    for entry in tier2_entries:
        assert entry.runner is RunnerKind.HARNESS_ROW
        expected_requires = (
            (Requirement.DOCKER_TIER2, Requirement.PROFILE_DEFAULT_BOUNDS)
            if entry.id in default_bounds_only
            else (Requirement.DOCKER_TIER2,)
        )
        assert entry.requires == expected_requires

    markers = _extract_fault_row_markers(REPO_ROOT)
    for row_id in expected_ids:
        assert row_id in markers

    conftest_text = (REPO_ROOT / 'faults' / 'tier2' / 'tests' / 'conftest.py').read_text(encoding='utf-8')
    assert 'reporter.flush()' in conftest_text
    assert 'write_reports' not in conftest_text

    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'fetch_sync_replication_snapshot' in readme_text
    assert 'fetch_node_role_and_timeline' in readme_text
    assert 'fetch_worker_liveness_rows' in readme_text
    assert 'has_sync_rep_waiter_matching' in readme_text
    assert 'L24-deadline-below-rtt' in readme_text
    assert 'read_sync_replication_snapshot' not in readme_text
    assert 'replacement worker resumes cleanly' not in readme_text
    assert 'fresh `reaper`' not in readme_text


def test_l24_default_bounds_rows_declare_the_profile_limit_reason_of_their_verdicts() -> None:
    import tomllib

    document = tomllib.loads((REPO_ROOT / 'faults' / 'manifest.toml').read_text(encoding='utf-8'))
    declared = {
        entry['id']: entry.get('fast_inconclusive_reasons')
        for entry in document['entry']
        if entry['id'] in ('L24-regain', 'L24-owner-gone')
    }
    profile_limit = Tier2VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value
    assert declared == {'L24-regain': [profile_limit], 'L24-owner-gone': [profile_limit]}
