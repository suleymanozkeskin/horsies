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

from perennial import (
    CallName,
    Completed,
    Err as PerennialErr,
    ReplyLost,
    LostReply,
    MaybeSent,
    NotSent,
    Ok as PerennialOk,
    ReasonSubject,
    RetryCondition,
    TransientCode,
    TransientError,
)

from faults.tier1.harness.public_api import (
    AttemptInfo,
    TaskDetail,
    TaskRow,
    WorkflowNodeRow,
    WorkflowRunDetail,
    WorkflowRunRow,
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
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.report import Verdict
from faults.tier2.harness.held_ends import (
    HeldEndsSample,
    HeldEndsScrapeFailed,
    scrape_held_ends_sample,
)
from faults.tier2.harness.verdicts import (
    L26_CANCEL_GRACE_S,
    L26_CANCELLED_WRITE_END_S,
    L26_FINALIZING_MARKER_BOUND_S,
    L26_FINALIZING_MARKER_END_S,
    L26_HELD_END_REPORT_SLACK_S,
    L26_HELD_TASK_COUNT,
    L26_PROBE_STATEMENT_BOUND_S,
    L26_TOTAL_HELD_ENDS,
    L26_WF_NODE_COUNT,
    L26FrozenPrimaryObservation,
    L26FrozenStmtOutcomeKind,
    L26HeldEndsBelowExpected,
    L26HeldEndsDuringPause,
    L26HeldEndsGatesNotWritten,
    L26HeldEndsHeldThroughPause,
    L26HeldEndsNotSampledAfterDue,
    Tier2VerdictReason,
    classify_l26_send_outcome,
    decide_l26_frozen_primary_verdict,
    derive_l26_frozen_primary_bounds,
    derive_l26_held_ends_due_s,
    describe_l26_held_ends_during_pause,
    summarize_l26_held_ends_during_pause,
)
from faults.tier2.tests.test_l26_frozen_old_primary import (
    InflightWorkflowOutcomeSummary,
    summarize_inflight_workflow_outcome,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
# Gates written 0.3 s after the pause: the due time is 22.3 s on both profiles.
GATES_WRITTEN_S = 0.3


def _sample(started_s: float, *, worker: int, reaper: int) -> HeldEndsSample:
    return HeldEndsSample(started_s=started_s, worker_held_ends=worker, reaper_held_ends=reaper)


def _clean_held_ends(profile: str) -> L26HeldEndsDuringPause:
    """The held ends of a clean run: on ``default-bounds`` the reaper container holds all three
    ends from the due time to the repoint (the claim split of CI run 46879883307); on ``fast``
    the repoint comes before the due time."""
    bounds = derive_l26_frozen_primary_bounds(load_profile_timing(profile))
    due_s = derive_l26_held_ends_due_s(bounds, gates_written_s=GATES_WRITTEN_S)
    # Before the due time the ends are still in their finalizing markers.
    samples = [_sample(2.0, worker=0, reaper=0)]
    if bounds.held_ends_reachable_below_tolerance:
        samples.append(_sample(due_s, worker=0, reaper=L26_TOTAL_HELD_ENDS))
        samples.append(
            _sample(bounds.held_ends_sample_before_s - 0.2, worker=0, reaper=L26_TOTAL_HELD_ENDS),
        )
    return summarize_l26_held_ends_during_pause(
        samples,
        failed_scrapes=0,
        due_s=due_s,
        expected=L26_TOTAL_HELD_ENDS,
    )


def _clean_l26_obs(*, profile: str = 'default-bounds') -> L26FrozenPrimaryObservation:
    timing = load_profile_timing(profile)
    bounds = derive_l26_frozen_primary_bounds(timing)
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
        held_ends_during_pause=_clean_held_ends(profile),
        held_ends_reachable_below_tolerance=bounds.held_ends_reachable_below_tolerance,
        actual_worker_outage_s=bounds.target_worker_outage_s + 0.05,
        target_worker_outage_s=bounds.target_worker_outage_s,
        outage_lower_bound_s=bounds.outage_lower_bound_s,
        outage_upper_bound_s=bounds.outage_upper_bound_s,
        regain_bound_s=bounds.regain_bound_s,
        stmt_min_elapsed_s=bounds.stmt_min_elapsed_s,
        stmt_max_elapsed_s=bounds.stmt_max_elapsed_s,
        frozen_stmt_elapsed_s=L26_PROBE_STATEMENT_BOUND_S + 0.05,
        frozen_stmt_timed_out=False,
        frozen_stmt_succeeded=False,
        frozen_stmt_failed_retryable=True,
        frozen_stmt_outcome_kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
        frozen_stmt_cause_class='CoreConnectionError',
        second_send_min_elapsed_s=bounds.second_send_min_elapsed_s,
        second_send_max_elapsed_s=bounds.second_send_max_elapsed_s,
        second_send_elapsed_s=bounds.probe_pool_timeout_s + 0.05,
        second_send_timed_out=False,
        second_send_succeeded=False,
        second_send_failed_retryable=True,
        second_send_outcome_kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
        second_send_cause_class='CoreConnectionError',
        second_send_new_connections=0,
        first_send_max_elapsed_s=bounds.first_send_max_elapsed_s,
        read_elapsed_s=L26_PROBE_STATEMENT_BOUND_S + 5.1,
        read_failed_retryable=True,
        read_outcome_kind=L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN,
        after_read_elapsed_s=bounds.probe_pool_timeout_s + 0.05,
        after_read_failed_retryable=True,
        after_read_new_connections=1,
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
    assert fast.stmt_min_elapsed_s == 29.75
    assert fast.stmt_max_elapsed_s == 42.0
    assert fast.second_send_min_elapsed_s == 0.75
    assert fast.second_send_max_elapsed_s == 4.5
    assert fast.target_worker_outage_s == 6.0
    assert fast.outage_lower_bound_s == 5.75
    assert fast.outage_upper_bound_s == 8.0
    assert fast.regain_bound_s == 25.0
    assert fast.held_ends_due_after_gates_s == 22.0
    assert fast.held_ends_sample_before_s == 6.0
    assert fast.held_ends_reachable_below_tolerance is False

    default = derive_l26_frozen_primary_bounds(load_profile_timing('default-bounds'))
    assert default.probe_pool_timeout_s == 5
    assert default.stmt_min_elapsed_s == 29.75
    assert default.stmt_max_elapsed_s == 42.0
    assert default.second_send_min_elapsed_s == 4.75
    assert default.second_send_max_elapsed_s == 8.5
    assert default.target_worker_outage_s == 47.5
    assert default.outage_lower_bound_s == 40.0
    assert default.outage_upper_bound_s == 60.0
    assert default.regain_bound_s == 95.0
    assert default.held_ends_due_after_gates_s == 22.0
    assert default.held_ends_sample_before_s == 47.5
    assert default.held_ends_reachable_below_tolerance is True


def test_l26_held_ends_due_follows_finalizing_marker_end() -> None:
    for profile in ('fast', 'default-bounds'):
        bounds = derive_l26_frozen_primary_bounds(load_profile_timing(profile))
        assert bounds.held_ends_due_after_gates_s == (
            L26_FINALIZING_MARKER_END_S + L26_HELD_END_REPORT_SLACK_S
        ), profile
        assert bounds.held_ends_sample_before_s == bounds.target_worker_outage_s, profile
        assert derive_l26_held_ends_due_s(bounds, gates_written_s=GATES_WRITTEN_S) == 22.3, profile


def test_summarize_l26_held_ends_held_through_pause_counts_worker_and_reaper() -> None:
    # The claim split of CI run 46879883307: the reaper container holds all three ends.
    first = _sample(22.3, worker=0, reaper=3)
    last = _sample(47.3, worker=1, reaper=2)
    out = summarize_l26_held_ends_during_pause(
        [_sample(2.0, worker=0, reaper=0), first, last],
        failed_scrapes=1,
        due_s=22.3,
        expected=L26_TOTAL_HELD_ENDS,
    )
    assert out == L26HeldEndsHeldThroughPause(
        first=first,
        last=last,
        samples_after_due=2,
        least_total=3,
        due_s=22.3,
    )


def test_summarize_l26_held_ends_below_expected_after_due() -> None:
    low = _sample(30.0, worker=0, reaper=2)
    out = summarize_l26_held_ends_during_pause(
        [_sample(22.3, worker=0, reaper=3), low, _sample(31.0, worker=0, reaper=1)],
        failed_scrapes=0,
        due_s=22.3,
        expected=L26_TOTAL_HELD_ENDS,
    )
    assert out == L26HeldEndsBelowExpected(sample=low, expected=L26_TOTAL_HELD_ENDS, due_s=22.3)


def test_summarize_l26_held_ends_not_sampled_after_due() -> None:
    # A sample that started before the due time does not count, even when it reads every end.
    out = summarize_l26_held_ends_during_pause(
        [_sample(5.0, worker=0, reaper=3), _sample(22.29, worker=0, reaper=3)],
        failed_scrapes=4,
        due_s=22.3,
        expected=L26_TOTAL_HELD_ENDS,
    )
    assert out == L26HeldEndsNotSampledAfterDue(due_s=22.3, samples_before_due=2, failed_scrapes=4)
    assert summarize_l26_held_ends_during_pause(
        [],
        failed_scrapes=0,
        due_s=22.3,
        expected=L26_TOTAL_HELD_ENDS,
    ) == L26HeldEndsNotSampledAfterDue(due_s=22.3, samples_before_due=0, failed_scrapes=0)


def test_describe_l26_held_ends_every_outcome() -> None:
    held = describe_l26_held_ends_during_pause(
        L26HeldEndsHeldThroughPause(
            first=_sample(22.3, worker=0, reaper=3),
            last=_sample(47.3, worker=0, reaper=3),
            samples_after_due=120,
            least_total=3,
            due_s=22.3,
        ),
    )
    assert held == (
        'held_through_pause(first=3(worker=0,reaper=3)@22.3s,last=3(worker=0,reaper=3)@47.3s,'
        'samples=120,least=3,due=22.3s)'
    )
    below = describe_l26_held_ends_during_pause(
        L26HeldEndsBelowExpected(sample=_sample(30.0, worker=0, reaper=2), expected=3, due_s=22.3),
    )
    assert below == 'below_expected(2(worker=0,reaper=2)@30s<3,due=22.3s)'
    not_sampled = describe_l26_held_ends_during_pause(
        L26HeldEndsNotSampledAfterDue(due_s=22.3, samples_before_due=7, failed_scrapes=2),
    )
    assert not_sampled == 'not_sampled_after_due(due=22.3s,before_due=7,failed=2)'
    assert describe_l26_held_ends_during_pause(L26HeldEndsGatesNotWritten()) == 'gates_not_written'


class _FakeMetricsClient(WorkerMetricsClient):
    """A metrics client whose ``/metrics`` read returns ``answer`` or raises it."""

    def __init__(self, answer: str | Exception) -> None:
        super().__init__('http://fake:9100', timeout_s=1.0)
        self._answer = answer

    def get_metrics_text(self) -> str:
        match self._answer:
            case str():
                return self._answer
            case Exception():
                raise self._answer


def _held_ends_text(count: int, *, worker_id: str) -> str:
    return (
        '# HELP perennial_finalize_held_ends The ends that the worker holds.\n'
        '# TYPE perennial_finalize_held_ends gauge\n'
        f'perennial_finalize_held_ends {count}\n'
        '# HELP perennial_worker_info Always 1.\n'
        '# TYPE perennial_worker_info gauge\n'
        f'perennial_worker_info{{version="0.8.2",profile="fault-worker",worker_id="{worker_id}"}} 1\n'
    )


def test_scrape_held_ends_sample_reads_worker_and_reaper() -> None:
    out = scrape_held_ends_sample(
        _FakeMetricsClient(_held_ends_text(0, worker_id='worker-1')),
        _FakeMetricsClient(_held_ends_text(3, worker_id='reaper-1')),
        started_s=30.0,
    )
    assert out == HeldEndsSample(started_s=30.0, worker_held_ends=0, reaper_held_ends=3)


def test_scrape_held_ends_sample_failed_read_is_no_partial_sum() -> None:
    reaper_down = scrape_held_ends_sample(
        _FakeMetricsClient(_held_ends_text(3, worker_id='worker-1')),
        _FakeMetricsClient(OSError('connection refused')),
        started_s=30.0,
    )
    assert reaper_down == HeldEndsScrapeFailed(endpoint='reaper', cause='OSError: connection refused')
    worker_non_200 = scrape_held_ends_sample(
        _FakeMetricsClient(RuntimeError('GET http://worker:9100/metrics returned HTTP 503')),
        _FakeMetricsClient(_held_ends_text(3, worker_id='reaper-1')),
        started_s=30.0,
    )
    assert isinstance(worker_non_200, HeldEndsScrapeFailed)
    assert worker_non_200.endpoint == 'worker'


def test_classify_l26_send_outcome_uses_typed_core_causes() -> None:
    subject = ReasonSubject(call=CallName.SEND, target=None)
    c_57014 = classify_l26_send_outcome(
        NotSent(
            TransientError(
                code=TransientCode.DATABASE_STATEMENT_TIMED_OUT,
                subject=subject,
                detail='canceling statement due to user request',
            ),
        ),
    )
    assert c_57014.kind is L26FrozenStmtOutcomeKind.REFUSED_AFTER_CANCEL
    assert c_57014.retryable is True
    assert c_57014.cause_class == 'TransientError'
    assert c_57014.cause_sqlstate == '57014'

    c_other_sql = classify_l26_send_outcome(
        NotSent(
            TransientError(
                code=TransientCode.DATABASE_LOCK_WAIT_TIMED_OUT,
                subject=subject,
                detail='lock timeout',
            ),
        ),
    )
    assert c_other_sql.kind is L26FrozenStmtOutcomeKind.OTHER_SERVER_ERROR
    assert c_other_sql.retryable is True

    c_conn = classify_l26_send_outcome(
        NotSent(
            TransientError(
                code=TransientCode.DATABASE_UNREACHABLE,
                subject=subject,
                detail='no reply within bound',
            ),
        ),
    )
    assert c_conn.kind is L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN
    assert c_conn.retryable is True

    c_lost = classify_l26_send_outcome(
        MaybeSent(
            LostReply(
                retry=RetryCondition.ONLY_AS_REPEAT,
                why=ReplyLost(),
                subject=subject,
                detail='lost reply',
            ),
            None,  # type: ignore[arg-type]
        ),
    )
    assert c_lost.kind is L26FrozenStmtOutcomeKind.OUTCOME_UNKNOWN
    assert c_lost.retryable is True

    c_other_send = classify_l26_send_outcome('not-an-outcome')
    assert c_other_send.kind is L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR


def test_decide_l26_green_fast_inconclusive_and_setup_failed() -> None:
    green = decide_l26_frozen_primary_verdict(_clean_l26_obs(profile='default-bounds'))
    assert green.verdict is Verdict.GREEN
    assert green.reason == Tier2VerdictReason.ALL_CHECKS_PASSED.value
    assert green.fault_proof is not None and 'primary_paused=True' in green.fault_proof
    assert 'second_send=' in green.fault_proof
    assert 'outcome=outcome_unknown' in green.fault_proof
    assert 'held_ends_in_pause=held_through_pause(' in green.fault_proof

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
        replace(_clean_l26_obs(profile='fast'), second_send_elapsed_s=6.2),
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
        (
            'held_ends_not_sampled_after_due',
            {'held_ends_during_pause': L26HeldEndsNotSampledAfterDue(due_s=22.3, samples_before_due=100, failed_scrapes=0)},
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN,
        ),
        (
            'held_ends_below_expected',
            {
                'held_ends_during_pause': L26HeldEndsBelowExpected(
                    sample=HeldEndsSample(started_s=30.0, worker_held_ends=0, reaper_held_ends=2),
                    expected=L26_TOTAL_HELD_ENDS,
                    due_s=22.3,
                ),
            },
            Tier2VerdictReason.HELD_ENDS_NOT_PROVEN,
        ),
        ('held_ends_gates_not_written', {'held_ends_during_pause': L26HeldEndsGatesNotWritten()}, Tier2VerdictReason.HELD_ENDS_NOT_PROVEN),
        ('outage_none', {'actual_worker_outage_s': None}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('outage_too_short', {'actual_worker_outage_s': 39.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('outage_at_tolerance_T', {'actual_worker_outage_s': 60.0}, Tier2VerdictReason.OUTAGE_WINDOW_NOT_IN_BOUNDS),
        ('probe1_succeeded_while_paused', {'frozen_stmt_succeeded': True, 'frozen_stmt_failed_retryable': False}, Tier2VerdictReason.FROZEN_SOCKET_PROBE_SUCCEEDED),
        ('probe2_succeeded_while_paused', {'second_send_succeeded': True, 'second_send_failed_retryable': False}, Tier2VerdictReason.FROZEN_SOCKET_PROBE_SUCCEEDED),
        ('probe1_failed_too_early', {'frozen_stmt_elapsed_s': 0.2}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ('probe1_elapsed_none', {'frozen_stmt_elapsed_s': None}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ('probe2_failed_too_early', {'second_send_elapsed_s': 0.2}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
        ('probe2_elapsed_none', {'second_send_elapsed_s': None}, Tier2VerdictReason.FROZEN_SOCKET_NOT_PROVEN),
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
        ('probe1_hung_past_safety', {'frozen_stmt_timed_out': True, 'frozen_stmt_elapsed_s': 27.0, 'frozen_stmt_failed_retryable': False, 'frozen_stmt_outcome_kind': None, 'second_send_elapsed_s': None}),
        ('probe1_non_retryable', {'frozen_stmt_failed_retryable': False}),
        ('probe1_wrong_outcome_kind', {'frozen_stmt_outcome_kind': L26FrozenStmtOutcomeKind.OTHER_SERVER_ERROR}),
        ('probe1_past_bound', {'frozen_stmt_elapsed_s': 42.5}),
        ('probe2_hung_past_safety', {'second_send_timed_out': True, 'second_send_elapsed_s': 27.0, 'second_send_failed_retryable': False, 'second_send_outcome_kind': None}),
        ('probe2_kept_dead_conn_past_threshold', {'second_send_elapsed_s': 10.2}),
        ('first_send_waited_for_a_cancel', {'frozen_stmt_elapsed_s': 40.0}),
        ('second_send_opened_a_connection', {'second_send_new_connections': 1}),
        ('read_hung', {'read_elapsed_s': 99.0, 'read_failed_retryable': False, 'read_outcome_kind': None, 'after_read_elapsed_s': None, 'after_read_new_connections': -1}),
        ('connection_of_the_read_stayed_in_the_pool', {'after_read_new_connections': 0}),
        ('probe2_non_retryable', {'second_send_failed_retryable': False}),
        ('probe2_wrong_outcome_kind', {'second_send_outcome_kind': L26FrozenStmtOutcomeKind.OTHER_SEND_ERROR}),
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
    assert entry.cell == 'P13/frozen-old-primary'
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
            assert dict(item.row_judges) == {
                'L26': gv_mod.RowJudgePolicy(
                    gv_mod.DefaultBoundsOnly(frozenset({'profile_cannot_prove_held_ends_below_tolerance'})),
                    gv_mod.AmberRefused(),
                ),
            }
    finally:
        sys.modules.pop(mod_name, None)


def _real_attempt(attempt: int) -> AttemptInfo:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    return AttemptInfo(
        attempt=attempt,
        worker_id='1',
        started_at=now,
        finished_at=now,
        error_code=None,
        outcome='COMPLETED',
        will_retry=False,
        worker_hostname='worker-1',
    )


def _real_workflow_detail(
    *,
    workflow_id: str = '11111111-1111-4111-8111-111111111111',
    run_status: str = 'COMPLETED',
    node_statuses: tuple[str, str] = ('COMPLETED', 'COMPLETED'),
) -> WorkflowRunDetail:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    nodes = tuple(
        WorkflowNodeRow(
            node_id=nid,
            node_status=status,
            node_index=idx,
            completed_at=now if status == 'COMPLETED' else None,
            run_id=f'00000000-0000-4000-8000-00000000000{idx}',
        )
        for idx, (nid, status) in enumerate(zip(('step_a', 'step_b'), node_statuses, strict=True))
    )
    return WorkflowRunDetail(
        run=WorkflowRunRow(
            workflow_id=workflow_id,
            status=run_status,
            workflow_name='fault_l26_wf_sample',
            workflow_version=1,
        ),
        nodes=nodes,
    )


def _real_node_task(run_id: str, *, attempt_count: int) -> TaskDetail:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    return TaskDetail(
        task_row=TaskRow(
            task_id=run_id,
            task_name='fault_l36_wf_step_shared_async',
            status='COMPLETED',
            enqueued_at=now,
            started_at=now,
            completed_at=now,
            failed_at=None,
            error_code=None,
            retry_count=0,
            worker_hostname='worker-1',
        ),
        attempts=tuple(_real_attempt(i) for i in range(1, attempt_count + 1)),
        ref=None,  # type: ignore[arg-type]
    )


def test_summarize_inflight_workflow_outcome_with_real_perennial_models() -> None:
    wf_detail = _real_workflow_detail()
    assert not hasattr(wf_detail, 'tasks')
    run_a = '00000000-0000-4000-8000-000000000000'
    run_b = '00000000-0000-4000-8000-000000000001'
    task_map: dict[str, TaskDetail | None] = {
        run_a: _real_node_task(run_a, attempt_count=1),
        run_b: _real_node_task(run_b, attempt_count=1),
    }
    seen_calls: list[str] = []

    async def _read_node_task(run_id: str) -> TaskDetail | None:
        seen_calls.append(run_id)
        return task_map[run_id]

    clean = asyncio.run(
        summarize_inflight_workflow_outcome(
            Completed(value='l26_wf_abc123:B'),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_task=_read_node_task,
        ),
    )
    assert clean == InflightWorkflowOutcomeSummary(
        completed=True,
        completed_nodes=L26_WF_NODE_COUNT,
        duplicate_node_runs=0,
        output_exact=True,
    )
    assert seen_calls == [run_a, run_b]

    # Wrong output, Err outcome, or non-Completed read must all report output_exact=False.
    wrong_val = asyncio.run(
        summarize_inflight_workflow_outcome(
            Completed(value='l26_wf_abc123:A'),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_task=_read_node_task,
        ),
    )
    assert wrong_val.output_exact is False

    failed_outcome = asyncio.run(
        summarize_inflight_workflow_outcome(
            PerennialErr('L26_FAIL'),  # type: ignore[arg-type]
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_task=_read_node_task,
        ),
    )
    assert failed_outcome.output_exact is False

    # Duplicate attempt count (>1) or missing node task increments duplicate_node_runs.
    task_map[run_b] = _real_node_task(run_b, attempt_count=2)
    dup = asyncio.run(
        summarize_inflight_workflow_outcome(
            Completed(value='l26_wf_abc123:B'),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_task=_read_node_task,
        ),
    )
    assert dup.duplicate_node_runs == 1

    task_map[run_a] = None
    missing_and_dup = asyncio.run(
        summarize_inflight_workflow_outcome(
            Completed(value='l26_wf_abc123:B'),
            wf_detail,
            expected_output='l26_wf_abc123:B',
            read_node_task=_read_node_task,
        ),
    )
    assert missing_and_dup.duplicate_node_runs == 2

    # Incomplete workflow and non-terminal node report completed=False and completed_nodes=1.
    partial_detail = _real_workflow_detail(
        run_status='RUNNING',
        node_statuses=('COMPLETED', 'RUNNING'),
    )
    task_map[run_a] = _real_node_task(run_a, attempt_count=1)
    task_map[run_b] = _real_node_task(run_b, attempt_count=0)
    partial = asyncio.run(
        summarize_inflight_workflow_outcome(
            Completed(value='l26_wf_abc123:B'),
            partial_detail,
            expected_output='l26_wf_abc123:B',
            read_node_task=_read_node_task,
        ),
    )
    assert partial.completed is False
    assert partial.completed_nodes == 1
    assert partial.duplicate_node_runs == 1


def test_l26_regain_is_timed_when_it_happens_and_not_after_the_frozen_statement() -> None:
    import asyncio
    import time

    from faults.tier2.tests.test_l26_frozen_old_primary import _probes_and_regain

    async def _run() -> tuple[str, str, float]:
        async def _frozen_probe() -> str:
            await asyncio.sleep(0.5)
            return 'probe ended'

        async def _regain() -> str:
            return 'locks held'

        return await _probes_and_regain(_frozen_probe(), _regain, since_mono=time.monotonic())

    probed, regained, elapsed_s = asyncio.run(_run())
    assert (probed, regained) == ('probe ended', 'locks held')
    assert elapsed_s < 0.4, elapsed_s
