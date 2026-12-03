"""Unit tests for the verdict rubric, pure row decisions, hooks, invariants, and black-box guards."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from horsies import Err
from horsies.monitoring import (
    MonitoringQueryDatabaseOperationFailed,
    ScheduleStateInfo,
)

from faults.tier1.harness import invariants as inv_mod
from faults.tier1.harness.db import PostgresProbeResult
from faults.tier1.harness.docker_ctl import ChildProcState
from faults.tier1.harness.invariants import (
    CLEAN_STOP_EXIT_CODES,
    DOCUMENTED_WORKER_EXIT_CODES,
    FAIL_CLOSED_EXIT_CODES,
    SIGKILL_EXIT_CODE,
    ExitExpectation,
    HarnessCheckError,
    InvariantReport,
    WorkerExitObservation,
    check_worker_exits,
    evaluate_inv1_task_counts,
    INV4_GRAPH_RUN_FILTER,
    evaluate_inv4_workflows,
    evaluate_inv6_keyed_and_schedules,
)
from faults.tier1.harness.report import (
    DOC_LIMIT_REF_RE,
    BaselineReporter,
    RowRecord,
    Verdict,
    markdown_heading_anchors,
    slugify_markdown_heading,
    validate_row_record,
)
from faults.tier1.harness.verdicts import (
    Attempt1EndRecord,
    Attempt1RecordFields,
    OomKillCounterNotReadAfterStop,
    OomKillCounterRead,
    attempt1_record_fields,
    classify_attempt1_end_record,
    L2_DOC_LIMIT_REF,
    L4_FAIL_CLOSED_DOC_REF,
    L5_DOC_LIMIT_REF,
    L44_DOC_LIMIT_REF,
    L45_DOC_LIMIT_REF,
    L36_MIN_BATCH_COALESCED_ROWS,
    L36_MIN_TASK_OVERLAP_FRACTION,
    L36_MIN_WORKFLOW_OVERLAP_FRACTION,
    L1FaultMode,
    L1Observation,
    L1SubcaseObservation,
    L2Observation,
    L3Observation,
    L4Observation,
    L5LeasePhase,
    L5Observation,
    L5SubcaseObservation,
    L7FaultMechanism,
    L7Observation,
    L7SubcaseObservation,
    L7VerdictReason,
    L9Observation,
    L10Observation,
    L16Observation,
    L16VerdictReason,
    L17Observation,
    L36Observation,
    L36TaskBurstObservation,
    L36WorkflowBurstObservation,
    L38Observation,
    L38VerdictReason,
    L39BObservation,
    L39Observation,
    TaskExecutionKind,
    decide_l01_verdict,
    decide_l02_verdict,
    decide_l03_verdict,
    decide_l04_verdict,
    decide_l05_verdict,
    decide_l07_verdict,
    decide_l09_verdict,
    decide_l10_verdict,
    decide_l16_verdict,
    decide_l17_verdict,
    decide_l36_verdict,
    decide_l38_verdict,
    decide_l39_verdict,
    decide_l39b_verdict,
    execution_mode_matches_marker,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
TIER1_DIR = REPO_ROOT / 'faults' / 'tier1'
TESTS_DIR = TIER1_DIR / 'tests'
HARNESS_DIR = TIER1_DIR / 'harness'


def _make_record(
    verdict: Verdict,
    *,
    fault_proof: str | None = 'external_observable=True',
    doc_limit_ref: str | None = None,
) -> RowRecord:
    return RowRecord(
        row='L1',
        fault='test fault',
        invariant='test invariant',
        clients='Python',
        precondition='none',
        verdict=verdict,
        calibrated=False,
        summary='summary',
        duration_s=1.0,
        invariants_ok=True,
        fault_proof=fault_proof,
        doc_limit_ref=doc_limit_ref,
    )


# --------------------------------------------------------------------------- #
# Rubric, fault-proof gate, and real AMBER doc-ref line verification
# --------------------------------------------------------------------------- #


def test_verdict_enum_has_all_six_closed_states() -> None:
    assert {v.value for v in Verdict} == {
        'GREEN',
        'AMBER',
        'RED',
        'INCONCLUSIVE',
        'SETUP_FAILED',
        'NOT_EXERCISED',
    }


def test_validate_row_record_enforces_fault_proof_and_amber_citation() -> None:
    for proof_verdict in (Verdict.GREEN, Verdict.RED):
        with pytest.raises(ValueError, match='fault_proof'):
            validate_row_record(_make_record(proof_verdict, fault_proof=None))
        with pytest.raises(ValueError, match='fault_proof'):
            validate_row_record(_make_record(proof_verdict, fault_proof='   '))
        validate_row_record(_make_record(proof_verdict, fault_proof='proxy_disabled=True'))

    # AMBER requires BOTH fault_proof and path#heading-anchor doc_limit_ref.
    with pytest.raises(ValueError, match='fault_proof'):
        validate_row_record(_make_record(Verdict.AMBER, fault_proof=None, doc_limit_ref=L5_DOC_LIMIT_REF))
    with pytest.raises(ValueError, match='doc_limit_ref'):
        validate_row_record(_make_record(Verdict.AMBER, doc_limit_ref=None))
    with pytest.raises(ValueError, match='doc_limit_ref'):
        validate_row_record(_make_record(Verdict.AMBER, doc_limit_ref='no-anchor.md'))
    with pytest.raises(ValueError, match='doc_limit_ref'):
        validate_row_record(
            _make_record(
                Verdict.AMBER,
                doc_limit_ref='website/src/content/docs/workers/heartbeats-recovery.md:235',
            ),
        )
    validate_row_record(_make_record(Verdict.AMBER, doc_limit_ref=L2_DOC_LIMIT_REF))

    # INCONCLUSIVE / SETUP_FAILED / NOT_EXERCISED need no fault_proof.
    for no_proof_verdict in (Verdict.INCONCLUSIVE, Verdict.SETUP_FAILED, Verdict.NOT_EXERCISED):
        validate_row_record(_make_record(no_proof_verdict, fault_proof=None))


def test_markdown_heading_anchors_slugifies_and_skips_code_fences() -> None:
    assert slugify_markdown_heading('Rule: Thresholds Hold the Heartbeats') == (
        'rule-thresholds-hold-the-heartbeats'
    )
    assert slugify_markdown_heading('Stale CLAIMED → PENDING') == 'stale-claimed--pending'
    sample = (
        '## Real Section\n'
        'Body text.\n'
        '```text\n'
        '# Comment Inside Fence\n'
        '```\n'
        '### Empty Section\n'
        '### Next Section\n'
        'More text.\n'
    )
    anchors = markdown_heading_anchors(sample)
    assert anchors == {
        'real-section': True,
        'empty-section': False,
        'next-section': True,
    }


def test_amber_doc_limit_refs_resolve_to_real_doc_headings() -> None:
    from faults.tier1.harness import verdicts as verdicts_mod

    refs = {
        L2_DOC_LIMIT_REF,
        L4_FAIL_CLOSED_DOC_REF,
        L5_DOC_LIMIT_REF,
        L44_DOC_LIMIT_REF,
        L45_DOC_LIMIT_REF,
    }
    for attr_name in dir(verdicts_mod):
        if attr_name.endswith('_DOC_LIMIT_REF') or attr_name.endswith('_DOC_REF'):
            val = getattr(verdicts_mod, attr_name)
            if isinstance(val, str):
                refs.add(val)

    for py_path in [*sorted(TESTS_DIR.glob('test_*.py')), HARNESS_DIR / 'verdicts.py']:
        text = py_path.read_text(encoding='utf-8')
        # Forbid brittle line-number doc_limit_ref strings anywhere in tests or verdicts.
        line_refs = re.findall(r"'(website/src/content/docs/[^']+:\d+(?:-\d+)?)'", text)
        assert not line_refs, (
            f'{py_path.relative_to(REPO_ROOT)} must cite doc headings (path#anchor), '
            f'not line numbers: {line_refs}'
        )
        for match in re.finditer(r"'(website/src/content/docs/[^'#]+#[^']+)'", text):
            refs.add(match.group(1))

    assert len(refs) >= 5
    for ref in sorted(refs):
        m = DOC_LIMIT_REF_RE.fullmatch(ref)
        assert m is not None, f'Malformed doc_limit_ref (expected path#anchor): {ref!r}'
        doc_path = REPO_ROOT / m.group('path')
        assert doc_path.is_file(), f'doc_limit_ref file does not exist: {doc_path}'
        anchors = markdown_heading_anchors(doc_path.read_text(encoding='utf-8'))
        anchor = m.group('anchor')
        assert anchor in anchors, (
            f'doc_limit_ref {ref!r} anchor #{anchor} not found in {doc_path.name}; '
            f'available anchors: {sorted(anchors)}'
        )
        assert anchors[anchor], f'doc_limit_ref {ref!r} points to an empty section'


def test_reporter_serializes_not_exercised_and_fault_proof(tmp_path: Path) -> None:
    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    reporter.record(
        _make_record(
            Verdict.NOT_EXERCISED,
            fault_proof=None,
        ),
    )
    reporter.record(
        RowRecord(
            row='L2',
            fault='SIGKILL',
            invariant='fenced <= 1',
            clients='Python',
            precondition='fenced',
            verdict=Verdict.AMBER,
            calibrated=False,
            summary='recovered with documented limit',
            duration_s=5.0,
            invariants_ok=True,
            fault_proof='live_running_at_kill=True',
            doc_limit_ref=L2_DOC_LIMIT_REF,
        ),
    )
    payload = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    assert payload['rows'][0]['verdict'] == 'NOT_EXERCISED'
    assert payload['rows'][1]['verdict'] == 'AMBER'
    assert payload['rows'][1]['fault_proof'] == 'live_running_at_kill=True'
    assert payload['rows'][1]['doc_limit_ref'] == L2_DOC_LIMIT_REF
    assert 'liveness_bounds_note' in payload
    assert 'liveness_const_gap_note' not in payload


# --------------------------------------------------------------------------- #
# Pure per-row decide_verdict tests (every outcome per row)
# --------------------------------------------------------------------------- #


def test_execution_mode_matches_marker_all_modes() -> None:
    isolated_marker: dict[str, object] = {
        'has_running_loop': False,
        'thread_name': 'MainThread',
        'is_main_thread': True,
    }
    shared_async_marker: dict[str, object] = {
        'has_running_loop': True,
        'thread_name': 'MainThread',
        'is_main_thread': True,
    }
    shared_thread_marker: dict[str, object] = {
        'has_running_loop': False,
        'thread_name': 'horsies-seat-0',
        'is_main_thread': False,
    }

    assert execution_mode_matches_marker(TaskExecutionKind.ISOLATED, isolated_marker)
    assert not execution_mode_matches_marker(TaskExecutionKind.ISOLATED, shared_async_marker)
    assert not execution_mode_matches_marker(TaskExecutionKind.ISOLATED, shared_thread_marker)

    assert execution_mode_matches_marker(TaskExecutionKind.SHARED_ASYNC, shared_async_marker)
    assert not execution_mode_matches_marker(TaskExecutionKind.SHARED_ASYNC, isolated_marker)
    assert not execution_mode_matches_marker(TaskExecutionKind.SHARED_ASYNC, shared_thread_marker)

    assert execution_mode_matches_marker(TaskExecutionKind.SHARED_THREAD, shared_thread_marker)
    assert not execution_mode_matches_marker(TaskExecutionKind.SHARED_THREAD, isolated_marker)
    assert not execution_mode_matches_marker(TaskExecutionKind.SHARED_THREAD, shared_async_marker)

    # Missing or non-boolean / empty observables fail closed.
    assert not execution_mode_matches_marker(TaskExecutionKind.ISOLATED, {})
    assert not execution_mode_matches_marker(
        TaskExecutionKind.SHARED_THREAD,
        {'has_running_loop': False, 'thread_name': '', 'is_main_thread': False},
    )


def _l1_case(
    case_id: str,
    fault_mode: L1FaultMode,
    execution_mode: TaskExecutionKind,
    batch_size: int,
    outage_s: float,
    *,
    completed_count: int | None = None,
    status: str = 'COMPLETED',
    error_code: str | None = None,
) -> L1SubcaseObservation:
    eff_completed = batch_size if completed_count is None else completed_count
    return L1SubcaseObservation(
        case_id=case_id,
        fault_mode=fault_mode,
        execution_mode=execution_mode,
        batch_size=batch_size,
        outage_s=outage_s,
        outage_proven_initial=True,
        outage_proven_after_returning=True,
        outage_proven_before_restore=True,
        mode_proven=True,
        marker_ids_match_sent=True,
        effective_outage_after_last_return_s=outage_s,
        outage_tolerance_s=0.25,
        returning_spread_ms=25.0 if batch_size > 1 else 0.0,
        max_returning_spread_ms=1_000.0,
        terminal_epoch_proven=True,
        started_before_fault_proven=True,
        completed_during_outage=False,
        terminal_during_outage=False,
        completed_count=eff_completed,
        verified_results_count=eff_completed if status == 'COMPLETED' else 0,
        single_attempt_tasks_count=batch_size if status == 'COMPLETED' else 0,
        status=status,
        error_code=error_code,
    )


def test_decide_l01_verdict_all_outcomes() -> None:
    assert decide_l01_verdict(L1Observation(True, 150.0, ())).verdict is Verdict.NOT_EXERCISED

    refuse_ok = _l1_case('refuse_2s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 1, 2.0)
    bh_ok = _l1_case('blackhole_5s', L1FaultMode.BLACKHOLE, TaskExecutionKind.ISOLATED, 1, 5.0)
    pause_ok = _l1_case('pause_5s', L1FaultMode.PAUSE, TaskExecutionKind.ISOLATED, 1, 5.0)
    async_ok = _l1_case(
        'shared_async_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        1,
        2.0,
    )
    thread_ok = _l1_case(
        'shared_thread_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_THREAD,
        1,
        2.0,
    )
    batch_ok = _l1_case(
        'batch64_refuse_2s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        64,
        2.0,
    )
    bh_fail = replace(bh_ok, completed_count=0, status='FAILED', error_code='WORKER_CRASHED')
    pause_fail = replace(pause_ok, completed_count=0, status='FAILED', error_code='WORKER_CRASHED')
    refuse_5s_fail = _l1_case(
        'refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.ISOLATED,
        1,
        5.0,
        completed_count=0,
        status='FAILED',
        error_code='WORKER_CRASHED',
    )
    refuse_2s_fail = replace(refuse_ok, completed_count=0, status='FAILED', error_code='WORKER_CRASHED')
    batch_2s_partial = replace(batch_ok, completed_count=63, status='FAILED', error_code='WORKER_CRASHED')
    async_5s_fail = _l1_case(
        'shared_async_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_ASYNC,
        1,
        5.0,
        completed_count=0,
        status='FAILED',
        error_code='WORKER_CRASHED',
    )
    thread_5s_fail = _l1_case(
        'shared_thread_refuse_5s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.SHARED_THREAD,
        1,
        5.0,
        completed_count=0,
        status='FAILED',
        error_code='WORKER_CRASHED',
    )

    all_green = decide_l01_verdict(
        L1Observation(True, 150.0, (refuse_ok, bh_ok, pause_ok, async_ok, thread_ok, batch_ok)),
    )
    assert all_green.verdict is Verdict.GREEN
    assert all_green.fault_proof is not None
    assert 'postgres_paused=True' in all_green.fault_proof
    assert 'SHARED_ASYNCx64' in all_green.fault_proof
    assert 'SHARED_THREADx1' in all_green.fault_proof

    # Any failure in default-bounds -> RED across refuse, blackhole, pause, and shared modes.
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, bh_fail))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, pause_fail))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, refuse_5s_fail))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, async_5s_fail))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, thread_5s_fail))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, batch_2s_partial))).verdict is Verdict.RED

    # In fast (fail_closed_window=4.0s), ANY outage >= 4.0s (refuse, blackhole, pause) is confounded -> INCONCLUSIVE.
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, bh_fail))).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, pause_fail))).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, refuse_5s_fail))).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, async_5s_fail))).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, thread_5s_fail))).verdict is Verdict.INCONCLUSIVE

    # In fast, failures shorter than fail_closed_window (2.0s < 4.0s) are NOT confounded -> RED.
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_2s_fail,))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, batch_2s_partial))).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(
            False,
            4.0,
            (refuse_ok, replace(pause_fail, outage_s=2.0, effective_outage_after_last_return_s=2.0)),
        ),
    ).verdict is Verdict.RED

    # FAILED terminal row during outage (completed_during_outage=False) is RED, NOT missed-window INCONCLUSIVE.
    failed_during_outage = replace(refuse_5s_fail, terminal_during_outage=True, completed_during_outage=False)
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, failed_during_outage))).verdict is Verdict.RED
    batch_one_failed_during = replace(
        batch_2s_partial,
        terminal_during_outage=True,
        completed_during_outage=False,
    )
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, batch_one_failed_during))).verdict is Verdict.RED

    # Unproven outage (initial, after returning markers, or before restore) -> INCONCLUSIVE.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(pause_ok, outage_proven_initial=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(pause_ok, outage_proven_after_returning=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, outage_proven_after_returning=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(bh_ok, outage_proven_before_restore=False),)),
    ).verdict is Verdict.INCONCLUSIVE

    # Missing terminal epoch, missing pre-fault start proof, or non-timeout pause probe -> INCONCLUSIVE.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(pause_ok, terminal_epoch_proven=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, terminal_epoch_proven=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, started_before_fault_proven=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    for bad_probe in (
        PostgresProbeResult.ANSWERED,
        PostgresProbeResult.CONNECTION_REFUSED,
        PostgresProbeResult.PROBE_ERROR,
    ):
        assert decide_l01_verdict(
            L1Observation(True, 150.0, (replace(pause_ok, pause_probe_initial=bad_probe),)),
        ).verdict is Verdict.INCONCLUSIVE
        assert decide_l01_verdict(
            L1Observation(
                True,
                150.0,
                (replace(pause_ok, pause_probe_before_unpause=bad_probe),),
            ),
        ).verdict is Verdict.INCONCLUSIVE

    # Missing held-ends gauge proof -> INCONCLUSIVE.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, metrics_scraped=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, held_ends_max_during_outage=0),)),
    ).verdict is Verdict.INCONCLUSIVE

    # Missed outage window (COMPLETED during outage), short/stalled/over-tolerance outage,
    # bad batch spread, unverified mode, or mismatched marker IDs -> INCONCLUSIVE.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, completed_during_outage=True, terminal_during_outage=True),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, effective_outage_after_last_return_s=1.5),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, effective_outage_after_last_return_s=None),)),
    ).verdict is Verdict.INCONCLUSIVE
    # Runner stall past nominal upper bound (2.0 + 5.0 = 7.0) -> INCONCLUSIVE.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, effective_outage_after_last_return_s=8.5),)),
    ).verdict is Verdict.INCONCLUSIVE
    # Effective outage + declared margin (59.5 + 1.0) > declared tolerance (60.0) -> INCONCLUSIVE.
    refuse_30s_ok = _l1_case('refuse_30s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 1, 30.0)
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (refuse_30s_ok,), outage_tolerance_s=60.0),
    ).verdict is Verdict.GREEN
    assert decide_l01_verdict(
        L1Observation(
            True,
            150.0,
            (
                replace(
                    refuse_30s_ok,
                    outage_s=59.5,
                    effective_outage_after_last_return_s=59.5,
                ),
            ),
            outage_tolerance_s=60.0,
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(batch_ok, returning_spread_ms=1_500.0),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(async_ok, mode_proven=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(batch_ok, marker_ids_match_sent=False),)),
    ).verdict is Verdict.INCONCLUSIVE

    # REFUSE and BLACKHOLE source proofs -> INCONCLUSIVE if missing.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, pre_outage_backends_connected=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, refuse_backends_dropped_to_zero=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, refuse_backends_zero_before_restore=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(bh_ok, pre_outage_backends_connected=False),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(bh_ok, blackhole_backends_present_before_restore=False),)),
    ).verdict is Verdict.INCONCLUSIVE

    # Zero-restart, stored-result, per-task attempt, flush bound, and never-terminal proofs -> RED.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, worker_running_after=False, worker_exit_code=79),)),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, worker_restart_count=1),)),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, worker_running_after=False, worker_exit_code=137),)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, attempts_total=2),)),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(batch_ok, attempts_total=64, single_attempt_tasks_count=62),)),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, verified_results_count=0, result_mismatches_count=1),)),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, max_db_flush_after_restore_s=25.0),)),
    ).verdict is Verdict.RED
    nt_decision = decide_l01_verdict(
        L1Observation(
            True,
            150.0,
            (
                replace(
                    refuse_ok,
                    completed_count=0,
                    verified_results_count=0,
                    single_attempt_tasks_count=0,
                    never_terminal_count=1,
                    status='NEVER_TERMINAL(RUNNING)',
                    max_db_flush_after_restore_s=None,
                ),
            ),
            outage_tolerance_s=60.0,
        ),
    )
    assert nt_decision.verdict is Verdict.RED
    assert nt_decision.fault_proof is not None
    assert 'never_terminal=1' in nt_decision.fault_proof

    # Subcase isolation and cleanup errors: cleanup errors are reported beside the verdict,
    # never replacing GREEN or hiding RED.
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (replace(refuse_ok, setup_failed=True),)),
    ).verdict is Verdict.SETUP_FAILED
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (refuse_ok,), cleanup_failed=True),
    ).verdict is Verdict.GREEN
    assert decide_l01_verdict(
        L1Observation(True, 150.0, (refuse_2s_fail,), cleanup_failed=True),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(
            True,
            150.0,
            (refuse_2s_fail, replace(refuse_ok, outage_proven_before_restore=False)),
        ),
    ).verdict is Verdict.RED
    assert decide_l01_verdict(
        L1Observation(
            True,
            150.0,
            (refuse_2s_fail, replace(refuse_ok, setup_failed=True)),
        ),
    ).verdict is Verdict.RED
    # Fast outage_tolerance_s (8s) confounds 30s refuse even when fail_closed_window_s=25s.
    refuse_30s_fail = _l1_case(
        'refuse_30s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.ISOLATED,
        1,
        30.0,
        completed_count=0,
        status='FAILED',
        error_code='WORKER_CRASHED',
    )
    assert decide_l01_verdict(
        L1Observation(False, 25.0, (refuse_30s_fail,), outage_tolerance_s=8.0),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(
        L1Observation(False, 25.0, (refuse_5s_fail,), outage_tolerance_s=8.0),
    ).verdict is Verdict.RED


def test_decide_l02_verdict_all_outcomes() -> None:
    amber = decide_l02_verdict(
        L2Observation(True, True, 137, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 1),
    )
    assert amber.verdict is Verdict.AMBER and amber.doc_limit_ref == L2_DOC_LIMIT_REF
    # Fault proof checked BEFORE RED: missed pre-commit window, missing returning marker,
    # or non-SIGKILL exit code -> INCONCLUSIVE (never RED).
    assert decide_l02_verdict(
        L2Observation(False, True, 137, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l02_verdict(
        L2Observation(
            True,
            True,
            137,
            137,
            'COMPLETED',
            None,
            'FAILED',
            (1,),
            0,
            once_returning_seen=False,
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l02_verdict(
        L2Observation(True, True, 0, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.INCONCLUSIVE
    # Proven SIGKILL in finalize + wrong product outcome -> RED.
    assert decide_l02_verdict(
        L2Observation(True, True, 137, 137, 'COMPLETED', None, 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.RED
    assert decide_l02_verdict(
        L2Observation(True, True, 137, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 2),
    ).verdict is Verdict.RED


def test_decide_l03_verdict_all_outcomes() -> None:
    from faults.tier1.harness.verdicts import (
        L3StartReplyObservation,
        decide_l3_start_reply_verdict,
    )

    assert decide_l03_verdict(L3Observation(20, 20, True, False, 0, 0, None, 3.5, 0, 1)).verdict is Verdict.NOT_EXERCISED
    # Zero dropped backends -> INCONCLUSIVE even when unstarted_crashed > 0.
    assert decide_l03_verdict(L3Observation(20, 19, True, True, 1, 0, None, 3.5, 1, 0)).verdict is Verdict.INCONCLUSIVE
    assert decide_l03_verdict(L3Observation(20, 20, True, True, 0, 0, None, 3.5, 0, 1)).verdict is Verdict.NOT_EXERCISED
    assert decide_l03_verdict(L3Observation(20, 20, True, True, 1, 0, None, 3.5, 0, 1)).verdict is Verdict.INCONCLUSIVE
    assert decide_l03_verdict(L3Observation(20, 20, True, True, 1, 1, 4.0, 3.5, 0, 2)).verdict is Verdict.GREEN
    assert decide_l03_verdict(L3Observation(20, 19, True, True, 1, 0, None, 3.5, 1, 2)).verdict is Verdict.RED
    assert decide_l03_verdict(L3Observation(20, 20, False, True, 1, 1, 4.0, 3.5, 0, 2)).verdict is Verdict.RED

    # Lost-start-reply decider covers SETUP_FAILED, NOT_EXERCISED, INCONCLUSIVE, RED, and GREEN.
    base_start = L3StartReplyObservation(
        total_tasks=20,
        completed_tasks=20,
        worker_running=True,
        reset_toxic_proven=True,
        dropped_backend_count=2,
        metrics_scraped=True,
        unstarted_released_from_running_delta=2,
        unstarted_released_from_claimed_delta=1,
        multi_claim_completed_count=2,
        extra_claims_on_completed_tasks=2,
        single_attempt_completed_count=20,
        unstarted_crashed_count=0,
        double_body_run_count=0,
    )
    assert decide_l3_start_reply_verdict(replace(base_start, setup_failed=True)).verdict is Verdict.SETUP_FAILED
    assert decide_l3_start_reply_verdict(replace(base_start, total_tasks=0, completed_tasks=0)).verdict is Verdict.NOT_EXERCISED
    assert decide_l3_start_reply_verdict(replace(base_start, reset_toxic_proven=False)).verdict is Verdict.NOT_EXERCISED
    assert decide_l3_start_reply_verdict(
        replace(base_start, dropped_backend_count=0, completed_tasks=18, unstarted_crashed_count=2),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l3_start_reply_verdict(
        replace(base_start, metrics_scraped=False, unstarted_released_from_running_delta=0),
    ).verdict is Verdict.INCONCLUSIVE
    # Zero from="running" counter delta with no crashes/double runs stays NOT_EXERCISED.
    assert decide_l3_start_reply_verdict(
        replace(base_start, unstarted_released_from_running_delta=0, multi_claim_completed_count=0, extra_claims_on_completed_tasks=0),
    ).verdict is Verdict.NOT_EXERCISED
    # Unstarted crash is RED even if from="running" delta is 0 or metrics were not scraped.
    red_start = decide_l3_start_reply_verdict(
        replace(
            base_start,
            completed_tasks=18,
            unstarted_released_from_running_delta=0,
            unstarted_crashed_count=2,
        ),
    )
    assert red_start.verdict is Verdict.RED
    assert red_start.fault_proof is not None and 'unstarted_crashed=2' in red_start.fault_proof
    green_start = decide_l3_start_reply_verdict(base_start)
    assert green_start.verdict is Verdict.GREEN
    assert green_start.fault_proof is not None
    assert 'unstarted_released_running_delta=2' in green_start.fault_proof
    assert 'multi_claim_completed=2' in green_start.fault_proof
    # Same task released twice (delta=2, multi_claim=1 with claim_count=3 -> extra_claims=2) is GREEN.
    assert decide_l3_start_reply_verdict(
        replace(base_start, multi_claim_completed_count=1, extra_claims_on_completed_tasks=2),
    ).verdict is Verdict.GREEN
    # Missing multi-claim or extra_claims < running_delta -> RED.
    assert decide_l3_start_reply_verdict(
        replace(base_start, multi_claim_completed_count=0, extra_claims_on_completed_tasks=0),
    ).verdict is Verdict.RED
    assert decide_l3_start_reply_verdict(
        replace(base_start, multi_claim_completed_count=1, extra_claims_on_completed_tasks=1),
    ).verdict is Verdict.RED
    # Extra attempt charged -> RED.
    assert decide_l3_start_reply_verdict(
        replace(base_start, single_attempt_completed_count=19),
    ).verdict is Verdict.RED
    # Double body run -> RED.
    assert decide_l3_start_reply_verdict(
        replace(base_start, double_body_run_count=1),
    ).verdict is Verdict.RED
    # Worker died -> RED (even if final metrics scrape failed because the worker exited).
    assert decide_l3_start_reply_verdict(
        replace(base_start, worker_running=False),
    ).verdict is Verdict.RED
    assert decide_l3_start_reply_verdict(
        replace(
            base_start,
            worker_running=False,
            metrics_scraped=False,
            unstarted_released_from_running_delta=0,
        ),
    ).verdict is Verdict.RED
    # Incomplete tasks -> RED.
    assert decide_l3_start_reply_verdict(
        replace(base_start, completed_tasks=19),
    ).verdict is Verdict.RED


def test_parse_unstarted_released_metrics() -> None:
    from faults.tier1.harness.metrics import parse_unstarted_released

    sample = '\n'.join(
        [
            '# HELP horsies_finalize_unstarted_released_total Released unstarted attempts.',
            '# TYPE horsies_finalize_unstarted_released_total counter',
            'horsies_finalize_unstarted_released_total{from="claimed"} 3',
            'horsies_finalize_unstarted_released_total{from="running"} 2',
        ],
    )
    assert parse_unstarted_released(sample) == {'claimed': 3, 'running': 2}
    assert parse_unstarted_released('') == {'claimed': 0, 'running': 0}


def test_decide_l04_verdict_all_outcomes() -> None:
    assert decide_l04_verdict(
        L4Observation(False, 8, 8, 0, 0.0, 4.0, False, False, (), 0, 0),
    ).verdict is Verdict.NOT_EXERCISED
    assert decide_l04_verdict(
        L4Observation(True, 8, 8, 0, 1.5, 4.0, False, False, (), 1, 4),
    ).verdict is Verdict.GREEN
    amber = decide_l04_verdict(
        L4Observation(True, 8, 8, 0, 5.0, 4.0, True, False, (1,), 1, 4),
    )
    assert amber.verdict is Verdict.AMBER and amber.doc_limit_ref == L4_FAIL_CLOSED_DOC_REF
    # Exited during a brief restart below fail_closed_window -> RED (not AMBER)
    assert decide_l04_verdict(
        L4Observation(True, 8, 8, 0, 1.5, 4.0, True, False, (1,), 1, 4),
    ).verdict is Verdict.RED
    assert decide_l04_verdict(
        L4Observation(True, 8, 7, 1, 1.5, 4.0, False, False, (), 1, 4),
    ).verdict is Verdict.RED


def test_decide_l05_verdict_all_outcomes() -> None:
    assert decide_l05_verdict(L5Observation(True, False, 1, ())).verdict is Verdict.NOT_EXERCISED

    iso_retry = L5SubcaseObservation(
        case_id='isolated_retryable',
        execution_mode=TaskExecutionKind.ISOLATED,
        retryable=True,
        mode_proven=True,
        child_running_while_stopped=True,
        attempt2_entry_seen=True,
        attempt2_distinct_host=True,
        attempt2_token_strictly_greater=True,
        status='COMPLETED',
        error_code=None,
        post_sigcont_status='COMPLETED',
        post_sigcont_attempts=(1, 2),
        attempts=(1, 2),
        committed_attempts=(2,),
        refused_attempts=(1,),
        unfenced_attempts=(2, 1),
        attempt1_finished_while_parent_stopped=True,
        attempt1_resumed_while_parent_stopped=True,
    )
    iso_default = L5SubcaseObservation(
        case_id='isolated_default_policy',
        execution_mode=TaskExecutionKind.ISOLATED,
        retryable=False,
        mode_proven=True,
        child_running_while_stopped=True,
        attempt2_entry_seen=False,
        attempt2_distinct_host=False,
        attempt2_token_strictly_greater=False,
        status='FAILED',
        error_code='WORKER_CRASHED',
        post_sigcont_status='FAILED',
        post_sigcont_attempts=(1,),
        attempts=(1,),
        committed_attempts=(1,),
        refused_attempts=(),
        unfenced_attempts=(1,),
        attempt1_finished_while_parent_stopped=True,
        attempt1_resumed_while_parent_stopped=True,
    )
    shared_async = replace(
        iso_retry,
        case_id='shared_async',
        execution_mode=TaskExecutionKind.SHARED_ASYNC,
    )
    shared_thread = replace(
        iso_retry,
        case_id='shared_thread',
        execution_mode=TaskExecutionKind.SHARED_THREAD,
    )
    all_four = (iso_retry, iso_default, shared_async, shared_thread)

    # Parent not stopped, any child not running, unverified mode, or missing attempt-2 entry -> INCONCLUSIVE.
    assert decide_l05_verdict(L5Observation(False, False, 1, all_four)).verdict is Verdict.INCONCLUSIVE
    assert decide_l05_verdict(
        L5Observation(
            True,
            False,
            1,
            (iso_retry, iso_default, replace(shared_async, child_running_while_stopped=False), shared_thread),
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l05_verdict(
        L5Observation(
            True,
            False,
            1,
            (iso_retry, iso_default, replace(shared_async, mode_proven=False), shared_thread),
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l05_verdict(
        L5Observation(
            True,
            False,
            1,
            (iso_retry, iso_default, replace(shared_async, attempt2_entry_seen=False), shared_thread),
        ),
    ).verdict is Verdict.INCONCLUSIVE

    # All 4 modes/policies with zombie overlap -> AMBER citing L5_DOC_LIMIT_REF.
    amber = decide_l05_verdict(L5Observation(True, False, 1, all_four))
    assert amber.verdict is Verdict.AMBER and amber.doc_limit_ref == L5_DOC_LIMIT_REF
    assert amber.fault_proof is not None and 'SHARED_ASYNC' in amber.fault_proof and 'SHARED_THREAD' in amber.fault_proof

    # Zero overlap across all 4 subcases -> GREEN (hypothetical future child-lease behavior).
    clean_four = tuple(
        replace(
            s,
            unfenced_attempts=(2,) if s.retryable else (),
            committed_attempts=(2,) if s.retryable else (),
            refused_attempts=(),
            attempt1_finished_while_parent_stopped=False,
            attempt1_resumed_while_parent_stopped=False,
        )
        for s in all_four
    )
    assert decide_l05_verdict(L5Observation(True, True, None, clean_four)).verdict is Verdict.GREEN

    # Product failure (retryable never retried, so attempt2_entry_seen=False) -> RED, not INCONCLUSIVE.
    assert decide_l05_verdict(
        L5Observation(
            True,
            False,
            1,
            (
                iso_retry,
                iso_default,
                replace(
                    shared_async,
                    status='FAILED',
                    attempts=(1,),
                    post_sigcont_status='FAILED',
                    post_sigcont_attempts=(1,),
                    committed_attempts=(1,),
                    attempt2_entry_seen=False,
                ),
                shared_thread,
            ),
        ),
    ).verdict is Verdict.RED

    # Retryable attempt 2 ran on same host or with non-increasing fencing token -> RED.
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, iso_default, replace(shared_async, attempt2_distinct_host=False), shared_thread)),
    ).verdict is Verdict.RED
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, iso_default, shared_async, replace(shared_thread, attempt2_token_strictly_greater=False))),
    ).verdict is Verdict.RED

    # Default policy unexpectedly retried, mutated post-SIGCONT, or ran attempt 2 -> RED.
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, replace(iso_default, status='COMPLETED', attempts=(1, 2)), shared_async, shared_thread)),
    ).verdict is Verdict.RED
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, replace(iso_default, post_sigcont_status='COMPLETED'), shared_async, shared_thread)),
    ).verdict is Verdict.RED
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, replace(iso_default, attempt2_entry_seen=True), shared_async, shared_thread)),
    ).verdict is Verdict.RED

    # Retryable shared mode missed fenced refusal or double-committed -> RED.
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, iso_default, replace(shared_async, refused_attempts=()), shared_thread)),
    ).verdict is Verdict.RED
    assert decide_l05_verdict(
        L5Observation(True, False, 1, (iso_retry, iso_default, shared_async, replace(shared_thread, committed_attempts=(2, 1)))),
    ).verdict is Verdict.RED

    # Unexpected post-SIGCONT exit code -> RED.
    assert decide_l05_verdict(L5Observation(True, False, 139, all_four)).verdict is Verdict.RED


def test_decide_l07_verdict_all_outcomes() -> None:
    from faults.tier1.tests.test_l07_network_blackhole import _merge_child_state

    empty = decide_l07_verdict(L7Observation(()))
    assert empty.verdict is Verdict.NOT_EXERCISED
    assert empty.reason == L7VerdictReason.NO_SUBCASES.value

    # child_state_during_fault has no passing default (omitting it raises TypeError).
    with pytest.raises(TypeError, match='child_state_during_fault'):
        L7SubcaseObservation(  # type: ignore[call-arg]
            case_id='blackhole',
            mechanism=L7FaultMechanism.BLACKHOLE,
            fault_proven=True,
            liveness_path_reachable=True,
            worker_exited_during_fault=True,
            worker_exit_code=79,
            time_to_worker_exit_s=94.0,
            liveness_exit_upper_bound_s=125.0,
            child_process_gone_during_fault=True,
            attempt1_finished_normally=False,
            child_stopped_after_fault_s=93.5,
            child_kill_upper_bound_s=110.0,
            reaper_running_after_fault=True,
            recovered_status='COMPLETED',
            attempts=(1, 2),
            zero_overlap=True,
        )

    bh_default = L7SubcaseObservation(
        case_id='blackhole',
        mechanism=L7FaultMechanism.BLACKHOLE,
        fault_proven=True,
        liveness_path_reachable=True,
        worker_exited_during_fault=True,
        worker_exit_code=79,
        time_to_worker_exit_s=94.0,
        liveness_exit_upper_bound_s=125.0,
        child_process_gone_during_fault=True,
        attempt1_finished_normally=False,
        child_stopped_after_fault_s=93.5,
        child_kill_upper_bound_s=110.0,
        reaper_running_after_fault=True,
        recovered_status='COMPLETED',
        attempts=(1, 2),
        zero_overlap=True,
        child_state_during_fault=ChildProcState.GONE,
    )
    pause_default = replace(bh_default, case_id='frozen_server', mechanism=L7FaultMechanism.PAUSE)

    green = decide_l07_verdict(L7Observation((bh_default, pause_default)))
    assert green.verdict is Verdict.GREEN
    assert green.reason == L7VerdictReason.ALL_SUBCASES_PASSED.value
    assert green.fault_proof is not None
    assert 'blackhole_toxic_verified=True' in green.fault_proof
    assert 'postgres_paused=True' in green.fault_proof

    # Missing fault proof in either subcase -> INCONCLUSIVE (FAULT_NOT_PROVEN).
    not_proven = decide_l07_verdict(
        L7Observation((bh_default, replace(pause_default, fault_proven=False))),
    )
    assert not_proven.verdict is Verdict.INCONCLUSIVE
    assert not_proven.reason == L7VerdictReason.FAULT_NOT_PROVEN.value

    # NOT_SAMPLED -> INCONCLUSIVE (CHILD_NOT_SAMPLED) strictly before RED.
    not_sampled = decide_l07_verdict(
        L7Observation((
            bh_default,
            replace(
                pause_default,
                child_state_during_fault=ChildProcState.NOT_SAMPLED,
                reaper_running_after_fault=False,
            ),
        )),
    )
    assert not_sampled.verdict is Verdict.INCONCLUSIVE
    assert not_sampled.reason == L7VerdictReason.CHILD_NOT_SAMPLED.value

    # Fast profile (W - I = 24s <= RB = 25s) cannot isolate exit-79 -> INCONCLUSIVE with explicit reason.
    bh_fast = replace(
        bh_default,
        liveness_path_reachable=False,
        worker_exited_during_fault=False,
        worker_exit_code=1,
        time_to_worker_exit_s=None,
        child_stopped_after_fault_s=24.5,
        child_kill_upper_bound_s=40.0,
    )
    pause_fast = replace(
        bh_fast,
        case_id='frozen_server',
        mechanism=L7FaultMechanism.PAUSE,
        worker_exited_during_fault=True,
        worker_exit_code=79,
        time_to_worker_exit_s=23.0,
    )
    fast_res = decide_l07_verdict(L7Observation((bh_fast, pause_fast)))
    assert fast_res.verdict is Verdict.INCONCLUSIVE
    assert fast_res.reason == L7VerdictReason.PROFILE_DOES_NOT_ISOLATE_EXIT_79.value

    # Fast profile with PROBE_FAILED -> INCONCLUSIVE with CHILD_PROBE_FAILED (distinct from profile reason).
    fast_probe_failed = decide_l07_verdict(
        L7Observation((
            replace(bh_fast, child_state_during_fault=ChildProcState.PROBE_FAILED),
            pause_fast,
        )),
    )
    assert fast_probe_failed.verdict is Verdict.INCONCLUSIVE
    assert fast_probe_failed.reason == L7VerdictReason.CHILD_PROBE_FAILED.value

    # Unexpected exit code (137 SIGKILL, 143 SIGTERM, 0) -> INCONCLUSIVE strictly before RED.
    for unexpected_code in (137, 143, 0):
        unexp_default = decide_l07_verdict(
            L7Observation((
                bh_default,
                replace(
                    pause_default,
                    worker_exit_code=unexpected_code,
                    reaper_running_after_fault=False,
                ),
            )),
        )
        assert unexp_default.verdict is Verdict.INCONCLUSIVE
        assert unexp_default.reason == L7VerdictReason.UNEXPECTED_WORKER_EXIT_CODE.value
        unexp_fast = decide_l07_verdict(
            L7Observation((replace(bh_fast, worker_exit_code=unexpected_code), pause_fast)),
        )
        assert unexp_fast.verdict is Verdict.INCONCLUSIVE
        assert unexp_fast.reason == L7VerdictReason.UNEXPECTED_WORKER_EXIT_CODE.value

    # Stopped child (T/t -> STOPPED_OR_ZOMBIE) is NOT killed -> RED (PRODUCT_DEFECT).
    stopped_child = decide_l07_verdict(
        L7Observation((
            bh_default,
            replace(pause_default, child_state_during_fault=ChildProcState.STOPPED_OR_ZOMBIE),
        )),
    )
    assert stopped_child.verdict is Verdict.RED
    assert stopped_child.reason == L7VerdictReason.PRODUCT_DEFECT.value

    # Default-bounds exit 1 (fail-closed but wrong path) or never exited (None) -> RED.
    assert decide_l07_verdict(
        L7Observation((replace(bh_default, worker_exit_code=1), pause_default)),
    ).verdict is Verdict.RED
    assert decide_l07_verdict(
        L7Observation((
            replace(bh_default, worker_exited_during_fault=False, worker_exit_code=None),
            pause_default,
        )),
    ).verdict is Verdict.RED

    # Idle reaper died during postgres pause -> RED.
    assert decide_l07_verdict(
        L7Observation((bh_default, replace(pause_default, reaper_running_after_fault=False))),
    ).verdict is Verdict.RED
    assert decide_l07_verdict(
        L7Observation((bh_fast, replace(pause_fast, reaper_running_after_fault=False))),
    ).verdict is Verdict.RED

    # Exit 79 exceeded upper bound or child kill exceeded upper bound -> RED.
    assert decide_l07_verdict(
        L7Observation((replace(bh_default, time_to_worker_exit_s=130.0), pause_default)),
    ).verdict is Verdict.RED
    assert decide_l07_verdict(
        L7Observation((bh_default, replace(pause_default, child_stopped_after_fault_s=115.0))),
    ).verdict is Verdict.RED

    # Probe failure on a still-running container -> INCONCLUSIVE strictly before RED.
    probe_fail_res = decide_l07_verdict(
        L7Observation((
            bh_default,
            replace(
                pause_default,
                child_state_during_fault=ChildProcState.PROBE_FAILED,
                reaper_running_after_fault=False,
            ),
        )),
    )
    assert probe_fail_res.verdict is Verdict.INCONCLUSIVE
    assert probe_fail_res.reason == L7VerdictReason.CHILD_PROBE_FAILED.value

    # _merge_child_state keeps earliest GONE so later samples never overwrite it.
    assert _merge_child_state(ChildProcState.NOT_SAMPLED, ChildProcState.GONE) is ChildProcState.GONE
    assert _merge_child_state(ChildProcState.GONE, ChildProcState.PROBE_FAILED) is ChildProcState.GONE
    assert _merge_child_state(ChildProcState.GONE, ChildProcState.RUNNING) is ChildProcState.GONE
    assert _merge_child_state(ChildProcState.RUNNING, ChildProcState.PROBE_FAILED) is ChildProcState.PROBE_FAILED

    # Manifest notes for all 3 L7 entries include explicit W/I/RB values and state fast can never be GREEN.
    manifest_text = (REPO_ROOT / 'faults' / 'manifest.toml').read_text(encoding='utf-8')
    assert manifest_text.count('fast can never be GREEN') == 3
    assert manifest_text.count('W-I=24s <= RB=25s') == 3


def test_l07_sample_worker_and_child_state_handles_409_exit_race() -> None:
    from faults.tier1.harness.docker_ctl import ContainerState, DockerCtl, ProcStatSample
    from faults.tier1.tests.test_l07_network_blackhole import _sample_worker_and_child_state

    class _FakeDocker:
        def __init__(
            self,
            states: list[ContainerState | Exception],
            sample: ProcStatSample,
        ) -> None:
            self._states = list(states)
            self._sample = sample
            self.proc_stat_calls = 0

        def inspect(self, service: str) -> ContainerState:
            item = self._states.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

        def sample_proc_stat(self, service: str, pid: int) -> ProcStatSample:
            self.proc_stat_calls += 1
            return self._sample

    running = ContainerState(
        container_id='c1', name='w', hostname='h1', status='running',
        running=True, paused=False, exit_code=0, pid=10, started_at='', finished_at='',
    )
    exited79 = ContainerState(
        container_id='c1', name='w', hostname='h1', status='exited',
        running=False, paused=False, exit_code=79, pid=0, started_at='', finished_at='',
    )

    # First inspect already stopped -> returns GONE immediately without calling sample_proc_stat.
    d_already_stopped = _FakeDocker([exited79], ProcStatSample(state=ChildProcState.RUNNING, raw_code='S'))
    st0, exited0, child_st0 = _sample_worker_and_child_state(d_already_stopped, 42)  # type: ignore[arg-type]
    assert st0 is exited79 and exited0 is True and child_st0 is ChildProcState.GONE
    assert d_already_stopped.proc_stat_calls == 0

    # Worker exited fail-closed between inspect() and exec() (Docker HTTP 409 -> PROBE_FAILED).
    st, exited, child_st = _sample_worker_and_child_state(
        _FakeDocker([running, exited79], ProcStatSample(state=ChildProcState.PROBE_FAILED)),  # type: ignore[arg-type]
        42,
    )
    assert st is exited79 and exited is True and child_st is ChildProcState.GONE

    # Genuine probe failure while container stays running -> stays PROBE_FAILED (INCONCLUSIVE).
    st2, exited2, child_st2 = _sample_worker_and_child_state(
        _FakeDocker([running, running], ProcStatSample(state=ChildProcState.PROBE_FAILED)),  # type: ignore[arg-type]
        42,
    )
    assert st2 is running and exited2 is False and child_st2 is ChildProcState.PROBE_FAILED

    # Docker error during initial inspect or recheck inspect -> PROBE_FAILED (no unhandled crash).
    st_err1, exited_err1, child_err1 = _sample_worker_and_child_state(
        _FakeDocker([OSError('socket reset')], ProcStatSample(state=ChildProcState.RUNNING)),  # type: ignore[arg-type]
        42,
    )
    assert st_err1 is None and exited_err1 is False and child_err1 is ChildProcState.PROBE_FAILED
    st_err2, exited_err2, child_err2 = _sample_worker_and_child_state(
        _FakeDocker(
            [running, RuntimeError('Docker API GET returned 500: daemon busy')],
            ProcStatSample(state=ChildProcState.PROBE_FAILED),
        ),  # type: ignore[arg-type]
        42,
    )
    assert st_err2 is None and exited_err2 is False and child_err2 is ChildProcState.PROBE_FAILED

    # Stopped child (T) stays STOPPED_OR_ZOMBIE (never GONE).
    st_t, exited_t, child_t = _sample_worker_and_child_state(
        _FakeDocker([running], ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T')),  # type: ignore[arg-type]
        42,
    )
    assert st_t is running and exited_t is False and child_t is ChildProcState.STOPPED_OR_ZOMBIE

    # Real DockerCtl.sample_proc_stat + sample_proc_state map Docker HTTP 409 RuntimeError to PROBE_FAILED,
    # and propagate programmer defects (AssertionError) instead of swallowing them.
    ctl = object.__new__(DockerCtl)
    inspect_seq = [running, exited79]

    def _raise_409(service: str, cmd: list[str], *, timeout: float = 30.0) -> tuple[int, str, str]:
        raise RuntimeError('Docker API POST /containers/c1/exec returned 409: container is not running')

    ctl.exec_run_split = _raise_409  # type: ignore[method-assign]
    ctl.inspect = lambda _service: inspect_seq.pop(0)  # type: ignore[method-assign]
    assert ctl.sample_proc_stat('worker', 42).state is ChildProcState.PROBE_FAILED
    assert ctl.sample_proc_state('worker', 42) is ChildProcState.PROBE_FAILED
    st_real, exited_real, child_real = _sample_worker_and_child_state(ctl, 42)
    assert st_real is exited79 and exited_real is True and child_real is ChildProcState.GONE

    def _raise_assertion(service: str, cmd: list[str], *, timeout: float = 30.0) -> tuple[int, str, str]:
        raise AssertionError('programmer defect must not be caught')

    ctl.exec_run_split = _raise_assertion  # type: ignore[method-assign]
    with pytest.raises(AssertionError, match='programmer defect'):
        ctl.sample_proc_stat('worker', 42)
    with pytest.raises(AssertionError, match='programmer defect'):
        ctl.sample_proc_state('worker', 42)


def test_profile_timing_derives_regain_bound_owner_gone_and_liveness_isolation() -> None:
    from faults.tier1.app import config as cfg
    from faults.tier1.app.config import (
        DEFAULT_BOUNDS_TIMING,
        FAST_TIMING,
        OWNER_GONE_MARGIN_MS,
        load_profile_timing,
    )

    assert not hasattr(cfg, 'REAPER_OWNER_GONE_SPAN_S')
    assert OWNER_GONE_MARGIN_MS == 15_000

    assert load_profile_timing('fast') is FAST_TIMING
    assert FAST_TIMING.effective_connect_timeout_s == 1.0
    assert FAST_TIMING.regain_overhead_s == 17.0
    assert FAST_TIMING.liveness_regain_bound_s == 25.0
    assert FAST_TIMING.owner_gone_span_s == 40.0
    assert FAST_TIMING.fail_closed_window_s == 25.0
    assert FAST_TIMING.liveness_fail_closed_isolated is False
    assert 'regain_bound=25s' in FAST_TIMING.liveness_bounds_note()
    assert 'owner_gone_span=40s' in FAST_TIMING.liveness_bounds_note()
    assert 'recorded regain_bound + 15s OWNER_GONE_MARGIN' in FAST_TIMING.liveness_bounds_note()

    assert load_profile_timing('default-bounds') is DEFAULT_BOUNDS_TIMING
    assert DEFAULT_BOUNDS_TIMING.effective_connect_timeout_s == 10.0
    assert DEFAULT_BOUNDS_TIMING.regain_overhead_s == 35.0
    assert DEFAULT_BOUNDS_TIMING.liveness_regain_bound_s == 95.0
    assert DEFAULT_BOUNDS_TIMING.owner_gone_span_s == 110.0
    assert DEFAULT_BOUNDS_TIMING.fail_closed_window_s == 150.0
    assert DEFAULT_BOUNDS_TIMING.liveness_fail_closed_isolated is True
    assert 'regain_bound=95s' in DEFAULT_BOUNDS_TIMING.liveness_bounds_note()
    assert 'owner_gone_span=110s' in DEFAULT_BOUNDS_TIMING.liveness_bounds_note()
    assert 'recorded regain_bound + 15s OWNER_GONE_MARGIN' in DEFAULT_BOUNDS_TIMING.liveness_bounds_note()
    assert 'reaper-before-worker overlap' not in DEFAULT_BOUNDS_TIMING.liveness_bounds_note()

    # Strict W - I > RB boundary (exact integer ms): W - I == RB stays False; W - I > RB is True.
    exact_margin = replace(FAST_TIMING, running_stale_threshold_ms=52_000)
    assert exact_margin.fail_closed_window_s == 26.0
    assert exact_margin.liveness_fail_closed_isolated is False
    above_margin_odd_ms = replace(FAST_TIMING, running_stale_threshold_ms=52_001)
    assert above_margin_odd_ms.liveness_fail_closed_isolated is True
    above_margin = replace(FAST_TIMING, running_stale_threshold_ms=52_002)
    assert above_margin.liveness_fail_closed_isolated is True


def test_validate_session_url_for_profile_enforces_single_host_and_connect_timeout() -> None:
    from faults.tier1.app.config import (
        DEFAULT_BOUNDS_TIMING,
        FAST_TIMING,
        resolve_effective_session_url,
        validate_session_url_for_profile,
    )

    # Valid single-host URLs for both profiles (including IPv6 and ?host= form).
    fast_resolved = resolve_effective_session_url(
        FAST_TIMING,
        db_url='postgresql://horsies:horsies@toxiproxy:15432/horsies_faults',
        session_db_url='postgresql://horsies:horsies@toxiproxy:15434/horsies_faults?application_name=fault_worker_session',
    )
    validate_session_url_for_profile(fast_resolved, FAST_TIMING)
    validate_session_url_for_profile(
        'postgresql://horsies:horsies@[::1]:15434/horsies_faults?connect_timeout=1',
        FAST_TIMING,
    )
    validate_session_url_for_profile(
        'postgresql:///horsies_faults?host=toxiproxy&connect_timeout=1',
        FAST_TIMING,
    )

    default_resolved = resolve_effective_session_url(
        DEFAULT_BOUNDS_TIMING,
        db_url='postgresql://horsies:horsies@toxiproxy:15432/horsies_faults',
        session_db_url='postgresql://horsies:horsies@toxiproxy:15434/horsies_faults',
    )
    validate_session_url_for_profile(default_resolved, DEFAULT_BOUNDS_TIMING)

    # Multi-host authority or query -> rejected.
    with pytest.raises(ValueError, match='2 hosts'):
        validate_session_url_for_profile(
            'postgresql://horsies:horsies@h1:5432,h2:5432/db?connect_timeout=1',
            FAST_TIMING,
        )
    with pytest.raises(ValueError, match='2 hosts'):
        validate_session_url_for_profile(
            'postgresql:///db?host=h1,h2&connect_timeout=1',
            FAST_TIMING,
        )
    with pytest.raises(ValueError, match='both authority and query'):
        validate_session_url_for_profile(
            'postgresql://h1:5432/db?host=h2&connect_timeout=1',
            FAST_TIMING,
        )
    with pytest.raises(ValueError, match='names no host'):
        validate_session_url_for_profile('postgresql:///db?connect_timeout=1', FAST_TIMING)

    # Mismatched, missing, duplicate, or unexpected connect_timeout -> rejected.
    with pytest.raises(ValueError, match='expected connect_timeout=1'):
        validate_session_url_for_profile(
            'postgresql://horsies:horsies@toxiproxy:15434/db?connect_timeout=5',
            FAST_TIMING,
        )
    with pytest.raises(ValueError, match='omits connect_timeout'):
        validate_session_url_for_profile(
            'postgresql://horsies:horsies@toxiproxy:15434/db',
            FAST_TIMING,
        )
    with pytest.raises(ValueError, match='expected connect_timeout to be absent'):
        validate_session_url_for_profile(
            'postgresql://horsies:horsies@toxiproxy:15434/db?connect_timeout=10',
            DEFAULT_BOUNDS_TIMING,
        )
    with pytest.raises(ValueError, match='repeats the query parameter "connect_timeout"'):
        validate_session_url_for_profile(
            'postgresql://horsies:horsies@toxiproxy:15434/db?connect_timeout=1&connect_timeout=1',
            FAST_TIMING,
        )
    with pytest.raises(ValueError, match='expected connect_timeout=1'):
        validate_session_url_for_profile(
            'postgresql://horsies:horsies@toxiproxy:15434/db?connect_timeout=abc',
            FAST_TIMING,
        )


def test_fault_app_config_and_instance_pass_static_check_both_profiles() -> None:
    from horsies import Horsies

    from faults.tier1.app import instance
    from faults.tier1.app.config import build_app_config

    for profile in ('fast', 'default-bounds'):
        cfg = build_app_config(profile_name=profile)
        report = Horsies(cfg).check(live=False)
        assert not report.refusals, f'Profile {profile!r} refused:\n{report.format_diagnostic()}'
        assert 'fault-worker' in cfg.worker_profiles
        assert 'fault-reaper' in cfg.worker_profiles

    inst_report = instance.app.check(live=False)
    assert not inst_report.refusals, (
        f'faults.tier1.app.instance refused:\n{inst_report.format_diagnostic()}'
    )


def test_decide_l09_verdict_all_outcomes() -> None:
    assert decide_l09_verdict(L9Observation(True, True, True, 1, True, 1, 2)).verdict is Verdict.GREEN
    assert decide_l09_verdict(L9Observation(False, True, True, 1, True, 1, 2)).verdict is Verdict.INCONCLUSIVE
    assert decide_l09_verdict(L9Observation(True, True, True, 2, True, 1, 2)).verdict is Verdict.RED


def test_decide_l10_verdict_all_outcomes() -> None:
    dense = tuple(range(1, 22))
    assert decide_l10_verdict(L10Observation(21, 21, 'FAILED', 'WORKER_CRASHED', dense, True, True)).verdict is Verdict.GREEN
    assert decide_l10_verdict(L10Observation(21, 0, 'FAILED', 'WORKER_CRASHED', dense, True, True)).verdict is Verdict.INCONCLUSIVE
    assert decide_l10_verdict(L10Observation(21, 21, 'FAILED', 'WORKER_CRASHED', dense, False, True)).verdict is Verdict.RED


def test_decide_l16_verdict_all_outcomes(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg

    from faults.tier1.harness import db as db_mod
    from faults.tier1.harness.db import (
        fetch_plpgsql_function_calls,
        parse_plpgsql_function_calls_result,
    )
    from faults.tier1.tests.test_l16_listener_killed_cancel import _read_claim_state_calls_safe

    # L16Observation has no passing defaults (omitting required fields raises TypeError).
    with pytest.raises(TypeError, match='track_functions_enabled_b'):
        L16Observation(  # type: ignore[call-arg]
            found_listen_backend_a=True,
            terminated_a_ok=True,
            killed_pids_gone_a=True,
            listen_backends_before_cancel_a=0,
            status_a='CANCELLED',
            error_code_a='TASK_CANCELLED',
            cancel_cause_a='OPERATOR',
            latency_a_s=0.4,
            pre_listen_count_b=1,
            listener_dropped_b=True,
            proxy_disabled_at_delivery_b=True,
            session_backends_at_delivery_b=0,
            status_b='CANCELLED',
            error_code_b='TASK_CANCELLED',
            cancel_cause_b='OPERATOR',
            latency_b_s=0.8,
            allowed_latency_s=3.5,
        )

    base = L16Observation(
        found_listen_backend_a=True,
        terminated_a_ok=True,
        killed_pids_gone_a=True,
        listen_backends_before_cancel_a=0,
        status_a='CANCELLED',
        error_code_a='TASK_CANCELLED',
        cancel_cause_a='OPERATOR',
        latency_a_s=0.4,
        pre_listen_count_b=1,
        listener_dropped_b=True,
        proxy_disabled_at_delivery_b=True,
        session_backends_at_delivery_b=0,
        status_b='CANCELLED',
        error_code_b='TASK_CANCELLED',
        cancel_cause_b='OPERATOR',
        latency_b_s=0.8,
        allowed_latency_s=3.5,
        track_functions_enabled_b=True,
        quiet_before_cancel_b=True,
        claim_state_reads_delta_b=1,
        control_pre_listen_count_b=1,
        control_listener_dropped_b=True,
        control_proxy_disabled_b=True,
        control_session_backends_b=0,
        control_track_functions_enabled_b=True,
        control_task_still_running_b=True,
        control_claim_state_reads_delta_b=0,
        stats_probe_error_b=None,
    )
    green = decide_l16_verdict(base)
    assert green.verdict is Verdict.GREEN
    assert green.reason == L16VerdictReason.ALL_SUBCASES_PASSED.value
    assert green.fault_proof is not None
    assert '16b_control_delta=0' in green.fault_proof
    assert '16b_quiet_before_cancel=True' in green.fault_proof
    assert '16b_claim_state_reads_delta=1' in green.fault_proof

    no_listen = decide_l16_verdict(replace(base, found_listen_backend_a=False))
    assert no_listen.verdict is Verdict.NOT_EXERCISED
    assert no_listen.reason == L16VerdictReason.NO_LISTEN_BACKEND.value

    # Stats probe DB error -> INCONCLUSIVE strictly before RED.
    probe_err = decide_l16_verdict(
        replace(base, stats_probe_error_b='OperationalError: connection closed', latency_b_s=9.0),
    )
    assert probe_err.verdict is Verdict.INCONCLUSIVE
    assert probe_err.reason == L16VerdictReason.STATS_PROBE_ERROR.value

    # 16A listener already reconnected before cancel_task -> INCONCLUSIVE (FAULT_NOT_PROVEN).
    reconn_a = decide_l16_verdict(replace(base, listen_backends_before_cancel_a=1))
    assert reconn_a.verdict is Verdict.INCONCLUSIVE
    assert reconn_a.reason == L16VerdictReason.FAULT_NOT_PROVEN.value

    # Missing track_functions (initial or mid-poll track_after=False) -> INCONCLUSIVE strictly before RED.
    track_off_b = decide_l16_verdict(
        replace(base, track_functions_enabled_b=False, claim_state_reads_delta_b=0, latency_b_s=9.0),
    )
    assert track_off_b.verdict is Verdict.INCONCLUSIVE
    assert track_off_b.reason == L16VerdictReason.TRACK_FUNCTIONS_DISABLED.value
    track_off_ctrl = decide_l16_verdict(
        replace(base, control_track_functions_enabled_b=False, latency_b_s=9.0),
    )
    assert track_off_ctrl.verdict is Verdict.INCONCLUSIVE
    assert track_off_ctrl.reason == L16VerdictReason.TRACK_FUNCTIONS_DISABLED.value

    # 16B no-cancel control failed preconditions or non-quiet counter -> INCONCLUSIVE strictly before RED.
    ctrl_pre_fail = decide_l16_verdict(
        replace(base, control_task_still_running_b=False, claim_state_reads_delta_b=0),
    )
    assert ctrl_pre_fail.verdict is Verdict.INCONCLUSIVE
    assert ctrl_pre_fail.reason == L16VerdictReason.CONTROL_PRECONDITION_FAILED.value
    ctrl_noisy = decide_l16_verdict(
        replace(base, control_claim_state_reads_delta_b=1, claim_state_reads_delta_b=0),
    )
    assert ctrl_noisy.verdict is Verdict.INCONCLUSIVE
    assert ctrl_noisy.reason == L16VerdictReason.CONTROL_COUNTER_NOT_QUIET.value

    # Non-quiet baseline before cancel_task -> INCONCLUSIVE strictly before RED.
    not_quiet = decide_l16_verdict(
        replace(base, quiet_before_cancel_b=False, claim_state_reads_delta_b=0, latency_b_s=9.0),
    )
    assert not_quiet.verdict is Verdict.INCONCLUSIVE
    assert not_quiet.reason == L16VerdictReason.COUNTER_NOT_QUIET_BEFORE_CANCEL.value

    # Tracking enabled + quiet control + quiet baseline + isolated session down + zero reads -> RED with proof.
    no_read = decide_l16_verdict(replace(base, claim_state_reads_delta_b=0))
    assert no_read.verdict is Verdict.RED
    assert no_read.reason == L16VerdictReason.PRODUCT_DEFECT.value
    assert no_read.fault_proof is not None and '16b_claim_state_reads_delta=0' in no_read.fault_proof
    late = decide_l16_verdict(replace(base, latency_b_s=9.0))
    assert late.verdict is Verdict.RED
    assert late.reason == L16VerdictReason.PRODUCT_DEFECT.value

    # Pure parser for SHOW track_functions + pg_stat_user_functions rows.
    assert parse_plpgsql_function_calls_result(('pl',), (3,)) == (True, 3)
    assert parse_plpgsql_function_calls_result(('all',), (None,)) == (True, 0)
    assert parse_plpgsql_function_calls_result(('pl',), None) == (True, 0)
    assert parse_plpgsql_function_calls_result(('none',), (5,)) == (False, 5)
    assert parse_plpgsql_function_calls_result(None, None) == (False, 0)

    # Schema-qualified SQL query check for fetch_plpgsql_function_calls.
    executed: list[tuple[str, tuple[object, ...] | None]] = []

    class _FakeCursor:
        def __init__(self) -> None:
            self._rows: list[tuple[object, ...] | None] = [('pl',), (7,)]

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, sql: str, params: tuple[object, ...] | None = None) -> None:
            executed.append((sql, params))

        def fetchone(self) -> tuple[object, ...] | None:
            return self._rows.pop(0)

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

    monkeypatch.setattr(db_mod.psycopg, 'connect', lambda *_a, **_kw: _FakeConn())
    assert fetch_plpgsql_function_calls(
        'postgresql://fake',
        funcname='horsies_run_claim_states',
        schemaname='public',
    ) == (True, 7)
    assert any(
        'WHERE schemaname = %s AND funcname = %s' in sql and params == ('public', 'horsies_run_claim_states')
        for sql, params in executed
    )

    # _read_claim_state_calls_safe converts psycopg.Error into an error string, never catching AssertionError.
    def _raise_pg(*_a: object, **_kw: object) -> tuple[bool, int]:
        raise psycopg.OperationalError('db closed')

    monkeypatch.setattr(
        'faults.tier1.tests.test_l16_listener_killed_cancel.fetch_plpgsql_function_calls',
        _raise_pg,
    )
    en, calls, err = _read_claim_state_calls_safe('postgresql://fake')
    assert en is False and calls == 0 and err is not None and 'OperationalError' in err

    def _raise_bug(*_a: object, **_kw: object) -> tuple[bool, int]:
        raise AssertionError('bug must crash loud')

    monkeypatch.setattr(
        'faults.tier1.tests.test_l16_listener_killed_cancel.fetch_plpgsql_function_calls',
        _raise_bug,
    )
    with pytest.raises(AssertionError, match='bug must crash loud'):
        _read_claim_state_calls_safe('postgresql://fake')

    compose_text = (TIER1_DIR / 'compose.yaml').read_text(encoding='utf-8')
    assert 'track_functions=pl' in compose_text
    manifest_text = (REPO_ROOT / 'faults' / 'manifest.toml').read_text(encoding='utf-8')
    assert 'public.horsies_run_claim_states' in manifest_text
    readme_text = (REPO_ROOT / 'faults' / 'README.md').read_text(encoding='utf-8')
    assert 'cluster-wide on the Tier 1 Compose PostgreSQL service' in readme_text


def test_decide_l17_verdict_all_outcomes() -> None:
    assert decide_l17_verdict(
        L17Observation(True, True, False, 3.0, 6.0, 1, 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.GREEN
    assert decide_l17_verdict(
        L17Observation(False, True, False, 3.0, 6.0, 1, 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l17_verdict(
        L17Observation(True, True, False, 9.0, 6.0, 1, 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.RED
    assert decide_l17_verdict(
        L17Observation(True, True, False, 3.0, 6.0, 0, 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.RED


def test_decide_l38_verdict_all_outcomes() -> None:
    base = L38Observation(
        workflow_count=8,
        expected_total_tasks=32,
        observed_total_tasks=32,
        latency_toxic_proven=True,
        pre_kill_between_phases_count=3,
        post_kill_between_phases_count=2,
        worker_exit_code=137,
        completed_workflows=8,
        output_mismatch_count=0,
        failed_task_count=0,
        held_step_a_single_attempt=True,
        held_phase2_completed_after_kill_and_grace=True,
        held_dependents_enqueued_after_kill=True,
        reaper_running_after=True,
    )
    assert decide_l38_verdict(replace(base, workflow_count=0)).verdict is Verdict.NOT_EXERCISED

    green = decide_l38_verdict(base)
    assert green.verdict is Verdict.GREEN
    assert green.fault_proof is not None and 'post_kill_held=2' in green.fault_proof

    # Fault proof checked BEFORE RED: missing proof + bad outcome -> INCONCLUSIVE, never RED.
    toxic_missing = decide_l38_verdict(
        replace(base, latency_toxic_proven=False, completed_workflows=7, failed_task_count=1),
    )
    assert toxic_missing.verdict is Verdict.INCONCLUSIVE
    assert toxic_missing.reason == L38VerdictReason.LATENCY_TOXIC_NOT_PROVEN.value
    nothing_held = decide_l38_verdict(
        replace(base, pre_kill_between_phases_count=0, completed_workflows=7),
    )
    assert nothing_held.verdict is Verdict.INCONCLUSIVE
    assert nothing_held.reason == L38VerdictReason.NO_END_HELD_BEFORE_KILL.value
    lost_after_kill = decide_l38_verdict(
        replace(base, post_kill_between_phases_count=0, completed_workflows=7),
    )
    assert lost_after_kill.verdict is Verdict.INCONCLUSIVE
    assert lost_after_kill.reason == L38VerdictReason.HELD_END_NOT_PENDING_AFTER_KILL.value
    for bad_exit in (1, None):
        not_killed = decide_l38_verdict(
            replace(base, worker_exit_code=bad_exit, completed_workflows=7),
        )
        assert not_killed.verdict is Verdict.INCONCLUSIVE
        assert not_killed.reason == L38VerdictReason.WORKER_NOT_SIGKILLED.value
    # Several missing proofs: the earliest gate in the proof chain is named.
    assert decide_l38_verdict(
        replace(base, pre_kill_between_phases_count=0, worker_exit_code=1),
    ).reason == L38VerdictReason.WORKER_NOT_SIGKILLED.value
    assert green.reason is None

    # Proven between-phases kill + any product violation -> RED.
    assert decide_l38_verdict(replace(base, completed_workflows=7)).verdict is Verdict.RED
    assert decide_l38_verdict(replace(base, output_mismatch_count=1)).verdict is Verdict.RED
    assert decide_l38_verdict(replace(base, observed_total_tasks=33)).verdict is Verdict.RED
    assert decide_l38_verdict(replace(base, failed_task_count=1)).verdict is Verdict.RED
    assert decide_l38_verdict(replace(base, held_step_a_single_attempt=False)).verdict is Verdict.RED
    assert decide_l38_verdict(
        replace(base, held_phase2_completed_after_kill_and_grace=False),
    ).verdict is Verdict.RED
    assert decide_l38_verdict(
        replace(base, held_dependents_enqueued_after_kill=False),
    ).verdict is Verdict.RED
    assert decide_l38_verdict(replace(base, reaper_running_after=False)).verdict is Verdict.RED


def test_l38_step_a_sleeps_are_staggered_by_latency() -> None:
    from faults.tier1.tests import test_l38_workflow_kill_between_phases as l38_mod

    sleeps = [
        l38_mod.step_a_sleep_ms_for(workflow_index=i, hold_latency_ms=250) for i in range(8)
    ]
    assert sleeps[0] == l38_mod.STEP_A_BASE_SLEEP_MS
    assert sleeps[0] > l38_mod.STEP_SLEEP_MS
    gaps = {b - a for a, b in zip(sleeps, sleeps[1:], strict=False)}
    assert gaps == {l38_mod.STEP_A_STAGGER_LATENCIES * 250}
    # A longer latency widens the stagger.
    assert l38_mod.step_a_sleep_ms_for(workflow_index=1, hold_latency_ms=1_000) > sleeps[1]


def test_l38_end_send_retry_window_matches_core_schedule() -> None:
    from faults.tier1.tests import test_l38_workflow_kill_between_phases as l38_mod

    # First waits of core END_SEND_FIRST_WAIT doubled per failed send: 0.5 + 1 + 2 s.
    assert l38_mod.end_send_retry_window_ms() == 3_500


def test_l38_held_wait_bound_covers_waves_and_end_send_retries() -> None:
    from faults.tier1.tests import test_l38_workflow_kill_between_phases as l38_mod

    base = {
        'workflow_count': 8,
        'worker_slots': 4,
        'notify_poll_interval_ms': 1_000,
        'hold_latency_ms': 250,
    }
    bound_s = l38_mod.held_wait_bound_s(**base)
    slowest_ms = l38_mod.step_a_sleep_ms_for(workflow_index=7, hold_latency_ms=250)
    # 1 s notify poll + 2 waves of the slowest step_a + 3.5 s end-send retries + 1 latency.
    assert bound_s == pytest.approx((1_000 + 2 * slowest_ms + 3_500 + 250) / 1_000.0)
    # More slots shorten the bound; every other input lengthens it.
    assert l38_mod.held_wait_bound_s(**{**base, 'worker_slots': 8}) < bound_s
    for name in ('workflow_count', 'notify_poll_interval_ms', 'hold_latency_ms'):
        grown = l38_mod.held_wait_bound_s(**{**base, name: base[name] + 1_000})
        assert grown > bound_s, name


def test_l38_diamond_step_a_sleep_override_only_touches_step_a() -> None:
    from faults.tier1.tests import test_l38_workflow_kill_between_phases as l38_mod

    spec = l38_mod.build_l4_diamond_workflow(
        wf_label='unit',
        sleep_ms=l38_mod.STEP_SLEEP_MS,
        step_a_sleep_ms=l38_mod.STEP_A_BASE_SLEEP_MS,
    )
    sleeps = {n.node_id: n.kwargs['sleep_ms'] for n in spec.nodes if n.node_id != 'step_d'}
    assert sleeps == {
        'step_a': l38_mod.STEP_A_BASE_SLEEP_MS,
        'step_b': l38_mod.STEP_SLEEP_MS,
        'step_c': l38_mod.STEP_SLEEP_MS,
    }
    default_spec = l38_mod.build_l4_diamond_workflow(wf_label='unit', sleep_ms=7)
    assert {n.kwargs['sleep_ms'] for n in default_spec.nodes if n.node_id != 'step_d'} == {7}


def test_l38_find_between_phases_workflows_requires_non_terminal_step_a(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace
    from uuid import uuid4

    from faults.tier1.tests import test_l38_workflow_kill_between_phases as l38_mod

    wf_running = uuid4()
    wf_enqueued = uuid4()
    wf_completed = uuid4()
    wf_failed = uuid4()
    wf_skipped = uuid4()
    wf_dep_started = uuid4()
    wf_task_not_done = uuid4()

    tids = {
        str(wf_running): uuid4(),
        str(wf_enqueued): uuid4(),
        str(wf_completed): uuid4(),
        str(wf_failed): uuid4(),
        str(wf_skipped): uuid4(),
        str(wf_dep_started): uuid4(),
        str(wf_task_not_done): uuid4(),
    }

    def _wf_detail(step_a_status: str, step_b_status: str = 'PENDING') -> Any:
        return SimpleNamespace(
            nodes=[
                SimpleNamespace(node_id='step_a', node_status=step_a_status),
                SimpleNamespace(node_id='step_b', node_status=step_b_status),
                SimpleNamespace(node_id='step_c', node_status='PENDING'),
            ],
        )

    wf_map = {
        wf_running: _wf_detail('RUNNING'),
        wf_enqueued: _wf_detail('ENQUEUED'),
        wf_completed: _wf_detail('COMPLETED'),
        wf_failed: _wf_detail('FAILED'),
        wf_skipped: _wf_detail('SKIPPED'),
        wf_dep_started: _wf_detail('RUNNING', step_b_status='ENQUEUED'),
        wf_task_not_done: _wf_detail('RUNNING'),
    }

    async def _fake_read_wf(_app: Any, wid: Any) -> Any:
        return wf_map.get(wid)

    async def _fake_read_task(_app: Any, tid: Any) -> Any:
        status = 'RUNNING' if tid == tids[str(wf_task_not_done)] else 'COMPLETED'
        return SimpleNamespace(task_row=SimpleNamespace(status=status))

    monkeypatch.setattr(l38_mod, 'read_workflow_detail', _fake_read_wf)
    monkeypatch.setattr(l38_mod, 'read_task_detail', _fake_read_task)

    held = asyncio.run(
        l38_mod._find_between_phases_workflows(
            [
                wf_running,
                wf_enqueued,
                wf_completed,
                wf_failed,
                wf_skipped,
                wf_dep_started,
                wf_task_not_done,
            ],
            tids,
        ),
    )
    assert held == [str(wf_running), str(wf_enqueued)]


def test_decide_l39_verdict_all_outcomes() -> None:
    base = L39Observation(
        workflow_count=8,
        expected_total_tasks=32,
        observed_total_tasks=32,
        failure_limit_passes=25,
        check_interval_s=1.0,
        proxies_disabled_initial=True,
        proxies_disabled_before_restore=True,
        zero_backends_proven=True,
        running_workflows_at_outage_start=8,
        running_workflows_at_outage_end=8,
        elapsed_outage_s=30.0,
        required_min_outage_s=26.0,
        worker_running_at_outage_end=True,
        completed_workflows=8,
        output_mismatch_count=0,
        failed_task_count=0,
        recovery_limit_reached_count=0,
        worker_running_after=True,
        worker_restart_exit_codes=(),
        supervisor_cap_exceeded=False,
    )
    assert decide_l39_verdict(replace(base, workflow_count=0)).verdict is Verdict.NOT_EXERCISED

    green = decide_l39_verdict(base)
    assert green.verdict is Verdict.GREEN
    assert green.fault_proof is not None and 'limit=25' in green.fault_proof

    # Exact outage boundary (>=) is proven GREEN; strictly below is INCONCLUSIVE.
    assert decide_l39_verdict(replace(base, elapsed_outage_s=26.0)).verdict is Verdict.GREEN
    assert decide_l39_verdict(
        replace(base, elapsed_outage_s=25.99, completed_workflows=0),
    ).verdict is Verdict.INCONCLUSIVE

    # Fault proof checked BEFORE RED.
    assert decide_l39_verdict(
        replace(base, proxies_disabled_initial=False, completed_workflows=0),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39_verdict(
        replace(base, proxies_disabled_before_restore=False, completed_workflows=0),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39_verdict(
        replace(base, zero_backends_proven=False, completed_workflows=0),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39_verdict(
        replace(base, running_workflows_at_outage_start=7, completed_workflows=0),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39_verdict(
        replace(base, elapsed_outage_s=24.0, completed_workflows=0),
    ).verdict is Verdict.INCONCLUSIVE

    # Proven outage + any product violation -> RED.
    assert decide_l39_verdict(replace(base, worker_running_at_outage_end=False)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, running_workflows_at_outage_end=7)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, completed_workflows=7)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, output_mismatch_count=1)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, observed_total_tasks=31)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, failed_task_count=1)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, recovery_limit_reached_count=1)).verdict is Verdict.RED
    assert decide_l39_verdict(replace(base, worker_running_after=False)).verdict is Verdict.RED

    # Zero fail-closed restarts required: exit 79 names L39B and fails RED; mixed codes and cap -> RED.
    exit79 = decide_l39_verdict(replace(base, worker_restart_exit_codes=(79,)))
    assert exit79.verdict is Verdict.RED
    assert exit79.fault_proof is not None and 'L39B' in exit79.fault_proof

    mixed = decide_l39_verdict(replace(base, worker_restart_exit_codes=(79, 2)))
    assert mixed.verdict is Verdict.RED
    assert mixed.fault_proof is not None and 'L39B' in mixed.fault_proof

    assert decide_l39_verdict(replace(base, worker_restart_exit_codes=(2,))).verdict is Verdict.RED

    capped = decide_l39_verdict(
        replace(
            base,
            worker_restart_exit_codes=(79, 79, 79),
            supervisor_cap_exceeded=True,
            worker_running_after=False,
        ),
    )
    assert capped.verdict is Verdict.RED
    assert capped.fault_proof is not None
    assert 'supervisor_cap_exceeded=True' in capped.fault_proof
    assert 'L39B' in capped.fault_proof


def test_l39_supervisor_restarts_until_cap_and_returns() -> None:
    from types import SimpleNamespace

    from faults.tier1.tests.test_l39_workflow_long_outage import _supervise_worker_until_cancelled

    states = [
        SimpleNamespace(running=True, exit_code=0, finished_at=''),
        SimpleNamespace(running=False, exit_code=79, finished_at='t1'),
        SimpleNamespace(running=False, exit_code=79, finished_at='t2'),
        SimpleNamespace(running=False, exit_code=2, finished_at='t3'),
    ]
    recorded: list[tuple[str, int, Any]] = []
    started_calls: list[str] = []

    class _DockerFake:
        def __init__(self) -> None:
            self.idx = 0

        def inspect(self, _svc: str) -> Any:
            state = states[min(self.idx, len(states) - 1)]
            self.idx += 1
            return state

        def start(self, svc: str) -> None:
            started_calls.append(svc)

    class _EnvFake:
        docker = _DockerFake()

        def record_worker_exit(self, svc: str, state: Any, *, expectation: Any) -> None:
            recorded.append((svc, state.exit_code, expectation))

    exits: list[int] = []
    asyncio.run(
        _supervise_worker_until_cancelled(
            _EnvFake(),  # type: ignore[arg-type]
            restart_exit_codes=exits,
            max_restarts=2,
            poll_s=0.0,
        ),
    )
    assert exits == [79, 79, 2]
    assert started_calls == ['worker', 'worker']
    assert [code for _, code, _ in recorded] == [79, 79, 2]


def test_decide_l39b_verdict_all_outcomes() -> None:
    base = L39BObservation(
        task_count=4,
        regain_bound_s=25.0,
        notify_poll_interval_s=1.0,
        proxies_disabled_initial=True,
        proxies_disabled_before_probe=True,
        zero_backends_initial=True,
        zero_backends_before_probe=True,
        elapsed_outage_s=28.0,
        required_min_outage_s=26.0,
        worker_running_at_outage_end=True,
        worker_pg_enabled_during_probe=True,
        session_proxy_disabled_during_probe=True,
        zero_session_backends_during_probe=True,
        worker_pg_reconnected_during_probe=True,
        probe_elapsed_s=6.0,
        required_min_probe_s=3.0,
        pre_outage_claim_pass_observed=True,
        claim_loop_live_during_probe=True,
        readyz_lock_not_held_during_probe=True,
        probe_claim_passes_delta=0,
        tasks_claimed_before_regain=0,
        worker_running_at_probe_end=True,
        worker_probe_exit_code=None,
        liveness_regained_after_restore=True,
        post_restore_readyz_ok=True,
        post_restore_claim_pass_observed=True,
        completed_tasks=4,
        failed_task_count=0,
        worker_crashed_attempts=0,
        max_attempts=1,
        worker_running_after=True,
    )
    assert decide_l39b_verdict(replace(base, task_count=0)).verdict is Verdict.NOT_EXERCISED

    green = decide_l39b_verdict(base)
    assert green.verdict is Verdict.GREEN
    assert green.fault_proof is not None and 'claimed_before_regain=0' in green.fault_proof

    # Fault proof checked BEFORE RED across every INCONCLUSIVE precondition.
    assert decide_l39b_verdict(
        replace(base, proxies_disabled_initial=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, proxies_disabled_before_probe=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, zero_backends_initial=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, zero_backends_before_probe=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, elapsed_outage_s=20.0, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, worker_running_at_outage_end=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, worker_pg_enabled_during_probe=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, session_proxy_disabled_during_probe=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, zero_session_backends_during_probe=False, tasks_claimed_before_regain=4),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, worker_pg_reconnected_during_probe=False, tasks_claimed_before_regain=0),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, probe_elapsed_s=2.0, worker_running_at_probe_end=True),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, pre_outage_claim_pass_observed=False),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, claim_loop_live_during_probe=False),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l39b_verdict(
        replace(base, readyz_lock_not_held_during_probe=False),
    ).verdict is Verdict.INCONCLUSIVE

    # A task claimed before regain plus an early exit 79 is a decided RED.
    pre_fix_red = decide_l39b_verdict(
        replace(
            base,
            worker_pg_reconnected_during_probe=False,
            probe_elapsed_s=0.8,
            pre_outage_claim_pass_observed=True,
            claim_loop_live_during_probe=False,
            readyz_lock_not_held_during_probe=False,
            probe_claim_passes_delta=1,
            tasks_claimed_before_regain=4,
            worker_running_at_probe_end=False,
            worker_probe_exit_code=79,
            liveness_regained_after_restore=False,
            post_restore_readyz_ok=False,
            post_restore_claim_pass_observed=False,
            worker_crashed_attempts=4,
            max_attempts=2,
            worker_running_after=False,
        ),
    )
    assert pre_fix_red.verdict is Verdict.RED
    assert pre_fix_red.fault_proof is not None and 'claimed_before_regain=4' in pre_fix_red.fault_proof

    # Early fail-closed exit without any claim after worker-pg reconnected is also a decided RED.
    early_exit_no_claim = decide_l39b_verdict(
        replace(
            base,
            worker_pg_reconnected_during_probe=True,
            probe_elapsed_s=0.5,
            tasks_claimed_before_regain=0,
            worker_running_at_probe_end=False,
            worker_probe_exit_code=79,
            liveness_regained_after_restore=False,
            post_restore_readyz_ok=False,
            post_restore_claim_pass_observed=False,
            worker_running_after=False,
        ),
    )
    assert early_exit_no_claim.verdict is Verdict.RED
    assert early_exit_no_claim.fault_proof is not None
    assert 'claimed_before_regain=0' in early_exit_no_claim.fault_proof

    # Other product violations with proven probe -> RED.
    assert decide_l39b_verdict(replace(base, tasks_claimed_before_regain=1)).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, probe_claim_passes_delta=1)).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, liveness_regained_after_restore=False)).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, post_restore_readyz_ok=False)).verdict is Verdict.RED
    assert decide_l39b_verdict(
        replace(base, post_restore_claim_pass_observed=False),
    ).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, completed_tasks=3, failed_task_count=1)).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, worker_crashed_attempts=1)).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, max_attempts=2)).verdict is Verdict.RED
    assert decide_l39b_verdict(replace(base, worker_running_after=False)).verdict is Verdict.RED


def test_prometheus_metrics_parser_and_recovery_limit_pin() -> None:
    from horsies import RecoveryConfig

    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING, FAST_TIMING, build_app_config
    from faults.tier1.harness.metrics import (
        parse_claim_passes,
        parse_prometheus_counter_sum,
        parse_recovery_pass_failures,
    )

    sample = (
        '# HELP horsies_worker_claim_passes_total Passes of the claim loop, by result.\n'
        '# TYPE horsies_worker_claim_passes_total counter\n'
        'horsies_worker_claim_passes_total{result="claimed"} 3\n'
        'horsies_worker_claim_passes_total{result="empty"} 12\n'
        'horsies_worker_claim_passes_total{result="failed"} 1\n'
        'horsies_recovery_pass_failures_total{step="workflow_recovery"} 27\n'
        'horsies_recovery_pass_failures_total{step="owner_gone"} 4\n'
    )
    assert parse_claim_passes(sample) == {'claimed': 3, 'empty': 12, 'failed': 1}
    assert parse_recovery_pass_failures(sample, step='workflow_recovery') == 27
    assert parse_recovery_pass_failures(sample, step='pending_expiry') == 0
    assert parse_prometheus_counter_sum(sample, 'horsies_worker_claim_passes_total') == 16.0

    core_default = RecoveryConfig().workflow_recovery_failure_limit
    assert FAST_TIMING.workflow_recovery_failure_limit == core_default
    assert DEFAULT_BOUNDS_TIMING.workflow_recovery_failure_limit == core_default
    assert build_app_config(profile_name='fast').recovery.workflow_recovery_failure_limit == core_default
    assert (
        build_app_config(profile_name='default-bounds').recovery.workflow_recovery_failure_limit
        == core_default
    )


def test_decide_l36_verdict_all_outcomes() -> None:
    def _burst(
        case_id: str,
        mode: TaskExecutionKind,
        batch_size: int,
        *,
        requires_batch_proof: bool = False,
    ) -> L36TaskBurstObservation:
        overlapped = max(1, int(batch_size * L36_MIN_TASK_OVERLAP_FRACTION))
        return L36TaskBurstObservation(
            case_id=case_id,
            execution_mode=mode,
            batch_size=batch_size,
            toxicity=0.75,
            toxic_proven_initial=True,
            toxic_proven_after_returning=True,
            toxic_proven_before_clear=True,
            mode_proven=True,
            marker_ids_match_sent=True,
            returning_spread_ms=30.0,
            max_returning_spread_ms=1_000.0,
            dropped_backend_count=2,
            tasks_committed_in_window=overlapped,
            min_overlap_fraction=L36_MIN_TASK_OVERLAP_FRACTION,
            warmup_max_same_commit_batch=16 if requires_batch_proof else 4,
            max_same_commit_batch_in_window=12 if requires_batch_proof else 2,
            requires_batch_proof=requires_batch_proof,
            completed_count=batch_size,
            failed_count=0,
            worker_crashed_count=0,
            payload_mismatch_count=0,
            max_attempts=1,
            worker_running_after=True,
        )

    iso = _burst('isolated_burst', TaskExecutionKind.ISOLATED, 4)
    sh_async = _burst('shared_async_burst', TaskExecutionKind.SHARED_ASYNC, 4)
    sh_thread = _burst('shared_thread_burst', TaskExecutionKind.SHARED_THREAD, 4)
    batch64 = _burst(
        'batch64_shared_async',
        TaskExecutionKind.SHARED_ASYNC,
        64,
        requires_batch_proof=True,
    )
    bursts = (iso, sh_async, sh_thread, batch64)
    wf_ok = L36WorkflowBurstObservation(
        workflow_count=10,
        promote_workflow_count=6,
        iso_workflow_count=4,
        expected_total_tasks=40,
        observed_total_tasks=40,
        wf_toxicity=0.75,
        toxic_proven_initial=True,
        toxic_proven_before_clear=True,
        pre_fault_mode_proven=True,
        post_fault_mode_proven=True,
        promote_dropped_backend_count=3,
        iso_dropped_backend_count=2,
        promote_workflows_overlapped=6,
        iso_workflows_overlapped=4,
        min_overlap_fraction=L36_MIN_WORKFLOW_OVERLAP_FRACTION,
        promote_dependents_started_after_clear=True,
        iso_dependents_started_after_clear=True,
        completed_workflows=10,
        output_mismatch_count=0,
        failed_task_count=0,
        worker_crashed_count=0,
        max_task_attempts=1,
        worker_running_after=True,
    )

    # Empty bursts or missing workflow burst -> NOT_EXERCISED.
    assert decide_l36_verdict(L36Observation((), wf_ok)).verdict is Verdict.NOT_EXERCISED
    assert decide_l36_verdict(L36Observation(bursts, None)).verdict is Verdict.NOT_EXERCISED

    # All task bursts and workflow burst proven and healthy -> GREEN.
    green = decide_l36_verdict(L36Observation(bursts, wf_ok))
    assert green.verdict is Verdict.GREEN
    assert green.fault_proof is not None
    assert 'SHARED_ASYNCx64' in green.fault_proof
    assert 'SHARED_THREADx4' in green.fault_proof
    assert 'overlapped=32/64' in green.fault_proof
    assert 'max_batch=12' in green.fault_proof
    assert 'toxicity=0.75' in green.fault_proof
    assert 'promote_overlapped=6/6' in green.fault_proof
    assert 'iso_overlapped=4/4' in green.fault_proof
    assert 'no_dep_start_in_window=True' in green.fault_proof

    # Missing toxic/mode/marker/spread/backend-drop/overlap/batch proof on task bursts -> INCONCLUSIVE.
    assert decide_l36_verdict(
        L36Observation((replace(iso, toxic_proven_initial=False), sh_async), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(iso, toxic_proven_after_returning=False), sh_async), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(iso, toxic_proven_before_clear=False), sh_async), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(sh_async, mode_proven=False), iso), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(batch64, marker_ids_match_sent=False),), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(batch64, returning_spread_ms=1_500.0),), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(iso, dropped_backend_count=0),), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    # Below minimum overlapped fraction (1/4 < 50%, 31/64 < 50%) -> INCONCLUSIVE.
    assert decide_l36_verdict(
        L36Observation((replace(iso, tasks_committed_in_window=1),), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation((replace(batch64, tasks_committed_in_window=31),), wf_ok),
    ).verdict is Verdict.INCONCLUSIVE
    # batch64 without multi-row warmup or multi-row in-window commit -> INCONCLUSIVE.
    assert decide_l36_verdict(
        L36Observation(
            (replace(batch64, warmup_max_same_commit_batch=L36_MIN_BATCH_COALESCED_ROWS - 1),),
            wf_ok,
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(
            (replace(batch64, max_same_commit_batch_in_window=L36_MIN_BATCH_COALESCED_ROWS - 1),),
            wf_ok,
        ),
    ).verdict is Verdict.INCONCLUSIVE

    # Missing toxic/mode/backend-drop/overlap/no-start-in-window on workflow burst -> INCONCLUSIVE.
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, toxic_proven_initial=False)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, toxic_proven_before_clear=False)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, pre_fault_mode_proven=False)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, post_fault_mode_proven=False)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, promote_dropped_backend_count=0)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, iso_dropped_backend_count=0)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, promote_workflows_overlapped=2)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, iso_workflows_overlapped=1)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, promote_dependents_started_after_clear=False)),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, iso_dependents_started_after_clear=False)),
    ).verdict is Verdict.INCONCLUSIVE

    # Overlap MUST be checked BEFORE RED: failures without proven overlap -> INCONCLUSIVE, never RED.
    assert decide_l36_verdict(
        L36Observation(
            (replace(iso, tasks_committed_in_window=0, completed_count=3, failed_count=1, worker_crashed_count=1),),
            wf_ok,
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(
            (replace(batch64, max_same_commit_batch_in_window=1, failed_count=1, worker_crashed_count=1),),
            wf_ok,
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(
            bursts,
            replace(wf_ok, promote_workflows_overlapped=0, completed_workflows=9, failed_task_count=1, worker_crashed_count=1),
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l36_verdict(
        L36Observation(
            bursts,
            replace(wf_ok, promote_dependents_started_after_clear=False, completed_workflows=9, failed_task_count=1),
        ),
    ).verdict is Verdict.INCONCLUSIVE

    # Proven overlap + any product failure (including isolated completed != batch or failed > 0) -> RED.
    assert decide_l36_verdict(
        L36Observation((replace(iso, completed_count=3),), wf_ok),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation((replace(iso, failed_count=1),), wf_ok),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation((replace(iso, worker_crashed_count=1),), wf_ok),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation((replace(sh_thread, payload_mismatch_count=1),), wf_ok),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation((replace(batch64, max_attempts=2),), wf_ok),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation((replace(iso, worker_running_after=False),), wf_ok),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, completed_workflows=9)),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, failed_task_count=1)),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, observed_total_tasks=41)),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, output_mismatch_count=1)),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(
            bursts,
            replace(
                wf_ok,
                completed_workflows=9,
                observed_total_tasks=39,
                failed_task_count=1,
                worker_crashed_count=1,
                post_fault_mode_proven=False,
            ),
        ),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, max_task_attempts=2)),
    ).verdict is Verdict.RED
    assert decide_l36_verdict(
        L36Observation(bursts, replace(wf_ok, worker_running_after=False)),
    ).verdict is Verdict.RED


def test_l36_public_timestamp_overlap_helpers() -> None:
    from types import SimpleNamespace

    from faults.tier1.harness.l36_helpers import (
        check_iso_dependents_started_after_clear,
        check_promote_dependents_started_after_clear,
        count_iso_workflows_overlapped,
        count_promote_workflows_overlapped,
        count_tasks_committed_in_window,
        index_workflow_task_details,
        max_same_commit_batch,
    )

    def _dt(ts: float) -> datetime:
        return datetime.fromtimestamp(ts, tz=timezone.utc)

    def _td(
        *,
        completed: float | None = None,
        enqueued: float | None = None,
        started: float | None = None,
        wf_id: str | None = None,
        node_idx: int | None = None,
        attempts: int = 1,
    ) -> Any:
        return SimpleNamespace(
            workflow_id=wf_id,
            workflow_node_index=node_idx,
            task_row=SimpleNamespace(
                completed_at=_dt(completed) if completed is not None else None,
                enqueued_at=_dt(enqueued) if enqueued is not None else None,
                started_at=_dt(started) if started is not None else None,
            ),
            attempts=[SimpleNamespace(attempt=i + 1) for i in range(attempts)],
        )

    # Task window + batch coalescing counts.
    t0, t1 = 1_700_000_000.0, 1_700_000_001.5
    details = [
        _td(completed=t0 - 0.1),
        _td(completed=t0 + 0.2),
        _td(completed=t0 + 0.5),
        _td(completed=t0 + 0.5),
        _td(completed=t0 + 0.5),
        _td(completed=t1 + 0.2),
    ]
    assert count_tasks_committed_in_window(details, start_wall=t0, end_wall=t1) == 4
    assert max_same_commit_batch(details, start_wall=t0, end_wall=t1) == 3
    assert max_same_commit_batch(details) == 3

    # Workflow promote + iso overlap and post-clear start checks.
    wf_p = SimpleNamespace(
        run=SimpleNamespace(workflow_id='wf-p'),
        nodes=[
            SimpleNamespace(node_id='step_a', node_index=0, completed_at=_dt(t0 + 0.3)),
            SimpleNamespace(node_id='step_b', node_index=1, completed_at=_dt(t1 + 0.5)),
            SimpleNamespace(node_id='step_c', node_index=2, completed_at=_dt(t1 + 0.6)),
            SimpleNamespace(node_id='step_d', node_index=3, completed_at=_dt(t1 + 0.9)),
        ],
    )
    wf_i = SimpleNamespace(
        run=SimpleNamespace(workflow_id='wf-i'),
        nodes=[
            SimpleNamespace(node_id='step_a', node_index=0, completed_at=_dt(t0 - 0.5)),
            SimpleNamespace(node_id='step_b', node_index=1, completed_at=_dt(t0 + 0.4)),
            SimpleNamespace(node_id='step_c', node_index=2, completed_at=_dt(t1 + 0.2)),
            SimpleNamespace(node_id='step_d', node_index=3, completed_at=_dt(t1 + 0.7)),
        ],
    )
    wf_tasks = index_workflow_task_details(
        [
            _td(wf_id='wf-p', node_idx=1, enqueued=t0 + 0.31, started=t1 + 0.1, attempts=1),
            _td(wf_id='wf-p', node_idx=2, enqueued=t0 + 0.31, started=t1 + 0.2, attempts=1),
            _td(wf_id='wf-i', node_idx=3, enqueued=t1 + 0.3, started=t1 + 0.4, attempts=1),
        ],
    )
    assert count_promote_workflows_overlapped([wf_p], wf_tasks, start_wall=t0, end_wall=t1) == 1
    assert count_iso_workflows_overlapped([wf_i], start_wall=t0, end_wall=t1) == 1
    markers_ok = {
        ('wf_p', 'B'): {'ts_wall': t1 + 0.15},
        ('wf_p', 'C'): {'ts_wall': t1 + 0.25},
    }
    assert check_promote_dependents_started_after_clear(
        [('wf_p', wf_p)],
        wf_tasks,
        markers_ok,
        clear_wall=t1,
    )
    # Marker inside window -> False.
    assert not check_promote_dependents_started_after_clear(
        [('wf_p', wf_p)],
        wf_tasks,
        {('wf_p', 'B'): {'ts_wall': t1 - 0.05}, ('wf_p', 'C'): {'ts_wall': t1 + 0.25}},
        clear_wall=t1,
    )
    assert check_iso_dependents_started_after_clear([wf_i], wf_tasks, clear_wall=t1)
    assert not check_iso_dependents_started_after_clear(
        [wf_i],
        {('wf-i', 3): _td(wf_id='wf-i', node_idx=3, enqueued=t1 - 0.1, started=t1 + 0.4, attempts=1)},
        clear_wall=t1,
    )


# --------------------------------------------------------------------------- #
# Invariants 1, 2, 4, 5, 6 unit tests
# --------------------------------------------------------------------------- #


def test_inv1_evaluator_catches_duplicates_and_missing_history() -> None:
    assert evaluate_inv1_task_counts(
        duplicate_history_counts=[],
        both_live_and_history_ids=[],
        expected_counts=[('t1', 0, 1)],
    ) == []
    violations = evaluate_inv1_task_counts(
        duplicate_history_counts=[('t1', 2)],
        both_live_and_history_ids=['t2'],
        expected_counts=[('t3', 1, 0)],
    )
    assert len(violations) == 4


def test_inv2_retries_transient_db_errors_and_raises_harness_check_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    async def _always_db_fail(_app: Any, _tid: UUID) -> Any:
        nonlocal calls
        calls += 1
        return Err(
            MonitoringQueryDatabaseOperationFailed(
                message='connection reset',
                retryable=True,
                cause=RuntimeError('connection reset'),
            ),
        )

    monkeypatch.setattr(inv_mod, 'get_task_detail', _always_db_fail)
    with pytest.raises(HarnessCheckError, match='failed after 3 attempts'):
        asyncio.run(
            inv_mod._get_task_detail_with_retry(
                app=None,  # type: ignore[arg-type]
                task_id=uuid4(),
                max_attempts=3,
                retry_delay_s=0.0,
            ),
        )
    assert calls == 3


def test_inv4_evaluator_enforces_strict_workflow_consistency() -> None:
    assert evaluate_inv4_workflows(
        non_terminal_nodes_of_terminal_wfs=[],
        active_runs_with_all_terminal_nodes=[],
        expected_workflow_ids=['w1'],
        seen_workflow_statuses={'w1': 'COMPLETED'},
        unresolved_phase2_rows=[],
        recovery_failure_rows=[],
    ) == []
    violations = evaluate_inv4_workflows(
        non_terminal_nodes_of_terminal_wfs=[('w1', 'CANCELLED', 'n1', 0, 'RUNNING')],
        active_runs_with_all_terminal_nodes=['w2'],
        expected_workflow_ids=['w3', 'w4'],
        seen_workflow_statuses={'w3': 'ACTIVE'},
        unresolved_phase2_rows=[('w3', 't9', 2)],
        recovery_failure_rows=[('w3', 'err', 3)],
    )
    assert len(violations) == 6


def test_inv4_reads_graph_runs_and_skips_awaiting_build_runs() -> None:
    assert "w.form = 'GRAPH'" in INV4_GRAPH_RUN_FILTER
    assert "w.build_stage IS DISTINCT FROM 'AWAITING_BUILD'" in INV4_GRAPH_RUN_FILTER


def test_inv5_exit_codes_exclude_82_and_enforce_per_context_expectations() -> None:
    assert 82 not in DOCUMENTED_WORKER_EXIT_CODES
    assert 2 not in FAIL_CLOSED_EXIT_CODES
    assert CLEAN_STOP_EXIT_CODES == frozenset({0})
    assert FAIL_CLOSED_EXIT_CODES == frozenset({1, 77, 79})

    valid = [
        WorkerExitObservation('worker', 0, ExitExpectation.CLEAN_STOP),
        *[
            WorkerExitObservation('worker', code, ExitExpectation.FAIL_CLOSED)
            for code in sorted(FAIL_CLOSED_EXIT_CODES)
        ],
        WorkerExitObservation('worker', SIGKILL_EXIT_CODE, ExitExpectation.INJECTED_SIGKILL),
    ]
    assert check_worker_exits(valid) == []

    # Exit 82, 2, 139, and clean-stop 0 where FAIL_CLOSED expected all fail.
    invalid = [
        WorkerExitObservation('worker', 82, ExitExpectation.CLEAN_OR_FAIL_CLOSED),
        WorkerExitObservation('worker', 2, ExitExpectation.CLEAN_OR_FAIL_CLOSED),
        WorkerExitObservation('worker', 0, ExitExpectation.FAIL_CLOSED),
        WorkerExitObservation('worker', 1, ExitExpectation.CLEAN_STOP),
        WorkerExitObservation('worker', 139, ExitExpectation.CLEAN_OR_FAIL_CLOSED),
        WorkerExitObservation('worker', 0, ExitExpectation.INJECTED_SIGKILL),
    ]
    violations = check_worker_exits(invalid)
    assert len(violations) == 6


def test_inv6_evaluator_checks_keyed_replay_and_public_schedules() -> None:
    now = datetime.now(timezone.utc)
    tid = uuid4()
    sched = ScheduleStateInfo(
        schedule_name='nightly',
        last_run_at=now,
        next_run_at=now,
        last_task_id=tid,
        run_count=1,
        updated_at=now,
    )
    assert evaluate_inv6_keyed_and_schedules(
        keyed_results=[('k1', ('t1', 't1'), 't1')],
        schedules=[sched],
        existing_schedule_task_ids=frozenset({str(tid)}),
    ) == []

    violations = evaluate_inv6_keyed_and_schedules(
        keyed_results=[
            ('k_dup', ('t1', 't2'), None),
            ('k_replay_mismatch', ('t1',), 't9'),
        ],
        schedules=[sched],
        existing_schedule_task_ids=frozenset(),
    )
    assert len(violations) == 3


# --------------------------------------------------------------------------- #
# Hook & verify_and_record tests
# --------------------------------------------------------------------------- #


class _StubDocker:
    def inspect(self, _svc: str) -> Any:
        raise AssertionError('inspect not expected')

    def diagnostic_logs(self, _svc: str, **_kwargs: Any) -> str:
        return ''


def test_record_pytest_outcome_classifies_skip_setup_and_post_fault(tmp_path: Path) -> None:
    from faults.tier1.app.config import load_profile_timing
    from faults.tier1.tests.conftest import FaultEnv, record_pytest_outcome

    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    env = FaultEnv(
        docker=_StubDocker(),  # type: ignore[arg-type]
        toxiproxy=None,  # type: ignore[arg-type]
        direct_db_url='postgresql://unused/unused',
        producer_proxy_db_url='postgresql://unused/unused',
        timing=load_profile_timing('fast'),
        reporter=reporter,
        shared_dir=tmp_path / 'shared',
        assert_all_green=False,
    )

    # Skipped -> NOT_EXERCISED
    record_pytest_outcome(
        env,
        row_id='L6',
        item_name='test_l06',
        when='setup',
        failed=False,
        skipped=True,
        reason='missing cgroup swap=0',
        duration_s=0.1,
    )
    assert reporter._rows['L6'].verdict is Verdict.NOT_EXERCISED

    # Pre-injection failure -> SETUP_FAILED
    record_pytest_outcome(
        env,
        row_id='L1',
        item_name='test_l01',
        when='call',
        failed=True,
        skipped=False,
        reason='toxiproxy unreachable',
        duration_s=1.2,
    )
    assert reporter._rows['L1'].verdict is Verdict.SETUP_FAILED

    # Post-injection failure -> RED with fault_proof
    env.mark_fault_injected('L2 SIGKILL')
    record_pytest_outcome(
        env,
        row_id='L2',
        item_name='test_l02',
        when='call',
        failed=True,
        skipped=False,
        reason='task timed out recovering',
        duration_s=10.5,
    )
    assert reporter._rows['L2'].verdict is Verdict.RED
    assert reporter._rows['L2'].fault_proof == 'fault_injected:L2 SIGKILL'


def test_verify_and_record_downgrades_to_red_on_invariant_violation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faults.tier1.app.config import load_profile_timing
    from faults.tier1.tests import conftest as conftest_mod
    from faults.tier1.tests.conftest import FaultEnv

    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    env = FaultEnv(
        docker=_StubDocker(),  # type: ignore[arg-type]
        toxiproxy=None,  # type: ignore[arg-type]
        direct_db_url='postgresql://unused/unused',
        producer_proxy_db_url='postgresql://unused/unused',
        timing=load_profile_timing('fast'),
        reporter=reporter,
        shared_dir=tmp_path / 'shared',
        assert_all_green=False,
    )

    async def _failing_invariants(*_args: Any, **_kwargs: Any) -> InvariantReport:
        return InvariantReport(violations=['INV-1 duplicate history row'])

    monkeypatch.setattr(conftest_mod, 'check_all_invariants', _failing_invariants)

    rec = _make_record(Verdict.GREEN, fault_proof='proxy_cut=True')
    with pytest.raises(AssertionError, match='violated shared invariants'):
        asyncio.run(env.verify_and_record(rec))
    assert reporter._rows['L1'].verdict is Verdict.RED
    assert not reporter._rows['L1'].invariants_ok

    # Unproven / INCONCLUSIVE row must NOT be forced to RED or given a fabricated fault_proof.
    inc_rec = _make_record(Verdict.INCONCLUSIVE, fault_proof=None)
    inc_rec.row = 'L36'
    with pytest.raises(AssertionError, match='violated shared invariants'):
        asyncio.run(env.verify_and_record(inc_rec))
    assert reporter._rows['L36'].verdict is Verdict.INCONCLUSIVE
    assert reporter._rows['L36'].fault_proof is None
    assert not reporter._rows['L36'].invariants_ok


def test_ensure_postgres_unpaused_handles_state_and_raises_named_error() -> None:
    from types import SimpleNamespace

    from faults.tier1.tests.conftest import PostgresUnpauseError, _ensure_postgres_unpaused

    class _DockerStub:
        def __init__(
            self,
            *,
            paused: bool = False,
            inspect_err: Exception | None = None,
            unpause_err: Exception | None = None,
        ) -> None:
            self._paused = paused
            self._inspect_err = inspect_err
            self._unpause_err = unpause_err
            self.unpaused_services: list[str] = []

        def inspect(self, _svc: str) -> Any:
            if self._inspect_err is not None:
                raise self._inspect_err
            return SimpleNamespace(paused=self._paused)

        def unpause(self, svc: str) -> None:
            if self._unpause_err is not None:
                raise self._unpause_err
            self.unpaused_services.append(svc)

    # Not paused -> no unpause call.
    running_docker = _DockerStub(paused=False)
    _ensure_postgres_unpaused(running_docker, phase='test_setup')  # type: ignore[arg-type]
    assert running_docker.unpaused_services == []

    # Paused -> unpauses postgres.
    paused_docker = _DockerStub(paused=True)
    _ensure_postgres_unpaused(paused_docker, phase='test_teardown')  # type: ignore[arg-type]
    assert paused_docker.unpaused_services == ['postgres']

    # Inspect error -> named PostgresUnpauseError with subject, phase, and chained cause.
    cause_inspect = RuntimeError('docker socket closed')
    with pytest.raises(PostgresUnpauseError, match=r"postgres.*session_setup") as exc_info:
        _ensure_postgres_unpaused(
            _DockerStub(inspect_err=cause_inspect),  # type: ignore[arg-type]
            phase='session_setup',
        )
    assert exc_info.value.__cause__ is cause_inspect

    # Unpause error -> named PostgresUnpauseError with subject, phase, and chained cause.
    cause_unpause = RuntimeError('container not paused')
    with pytest.raises(PostgresUnpauseError, match=r"postgres.*session_teardown") as exc_info2:
        _ensure_postgres_unpaused(
            _DockerStub(paused=True, unpause_err=cause_unpause),  # type: ignore[arg-type]
            phase='session_teardown',
        )
    assert exc_info2.value.__cause__ is cause_unpause


# --------------------------------------------------------------------------- #
# Static black-box guard across tests/ (incl. conftest.py) and harness/
# --------------------------------------------------------------------------- #


def test_black_box_static_guard_forbids_log_strings_and_custom_decoders() -> None:
    forbidden_everywhere = (
        '.logs(',
        'decode_attempt_snapshot',
        'wait_for_tasks_terminal',
        'wait_for_workflows_terminal',
        'wait_for_worker_hostname_in_states',
        'fetch_history_rows',
        'fetch_task_ids_by_name',
        'horsies_key_reservations',
        'idempotency_key_digest',
        'horsies_schedule_slot_task_id',
        'horsies_schedule_state',
    )
    targets = [
        *sorted(TESTS_DIR.glob('*.py')),
        *sorted(HARNESS_DIR.glob('*.py')),
    ]
    assert len(targets) >= 15
    for path in targets:
        text = path.read_text(encoding='utf-8')
        for token in forbidden_everywhere:
            if token == 'horsies_schedule_state' and path.name == 'db.py':
                # Allowed only inside the TRUNCATE list and the rewind column drops
                # (DDL of the migrations that the L22/L23 rewind replays); never a row query.
                non_truncate = text.split('def fetch_live_finalizing_at_set', 1)[-1]
                rewind_start = non_truncate.find('REWIND_DROP_COLUMNS')
                rewind_end = non_truncate.find('\n)\n', rewind_start)
                outside_rewind = (
                    non_truncate[:rewind_start] + non_truncate[rewind_end:]
                    if rewind_start != -1 and rewind_end != -1
                    else non_truncate
                )
                assert token not in outside_rewind, f'{path.name} must not query {token!r}'
                assert not re.search(
                    r'\b(?:FROM|JOIN|UPDATE|INTO)\s+horsies_schedule_state\b',
                    text,
                    re.IGNORECASE,
                ), f'{path.name} must never query rows of {token!r}'
                continue
            if token == 'horsies_key_reservations' and path.name == 'db.py':
                # Allowed only in TRUNCATE and ONLINE_DDL_LOCK_TARGET_TABLE (LOCK TABLE ...
                # IN ACCESS SHARE MODE and pg_locks to_regclass for L23); zero row reads/writes.
                non_truncate = text.split('def fetch_live_finalizing_at_set', 1)[-1]
                assert token not in non_truncate, f'{path.name} must not query {token!r}'
                assert not re.search(
                    r'\b(?:FROM|JOIN|UPDATE|INTO)\s+horsies_key_reservations\b',
                    text,
                    re.IGNORECASE,
                ), f'{path.name} must never query rows of {token!r}'
                assert text.count(token) == 2, (
                    f'{path.name} may reference {token!r} only in ONLINE_DDL_LOCK_TARGET_TABLE '
                    f'and truncate_all (found {text.count(token)} occurrences)'
                )
                continue
            assert token not in text, f'{path.relative_to(REPO_ROOT)} must not use {token!r}'

    # diagnostic_logs is allowed ONLY in docker_ctl.py and conftest.py (artifact capture / error msg)
    for path in targets:
        if path.name in ('docker_ctl.py', 'conftest.py'):
            continue
        assert 'diagnostic_logs' not in path.read_text(encoding='utf-8'), (
            f'{path.relative_to(REPO_ROOT)} must not read container logs'
        )


def test_l37_verdict_and_client_mode_marker_helpers() -> None:
    import re
    import struct

    from faults.tier1.app import instance
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING, FAST_TIMING
    from faults.tier1.harness.docker_ctl import _demux_docker_streams
    from faults.tier1.harness.invariants import evaluate_client_inv2_details
    from faults.tier1.harness.report import DOC_LIMIT_REF_RE
    from faults.tier1.harness.verdicts import (
        L2_DOC_LIMIT_REF,
        L5_DOC_LIMIT_REF,
        RUST_SEAT_THREAD_NAME,
        L2Observation,
        L3Observation,
        L3StartReplyObservation,
        L5Observation,
        L5SubcaseObservation,
        L37Client,
        L37ClientSuiteObservation,
        L37Observation,
        TaskExecutionKind,
        client_execution_mode_matches_marker,
        decide_l37_verdict,
    )

    # Docker stream demux separates stdout (1) and stderr (2) cleanly.
    stdout_payload = b'{"ok":true}\n'
    stderr_payload = b'INFO worker log\n'
    framed = (
        struct.pack('>B3sI', 2, b'\x00\x00\x00', len(stderr_payload))
        + stderr_payload
        + struct.pack('>B3sI', 1, b'\x00\x00\x00', len(stdout_payload))
        + stdout_payload
    )
    out_s, err_s = _demux_docker_streams(framed)
    assert out_s == '{"ok":true}\n'
    assert err_s == 'INFO worker log\n'

    # Unknown / non-enum client rejected.
    assert not client_execution_mode_matches_marker(
        'python',  # type: ignore[arg-type]
        TaskExecutionKind.ISOLATED,
        {'mode_tag': 'ISOLATED', 'body_kind': 'blocking', 'has_running_loop': True, 'thread_name': 't'},
        'ISOLATED',
    )

    # Rust execution mode markers.
    assert client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.ISOLATED,
        {
            'mode_tag': 'ISOLATED',
            'body_kind': 'blocking',
            'has_running_loop': True,
            'thread_name': 'tokio-runtime-worker',
        },
        'ISOLATED',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.ISOLATED,
        {
            'mode_tag': 'ISOLATED',
            'body_kind': 'async',
            'has_running_loop': True,
            'thread_name': 'tokio-runtime-worker',
        },
        'ISOLATED',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.ISOLATED,
        {
            'mode_tag': 'ISOLATED',
            'body_kind': 'blocking',
            'has_running_loop': False,
            'thread_name': 'tokio-runtime-worker',
        },
        'ISOLATED',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.ISOLATED,
        {
            'mode_tag': 'ISOLATED',
            'body_kind': 'blocking',
            'has_running_loop': True,
            'thread_name': '',
        },
        'ISOLATED',
    )
    assert client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.SHARED_ASYNC,
        {
            'mode_tag': 'SHARED_ASYNC',
            'body_kind': 'async',
            'has_running_loop': True,
            'thread_name': 'tokio-runtime-worker',
        },
        'SHARED_ASYNC',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.SHARED_ASYNC,
        {
            'mode_tag': 'SHARED_ASYNC',
            'body_kind': 'async',
            'has_running_loop': False,
            'thread_name': 'tokio-runtime-worker',
        },
        'SHARED_ASYNC',
    )
    assert client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.SHARED_THREAD,
        {
            'mode_tag': 'SHARED_THREAD',
            'body_kind': 'blocking',
            'has_running_loop': False,
            'thread_name': RUST_SEAT_THREAD_NAME,
        },
        'SHARED_THREAD',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.SHARED_THREAD,
        {
            'mode_tag': 'SHARED_THREAD',
            'body_kind': 'blocking',
            'has_running_loop': False,
            'thread_name': 'wrong-thread',
        },
        'SHARED_THREAD',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.SHARED_THREAD,
        {
            'mode_tag': 'SHARED_THREAD',
            'body_kind': 'blocking',
            'has_running_loop': True,
            'thread_name': RUST_SEAT_THREAD_NAME,
        },
        'SHARED_THREAD',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.RUST,
        TaskExecutionKind.SHARED_THREAD,
        {
            'mode_tag': 'SHARED_THREAD',
            'body_kind': 'blocking',
            'has_running_loop': False,
            'thread_name': RUST_SEAT_THREAD_NAME,
        },
        'ISOLATED',
    )

    # TypeScript execution mode markers (worker_threads check for SHARED_THREAD + bool thread_id guard).
    assert client_execution_mode_matches_marker(
        L37Client.TYPESCRIPT,
        TaskExecutionKind.ISOLATED,
        {'mode_tag': 'ISOLATED', 'is_main_thread': True, 'thread_id': 0},
        'ISOLATED',
    )
    assert client_execution_mode_matches_marker(
        L37Client.TYPESCRIPT,
        TaskExecutionKind.SHARED_ASYNC,
        {'mode_tag': 'SHARED_ASYNC', 'is_main_thread': True, 'thread_id': 0},
        'SHARED_ASYNC',
    )
    assert client_execution_mode_matches_marker(
        L37Client.TYPESCRIPT,
        TaskExecutionKind.SHARED_THREAD,
        {'mode_tag': 'SHARED_THREAD', 'is_main_thread': False, 'thread_id': 2},
        'SHARED_THREAD',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.TYPESCRIPT,
        TaskExecutionKind.SHARED_THREAD,
        {'mode_tag': 'SHARED_THREAD', 'is_main_thread': True, 'thread_id': 0},
        'SHARED_THREAD',
    )
    assert not client_execution_mode_matches_marker(
        L37Client.TYPESCRIPT,
        TaskExecutionKind.SHARED_THREAD,
        {'mode_tag': 'SHARED_THREAD', 'is_main_thread': False, 'thread_id': True},
        'SHARED_THREAD',
    )

    # Pure INV-2 client detail validation.
    assert evaluate_client_inv2_details(
        client_label='rust',
        expected_task_ids=['t1', 't2'],
        public_details_by_id={
            't1': {'max_retries': 0, 'attempts': [{'attempt': 1}]},
            't2': {'max_retries': 1, 'attempts': [{'attempt': 1}, {'attempt': 2}]},
        },
    ) == []
    inv2_bad = evaluate_client_inv2_details(
        client_label='ts',
        expected_task_ids=['missing', 'malformed', 'bad_entry', 'too_many', 'gap'],
        public_details_by_id={
            'missing': None,
            'malformed': {'max_retries': True, 'attempts': []},
            'bad_entry': {'max_retries': 1, 'attempts': [{'attempt': '1'}]},
            'too_many': {'max_retries': 0, 'attempts': [{'attempt': 1}, {'attempt': 2}]},
            'gap': {'max_retries': 2, 'attempts': [{'attempt': 1}, {'attempt': 3}]},
        },
    )
    assert len(inv2_bad) == 5

    # L37 verdict aggregation across clients and L2/L3/L3-start/L5.
    assert decide_l37_verdict(L37Observation(suites=())).verdict is Verdict.NOT_EXERCISED

    l2_amber = L2Observation(
        once_hit_before_commit=True,
        retry_hit_before_commit=True,
        once_kill_exit_code=137,
        retry_kill_exit_code=137,
        once_status='FAILED',
        once_error_code='WORKER_CRASHED',
        retry_status='COMPLETED',
        retry_attempts=(1, 2),
        retry_fenced_commits=1,
    )
    l3_green = L3Observation(
        total_tasks=20,
        completed_tasks=20,
        worker_running=True,
        reset_toxic_proven=True,
        orphaned_claimed_count=4,
        multi_claim_reclaim_count=4,
        min_reclaim_delay_s=4.2,
        reclaim_floor_s=3.5,
        unstarted_crashed_count=0,
        dropped_backend_count=2,
    )
    l3_red = replace(l3_green, completed_tasks=18, unstarted_crashed_count=2)
    l3_not_ex = replace(l3_green, orphaned_claimed_count=0, multi_claim_reclaim_count=0)
    l3_start_green = L3StartReplyObservation(
        total_tasks=20,
        completed_tasks=20,
        worker_running=True,
        reset_toxic_proven=True,
        dropped_backend_count=2,
        metrics_scraped=True,
        unstarted_released_from_running_delta=2,
        unstarted_released_from_claimed_delta=0,
        multi_claim_completed_count=2,
        extra_claims_on_completed_tasks=2,
        single_attempt_completed_count=20,
        unstarted_crashed_count=0,
        double_body_run_count=0,
    )
    l3_start_red = replace(
        l3_start_green,
        completed_tasks=18,
        unstarted_released_from_running_delta=0,
        unstarted_crashed_count=2,
    )
    l5_sub_amber = L5SubcaseObservation(
        case_id='isolated_retryable',
        execution_mode=TaskExecutionKind.ISOLATED,
        retryable=True,
        mode_proven=True,
        child_running_while_stopped=True,
        attempt2_entry_seen=True,
        attempt2_distinct_host=True,
        attempt2_token_strictly_greater=True,
        status='COMPLETED',
        error_code=None,
        post_sigcont_status='COMPLETED',
        post_sigcont_attempts=(1, 2),
        attempts=(1, 2),
        committed_attempts=(2,),
        refused_attempts=(1,),
        unfenced_attempts=(2, 1),
        attempt1_finished_while_parent_stopped=True,
        attempt1_resumed_while_parent_stopped=True,
    )
    l5_amber = L5Observation(
        parent_stopped_proven=True,
        post_sigcont_worker_running=False,
        post_sigcont_worker_exit_code=79,
        subcases=(l5_sub_amber,),
    )

    rust_ok = L37ClientSuiteObservation(
        client=L37Client.RUST,
        l2=l2_amber,
        l3=l3_green,
        l3_start=l3_start_green,
        l5=l5_amber,
    )
    ts_ok = L37ClientSuiteObservation(
        client=L37Client.TYPESCRIPT,
        l2=l2_amber,
        l3=l3_green,
        l3_start=l3_start_green,
        l5=l5_amber,
    )

    # All AMBER + GREEN -> AMBER preserving BOTH L2 and L5 doc_limit_refs.
    dec_amber = decide_l37_verdict(L37Observation(suites=(rust_ok, ts_ok)))
    assert dec_amber.verdict is Verdict.AMBER
    assert dec_amber.fault_proof is not None and 'rust_l2=AMBER' in dec_amber.fault_proof
    assert dec_amber.doc_limit_ref is not None and DOC_LIMIT_REF_RE.fullmatch(dec_amber.doc_limit_ref)
    assert dec_amber.all_doc_limit_refs == (L2_DOC_LIMIT_REF, L5_DOC_LIMIT_REF)

    # Any RED overrides AMBER/GREEN and also overrides INCONCLUSIVE (RED wins).
    ts_red = replace(ts_ok, l3=l3_red)
    dec_red = decide_l37_verdict(L37Observation(suites=(rust_ok, ts_red)))
    assert dec_red.verdict is Verdict.RED
    assert dec_red.fault_proof is not None and 'typescript_l3_claim=RED' in dec_red.fault_proof

    ts_start_red = replace(ts_ok, l3_start=l3_start_red)
    assert decide_l37_verdict(L37Observation(suites=(rust_ok, ts_start_red))).verdict is Verdict.RED

    rust_inc = replace(rust_ok, l2=replace(l2_amber, once_hit_before_commit=False))
    assert decide_l37_verdict(L37Observation(suites=(rust_inc, ts_red))).verdict is Verdict.RED

    # SETUP_FAILED beats INCONCLUSIVE and AMBER, loses to RED.
    rust_setup = replace(rust_ok, setup_failed=True)
    assert decide_l37_verdict(L37Observation(suites=(rust_setup, ts_ok))).verdict is Verdict.SETUP_FAILED
    assert decide_l37_verdict(L37Observation(suites=(rust_setup, ts_red))).verdict is Verdict.RED

    # INCONCLUSIVE without RED or SETUP_FAILED -> INCONCLUSIVE.
    assert decide_l37_verdict(L37Observation(suites=(rust_inc, ts_ok))).verdict is Verdict.INCONCLUSIVE

    # Sub-verdict NOT_EXERCISED without RED/SETUP_FAILED/INCONCLUSIVE -> NOT_EXERCISED.
    rust_not_ex = replace(rust_ok, l3=l3_not_ex)
    assert decide_l37_verdict(L37Observation(suites=(rust_not_ex, ts_ok))).verdict is Verdict.NOT_EXERCISED

    # Fast-profile and shared-timeout parity across Python, Rust, and TypeScript clients.
    rust_src = (REPO_ROOT / 'faults' / 'tier1' / 'clients' / 'rust' / 'src' / 'lib.rs').read_text(
        encoding='utf-8',
    )
    ts_src = (REPO_ROOT / 'faults' / 'tier1' / 'clients' / 'typescript' / 'app.ts').read_text(
        encoding='utf-8',
    )

    def _extract_int(src: str, pattern: str) -> int:
        m = re.search(pattern, src)
        assert m is not None, f'pattern {pattern!r} not found'
        return int(m.group(1).replace('_', ''))

    # Shared task timeout parity (> default-bounds L5 hold window 420 s).
    expected_l5_timeout_ms = instance.L5_SHARED_TIMEOUT_MS
    assert expected_l5_timeout_ms == 600_000
    assert expected_l5_timeout_ms > int((DEFAULT_BOUNDS_TIMING.running_stale_s + 120.0) * 1_000)
    assert _extract_int(rust_src, r'L5_SHARED_TIMEOUT_MS:\s*u64\s*=\s*([0-9_]+)') == expected_l5_timeout_ms
    assert len(re.findall(r'timeout_ms\s*=\s*600_000', rust_src)) == 2
    assert _extract_int(ts_src, r'L5_SHARED_TIMEOUT_MS\s*=\s*([0-9_]+)') == expected_l5_timeout_ms

    # Fast-profile RecoveryConfig + claim + notify + outage tolerance parity.
    rust_fast_checks = {
        r'claim_lease_ms\s*=\s*Some\(([0-9_]+)\)': FAST_TIMING.claim_lease_ms,
        r'max_claim_renew_age_ms\s*=\s*([0-9_]+)': FAST_TIMING.max_claim_renew_age_ms,
        r'runner_heartbeat_interval_ms:\s*([0-9_]+)': FAST_TIMING.runner_heartbeat_interval_ms,
        r'claimer_heartbeat_interval_ms:\s*([0-9_]+)': FAST_TIMING.claimer_heartbeat_interval_ms,
        r'running_stale_threshold_ms:\s*([0-9_]+)': FAST_TIMING.running_stale_threshold_ms,
        r'finalizing_stale_threshold_ms:\s*([0-9_]+)': FAST_TIMING.finalizing_stale_threshold_ms,
        r'claimed_stale_threshold_ms:\s*([0-9_]+)': FAST_TIMING.claimed_stale_threshold_ms,
        r'check_interval_ms:\s*([0-9_]+)': FAST_TIMING.check_interval_ms,
        r'crashed_worker_recovery_grace_ms:\s*([0-9_]+)': FAST_TIMING.crashed_worker_recovery_grace_ms,
        r'worker_state_snapshot_interval_ms:\s*([0-9_]+)': FAST_TIMING.worker_state_snapshot_interval_ms,
        r'notify_poll_interval_ms\s*=\s*([0-9_]+)': FAST_TIMING.notify_poll_interval_ms,
    }
    for pat, expected in rust_fast_checks.items():
        assert _extract_int(rust_src, pat) == expected, f'Rust drift for {pat}'

    ts_fast_checks = {
        r'leaseMs:\s*([0-9_]+)': FAST_TIMING.claim_lease_ms,
        r'maxClaimRenewAgeMs:\s*([0-9_]+)': FAST_TIMING.max_claim_renew_age_ms,
        r'runnerHeartbeatIntervalMs:\s*([0-9_]+)': FAST_TIMING.runner_heartbeat_interval_ms,
        r'claimerHeartbeatIntervalMs:\s*([0-9_]+)': FAST_TIMING.claimer_heartbeat_interval_ms,
        r'runningStaleThresholdMs:\s*([0-9_]+)': FAST_TIMING.running_stale_threshold_ms,
        r'finalizingStaleThresholdMs:\s*([0-9_]+)': FAST_TIMING.finalizing_stale_threshold_ms,
        r'claimedStaleThresholdMs:\s*([0-9_]+)': FAST_TIMING.claimed_stale_threshold_ms,
        r'checkIntervalMs:\s*([0-9_]+)': FAST_TIMING.check_interval_ms,
        r'crashedWorkerRecoveryGraceMs:\s*([0-9_]+)': FAST_TIMING.crashed_worker_recovery_grace_ms,
        r'workerStateSnapshotIntervalMs:\s*([0-9_]+)': FAST_TIMING.worker_state_snapshot_interval_ms,
        r'notifyPollIntervalMs:\s*([0-9_]+)': FAST_TIMING.notify_poll_interval_ms,
    }
    for pat, expected in ts_fast_checks.items():
        assert _extract_int(ts_src, pat) == expected, f'TypeScript drift for {pat}'


@pytest.mark.parametrize(
    ('rc', 'stdout', 'expected'),
    [
        (1, '', ChildProcState.PROBE_FAILED),
        (0, 'GONE\n', ChildProcState.GONE),
        (0, '', ChildProcState.GONE),
        (0, 'Z\n', ChildProcState.STOPPED_OR_ZOMBIE),
        (0, 'T\n', ChildProcState.STOPPED_OR_ZOMBIE),
        (0, 'S\n', ChildProcState.RUNNING),
        (0, 'R\n', ChildProcState.RUNNING),
    ],
    ids=['probe_failed', 'gone', 'empty', 'zombie', 'stopped', 'sleeping', 'running'],
)
def test_classify_proc_state_sample_l40(rc: int, stdout: str, expected: ChildProcState) -> None:
    from faults.tier1.harness.docker_ctl import classify_proc_state_sample

    assert classify_proc_state_sample(rc, stdout) is expected


def test_parse_cgroup_cpu_stat() -> None:
    from faults.tier1.harness.docker_ctl import parse_cgroup_cpu_stat

    v2 = parse_cgroup_cpu_stat(
        'usage_usec 999999\nnr_periods 180\nnr_throttled 142\nthrottled_usec 8500000\n',
    )
    assert v2.nr_periods == 180
    assert v2.nr_throttled == 142
    assert v2.throttled_usec == 8_500_000
    v1 = parse_cgroup_cpu_stat('nr_periods 50\nnr_throttled 40\nthrottled_time 2500000000\n')
    assert v1.nr_periods == 50
    assert v1.nr_throttled == 40
    assert v1.throttled_usec == 2_500_000


def test_extract_exhaustion_sqlstate() -> None:
    from types import SimpleNamespace

    from faults.tier1.harness.db import (
        PG_TOO_MANY_CONNECTIONS_SQLSTATE,
        _extract_exhaustion_sqlstate,
    )

    class _WithSqlstate(RuntimeError):
        sqlstate = PG_TOO_MANY_CONNECTIONS_SQLSTATE

    class _WithDiagSqlstate(RuntimeError):
        sqlstate = None
        diag = SimpleNamespace(sqlstate=PG_TOO_MANY_CONNECTIONS_SQLSTATE)

    assert _extract_exhaustion_sqlstate(_WithSqlstate('err')) == (
        PG_TOO_MANY_CONNECTIONS_SQLSTATE,
        'sqlstate',
    )
    assert _extract_exhaustion_sqlstate(_WithDiagSqlstate('err')) == (
        PG_TOO_MANY_CONNECTIONS_SQLSTATE,
        'diag_sqlstate',
    )
    assert _extract_exhaustion_sqlstate(
        RuntimeError('FATAL: sorry, too many clients already'),
    ) == (PG_TOO_MANY_CONNECTIONS_SQLSTATE, 'message_text')
    # Bare 53300 substring without structured sqlstate or PostgreSQL message must NOT match.
    assert _extract_exhaustion_sqlstate(RuntimeError('connect to port 53300 failed')) == (
        None,
        'none',
    )
    assert _extract_exhaustion_sqlstate(RuntimeError('connection refused')) == (None, 'none')


def test_connection_exhaustion_hog_release_all_non_lossy() -> None:
    from faults.tier1.harness.db import ConnectionExhaustionHog

    class _FakeConn:
        def __init__(self, *, fail_close: bool = False) -> None:
            self.closed = False
            self._fail_close = fail_close
            self.close_called = False

        def close(self) -> None:
            self.close_called = True
            if self._fail_close:
                raise OSError('broken pipe')
            self.closed = True

    hog = ConnectionExhaustionHog('postgresql://unused')
    c0 = _FakeConn(fail_close=True)
    c1 = _FakeConn(fail_close=False)
    ctrl = _FakeConn(fail_close=False)
    hog._hog_conns = [c0, c1]  # type: ignore[assignment]
    hog._control_conn = ctrl  # type: ignore[assignment]

    with pytest.raises(RuntimeError, match='hog\\[0\\]: broken pipe'):
        hog.release_all()

    # Remaining hog and control connections were still closed and lists cleared.
    assert c0.close_called and c1.close_called and c1.closed
    assert ctrl.close_called and ctrl.closed
    assert hog._hog_conns == []
    assert hog._control_conn is None


def test_docker_ctl_cpu_quota_and_ensure_unlimited(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.docker_ctl import DockerCtl
    from faults.tier1.tests.conftest import WorkerCpuResetError, _ensure_worker_cpu_unlimited

    monkeypatch.setattr(DockerCtl, '_discover_api_prefix', lambda self: '/v1.45')
    ctl = DockerCtl(project='proj-cpu-test')
    state = {'CpuPeriod': 0, 'CpuQuota': 0}
    updates: list[dict[str, Any]] = []
    sticky_quota = {'enabled': False}

    def _fake_request_json(
        method: str,
        path: str,
        *,
        body: Any = None,
        allowed_statuses: tuple[int, ...] = (200,),
        timeout: float | None = None,
    ) -> Any:
        if method == 'GET' and path.startswith('/containers/json?'):
            return [{'Id': 'cid-worker'}]
        if method == 'GET' and path == '/containers/cid-worker/json':
            return {'HostConfig': dict(state)}
        if method == 'POST' and path == '/containers/cid-worker/update':
            updates.append(dict(body))
            if 'CpuPeriod' in body:
                state['CpuPeriod'] = body['CpuPeriod']
            if 'CpuQuota' in body and not sticky_quota['enabled']:
                state['CpuQuota'] = body['CpuQuota']
            return {}
        raise AssertionError(f'Unexpected request: {method} {path}')

    monkeypatch.setattr(ctl, '_request_json', _fake_request_json)

    applied = ctl.update_cpu_quota('worker', cpu_period=100_000, cpu_quota=25_000)
    assert applied.cpu_period == 100_000 and applied.cpu_quota == 25_000

    # Reset via helper succeeds when Docker accepts CpuQuota=-1.
    _ensure_worker_cpu_unlimited(ctl, phase='test_teardown')
    assert updates[-1] == {'CpuQuota': -1}
    assert ctl.inspect_cpu_quota('worker').cpu_quota == -1

    # Calling again when already unlimited issues no update.
    count_before = len(updates)
    _ensure_worker_cpu_unlimited(ctl, phase='test_setup')
    assert len(updates) == count_before

    # When Docker refuses to clear quota, WorkerCpuResetError names the found quota.
    ctl.update_cpu_quota('worker', cpu_period=100_000, cpu_quota=25_000)
    sticky_quota['enabled'] = True
    with pytest.raises(WorkerCpuResetError, match='found CpuQuota=25000'):
        _ensure_worker_cpu_unlimited(ctl, phase='test_teardown')


def test_compute_beat_lateness_stats() -> None:
    from faults.tier1.harness.verdicts import compute_beat_lateness_stats

    empty_stats = compute_beat_lateness_stats({}, expected_interval_s=1.0)
    assert empty_stats.total_beats == 0 and empty_stats.max_gap_s is None

    one_beat = compute_beat_lateness_stats({'t1': [100.0]}, expected_interval_s=1.0)
    assert one_beat.total_beats == 1 and one_beat.gap_count == 0 and one_beat.max_gap_s is None

    # > 20 gaps exercises non-trivial p95 indexing (ceil(0.95 * 22) - 1 = 20).
    ts_23 = [100.0 + i * 1.0 for i in range(21)] + [121.5, 125.0]  # 22 gaps: twenty 1.0s, one 1.5s, one 3.5s
    stats_p95 = compute_beat_lateness_stats({'t1': ts_23}, expected_interval_s=1.0)
    assert stats_p95.gap_count == 22
    assert stats_p95.median_gap_s == 1.0
    assert stats_p95.p95_gap_s == 1.5
    assert stats_p95.max_gap_s == 3.5
    assert stats_p95.p95_lateness_s == 0.5
    assert stats_p95.max_lateness_s == 2.5

    # Head and tail gaps from public attempt windows catch silent head/tail.
    silent_tail = compute_beat_lateness_stats(
        {'t1': [102.0, 103.0, 104.0]},
        expected_interval_s=1.0,
        attempt_windows={'t1': (100.0, 118.0)},
    )
    assert silent_tail.max_head_gap_s == 2.0
    assert silent_tail.max_tail_gap_s == 14.0
    assert silent_tail.max_gap_s == 14.0

    # Zero beats with an attempt window yields head/tail equal to the whole attempt span.
    zero_beats = compute_beat_lateness_stats(
        {'t1': []},
        expected_interval_s=1.0,
        attempt_windows={'t1': (100.0, 115.0)},
    )
    assert zero_beats.min_beats_per_task == 0
    assert zero_beats.max_head_gap_s == 15.0
    assert zero_beats.max_tail_gap_s == 15.0
    assert zero_beats.max_gap_s == 15.0


def _sample_l40_base() -> tuple[Any, Any]:
    from faults.tier1.harness.verdicts import L40BelowWObservation, L40PastWObservation

    below_ok = L40BelowWObservation(
        max_connections=100,
        reserved_connections=3,
        active_connections_start=100,
        active_connections_end=100,
        exhaustion_53300_proven=True,
        exhaustion_match_source_start='message_text',
        exhaustion_match_source_end='message_text',
        max_worker_backends_during_hold=0,
        returning_during_exhaustion_count=2,
        expected_returning_count=2,
        hold_duration_s=4.8,
        fail_closed_window_s=25.0,
        producer_send_returned_ok_during_exhaustion=False,
        producer_send_failed_retryable=True,
        worker_running_throughout=True,
        completed_single_attempt_count=2,
        post_release_send_succeeded=True,
    )
    past_ok = L40PastWObservation(
        max_connections=100,
        reserved_connections=3,
        active_connections_start=100,
        active_connections_end=100,
        exhaustion_53300_proven=True,
        exhaustion_match_source_start='sqlstate',
        exhaustion_match_source_end='sqlstate',
        worker_backends_zero_during_exhaustion=True,
        hold_duration_s=24.0,
        fail_closed_window_s=25.0,
        runner_heartbeat_s=1.0,
        liveness_regain_bound_s=25.0,
        early_exit_tolerance_s=5.0,
        producer_send_returned_ok_during_exhaustion=False,
        producer_send_failed_retryable=True,
        child_state_during_fault=ChildProcState.GONE,
        child_gone_db_s=1023.0,
        release_db_s=1024.5,
        attempt2_start_db_s=1052.0,
        stop_before_start_min_margin_s=0.5,
        attempt1_end_record=Attempt1EndRecord.CRASH_BY_RECOVERY,
        child_stopped_after_fault_s=23.0,
        child_kill_upper_bound_s=40.0,
        worker_exited_during_fault=True,
        worker_exit_code=79,
        worker_exit_after_fault_s=23.4,
        worker_exit_upper_bound_s=40.0,
        reaper_running_after_fault=True,
        recovered=True,
        recovered_status='COMPLETED',
        recovered_attempts=(1, 2),
        fenced_commits=(2,),
        post_release_send_succeeded=True,
    )
    return below_ok, past_ok


@pytest.mark.parametrize(
    ('case_id', 'below_patch', 'past_patch', 'cleanup_failed', 'expected'),
    [
        ('green', {}, {}, False, Verdict.GREEN),
        ('past_stopped_or_zombie_green', {}, {'child_state_during_fault': ChildProcState.STOPPED_OR_ZOMBIE}, False, Verdict.GREEN),
        ('below_none', None, {}, False, Verdict.SETUP_FAILED),
        ('past_none', {}, None, False, Verdict.SETUP_FAILED),
        ('both_none', None, None, False, Verdict.SETUP_FAILED),
        ('below_setup_failed', {'setup_failed': True}, {}, False, Verdict.SETUP_FAILED),
        ('past_setup_failed', {}, {'setup_failed': True}, False, Verdict.SETUP_FAILED),
        ('cleanup_failed_overrides_green', {}, {}, True, Verdict.SETUP_FAILED),
        ('cleanup_failed_does_not_hide_red', {'completed_single_attempt_count': 1}, {}, True, Verdict.RED),
        ('below_server_not_saturated', {'active_connections_end': 50}, {}, False, Verdict.INCONCLUSIVE),
        ('past_server_not_saturated', {}, {'active_connections_start': 50}, False, Verdict.INCONCLUSIVE),
        ('below_missing_53300', {'exhaustion_53300_proven': False, 'completed_single_attempt_count': 0}, {}, False, Verdict.INCONCLUSIVE),
        ('below_worker_backends_nonzero', {'max_worker_backends_during_hold': 1}, {}, False, Verdict.INCONCLUSIVE),
        ('below_returning_short', {'returning_during_exhaustion_count': 1}, {}, False, Verdict.INCONCLUSIVE),
        ('below_hold_zero', {'hold_duration_s': 0.0}, {}, False, Verdict.INCONCLUSIVE),
        ('below_hold_at_w', {'hold_duration_s': 26.0}, {}, False, Verdict.INCONCLUSIVE),
        ('below_send_ok_during_exhaustion', {'producer_send_returned_ok_during_exhaustion': True, 'producer_send_failed_retryable': False}, {}, False, Verdict.INCONCLUSIVE),
        ('past_send_ok_during_exhaustion', {}, {'producer_send_returned_ok_during_exhaustion': True, 'producer_send_failed_retryable': False}, False, Verdict.INCONCLUSIVE),
        ('past_worker_backends_not_zero', {}, {'worker_backends_zero_during_exhaustion': False, 'recovered': False}, False, Verdict.INCONCLUSIVE),
        ('past_hold_below_w_without_exit', {}, {'worker_exited_during_fault': False, 'hold_duration_s': 10.0}, False, Verdict.INCONCLUSIVE),
        ('past_harness_kill_137', {}, {'worker_exit_code': 137}, False, Verdict.INCONCLUSIVE),
        ('past_reaper_not_running', {}, {'reaper_running_after_fault': False}, False, Verdict.INCONCLUSIVE),
        ('past_child_not_sampled', {}, {'child_state_during_fault': ChildProcState.NOT_SAMPLED}, False, Verdict.INCONCLUSIVE),
        ('past_child_probe_failed', {}, {'child_state_during_fault': ChildProcState.PROBE_FAILED}, False, Verdict.INCONCLUSIVE),
        ('below_red_not_hidden_by_past_inconclusive', {'completed_single_attempt_count': 1}, {'exhaustion_53300_proven': False}, False, Verdict.RED),
        ('past_red_not_hidden_by_below_inconclusive', {'returning_during_exhaustion_count': 1}, {'recovered': False}, False, Verdict.RED),
        ('below_lost_end', {'completed_single_attempt_count': 1}, {}, False, Verdict.RED),
        ('below_drain_timed_out', {'drain_timed_out': True}, {}, False, Verdict.RED),
        ('below_premature_exit', {'worker_running_throughout': False}, {}, False, Verdict.RED),
        ('below_send_not_retryable', {'producer_send_failed_retryable': False}, {}, False, Verdict.RED),
        ('below_post_release_failed', {'post_release_send_succeeded': False}, {}, False, Verdict.RED),
        ('past_premature_exit_before_floor', {}, {'worker_exit_after_fault_s': 2.0, 'child_stopped_after_fault_s': 1.8}, False, Verdict.RED),
        ('past_exit_over_upper_bound', {}, {'worker_exit_after_fault_s': 45.0}, False, Verdict.RED),
        ('past_send_not_retryable', {}, {'producer_send_failed_retryable': False}, False, Verdict.RED),
        ('past_post_release_failed', {}, {'post_release_send_succeeded': False}, False, Verdict.RED),
        ('past_child_still_running', {}, {'child_state_during_fault': ChildProcState.RUNNING}, False, Verdict.RED),
        ('past_child_stop_over_bound', {}, {'child_stopped_after_fault_s': 45.0}, False, Verdict.RED),
        ('past_attempt1_crash_by_recovery', {}, {'attempt1_end_record': Attempt1EndRecord.CRASH_BY_RECOVERY}, False, Verdict.GREEN),
        ('past_attempt1_crash_by_worker_fast_retry', {}, {'attempt1_end_record': Attempt1EndRecord.CRASH_BY_WORKER, 'attempt2_start_db_s': 1023.0 + 2.98}, False, Verdict.GREEN),
        ('past_attempt1_crash_by_worker_overlap', {}, {'attempt1_end_record': Attempt1EndRecord.CRASH_BY_WORKER, 'attempt2_start_db_s': 1023.0 + 0.2}, False, Verdict.RED),
        ('past_attempt1_other_error_code', {}, {'attempt1_end_record': Attempt1EndRecord.OTHER}, False, Verdict.RED),
        ('past_attempt1_by_cancel', {}, {'attempt1_end_record': Attempt1EndRecord.OTHER}, False, Verdict.RED),
        ('past_attempt1_missing', {}, {'attempt1_end_record': Attempt1EndRecord.MISSING}, False, Verdict.RED),
        ('past_child_gone_after_release', {}, {'child_gone_db_s': 1025.0, 'release_db_s': 1024.5}, False, Verdict.RED),
        ('past_overlap_margin_violated', {}, {'attempt2_start_db_s': 1023.2}, False, Verdict.RED),
        ('past_child_gone_missing', {}, {'child_gone_db_s': None}, False, Verdict.RED),
        ('past_not_recovered', {}, {'recovered': False, 'recovered_status': 'RUNNING'}, False, Verdict.RED),
        ('past_wrong_attempts', {}, {'recovered_attempts': (1,)}, False, Verdict.RED),
        ('past_wrong_fenced_commits', {}, {'fenced_commits': (1, 2)}, False, Verdict.RED),
        ('past_worker_did_not_exit_past_w', {}, {'worker_exited_during_fault': False, 'hold_duration_s': 30.0}, False, Verdict.RED),
        ('past_clean_exit_code_0', {}, {'worker_exit_code': 0}, False, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l40_verdict_cases(
    case_id: str,
    below_patch: dict[str, Any] | None,
    past_patch: dict[str, Any] | None,
    cleanup_failed: bool,
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import L40Observation, decide_l40_verdict

    below_ok, past_ok = _sample_l40_base()
    dec = decide_l40_verdict(
        L40Observation(
            below_w=None if below_patch is None else replace(below_ok, **below_patch),
            past_w=None if past_patch is None else replace(past_ok, **past_patch),
            cleanup_failed=cleanup_failed,
        ),
    )
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected is Verdict.GREEN:
        assert dec.fault_proof is not None
        assert 'active=100->100/(100-3)' in dec.fault_proof
        assert 'gone_before_release=1.5s' in dec.fault_proof
    if case_id == 'cleanup_failed_overrides_green':
        assert dec.fault_proof is not None


@pytest.mark.parametrize(
    ('case_id', 'patch', 'expected', 'expect_doc_ref'),
    [
        ('not_exercised', {'expected_tasks': 0}, Verdict.NOT_EXERCISED, None),
        ('setup_failed', {'setup_failed': True}, Verdict.SETUP_FAILED, None),
        ('green', {}, Verdict.GREEN, None),
        ('amber_high_beat_gap_share', {'max_gap_s': 13.0, 'max_lateness_s': 12.0}, Verdict.AMBER, L45_DOC_LIMIT_REF),
        ('cleanup_failed_overrides_green', {'cleanup_failed': True}, Verdict.SETUP_FAILED, None),
        ('cleanup_failed_does_not_hide_red', {'cleanup_failed': True, 'completed_tasks': 3}, Verdict.RED, None),
        ('quota_not_applied', {'quota_applied_proven': False}, Verdict.INCONCLUSIVE, None),
        ('tasks_stolen_by_other_worker', {'tasks_on_throttled_worker': 2}, Verdict.INCONCLUSIVE, None),
        ('throttled_period_ratio_below_floor', {'nr_throttled_delta': 10, 'nr_periods_delta': 180}, Verdict.INCONCLUSIVE, None),
        ('throttled_wall_share_below_floor', {'throttled_usec_delta': 1_000_000}, Verdict.INCONCLUSIVE, None),
        ('zero_burn_window', {'burn_window_s': 0.0}, Verdict.INCONCLUSIVE, None),
        ('children_cpu_unthrottled_sum', {'children_cpu_ratios': (0.9, 0.9, 0.9, 0.9)}, Verdict.INCONCLUSIVE, None),
        ('child_cpu_ratio_zero', {'children_cpu_ratios': (0.0, 0.08, 0.08, 0.08)}, Verdict.INCONCLUSIVE, None),
        ('reaper_not_running', {'reaper_running_after': False}, Verdict.INCONCLUSIVE, None),
        ('completed_tasks_short', {'completed_tasks': 3}, Verdict.RED, None),
        ('max_attempts_two_alone', {'max_attempts': 2}, Verdict.RED, None),
        ('worker_crashed_attempt', {'worker_crashed_attempts': 1, 'max_attempts': 2}, Verdict.RED, None),
        ('false_fail_closed', {'worker_running_after': False}, Verdict.RED, None),
        ('followup_failed', {'followup_succeeded': False}, Verdict.RED, None),
        (
            'slow_cadence_below_nominal_is_green',
            {'min_beats_per_task': 9, 'max_inter_beat_gap_s': 4.6, 'max_gap_s': 4.6},
            Verdict.GREEN,
            None,
        ),
        (
            'stalled_writer_tail_is_amber',
            {'max_tail_gap_s': 15.0, 'max_gap_s': 15.0},
            Verdict.AMBER,
            L45_DOC_LIMIT_REF,
        ),
        ('max_gap_none', {'max_gap_s': None}, Verdict.RED, None),
        ('beat_gap_past_w', {'max_gap_s': 26.0}, Verdict.RED, None),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l45_verdict_cases(
    case_id: str,
    patch: dict[str, Any],
    expected: Verdict,
    expect_doc_ref: str | None,
) -> None:
    from faults.tier1.harness.verdicts import L45Observation, decide_l45_verdict

    base = L45Observation(
        quota_applied_proven=True,
        nr_periods_delta=180,
        nr_throttled_delta=170,
        throttled_usec_delta=20_000_000,
        burn_window_s=18.0,
        min_throttled_period_ratio=0.5,
        min_throttled_wall_share=0.5,
        children_cpu_ratios=(0.06, 0.06, 0.06, 0.06),
        min_child_cpu_ratio=0.01,
        max_children_cpu_ratio_sum=0.40,
        expected_tasks=4,
        tasks_on_throttled_worker=4,
        completed_tasks=4,
        max_attempts=1,
        worker_crashed_attempts=0,
        worker_running_after=True,
        reaper_running_after=True,
        followup_succeeded=True,
        min_beats_per_task=15,
        nominal_beats_per_task=13,
        max_head_gap_s=1.05,
        max_tail_gap_s=1.1,
        max_inter_beat_gap_s=1.45,
        parent_cpu_share_vcpu=0.19,
        max_gap_s=1.45,
        max_lateness_s=0.45,
        fail_closed_window_s=25.0,
        amber_gap_window_share=0.5,
    )
    dec = decide_l45_verdict(replace(base, **patch))
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    assert dec.doc_limit_ref == expect_doc_ref
    if expected is Verdict.GREEN:
        assert dec.fault_proof is not None
        assert 'throttled_periods=170/180' in dec.fault_proof
        assert 'margin_s=' in dec.fault_proof
        assert 'nominal=13' in dec.fault_proof
        assert 'parent_cpu_share_vcpu=0.190' in dec.fault_proof
    if case_id == 'cleanup_failed_overrides_green':
        assert dec.fault_proof is not None


@pytest.mark.parametrize('timing_name', ['FAST_TIMING', 'DEFAULT_BOUNDS_TIMING'])
def test_derive_l45_burn_s_outlasts_fail_closed_window(timing_name: str) -> None:
    from faults.tier1.app import config
    from faults.tier1.harness.verdicts import L45_BURN_PAST_W_MARGIN_S, derive_l45_burn_s

    timing = getattr(config, timing_name)
    burn_s = derive_l45_burn_s(
        runner_heartbeat_s=timing.runner_heartbeat_s,
        fail_closed_window_s=timing.fail_closed_window_s,
    )
    assert burn_s > timing.fail_closed_window_s, timing.name
    assert burn_s >= timing.fail_closed_window_s + L45_BURN_PAST_W_MARGIN_S, timing.name


def _make_l44_base_subcases() -> tuple[Any, Any]:
    from faults.tier1.harness.docker_ctl import ChildProcState
    from faults.tier1.harness.verdicts import L44SubcaseObservation

    off_ok = L44SubcaseObservation(
        case_id='server_keepalive_off',
        server_keepalive_enabled=False,
        network_disconnected_proven=True,
        server_keepalive_config_proven=True,
        client_tcp_config_proven=True,
        advisory_lock_held_before_cut=True,
        liveness_path_reachable=False,
        worker_exited_during_fault=True,
        worker_exit_code=79,
        time_to_worker_exit_s=24.8,
        worker_exit_upper_bound_s=45.0,
        child_state_during_fault=ChildProcState.GONE,
        child_gone_before_reconnect=True,
        child_gone_db_s=1_024.5,
        attempt2_start_db_s=1_051.5,
        stop_before_start_min_margin_s=0.5,
        attempt1_end_record=Attempt1EndRecord.CRASH_BY_RECOVERY,
        child_stopped_after_fault_s=24.5,
        child_kill_upper_bound_s=40.0,
        reaper_running_after_fault=True,
        recovered=True,
        recovered_status='COMPLETED',
        attempts=(1, 2),
        fenced_commits=(2,),
        server_lock_released_before_recovery=False,
        server_lock_release_s=None,
        server_lock_release_bound_s=21.0,
        time_to_recovery_s=50.2,
        doc_recovery_lower_bound_s=49.0,
        doc_recovery_upper_bound_s=51.0,
        recovery_slack_lower_s=5.0,
        recovery_slack_upper_s=10.0,
        setup_failed=False,
    )
    on_ok = replace(
        off_ok,
        case_id='server_keepalive_on',
        server_keepalive_enabled=True,
        worker_exit_code=1,
        child_state_during_fault=ChildProcState.STOPPED_OR_ZOMBIE,
        server_lock_released_before_recovery=True,
        server_lock_release_s=10.4,
        time_to_recovery_s=49.9,
    )
    return off_ok, on_ok


def _make_l44_socket_base() -> Any:
    from faults.tier1.harness.verdicts import L44SocketObservation

    return L44SocketObservation(
        network_disconnected_proven=True,
        server_keepalive_off_proven=True,
        client_tcp_config_proven=True,
        backends_connected_before_cut=True,
        established_sockets_before_cut=2,
        active_write_succeeded_after_cut=False,
        active_write_failed=True,
        active_write_retryable=True,
        active_write_is_connection_error=True,
        write_socket_gone_on_error=True,
        write_detect_s=30.25,
        write_min_s=25.0,
        write_max_s=36.0,
        idle_socket_dropped=True,
        idle_detect_since_last_pkt_s=40.53,
        idle_detect_since_cut_s=39.89,
        idle_min_s=28.0,
        idle_max_s=46.0,
        setup_failed=False,
    )


@pytest.mark.parametrize(
    ('raw', 'default_unit', 'expected_ms'),
    [
        ('0', 'ms', 0.0),
        ('5', 's', 5_000.0),
        ('500us', 'ms', 0.5),
        ('1.5s', 'ms', 1_500.0),
        ('10000ms', 'ms', 10_000.0),
        ('2min', 'ms', 120_000.0),
        ('2h', 'ms', 7_200_000.0),
        ('1d', 'ms', 86_400_000.0),
    ],
    ids=['zero', 'default_s', 'microseconds', 'decimal_s', 'milliseconds', 'minutes', 'hours', 'days'],
)
def test_parse_pg_duration_ms_valid(raw: str, default_unit: str, expected_ms: float) -> None:
    from faults.tier1.harness.db import parse_pg_duration_ms

    assert parse_pg_duration_ms(raw, default_unit=default_unit) == pytest.approx(expected_ms)


@pytest.mark.parametrize(
    ('raw', 'default_unit', 'match'),
    [
        ('abc', 'ms', 'Unparseable'),
        ('-5s', 'ms', 'Unparseable'),
        ('5', 'wk', 'Unsupported'),
    ],
    ids=['alpha', 'negative', 'unsupported_default_unit'],
)
def test_parse_pg_duration_ms_invalid(raw: str, default_unit: str, match: str) -> None:
    from faults.tier1.harness.db import parse_pg_duration_ms

    with pytest.raises(ValueError, match=match):
        parse_pg_duration_ms(raw, default_unit=default_unit)


def test_parse_proc_net_tcp_established_ports() -> None:
    from faults.tier1.harness.silent_socket_probe import parse_proc_net_tcp_established_ports

    sample_proc_net_tcp = '\n'.join(
        [
            '  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode',
            '   0: 0B00007F:AA03 00000000:0000 0A 00000000:00000000 00:00000000 00:00000000 0 0 100',
            '   1: 030012AC:90D2 020012AC:1538 01 00000000:00000000 02:00000B97 00000000 0 0 101',
            '   2: 030012AC:90D3 020012AC:1538 06 00000000:00000000 00:00000000 00:00000000 0 0 102',
            '   3: 030012AC:90D4 020012AC:01BB 01 00000000:00000000 00:00000000 00:00000000 0 0 103',
            '   4: 030012AC:A001 020012AC:1538 01 00000000:00000000 02:00000B97 00000000 0 0 104',
        ],
    )
    assert parse_proc_net_tcp_established_ports(sample_proc_net_tcp) == {0x90D2, 0xA001}


@pytest.mark.parametrize(
    ('rc', 'stdout', 'expected'),
    [
        (1, 'R', 'PROBE_FAILED'),
        (0, 'GONE\n', 'GONE'),
        (0, '   ', 'GONE'),
        (0, 'Z\n', 'STOPPED_OR_ZOMBIE'),
        (0, 'T', 'STOPPED_OR_ZOMBIE'),
        (0, 't', 'STOPPED_OR_ZOMBIE'),
        (0, 'X', 'STOPPED_OR_ZOMBIE'),
        (0, 'R\n', 'RUNNING'),
        (0, 'S', 'RUNNING'),
        (0, 'D', 'RUNNING'),
    ],
    ids=[
        'exec_failed',
        'gone_literal',
        'empty_stdout',
        'zombie',
        'stopped_T',
        'tracing_stop_t',
        'dead_X',
        'running_R',
        'sleeping_S',
        'disk_sleep_D',
    ],
)
def test_classify_proc_state_sample(rc: int, stdout: str, expected: str) -> None:
    from faults.tier1.harness.docker_ctl import ChildProcState, classify_proc_state_sample

    assert classify_proc_state_sample(rc, stdout) is ChildProcState[expected]


def test_l44_keepalive_client_config_and_proof_helpers() -> None:
    from faults.tier1.harness.db import (
        ServerTcpKeepaliveSettings,
        configure_server_tcp_keepalives,
    )
    from faults.tier1.harness.verdicts import _l44_subcase_proof_label
    from faults.tier1.tests.test_l44_network_disconnect import (
        SERVER_KA_ON_COUNT,
        SERVER_KA_ON_IDLE_S,
        SERVER_KA_ON_INTERVAL_S,
        SERVER_KA_ON_USER_TIMEOUT_MS,
        _client_tcp_connect_args_match_defaults,
        _keepalive_settings_match,
    )

    ka_off_ok = ServerTcpKeepaliveSettings(idle_ms=7_200_000.0, interval_ms=75_000.0, count=9, user_timeout_ms=0.0)
    ka_on_ok = ServerTcpKeepaliveSettings(
        idle_ms=float(SERVER_KA_ON_IDLE_S * 1_000),
        interval_ms=float(SERVER_KA_ON_INTERVAL_S * 1_000),
        count=SERVER_KA_ON_COUNT,
        user_timeout_ms=float(SERVER_KA_ON_USER_TIMEOUT_MS),
    )
    assert _keepalive_settings_match(ka_off_ok, enabled=False) is True
    assert _keepalive_settings_match(replace(ka_off_ok, idle_ms=60_000.0), enabled=False) is False
    assert _keepalive_settings_match(replace(ka_off_ok, user_timeout_ms=1_000.0), enabled=False) is False
    assert _keepalive_settings_match(ka_on_ok, enabled=True) is True
    assert _keepalive_settings_match(replace(ka_on_ok, idle_ms=4_000.0), enabled=True) is False
    assert _keepalive_settings_match(replace(ka_on_ok, interval_ms=1_000.0), enabled=True) is False
    assert _keepalive_settings_match(replace(ka_on_ok, count=2), enabled=True) is False
    assert _keepalive_settings_match(replace(ka_on_ok, user_timeout_ms=5_000.0), enabled=True) is False

    assert _client_tcp_connect_args_match_defaults(
        {
            'keepalives': 1,
            'keepalives_idle': 30,
            'keepalives_interval': 10,
            'keepalives_count': 3,
            'tcp_user_timeout': 30_000,
        },
    ) is True
    assert _client_tcp_connect_args_match_defaults(None) is False
    assert _client_tcp_connect_args_match_defaults({'keepalives': 0}) is False

    for bad_kwargs in (
        {'idle_s': -1, 'interval_s': 2, 'count': 3, 'user_timeout_ms': 10_000},
        {'idle_s': 5, 'interval_s': -1, 'count': 3, 'user_timeout_ms': 10_000},
        {'idle_s': 5, 'interval_s': 2, 'count': -1, 'user_timeout_ms': 10_000},
        {'idle_s': 5, 'interval_s': 2, 'count': 3, 'user_timeout_ms': -1},
    ):
        with pytest.raises(ValueError, match='non-negative'):
            configure_server_tcp_keepalives('postgresql://unused', **bad_kwargs)

    off_ok, on_ok = _make_l44_base_subcases()
    off_label = _l44_subcase_proof_label(off_ok)
    on_label = _l44_subcase_proof_label(on_ok)
    assert 'lock_held_past_recovery=True' in off_label
    assert 'stop_to_a2_start=27.0s' in off_label
    assert 'lock_released@10.4s' in on_label
    assert 'child_state=STOPPED_OR_ZOMBIE' in on_label


def test_docker_ctl_network_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.docker_ctl import DockerCtl

    monkeypatch.setattr(DockerCtl, '_discover_api_prefix', lambda self: '/v1.45')
    ctl = DockerCtl(project='proj-net-test')
    calls: list[tuple[str, str, Any]] = []
    attached: dict[str, str] = {'proj-net-test_fault_net': 'net-1'}

    def _fake_request_json(
        method: str,
        path: str,
        *,
        body: Any = None,
        allowed_statuses: tuple[int, ...] = (200,),
        timeout: float | None = None,
    ) -> Any:
        calls.append((method, path, body))
        if method == 'GET' and path.startswith('/networks?'):
            if 'missing_net' in path:
                return []
            return [{'Id': 'net-1', 'Name': 'proj-net-test_fault_net'}]
        if method == 'GET' and path.startswith('/containers/json?'):
            return [{'Id': 'cid-worker-direct'}]
        if method == 'GET' and path == '/containers/cid-worker-direct/json':
            return {
                'NetworkSettings': {
                    'Networks': {
                        name: {'NetworkID': nid} for name, nid in attached.items()
                    },
                },
            }
        if method == 'POST' and path == '/networks/net-1/disconnect':
            attached.pop('proj-net-test_fault_net', None)
            return {}
        if method == 'POST' and path == '/networks/net-1/connect':
            # Simulate stopped-container attachment where Docker stores NetworkID == ''.
            attached['proj-net-test_fault_net'] = ''
            return {}
        raise AssertionError(f'Unexpected request: {method} {path}')

    monkeypatch.setattr(ctl, '_request_json', _fake_request_json)

    assert ctl.find_network('fault_net') == 'net-1'
    assert ctl.find_network_info('fault_net') == ('net-1', 'proj-net-test_fault_net')
    with pytest.raises(RuntimeError, match='No Docker network found'):
        ctl.find_network('missing_net')
    assert ctl.container_network_ids('worker-direct') == {'net-1'}
    assert ctl.is_connected_to_network('worker-direct', 'net-1', network_name='proj-net-test_fault_net') is True
    assert ctl.ensure_connected_to_network('worker-direct', network='fault_net') is False

    assert ctl.disconnect_network('worker-direct', network='fault_net') == 'net-1'
    assert ctl.is_connected_to_network('worker-direct', 'net-1', network_name='proj-net-test_fault_net') is False
    assert ctl.ensure_connected_to_network('worker-direct', network='fault_net') is True
    # Stopped container has empty NetworkID, verified via network_name.
    assert ctl.is_connected_to_network('worker-direct', 'net-1', network_name='proj-net-test_fault_net') is True
    assert ctl.ensure_connected_to_network('worker-direct', network='fault_net') is False

    connect_calls = [c for c in calls if c[0] == 'POST' and c[1] == '/networks/net-1/connect']
    assert len(connect_calls) == 1
    assert connect_calls[0][2] == {
        'Container': 'cid-worker-direct',
        'EndpointConfig': {'Aliases': ['worker-direct']},
    }


@pytest.mark.parametrize(
    ('mutator', 'expected'),
    [
        (lambda off, on: (), Verdict.NOT_EXERCISED),
        (lambda off, on: (replace(off, setup_failed=True), on), Verdict.SETUP_FAILED),
        (lambda off, on: (off, replace(on, setup_failed=True)), Verdict.SETUP_FAILED),
        (lambda off, on: (off,), Verdict.INCONCLUSIVE),
        (lambda off, on: (on, on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, network_disconnected_proven=False, recovered=False), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, server_keepalive_config_proven=False), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, client_tcp_config_proven=False), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, advisory_lock_held_before_cut=False), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, reaper_running_after_fault=False), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, worker_exit_code=137), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, child_state_during_fault=ChildProcState.NOT_SAMPLED), on), Verdict.INCONCLUSIVE),
        (lambda off, on: (off, replace(on, child_state_during_fault=ChildProcState.PROBE_FAILED)), Verdict.INCONCLUSIVE),
        (lambda off, on: (replace(off, child_state_during_fault=ChildProcState.RUNNING), on), Verdict.RED),
        (lambda off, on: (replace(off, child_gone_before_reconnect=False), on), Verdict.RED),
        (lambda off, on: (replace(off, attempt1_end_record=Attempt1EndRecord.OTHER), on), Verdict.RED),
        (lambda off, on: (replace(off, attempt1_end_record=Attempt1EndRecord.CRASH_BY_WORKER), on), Verdict.RED),
        (lambda off, on: (replace(off, child_stopped_after_fault_s=45.0), on), Verdict.RED),
        (lambda off, on: (replace(off, child_stopped_after_fault_s=-0.5), on), Verdict.RED),
        (lambda off, on: (replace(off, attempt2_start_db_s=1_024.7), on), Verdict.RED),
        (lambda off, on: (replace(off, child_gone_db_s=None), on), Verdict.RED),
        (lambda off, on: (replace(off, worker_exited_during_fault=False), on), Verdict.RED),
        (lambda off, on: (off, replace(on, liveness_path_reachable=True, worker_exit_code=1)), Verdict.RED),
        (lambda off, on: (replace(off, worker_exit_code=0), on), Verdict.RED),
        (lambda off, on: (replace(off, time_to_worker_exit_s=50.0), on), Verdict.RED),
        (lambda off, on: (replace(off, recovered=False), on), Verdict.RED),
        (lambda off, on: (replace(off, recovered_status='FAILED'), on), Verdict.RED),
        (lambda off, on: (replace(off, attempts=(1,)), on), Verdict.RED),
        (lambda off, on: (replace(off, fenced_commits=(1, 2)), on), Verdict.RED),
        (lambda off, on: (off, on), Verdict.GREEN),
        (
            lambda off, on: (
                replace(off, liveness_path_reachable=True, worker_exit_code=79),
                replace(on, liveness_path_reachable=True, worker_exit_code=79),
            ),
            Verdict.GREEN,
        ),
    ],
    ids=[
        'empty_subcases',
        'setup_failed_off',
        'setup_failed_on',
        'missing_on_subcase',
        'duplicate_on_subcases',
        'network_not_disconnected',
        'server_keepalive_cfg_unproven',
        'client_tcp_cfg_unproven',
        'advisory_lock_not_held_before_cut',
        'reaper_not_running',
        'harness_kill_137',
        'child_not_sampled',
        'child_probe_failed',
        'child_still_running',
        'child_not_gone_before_reconnect',
        'attempt1_other_record',
        'attempt1_crash_by_worker_is_red_for_l44',
        'child_stop_over_bound',
        'child_stop_negative',
        'stop_gap_below_margin',
        'stop_gap_missing',
        'worker_not_exited',
        'wrong_exit_code_isolated',
        'wrong_exit_code_non_isolated',
        'worker_exit_over_bound',
        'not_recovered',
        'wrong_status',
        'wrong_attempts',
        'wrong_fenced_commits',
        'green_fast',
        'green_default_bounds',
    ],
)
def test_decide_l44_net_cut_verdict(mutator: Any, expected: Verdict) -> None:
    from faults.tier1.harness.verdicts import L44Observation, decide_l44_net_cut_verdict

    off_ok, on_ok = _make_l44_base_subcases()
    decision = decide_l44_net_cut_verdict(
        L44Observation(subcases=mutator(off_ok, on_ok), expect_keepalive_on_faster_recovery=False),
    )
    assert decision.verdict is expected
    if expected in (Verdict.GREEN, Verdict.RED):
        assert decision.fault_proof is not None and 'stop_to_a2_start=' in decision.fault_proof


@pytest.mark.parametrize(
    ('mutator', 'expect_faster', 'expected', 'expect_doc_ref'),
    [
        (lambda off, on: (), False, Verdict.NOT_EXERCISED, None),
        (lambda off, on: (replace(off, setup_failed=True), on), False, Verdict.SETUP_FAILED, None),
        (lambda off, on: (off,), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (on, on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, network_disconnected_proven=False, recovered=False), on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, server_keepalive_config_proven=False), on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, client_tcp_config_proven=False), on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, advisory_lock_held_before_cut=False), on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, reaper_running_after_fault=False), on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, server_lock_released_before_recovery=True), on), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (off, replace(on, server_lock_released_before_recovery=False, server_lock_release_s=None)), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (off, replace(on, server_lock_release_s=25.0)), False, Verdict.INCONCLUSIVE, None),
        (lambda off, on: (replace(off, recovered=False), on), False, Verdict.RED, None),
        (lambda off, on: (replace(off, recovered_status='FAILED'), on), False, Verdict.RED, None),
        (lambda off, on: (replace(off, attempts=(1,)), on), False, Verdict.RED, None),
        (lambda off, on: (replace(off, attempt1_end_record=Attempt1EndRecord.OTHER), on), False, Verdict.RED, None),
        (lambda off, on: (replace(off, time_to_recovery_s=40.0), on), False, Verdict.RED, None),
        (lambda off, on: (replace(off, time_to_recovery_s=65.0), on), False, Verdict.RED, None),
        (lambda off, on: (off, on), False, Verdict.INCONCLUSIVE, None),
        (
            lambda off, on: (
                replace(off, time_to_recovery_s=305.0, doc_recovery_lower_bound_s=270.0, doc_recovery_upper_bound_s=330.0),
                replace(on, time_to_recovery_s=310.0, doc_recovery_lower_bound_s=110.0, doc_recovery_upper_bound_s=330.0),
            ),
            True,
            Verdict.RED,
            None,
        ),
        (
            lambda off, on: (
                replace(off, time_to_recovery_s=335.0, doc_recovery_lower_bound_s=270.0, doc_recovery_upper_bound_s=330.0),
                replace(on, time_to_recovery_s=140.0, doc_recovery_lower_bound_s=110.0, doc_recovery_upper_bound_s=191.0),
            ),
            True,
            Verdict.AMBER,
            L44_DOC_LIMIT_REF,
        ),
        (
            lambda off, on: (
                replace(off, time_to_recovery_s=267.0, doc_recovery_lower_bound_s=270.0, doc_recovery_upper_bound_s=330.0),
                replace(on, time_to_recovery_s=140.0, doc_recovery_lower_bound_s=110.0, doc_recovery_upper_bound_s=191.0),
            ),
            True,
            Verdict.AMBER,
            L44_DOC_LIMIT_REF,
        ),
        (
            lambda off, on: (
                replace(off, time_to_recovery_s=305.0, doc_recovery_lower_bound_s=270.0, doc_recovery_upper_bound_s=330.0),
                replace(on, time_to_recovery_s=140.0, doc_recovery_lower_bound_s=110.0, doc_recovery_upper_bound_s=191.0),
            ),
            True,
            Verdict.GREEN,
            None,
        ),
    ],
    ids=[
        'empty_subcases',
        'setup_failed',
        'missing_on_subcase',
        'duplicate_on_subcases',
        'network_not_disconnected',
        'server_keepalive_cfg_unproven',
        'client_tcp_cfg_unproven',
        'advisory_lock_not_held_before_cut',
        'reaper_not_running',
        'off_lock_released_early',
        'on_lock_not_released',
        'on_lock_release_over_bound',
        'not_recovered_on_fast_is_red',
        'wrong_status',
        'wrong_attempts',
        'attempt1_not_crashed',
        'recovery_below_slack_floor',
        'recovery_above_slack_ceiling',
        'fast_profile_on_faster_unexercised',
        'default_bounds_on_not_faster_than_off',
        'default_bounds_in_upper_slack_amber',
        'default_bounds_in_lower_slack_amber',
        'default_bounds_exact_doc_window_green',
    ],
)
def test_decide_l44_silent_peer_verdict(
    mutator: Any,
    expect_faster: bool,
    expected: Verdict,
    expect_doc_ref: str | None,
) -> None:
    from faults.tier1.harness.verdicts import L44Observation, decide_l44_silent_peer_verdict

    off_ok, on_ok = _make_l44_base_subcases()
    decision = decide_l44_silent_peer_verdict(
        L44Observation(
            subcases=mutator(off_ok, on_ok),
            expect_keepalive_on_faster_recovery=expect_faster,
        ),
    )
    assert decision.verdict is expected
    assert decision.doc_limit_ref == expect_doc_ref


@pytest.mark.parametrize(
    ('overrides', 'expected'),
    [
        ({'setup_failed': True}, Verdict.SETUP_FAILED),
        ({'network_disconnected_proven': False}, Verdict.INCONCLUSIVE),
        ({'server_keepalive_off_proven': False}, Verdict.INCONCLUSIVE),
        ({'client_tcp_config_proven': False}, Verdict.INCONCLUSIVE),
        ({'backends_connected_before_cut': False}, Verdict.INCONCLUSIVE),
        ({'established_sockets_before_cut': 1}, Verdict.INCONCLUSIVE),
        ({'active_write_succeeded_after_cut': True, 'active_write_failed': False}, Verdict.INCONCLUSIVE),
        ({'write_detect_s': 5.0}, Verdict.INCONCLUSIVE),
        ({'idle_detect_since_last_pkt_s': 1.0}, Verdict.INCONCLUSIVE),
        ({'active_write_failed': False}, Verdict.RED),
        ({'active_write_retryable': False}, Verdict.RED),
        ({'active_write_is_connection_error': False}, Verdict.RED),
        ({'write_socket_gone_on_error': False}, Verdict.RED),
        ({'write_detect_s': 45.0}, Verdict.RED),
        ({'idle_socket_dropped': False, 'idle_detect_since_last_pkt_s': None}, Verdict.RED),
        ({'idle_detect_since_last_pkt_s': 58.0}, Verdict.RED),
        ({}, Verdict.GREEN),
    ],
    ids=[
        'setup_failed',
        'network_not_disconnected',
        'server_ka_off_unproven',
        'client_tcp_cfg_unproven',
        'backends_not_connected',
        'fewer_than_two_sockets',
        'active_write_succeeded_after_cut',
        'write_below_floor',
        'idle_below_floor',
        'write_not_failed',
        'write_not_retryable',
        'write_not_connection_error',
        'write_socket_still_established',
        'write_over_bound',
        'idle_not_dropped',
        'idle_over_bound',
        'green',
    ],
)
def test_decide_l44_socket_verdict(overrides: dict[str, Any], expected: Verdict) -> None:
    from faults.tier1.harness.verdicts import decide_l44_socket_verdict

    decision = decide_l44_socket_verdict(replace(_make_l44_socket_base(), **overrides))
    assert decision.verdict is expected
    if expected is Verdict.GREEN:
        assert decision.fault_proof is not None
        assert 'write_detect_s=30.25' in decision.fault_proof
        assert 'write_conn_err=True' in decision.fault_proof
        assert 'write_sock_gone=True' in decision.fault_proof


def test_parse_fleet_metrics_healthy_and_failed() -> None:
    from faults.tier1.harness.metrics import FLEET_QUERY_NAMES, parse_fleet_metrics

    healthy_lines = [
        '# HELP horsies_exporter_collect_failed 1 when the last read failed.',
        '# TYPE horsies_exporter_collect_failed gauge',
        *[f'horsies_exporter_collect_failed{{query="{q}"}} 0' for q in FLEET_QUERY_NAMES],
        'horsies_schema_version 1016',
    ]
    healthy = parse_fleet_metrics('\n'.join(healthy_lines))
    assert healthy.healthy_queries_count == 7
    assert healthy.failed_queries_count == 0
    assert healthy.total_errors == 0
    assert healthy.schema_version_present is True
    assert healthy.schema_version_value == 1016

    failed_lines = [
        *[f'horsies_exporter_collect_failed{{query="{q}"}} 1' for q in FLEET_QUERY_NAMES],
        *[f'horsies_exporter_collect_errors_total{{query="{q}"}} 2' for q in FLEET_QUERY_NAMES],
    ]
    failed = parse_fleet_metrics('\n'.join(failed_lines))
    assert failed.failed_queries_count == 7
    assert failed.healthy_queries_count == 0
    assert failed.total_errors == 14
    assert failed.schema_version_present is False
    assert failed.schema_version_value is None


def test_l15_derived_bounds_product_constant_pins_and_pool_timeout_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faults.tier1.app.config import (
        DEFAULT_BOUNDS_TIMING,
        FAST_TIMING,
        WEB_POOL_TIMEOUT_DEFAULT_S,
        WEB_POOL_TIMEOUT_FAST_S,
        _resolve_pool_timeout_override,
    )
    from faults.tier1.tests.test_l15_web_under_db_failure import (
        CANCEL_GRACE_S,
        CANCEL_REQUEST_BOUND_S,
        FLEET_COLLECT_INTERVAL_S,
        FLEET_QUERY_TIMEOUT_S,
        PAUSE_LOWER_TOLERANCE_S,
        derive_l15_bounds,
    )

    # Pin mirrored product constants directly against core/src/ so drift fails unit tests.
    stmt_src = (REPO_ROOT / 'core' / 'src' / 'db' / 'statement.rs').read_text(encoding='utf-8')
    coll_src = (REPO_ROOT / 'core' / 'src' / 'monitoring' / 'fleet' / 'collector.rs').read_text(
        encoding='utf-8',
    )
    fleet_mod_src = (REPO_ROOT / 'core' / 'src' / 'monitoring' / 'fleet' / 'mod.rs').read_text(
        encoding='utf-8',
    )
    assert f'pub const CANCEL_GRACE: Duration = Duration::from_secs({int(CANCEL_GRACE_S)});' in stmt_src
    assert (
        f'pub const CANCEL_REQUEST_BOUND: Duration = Duration::from_secs({int(CANCEL_REQUEST_BOUND_S)});'
        in stmt_src
    )
    assert (
        f'pub const FLEET_COLLECT_INTERVAL: Duration = Duration::from_secs({int(FLEET_COLLECT_INTERVAL_S)});'
        in coll_src
    )
    assert (
        f'pub const FLEET_QUERY_TIMEOUT: Duration = Duration::from_secs({int(FLEET_QUERY_TIMEOUT_S)});'
        in fleet_mod_src
    )

    fast = derive_l15_bounds(FAST_TIMING)
    assert fast.pool_timeout_s == WEB_POOL_TIMEOUT_FAST_S == 5
    assert fast.connect_timeout_s == 1.0
    assert fast.cancel_bound_s == 1.0
    assert fast.refuse_request_upper_bound_s == pytest.approx(14.0)
    assert fast.pause_request_lower_bound_s == pytest.approx(1.0 - PAUSE_LOWER_TOLERANCE_S)
    assert fast.pause_request_upper_bound_s == pytest.approx(15.0)
    assert fast.web_metrics_pause_lower_bound_s == pytest.approx(1.0 - PAUSE_LOWER_TOLERANCE_S)
    assert fast.web_metrics_pause_upper_bound_s == pytest.approx(26.0)

    default_b = derive_l15_bounds(DEFAULT_BOUNDS_TIMING)
    assert default_b.pool_timeout_s == WEB_POOL_TIMEOUT_DEFAULT_S == 30
    assert default_b.connect_timeout_s == 10.0
    assert default_b.cancel_bound_s == 5.0
    assert default_b.pause_request_lower_bound_s == pytest.approx(10.0 - PAUSE_LOWER_TOLERANCE_S)
    assert default_b.pause_request_upper_bound_s == pytest.approx(44.0)
    assert default_b.web_metrics_pause_lower_bound_s == pytest.approx(2.0 - PAUSE_LOWER_TOLERANCE_S)

    # Guard web pool-timeout parity and observe-only schema mode across Python, Rust, and TS.
    py_web_src = (TIER1_DIR / 'app' / 'web_mount.py').read_text(encoding='utf-8')
    rust_src = (TIER1_DIR / 'clients' / 'rust' / 'src' / 'lib.rs').read_text(encoding='utf-8')
    rust_main = (TIER1_DIR / 'clients' / 'rust' / 'src' / 'main.rs').read_text(encoding='utf-8')
    ts_src = (TIER1_DIR / 'clients' / 'typescript' / 'app.ts').read_text(encoding='utf-8')
    ts_main = (TIER1_DIR / 'clients' / 'typescript' / 'main.ts').read_text(encoding='utf-8')
    assert 'SchemaMode.OBSERVE_ONLY' in py_web_src
    assert 'SchemaMode::ObserveOnly' in rust_src
    assert 'if first == "metrics"' in rust_main
    assert 'schemaMode: "OBSERVE_ONLY"' in ts_src
    assert 'argv[0] === "metrics"' in ts_main
    assert f'WEB_POOL_TIMEOUT_FAST_S: u32 = {WEB_POOL_TIMEOUT_FAST_S};' in rust_src
    assert f'WEB_POOL_TIMEOUT_DEFAULT_S: u32 = {WEB_POOL_TIMEOUT_DEFAULT_S};' in rust_src
    assert f'WEB_POOL_TIMEOUT_FAST_S = {WEB_POOL_TIMEOUT_FAST_S};' in ts_src
    assert f'WEB_POOL_TIMEOUT_DEFAULT_S = {WEB_POOL_TIMEOUT_DEFAULT_S};' in ts_src
    # Guard that Rust rejects invalid FAULT_POOL_TIMEOUT_S rather than silently ignoring it.
    assert 'bad FAULT_POOL_TIMEOUT_S' in rust_src

    # Python rejects invalid or negative FAULT_POOL_TIMEOUT_S with ValueError.
    for bad in ('abc', '-1'):
        monkeypatch.setenv('FAULT_POOL_TIMEOUT_S', bad)
        with pytest.raises(ValueError):
            _resolve_pool_timeout_override(FAST_TIMING)
    monkeypatch.delenv('FAULT_POOL_TIMEOUT_S', raising=False)


def _sample_l15_cold_base() -> Any:
    from faults.tier1.harness.verdicts import L15ColdBootObservation

    return L15ColdBootObservation(
        client='python',
        proxy_disabled_proven=True,
        ddl_trigger_installed=True,
        ddl_events_count=0,
        meta_status_code=200,
        meta_schema_state='UNKNOWN',
        meta_actions='DISABLED',
        meta_disabled_reason='SCHEMA_UNKNOWN',
        meta_base_path='/monitoring',
        read_status_code=503,
        read_elapsed_s=0.12,
        read_upper_bound_s=14.0,
        recovered_meta_status_code=200,
        recovered_meta_schema_state='MATCH',
        recovered_meta_actions='ENABLED',
        recovered_read_status_code=200,
        web_running_after=True,
    )


def _sample_l15_warm_bases() -> tuple[Any, Any]:
    from faults.tier1.harness.metrics import FLEET_QUERY_NAMES
    from faults.tier1.harness.verdicts import (
        L15FaultMechanism,
        L15FaultSubcaseObservation,
        L15HttpRequestObservation,
    )

    refuse_reqs = (
        L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=503, elapsed_s=0.01),
        L15HttpRequestObservation(route='/monitoring/api/tasks/1', method='GET', status_code=503, elapsed_s=0.012),
        L15HttpRequestObservation(route='/monitoring/api/workers', method='GET', status_code=503, elapsed_s=0.013),
        L15HttpRequestObservation(route='/monitoring/api/tasks/1/cancel', method='POST', status_code=503, elapsed_s=0.014),
    )
    pause_reqs = (
        L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=503, elapsed_s=11.0),
        L15HttpRequestObservation(route='/monitoring/api/tasks/1', method='GET', status_code=503, elapsed_s=11.01),
        L15HttpRequestObservation(route='/monitoring/api/workers', method='GET', status_code=503, elapsed_s=11.01),
        L15HttpRequestObservation(route='/monitoring/api/tasks/1/cancel', method='POST', status_code=503, elapsed_s=11.01),
    )
    per_query_ok = tuple((q, 1) for q in FLEET_QUERY_NAMES)
    refuse = L15FaultSubcaseObservation(
        client='python',
        mechanism=L15FaultMechanism.REFUSE,
        fault_proven_at_source=True,
        pre_fault_backends_connected=True,
        ddl_trigger_installed=True,
        ddl_events_count=0,
        web_requests=refuse_reqs,
        request_lower_bound_s=0.0,
        request_upper_bound_s=14.0,
        meta_status_during_fault=200,
        meta_schema_state_during_fault='MATCH',
        web_metrics_status=200,
        web_metrics_elapsed_s=0.015,
        web_metrics_lower_bound_s=0.0,
        web_metrics_upper_bound_s=20.0,
        web_metrics_failed_queries_count=len(FLEET_QUERY_NAMES),
        expected_fleet_queries=FLEET_QUERY_NAMES,
        collector_running_during_fault=True,
        collector_status_during_fault=200,
        collector_failed_queries_during_fault=len(FLEET_QUERY_NAMES),
        collector_per_query_errors_delta=per_query_ok,
        collector_stale_gauge_absent=True,
        web_running_after_fault=True,
        collector_running_after_fault=True,
        post_recovery_read_status=200,
        post_recovery_meta_schema_state='MATCH',
        post_recovery_collector_failed_queries=0,
        post_recovery_collector_schema_gauge_present=True,
    )
    pause = replace(
        refuse,
        mechanism=L15FaultMechanism.PAUSE,
        web_requests=pause_reqs,
        request_lower_bound_s=0.75,
        request_upper_bound_s=15.0,
        web_metrics_elapsed_s=7.02,
        web_metrics_lower_bound_s=0.75,
        web_metrics_upper_bound_s=26.0,
    )
    return refuse, pause


@pytest.mark.parametrize(
    ('case_id', 'patch', 'expected'),
    [
        ('green', {}, Verdict.GREEN),
        ('setup_failed', {'setup_failed': True}, Verdict.SETUP_FAILED),
        ('cleanup_failed_preserves_green', {'cleanup_failed': True}, Verdict.GREEN),
        ('cleanup_failed_does_not_hide_red', {'meta_schema_state': 'ABSENT', 'cleanup_failed': True}, Verdict.RED),
        ('proxy_not_disabled', {'proxy_disabled_proven': False}, Verdict.INCONCLUSIVE),
        ('ddl_trigger_not_installed', {'ddl_trigger_installed': False}, Verdict.INCONCLUSIVE),
        ('meta_missing', {'meta_status_code': None}, Verdict.INCONCLUSIVE),
        ('fault_did_not_hold_match', {'meta_schema_state': 'MATCH'}, Verdict.INCONCLUSIVE),
        ('fault_did_not_hold_read_200', {'read_status_code': 200}, Verdict.INCONCLUSIVE),
        ('ddl_events_nonzero_red', {'ddl_events_count': 1}, Verdict.RED),
        ('meta_wrong_status_500_red', {'meta_status_code': 500}, Verdict.RED),
        ('meta_reports_absent_red', {'meta_schema_state': 'ABSENT'}, Verdict.RED),
        ('meta_wrong_actions_enabled_red', {'meta_actions': 'ENABLED'}, Verdict.RED),
        ('meta_wrong_reason_red', {'meta_disabled_reason': 'POLICY'}, Verdict.RED),
        ('meta_wrong_base_path_red', {'meta_base_path': '/'}, Verdict.RED),
        ('read_500_red', {'read_status_code': 500}, Verdict.RED),
        ('read_timeout_none_red', {'read_status_code': None, 'read_elapsed_s': 24.0}, Verdict.RED),
        ('read_over_bound_red', {'read_elapsed_s': 20.0}, Verdict.RED),
        ('recovered_meta_not_200_red', {'recovered_meta_status_code': 503}, Verdict.RED),
        ('recovered_meta_still_unknown_red', {'recovered_meta_schema_state': 'UNKNOWN'}, Verdict.RED),
        ('recovered_meta_actions_disabled_red', {'recovered_meta_actions': 'DISABLED'}, Verdict.RED),
        ('recovered_read_503_red', {'recovered_read_status_code': 503}, Verdict.RED),
        ('web_not_running_after_red', {'web_running_after': False}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l15_cold_boot_verdict_cases(
    case_id: str,
    patch: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import decide_l15_cold_boot_verdict

    dec = decide_l15_cold_boot_verdict(replace(_sample_l15_cold_base(), **patch))
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected is Verdict.GREEN:
        assert dec.fault_proof is not None
        assert 'client=python;cold_boot:' in dec.fault_proof
        assert 'ddl_events=0' in dec.fault_proof


@pytest.mark.parametrize(
    ('case_id', 'use_pause', 'patch', 'expected'),
    [
        ('refuse_green', False, {}, Verdict.GREEN),
        ('pause_green', True, {}, Verdict.GREEN),
        ('setup_failed', False, {'setup_failed': True}, Verdict.SETUP_FAILED),
        ('cleanup_failed_preserves_green', False, {'cleanup_failed': True}, Verdict.GREEN),
        ('cleanup_failed_does_not_hide_red', False, {'ddl_events_count': 1, 'cleanup_failed': True}, Verdict.RED),
        ('fault_not_proven_refuse', False, {'fault_proven_at_source': False}, Verdict.INCONCLUSIVE),
        ('fault_not_proven_pause', True, {'fault_proven_at_source': False}, Verdict.INCONCLUSIVE),
        ('pre_fault_not_connected', False, {'pre_fault_backends_connected': False}, Verdict.INCONCLUSIVE),
        ('ddl_trigger_not_installed', False, {'ddl_trigger_installed': False}, Verdict.INCONCLUSIVE),
        ('empty_requests', False, {'web_requests': ()}, Verdict.INCONCLUSIVE),
        ('pause_web_metrics_below_lower_bound', True, {'web_metrics_elapsed_s': 0.05}, Verdict.INCONCLUSIVE),
        ('ddl_events_nonzero_red', False, {'ddl_events_count': 2}, Verdict.RED),
        ('warm_meta_unknown_red', False, {'meta_schema_state_during_fault': 'UNKNOWN'}, Verdict.RED),
        ('warm_meta_absent_red', False, {'meta_schema_state_during_fault': 'ABSENT'}, Verdict.RED),
        ('warm_meta_500_red', False, {'meta_status_during_fault': 500}, Verdict.RED),
        ('web_metrics_500_red', False, {'web_metrics_status': 500}, Verdict.RED),
        ('web_metrics_over_bound_red', True, {'web_metrics_elapsed_s': 30.0}, Verdict.RED),
        ('web_metrics_partial_failed_red', False, {'web_metrics_failed_queries_count': 5}, Verdict.RED),
        ('collector_crashed_during_red', False, {'collector_running_during_fault': False}, Verdict.RED),
        ('collector_status_500_red', False, {'collector_status_during_fault': 500}, Verdict.RED),
        ('collector_partial_failed_red', False, {'collector_failed_queries_during_fault': 6}, Verdict.RED),
        ('collector_stale_gauge_present_red', False, {'collector_stale_gauge_absent': False}, Verdict.RED),
        ('web_dead_after_red', False, {'web_running_after_fault': False}, Verdict.RED),
        ('collector_dead_after_red', False, {'collector_running_after_fault': False}, Verdict.RED),
        ('post_recovery_read_503_red', False, {'post_recovery_read_status': 503}, Verdict.RED),
        ('post_recovery_meta_unknown_red', False, {'post_recovery_meta_schema_state': 'UNKNOWN'}, Verdict.RED),
        ('post_recovery_collector_failed_red', False, {'post_recovery_collector_failed_queries': 1}, Verdict.RED),
        ('post_recovery_collector_missing_schema_gauge_red', False, {'post_recovery_collector_schema_gauge_present': False}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l15_fault_subcase_verdict_cases(
    case_id: str,
    use_pause: bool,
    patch: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import decide_l15_fault_subcase_verdict

    refuse_ok, pause_ok = _sample_l15_warm_bases()
    base = pause_ok if use_pause else refuse_ok
    dec = decide_l15_fault_subcase_verdict(replace(base, **patch))
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected is Verdict.GREEN:
        assert dec.fault_proof is not None
        assert 'ddl_events=0' in dec.fault_proof
        assert 'collector_per_query_err_min=1' in dec.fault_proof


def test_decide_l15_per_query_delta_and_request_edge_cases() -> None:
    from faults.tier1.harness.metrics import FLEET_QUERY_NAMES
    from faults.tier1.harness.verdicts import (
        L15HttpRequestObservation,
        decide_l15_fault_subcase_verdict,
    )

    refuse_ok, pause_ok = _sample_l15_warm_bases()

    # One query incrementing 10x while another query has delta=0 (sum=16 >= 7) MUST be RED.
    skewed_deltas = tuple(
        (q, 0 if i == 0 else (10 if i == 1 else 1))
        for i, q in enumerate(FLEET_QUERY_NAMES)
    )
    assert decide_l15_fault_subcase_verdict(
        replace(refuse_ok, collector_per_query_errors_delta=skewed_deltas),
    ).verdict is Verdict.RED

    # A 200 or 409 during fault means DB answered -> fault didn't hold -> INCONCLUSIVE.
    for leak_status in (200, 409):
        leaked = replace(
            refuse_ok,
            web_requests=(
                L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=leak_status, elapsed_s=0.1),
            ),
        )
        assert decide_l15_fault_subcase_verdict(leaked).verdict is Verdict.INCONCLUSIVE

    # Under db.pause, a 503 finishing below the derived wait floor looks like instant refuse -> INCONCLUSIVE.
    instant_503 = replace(
        pause_ok,
        web_requests=(
            L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=503, elapsed_s=0.01),
        ),
    )
    assert decide_l15_fault_subcase_verdict(instant_503).verdict is Verdict.INCONCLUSIVE

    # HTTP 500 (even fast), timeout, transport error, or latency over bound during fault -> RED.
    for bad_req in (
        L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=500, elapsed_s=0.01),
        L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=None, elapsed_s=25.0, timed_out=True, transport_error='timeout'),
        L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=None, elapsed_s=0.2, transport_error='connection reset'),
        L15HttpRequestObservation(route='/monitoring/api/tasks', method='GET', status_code=503, elapsed_s=20.0),
    ):
        assert decide_l15_fault_subcase_verdict(
            replace(pause_ok, web_requests=(bad_req,)),
        ).verdict is Verdict.RED


# --------------------------------------------------------------------------- #
# L1 probes, metrics gauge parser, outage verifiers, and exception mapping
# --------------------------------------------------------------------------- #


def test_parse_held_ends_gauge() -> None:
    from faults.tier1.harness.metrics import parse_held_ends

    assert parse_held_ends('') == 0
    assert (
        parse_held_ends(
            '# HELP horsies_finalize_held_ends Attempt ends held\n'
            '# TYPE horsies_finalize_held_ends gauge\n'
            'horsies_finalize_held_ends 0\n'
            'horsies_finalize_held_bytes 1024\n',
        )
        == 0
    )
    assert (
        parse_held_ends(
            'horsies_finalize_held_ends 1\n'
            'horsies_worker_claim_passes_total{result="claimed"} 5\n',
        )
        == 1
    )
    assert parse_held_ends('horsies_finalize_held_ends 64.0 1700000000000\n') == 64


def test_classify_and_probe_postgres_liveness(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg

    from faults.tier1.harness.db import (
        classify_postgres_probe_error,
        probe_postgres_liveness,
    )

    class _FakeQueryCanceled(Exception):
        sqlstate = '57014'

    assert classify_postgres_probe_error(TimeoutError('wall')) is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    assert classify_postgres_probe_error(_FakeQueryCanceled('statement timeout')) is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    assert (
        classify_postgres_probe_error(psycopg.OperationalError('connection timeout expired'))
        is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    )
    assert (
        classify_postgres_probe_error(
            psycopg.OperationalError('connection to server at "postgres", port 5432 failed: Connection refused'),
        )
        is PostgresProbeResult.CONNECTION_REFUSED
    )
    assert (
        classify_postgres_probe_error(psycopg.OperationalError('password authentication failed for user "bad"'))
        is PostgresProbeResult.PROBE_ERROR
    )
    assert (
        classify_postgres_probe_error(psycopg.OperationalError('could not translate host name "missing"'))
        is PostgresProbeResult.PROBE_ERROR
    )
    assert classify_postgres_probe_error(ValueError('bad url')) is PostgresProbeResult.PROBE_ERROR

    captured_kwargs: dict[str, Any] = {}
    closed_flags: list[bool] = []

    class _FakeCursor:
        def __init__(self, hang: bool) -> None:
            self._hang = hang

        async def __aenter__(self) -> _FakeCursor:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def execute(self, sql: str) -> None:
            assert sql == 'SELECT 1'
            if self._hang:
                await asyncio.sleep(5.0)

        async def fetchone(self) -> tuple[int]:
            return (1,)

    class _FakeAsyncConn:
        def __init__(self, *, hang: bool = False) -> None:
            self._hang = hang
            self.closed = False

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self._hang)

        async def close(self) -> None:
            self.closed = True
            closed_flags.append(True)

    async def _connect_ok(url: str, **kwargs: Any) -> _FakeAsyncConn:
        captured_kwargs.clear()
        captured_kwargs.update(kwargs)
        return _FakeAsyncConn(hang=False)

    monkeypatch.setattr(psycopg.AsyncConnection, 'connect', _connect_ok)
    assert (
        asyncio.run(
            probe_postgres_liveness(
                'postgresql://example/db',
                connect_timeout_s=1,
                statement_timeout_ms=900,
                wall_timeout_s=1.0,
            ),
        )
        is PostgresProbeResult.ANSWERED
    )
    assert captured_kwargs['connect_timeout'] == 1
    assert captured_kwargs['options'] == '-c statement_timeout=900'
    assert captured_kwargs['autocommit'] is True
    assert closed_flags == [True]

    # Hung SELECT 1 hits wall_timeout_s -> NO_ANSWER_WITHIN_TIMEOUT and closes connection.
    closed_flags.clear()

    async def _connect_hang(url: str, **kwargs: Any) -> _FakeAsyncConn:
        return _FakeAsyncConn(hang=True)

    monkeypatch.setattr(psycopg.AsyncConnection, 'connect', _connect_hang)
    assert (
        asyncio.run(
            probe_postgres_liveness(
                'postgresql://example/db',
                connect_timeout_s=1,
                statement_timeout_ms=1_000,
                wall_timeout_s=0.05,
            ),
        )
        is PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT
    )
    assert closed_flags == [True]

    async def _connect_refused(url: str, **kwargs: Any) -> _FakeAsyncConn:
        raise psycopg.OperationalError('connection to server failed: Connection refused')

    monkeypatch.setattr(psycopg.AsyncConnection, 'connect', _connect_refused)
    assert asyncio.run(probe_postgres_liveness('postgresql://example/db')) is PostgresProbeResult.CONNECTION_REFUSED

    async def _connect_auth_err(url: str, **kwargs: Any) -> _FakeAsyncConn:
        raise psycopg.OperationalError('FATAL: password authentication failed')

    monkeypatch.setattr(psycopg.AsyncConnection, 'connect', _connect_auth_err)
    assert asyncio.run(probe_postgres_liveness('postgresql://example/db')) is PostgresProbeResult.PROBE_ERROR


def test_read_task_detail_raises_closed_monitoring_read_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from horsies.monitoring import MonitoringQueryHistoryContractViolation

    from faults.tier1.harness import public_api

    async def _db_fail(app: Any, task_id: UUID) -> Any:
        return Err(
            MonitoringQueryDatabaseOperationFailed(
                message='db unreachable',
                retryable=True,
                cause=RuntimeError('db unreachable'),
            ),
        )

    monkeypatch.setattr(public_api, 'get_task_detail', _db_fail)
    with pytest.raises(public_api.MonitoringReadError) as exc_info:
        asyncio.run(public_api.read_task_detail(None, uuid4()))  # type: ignore[arg-type]
    assert exc_info.value.kind is public_api.MonitoringReadErrorKind.DATABASE_OPERATION_FAILED

    async def _contract_fail(app: Any, task_id: UUID) -> Any:
        return Err(
            MonitoringQueryHistoryContractViolation(
                message='corrupt history row',
                cause=RuntimeError('corrupt history row'),
            ),
        )

    monkeypatch.setattr(public_api, 'get_task_detail', _contract_fail)
    with pytest.raises(public_api.MonitoringReadError) as exc_info2:
        asyncio.run(public_api.read_task_detail(None, uuid4()))  # type: ignore[arg-type]
    assert exc_info2.value.kind is public_api.MonitoringReadErrorKind.HISTORY_CONTRACT_VIOLATION


def test_l1_verify_outage_active_and_cleared() -> None:
    from types import SimpleNamespace

    from faults.tier1.tests.test_l01_db_outage_at_finalize import (
        _verify_outage_active,
        _verify_outage_cleared,
    )

    class _FakeToxiproxy:
        def __init__(self, proxies: dict[str, dict[str, Any]]) -> None:
            self._proxies = proxies

        def get_proxy(self, name: str) -> dict[str, Any]:
            return self._proxies[name]

    class _FakeDocker:
        def __init__(self, paused: bool) -> None:
            self._paused = paused

        def inspect(self, service: str) -> Any:
            assert service == 'postgres'
            return SimpleNamespace(paused=self._paused)

    # REFUSE: both proxies must be disabled to be active, and both enabled to be cleared.
    env_refuse_active = SimpleNamespace(
        toxiproxy=_FakeToxiproxy({'worker-pg': {'enabled': False}, 'worker-session-pg': {'enabled': False}}),
        docker=_FakeDocker(False),
    )
    assert _verify_outage_active(env_refuse_active, fault_mode=L1FaultMode.REFUSE, case_id='refuse_5s')  # type: ignore[arg-type]
    assert not _verify_outage_cleared(env_refuse_active, fault_mode=L1FaultMode.REFUSE)  # type: ignore[arg-type]

    env_refuse_half = SimpleNamespace(
        toxiproxy=_FakeToxiproxy({'worker-pg': {'enabled': False}, 'worker-session-pg': {'enabled': True}}),
        docker=_FakeDocker(False),
    )
    assert not _verify_outage_active(env_refuse_half, fault_mode=L1FaultMode.REFUSE, case_id='refuse_5s')  # type: ignore[arg-type]
    assert not _verify_outage_cleared(env_refuse_half, fault_mode=L1FaultMode.REFUSE)  # type: ignore[arg-type]

    env_refuse_cleared = SimpleNamespace(
        toxiproxy=_FakeToxiproxy({'worker-pg': {'enabled': True}, 'worker-session-pg': {'enabled': True}}),
        docker=_FakeDocker(False),
    )
    assert not _verify_outage_active(env_refuse_cleared, fault_mode=L1FaultMode.REFUSE, case_id='refuse_5s')  # type: ignore[arg-type]
    assert _verify_outage_cleared(env_refuse_cleared, fault_mode=L1FaultMode.REFUSE)  # type: ignore[arg-type]

    # BLACKHOLE: both proxies must hold timeout=0 toxics with expected case prefixes.
    env_bh_active = SimpleNamespace(
        toxiproxy=_FakeToxiproxy(
            {
                'worker-pg': {
                    'toxics': [{'name': 'l1_blackhole_5s_up', 'type': 'timeout', 'attributes': {'timeout': 0}}],
                },
                'worker-session-pg': {
                    'toxics': [{'name': 'l1_sess_blackhole_5s_up', 'type': 'timeout', 'attributes': {'timeout': 0}}],
                },
            },
        ),
        docker=_FakeDocker(False),
    )
    assert _verify_outage_active(env_bh_active, fault_mode=L1FaultMode.BLACKHOLE, case_id='blackhole_5s')  # type: ignore[arg-type]
    assert not _verify_outage_cleared(env_bh_active, fault_mode=L1FaultMode.BLACKHOLE)  # type: ignore[arg-type]

    env_bh_wrong_timeout = SimpleNamespace(
        toxiproxy=_FakeToxiproxy(
            {
                'worker-pg': {
                    'toxics': [{'name': 'l1_blackhole_5s_up', 'type': 'timeout', 'attributes': {'timeout': 500}}],
                },
                'worker-session-pg': {
                    'toxics': [{'name': 'l1_sess_blackhole_5s_up', 'type': 'timeout', 'attributes': {'timeout': 0}}],
                },
            },
        ),
        docker=_FakeDocker(False),
    )
    assert not _verify_outage_active(env_bh_wrong_timeout, fault_mode=L1FaultMode.BLACKHOLE, case_id='blackhole_5s')  # type: ignore[arg-type]

    env_bh_cleared = SimpleNamespace(
        toxiproxy=_FakeToxiproxy({'worker-pg': {'toxics': []}, 'worker-session-pg': {'toxics': []}}),
        docker=_FakeDocker(False),
    )
    assert _verify_outage_cleared(env_bh_cleared, fault_mode=L1FaultMode.BLACKHOLE)  # type: ignore[arg-type]

    # PAUSE: reflects postgres container paused state.
    env_paused = SimpleNamespace(toxiproxy=_FakeToxiproxy({}), docker=_FakeDocker(True))
    env_unpaused = SimpleNamespace(toxiproxy=_FakeToxiproxy({}), docker=_FakeDocker(False))
    assert _verify_outage_active(env_paused, fault_mode=L1FaultMode.PAUSE, case_id='pause_5s')  # type: ignore[arg-type]
    assert not _verify_outage_cleared(env_paused, fault_mode=L1FaultMode.PAUSE)  # type: ignore[arg-type]
    assert not _verify_outage_active(env_unpaused, fault_mode=L1FaultMode.PAUSE, case_id='pause_5s')  # type: ignore[arg-type]
    assert _verify_outage_cleared(env_unpaused, fault_mode=L1FaultMode.PAUSE)  # type: ignore[arg-type]


def test_l1_execute_row_exception_mapping_and_cleanup_beside_verdict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING
    from faults.tier1.harness.public_api import MonitoringReadError, MonitoringReadErrorKind
    from faults.tier1.tests import test_l01_db_outage_at_finalize as l1_mod

    class _FakeEnv:
        def __init__(self) -> None:
            self.timing = DEFAULT_BOUNDS_TIMING
            self.fault_injected = False
            self.recorded: list[RowRecord] = []

        async def verify_and_record(
            self,
            record: RowRecord,
            *,
            expected_task_ids: list[str] | None = None,
        ) -> None:
            self.recorded.append(record)

    async def _noop_cleanup(
        fault_env: Any,
        *,
        row_id: str,
        cleanup_errors: list[str],
    ) -> None:
        return None

    monkeypatch.setattr(l1_mod, '_verify_row_cleanup', _noop_cleanup)

    spec_a = l1_mod.L1SubcaseSpec('refuse_2s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 2.0)
    spec_b = l1_mod.L1SubcaseSpec('refuse_5s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 5.0)

    # 1. Pre-fault send error on spec_a becomes SETUP_FAILED for spec_a ONLY; spec_b still runs
    #    and its RED (never_terminal=1) is never hidden by sibling SETUP_FAILED.
    async def _run_send_err_then_never_terminal(
        env: Any,
        spec: l1_mod.L1SubcaseSpec,
        *,
        cleanup_errors: list[str],
    ) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
        if spec.case_id == 'refuse_2s':
            env.fault_injected = False
            raise l1_mod._PreFaultSendError('send refused pre-fault')
        env.fault_injected = True
        obs = replace(
            _l1_case('refuse_5s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 1, 5.0),
            completed_count=0,
            verified_results_count=0,
            single_attempt_tasks_count=0,
            never_terminal_count=1,
            status='NEVER_TERMINAL(RUNNING)',
            max_db_flush_after_restore_s=None,
        )
        metrics = {
            'case_id': 'refuse_5s',
            'batch_size': 1,
            'status': 'NEVER_TERMINAL(RUNNING)',
            'completed_count': 0,
            'verified_results_count': 0,
            'single_attempt_tasks_count': 0,
            'held_ends_max_during_outage': 1,
            'max_db_flush_after_restore_s': None,
            'worker_running_after': True,
            'worker_restart_count': 0,
            'exceeds_old_retry_span': True,
        }
        return metrics, obs, ['task-b']

    monkeypatch.setattr(l1_mod, '_run_outage_case', _run_send_err_then_never_terminal)
    env1 = _FakeEnv()
    asyncio.run(
        l1_mod._execute_l1_row(
            env1,  # type: ignore[arg-type]
            row_id='L1-refuse',
            specs=(spec_a, spec_b),
            fault_label='refuse',
            invariant_label='inv',
        ),
    )
    assert len(env1.recorded) == 1
    assert env1.recorded[0].verdict is Verdict.RED
    assert env1.recorded[0].metrics['subcase_verdicts'] == {
        'refuse_2s': 'SETUP_FAILED',
        'refuse_5s': 'RED',
    }

    # 2. MonitoringReadError maps to SETUP_FAILED without swallowing sibling subcases.
    async def _run_monitoring_err(
        env: Any,
        spec: l1_mod.L1SubcaseSpec,
        *,
        cleanup_errors: list[str],
    ) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
        env.fault_injected = True
        raise MonitoringReadError(
            MonitoringReadErrorKind.DATABASE_OPERATION_FAILED,
            'monitoring db lost',
        )

    monkeypatch.setattr(l1_mod, '_run_outage_case', _run_monitoring_err)
    env2 = _FakeEnv()
    asyncio.run(
        l1_mod._execute_l1_row(
            env2,  # type: ignore[arg-type]
            row_id='L1-refuse',
            specs=(spec_a,),
            fault_label='refuse',
            invariant_label='inv',
        ),
    )
    assert env2.recorded[0].verdict is Verdict.SETUP_FAILED

    # 3. AssertionError and unexpected post-fault exceptions propagate (never become SETUP_FAILED).
    async def _run_post_fault_crash(
        env: Any,
        spec: l1_mod.L1SubcaseSpec,
        *,
        cleanup_errors: list[str],
    ) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
        env.fault_injected = True
        raise RuntimeError('unexpected post-fault harness bug')

    monkeypatch.setattr(l1_mod, '_run_outage_case', _run_post_fault_crash)
    with pytest.raises(RuntimeError, match='unexpected post-fault'):
        asyncio.run(
            l1_mod._execute_l1_row(
                _FakeEnv(),  # type: ignore[arg-type]
                row_id='L1-refuse',
                specs=(spec_a,),
                fault_label='refuse',
                invariant_label='inv',
            ),
        )

    async def _run_assertion_err(
        env: Any,
        spec: l1_mod.L1SubcaseSpec,
        *,
        cleanup_errors: list[str],
    ) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
        env.fault_injected = False
        raise AssertionError('internal bug')

    monkeypatch.setattr(l1_mod, '_run_outage_case', _run_assertion_err)
    with pytest.raises(AssertionError, match='internal bug'):
        asyncio.run(
            l1_mod._execute_l1_row(
                _FakeEnv(),  # type: ignore[arg-type]
                row_id='L1-refuse',
                specs=(spec_a,),
                fault_label='refuse',
                invariant_label='inv',
            ),
        )

    # 4. Cleanup errors are recorded beside GREEN verdict (never replacing GREEN with SETUP_FAILED).
    async def _run_green(
        env: Any,
        spec: l1_mod.L1SubcaseSpec,
        *,
        cleanup_errors: list[str],
    ) -> tuple[dict[str, Any], L1SubcaseObservation, list[str]]:
        env.fault_injected = True
        obs = _l1_case('refuse_5s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 1, 5.0)
        metrics = {
            'case_id': 'refuse_5s',
            'batch_size': 1,
            'status': 'COMPLETED',
            'completed_count': 1,
            'verified_results_count': 1,
            'single_attempt_tasks_count': 1,
            'held_ends_max_during_outage': 1,
            'max_db_flush_after_restore_s': 1.2,
            'worker_running_after': True,
            'worker_restart_count': 0,
            'exceeds_old_retry_span': True,
        }
        return metrics, obs, ['task-ok']

    async def _failing_cleanup(
        fault_env: Any,
        *,
        row_id: str,
        cleanup_errors: list[str],
    ) -> None:
        cleanup_errors.append('leftover backend pid=999')

    monkeypatch.setattr(l1_mod, '_run_outage_case', _run_green)
    monkeypatch.setattr(l1_mod, '_verify_row_cleanup', _failing_cleanup)
    env4 = _FakeEnv()
    with pytest.raises(pytest.fail.Exception, match='cleanup errors recorded beside verdict GREEN'):
        asyncio.run(
            l1_mod._execute_l1_row(
                env4,  # type: ignore[arg-type]
                row_id='L1-refuse',
                specs=(spec_b,),
                fault_label='refuse',
                invariant_label='inv',
            ),
        )
    assert len(env4.recorded) == 1
    assert env4.recorded[0].verdict is Verdict.GREEN
    assert env4.recorded[0].metrics['cleanup_errors'] == ['leftover backend pid=999']
    assert 'cleanup_errors=' in env4.recorded[0].summary


# --------------------------------------------------------------------------- #
# L20 & L21: Graceful drain under SIGTERM in outage, and past-regain-bound
# --------------------------------------------------------------------------- #


def test_classify_recovery_evidence_closed() -> None:
    from faults.tier1.harness.verdicts import RecoveryEvidenceKind, classify_recovery_evidence

    assert (
        classify_recovery_evidence(
            'WORKER_CRASHED',
            {'liveness_lock_free_since': '2026-12-01T10:00:00+00:00', 'worker_pid': 42},
        )
        is RecoveryEvidenceKind.OWNER_GONE
    )
    assert (
        classify_recovery_evidence(
            'WORKER_CRASHED',
            {'stale_threshold_ms': 50_000, 'stale_threshold_seconds': 50.0},
        )
        is RecoveryEvidenceKind.BEAT_AGE
    )
    assert (
        classify_recovery_evidence(
            'WORKER_CRASHED',
            {'liveness_lock_free_since': '2026-12-01T10:00:00+00:00', 'stale_threshold_ms': 50_000},
        )
        is RecoveryEvidenceKind.UNKNOWN
    )
    assert classify_recovery_evidence('WORKER_CRASHED', {}) is RecoveryEvidenceKind.UNKNOWN
    assert classify_recovery_evidence('WORKER_CRASHED', None) is RecoveryEvidenceKind.UNKNOWN
    assert (
        classify_recovery_evidence('TASK_EXCEPTION', {'liveness_lock_free_since': 'x'})
        is RecoveryEvidenceKind.NOT_FAILED
    )
    assert classify_recovery_evidence(None, None) is RecoveryEvidenceKind.NOT_FAILED


def test_attempt_recorded_by_kind_helper() -> None:
    from types import SimpleNamespace

    from faults.tier1.harness.metrics import parse_task_run_duration_count
    from faults.tier1.harness.verdicts import (
        attempt_recorded_by_kind,
        parse_docker_rfc3339_epoch,
        parse_owner_gone_lock_free_epoch,
    )

    captured_worker = SimpleNamespace(kind='captured', recorded_by=SimpleNamespace(kind='worker'))
    captured_recovery = SimpleNamespace(kind='captured', recorded_by=SimpleNamespace(kind='recovery'))
    captured_cancel = SimpleNamespace(kind='captured', recorded_by=SimpleNamespace(kind='cancel'))
    not_captured = SimpleNamespace(kind='not_captured')
    malformed = SimpleNamespace(kind='captured', recorded_by=SimpleNamespace(kind=''))

    assert attempt_recorded_by_kind(captured_worker) == 'worker'
    assert attempt_recorded_by_kind(captured_recovery) == 'recovery'
    assert attempt_recorded_by_kind(captured_cancel) == 'cancel'
    assert attempt_recorded_by_kind(not_captured) is None
    assert attempt_recorded_by_kind(malformed) is None
    assert attempt_recorded_by_kind(None) is None

    # parse_owner_gone_lock_free_epoch: ISO-8601 UTC parsed, naive/sentinel/invalid rejected.
    ep_plus = parse_owner_gone_lock_free_epoch(
        {'liveness_lock_free_since': '2026-12-01T10:00:00.250000+00:00'},
    )
    ep_z = parse_owner_gone_lock_free_epoch(
        {'liveness_lock_free_since': '2026-12-01T10:00:00.250000Z'},
    )
    assert ep_plus is not None and ep_z is not None and ep_plus == ep_z
    assert parse_owner_gone_lock_free_epoch({'liveness_lock_free_since': '2026-12-01T10:00:00'}) is None
    assert parse_owner_gone_lock_free_epoch({'liveness_lock_free_since': '0001-01-01T00:00:00Z'}) is None
    assert parse_owner_gone_lock_free_epoch({'liveness_lock_free_since': 'not-a-timestamp'}) is None
    assert parse_owner_gone_lock_free_epoch({'liveness_lock_free_since': 12345}) is None
    assert parse_owner_gone_lock_free_epoch({}) is None
    assert parse_owner_gone_lock_free_epoch(None) is None

    # parse_docker_rfc3339_epoch: handles 9-digit nanoseconds and rejects Docker zero sentinel.
    ep_ns = parse_docker_rfc3339_epoch('2026-12-01T10:00:00.250000999Z')
    assert ep_ns is not None and abs(ep_ns - ep_z) < 0.000002
    assert parse_docker_rfc3339_epoch('0001-01-01T00:00:00Z') is None
    assert parse_docker_rfc3339_epoch('') is None
    assert parse_docker_rfc3339_epoch(None) is None

    # parse_task_run_duration_count: sums matching task label only.
    metrics_text = (
        'horsies_task_run_duration_seconds_count{task="fault_l21_regain_finalize",queue="default",'
        'execution="ISOLATED",outcome="COMPLETED"} 2\n'
        'horsies_task_run_duration_seconds_count{task="other_task",queue="default",'
        'execution="ISOLATED",outcome="COMPLETED"} 5\n'
    )
    assert parse_task_run_duration_count(metrics_text, task_name='fault_l21_regain_finalize') == 2
    assert parse_task_run_duration_count(metrics_text, task_name='missing_task') == 0


def test_stop_bounds_and_liveness_constants_pinned_to_core() -> None:
    from pathlib import Path

    from faults.tier1.app import config as cfg
    from faults.tier1.harness import verdicts as verdicts_mod
    from faults.tier1.tests import test_l20_l21_drain_and_regain as l20_l21_mod

    repo_root = Path(__file__).resolve().parents[3]
    core_src = repo_root / 'core' / 'src'
    assert core_src.is_dir(), f'Expected core/src mount at {core_src}'

    stmt_rs = (core_src / 'db' / 'statement.rs').read_text(encoding='utf-8')
    assert f'pub const CANCEL_GRACE: Duration = Duration::from_secs({cfg.CANCEL_GRACE_MS // 1_000});' in stmt_rs
    assert (
        f'pub const CANCEL_REQUEST_BOUND: Duration = Duration::from_secs({cfg.CANCEL_REQUEST_BOUND_MS // 1_000});'
        in stmt_rs
    )

    chan_rs = (core_src / 'worker' / 'executor' / 'supervisor' / 'channel.rs').read_text(encoding='utf-8')
    assert f'pub const CHILD_KILL_WAIT: Duration = Duration::from_secs({cfg.CHILD_KILL_WAIT_MS // 1_000});' in chan_rs
    assert (
        f'pub const CHILD_STOP_TIMEOUT: Duration = Duration::from_secs({cfg.CHILD_STOP_TIMEOUT_MS // 1_000});'
        in chan_rs
    )

    handler_rs = (core_src / 'worker' / 'executor' / 'handler_child' / 'mod.rs').read_text(encoding='utf-8')
    assert (
        f'pub const HANDLER_STOP_FLUSH: Duration = Duration::from_secs({cfg.HANDLER_STOP_FLUSH_MS // 1_000});'
        in handler_rs
    )
    assert f'const STOP_KILL_WAITS: u32 = {cfg.HANDLER_STOP_KILL_WAITS};' in handler_rs

    liveness_rs = (core_src / 'worker' / 'liveness.rs').read_text(encoding='utf-8')
    assert (
        f'pub const OWNER_GONE_MARGIN: Duration = Duration::from_secs({cfg.OWNER_GONE_MARGIN_MS // 1_000});'
        in liveness_rs
    )
    assert (
        f'pub const LIVENESS_PROBE_INTERVAL: Duration = Duration::from_secs({cfg.LIVENESS_PROBE_INTERVAL_MS // 1_000});'
        in liveness_rs
    )
    assert 'OWNER_GONE_SPAN' not in liveness_rs
    assert f'pub const LIVENESS_LOCK_LOST_EXIT_CODE: i32 = {cfg.LIVENESS_LOCK_LOST_EXIT_CODE};' in liveness_rs
    assert cfg.LIVENESS_LOCK_LOST_EXIT_CODE == verdicts_mod.LIVENESS_LOCK_LOST_EXIT_CODE
    assert (
        f'pub(crate) const WATCH_INTERVAL: Duration = Duration::from_millis({cfg.LIVENESS_WATCH_INTERVAL_MS});'
        in liveness_rs
    )

    beats_rs = (core_src / 'worker' / 'runner_beats.rs').read_text(encoding='utf-8')
    assert (
        f'pub(crate) const WATCH_INTERVAL: Duration = Duration::from_millis({cfg.BEAT_WATCH_INTERVAL_MS});'
        in beats_rs
    )

    claims_rs = (core_src / 'broker' / 'claims.rs').read_text(encoding='utf-8')
    assert f'pub const MAX_RELEASED_CLAIMS: usize = {cfg.MAX_RELEASED_CLAIMS};' in claims_rs
    settle_rs = (core_src / 'broker' / 'workflow_claim_settle.rs').read_text(encoding='utf-8')
    assert f'pub(crate) const MAX_SETTLED_CLAIMS: usize = {cfg.MAX_SETTLED_CLAIMS};' in settle_rs
    stale_rs = (core_src / 'broker' / 'stale_recovery.rs').read_text(encoding='utf-8')
    assert f'pub(crate) const RECOVERY_BATCH_LIMIT: i32 = {cfg.RECOVERY_BATCH_LIMIT:_};' in stale_rs

    probes_rs = (core_src / 'worker' / 'probes.rs').read_text(encoding='utf-8')
    assert f'"{l20_l21_mod.LIVEZ_STOPPING_BODY}\\n"' in probes_rs
    assert f'"{l20_l21_mod.READYZ_STOPPING_BODY}\\n"' in probes_rs

    owner_gone_rs = (core_src / 'worker' / 'recovery' / 'owner_gone.rs').read_text(encoding='utf-8')
    assert '"liveness_lock_free_since":' in owner_gone_rs
    recovery_rs = (core_src / 'worker' / 'recovery.rs').read_text(encoding='utf-8')
    assert '"stale_threshold_ms":' in recovery_rs

    # Verify derived ProfileTiming stop bounds against core/src/worker/stop_bounds.rs.
    assert cfg.STOP_STEPS_AFTER_BATCHER_CLOSE_MS == 77_500
    assert cfg.FAST_TIMING.held_span_s == 25.0
    assert cfg.FAST_TIMING.outcome_write_drain_s == 35.0
    assert cfg.FAST_TIMING.lock_release_bound_ms() == 214_500
    assert cfg.FAST_TIMING.worker_stop_bound_s == 244.5
    assert cfg.DEFAULT_BOUNDS_TIMING.held_span_s == 95.0
    assert cfg.DEFAULT_BOUNDS_TIMING.outcome_write_drain_s == 105.0
    assert cfg.DEFAULT_BOUNDS_TIMING.lock_release_bound_ms() == 632_500
    assert cfg.DEFAULT_BOUNDS_TIMING.worker_stop_bound_s == 662.5
    with pytest.raises(ValueError, match='claim_budget'):
        cfg.FAST_TIMING.lock_release_bound_ms(claim_budget=0)


def _sample_l20_base() -> Any:
    from faults.tier1.harness.verdicts import L20Observation

    return L20Observation(
        expected_tasks=4,
        nominal_outage_s=3.0,
        outage_tolerance_s=8.0,
        refuse_proxies_disabled_initial=True,
        refuse_proxies_disabled_before_restore=True,
        pre_outage_backends_connected=True,
        refuse_backends_dropped_to_zero=True,
        refuse_backends_zero_before_restore=True,
        mode_proven=True,
        marker_ids_match_sent=True,
        started_before_fault_proven=True,
        worker_running_before_sigterm=True,
        metrics_scraped_before_sigterm=True,
        held_ends_before_sigterm=4,
        metrics_scraped_at_sigterm=True,
        held_ends_at_sigterm=4,
        sigterm_offset_s=1.01,
        sigterm_offset_lower_bound_s=0.8,
        sigterm_offset_upper_bound_s=2.5,
        post_sigterm_outage_s=2.01,
        post_sigterm_outage_min_s=1.5,
        actual_outage_s=3.02,
        outage_duration_tolerance_s=0.25,
        outage_overflow_max_s=5.0,
        declared_tolerance_margin_s=1.0,
        worker_stayed_running_until_restore=True,
        worker_entered_stopping_during_outage=True,
        metrics_scraped_after_sigterm=True,
        held_ends_after_sigterm_max=4,
        metrics_scraped_before_restore=True,
        held_ends_before_restore=4,
        worker_exited=True,
        worker_exit_code=0,
        worker_restart_count=0,
        stop_duration_s=3.4,
        worker_stop_bound_s=244.5,
        exit_after_restore_s=1.39,
        reaper_running_after=True,
        reaper_restart_count=0,
        terminal_epochs_proven=True,
        completed_during_outage=False,
        completed_before_worker_exit_proven=True,
        never_terminal_count=0,
        completed_count=4,
        verified_results_count=4,
        result_mismatches_count=0,
        single_attempt_tasks_count=4,
        worker_recorded_tasks_count=4,
    )


@pytest.mark.parametrize(
    ('case_id', 'patch', 'expected'),
    [
        ('green', {}, Verdict.GREEN),
        ('setup_failed', {'setup_failed': True}, Verdict.SETUP_FAILED),
        ('not_exercised', {'expected_tasks': 0}, Verdict.NOT_EXERCISED),
        ('post_fault_error_inconclusive', {'post_fault_error': 'TimeoutError: marker'}, Verdict.INCONCLUSIVE),
        ('proxies_not_disabled_initial', {'refuse_proxies_disabled_initial': False}, Verdict.INCONCLUSIVE),
        ('proxies_not_disabled_before_restore', {'refuse_proxies_disabled_before_restore': False}, Verdict.INCONCLUSIVE),
        ('pre_outage_backends_missing', {'pre_outage_backends_connected': False}, Verdict.INCONCLUSIVE),
        ('refuse_backends_not_zero', {'refuse_backends_dropped_to_zero': False}, Verdict.INCONCLUSIVE),
        ('refuse_backends_reappeared_before_restore', {'refuse_backends_zero_before_restore': False}, Verdict.INCONCLUSIVE),
        ('mode_not_proven', {'mode_proven': False}, Verdict.INCONCLUSIVE),
        ('marker_ids_mismatch', {'marker_ids_match_sent': False}, Verdict.INCONCLUSIVE),
        ('started_before_fault_not_proven', {'started_before_fault_proven': False}, Verdict.INCONCLUSIVE),
        ('worker_dead_before_sigterm', {'worker_running_before_sigterm': False}, Verdict.INCONCLUSIVE),
        ('metrics_not_scraped_before_sigterm', {'metrics_scraped_before_sigterm': False}, Verdict.INCONCLUSIVE),
        ('held_ends_short_before_sigterm', {'held_ends_before_sigterm': 3}, Verdict.INCONCLUSIVE),
        ('metrics_not_scraped_at_sigterm', {'metrics_scraped_at_sigterm': False}, Verdict.INCONCLUSIVE),
        ('held_ends_short_at_sigterm', {'held_ends_at_sigterm': 3}, Verdict.INCONCLUSIVE),
        ('sigterm_offset_none', {'sigterm_offset_s': None}, Verdict.INCONCLUSIVE),
        ('sigterm_offset_too_early', {'sigterm_offset_s': 0.5}, Verdict.INCONCLUSIVE),
        ('sigterm_offset_too_late', {'sigterm_offset_s': 2.8}, Verdict.INCONCLUSIVE),
        ('post_sigterm_outage_none', {'post_sigterm_outage_s': None}, Verdict.INCONCLUSIVE),
        ('post_sigterm_outage_too_short', {'post_sigterm_outage_s': 1.0}, Verdict.INCONCLUSIVE),
        ('actual_outage_none', {'actual_outage_s': None}, Verdict.INCONCLUSIVE),
        ('actual_outage_too_short', {'actual_outage_s': 2.5}, Verdict.INCONCLUSIVE),
        ('actual_outage_overflow', {'actual_outage_s': 8.5}, Verdict.INCONCLUSIVE),
        ('actual_outage_exceeds_declared_tolerance', {'actual_outage_s': 7.5}, Verdict.INCONCLUSIVE),
        ('external_sigkill_137', {'worker_exit_code': 137}, Verdict.INCONCLUSIVE),
        ('reaper_died', {'reaper_running_after': False}, Verdict.INCONCLUSIVE),
        ('reaper_restarted', {'reaper_restart_count': 1}, Verdict.INCONCLUSIVE),
        ('terminal_epochs_missing', {'terminal_epochs_proven': False}, Verdict.INCONCLUSIVE),
        ('completed_during_outage_beats_red', {'completed_during_outage': True, 'worker_exit_code': 79}, Verdict.INCONCLUSIVE),
        ('red_exited_before_restore', {'worker_stayed_running_until_restore': False}, Verdict.RED),
        ('red_stopping_probe_not_entered', {'worker_entered_stopping_during_outage': False}, Verdict.RED),
        ('red_metrics_after_sigterm_missing', {'metrics_scraped_after_sigterm': False}, Verdict.RED),
        ('red_held_ends_dropped_after_sigterm', {'held_ends_after_sigterm_max': 2}, Verdict.RED),
        ('red_metrics_before_restore_missing', {'metrics_scraped_before_restore': False}, Verdict.RED),
        ('red_held_ends_dropped_before_restore', {'held_ends_before_restore': 2}, Verdict.RED),
        ('red_worker_hung_past_stop_bound', {'worker_exited': False, 'worker_exit_code': None, 'stop_duration_s': None}, Verdict.RED),
        ('red_nonzero_exit_79', {'worker_exit_code': 79}, Verdict.RED),
        ('red_nonzero_exit_1', {'worker_exit_code': 1}, Verdict.RED),
        ('red_worker_restarted', {'worker_restart_count': 1}, Verdict.RED),
        ('red_stop_over_worker_stop_bound', {'stop_duration_s': 250.0}, Verdict.RED),
        ('red_exit_before_restore_ts', {'exit_after_restore_s': -0.5}, Verdict.RED),
        ('red_never_terminal', {'never_terminal_count': 1, 'completed_count': 3}, Verdict.RED),
        ('red_completed_short', {'completed_count': 3, 'verified_results_count': 3}, Verdict.RED),
        ('red_result_mismatch', {'verified_results_count': 3, 'result_mismatches_count': 1}, Verdict.RED),
        ('red_multiple_attempts', {'single_attempt_tasks_count': 3}, Verdict.RED),
        ('red_recorded_by_recovery', {'worker_recorded_tasks_count': 3}, Verdict.RED),
        ('red_completed_after_worker_exit', {'completed_before_worker_exit_proven': False}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l20_verdict_all_paths(
    case_id: str,
    patch: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import decide_l20_verdict

    dec = decide_l20_verdict(replace(_sample_l20_base(), **patch))
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert 'db_refuse_sigterm:' in dec.fault_proof
    else:
        assert dec.fault_proof is None


def _sample_l21_base() -> Any:
    from faults.tier1.harness.verdicts import L21Observation, RecoveryEvidenceKind

    return L21Observation(
        expected_tasks=2,
        regain_bound_s=25.0,
        owner_gone_span_s=40.0,
        exit_lower_bound_s=19.0,
        exit_upper_bound_s=27.75,
        outage_past_rb_min_extra_s=15.0,
        outage_duration_s=23.4,
        refuse_proxies_disabled_initial=True,
        refuse_proxies_disabled_at_exit_or_cutoff=True,
        pre_outage_backends_connected=True,
        refuse_backends_dropped_to_zero=True,
        refuse_backends_zero_while_alive=True,
        mode_proven=True,
        marker_ids_match_sent=True,
        returning_markers_match_sent=True,
        started_before_fault_proven=True,
        metrics_scraped_before_exit=True,
        held_ends_before_exit=2,
        ended_bodies_count_before_exit=2,
        live_tasks_at_fault=2,
        worker_exited_during_fault=True,
        worker_exit_code=79,
        worker_restart_count=0,
        time_to_worker_exit_s=23.4,
        pg_worker_exit_epoch=1023.4,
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
        owner_gone_not_eligible_before_exit_count=2,
        owner_gone_terminal_after_span_count=2,
        beat_age_evidence_count=0,
        evidence_kinds=(RecoveryEvidenceKind.OWNER_GONE, RecoveryEvidenceKind.OWNER_GONE),
        reaper_running_after=True,
        reaper_restart_count=0,
    )


@pytest.mark.parametrize(
    ('case_id', 'patch', 'expected'),
    [
        ('green', {}, Verdict.GREEN),
        ('setup_failed', {'setup_failed': True}, Verdict.SETUP_FAILED),
        ('not_exercised', {'expected_tasks': 0}, Verdict.NOT_EXERCISED),
        ('post_fault_error_inconclusive', {'post_fault_error': 'MonitoringReadError: read'}, Verdict.INCONCLUSIVE),
        ('proxies_not_disabled_initial', {'refuse_proxies_disabled_initial': False}, Verdict.INCONCLUSIVE),
        ('proxies_not_disabled_at_exit', {'refuse_proxies_disabled_at_exit_or_cutoff': False}, Verdict.INCONCLUSIVE),
        ('pre_outage_backends_missing', {'pre_outage_backends_connected': False}, Verdict.INCONCLUSIVE),
        ('refuse_backends_not_zero', {'refuse_backends_dropped_to_zero': False}, Verdict.INCONCLUSIVE),
        ('refuse_backends_nonzero_while_alive', {'refuse_backends_zero_while_alive': False}, Verdict.INCONCLUSIVE),
        ('mode_not_proven', {'mode_proven': False}, Verdict.INCONCLUSIVE),
        ('marker_ids_mismatch', {'marker_ids_match_sent': False}, Verdict.INCONCLUSIVE),
        ('returning_markers_mismatch', {'returning_markers_match_sent': False}, Verdict.INCONCLUSIVE),
        ('started_before_fault_not_proven', {'started_before_fault_proven': False}, Verdict.INCONCLUSIVE),
        ('metrics_not_scraped', {'metrics_scraped_before_exit': False}, Verdict.INCONCLUSIVE),
        ('held_ends_mismatch', {'held_ends_before_exit': 1}, Verdict.INCONCLUSIVE),
        ('ended_bodies_mismatch', {'ended_bodies_count_before_exit': 1}, Verdict.INCONCLUSIVE),
        ('extra_live_tasks_not_held_only', {'live_tasks_at_fault': 3}, Verdict.INCONCLUSIVE),
        ('external_sigkill_137', {'worker_exit_code': 137}, Verdict.INCONCLUSIVE),
        ('missing_exit_time', {'time_to_worker_exit_s': None}, Verdict.INCONCLUSIVE),
        ('missing_pg_exit_epoch', {'pg_worker_exit_epoch': None}, Verdict.INCONCLUSIVE),
        ('no_exit_short_outage', {'worker_exited_during_fault': False, 'worker_exit_code': None, 'time_to_worker_exit_s': None, 'pg_worker_exit_epoch': None, 'outage_duration_s': 20.0}, Verdict.INCONCLUSIVE),
        ('reaper_died', {'reaper_running_after': False}, Verdict.INCONCLUSIVE),
        ('reaper_restarted', {'reaper_restart_count': 1}, Verdict.INCONCLUSIVE),
        ('terminal_epochs_missing', {'terminal_epochs_proven': False}, Verdict.INCONCLUSIVE),
        ('inconclusive_beats_red', {'held_ends_before_exit': 1, 'owner_gone_evidence_count': 0}, Verdict.INCONCLUSIVE),
        ('ambiguous_exit_slice_is_inconclusive', {'recovered_in_ambiguous_exit_slice_count': 1, 'recovered_after_exit_count': 1}, Verdict.INCONCLUSIVE),
        ('owner_gone_lock_free_unparsed_inconclusive', {'owner_gone_lock_free_epochs_parsed_count': 1}, Verdict.INCONCLUSIVE),
        ('owner_gone_eligible_before_exit_inconclusive', {'owner_gone_not_eligible_before_exit_count': 1}, Verdict.INCONCLUSIVE),
        ('owner_gone_before_profile_span_inconclusive', {'owner_gone_terminal_after_span_count': 0}, Verdict.INCONCLUSIVE),
        ('red_no_exit_past_rb', {'worker_exited_during_fault': False, 'worker_exit_code': None, 'time_to_worker_exit_s': None, 'pg_worker_exit_epoch': None, 'outage_duration_s': 41.0}, Verdict.RED),
        ('red_wrong_exit_code_77', {'worker_exit_code': 77}, Verdict.RED),
        ('red_wrong_exit_code_0', {'worker_exit_code': 0}, Verdict.RED),
        ('red_worker_restarted', {'worker_restart_count': 1}, Verdict.RED),
        ('red_exit_too_early', {'time_to_worker_exit_s': 5.0}, Verdict.RED),
        ('red_exit_too_late', {'time_to_worker_exit_s': 30.0}, Verdict.RED),
        ('red_peer_recovered_while_alive', {'peer_recovered_while_worker_alive': True}, Verdict.RED),
        ('red_recovered_strictly_before_exit', {'recovered_before_exit_count': 2, 'recovered_after_exit_count': 0}, Verdict.RED),
        ('red_before_exit_beats_ambiguous_slice', {'recovered_before_exit_count': 1, 'recovered_in_ambiguous_exit_slice_count': 1, 'recovered_after_exit_count': 0}, Verdict.RED),
        ('red_never_recovered', {'never_recovered_count': 1, 'recovered_count': 1, 'recovered_after_exit_count': 1}, Verdict.RED),
        ('red_not_worker_crashed', {'worker_crashed_count': 1}, Verdict.RED),
        ('red_multiple_attempts', {'single_attempt_tasks_count': 1}, Verdict.RED),
        ('red_not_recorded_by_recovery', {'recovery_recorded_tasks_count': 1}, Verdict.RED),
        ('red_beat_age_instead_of_owner_gone_fast_interim', {'owner_gone_evidence_count': 0, 'beat_age_evidence_count': 2, 'owner_gone_lock_free_epochs_parsed_count': 0, 'owner_gone_not_eligible_before_exit_count': 0, 'owner_gone_terminal_after_span_count': 0}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l21_verdict_all_paths(
    case_id: str,
    patch: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import decide_l21_verdict

    dec = decide_l21_verdict(replace(_sample_l21_base(), **patch))
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert 'db_refuse_past_rb:' in dec.fault_proof
    else:
        assert dec.fault_proof is None


def test_l20_l21_manifest_entries_registered() -> None:
    import tomllib
    from pathlib import Path

    manifest_path = Path(__file__).resolve().parents[2] / 'manifest.toml'
    entries = tomllib.loads(manifest_path.read_text(encoding='utf-8')).get('entry', [])
    by_id = {str(e['id']): e for e in entries}

    assert by_id['L20']['cell'] == 'task-end-survives-outage/sigterm-in-outage'
    assert by_id['L20']['guarantee'] == 'task-end-survives-outage'
    assert by_id['L20']['client'] == 'python'
    assert by_id['L20']['runner'] == 'harness-row'
    assert by_id['L20']['kind'] == 'ROW'
    assert by_id['L20']['requires'] == ['docker-toxiproxy']

    assert by_id['L21']['cell'] == 'task-end-survives-outage/past-regain-bound'
    assert by_id['L21']['guarantee'] == 'task-end-survives-outage'
    assert by_id['L21']['client'] == 'python'
    assert by_id['L21']['runner'] == 'harness-row'
    assert by_id['L21']['kind'] == 'ROW'
    assert by_id['L21']['requires'] == ['docker-toxiproxy']


def test_count_live_tasks_passes_task_status_enums(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio
    from types import SimpleNamespace

    from horsies import Ok, TaskStatus
    from faults.tier1.harness import public_api as pub_mod

    seen_statuses: list[list[TaskStatus]] = []

    async def _fake_list_tasks(app: Any, **kwargs: Any) -> Ok[Any]:
        seen_statuses.append(list(kwargs['statuses']))
        assert all(isinstance(s, TaskStatus) for s in kwargs['statuses'])
        return Ok(SimpleNamespace(total=2, rows=[]))

    monkeypatch.setattr(pub_mod, 'list_tasks', _fake_list_tasks)
    total = asyncio.run(pub_mod.count_live_tasks(object()))  # type: ignore[arg-type]
    assert total == 2
    assert seen_statuses == [[TaskStatus.PENDING, TaskStatus.CLAIMED, TaskStatus.RUNNING]]


# --------------------------------------------------------------------------- #
# L22 & L23: Below-tolerance lock/pause and online migration DDL behind reader
# --------------------------------------------------------------------------- #


def test_analyze_cancelled_beat_waiters_and_ddl_episode_helpers() -> None:
    from faults.tier1.harness.verdicts import (
        CancelledBeatWaiter,
        DdlWaitEpisode,
        analyze_cancelled_beat_waiters,
    )

    empty = analyze_cancelled_beat_waiters([], beat_interval_s=1.0)
    assert empty.count == 0
    assert empty.min_lifetime_s is None
    assert empty.max_cancel_to_reply_s is None

    stats = analyze_cancelled_beat_waiters(
        [
            CancelledBeatWaiter(pid=101, query_start_epoch=1000.0, gone_epoch=1001.045),
            CancelledBeatWaiter(pid=102, query_start_epoch=1001.5, gone_epoch=1002.620),
        ],
        beat_interval_s=1.0,
    )
    assert stats.count == 2
    assert stats.lifetimes_s == (1.045, 1.12)
    assert stats.cancel_to_reply_samples_s == (0.045, 0.12)
    assert stats.min_lifetime_s == 1.045
    assert stats.max_lifetime_s == 1.12
    assert stats.min_cancel_to_reply_s == 0.045
    assert stats.max_cancel_to_reply_s == 0.12

    ep_with_q = DdlWaitEpisode(
        pid=201,
        xact_start_epoch=1000.0,
        query_start_epoch=1000.01,
        first_seen_epoch=1000.04,
        last_seen_epoch=1008.00,
        gone_epoch=1008.05,
    )
    assert ep_with_q.duration_s == 8.04
    assert ep_with_q.observed_span_s == 7.96

    ep_fallback = DdlWaitEpisode(
        pid=202,
        xact_start_epoch=1000.0,
        query_start_epoch=None,
        first_seen_epoch=1000.05,
        last_seen_epoch=1008.00,
        gone_epoch=1008.06,
    )
    assert ep_fallback.duration_s == 8.01


def test_l22_align_before_next_beat_if_needed_helper(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    from faults.tier1.tests import test_l22_l23_lock_and_ddl as l22_mod

    slept: list[float] = []
    clock_reads = 0
    fake_now = 1010.0

    def _fake_clock(_db_url: str) -> float:
        nonlocal clock_reads
        clock_reads += 1
        return fake_now

    async def _fake_sleep(seconds: float) -> None:
        slept.append(round(seconds, 3))

    monkeypatch.setattr(l22_mod, 'fetch_pg_clock_epoch', _fake_clock)
    monkeypatch.setattr(l22_mod.asyncio, 'sleep', _fake_sleep)

    # Short heartbeat interval (I=1s <= 6s): skips alignment without reading clock or sleeping.
    asyncio.run(
        l22_mod._align_before_next_beat_if_needed(
            'postgresql://unused',
            last_beat_epoch=1000.0,
            runner_heartbeat_s=1.0,
        ),
    )
    assert clock_reads == 0
    assert slept == []

    # Long heartbeat interval (I=30s): target is last_beat + 27s = 1027s; now=1010s -> sleeps 17s.
    asyncio.run(
        l22_mod._align_before_next_beat_if_needed(
            'postgresql://unused',
            last_beat_epoch=1000.0,
            runner_heartbeat_s=30.0,
        ),
    )
    assert clock_reads == 1
    assert slept == [17.0]

    # Long heartbeat interval when already past target (now=1028s > 1027s): no sleep.
    fake_now = 1028.0
    slept.clear()
    asyncio.run(
        l22_mod._align_before_next_beat_if_needed(
            'postgresql://unused',
            last_beat_epoch=1000.0,
            runner_heartbeat_s=30.0,
        ),
    )
    assert clock_reads == 2
    assert slept == []


def test_extract_schema_init_failure_structured_sqlstate_only() -> None:
    from types import SimpleNamespace

    from faults.tier1.harness.verdicts import extract_schema_init_failure

    ok_55p03 = SimpleNamespace(
        code=SimpleNamespace(value='SCHEMA_INIT_FAILED'),
        retryable=True,
        failure_cause=lambda: SimpleNamespace(sqlstate='55P03'),
    )
    res = extract_schema_init_failure(ok_55p03)
    assert res.is_schema_init_failed is True
    assert res.retryable is True
    assert res.sqlstate == '55P03'

    # Error message containing '55P03' without structured sqlstate must NOT match.
    text_only = SimpleNamespace(
        code=SimpleNamespace(value='SCHEMA_INIT_FAILED'),
        retryable=True,
        message='SQLSTATE 55P03 lock not available',
        failure_cause=lambda: RuntimeError('55P03'),
    )
    res_text = extract_schema_init_failure(text_only)
    assert res_text.is_schema_init_failed is True
    assert res_text.sqlstate is None

    wrong_sqlstate = SimpleNamespace(
        code=SimpleNamespace(value='SCHEMA_INIT_FAILED'),
        retryable=True,
        failure_cause=lambda: SimpleNamespace(sqlstate='57014'),
    )
    assert extract_schema_init_failure(wrong_sqlstate).sqlstate == '57014'

    none_res = extract_schema_init_failure(None)
    assert none_res.is_schema_init_failed is False
    assert none_res.retryable is False
    assert none_res.sqlstate is None


def test_l22_l23_constants_pinned_to_core(monkeypatch: pytest.MonkeyPatch) -> None:
    from pathlib import Path

    from horsies import OutageTolerance

    from faults.tier1.app import config as cfg
    from faults.tier1.tests import test_l22_l23_lock_and_ddl as l22_l23_mod

    repo_root = Path(__file__).resolve().parents[3]
    core_src = repo_root / 'core' / 'src'
    assert core_src.is_dir(), f'Expected core/src mount at {core_src}'

    stmt_rs = (core_src / 'db' / 'statement.rs').read_text(encoding='utf-8')
    assert (
        f'pub const CANCEL_GRACE: Duration = Duration::from_secs({cfg.CANCEL_GRACE_MS // 1_000});'
        in stmt_rs
    )
    assert (
        f'pub const CANCEL_REQUEST_BOUND: Duration = Duration::from_secs({cfg.CANCEL_REQUEST_BOUND_MS // 1_000});'
        in stmt_rs
    )

    beats_rs = (core_src / 'worker' / 'runner_beats.rs').read_text(encoding='utf-8')
    assert (
        f'const BEAT_RETRY_FIRST_DELAY: Duration = Duration::from_millis({cfg.BEAT_RETRY_FIRST_DELAY_MS});'
        in beats_rs
    )
    assert (
        f'pub(crate) const BEAT_RETRY_MAX_DELAY: Duration = Duration::from_secs({cfg.BEAT_RETRY_MAX_DELAY_MS // 1_000});'
        in beats_rs
    )
    assert l22_l23_mod.RUNNER_BEAT_SQL_FRAGMENT in beats_rs

    migrations_rs = (core_src / 'broker' / 'migrations.rs').read_text(encoding='utf-8')
    assert f'pub const INSTALL_MAX_ATTEMPTS: u32 = {cfg.MIGRATION_INSTALL_MAX_ATTEMPTS};' in migrations_rs
    assert (
        f'const LOCK_WAIT_FLOOR: Duration = Duration::from_millis({cfg.MIGRATION_LOCK_WAIT_FLOOR_MS});'
        in migrations_rs
    )
    assert f'0..={cfg.MIGRATION_RETRY_JITTER_MAX_MS}_u64' in migrations_rs
    assert f'Duration::from_millis({cfg.MIGRATION_RETRY_BASE_BACKOFF_MS} + jitter_ms)' in migrations_rs
    assert cfg.MIGRATION_EXHAUSTED_MIN_BACKOFF_S == 0.2
    assert cfg.MIGRATION_EXHAUSTED_MAX_BACKOFF_S == 3.2
    assert '"migration_1014_key_horizon"' in migrations_rs
    assert 'locking: MigrationLocking::Online,' in migrations_rs

    # Verify _resolve_outage_tolerance across env unset, none/whitespace, override, and invalid text.
    monkeypatch.delenv('FAULT_OUTAGE_TOLERANCE', raising=False)
    assert cfg._resolve_outage_tolerance(cfg.FAST_TIMING, None) == cfg.FAST_TIMING.outage_tolerance()
    monkeypatch.setenv('FAULT_OUTAGE_TOLERANCE', ' NONE ')
    assert cfg._resolve_outage_tolerance(cfg.FAST_TIMING, None) == OutageTolerance.none()
    none_cfg = cfg.build_app_config(profile_name='fast')
    assert none_cfg.database_outage_tolerance == OutageTolerance.none()
    # Explicit override wins over env value.
    explicit = cfg.DEFAULT_BOUNDS_TIMING.outage_tolerance()
    assert cfg._resolve_outage_tolerance(cfg.FAST_TIMING, explicit) == explicit
    monkeypatch.setenv('FAULT_OUTAGE_TOLERANCE', 'bogus')
    with pytest.raises(
        ValueError,
        match=r'Unknown FAULT_OUTAGE_TOLERANCE=.*expected "" or "none"',
    ):
        cfg.build_app_config(profile_name='fast')


def _sample_l22_base() -> tuple[Any, Any]:
    from faults.tier1.harness.db import PostgresProbeResult
    from faults.tier1.harness.verdicts import (
        L22LockSubcaseObservation,
        L22PauseSubcaseObservation,
    )

    # Default-bounds separated baseline: O=35s < 45.05s < T=60s < RB=95s.
    lock_ok = L22LockSubcaseObservation(
        lock_target_s=45.0,
        actual_lock_s=45.05,
        outage_tolerance_s=60.0,
        no_tolerance_regain_bound_s=35.0,
        regain_bound_s=95.0,
        lock_duration_tolerance_s=0.35,
        lock_overflow_max_s=5.0,
        declared_tolerance_margin_s=1.0,
        regain_bound_margin_s=1.0,
        lock_granted_proven=True,
        worker_blocked_on_lock=True,
        mode_proven=True,
        pre_fault_beats_count=2,
        min_pre_fault_beats=1,
        beats_during_lock_count=0,
        post_unlock_beats_count=2,
        min_post_unlock_beats=1,
        cancelled_beats_count=2,
        min_cancelled_beats=1,
        min_cancelled_lifetime_s=30.01,
        max_cancelled_lifetime_s=30.06,
        cancelled_lifetime_lower_bound_s=29.75,
        cancelled_lifetime_upper_bound_s=40.0,
        max_cancel_to_reply_s=0.06,
        first_beat_after_unlock_s=0.45,
        beat_resume_upper_bound_s=8.0,
        worker_running_throughout=True,
        worker_exit_code=None,
        worker_restart_count=0,
        reaper_running_after=True,
        reaper_restart_count=0,
        task_status='COMPLETED',
        task_result_matched=True,
        task_attempts=1,
    )
    pause_ok = L22PauseSubcaseObservation(
        pause_target_s=45.0,
        actual_pause_s=45.12,
        outage_tolerance_s=60.0,
        no_tolerance_regain_bound_s=35.0,
        regain_bound_s=95.0,
        pause_duration_tolerance_s=0.35,
        pause_overflow_max_s=5.0,
        declared_tolerance_margin_s=1.0,
        regain_bound_margin_s=1.0,
        paused_initial=True,
        paused_before_unpause=True,
        probe_initial=PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT,
        probe_before_unpause=PostgresProbeResult.NO_ANSWER_WITHIN_TIMEOUT,
        mode_proven=True,
        pre_fault_beats_count=2,
        min_pre_fault_beats=1,
        beats_during_pause_count=0,
        post_unpause_beats_count=2,
        min_post_unpause_beats=1,
        first_beat_after_unpause_s=0.52,
        beat_resume_upper_bound_s=18.0,
        worker_running_throughout=True,
        worker_exit_code=None,
        worker_restart_count=0,
        reaper_running_after=True,
        reaper_restart_count=0,
        task_status='COMPLETED',
        task_result_matched=True,
        task_attempts=1,
    )
    return lock_ok, pause_ok


@pytest.mark.parametrize(
    ('case_id', 'lock_patch', 'pause_patch', 'expected'),
    [
        ('green', {}, {}, Verdict.GREEN),
        ('both_none_setup_failed', None, None, Verdict.SETUP_FAILED),
        ('lock_none_setup_failed', None, {}, Verdict.SETUP_FAILED),
        ('pause_none_setup_failed', {}, None, Verdict.SETUP_FAILED),
        ('lock_not_granted', {'lock_granted_proven': False}, {}, Verdict.INCONCLUSIVE),
        ('lock_worker_not_blocked', {'worker_blocked_on_lock': False}, {}, Verdict.INCONCLUSIVE),
        ('lock_beats_during_lock', {'beats_during_lock_count': 1}, {}, Verdict.INCONCLUSIVE),
        ('lock_too_short', {'actual_lock_s': 44.0}, {}, Verdict.INCONCLUSIVE),
        ('lock_past_declared_tolerance', {'lock_target_s': 59.0, 'actual_lock_s': 59.5}, {}, Verdict.INCONCLUSIVE),
        ('lock_past_regain_bound', {'regain_bound_s': 45.5}, {}, Verdict.INCONCLUSIVE),
        (
            'fast_profile_lock_below_no_tolerance_bound',
            {
                'lock_target_s': 6.0,
                'actual_lock_s': 6.05,
                'outage_tolerance_s': 8.0,
                'no_tolerance_regain_bound_s': 17.0,
                'regain_bound_s': 25.0,
            },
            {},
            Verdict.INCONCLUSIVE,
        ),
        (
            'fast_profile_pause_below_no_tolerance_bound',
            {},
            {
                'pause_target_s': 6.0,
                'actual_pause_s': 6.08,
                'outage_tolerance_s': 8.0,
                'no_tolerance_regain_bound_s': 17.0,
                'regain_bound_s': 25.0,
            },
            Verdict.INCONCLUSIVE,
        ),
        (
            'fast_profile_real_defect_still_red',
            {
                'lock_target_s': 6.0,
                'actual_lock_s': 6.05,
                'outage_tolerance_s': 8.0,
                'no_tolerance_regain_bound_s': 17.0,
                'regain_bound_s': 25.0,
                'worker_running_throughout': False,
                'worker_exit_code': 77,
            },
            {
                'pause_target_s': 6.0,
                'actual_pause_s': 6.08,
                'outage_tolerance_s': 8.0,
                'no_tolerance_regain_bound_s': 17.0,
                'regain_bound_s': 25.0,
            },
            Verdict.RED,
        ),
        ('lock_external_sigkill_137', {'worker_running_throughout': False, 'worker_exit_code': 137}, {}, Verdict.INCONCLUSIVE),
        ('lock_reaper_down', {'reaper_running_after': False}, {}, Verdict.INCONCLUSIVE),
        ('pause_not_paused', {}, {'paused_before_unpause': False}, Verdict.INCONCLUSIVE),
        ('pause_probe_answered', {}, {'probe_initial': PostgresProbeResult.ANSWERED}, Verdict.INCONCLUSIVE),
        ('pause_beats_during_pause', {}, {'beats_during_pause_count': 1}, Verdict.INCONCLUSIVE),
        ('pause_past_regain_bound', {}, {'regain_bound_s': 45.5}, Verdict.INCONCLUSIVE),
        ('pause_external_sigkill_137', {}, {'worker_running_throughout': False, 'worker_exit_code': 137}, Verdict.INCONCLUSIVE),
        ('lock_red_beats_pause_inconclusive', {'worker_running_throughout': False, 'worker_exit_code': 77}, {'paused_initial': False}, Verdict.RED),
        ('pause_red_beats_lock_setup_failed', None, {'worker_running_throughout': False, 'worker_exit_code': 77}, Verdict.RED),
        ('lock_red_fail_closed', {'worker_running_throughout': False, 'worker_exit_code': 77}, {}, Verdict.RED),
        ('lock_red_restarted', {'worker_restart_count': 1}, {}, Verdict.RED),
        ('lock_red_too_few_cancels', {'cancelled_beats_count': 0}, {}, Verdict.RED),
        ('lock_red_cancel_too_early', {'min_cancelled_lifetime_s': 20.0}, {}, Verdict.RED),
        ('lock_red_cancel_past_deadline_plus_e', {'max_cancelled_lifetime_s': 42.5}, {}, Verdict.RED),
        ('lock_red_resume_too_slow', {'first_beat_after_unlock_s': 9.5}, {}, Verdict.RED),
        ('lock_red_task_failed', {'task_status': 'FAILED'}, {}, Verdict.RED),
        ('lock_red_result_mismatch', {'task_result_matched': False}, {}, Verdict.RED),
        ('lock_red_multiple_attempts', {'task_attempts': 2}, {}, Verdict.RED),
        ('pause_red_fail_closed', {}, {'worker_running_throughout': False, 'worker_exit_code': 79}, Verdict.RED),
        ('pause_red_resume_too_slow', {}, {'first_beat_after_unpause_s': 20.0}, Verdict.RED),
        ('pause_red_task_failed', {}, {'task_status': 'FAILED'}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l22_verdict_all_paths(
    case_id: str,
    lock_patch: dict[str, Any] | None,
    pause_patch: dict[str, Any] | None,
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import L22Observation, decide_l22_verdict

    lock_ok, pause_ok = _sample_l22_base()
    dec = decide_l22_verdict(
        L22Observation(
            lock_case=None if lock_patch is None else replace(lock_ok, **lock_patch),
            pause_case=None if pause_patch is None else replace(pause_ok, **pause_patch),
        ),
    )
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert 'below_tolerance:' in dec.fault_proof


def _sample_l23_base() -> tuple[Any, Any, Any]:
    from faults.tier1.harness.verdicts import (
        L23ExhaustedSubcaseObservation,
        L23RetrySubcaseObservation,
        L23ZeroToleranceSubcaseObservation,
    )

    exhausted_ok = L23ExhaustedSubcaseObservation(
        expected_lock_wait_s=8.0,
        install_max_attempts=5,
        elapsed_lower_bound_s=38.7,
        elapsed_upper_bound_s=46.2,
        elapsed_s=41.5,
        rewound_to_version=1013,
        expected_rewound_version=1013,
        reader_lock_granted=True,
        live_worker_tolerances_ms=(8_000, 8_000),
        expected_live_worker_tolerance_ms=8_000,
        ddl_wait_episodes_observed=5,
        ddl_episode_durations_s=(8.02, 8.05, 8.01, 8.03, 8.04),
        episode_duration_lower_bound_s=7.5,
        episode_duration_upper_bound_s=9.5,
        queued_keyed_send_blocked_proven=True,
        queued_keyed_send_succeeded=True,
        queued_keyed_send_elapsed_s=8.1,
        queued_keyed_send_upper_bound_s=14.0,
        install_returned_err=True,
        install_failure_is_schema_init=True,
        install_failure_retryable=True,
        install_failure_sqlstate='55P03',
        migrations_max_version_after=1013,
        worker_running_throughout=True,
        worker_exit_code=None,
        reaper_running_after=True,
        reaper_restart_count=0,
    )
    retry_ok = L23RetrySubcaseObservation(
        rewound_to_version=1013,
        expected_rewound_version=1013,
        reader_lock_granted=True,
        first_wait_episode_completed_before_release=True,
        install_succeeded=True,
        migrations_max_version_after=1020,
        expected_final_version=1020,
    )
    zero_ok = L23ZeroToleranceSubcaseObservation(
        rewound_to_version=1013,
        expected_rewound_version=1013,
        reader_lock_granted=True,
        zero_tol_worker_live_and_recorded_zero=True,
        install_returned_err=True,
        install_failure_is_schema_init=True,
        install_failure_retryable=True,
        install_failure_sqlstate='55P03',
        elapsed_s=1.4,
        floor_elapsed_lower_bound_s=0.2,
        floor_elapsed_upper_bound_s=10.0,
        migrations_max_version_after=1013,
        zero_tol_worker_exit_code=0,
    )
    return exhausted_ok, retry_ok, zero_ok


@pytest.mark.parametrize(
    ('case_id', 'ex_patch', 'ret_patch', 'zero_patch', 'expected'),
    [
        ('green', {}, {}, {}, Verdict.GREEN),
        ('all_none_setup_failed', None, None, None, Verdict.SETUP_FAILED),
        ('retry_none_setup_failed', {}, None, {}, Verdict.SETUP_FAILED),
        ('ex_rewind_failed', {'rewound_to_version': 1020}, {}, {}, Verdict.INCONCLUSIVE),
        ('ex_reader_not_granted', {'reader_lock_granted': False}, {}, {}, Verdict.INCONCLUSIVE),
        ('ex_wrong_live_tolerance', {'live_worker_tolerances_ms': (0,)}, {}, {}, Verdict.INCONCLUSIVE),
        ('ex_zero_wait_episodes', {'ddl_wait_episodes_observed': 0}, {}, {}, Verdict.INCONCLUSIVE),
        ('ex_queued_send_not_blocked', {'queued_keyed_send_blocked_proven': False}, {}, {}, Verdict.INCONCLUSIVE),
        ('ex_external_sigkill_137', {'worker_running_throughout': False, 'worker_exit_code': 137}, {}, {}, Verdict.INCONCLUSIVE),
        ('ret_first_wait_not_done', {}, {'first_wait_episode_completed_before_release': False}, {}, Verdict.INCONCLUSIVE),
        ('zero_worker_not_live', {}, {}, {'zero_tol_worker_live_and_recorded_zero': False}, Verdict.INCONCLUSIVE),
        ('ex_red_beats_zero_inconclusive', {'install_failure_sqlstate': '57014'}, {}, {'reader_lock_granted': False}, Verdict.RED),
        ('ex_red_wrong_sqlstate_57014', {'install_failure_sqlstate': '57014'}, {}, {}, Verdict.RED),
        ('ex_red_not_retryable', {'install_failure_retryable': False}, {}, {}, Verdict.RED),
        ('ex_red_too_few_episodes', {'ddl_wait_episodes_observed': 3}, {}, {}, Verdict.RED),
        ('ex_red_too_many_episodes', {'ddl_wait_episodes_observed': 6}, {}, {}, Verdict.RED),
        ('ex_red_episode_duration_below_lower', {'ddl_episode_durations_s': (6.0, 8.0, 8.0, 8.0, 8.0)}, {}, {}, Verdict.RED),
        ('ex_red_episode_duration_above_upper', {'ddl_episode_durations_s': (8.0, 8.0, 11.0, 8.0, 8.0)}, {}, {}, Verdict.RED),
        ('ex_red_episode_duration_count_mismatch', {'ddl_episode_durations_s': (8.0, 8.0, 8.0, 8.0)}, {}, {}, Verdict.RED),
        ('ex_red_elapsed_below_lower', {'elapsed_s': 20.0}, {}, {}, Verdict.RED),
        ('ex_red_elapsed_above_upper', {'elapsed_s': 60.0}, {}, {}, Verdict.RED),
        ('ex_red_queued_send_failed', {'queued_keyed_send_succeeded': False}, {}, {}, Verdict.RED),
        ('ret_red_did_not_install', {}, {'install_succeeded': False}, {}, Verdict.RED),
        ('ret_red_wrong_final_version', {}, {'migrations_max_version_after': 1013}, {}, Verdict.RED),
        ('zero_red_sqlstate_57014_lock_timeout_zero', {}, {}, {'install_failure_sqlstate': '57014'}, Verdict.RED),
        ('zero_red_below_floor_lower_bound', {}, {}, {'elapsed_s': 0.05}, Verdict.RED),
        ('zero_red_exceeded_floor_bound', {}, {}, {'elapsed_s': 25.0}, Verdict.RED),
        ('zero_red_worker_nonzero_exit', {}, {}, {'zero_tol_worker_exit_code': 1}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l23_verdict_all_paths(
    case_id: str,
    ex_patch: dict[str, Any] | None,
    ret_patch: dict[str, Any] | None,
    zero_patch: dict[str, Any] | None,
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import L23Observation, decide_l23_verdict

    ex_ok, ret_ok, zero_ok = _sample_l23_base()
    dec = decide_l23_verdict(
        L23Observation(
            exhausted_case=None if ex_patch is None else replace(ex_ok, **ex_patch),
            retry_case=None if ret_patch is None else replace(ret_ok, **ret_patch),
            zero_tol_case=None if zero_patch is None else replace(zero_ok, **zero_patch),
        ),
    )
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert 'ddl_behind_reader:' in dec.fault_proof


def test_l22_l23_manifest_entries_registered() -> None:
    import tomllib
    from pathlib import Path

    manifest_path = Path(__file__).resolve().parents[2] / 'manifest.toml'
    entries = tomllib.loads(manifest_path.read_text(encoding='utf-8')).get('entry', [])
    by_id = {str(e['id']): e for e in entries}

    assert by_id['L22']['cell'] == 'worker-fails-closed/below-tolerance'
    assert by_id['L22']['guarantee'] == 'worker-fails-closed'
    assert by_id['L22']['client'] == 'python'
    assert by_id['L22']['runner'] == 'harness-row'
    assert by_id['L22']['kind'] == 'ROW'
    assert by_id['L22']['requires'] == ['docker-toxiproxy', 'profile=default-bounds']

    assert by_id['L23']['cell'] == 'worker-fails-closed/ddl-behind-reader'
    assert by_id['L23']['guarantee'] == 'worker-fails-closed'
    assert by_id['L23']['client'] == 'python'
    assert by_id['L23']['runner'] == 'harness-row'
    assert by_id['L23']['kind'] == 'ROW'
    assert by_id['L23']['requires'] == ['docker-toxiproxy']


def test_l22_and_l23_post_fault_operational_errors_map_to_inconclusive() -> None:
    from faults.tier1.harness.verdicts import (
        L22Observation,
        L23Observation,
        decide_l22_verdict,
        decide_l23_verdict,
    )

    lock_ok, pause_ok = _sample_l22_base()
    # Post-fault error (including RuntimeError) in one L22 sub-case -> INCONCLUSIVE (not SETUP_FAILED).
    assert decide_l22_verdict(
        L22Observation(lock_case=None, pause_case=pause_ok, lock_post_fault_error='RuntimeError: pg clock'),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l22_verdict(
        L22Observation(lock_case=lock_ok, pause_case=None, pause_post_fault_error='MonitoringReadError: read'),
    ).verdict is Verdict.INCONCLUSIVE
    # Both post-fault errors -> INCONCLUSIVE.
    assert decide_l22_verdict(
        L22Observation(
            lock_case=None,
            pause_case=None,
            lock_post_fault_error='TimeoutError',
            pause_post_fault_error='RuntimeError',
        ),
    ).verdict is Verdict.INCONCLUSIVE
    # Sibling RED still beats post-fault operational INCONCLUSIVE.
    assert decide_l22_verdict(
        L22Observation(
            lock_case=replace(lock_ok, worker_running_throughout=False, worker_exit_code=77),
            pause_case=None,
            pause_post_fault_error='RuntimeError',
        ),
    ).verdict is Verdict.RED

    ex_ok, ret_ok, zero_ok = _sample_l23_base()
    assert decide_l23_verdict(
        L23Observation(
            exhausted_case=None,
            retry_case=ret_ok,
            zero_tol_case=zero_ok,
            exhausted_post_fault_error='RuntimeError: pg clock',
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l23_verdict(
        L23Observation(
            exhausted_case=ex_ok,
            retry_case=None,
            zero_tol_case=zero_ok,
            retry_post_fault_error='psycopg.OperationalError: dropped',
        ),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l23_verdict(
        L23Observation(
            exhausted_case=ex_ok,
            retry_case=ret_ok,
            zero_tol_case=None,
            zero_tol_post_fault_error='OSError: proc',
        ),
    ).verdict is Verdict.INCONCLUSIVE
    # Sibling RED still beats post-fault INCONCLUSIVE.
    assert decide_l23_verdict(
        L23Observation(
            exhausted_case=replace(ex_ok, install_failure_sqlstate='57014'),
            retry_case=None,
            zero_tol_case=zero_ok,
            retry_post_fault_error='RuntimeError',
        ),
    ).verdict is Verdict.RED


def test_l23_rewind_drop_lists_cover_all_non_idempotent_migrations_from_1014() -> None:
    from faults.tier1.app.config import MIGRATION_ONLINE_LOCK_VERSION
    from faults.tier1.harness.db import (
        RESTORE_VERIFY_INDEXES,
        REWIND_DROP_COLUMNS,
        REWIND_DROP_FUNCTIONS,
        REWIND_DROP_TABLES,
        REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS,
    )

    migrations_dir = REPO_ROOT / 'core' / 'migrations'
    assert migrations_dir.is_dir()
    floor = _rewind_floor_of(migrations_dir)

    listed_tables = {name for _ver, name in REWIND_DROP_TABLES}
    listed_columns = {(tbl, col) for _ver, tbl, col in REWIND_DROP_COLUMNS}
    listed_funcs = {name for _ver, name in REWIND_DROP_FUNCTIONS}
    listed_indexes = {name for _ver, name in RESTORE_VERIFY_INDEXES}
    listed_stubs = {
        (ver, name, ', '.join(p.strip() for p in args.split(',') if p.strip()))
        for ver, name, args in REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS
    }
    created_funcs_in_window: set[str] = set()

    for path in sorted(migrations_dir.glob('*.sql')):
        prefix = path.name.split('_', 1)[0]
        if (
            not prefix.isdigit()
            or int(prefix) < MIGRATION_ONLINE_LOCK_VERSION
            or int(prefix) > floor
        ):
            continue
        ver = int(prefix)
        sql_text = path.read_text(encoding='utf-8')
        for match in re.finditer(
            r'^\s*CREATE\s+TABLE\s+(?!IF\s+NOT\s+EXISTS\b)([a-zA-Z_][a-zA-Z0-9_]*)',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            table_name = match.group(1)
            assert table_name in listed_tables, (
                f'{path.name} creates table {table_name!r} without IF NOT EXISTS; '
                'add it to REWIND_DROP_TABLES in faults/tier1/harness/db.py'
            )
        for match in re.finditer(
            r'^\s*DROP\s+FUNCTION\s+(?!IF\s+EXISTS\b)([a-zA-Z_][a-zA-Z0-9_]*)\s*\(([^)]*)\)',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            func_name = match.group(1)
            norm_args = ', '.join(p.strip() for p in match.group(2).split(',') if p.strip())
            if func_name not in created_funcs_in_window:
                assert (ver, func_name, norm_args) in listed_stubs, (
                    f'{path.name} drops pre-{MIGRATION_ONLINE_LOCK_VERSION} function '
                    f'{func_name}({norm_args}) without IF EXISTS; add it to '
                    'REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS in faults/tier1/harness/db.py'
                )
        for match in re.finditer(
            r'^\s*CREATE\s+FUNCTION\s+([a-zA-Z_][a-zA-Z0-9_]*)',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            func_name = match.group(1)
            assert func_name in listed_funcs, (
                f'{path.name} creates function {func_name!r} without OR REPLACE; '
                'add it to REWIND_DROP_FUNCTIONS in faults/tier1/harness/db.py'
            )
            created_funcs_in_window.add(func_name)
        for match in re.finditer(
            r'^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?!IF\s+NOT\s+EXISTS\b)'
            r'([a-zA-Z_][a-zA-Z0-9_]*)\s+ON\s+([a-zA-Z_][a-zA-Z0-9_]*)',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            idx_name, idx_table = match.group(1), match.group(2)
            assert idx_name in listed_indexes, (
                f'{path.name} creates index {idx_name!r} without IF NOT EXISTS; '
                'add it to RESTORE_VERIFY_INDEXES in faults/tier1/harness/db.py'
            )
            assert idx_table in listed_tables, (
                f'{path.name} creates index {idx_name!r} on table {idx_table!r} not in '
                'REWIND_DROP_TABLES; add explicit DROP INDEX handling in rewind_migrations_from'
            )
        for match in re.finditer(
            r'^\s*CREATE\s+TRIGGER\s+([a-zA-Z_][a-zA-Z0-9_]*)',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            raise AssertionError(
                f'{path.name} creates trigger {match.group(1)!r} without OR REPLACE; '
                'add explicit DROP TRIGGER handling in rewind_migrations_from',
            )
        for match in re.finditer(
            r'^\s*CREATE\s+TYPE\s+([a-zA-Z_][a-zA-Z0-9_]*)',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            raise AssertionError(
                f'{path.name} creates type {match.group(1)!r}; '
                'add explicit DROP TYPE handling in rewind_migrations_from',
            )
        for alter_match in re.finditer(
            r'^\s*ALTER\s+TABLE\s+([a-zA-Z_][a-zA-Z0-9_]*)\b([^;]*);',
            sql_text,
            re.IGNORECASE | re.MULTILINE,
        ):
            alter_table = alter_match.group(1)
            alter_body = alter_match.group(2)
            for col_match in re.finditer(
                r'\bADD\s+(?:COLUMN\s+)?(?!IF\s+NOT\s+EXISTS\b)(?!CONSTRAINT\b)([a-zA-Z_][a-zA-Z0-9_]*)',
                alter_body,
                re.IGNORECASE,
            ):
                col_name = col_match.group(1)
                assert (alter_table, col_name) in listed_columns, (
                    f'{path.name} adds column {alter_table}.{col_name} without IF NOT EXISTS; '
                    'add it to REWIND_DROP_COLUMNS in faults/tier1/harness/db.py'
                )


def _rewind_floor_of(migrations_dir: Path) -> int:
    """The L23 rewind floor of the migration files in ``migrations_dir``."""
    from faults.tier1.app.config import MIGRATION_ONLINE_LOCK_VERSION
    from faults.tier1.harness.db import rewind_floor_version

    migrations = [
        (int(path.name.split('_', 1)[0]), path.read_text(encoding='utf-8'))
        for path in sorted(migrations_dir.glob('*.sql'))
        if path.name.split('_', 1)[0].isdigit()
    ]
    return rewind_floor_version(migrations, first_version=MIGRATION_ONLINE_LOCK_VERSION)


def test_l23_rewind_lists_name_no_migration_after_the_floor() -> None:
    from faults.tier1.app.config import MIGRATION_ONLINE_LOCK_VERSION
    from faults.tier1.harness.db import (
        RESTORE_VERIFY_INDEXES,
        REWIND_DROP_COLUMNS,
        REWIND_DROP_FUNCTIONS,
        REWIND_DROP_TABLES,
        REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS,
        RENAME_STATEMENT_RE,
    )

    migrations_dir = REPO_ROOT / 'core' / 'migrations'
    floor = _rewind_floor_of(migrations_dir)
    assert floor >= MIGRATION_ONLINE_LOCK_VERSION
    listed_versions = [
        *(ver for ver, _name in REWIND_DROP_TABLES),
        *(ver for ver, _tbl, _col in REWIND_DROP_COLUMNS),
        *(ver for ver, _name in REWIND_DROP_FUNCTIONS),
        *(ver for ver, _name, _args in REWIND_RESTORE_PREDECESSOR_FUNCTION_STUBS),
        *(ver for ver, _name in RESTORE_VERIFY_INDEXES),
    ]
    assert all(MIGRATION_ONLINE_LOCK_VERSION <= ver <= floor for ver in listed_versions)
    # The floor is the version before the first migration that renames an object; every later
    # migration is applied forward only.
    renaming = [
        int(path.name.split('_', 1)[0])
        for path in sorted(migrations_dir.glob('*.sql'))
        if path.name.split('_', 1)[0].isdigit()
        and int(path.name.split('_', 1)[0]) >= MIGRATION_ONLINE_LOCK_VERSION
        and RENAME_STATEMENT_RE.search(path.read_text(encoding='utf-8')) is not None
    ]
    assert all(version > floor for version in renaming)


def test_rewind_floor_is_the_version_before_the_first_rename() -> None:
    from faults.tier1.harness.db import rewind_floor_version

    chain = [(1013, 'x'), (1014, 'CREATE TABLE a (id int);'), (1015, 'ALTER TABLE a RENAME TO b;')]
    assert rewind_floor_version(chain, first_version=1014) == 1014
    assert rewind_floor_version(chain[:2], first_version=1014) == 1014
    assert rewind_floor_version(chain[:1], first_version=1014) == 1013
    commented = [(1014, '-- ALTER TABLE a RENAME TO b;\nSELECT 1;'), (1015, 'SELECT 2;')]
    assert rewind_floor_version(commented, first_version=1014) == 1015
    multiline = [(1014, 'SELECT 1;'), (1015, 'ALTER TABLE a\n    RENAME COLUMN c TO d;')]
    assert rewind_floor_version(multiline, first_version=1014) == 1014


def test_parse_cgroup_memory_snapshot_safety_sole_worker_and_bounds() -> None:
    from faults.tier1.app.config import (
        CHILD_CHANNEL_LOST_GRACE_MS,
        CHILD_CRASH_DETECT_BOUND_MS,
        CHILD_DRAIN_DEADLINE_MS,
        CHILD_POLLED_EXIT_INTERVAL_MS,
        DEFAULT_BOUNDS_TIMING,
        FAST_TIMING,
    )
    from faults.tier1.harness.docker_ctl import (
        CGROUP_V2_ABSENT_EXIT_CODE,
        CgroupMemorySnapshot,
        CgroupV2Absent,
        ContainerMemoryLimits,
        DockerCtl,
        parse_cgroup_memory_snapshot,
    )
    from faults.tier1.tests.test_l06_child_oom import (
        L6_MAX_SAFE_MEMORY_LIMIT_BYTES,
        L6_SERVICE,
        L6_SESSION_APP_NAME,
        _compute_min_livez_samples,
        _verify_cgroup_safety,
        _verify_sole_worker_state,
        derive_l6_immediate_crash_bound_s,
    )

    raw_capped = (
        'memory.max=1073741824\n'
        'memory.swap.max=0\n'
        'memory.oom.group=0\n'
        'memory.current=412345678\n'
        '---EVENTS---\n'
        'low 0\n'
        'high 0\n'
        'max 12\n'
        'oom 1\n'
        'oom_kill 2\n'
        'oom_group_kill 0\n'
    )
    snap = parse_cgroup_memory_snapshot(raw_capped)
    assert isinstance(snap, CgroupMemorySnapshot)
    assert snap.memory_max_bytes == 1073741824
    assert snap.swap_max_bytes == 0
    assert snap.oom_group == 0
    assert snap.memory_current_bytes == 412345678
    assert snap.oom_events == 1
    assert snap.oom_kill_events == 2
    assert snap.oom_group_kill_events == 0

    raw_uncapped = (
        'memory.max=max\n'
        'memory.swap.max=max\n'
        'memory.oom.group=0\n'
        'memory.current=123456\n'
        '---EVENTS---\n'
        'oom 0\n'
        'oom_kill 0\n'
        'oom_group_kill 0\n'
    )
    snap_uncapped = parse_cgroup_memory_snapshot(raw_uncapped)
    assert isinstance(snap_uncapped, CgroupMemorySnapshot)
    assert snap_uncapped.memory_max_bytes is None
    assert snap_uncapped.swap_max_bytes is None

    # Missing memory.events section or missing oom_kill key returns CgroupV2Absent.
    assert isinstance(
        parse_cgroup_memory_snapshot('memory.max=1073741824\nmemory.swap.max=0\n'),
        CgroupV2Absent,
    )
    assert isinstance(
        parse_cgroup_memory_snapshot(
            'memory.max=1073741824\nmemory.swap.max=0\n---EVENTS---\noom 0\n',
        ),
        CgroupV2Absent,
    )

    # Cgroup v1 host (exec exits 2 because /sys/fs/cgroup/memory.events is absent) -> CgroupV2Absent.
    ctl = DockerCtl.__new__(DockerCtl)
    ctl.exec_run = lambda service, cmd, timeout=30.0: (CGROUP_V2_ABSENT_EXIT_CODE, '')  # type: ignore[method-assign]
    v1_read = ctl.read_cgroup_memory(L6_SERVICE)
    assert isinstance(v1_read, CgroupV2Absent)
    assert 'cgroup v1' in v1_read.reason

    ok_limits = ContainerMemoryLimits(
        memory_bytes=1073741824,
        memory_swap_bytes=1073741824,
        oom_killed=False,
    )
    assert _verify_cgroup_safety(ok_limits, snap) == (True, 'ok')
    assert not _verify_cgroup_safety(replace(ok_limits, memory_bytes=0), snap)[0]
    assert not _verify_cgroup_safety(
        replace(ok_limits, memory_bytes=L6_MAX_SAFE_MEMORY_LIMIT_BYTES + 1),
        snap,
    )[0]
    assert not _verify_cgroup_safety(replace(ok_limits, memory_swap_bytes=2 * 1073741824), snap)[0]
    assert not _verify_cgroup_safety(ok_limits, snap_uncapped)[0]
    assert not _verify_cgroup_safety(ok_limits, replace(snap, swap_max_bytes=1024))[0]
    assert not _verify_cgroup_safety(ok_limits, replace(snap, oom_group=1))[0]

    # Sole-worker safety gate checks both Compose services and PostgreSQL liveness locks.
    ok_services = ('postgres', 'toxiproxy', L6_SERVICE)
    ok_rows = [('worker-1', L6_SESSION_APP_NAME)]
    assert _verify_sole_worker_state(ok_services, ok_rows) == (True, 'ok')
    assert not _verify_sole_worker_state((*ok_services, 'worker-direct'), ok_rows)[0]
    assert not _verify_sole_worker_state(('postgres', 'toxiproxy'), ok_rows)[0]
    assert not _verify_sole_worker_state(ok_services, [])[0]
    assert not _verify_sole_worker_state(
        ok_services,
        [('worker-1', L6_SESSION_APP_NAME), ('worker-2', 'fault_worker_direct_session')],
    )[0]
    assert not _verify_sole_worker_state(ok_services, [('worker-1', 'fault_worker_session')])[0]

    # Derived crash bound stays strictly below stale-running threshold and matches core constants.
    fast_bound = derive_l6_immediate_crash_bound_s(FAST_TIMING)
    default_bound = derive_l6_immediate_crash_bound_s(DEFAULT_BOUNDS_TIMING)
    assert 0.0 < fast_bound < FAST_TIMING.running_stale_s
    assert 0.0 < default_bound < DEFAULT_BOUNDS_TIMING.running_stale_s
    assert CHILD_CRASH_DETECT_BOUND_MS == (
        CHILD_POLLED_EXIT_INTERVAL_MS + CHILD_CHANNEL_LOST_GRACE_MS + CHILD_DRAIN_DEADLINE_MS
    )

    exit_watch_rs = (
        REPO_ROOT / 'core' / 'src' / 'worker' / 'executor' / 'supervisor' / 'exit_watch.rs'
    ).read_text(encoding='utf-8')
    channel_rs = (
        REPO_ROOT / 'core' / 'src' / 'worker' / 'executor' / 'supervisor' / 'channel.rs'
    ).read_text(encoding='utf-8')
    assert f'POLLED_EXIT_INTERVAL: Duration = Duration::from_millis({CHILD_POLLED_EXIT_INTERVAL_MS})' in exit_watch_rs
    assert f'CHANNEL_LOST_GRACE: Duration = Duration::from_millis({CHILD_CHANNEL_LOST_GRACE_MS})' in channel_rs
    assert f'DRAIN_DEADLINE: Duration = Duration::from_secs({CHILD_DRAIN_DEADLINE_MS // 1000})' in channel_rs

    assert _compute_min_livez_samples(0.5) == 2
    assert _compute_min_livez_samples(10.0) == 5


@pytest.mark.asyncio
async def test_l6_wait_children_replaced_returns_on_timeout_and_tracks_final_scrape() -> None:
    from types import SimpleNamespace

    from faults.tier1.harness.docker_ctl import ChildProcState
    from faults.tier1.tests.test_l06_child_oom import _wait_children_replaced_and_proc_gone

    class _FakeDocker:
        def sample_proc_state(self, service: str, pid: int) -> ChildProcState:
            return ChildProcState.RUNNING

    class _FailingMetrics:
        def __init__(self) -> None:
            self.calls = 0

        def get_metrics_text(self) -> str:
            self.calls += 1
            if self.calls == 1:
                return 'horsies_worker_children_replaced_total{execution="ISOLATED",reason="child_died"} 0\n'
            raise TimeoutError('metrics scrape timeout')

    fake_env = SimpleNamespace(docker=_FakeDocker())
    metrics = _FailingMetrics()
    delta, state, ok_count, fail_count, final_ok = await _wait_children_replaced_and_proc_gone(
        fake_env,  # type: ignore[arg-type]
        metrics_client=metrics,  # type: ignore[arg-type]
        execution='ISOLATED',
        replaced_before=0,
        killed_pid=1234,
        timeout_s=0.05,
        poll_s=0.01,
    )
    assert delta == 0
    assert state is ChildProcState.RUNNING
    assert ok_count == 1
    assert fail_count >= 1
    assert final_ok is False


def test_parse_children_replaced_and_catalog_pin() -> None:
    from faults.tier1.harness.metrics import parse_children_replaced

    sample = (
        '# TYPE horsies_worker_children_replaced_total counter\n'
        'horsies_worker_children_replaced_total{execution="ISOLATED",reason="child_died"} 1\n'
        'horsies_worker_children_replaced_total{execution="ISOLATED",reason="channel_lost"} 2\n'
        'horsies_worker_children_replaced_total{execution="SHARED_ASYNC",reason="child_died"} 4\n'
    )
    assert parse_children_replaced('', execution='ISOLATED') == 0
    assert parse_children_replaced(sample, execution='ISOLATED') == 3
    assert parse_children_replaced(sample, execution='SHARED_ASYNC') == 4
    assert parse_children_replaced(sample, execution='SHARED_THREAD') == 0

    catalog_path = REPO_ROOT / 'core' / 'src' / 'telemetry' / 'catalog_snapshot.txt'
    assert catalog_path.is_file()
    assert 'horsies_worker_children_replaced_total' in catalog_path.read_text(encoding='utf-8')


def _sample_l6_base() -> tuple[Any, Any]:
    from faults.tier1.harness.docker_ctl import ChildProcState
    from faults.tier1.harness.verdicts import (
        HttpProbeOutcome,
        L6IsolatedSubcaseObservation,
        L6SharedAsyncSubcaseObservation,
    )

    iso = L6IsolatedSubcaseObservation(
        expected_siblings=3,
        immediate_crash_bound_s=20.25,
        mode_proven=True,
        marker_ids_match_sent=True,
        distinct_pids_count=4,
        parent_pid_shared=True,
        started_before_fault_proven=True,
        worker_running_throughout=True,
        worker_running_after=True,
        worker_parent_proc_state_after=ChildProcState.RUNNING,
        worker_container_pid_unchanged=True,
        worker_exit_code=None,
        worker_restart_count=0,
        watchdog_triggered=False,
        oom_kill=OomKillCounterRead(delta=1),
        worker_docker_oom_killed=False,
        oom_group_kill_delta=0,
        metrics_scrape_ok_count=2,
        metrics_scrape_failed_count=0,
        metrics_final_scrape_ok=True,
        children_replaced_delta=1,
        worker_livez_ok_count=4,
        worker_livez_non_200_count=0,
        worker_livez_probe_failed_count=0,
        min_worker_livez_samples=2,
        worker_livez_and_readyz_after=HttpProbeOutcome.OK,
        rogue_status='FAILED',
        rogue_error_code='WORKER_CRASHED',
        rogue_attempts_count=1,
        rogue_single_started_at_proven=True,
        rogue_start_markers_count=1,
        rogue_recorded_by='worker',
        rogue_time_to_terminal_s=2.4,
        rogue_proc_state_after=ChildProcState.GONE,
        sibling_proc_states_after=(
            ChildProcState.RUNNING,
            ChildProcState.RUNNING,
            ChildProcState.RUNNING,
        ),
        siblings_completed_count=3,
        siblings_value_matched_count=3,
        siblings_single_attempt_count=3,
        siblings_same_pid_count=3,
        followup_isolated_succeeded=True,
    )
    sa = L6SharedAsyncSubcaseObservation(
        expected_tasks=4,
        immediate_crash_bound_s=20.25,
        mode_proven=True,
        marker_ids_match_sent=True,
        shared_distinct_pids_count=1,
        parent_pid_shared=True,
        started_before_fault_proven=True,
        worker_running_throughout=True,
        worker_running_after=True,
        worker_parent_proc_state_after=ChildProcState.RUNNING,
        worker_container_pid_unchanged=True,
        worker_exit_code=None,
        worker_restart_count=0,
        watchdog_triggered=False,
        oom_kill=OomKillCounterRead(delta=1),
        worker_docker_oom_killed=False,
        oom_group_kill_delta=0,
        metrics_scrape_ok_count=2,
        metrics_scrape_failed_count=0,
        metrics_final_scrape_ok=True,
        children_replaced_delta=1,
        worker_livez_ok_count=4,
        worker_livez_non_200_count=0,
        worker_livez_probe_failed_count=0,
        min_worker_livez_samples=2,
        worker_livez_and_readyz_after=HttpProbeOutcome.OK,
        failed_worker_crashed_count=4,
        single_attempt_tasks_count=4,
        single_started_at_tasks_count=4,
        single_start_marker_tasks_count=4,
        worker_recorded_tasks_count=4,
        max_time_to_terminal_s=2.1,
        shared_proc_state_after=ChildProcState.GONE,
        followup_shared_async_succeeded=True,
        followup_shared_async_new_pid=True,
    )
    return iso, sa


@pytest.mark.parametrize(
    ('case_id', 'safety', 'sole', 'iso_patch', 'extra', 'expected'),
    [
        ('green', True, True, {}, {}, Verdict.GREEN),
        ('unsafe_cgroup_not_exercised', False, True, {}, {}, Verdict.NOT_EXERCISED),
        ('not_sole_worker_not_exercised', True, False, {}, {}, Verdict.NOT_EXERCISED),
        ('setup_error_before_not_exercised', False, False, None, {'setup_error': 'boot failed'}, Verdict.SETUP_FAILED),
        ('post_fault_error_inconclusive', True, True, None, {'post_fault_error': 'pg'}, Verdict.INCONCLUSIVE),
        ('none_case_not_exercised', True, True, None, {}, Verdict.NOT_EXERCISED),
        ('mode_proven_false', True, True, {'mode_proven': False}, {}, Verdict.INCONCLUSIVE),
        ('marker_ids_mismatch', True, True, {'marker_ids_match_sent': False}, {}, Verdict.INCONCLUSIVE),
        ('wrong_distinct_pids', True, True, {'distinct_pids_count': 3}, {}, Verdict.INCONCLUSIVE),
        ('parent_pid_not_shared', True, True, {'parent_pid_shared': False}, {}, Verdict.INCONCLUSIVE),
        ('started_before_fault_false', True, True, {'started_before_fault_proven': False}, {}, Verdict.INCONCLUSIVE),
        ('no_oom_kill', True, True, {'oom_kill': OomKillCounterRead(delta=0)}, {}, Verdict.INCONCLUSIVE),
        ('oom_group_kill', True, True, {'oom_group_kill_delta': 1}, {}, Verdict.INCONCLUSIVE),
        ('container_exit_137_without_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterRead(delta=0)}, {}, Verdict.INCONCLUSIVE),
        ('container_exit_1_with_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 1, 'oom_kill': OomKillCounterRead(delta=1)}, {}, Verdict.INCONCLUSIVE),
        ('container_exit_137_with_oom_red', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterRead(delta=1)}, {}, Verdict.RED),
        ('exit_137_not_read_docker_oom_red', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterNotReadAfterStop(), 'worker_docker_oom_killed': True}, {}, Verdict.RED),
        ('exit_137_not_read_no_docker_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterNotReadAfterStop(), 'worker_docker_oom_killed': False}, {}, Verdict.INCONCLUSIVE),
        ('exit_1_not_read_docker_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 1, 'oom_kill': OomKillCounterNotReadAfterStop(), 'worker_docker_oom_killed': True}, {}, Verdict.INCONCLUSIVE),
        ('running_not_read_inconclusive', True, True, {'oom_kill': OomKillCounterNotReadAfterStop()}, {}, Verdict.INCONCLUSIVE),
        ('watchdog_without_oom_inconclusive', True, True, {'watchdog_triggered': True, 'oom_kill': OomKillCounterRead(delta=0)}, {}, Verdict.INCONCLUSIVE),
        ('watchdog_with_oom_red', True, True, {'watchdog_triggered': True, 'oom_kill': OomKillCounterRead(delta=1)}, {}, Verdict.RED),
        ('zero_metrics_scrapes', True, True, {'metrics_scrape_ok_count': 0}, {}, Verdict.INCONCLUSIVE),
        ('final_scrape_failed_with_zero_replaced_inconclusive', True, True, {'children_replaced_delta': 0, 'metrics_final_scrape_ok': False}, {}, Verdict.INCONCLUSIVE),
        ('final_scrape_failed_with_replaced_ge_1_green', True, True, {'children_replaced_delta': 1, 'metrics_final_scrape_ok': False}, {}, Verdict.GREEN),
        ('too_few_livez_ok_due_to_probe_failed', True, True, {'worker_livez_ok_count': 1, 'worker_livez_probe_failed_count': 3}, {}, Verdict.INCONCLUSIVE),
        ('livez_non_200_red', True, True, {'worker_livez_ok_count': 1, 'worker_livez_non_200_count': 1}, {}, Verdict.RED),
        ('after_probe_failed_inconclusive', True, True, {'worker_livez_and_readyz_after': 'PROBE_FAILED'}, {}, Verdict.INCONCLUSIVE),
        ('after_not_sampled_inconclusive', True, True, {'worker_livez_and_readyz_after': 'NOT_SAMPLED'}, {}, Verdict.INCONCLUSIVE),
        ('after_not_ok_status_red', True, True, {'worker_livez_and_readyz_after': 'NOT_OK_STATUS'}, {}, Verdict.RED),
        ('parent_proc_probe_failed_inconclusive', True, True, {'worker_parent_proc_state_after': 'PROBE_FAILED'}, {}, Verdict.INCONCLUSIVE),
        ('rogue_proc_probe_failed_inconclusive', True, True, {'rogue_proc_state_after': 'PROBE_FAILED'}, {}, Verdict.INCONCLUSIVE),
        ('sibling_proc_probe_failed_inconclusive', True, True, {'sibling_proc_states_after': ('RUNNING', 'PROBE_FAILED', 'RUNNING')}, {}, Verdict.INCONCLUSIVE),
        ('parent_pid_changed_red', True, True, {'worker_container_pid_unchanged': False}, {}, Verdict.RED),
        ('worker_restarted_red', True, True, {'worker_restart_count': 1}, {}, Verdict.RED),
        ('rogue_completed_red', True, True, {'rogue_status': 'COMPLETED', 'rogue_error_code': None}, {}, Verdict.RED),
        ('rogue_single_started_at_false_red', True, True, {'rogue_single_started_at_proven': False}, {}, Verdict.RED),
        ('rogue_two_starts_red', True, True, {'rogue_start_markers_count': 2}, {}, Verdict.RED),
        ('rogue_stale_recovery_red', True, True, {'rogue_recorded_by': 'recovery'}, {}, Verdict.RED),
        ('rogue_slow_crash_red', True, True, {'rogue_time_to_terminal_s': 25.0}, {}, Verdict.RED),
        ('not_replaced_red', True, True, {'children_replaced_delta': 0}, {}, Verdict.RED),
        ('sibling_killed_red', True, True, {'siblings_completed_count': 2}, {}, Verdict.RED),
        ('sibling_pid_changed_red', True, True, {'siblings_same_pid_count': 2}, {}, Verdict.RED),
        ('followup_failed_red', True, True, {'followup_isolated_succeeded': False}, {}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l06_isolated_verdict_all_paths(
    case_id: str,
    safety: bool,
    sole: bool,
    iso_patch: dict[str, Any] | None,
    extra: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.docker_ctl import ChildProcState
    from faults.tier1.harness.verdicts import (
        HttpProbeOutcome,
        L6IsolatedRowObservation,
        decide_l06_isolated_verdict,
    )

    iso_ok, _ = _sample_l6_base()
    patched = None
    if iso_patch is not None:
        norm = dict(iso_patch)
        if isinstance(norm.get('worker_livez_and_readyz_after'), str):
            norm['worker_livez_and_readyz_after'] = HttpProbeOutcome(norm['worker_livez_and_readyz_after'])
        for k in ('worker_parent_proc_state_after', 'rogue_proc_state_after'):
            if isinstance(norm.get(k), str):
                norm[k] = ChildProcState(norm[k])
        if 'sibling_proc_states_after' in norm:
            norm['sibling_proc_states_after'] = tuple(ChildProcState(s) for s in norm['sibling_proc_states_after'])
        patched = replace(iso_ok, **norm)

    dec = decide_l06_isolated_verdict(
        L6IsolatedRowObservation(
            cgroup_safety_proven=safety,
            sole_worker_proven=sole,
            memory_max_bytes=1024 * 1024 * 1024,
            swap_max_bytes=0,
            oom_group=0,
            case=patched,
            **extra,
        ),
    )
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert dec.fault_proof.startswith('child_oom_cgroup(')
        assert 'harness_starts=' in dec.fault_proof
        assert 'started_at1=' in dec.fault_proof


@pytest.mark.parametrize(
    ('case_id', 'safety', 'sole', 'sa_patch', 'extra', 'expected'),
    [
        ('green', True, True, {}, {}, Verdict.GREEN),
        ('unsafe_cgroup_not_exercised', False, True, {}, {}, Verdict.NOT_EXERCISED),
        ('not_sole_worker_not_exercised', True, False, {}, {}, Verdict.NOT_EXERCISED),
        ('setup_error_before_not_exercised', False, False, None, {'setup_error': 'boot failed'}, Verdict.SETUP_FAILED),
        ('post_fault_error_inconclusive', True, True, None, {'post_fault_error': 'pg'}, Verdict.INCONCLUSIVE),
        ('mode_proven_false', True, True, {'mode_proven': False}, {}, Verdict.INCONCLUSIVE),
        ('marker_ids_mismatch', True, True, {'marker_ids_match_sent': False}, {}, Verdict.INCONCLUSIVE),
        ('not_colocated', True, True, {'shared_distinct_pids_count': 2}, {}, Verdict.INCONCLUSIVE),
        ('parent_pid_not_shared', True, True, {'parent_pid_shared': False}, {}, Verdict.INCONCLUSIVE),
        ('started_before_fault_false', True, True, {'started_before_fault_proven': False}, {}, Verdict.INCONCLUSIVE),
        ('no_oom_kill', True, True, {'oom_kill': OomKillCounterRead(delta=0)}, {}, Verdict.INCONCLUSIVE),
        ('oom_group_kill', True, True, {'oom_group_kill_delta': 1}, {}, Verdict.INCONCLUSIVE),
        ('container_exit_137_without_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterRead(delta=0)}, {}, Verdict.INCONCLUSIVE),
        ('container_exit_1_with_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 1, 'oom_kill': OomKillCounterRead(delta=1)}, {}, Verdict.INCONCLUSIVE),
        ('container_exit_137_with_oom_red', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterRead(delta=1)}, {}, Verdict.RED),
        ('exit_137_not_read_docker_oom_red', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterNotReadAfterStop(), 'worker_docker_oom_killed': True}, {}, Verdict.RED),
        ('exit_137_not_read_no_docker_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 137, 'oom_kill': OomKillCounterNotReadAfterStop(), 'worker_docker_oom_killed': False}, {}, Verdict.INCONCLUSIVE),
        ('exit_1_not_read_docker_oom_inconclusive', True, True, {'worker_running_throughout': False, 'worker_exit_code': 1, 'oom_kill': OomKillCounterNotReadAfterStop(), 'worker_docker_oom_killed': True}, {}, Verdict.INCONCLUSIVE),
        ('running_not_read_inconclusive', True, True, {'oom_kill': OomKillCounterNotReadAfterStop()}, {}, Verdict.INCONCLUSIVE),
        ('watchdog_without_oom_inconclusive', True, True, {'watchdog_triggered': True, 'oom_kill': OomKillCounterRead(delta=0)}, {}, Verdict.INCONCLUSIVE),
        ('watchdog_with_oom_red', True, True, {'watchdog_triggered': True, 'oom_kill': OomKillCounterRead(delta=1)}, {}, Verdict.RED),
        ('zero_metrics_scrapes', True, True, {'metrics_scrape_ok_count': 0}, {}, Verdict.INCONCLUSIVE),
        ('final_scrape_failed_zero_replaced_inconclusive', True, True, {'children_replaced_delta': 0, 'metrics_final_scrape_ok': False}, {}, Verdict.INCONCLUSIVE),
        ('too_few_livez_ok', True, True, {'worker_livez_ok_count': 1, 'worker_livez_probe_failed_count': 3}, {}, Verdict.INCONCLUSIVE),
        ('livez_non_200_red', True, True, {'worker_livez_ok_count': 1, 'worker_livez_non_200_count': 1}, {}, Verdict.RED),
        ('after_probe_failed_inconclusive', True, True, {'worker_livez_and_readyz_after': 'PROBE_FAILED'}, {}, Verdict.INCONCLUSIVE),
        ('after_not_ok_status_red', True, True, {'worker_livez_and_readyz_after': 'NOT_OK_STATUS'}, {}, Verdict.RED),
        ('parent_proc_probe_failed_inconclusive', True, True, {'worker_parent_proc_state_after': 'PROBE_FAILED'}, {}, Verdict.INCONCLUSIVE),
        ('shared_proc_probe_failed_inconclusive', True, True, {'shared_proc_state_after': 'PROBE_FAILED'}, {}, Verdict.INCONCLUSIVE),
        ('parent_pid_changed_red', True, True, {'worker_container_pid_unchanged': False}, {}, Verdict.RED),
        ('worker_restarted_red', True, True, {'worker_restart_count': 1}, {}, Verdict.RED),
        ('neighbor_survived_red', True, True, {'failed_worker_crashed_count': 3}, {}, Verdict.RED),
        ('single_started_at_short_red', True, True, {'single_started_at_tasks_count': 3}, {}, Verdict.RED),
        ('double_start_red', True, True, {'single_start_marker_tasks_count': 3}, {}, Verdict.RED),
        ('not_replaced_red', True, True, {'children_replaced_delta': 0}, {}, Verdict.RED),
        ('followup_failed_red', True, True, {'followup_shared_async_succeeded': False}, {}, Verdict.RED),
        ('followup_same_pid_red', True, True, {'followup_shared_async_new_pid': False}, {}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l06_shared_async_verdict_all_paths(
    case_id: str,
    safety: bool,
    sole: bool,
    sa_patch: dict[str, Any] | None,
    extra: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.docker_ctl import ChildProcState
    from faults.tier1.harness.verdicts import (
        HttpProbeOutcome,
        L6SharedAsyncRowObservation,
        decide_l06_shared_async_verdict,
    )

    _, sa_ok = _sample_l6_base()
    patched = None
    if sa_patch is not None:
        norm = dict(sa_patch)
        if isinstance(norm.get('worker_livez_and_readyz_after'), str):
            norm['worker_livez_and_readyz_after'] = HttpProbeOutcome(norm['worker_livez_and_readyz_after'])
        for k in ('worker_parent_proc_state_after', 'shared_proc_state_after'):
            if isinstance(norm.get(k), str):
                norm[k] = ChildProcState(norm[k])
        patched = replace(sa_ok, **norm)

    dec = decide_l06_shared_async_verdict(
        L6SharedAsyncRowObservation(
            cgroup_safety_proven=safety,
            sole_worker_proven=sole,
            memory_max_bytes=1024 * 1024 * 1024,
            swap_max_bytes=0,
            oom_group=0,
            case=patched,
            **extra,
        ),
    )
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert dec.fault_proof.startswith('child_oom_cgroup(')
        assert 'harness_starts1=' in dec.fault_proof
        assert 'started_at1=' in dec.fault_proof


def test_l6_manifest_entries_and_compose_cap_configured() -> None:
    import tomllib

    manifest_path = Path(__file__).resolve().parents[2] / 'manifest.toml'
    entries = tomllib.loads(manifest_path.read_text(encoding='utf-8')).get('entry', [])
    by_cell_id = {(str(e['cell']), str(e['id'])): e for e in entries}

    for cell in ('crash-at-most-once/oom', 'child-containment/oom'):
        assert (cell, 'L6') not in by_cell_id
        for row_id in ('L6-isolated', 'L6-shared-async'):
            entry = by_cell_id[(cell, row_id)]
            assert entry['runner'] == 'harness-row'
            assert entry['client'] == 'python'
            assert entry['kind'] == 'ROW'
            assert entry['requires'] == ['docker-toxiproxy']
            assert 'Linux cgroup v2' in entry['note']

    compose_text = (Path(__file__).resolve().parents[1] / 'compose.yaml').read_text(encoding='utf-8')
    assert 'worker-oom:' in compose_text
    assert 'mem_limit: 1024m' in compose_text
    assert 'memswap_limit: 1024m' in compose_text


def test_l6_extract_error_code_str_reads_task_error_code() -> None:
    from horsies import OperationalCode, TaskError

    from faults.tier1.tests.test_l06_child_oom import _extract_error_code_str

    assert _extract_error_code_str(TaskError(code=OperationalCode.WORKER_CRASHED, message='oom')) == 'WORKER_CRASHED'
    assert _extract_error_code_str(TaskError(code='CUSTOM', message='c')) == 'CUSTOM'


def test_parse_finalize_span_ended_total_and_catalog_pin() -> None:
    from faults.tier1.harness.metrics import (
        parse_finalize_span_ended_total,
        parse_recovery_tasks,
    )

    assert parse_finalize_span_ended_total('') == 0
    sample = (
        '# TYPE horsies_finalize_span_ended_total counter\n'
        'horsies_finalize_span_ended_total 3\n'
        'horsies_finalize_held_ends 1\n'
        'horsies_recovery_tasks_total{action="running_failed"} 2\n'
        'horsies_recovery_tasks_total{action="running_retried"} 5\n'
    )
    assert parse_finalize_span_ended_total(sample) == 3
    assert parse_recovery_tasks(sample, action='running_failed') == 2
    assert parse_recovery_tasks(sample, action='running_retried') == 5
    assert parse_recovery_tasks(sample, action='claim_requeued') == 0

    catalog_path = REPO_ROOT / 'core' / 'src' / 'telemetry' / 'catalog_snapshot.txt'
    assert catalog_path.is_file()
    catalog_text = catalog_path.read_text(encoding='utf-8')
    assert 'horsies_finalize_span_ended_total' in catalog_text
    assert 'horsies_recovery_tasks_total' in catalog_text


def _sample_l1_lock_ok() -> Any:
    from faults.tier1.harness.verdicts import L1LockObservation

    return L1LockObservation(
        held_span_s=95.0,
        min_lock_held_s=120.0,
        span_duration_lower_bound_s=94.5,
        span_duration_upper_bound_s=108.0,
        held_1_to_0_lower_bound_s=93.5,
        held_1_to_0_upper_bound_s=109.0,
        recovery_upper_bound_s=375.0,
        lock_granted_initial=True,
        lock_still_held_before_unlock=True,
        end_write_blocked_on_lock_seen=True,
        end_write_blocked_after_lock_start=True,
        end_write_blocked_statement='horsies_complete_tasks_fused',
        mode_proven=True,
        marker_id_matches_sent=True,
        returning_marker_matches_sent=True,
        started_before_lock_proven=True,
        metrics_scrape_ok_count=450,
        metrics_scrape_failed_count=0,
        held_ends_seen_during_lock=True,
        held_ends_after_span_ended=0,
        held_1_to_0_duration_s=95.3,
        span_ended_metric_delta=1,
        span_ended_event_seen=True,
        span_ended_event_last_send='ROW_UNCHANGED',
        span_ended_event_record_duration_s=95.2,
        span_ended_event_during_lock=True,
        lock_held_s=120.4,
        worker_running_throughout=True,
        worker_running_after=True,
        worker_exit_code=None,
        worker_restart_count=0,
        worker_livez_head_attempts=120,
        worker_livez_head_ok=120,
        worker_livez_head_before_event=105,
        worker_livez_head_after_event=15,
        min_worker_livez_head_samples=60,
        min_worker_livez_before_event=47,
        min_worker_livez_after_event=2,
        worker_livez_tail_attempts=180,
        worker_livez_tail_ok=180,
        min_worker_livez_tail_samples=90,
        worker_livez_ok_after=True,
        reaper_running_after=True,
        reaper_restart_count=0,
        recovered=True,
        recovered_status='FAILED',
        recovered_error_code='WORKER_CRASHED',
        attempts_count=1,
        recorded_by='recovery',
        recovery_after_unlock_s=182.5,
        worker_recovery_running_failed_delta=0,
        reaper_recovery_running_failed_delta=1,
        recovery_metrics_scraped=True,
        followup_task_succeeded=True,
    )


@pytest.mark.parametrize(
    ('case_id', 'patch', 'expected'),
    [
        ('green_reaper_writer', {}, Verdict.GREEN),
        (
            'green_worker_recovery_writer',
            {
                'worker_recovery_running_failed_delta': 1,
                'reaper_recovery_running_failed_delta': 0,
            },
            Verdict.GREEN,
        ),
        ('setup_failed', {'setup_failed': True}, Verdict.SETUP_FAILED),
        ('post_fault_error', {'post_fault_error': 'RuntimeError: pg'}, Verdict.INCONCLUSIVE),
        (
            'external_sigkill_137_during_lock',
            {'worker_running_throughout': False, 'worker_exit_code': 137},
            Verdict.INCONCLUSIVE,
        ),
        (
            'external_sigkill_137_after_lock',
            {'worker_running_after': False, 'worker_exit_code': 137},
            Verdict.INCONCLUSIVE,
        ),
        ('lock_not_granted', {'lock_granted_initial': False}, Verdict.INCONCLUSIVE),
        ('lock_dropped_early', {'lock_still_held_before_unlock': False}, Verdict.INCONCLUSIVE),
        ('end_write_not_blocked', {'end_write_blocked_on_lock_seen': False}, Verdict.INCONCLUSIVE),
        (
            'end_write_blocked_before_lock_start',
            {'end_write_blocked_after_lock_start': False},
            Verdict.INCONCLUSIVE,
        ),
        ('mode_not_proven', {'mode_proven': False}, Verdict.INCONCLUSIVE),
        ('marker_mismatch', {'marker_id_matches_sent': False}, Verdict.INCONCLUSIVE),
        ('returning_mismatch', {'returning_marker_matches_sent': False}, Verdict.INCONCLUSIVE),
        ('started_before_unproven', {'started_before_lock_proven': False}, Verdict.INCONCLUSIVE),
        ('zero_metrics_scrapes', {'metrics_scrape_ok_count': 0}, Verdict.INCONCLUSIVE),
        ('held_ends_not_seen', {'held_ends_seen_during_lock': False}, Verdict.INCONCLUSIVE),
        ('reaper_down', {'reaper_running_after': False}, Verdict.INCONCLUSIVE),
        ('reaper_restarted', {'reaper_restart_count': 1}, Verdict.INCONCLUSIVE),
        (
            'inconclusive_before_red_premature_exit_79_unseen_held_ends',
            {
                'worker_running_throughout': False,
                'worker_exit_code': 79,
                'held_ends_seen_during_lock': False,
                'lock_still_held_before_unlock': False,
            },
            Verdict.INCONCLUSIVE,
        ),
        (
            'inconclusive_before_red_premature_exit_without_end_write_block',
            {
                'worker_running_throughout': False,
                'worker_exit_code': 79,
                'end_write_blocked_on_lock_seen': False,
            },
            Verdict.INCONCLUSIVE,
        ),
        ('lock_held_below_floor', {'lock_held_s': 105.2}, Verdict.INCONCLUSIVE),
        ('head_livez_too_few_total', {'worker_livez_head_attempts': 10}, Verdict.INCONCLUSIVE),
        ('head_livez_too_few_before_event', {'worker_livez_head_before_event': 5}, Verdict.INCONCLUSIVE),
        ('head_livez_too_few_after_event', {'worker_livez_head_after_event': 1}, Verdict.INCONCLUSIVE),
        ('tail_livez_too_few', {'worker_livez_tail_attempts': 5}, Verdict.INCONCLUSIVE),
        ('recovery_metrics_not_scraped', {'recovery_metrics_scraped': False}, Verdict.INCONCLUSIVE),
        (
            'premature_exit_77_after_proven_fault',
            {'worker_running_throughout': False, 'worker_exit_code': 77},
            Verdict.RED,
        ),
        (
            'premature_exit_79_after_proven_fault',
            {'worker_running_throughout': False, 'worker_exit_code': 79, 'lock_held_s': 60.0},
            Verdict.RED,
        ),
        ('worker_exited_after', {'worker_running_after': False, 'worker_exit_code': 1}, Verdict.RED),
        ('worker_restarted', {'worker_restart_count': 1}, Verdict.RED),
        ('head_livez_failed_sample', {'worker_livez_head_ok': 119}, Verdict.RED),
        ('tail_livez_failed_sample', {'worker_livez_tail_ok': 179}, Verdict.RED),
        ('worker_livez_unhealthy_after', {'worker_livez_ok_after': False}, Verdict.RED),
        ('span_ended_metric_zero', {'span_ended_metric_delta': 0}, Verdict.RED),
        ('held_ends_not_cleared', {'held_ends_after_span_ended': 1}, Verdict.RED),
        ('held_1_to_0_too_fast', {'held_1_to_0_duration_s': 80.0}, Verdict.RED),
        ('held_1_to_0_too_slow', {'held_1_to_0_duration_s': 120.0}, Verdict.RED),
        ('held_1_to_0_missing', {'held_1_to_0_duration_s': None}, Verdict.RED),
        (
            'span_ended_event_missing_still_red_when_after_event_samples_zero',
            {'span_ended_event_seen': False, 'worker_livez_head_after_event': 0},
            Verdict.RED,
        ),
        ('span_ended_commit_unknown', {'span_ended_event_last_send': 'COMMIT_UNKNOWN'}, Verdict.RED),
        ('span_duration_below_lower', {'span_ended_event_record_duration_s': 80.0}, Verdict.RED),
        ('span_duration_above_upper', {'span_ended_event_record_duration_s': 130.0}, Verdict.RED),
        ('span_ended_event_outside_lock', {'span_ended_event_during_lock': False}, Verdict.RED),
        ('not_recovered', {'recovered': False}, Verdict.RED),
        ('wrong_status_completed', {'recovered_status': 'COMPLETED'}, Verdict.RED),
        ('wrong_error_code', {'recovered_error_code': 'TASK_TIMEOUT'}, Verdict.RED),
        ('two_attempts', {'attempts_count': 2}, Verdict.RED),
        ('recorded_by_worker', {'recorded_by': 'worker'}, Verdict.RED),
        ('recovered_before_unlock_zero_skew', {'recovery_after_unlock_s': -0.05}, Verdict.RED),
        ('recovery_exceeded_upper_bound', {'recovery_after_unlock_s': 400.0}, Verdict.RED),
        ('recovery_timestamp_missing', {'recovery_after_unlock_s': None}, Verdict.RED),
        (
            'recovery_counter_zero_on_both',
            {
                'worker_recovery_running_failed_delta': 0,
                'reaper_recovery_running_failed_delta': 0,
            },
            Verdict.RED,
        ),
        ('followup_failed', {'followup_task_succeeded': False}, Verdict.RED),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_decide_l01_lock_verdict_all_paths(
    case_id: str,
    patch: dict[str, Any],
    expected: Verdict,
) -> None:
    from faults.tier1.harness.verdicts import decide_l01_lock_verdict

    dec = decide_l01_lock_verdict(replace(_sample_l1_lock_ok(), **patch))
    assert dec.verdict is expected, f'{case_id}: got {dec}'
    if expected in (Verdict.GREEN, Verdict.RED):
        assert dec.fault_proof is not None
        assert dec.fault_proof.startswith('db_lock_past_span:')


def test_l1_lock_bounds_poll_hold_and_sql_statement_pins() -> None:
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING, FAST_TIMING
    from faults.tier1.harness.db import TableLockWaiter
    from faults.tier1.tests.test_l01_db_outage_at_finalize import (
        FINALIZING_MARKER_END_S,
        L1_LOCK_END_WRITE_SQL_FRAGMENTS,
        L1_LOCK_MARKER_WRITE_SQL_FRAGMENT,
        L1_LOCK_PAST_SPAN_MARGIN_S,
        L1_LOCK_POST_EVENT_MIN_HOLD_S,
        _classify_l1_lock_waiters,
        _compute_l1_lock_bounds,
        _compute_min_livez_samples,
        _parse_iso_epoch,
        _should_end_l1_lock_hold,
    )

    fast_b = _compute_l1_lock_bounds(FAST_TIMING)
    def_b = _compute_l1_lock_bounds(DEFAULT_BOUNDS_TIMING)

    assert fast_b.held_span_s == 25.0
    assert fast_b.min_lock_held_s == 25.0 + L1_LOCK_PAST_SPAN_MARGIN_S
    assert def_b.held_span_s == 95.0
    assert def_b.min_lock_held_s == 95.0 + L1_LOCK_PAST_SPAN_MARGIN_S
    # Default-bounds hold floor stays strictly below fail_closed_window (150s).
    assert def_b.min_lock_held_s < DEFAULT_BOUNDS_TIMING.fail_closed_window_s
    # Child mark_finalizing end stays below fail_closed_window on both profiles.
    assert FINALIZING_MARKER_END_S < FAST_TIMING.fail_closed_window_s
    assert FINALIZING_MARKER_END_S < DEFAULT_BOUNDS_TIMING.fail_closed_window_s
    # Poll ceiling strictly exceeds min_lock_held_s on both profiles.
    assert fast_b.lock_poll_ceiling_s > fast_b.min_lock_held_s
    assert def_b.lock_poll_ceiling_s > def_b.min_lock_held_s

    # Poll loop must NOT unlock immediately when span signals fire before min_lock_held_s.
    assert not _should_end_l1_lock_hold(
        lock_elapsed_s=105.27,
        min_lock_held_s=def_b.min_lock_held_s,
        all_span_signals_seen=True,
        post_event_elapsed_s=10.0,
    )
    # Poll loop must NOT unlock before post_event_min_hold_s even past min_lock_held_s.
    assert not _should_end_l1_lock_hold(
        lock_elapsed_s=def_b.min_lock_held_s + 1.0,
        min_lock_held_s=def_b.min_lock_held_s,
        all_span_signals_seen=True,
        post_event_elapsed_s=0.25,
    )
    # Poll loop ends once all signals, min_lock_held_s, and post_event_min_hold_s are met.
    assert _should_end_l1_lock_hold(
        lock_elapsed_s=def_b.min_lock_held_s,
        min_lock_held_s=def_b.min_lock_held_s,
        all_span_signals_seen=True,
        post_event_elapsed_s=L1_LOCK_POST_EVENT_MIN_HOLD_S,
    )
    assert not _should_end_l1_lock_hold(
        lock_elapsed_s=def_b.min_lock_held_s + 5.0,
        min_lock_held_s=def_b.min_lock_held_s,
        all_span_signals_seen=False,
        post_event_elapsed_s=None,
    )

    # Derived /livez sample floors scale with window / interval with a floor of 2.
    assert _compute_min_livez_samples(0.3) == 2
    assert _compute_min_livez_samples(50.0) == 25
    assert _compute_min_livez_samples(120.0) == 60
    assert _compute_min_livez_samples(180.0) == 90

    # Lock waiter classifier ignores claim/beat queries and extracts exact end-write statement.
    claim_waiter = TableLockWaiter(
        pid=10,
        application_name='fault_worker',
        mode='RowExclusiveLock',
        query_start_epoch=1000.0,
        xact_start_epoch=1000.0,
        pg_clock_epoch=1001.0,
        query='SELECT * FROM horsies_claim($1, $2)',
    )
    marker_waiter = TableLockWaiter(
        pid=11,
        application_name='fault_worker',
        mode='RowExclusiveLock',
        query_start_epoch=1002.0,
        xact_start_epoch=1002.0,
        pg_clock_epoch=1003.0,
        query='SELECT outcome FROM horsies_mark_finalizing($1, $2, $3)',
    )
    end_waiter = TableLockWaiter(
        pid=12,
        application_name='fault_worker',
        mode='RowExclusiveLock',
        query_start_epoch=1012.5,
        xact_start_epoch=1012.5,
        pg_clock_epoch=1013.0,
        query='SELECT * FROM horsies_complete_tasks_fused($1, $2, $3, $4, TRUE, $5, $6)',
    )
    assert _classify_l1_lock_waiters([claim_waiter]) == (None, None, False)
    assert _classify_l1_lock_waiters([claim_waiter, marker_waiter]) == (None, None, True)
    assert _classify_l1_lock_waiters([claim_waiter, marker_waiter, end_waiter]) == (
        'horsies_complete_tasks_fused',
        1012.5,
        True,
    )
    assert _parse_iso_epoch('2026-12-01T15:00:00Z') is not None
    assert _parse_iso_epoch('not-a-timestamp') is None

    # Pin SQL function names against core/src/ so statement filters cannot silently drift.
    batch_stmt_sql = (
        REPO_ROOT / 'core' / 'src' / 'worker' / 'finalize_batch' / 'statement.rs'
    ).read_text(encoding='utf-8')
    single_stmt_sql = (REPO_ROOT / 'core' / 'src' / 'broker' / 'terminalization.rs').read_text(
        encoding='utf-8',
    )
    marker_stmt_sql = (REPO_ROOT / 'core' / 'src' / 'worker' / 'execution.rs').read_text(
        encoding='utf-8',
    )
    assert L1_LOCK_END_WRITE_SQL_FRAGMENTS[0] in batch_stmt_sql
    assert L1_LOCK_END_WRITE_SQL_FRAGMENTS[1] in single_stmt_sql
    assert L1_LOCK_MARKER_WRITE_SQL_FRAGMENT in marker_stmt_sql


def test_l1_lock_event_handler_registered_and_filters_only_span_ended(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import timedelta

    from horsies.telemetry import (
        AttemptRecordCompleted,
        AttemptRecorded,
        AttemptRecordEndWriteSpanEnded,
    )

    from faults.tier1.app import instance

    monkeypatch.setattr(instance, 'SHARED_DIR', tmp_path)
    handlers = instance.app.get_event_handlers()
    assert any(h.event_type.event_class is AttemptRecorded for h in handlers)

    tid_ignored = uuid4()
    instance._record_end_write_span_ended(
        AttemptRecorded(
            at=datetime.now(timezone.utc),
            task_id=tid_ignored,
            task_name='fault_l1_finalize',
            queue='default',
            attempt=1,
            record=AttemptRecordCompleted(),
            record_duration=timedelta(seconds=0.5),
        ),
    )
    events_path = tmp_path / instance.EVENTS_DIR_NAME / instance.END_WRITE_SPAN_ENDED_EVENTS_FILE
    assert not events_path.exists()

    tid_span = uuid4()
    instance._record_end_write_span_ended(
        AttemptRecorded(
            at=datetime.now(timezone.utc),
            task_id=tid_span,
            task_name='fault_l1_finalize',
            queue='default',
            attempt=1,
            record=AttemptRecordEndWriteSpanEnded(last_send='ROW_UNCHANGED'),
            record_duration=timedelta(seconds=25.125),
        ),
    )
    assert events_path.is_file()
    rows = [json.loads(line) for line in events_path.read_text(encoding='utf-8').splitlines() if line]
    assert len(rows) == 1
    assert rows[0]['task_id'] == str(tid_span)
    assert rows[0]['last_send'] == 'ROW_UNCHANGED'
    assert rows[0]['record_duration_s'] == 25.125


def test_l1_lock_l5_l7_manifest_entries_registered() -> None:
    import tomllib

    manifest_path = Path(__file__).resolve().parents[2] / 'manifest.toml'
    entries = tomllib.loads(manifest_path.read_text(encoding='utf-8')).get('entry', [])
    by_cell_id = {(str(e['cell']), str(e['id'])): e for e in entries}

    l1_lock = by_cell_id[('task-end-survives-outage/lock', 'L1-lock')]
    assert l1_lock['runner'] == 'harness-row'
    assert l1_lock['client'] == 'python'
    assert l1_lock['kind'] == 'ROW'
    assert 'no second attempt' in l1_lock['note']

    l5_stale_after = by_cell_id[('task-end-once/stale-attempt', 'L5-after-beats-isolated-retryable')]
    assert l5_stale_after['runner'] == 'harness-row'
    assert l5_stale_after['client'] == 'python'
    assert 'code 83' in l5_stale_after['note']

    l5_stale_before = by_cell_id[('task-end-once/stale-attempt', 'L5-before-first-beat-isolated-retryable')]
    assert l5_stale_before['runner'] == 'harness-row'
    assert l5_stale_before['client'] == 'python'
    assert '0 runner heartbeats' in l5_stale_before['note']

    l5_crash_after = by_cell_id[('crash-at-most-once/stalled-parent', 'L5-after-beats-isolated-default')]
    assert l5_crash_after['runner'] == 'harness-row'
    assert l5_crash_after['client'] == 'python'
    assert 'default no-retry' in l5_crash_after['note']

    l5_crash_before = by_cell_id[('crash-at-most-once/stalled-parent', 'L5-before-first-beat-isolated-default')]
    assert l5_crash_before['runner'] == 'harness-row'
    assert l5_crash_before['client'] == 'python'
    assert '0 runner heartbeats' in l5_crash_before['note']

    l5_overlap_after = by_cell_id[('no-overlapping-attempts/stalled-parent', 'L5-after-beats-isolated-retryable')]
    assert l5_overlap_after['runner'] == 'harness-row'
    assert l5_overlap_after['client'] == 'python'
    assert 'ISOLATED retryable' in l5_overlap_after['note']

    l5_overlap_before = by_cell_id[('no-overlapping-attempts/stalled-parent', 'L5-before-first-beat-isolated-retryable')]
    assert l5_overlap_before['runner'] == 'harness-row'
    assert l5_overlap_before['client'] == 'python'
    assert 'ISOLATED retryable' in l5_overlap_before['note']

    for mode_suffix in ('shared-async', 'shared-thread'):
        m_after = by_cell_id[('no-overlapping-attempts/stalled-parent-modes', f'L5-after-beats-{mode_suffix}')]
        assert m_after['runner'] == 'harness-row'
        assert m_after['client'] == 'python'
        assert 'zero overlap' in m_after['note']
        m_before = by_cell_id[('no-overlapping-attempts/stalled-parent-modes', f'L5-before-first-beat-{mode_suffix}')]
        assert m_before['runner'] == 'harness-row'
        assert m_before['client'] == 'python'
        assert 'SharedRun' in m_before['note']

    l5_fence_after = by_cell_id[('fencing-token/stalled-overlap', 'L5-after-beats-isolated-retryable')]
    assert l5_fence_after['runner'] == 'harness-row'
    l5_fence_before = by_cell_id[('fencing-token/stalled-overlap', 'L5-before-first-beat-isolated-retryable')]
    assert l5_fence_before['runner'] == 'harness-row'

    # Ensure each L5 cell maps strictly to its claimed mode(s) with no cross-mode shared row ID.
    crash_ids = {str(e['id']) for e in entries if e['cell'] == 'crash-at-most-once/stalled-parent'}
    modes_ids = {str(e['id']) for e in entries if e['cell'] == 'no-overlapping-attempts/stalled-parent-modes'}
    stalled_ids = {str(e['id']) for e in entries if e['cell'] == 'no-overlapping-attempts/stalled-parent'}
    assert crash_ids.isdisjoint(modes_ids)
    assert crash_ids.isdisjoint(stalled_ids)
    assert modes_ids.isdisjoint(stalled_ids)

    l7_frozen = by_cell_id[('worker-fails-closed/frozen-server', 'L7')]
    assert l7_frozen['runner'] == 'harness-row'
    assert l7_frozen['client'] == 'python'
    assert l7_frozen['requires'] == ['docker-toxiproxy', 'profile=default-bounds']
    assert 'Shared L7 row verdict' in l7_frozen['note']
    assert 'observed exit 79' in l7_frozen['note']


def test_decide_l05_run_lease_phases_all_paths() -> None:
    def _clean_sub(
        case_id: str,
        mode: TaskExecutionKind,
        *,
        retryable: bool,
        beats: int,
        exit_s: float = 24.5,
        lower_s: float = 21.7,
        exit_db: float = 1024.5,
        att2_db: float | None = 1050.0,
    ) -> L5SubcaseObservation:
        is_after = beats > 0
        return L5SubcaseObservation(
            case_id=case_id,
            execution_mode=mode,
            retryable=retryable,
            mode_proven=True,
            child_running_while_stopped=True,
            attempt2_entry_seen=retryable,
            attempt2_distinct_host=retryable,
            attempt2_token_strictly_greater=retryable,
            status='COMPLETED' if retryable else 'FAILED',
            error_code=None if retryable else 'WORKER_CRASHED',
            post_sigcont_status='COMPLETED' if retryable else 'FAILED',
            post_sigcont_attempts=(1, 2) if retryable else (1,),
            attempts=(1, 2) if retryable else (1,),
            committed_attempts=(2,) if retryable else (),
            refused_attempts=(),
            unfenced_attempts=(2,) if retryable else (),
            attempt1_finished_while_parent_stopped=False,
            attempt1_resumed_while_parent_stopped=False,
            runner_beats_before_sigstop=beats,
            child_initial_state=ChildProcState.RUNNING,
            child_exit_proc_state=ChildProcState.GONE,
            child_exit_raw_code='Z',
            child_exit_code=83,
            child_exit_term_signal=None,
            child_exit_elapsed_s=exit_s,
            child_exit_db_epoch=exit_db,
            attempt2_started_db_epoch=att2_db if retryable else None,
            lease_exit_lower_bound_s=lower_s,
            beat_head_gap_s=0.4 if is_after else None,
            beat_tail_gap_s=0.3 if is_after else None,
            initial_hold_s=None if is_after else 0.4,
            beats_stable_while_stopped=True,
            attempt1_history_unchanged_after_sigcont=True,
        )

    def _obs(
        subs: tuple[L5SubcaseObservation, ...],
        *,
        phase: L5LeasePhase = L5LeasePhase.AFTER_BEATS,
        running: bool = False,
        exit_code: int | None = 79,
        restarts: int = 0,
        parent_after: ChildProcState = ChildProcState.GONE,
        cleanup_err: str | None = None,
        upper_s: float | None = 27.75,
        margin_s: float = 0.5,
    ) -> L5Observation:
        is_after = phase is L5LeasePhase.AFTER_BEATS
        return L5Observation(
            parent_stopped_proven=True,
            post_sigcont_worker_running=running,
            post_sigcont_worker_exit_code=exit_code,
            subcases=subs,
            lease_phase=phase,
            min_beats_required=3 if is_after else 0,
            max_beats_allowed=9 if is_after else 0,
            lease_exit_upper_bound_s=upper_s,
            post_sigcont_worker_restart_count=restarts,
            parent_state_after_sigcont=parent_after,
            sigcont_cleanup_error=cleanup_err,
            min_beat_head_gap_s=-0.5,
            max_beat_head_gap_s=3.0,
            max_beat_tail_gap_s=3.0,
            max_initial_hold_s=3.0,
            stop_before_attempt2_margin_s=margin_s,
        )

    after_subs = (
        _clean_sub('isolated_retryable', TaskExecutionKind.ISOLATED, retryable=True, beats=3),
        _clean_sub('isolated_default_policy', TaskExecutionKind.ISOLATED, retryable=False, beats=3),
        _clean_sub('shared_async', TaskExecutionKind.SHARED_ASYNC, retryable=True, beats=3),
        _clean_sub('shared_thread', TaskExecutionKind.SHARED_THREAD, retryable=True, beats=3),
    )
    before_subs = tuple(
        _clean_sub(s.case_id, s.execution_mode, retryable=s.retryable, beats=0)
        for s in after_subs
    )

    # Independent single-subcase and batch GREEN for both phases.
    for sub in after_subs:
        res = decide_l05_verdict(_obs((sub,), phase=L5LeasePhase.AFTER_BEATS))
        assert res.verdict is Verdict.GREEN
        assert res.fault_proof is not None and 'code=83' in res.fault_proof and 'exit=79' in res.fault_proof
    for sub in before_subs:
        res = decide_l05_verdict(_obs((sub,), phase=L5LeasePhase.BEFORE_FIRST_BEAT))
        assert res.verdict is Verdict.GREEN
        assert res.fault_proof is not None and 'phase=BEFORE_FIRST_BEAT' in res.fault_proof

    # INCONCLUSIVE paths (probe failure, not sampled, beat bounds/head/tail/hold, missing DB clocks, cleanup).
    inconclusive_cases = [
        _obs((replace(after_subs[0], child_exit_proc_state=ChildProcState.PROBE_FAILED),)),
        _obs((replace(after_subs[0], child_exit_proc_state=ChildProcState.NOT_SAMPLED),)),
        _obs((replace(after_subs[0], child_initial_state=ChildProcState.PROBE_FAILED),)),
        _obs((replace(after_subs[0], runner_beats_before_sigstop=2),)),
        _obs((replace(after_subs[0], runner_beats_before_sigstop=10),)),
        _obs((replace(after_subs[0], beats_stable_while_stopped=False),)),
        _obs((replace(after_subs[0], beat_head_gap_s=3.5),)),
        _obs((replace(after_subs[0], beat_tail_gap_s=3.5),)),
        _obs((replace(before_subs[0], runner_beats_before_sigstop=1),), phase=L5LeasePhase.BEFORE_FIRST_BEAT),
        _obs((replace(before_subs[0], initial_hold_s=4.0),), phase=L5LeasePhase.BEFORE_FIRST_BEAT),
        _obs((after_subs[0],), upper_s=None),
        _obs((after_subs[0],), cleanup_err='SIGCONT failed'),
        _obs((after_subs[0],), parent_after=ChildProcState.STOPPED_OR_ZOMBIE),
        _obs((after_subs[0],), parent_after=ChildProcState.PROBE_FAILED),
        _obs((replace(after_subs[0], attempt2_entry_seen=False),)),
        _obs((replace(after_subs[0], child_exit_db_epoch=None),)),
        _obs((replace(after_subs[0], attempt2_started_db_epoch=None),)),
        _obs((replace(after_subs[0], attempt1_history_unchanged_after_sigcont=None),)),
        _obs((replace(after_subs[0], child_exit_raw_code='Z', child_exit_code=None, child_exit_term_signal=None),)),
    ]
    for case_obs in inconclusive_cases:
        assert decide_l05_verdict(case_obs).verdict is Verdict.INCONCLUSIVE

    # INCONCLUSIVE strictly precedes RED across multi-subcase observations (lease and legacy).
    red_plus_inconclusive = _obs(
        (
            replace(after_subs[0], child_exit_elapsed_s=2.0),  # would be RED
            replace(after_subs[2], attempt2_entry_seen=False),  # INCONCLUSIVE
        ),
        exit_code=1,  # post-SIGCONT would also be RED
    )
    assert decide_l05_verdict(red_plus_inconclusive).verdict is Verdict.INCONCLUSIVE
    red_plus_probe_fail = _obs(
        (
            replace(after_subs[0], status='FAILED'),  # RED
            replace(after_subs[2], child_exit_proc_state=ChildProcState.PROBE_FAILED),  # INCONCLUSIVE
        ),
    )
    assert decide_l05_verdict(red_plus_probe_fail).verdict is Verdict.INCONCLUSIVE
    legacy_red_plus_inconclusive = L5Observation(
        parent_stopped_proven=True,
        post_sigcont_worker_running=False,
        post_sigcont_worker_exit_code=1,
        subcases=(
            replace(after_subs[0], status='FAILED'),
            replace(after_subs[2], attempt2_entry_seen=False),
        ),
        lease_phase=L5LeasePhase.UNSPECIFIED,
    )
    assert decide_l05_verdict(legacy_red_plus_inconclusive).verdict is Verdict.INCONCLUSIVE

    # Exact post-SIGCONT exit 79 and restart_count == 0 required (running / 0 / 1 / 77 / restart -> RED).
    for bad_running, bad_code, bad_restarts in [
        (True, None, 0),
        (False, 0, 0),
        (False, 1, 0),
        (False, 77, 0),
        (False, 137, 0),
        (False, 79, 1),
    ]:
        bad_res = decide_l05_verdict(
            _obs((after_subs[0],), running=bad_running, exit_code=bad_code, restarts=bad_restarts),
        )
        assert bad_res.verdict is Verdict.RED
        assert bad_res.fault_proof is not None and f'restarts={bad_restarts}' in bad_res.fault_proof

    # Single DB clock comparison with margin: gap <= margin -> RED, gap > margin -> GREEN.
    assert decide_l05_verdict(
        _obs((replace(after_subs[0], child_exit_db_epoch=1049.6, attempt2_started_db_epoch=1050.0),), margin_s=0.5),
    ).verdict is Verdict.RED
    assert decide_l05_verdict(
        _obs((replace(after_subs[0], child_exit_db_epoch=1049.4, attempt2_started_db_epoch=1050.0),), margin_s=0.5),
    ).verdict is Verdict.GREEN

    # RED paths: alive at deadline, below lower bound, above upper bound, wrong exit code, signal kill,
    # attempt-1 history mutated after SIGCONT, retryable task never retried, overlap/resume.
    red_cases = [
        _obs((replace(after_subs[0], child_exit_proc_state=ChildProcState.RUNNING, child_exit_elapsed_s=None),)),
        _obs((replace(after_subs[0], child_exit_proc_state=ChildProcState.STOPPED_OR_ZOMBIE, child_exit_elapsed_s=None),)),
        _obs((replace(after_subs[0], child_exit_elapsed_s=2.0),)),
        _obs((replace(before_subs[2], child_exit_elapsed_s=31.0),), phase=L5LeasePhase.BEFORE_FIRST_BEAT),
        _obs((replace(after_subs[0], child_exit_code=1),)),
        _obs((replace(after_subs[0], child_exit_code=None, child_exit_term_signal=9),)),
        _obs((replace(after_subs[0], attempt1_history_unchanged_after_sigcont=False),)),
        _obs((replace(after_subs[0], status='FAILED', attempts=(1,), attempt2_entry_seen=False),)),
        _obs((replace(after_subs[0], attempt1_resumed_while_parent_stopped=True, unfenced_attempts=(2, 1)),)),
    ]
    for red_obs in red_cases:
        assert decide_l05_verdict(red_obs).verdict is Verdict.RED


def test_parse_proc_stat_sample_and_poll_preserves_first_gone(monkeypatch: pytest.MonkeyPatch) -> None:
    import time
    from types import SimpleNamespace

    from faults.tier1.harness.docker_ctl import ProcStatSample, parse_proc_stat_sample
    from faults.tier1.tests import test_l05_worker_sigstop_zombie as l5_mod

    def _stat_line(comm: str, state: str, raw_exit: int = 0) -> str:
        # Fields 3..52 after "(comm) " -> 50 fields total (index 0 = state, index 49 = exit_code).
        middle = ' '.join(['0'] * 48)
        return f'42 ({comm}) {state} {middle} {raw_exit}\n'

    assert parse_proc_stat_sample(1, '').state is ChildProcState.PROBE_FAILED
    assert parse_proc_stat_sample(0, 'malformed').state is ChildProcState.PROBE_FAILED
    assert parse_proc_stat_sample(0, 'GONE\n') == ProcStatSample(state=ChildProcState.GONE)
    assert parse_proc_stat_sample(0, '') == ProcStatSample(state=ChildProcState.GONE)

    z83 = parse_proc_stat_sample(0, _stat_line('python 3 (worker)', 'Z', 83 << 8))
    assert z83 == ProcStatSample(state=ChildProcState.GONE, raw_code='Z', exit_code=83, term_signal=None)

    z1 = parse_proc_stat_sample(0, _stat_line('python', 'Z', 1 << 8))
    assert z1 == ProcStatSample(state=ChildProcState.GONE, raw_code='Z', exit_code=1, term_signal=None)

    zsig = parse_proc_stat_sample(0, _stat_line('python', 'Z', 9))
    assert zsig == ProcStatSample(state=ChildProcState.GONE, raw_code='Z', exit_code=None, term_signal=9)

    assert parse_proc_stat_sample(0, _stat_line('horsies', 'T', 0)) == ProcStatSample(
        state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T',
    )
    assert parse_proc_stat_sample(0, _stat_line('python', 'S', 0)) == ProcStatSample(
        state=ChildProcState.RUNNING, raw_code='S',
    )

    # First GONE is preserved and never overwritten by a later PROBE_FAILED; deadline PROBE_FAILED stays PROBE_FAILED.
    seq_a = iter([z83, ProcStatSample(state=ChildProcState.PROBE_FAILED)])
    seq_b = iter(
        [
            ProcStatSample(state=ChildProcState.RUNNING, raw_code='S'),
            ProcStatSample(state=ChildProcState.PROBE_FAILED),
            ProcStatSample(state=ChildProcState.PROBE_FAILED),
        ],
    )

    def _fake_sample(_svc: str, pid: int) -> ProcStatSample:
        return next(seq_a if pid == 101 else seq_b, ProcStatSample(state=ChildProcState.PROBE_FAILED))

    monkeypatch.setattr(l5_mod, 'fetch_pg_clock_epoch', lambda _url: 1234.5)
    monkeypatch.setattr(l5_mod, 'L5_LEASE_POLL_S', 0.01)
    fake_env = SimpleNamespace(
        direct_db_url='postgresql://unused',
        docker=SimpleNamespace(sample_proc_stat=_fake_sample),
    )
    recs = asyncio.run(
        l5_mod._poll_children_lease_exit_while_stopped(
            fake_env,  # type: ignore[arg-type]
            child_pids={'a': 101, 'b': 202},
            t_sigstop=time.monotonic(),
            lease_upper_bound_s=0.05,
        ),
    )
    assert recs['a'].proc_state is ChildProcState.GONE
    assert recs['a'].exit_code == 83
    assert recs['a'].exit_db_epoch == 1234.5
    assert recs['b'].proc_state is ChildProcState.PROBE_FAILED
    assert recs['b'].exit_elapsed_s is None


def test_l5_run_lease_constants_match_core_and_bounds() -> None:
    import re

    from faults.tier1.app.config import (
        RUN_LEASE_END_LOG_BOUND_MS,
        RUN_LEASE_ENDED_EXIT_CODE,
        RUN_LEASE_WATCH_TICK_MS,
        DEFAULT_BOUNDS_TIMING,
        FAIL_CLOSED_KILL_MARGIN_MS,
        FAIL_CLOSED_WINDOW_DIVISOR,
        FAST_TIMING,
        RUNNER_BEAT_LANDING_ALLOWANCE_MS,
    )
    from faults.tier1.harness.verdicts import (
        RUN_LEASE_ENDED_EXIT_CODE as VERDICT_RUN_LEASE_CODE,
    )
    from faults.tier1.tests.test_l05_worker_sigstop_zombie import (
        derive_l5_after_beats_bounds,
        derive_l5_before_first_beat_max_hold_s,
        derive_l5_lease_exit_lower_bound_s,
        derive_l5_lease_exit_upper_bound_s,
        derive_l5_row_total_timeout_s,
    )

    repo_root = Path(__file__).resolve().parents[3]
    run_lease_rs = (
        repo_root / 'core' / 'src' / 'worker' / 'executor' / 'child_host' / 'run_lease.rs'
    ).read_text(encoding='utf-8')
    runner_beats_rs = (
        repo_root / 'core' / 'src' / 'worker' / 'runner_beats.rs'
    ).read_text(encoding='utf-8')
    recovery_rs = (
        repo_root / 'core' / 'src' / 'core' / 'config' / 'recovery.rs'
    ).read_text(encoding='utf-8')
    exit_codes_rs = (
        repo_root / 'core' / 'src' / 'worker' / 'executor' / 'protocol' / 'exit_codes.rs'
    ).read_text(encoding='utf-8')

    tick_match = re.search(r'const LEASE_WATCH_TICK:\s*Duration\s*=\s*Duration::from_millis\((\d+)\)', run_lease_rs)
    log_match = re.search(r'const LEASE_END_LOG_BOUND:\s*Duration\s*=\s*Duration::from_millis\((\d+)\)', run_lease_rs)
    margin_match = re.search(r'const FAIL_CLOSED_KILL_MARGIN:\s*Duration\s*=\s*Duration::from_millis\((\d+)\)', runner_beats_rs)
    div_match = re.search(r'pub const FAIL_CLOSED_WINDOW_DIVISOR:\s*u64\s*=\s*(\d+);', recovery_rs)
    landing_match = re.search(r'pub const RUNNER_BEAT_LANDING_ALLOWANCE_MS:\s*u64\s*=\s*([\d_]+);', recovery_rs)
    lease_code_match = re.search(r'pub const RUN_LEASE_ENDED_EXIT_CODE:\s*i32\s*=\s*(\d+);', exit_codes_rs)

    assert tick_match is not None and int(tick_match.group(1)) == RUN_LEASE_WATCH_TICK_MS
    assert log_match is not None and int(log_match.group(1)) == RUN_LEASE_END_LOG_BOUND_MS
    assert margin_match is not None and int(margin_match.group(1)) == FAIL_CLOSED_KILL_MARGIN_MS
    assert RUN_LEASE_WATCH_TICK_MS + RUN_LEASE_END_LOG_BOUND_MS <= FAIL_CLOSED_KILL_MARGIN_MS
    assert div_match is not None and int(div_match.group(1)) == FAIL_CLOSED_WINDOW_DIVISOR
    assert landing_match is not None and int(landing_match.group(1).replace('_', '')) == RUNNER_BEAT_LANDING_ALLOWANCE_MS
    assert lease_code_match is not None and int(lease_code_match.group(1)) == RUN_LEASE_ENDED_EXIT_CODE
    assert VERDICT_RUN_LEASE_CODE == RUN_LEASE_ENDED_EXIT_CODE

    for timing in (FAST_TIMING, DEFAULT_BOUNDS_TIMING):
        upper = derive_l5_lease_exit_upper_bound_s(timing)
        lower = derive_l5_lease_exit_lower_bound_s(timing, lease_age_at_sigstop_s=1.0)
        assert 0.0 < lower < timing.fail_closed_window_s < upper < timing.running_stale_s
        beat_bounds = derive_l5_after_beats_bounds(timing)
        assert 2 <= beat_bounds.min_passes < beat_bounds.max_passes
        assert beat_bounds.max_head_gap_s > timing.runner_heartbeat_s
        assert beat_bounds.max_tail_gap_s > timing.runner_heartbeat_s
        assert 0.0 < derive_l5_before_first_beat_max_hold_s(timing) < timing.fail_closed_window_s
        for phase in (L5LeasePhase.AFTER_BEATS, L5LeasePhase.BEFORE_FIRST_BEAT):
            assert derive_l5_row_total_timeout_s(timing, phase) > upper


def test_l5_evaluate_single_subcase_and_attempt1_history_immutability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from faults.tier1.app.config import FAST_TIMING
    from faults.tier1.harness.docker_ctl import ProcStatSample
    from faults.tier1.tests import test_l05_worker_sigstop_zombie as l5_mod

    spec = l5_mod.L5_SUBCASES[0]
    fake_ext = {
        'state': None,
        'committed': [{'attempt': 2, 'fencing_token': 2, 'case_id': spec.case_id, 'worker_host': 'reaper'}],
        'refusals': [{'attempt': 1, 'fencing_token': 1, 'case_id': spec.case_id, 'worker_host': 'worker'}],
        'unfenced': [{'attempt': 2, 'case_id': spec.case_id, 'note': 'ok', 'worker_host': 'reaper'}],
    }
    monkeypatch.setattr(l5_mod, 'fetch_external_write_summary', lambda _url, _tid: fake_ext)

    fake_env = SimpleNamespace(
        direct_db_url='postgresql://unused',
        timing=FAST_TIMING,
        read_marker_if_exists=lambda _run_id, _name: {
            'execution': 'ISOLATED',
            'host': 'reaper',
            'fencing_token': 2,
            'ts_wall': 100.0,
        },
    )
    batch = l5_mod._L5DispatchedBatch(
        run_id='run-1',
        handles={spec.case_id: SimpleNamespace(task_id='tid-1')},  # type: ignore[dict-item]
        entered_markers={
            f'{spec.case_id}_attempt_1_entered.json': {
                'execution': 'ISOLATED',
                'host': 'worker',
                'fencing_token': 1,
                'ts_wall': 50.0,
            },
        },
        child_pids={spec.case_id: 42},
        parent_pid=7,
        topology_valid=True,
        attempt1_mode_ok={spec.case_id: True},
    )
    setup = l5_mod._L5SetupResult(
        batch=batch,
        t_sigstop=10.0,
        sigstop_db_epoch=1004.0,
        parent_sample_stopped=ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T'),
        child_initial_samples={spec.case_id: ProcStatSample(state=ChildProcState.RUNNING, raw_code='S')},
        beats_after_sigstop={spec.case_id: [1001.5, 1002.5, 1003.5]},
        setup_attempts=1,
    )
    t_att1 = datetime.fromtimestamp(1001.0, tz=timezone.utc)
    t_att1_end = datetime.fromtimestamp(1050.0, tz=timezone.utc)
    t_att2 = datetime.fromtimestamp(1051.0, tz=timezone.utc)
    t_att2_end = datetime.fromtimestamp(1052.0, tz=timezone.utc)
    att1 = SimpleNamespace(
        attempt=1, outcome='WORKER_CRASHED', will_retry=True, error_code='WORKER_CRASHED',
        error_message='stale', failed_reason='BEAT_AGE', worker_hostname='worker',
        started_at=t_att1, finished_at=t_att1_end, phases=('reaper',),
    )
    att2 = SimpleNamespace(
        attempt=2, outcome='COMPLETED', will_retry=False, error_code=None,
        error_message=None, failed_reason=None, worker_hostname='reaper',
        started_at=t_att2, finished_at=t_att2_end, phases=('reaper',),
    )
    task_row = SimpleNamespace(
        status='COMPLETED', error_code=None, failed_reason=None,
        retry_count=1, completed_at=t_att2_end, failed_at=None, started_at=t_att1,
    )
    detail = SimpleNamespace(task_row=task_row, attempts=[att1, att2])
    mutated_att1 = SimpleNamespace(**{**att1.__dict__, 'failed_reason': 'CHILD_EXIT'})
    mutated_detail = SimpleNamespace(task_row=task_row, attempts=[mutated_att1, att2])
    assert l5_mod.attempt1_history_unchanged(detail, detail) is True  # type: ignore[arg-type]
    assert l5_mod.attempt1_history_unchanged(detail, mutated_detail) is False  # type: ignore[arg-type]
    assert l5_mod.attempt1_history_unchanged(
        SimpleNamespace(task_row=task_row, attempts=[]),  # type: ignore[arg-type]
        detail,  # type: ignore[arg-type]
    ) is None

    # Include a reaper attempt-2 heartbeat after att2 started_at; beats_stable_while_stopped must ignore it.
    obs, metrics = l5_mod._evaluate_single_l5_subcase(
        fake_env,  # type: ignore[arg-type]
        spec=spec,
        lease_phase=L5LeasePhase.AFTER_BEATS,
        setup=setup,
        lease_rec=l5_mod._L5LeaseExitRecord(ChildProcState.GONE, 'Z', 83, None, 25.1, 1029.1),
        beats_before_sigcont=[1001.5, 1002.5, 1003.5, 1051.5],
        pre_detail=detail,  # type: ignore[arg-type]
        post_detail=detail,  # type: ignore[arg-type]
        attempt1_resumed=False,
        attempt1_finished=False,
    )
    assert obs.committed_attempts == (2,)
    assert obs.refused_attempts == (1,)
    assert obs.unfenced_attempts == (2,)
    assert obs.beats_stable_while_stopped is True
    assert obs.beat_head_gap_s == 0.5
    assert obs.beat_tail_gap_s == 0.5
    assert obs.attempt2_started_db_epoch == 1051.0
    assert obs.attempt1_history_unchanged_after_sigcont is True
    assert metrics['refused_attempts'] == [1]
    assert metrics['stop_to_attempt2_gap_s'] == 21.9


def test_l5_before_first_beat_retry_loop_setup_failed_and_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from types import SimpleNamespace

    from faults.tier1.app.config import FAST_TIMING
    from faults.tier1.harness.docker_ctl import ProcStatSample
    from faults.tier1.harness.report import BaselineReporter
    from faults.tier1.tests import test_l05_worker_sigstop_zombie as l5_mod

    # 1. Retry loop retries when beats > 0 on attempt 1, sends SIGCONT + read-back, then succeeds on attempt 2.
    signals_sent: list[tuple[str, int, str]] = []
    gates_written: list[tuple[str, str]] = []
    injected_labels: list[str] = []
    beat_responses = iter(
        [
            {s.case_id: [1001.0] for s in l5_mod.L5_SUBCASES},
            {s.case_id: [] for s in l5_mod.L5_SUBCASES},
        ],
    )
    sample_seq = iter(
        [
            ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T'),  # attempt 1 parent
            *[ProcStatSample(state=ChildProcState.RUNNING, raw_code='S') for _ in l5_mod.L5_SUBCASES],
            ProcStatSample(state=ChildProcState.RUNNING, raw_code='S'),  # attempt 1 SIGCONT read-back
            ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T'),  # attempt 2 parent
            *[ProcStatSample(state=ChildProcState.RUNNING, raw_code='S') for _ in l5_mod.L5_SUBCASES],
        ],
    )

    def _fake_signal(svc: str, pid: int, sig: str) -> None:
        signals_sent.append((svc, pid, sig))

    fake_env = SimpleNamespace(
        direct_db_url='postgresql://unused',
        timing=FAST_TIMING,
        docker=SimpleNamespace(
            signal_pid=_fake_signal,
            sample_proc_stat=lambda _s, _p: next(sample_seq),
            inspect=lambda _s: SimpleNamespace(running=True, exit_code=0),
        ),
        new_run_id=lambda p: f'{p}_id',
        write_gate=lambda rid, g: gates_written.append((rid, g)),
        mark_fault_injected=lambda lbl: injected_labels.append(lbl),
    )

    async def _fake_dispatch(_env: Any, *, run_id: str, hold_timeout_s: float, expected_task_ids: list[str]) -> Any:
        return l5_mod._L5DispatchedBatch(
            run_id=run_id,
            handles={s.case_id: SimpleNamespace(task_id=f'{run_id}_{s.case_id}') for s in l5_mod.L5_SUBCASES},  # type: ignore[dict-item]
            entered_markers={},
            child_pids={s.case_id: 10 + i for i, s in enumerate(l5_mod.L5_SUBCASES)},
            parent_pid=7,
            topology_valid=True,
            attempt1_mode_ok={s.case_id: True for s in l5_mod.L5_SUBCASES},
        )

    async def _fake_beats(_url: str, _handles: Any) -> dict[str, list[float]]:
        return next(beat_responses)

    async def _fake_wait_detail(_app: Any, _handle: Any, *, timeout_s: float) -> tuple[None, None]:
        return None, None

    monkeypatch.setattr(l5_mod, '_dispatch_l5_batch', _fake_dispatch)
    monkeypatch.setattr(l5_mod, '_read_runner_beat_series', _fake_beats)
    monkeypatch.setattr(l5_mod, 'wait_task_handle_detail', _fake_wait_detail)
    monkeypatch.setattr(l5_mod, 'fetch_pg_clock_epoch', lambda _url: 2000.0)
    monkeypatch.setattr(l5_mod, 'SIGSTOP_SETTLE_S', 0.0)
    monkeypatch.setattr(l5_mod, 'L5_BEFORE_FIRST_BEAT_PHASE_ALIGN_S', 0.0)

    guard = l5_mod._L5SigstopGuard()
    res = asyncio.run(
        l5_mod._prepare_and_sigstop_for_phase(
            fake_env,  # type: ignore[arg-type]
            phase_label='L5-before-first-beat',
            lease_phase=L5LeasePhase.BEFORE_FIRST_BEAT,
            hold_timeout_s=90.0,
            expected_task_ids=[],
            guard=guard,
        ),
    )
    assert res.setup_attempts == 2
    assert signals_sent == [('worker', 7, 'SIGSTOP'), ('worker', 7, 'SIGCONT'), ('worker', 7, 'SIGSTOP')]
    assert len(injected_labels) == 1 and guard.cleanup_errors == []

    # 2. Cleanup error recorded (never swallowed) when SIGCONT fails or parent stays stopped;
    #    container exiting 79 during SIGCONT settle classifies parent read-back as GONE cleanly.
    guard_err = l5_mod._L5SigstopGuard(active_parent_pid=99)
    fail_docker = SimpleNamespace(
        signal_pid=lambda _s, _p, _sig: (_ for _ in ()).throw(RuntimeError('exec down')),
        sample_proc_stat=lambda _s, _p: ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T'),
        inspect=lambda _s: SimpleNamespace(running=True, exit_code=0),
    )
    asyncio.run(l5_mod._send_sigcont_and_readback(SimpleNamespace(docker=fail_docker), guard_err))  # type: ignore[arg-type]
    assert len(guard_err.cleanup_errors) == 2
    assert 'SIGCONT pid=99 failed' in guard_err.cleanup_errors[0]
    assert 'remained stopped' in guard_err.cleanup_errors[1]

    guard_exited = l5_mod._L5SigstopGuard(active_parent_pid=7)
    exited_docker = SimpleNamespace(
        signal_pid=lambda _s, _p, _sig: None,
        sample_proc_stat=lambda _s, _p: ProcStatSample(state=ChildProcState.PROBE_FAILED),
        inspect=lambda _s: SimpleNamespace(running=False, exit_code=79),
    )
    asyncio.run(l5_mod._send_sigcont_and_readback(SimpleNamespace(docker=exited_docker), guard_exited))  # type: ignore[arg-type]
    assert guard_exited.cleanup_errors == []
    assert guard_exited.active_parent_pid is None
    assert guard_exited.parent_after_sigcont == ProcStatSample(state=ChildProcState.GONE, exit_code=79)

    # 3. Pre-fault operational error (e.g. marker timeout or signal_pid error) records SETUP_FAILED on all 4 rows.
    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    sigcont_calls: list[int] = []

    async def _fake_start_worker() -> None:
        return None

    async def _boom_prepare(*_args: Any, guard: l5_mod._L5SigstopGuard, **_kwargs: Any) -> Any:
        guard.active_parent_pid = 55
        raise TimeoutError('entered markers timed out')

    monkeypatch.setattr(l5_mod, '_prepare_and_sigstop_for_phase', _boom_prepare)
    env_fail = SimpleNamespace(
        timing=FAST_TIMING,
        fault_injected=False,
        assert_all_green=False,
        reporter=reporter,
        start_worker_ready=_fake_start_worker,
        capture_logs=lambda _row: None,
        write_gate=lambda _rid, _g: None,
        docker=SimpleNamespace(
            signal_pid=lambda _s, pid, _sig: sigcont_calls.append(pid),
            sample_proc_stat=lambda _s, _p: ProcStatSample(state=ChildProcState.RUNNING, raw_code='S'),
            inspect=lambda _s: SimpleNamespace(running=True, exit_code=0),
        ),
        record_setup_failed=lambda **kw: reporter.record(
            RowRecord(
                row=kw['row'], fault=kw['fault'], invariant=kw['invariant'],
                clients=kw['clients'], precondition=kw['precondition'],
                verdict=Verdict.SETUP_FAILED, calibrated=False, summary=kw['reason'],
                duration_s=kw['duration_s'], invariants_ok=False,
            ),
        ),
    )
    asyncio.run(l5_mod._run_l5_lease_phase(env_fail, lease_phase=L5LeasePhase.BEFORE_FIRST_BEAT))  # type: ignore[arg-type]
    assert sigcont_calls == [55]
    recorded = {r.row: r.verdict for r in reporter._rows.values()}
    expected_rows = {l5_mod.l5_row_id_for(L5LeasePhase.BEFORE_FIRST_BEAT, s) for s in l5_mod.L5_SUBCASES}
    assert set(recorded.keys()) == expected_rows
    assert all(v is Verdict.SETUP_FAILED for v in recorded.values())


def test_l5_stacked_fault_row_markers_resolve_and_hook_records_all() -> None:
    from faults.runner.resolve import _extract_fault_row_markers
    from faults.tier1.tests import test_l05_worker_sigstop_zombie as l5_mod

    markers = _extract_fault_row_markers(REPO_ROOT)
    for phase in (L5LeasePhase.AFTER_BEATS, L5LeasePhase.BEFORE_FIRST_BEAT):
        for spec in l5_mod.L5_SUBCASES:
            rid = l5_mod.l5_row_id_for(phase, spec)
            assert rid in markers, f'missing @pytest.mark.fault_row({rid!r})'


def test_l1_lock_extract_error_code_str_reads_task_error_code() -> None:
    from horsies import OperationalCode, TaskError

    from faults.tier1.tests.test_l01_db_outage_at_finalize import _extract_error_code_str

    err_enum = TaskError(code=OperationalCode.WORKER_CRASHED, message='crashed')
    assert _extract_error_code_str(err_enum) == 'WORKER_CRASHED'
    err_str = TaskError(code='CUSTOM_CODE', message='custom')
    assert _extract_error_code_str(err_str) == 'CUSTOM_CODE'


def test_l18_constants_roles_and_bounds_match_core() -> None:
    import re

    from horsies import Horsies

    from faults.tier1.app.config import (
        CANCEL_GRACE_MS,
        CANCEL_REQUEST_BOUND_MS,
        DEFAULT_BOUNDS_TIMING,
        FAST_TIMING,
        FINALIZING_MARKER_BOUND_MS,
        FINALIZING_MARKER_END_MS,
        FINALIZING_MARKER_END_S,
        L18_CANCEL_GRACE_MS,
        RUN_CLAIM_STATES_CHECKOUT_WAIT_MS,
        RUN_CLAIM_STATES_STATEMENT_BOUND_MS,
        WORST_END_AFTER_DEADLINE_MS,
        build_app_config,
        resolve_l18_role_config,
    )
    from faults.tier1.tests.test_l18_peer_threshold_claim_lost import (
        derive_l18_detection_bound_s,
        derive_l18_grace_kill_after_cancel_bounds_s,
        derive_l18_grace_kill_after_unlock_upper_bound_s,
        derive_l18_immediate_kill_upper_bound_s,
        derive_l18_livez_plan,
        derive_l18_lock_hold_window,
        derive_l18_overlap_upper_bound_s,
        derive_l18_row_total_timeout_s,
    )

    claim_states_rs = (
        REPO_ROOT / 'core' / 'src' / 'broker' / 'run_claim_states.rs'
    ).read_text(encoding='utf-8')
    co_match = re.search(
        r'const RUN_CLAIM_STATES_CHECKOUT_WAIT:\s*Duration\s*=\s*Duration::from_secs\((\d+)\)',
        claim_states_rs,
    )
    stmt_match = re.search(
        r'const RUN_CLAIM_STATES_STATEMENT_BOUND:\s*Duration\s*=\s*Duration::from_secs\((\d+)\)',
        claim_states_rs,
    )
    assert co_match is not None and int(co_match.group(1)) * 1_000 == RUN_CLAIM_STATES_CHECKOUT_WAIT_MS
    assert stmt_match is not None and int(stmt_match.group(1)) * 1_000 == RUN_CLAIM_STATES_STATEMENT_BOUND_MS

    statement_rs = (REPO_ROOT / 'core' / 'src' / 'db' / 'statement.rs').read_text(encoding='utf-8')
    req_match = re.search(
        r'pub const CANCEL_REQUEST_BOUND:\s*Duration\s*=\s*Duration::from_secs\((\d+)\)',
        statement_rs,
    )
    grace_match = re.search(
        r'pub const CANCEL_GRACE:\s*Duration\s*=\s*Duration::from_secs\((\d+)\)',
        statement_rs,
    )
    assert req_match is not None and int(req_match.group(1)) * 1_000 == CANCEL_REQUEST_BOUND_MS
    assert grace_match is not None and int(grace_match.group(1)) * 1_000 == CANCEL_GRACE_MS
    assert WORST_END_AFTER_DEADLINE_MS == CANCEL_REQUEST_BOUND_MS + CANCEL_GRACE_MS
    child_writes_rs = (
        REPO_ROOT / 'core' / 'src' / 'broker' / 'child_writes.rs'
    ).read_text(encoding='utf-8')
    marker_match = re.search(
        r'pub const FINALIZING_MARKER_BOUND:\s*Duration\s*=\s*Duration::from_secs\((\d+)\)',
        child_writes_rs,
    )
    assert marker_match is not None and int(marker_match.group(1)) * 1_000 == FINALIZING_MARKER_BOUND_MS
    assert FINALIZING_MARKER_END_MS == FINALIZING_MARKER_BOUND_MS + WORST_END_AFTER_DEADLINE_MS
    assert FINALIZING_MARKER_END_S == FINALIZING_MARKER_END_MS / 1_000.0
    assert L18_CANCEL_GRACE_MS == 2_000

    # Every (profile, role) pair must pass Horsies static check(live=False) with zero refusals.
    for timing in (FAST_TIMING, DEFAULT_BOUNDS_TIMING):
        window = derive_l18_lock_hold_window(timing)
        assert window.peer_stale_s < window.target_hold_s < window.max_hold_s < window.owner_deadline_from_lock_s
        assert window.owner_deadline_from_lock_s == window.owner_w_s
        lagged = derive_l18_lock_hold_window(timing, beat_to_lock_lag_s=2.5)
        assert lagged.owner_deadline_from_lock_s == round(window.owner_w_s - 2.5, 3)
        assert lagged.max_hold_s < window.max_hold_s

        livez_plan = derive_l18_livez_plan(window.target_hold_s)
        assert livez_plan.interval_s >= 5.0
        assert livez_plan.min_samples >= 3

        det = derive_l18_detection_bound_s(timing)
        overlap_up = derive_l18_overlap_upper_bound_s(timing)
        imm_up = derive_l18_immediate_kill_upper_bound_s(timing)
        grace_up = derive_l18_grace_kill_after_unlock_upper_bound_s(timing)
        assert 0.0 < det < overlap_up < imm_up < grace_up < derive_l18_row_total_timeout_s(timing)
        assert overlap_up == round(det + 2.0, 3)

        for role in ('owner', 'peer'):
            cfg = resolve_l18_role_config(timing, role)
            assert cfg.role == role
            app_cfg = build_app_config(
                db_url='postgresql://u:p@postgres:5432/horsies_faults',
                session_db_url='postgresql://u:p@postgres:5432/horsies_faults',
                profile_name=timing.name,
                l18_role=role,
            )
            report = Horsies(app_cfg).check(live=False)
            assert not report.refusals, f'L18 {timing.name}/{role} refused: {report.refusals}'

    lo, hi = derive_l18_grace_kill_after_cancel_bounds_s()
    assert (lo, hi) == (1.75, 3.0)
    with pytest.raises(ValueError, match='FAULT_L18_ROLE'):
        resolve_l18_role_config(FAST_TIMING, 'unknown')


def test_l18_observations_have_zero_defaults() -> None:
    from dataclasses import MISSING, fields

    from faults.tier1.harness.verdicts import L18GraceObservation, L18ImmediateObservation

    for cls in (L18ImmediateObservation, L18GraceObservation):
        for f in fields(cls):
            assert f.default is MISSING, f'{cls.__name__}.{f.name} must not have a default'
            assert f.default_factory is MISSING, f'{cls.__name__}.{f.name} must not have a default_factory'


def _clean_l18_immediate_obs() -> Any:
    from faults.tier1.harness.verdicts import HttpProbeOutcome, L18ImmediateObservation

    return L18ImmediateObservation(
        owner_hostname='owner-host',
        peer_hostname='peer-host',
        owner_and_peer_distinct_hosts=True,
        both_tasks_isolated_proven=True,
        owner_beats_blocked_on_lock=True,
        lock_held_s=45.2,
        peer_stale_threshold_s=40.0,
        owner_fail_closed_deadline_from_lock_s=59.5,
        unlock_db_epoch=1045.2,
        peer_running_throughout=True,
        peer_running_after=True,
        peer_restart_count=0,
        peer_recovery_metrics_ok=True,
        peer_recovery_tasks_delta=1,
        owner_running_throughout=True,
        owner_running_after=True,
        owner_restart_count=0,
        owner_container_pid_unchanged=True,
        owner_exit_code=None,
        owner_livez_ok_count=6,
        owner_livez_non_200_count=0,
        owner_livez_probe_failed_count=0,
        min_owner_livez_samples=6,
        owner_livez_head_ok=True,
        owner_livez_tail_ok=True,
        owner_livez_after=HttpProbeOutcome.OK,
        owner_readyz_after=HttpProbeOutcome.OK,
        owner_followup_echo_ok=True,
        immediate_recovered_during_lock=True,
        immediate_child_state_after=ChildProcState.GONE,
        immediate_attempt1_finished=False,
        immediate_kill_after_unlock_s=1.1,
        immediate_kill_upper_bound_s=22.1,
        immediate_status='FAILED',
        immediate_error_code='WORKER_CRASHED',
        immediate_attempts=(1,),
        immediate_history_unchanged_after_unlock=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l18_grace_obs() -> Any:
    from faults.tier1.harness.verdicts import (
        Attempt2ClaimedByPeer,
        HttpProbeOutcome,
        L18GraceObservation,
    )

    return L18GraceObservation(
        owner_hostname='owner-host',
        peer_hostname='peer-host',
        owner_and_peer_distinct_hosts=True,
        both_tasks_isolated_proven=True,
        owner_beats_blocked_on_lock=True,
        lock_held_s=45.2,
        peer_stale_threshold_s=40.0,
        owner_fail_closed_deadline_from_lock_s=59.5,
        unlock_db_epoch=1045.2,
        peer_running_throughout=True,
        peer_running_after=True,
        peer_restart_count=0,
        peer_recovery_metrics_ok=True,
        peer_recovery_tasks_delta=1,
        owner_running_throughout=True,
        owner_running_after=True,
        owner_restart_count=0,
        owner_container_pid_unchanged=True,
        owner_exit_code=None,
        owner_livez_ok_count=6,
        owner_livez_non_200_count=0,
        owner_livez_probe_failed_count=0,
        min_owner_livez_samples=6,
        owner_livez_head_ok=True,
        owner_livez_tail_ok=True,
        owner_livez_after=HttpProbeOutcome.OK,
        owner_readyz_after=HttpProbeOutcome.OK,
        owner_followup_echo_ok=True,
        grace_recovered_during_lock=True,
        attempt1_stale_db_epoch=1040.5,
        attempt2_claim=Attempt2ClaimedByPeer(
            at_db_epoch=1041.0,
            worker_id='peer-id',
            worker_hostname='peer-host',
            status='RUNNING',
        ),
        attempt1_worker_hostname='owner-host',
        attempt2_worker_hostname='peer-host',
        attempt2_started_db_epoch=1041.2,
        grace_old_child_alive_at_attempt2_start=True,
        grace_child_state_after=ChildProcState.GONE,
        grace_first_gone_db_epoch=1048.4,
        grace_overlap_upper_bound_s=21.0,
        grace_attempt1_finished=False,
        grace_cancel_seen=True,
        grace_cancel_cause='CLAIM_LOST',
        grace_cancel_db_epoch=1046.3,
        grace_kill_after_unlock_s=3.2,
        grace_kill_after_unlock_upper_bound_s=24.1,
        grace_kill_after_cancel_s=2.1,
        grace_kill_after_cancel_lower_bound_s=1.75,
        grace_kill_after_cancel_upper_bound_s=3.0,
        grace_final_status='COMPLETED',
        grace_attempts=(1, 2),
        grace_committed_attempts=(2,),
        grace_refused_attempts=(),
        grace_unfenced_attempts=(2,),
        setup_failed=False,
        post_fault_error=None,
    )


@pytest.mark.parametrize(
    ('overrides', 'expected_verdict', 'expected_reason'),
    [
        ({}, Verdict.GREEN, 'all_checks_passed'),
        ({'setup_failed': True}, Verdict.SETUP_FAILED, 'setup_failed'),
        ({'post_fault_error': 'TimeoutError: lock lost'}, Verdict.INCONCLUSIVE, 'post_fault_harness_error'),
        ({'owner_and_peer_distinct_hosts': False}, Verdict.INCONCLUSIVE, 'topology_or_mode_not_proven'),
        ({'both_tasks_isolated_proven': False}, Verdict.INCONCLUSIVE, 'topology_or_mode_not_proven'),
        ({'owner_beats_blocked_on_lock': False}, Verdict.INCONCLUSIVE, 'lock_precondition_not_met'),
        ({'lock_held_s': 39.9}, Verdict.INCONCLUSIVE, 'lock_precondition_not_met'),
        ({'lock_held_s': 60.0}, Verdict.INCONCLUSIVE, 'lock_held_past_owner_deadline'),
        # Owner fail-closed MUST produce RED even when /livez, /readyz, and child probes fail.
        (
            {
                'owner_running_after': False,
                'owner_exit_code': 77,
                'owner_livez_probe_failed_count': 3,
                'owner_livez_after': 'PROBE_FAILED',
                'owner_readyz_after': 'PROBE_FAILED',
                'immediate_child_state_after': ChildProcState.PROBE_FAILED,
            },
            Verdict.RED,
            'owner_failed_closed',
        ),
        ({'owner_running_throughout': False}, Verdict.RED, 'owner_failed_closed'),
        ({'owner_restart_count': 1}, Verdict.RED, 'owner_failed_closed'),
        ({'owner_container_pid_unchanged': False}, Verdict.RED, 'owner_failed_closed'),
        ({'peer_running_throughout': False}, Verdict.INCONCLUSIVE, 'peer_failed_closed'),
        ({'peer_running_after': False}, Verdict.INCONCLUSIVE, 'peer_failed_closed'),
        ({'peer_restart_count': 1}, Verdict.INCONCLUSIVE, 'peer_failed_closed'),
        ({'peer_recovery_metrics_ok': False}, Verdict.INCONCLUSIVE, 'peer_pass_not_proven'),
        ({'peer_recovery_tasks_delta': 0}, Verdict.INCONCLUSIVE, 'peer_pass_not_proven'),
        ({'owner_livez_probe_failed_count': 1}, Verdict.INCONCLUSIVE, 'owner_probe_failed'),
        ({'owner_livez_after': 'PROBE_FAILED'}, Verdict.INCONCLUSIVE, 'owner_probe_failed'),
        ({'owner_readyz_after': 'NOT_SAMPLED'}, Verdict.INCONCLUSIVE, 'owner_probe_failed'),
        ({'owner_livez_ok_count': 2}, Verdict.INCONCLUSIVE, 'owner_livez_insufficient'),
        ({'owner_livez_head_ok': False}, Verdict.INCONCLUSIVE, 'owner_livez_insufficient'),
        ({'owner_livez_tail_ok': False}, Verdict.INCONCLUSIVE, 'owner_livez_insufficient'),
        ({'immediate_recovered_during_lock': False}, Verdict.INCONCLUSIVE, 'lock_precondition_not_met'),
        ({'unlock_db_epoch': None}, Verdict.INCONCLUSIVE, 'lock_precondition_not_met'),
        ({'immediate_child_state_after': ChildProcState.PROBE_FAILED}, Verdict.INCONCLUSIVE, 'child_probe_failed'),
        ({'immediate_child_state_after': ChildProcState.NOT_SAMPLED}, Verdict.INCONCLUSIVE, 'child_probe_failed'),
        ({'immediate_history_unchanged_after_unlock': None}, Verdict.INCONCLUSIVE, 'cancel_or_kill_clock_unproven'),
        ({'immediate_kill_after_unlock_s': None}, Verdict.INCONCLUSIVE, 'cancel_or_kill_clock_unproven'),
        ({'owner_livez_non_200_count': 1}, Verdict.RED, 'product_defect'),
        ({'owner_livez_after': 'NOT_OK_STATUS'}, Verdict.RED, 'product_defect'),
        ({'owner_readyz_after': 'NOT_OK_STATUS'}, Verdict.RED, 'product_defect'),
        ({'owner_followup_echo_ok': False}, Verdict.RED, 'product_defect'),
        ({'immediate_child_state_after': ChildProcState.RUNNING, 'immediate_kill_after_unlock_s': None}, Verdict.RED, 'product_defect'),
        ({'immediate_child_state_after': ChildProcState.STOPPED_OR_ZOMBIE, 'immediate_kill_after_unlock_s': None}, Verdict.RED, 'product_defect'),
        ({'immediate_attempt1_finished': True}, Verdict.RED, 'product_defect'),
        ({'immediate_kill_after_unlock_s': 25.0}, Verdict.RED, 'product_defect'),
        ({'immediate_status': 'COMPLETED'}, Verdict.RED, 'product_defect'),
        ({'immediate_attempts': (1, 2)}, Verdict.RED, 'product_defect'),
        ({'immediate_history_unchanged_after_unlock': False}, Verdict.RED, 'product_defect'),
    ],
)
def test_decide_l18_immediate_verdict_paths(
    overrides: dict[str, Any],
    expected_verdict: Verdict,
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import HttpProbeOutcome, decide_l18_immediate_verdict

    resolved = dict(overrides)
    for k in ('owner_livez_after', 'owner_readyz_after'):
        if isinstance(resolved.get(k), str):
            resolved[k] = HttpProbeOutcome[resolved[k]]
    obs = replace(_clean_l18_immediate_obs(), **resolved)
    res = decide_l18_immediate_verdict(obs)
    assert res.verdict is expected_verdict
    assert res.reason == expected_reason
    if expected_verdict in (Verdict.GREEN, Verdict.RED):
        assert res.fault_proof is not None and 'peer_threshold_lock' in res.fault_proof
    else:
        assert res.fault_proof is None


@pytest.mark.parametrize(
    ('overrides', 'expected_verdict', 'expected_reason'),
    [
        ({}, Verdict.GREEN, 'all_checks_passed'),
        ({'setup_failed': True}, Verdict.SETUP_FAILED, 'setup_failed'),
        ({'post_fault_error': 'OSError: broken'}, Verdict.INCONCLUSIVE, 'post_fault_harness_error'),
        ({'lock_held_s': 60.0}, Verdict.INCONCLUSIVE, 'lock_held_past_owner_deadline'),
        # Owner fail-closed MUST produce RED even when probes fail and attempt 2 is unclaimed.
        (
            {
                'owner_running_after': False,
                'owner_exit_code': 77,
                'owner_livez_probe_failed_count': 2,
                'owner_livez_after': 'PROBE_FAILED',
                'owner_readyz_after': 'PROBE_FAILED',
                'grace_child_state_after': ChildProcState.PROBE_FAILED,
                'attempt2_claim': 'NOT_CLAIMED',
            },
            Verdict.RED,
            'owner_failed_closed',
        ),
        ({'peer_running_after': False}, Verdict.INCONCLUSIVE, 'peer_failed_closed'),
        ({'peer_recovery_tasks_delta': 0}, Verdict.INCONCLUSIVE, 'peer_pass_not_proven'),
        ({'grace_recovered_during_lock': False}, Verdict.INCONCLUSIVE, 'lock_precondition_not_met'),
        # Owner over-claim -> RED even if later reclaimed by peer (tested via reduce below too).
        ({'attempt2_claim': 'OWNER'}, Verdict.RED, 'owner_overclaimed_attempt_2'),
        # Slow peer / unclaimed attempt 2 at unlock -> INCONCLUSIVE (not RED).
        ({'attempt2_claim': 'NOT_CLAIMED'}, Verdict.INCONCLUSIVE, 'attempt_2_unclaimed_at_unlock'),
        ({'attempt1_stale_db_epoch': None}, Verdict.INCONCLUSIVE, 'attempt_2_timing_unproven'),
        ({'attempt2_claim': 'PEER_BEFORE_STALE'}, Verdict.INCONCLUSIVE, 'attempt_2_timing_unproven'),
        ({'attempt2_claim': 'PEER_AFTER_UNLOCK'}, Verdict.INCONCLUSIVE, 'attempt_2_timing_unproven'),
        ({'grace_child_state_after': ChildProcState.PROBE_FAILED}, Verdict.INCONCLUSIVE, 'child_probe_failed'),
        ({'grace_old_child_alive_at_attempt2_start': False}, Verdict.INCONCLUSIVE, 'old_child_not_alive_at_attempt_2_start'),
        ({'attempt2_started_db_epoch': None}, Verdict.INCONCLUSIVE, 'cancel_or_kill_clock_unproven'),
        ({'grace_first_gone_db_epoch': None}, Verdict.INCONCLUSIVE, 'cancel_or_kill_clock_unproven'),
        ({'grace_cancel_db_epoch': None}, Verdict.INCONCLUSIVE, 'cancel_or_kill_clock_unproven'),
        # Overlap ceiling D + cancel_grace exceeded -> RED (overlap_exceeded_bound).
        ({'grace_first_gone_db_epoch': 1063.0}, Verdict.RED, 'overlap_exceeded_bound'),
        ({'grace_first_gone_db_epoch': 1040.0}, Verdict.RED, 'overlap_exceeded_bound'),
        # STOPPED_OR_ZOMBIE is never treated as GONE -> RED.
        (
            {'grace_child_state_after': ChildProcState.STOPPED_OR_ZOMBIE, 'grace_first_gone_db_epoch': None, 'grace_kill_after_unlock_s': None},
            Verdict.RED,
            'product_defect',
        ),
        (
            {'grace_child_state_after': ChildProcState.RUNNING, 'grace_first_gone_db_epoch': None, 'grace_kill_after_unlock_s': None},
            Verdict.RED,
            'product_defect',
        ),
        ({'grace_attempt1_finished': True}, Verdict.RED, 'product_defect'),
        ({'grace_cancel_seen': False, 'grace_cancel_cause': None, 'grace_cancel_db_epoch': None, 'grace_kill_after_cancel_s': None}, Verdict.RED, 'product_defect'),
        ({'grace_cancel_cause': 'OPERATOR'}, Verdict.RED, 'product_defect'),
        ({'grace_kill_after_cancel_s': 1.5}, Verdict.RED, 'product_defect'),
        ({'grace_kill_after_cancel_s': 3.5}, Verdict.RED, 'product_defect'),
        ({'grace_kill_after_unlock_s': 25.0}, Verdict.RED, 'product_defect'),
        ({'attempt2_worker_hostname': 'owner-host'}, Verdict.RED, 'product_defect'),
        ({'attempt2_worker_hostname': None}, Verdict.RED, 'product_defect'),
        ({'grace_committed_attempts': (1, 2)}, Verdict.RED, 'product_defect'),
        ({'grace_refused_attempts': (1,)}, Verdict.RED, 'product_defect'),
        ({'grace_unfenced_attempts': (1, 2)}, Verdict.RED, 'product_defect'),
        ({'grace_final_status': 'FAILED'}, Verdict.RED, 'product_defect'),
        ({'grace_attempts': (1,)}, Verdict.RED, 'product_defect'),
    ],
)
def test_decide_l18_grace_verdict_paths(
    overrides: dict[str, Any],
    expected_verdict: Verdict,
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import (
        Attempt2ClaimedByOwner,
        Attempt2ClaimedByPeer,
        Attempt2NotClaimed,
        HttpProbeOutcome,
        decide_l18_grace_verdict,
    )

    resolved = dict(overrides)
    for k in ('owner_livez_after', 'owner_readyz_after'):
        if isinstance(resolved.get(k), str):
            resolved[k] = HttpProbeOutcome[resolved[k]]
    claim_tag = resolved.get('attempt2_claim')
    if claim_tag == 'OWNER':
        resolved['attempt2_claim'] = Attempt2ClaimedByOwner(
            at_db_epoch=1041.0,
            worker_id='owner-id',
            worker_hostname=None,
            status='CLAIMED',
        )
    elif claim_tag == 'NOT_CLAIMED':
        resolved['attempt2_claim'] = Attempt2NotClaimed()
    elif claim_tag == 'PEER_BEFORE_STALE':
        resolved['attempt2_claim'] = Attempt2ClaimedByPeer(
            at_db_epoch=1039.0,
            worker_id='peer-id',
            worker_hostname='peer-host',
            status='RUNNING',
        )
    elif claim_tag == 'PEER_AFTER_UNLOCK':
        resolved['attempt2_claim'] = Attempt2ClaimedByPeer(
            at_db_epoch=1046.0,
            worker_id='peer-id',
            worker_hostname='peer-host',
            status='RUNNING',
        )

    obs = replace(_clean_l18_grace_obs(), **resolved)
    res = decide_l18_grace_verdict(obs)
    assert res.verdict is expected_verdict
    assert res.reason == expected_reason
    if expected_verdict in (Verdict.GREEN, Verdict.RED):
        assert res.fault_proof is not None and 'peer_threshold_lock' in res.fault_proof
    else:
        assert res.fault_proof is None


def test_l18_attempt2_claim_reducer_and_classifier() -> None:
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from faults.tier1.harness.verdicts import (
        Attempt2ClaimedByOwner,
        Attempt2ClaimedByPeer,
        Attempt2NotClaimed,
        decide_l18_grace_verdict,
        reduce_attempt2_claim,
    )
    from faults.tier1.tests.test_l18_peer_threshold_claim_lost import classify_attempt2_claim_sample

    # Sticky owner over-claim: fast lease expiry + peer reclaim MUST remain RED.
    s_none = Attempt2NotClaimed()
    s_owner = Attempt2ClaimedByOwner(
        at_db_epoch=1041.0, worker_id='owner-id', worker_hostname=None, status='CLAIMED',
    )
    s_peer = Attempt2ClaimedByPeer(
        at_db_epoch=1045.0, worker_id='peer-id', worker_hostname='peer-host', status='RUNNING',
    )
    reduced = reduce_attempt2_claim(reduce_attempt2_claim(s_none, s_owner), s_peer)
    assert reduced == s_owner
    overclaim_res = decide_l18_grace_verdict(replace(_clean_l18_grace_obs(), attempt2_claim=reduced))
    assert overclaim_res.verdict is Verdict.RED
    assert overclaim_res.reason == 'owner_overclaimed_attempt_2'

    # Earliest peer claim epoch is preserved.
    s_peer_later = Attempt2ClaimedByPeer(
        at_db_epoch=1049.0, worker_id='peer-id', worker_hostname='peer-host', status='RUNNING',
    )
    assert reduce_attempt2_claim(reduce_attempt2_claim(s_none, s_peer), s_peer_later) == s_peer

    # Classifier catches CLAIMED owner via TaskSummary.worker_id even when worker_hostname is None.
    det_claimed = SimpleNamespace(
        task_row=SimpleNamespace(status='CLAIMED', retry_count=1, worker_hostname=None),
        attempts=[SimpleNamespace(attempt=1, worker_hostname='owner-host', started_at=None)],
    )
    sum_owner = SimpleNamespace(status='CLAIMED', worker_id='owner-id', worker_hostname=None)
    c_owner = classify_attempt2_claim_sample(
        det_claimed,
        sum_owner,
        owner_worker_id='owner-id',
        owner_hostname='owner-host',
        peer_worker_id='peer-id',
        peer_hostname='peer-host',
        sample_db_epoch=1041.5,
    )
    assert isinstance(c_owner, Attempt2ClaimedByOwner)
    assert c_owner.at_db_epoch == 1041.5
    assert c_owner.worker_id == 'owner-id'

    # Classifier recognizes peer RUNNING from attempt 2 started_at & hostname.
    att2_ts = datetime.fromtimestamp(1042.25, tz=timezone.utc)
    det_peer = SimpleNamespace(
        task_row=SimpleNamespace(status='RUNNING', retry_count=1, worker_hostname='peer-host'),
        attempts=[
            SimpleNamespace(attempt=1, worker_hostname='owner-host', started_at=None),
            SimpleNamespace(attempt=2, worker_hostname='peer-host', started_at=att2_ts),
        ],
    )
    sum_peer = SimpleNamespace(status='RUNNING', worker_id='peer-id', worker_hostname='peer-host')
    c_peer = classify_attempt2_claim_sample(
        det_peer,
        sum_peer,
        owner_worker_id='owner-id',
        owner_hostname='owner-host',
        peer_worker_id='peer-id',
        peer_hostname='peer-host',
        sample_db_epoch=1043.0,
    )
    assert isinstance(c_peer, Attempt2ClaimedByPeer)
    assert c_peer.at_db_epoch == 1042.25

    # Pending task with retry_count=1 is unclaimed.
    det_pending = SimpleNamespace(
        task_row=SimpleNamespace(status='PENDING', retry_count=1, worker_hostname=None),
        attempts=[],
    )
    sum_pending = SimpleNamespace(status='PENDING', worker_id=None, worker_hostname=None)
    assert isinstance(
        classify_attempt2_claim_sample(
            det_pending,
            sum_pending,
            owner_worker_id='owner-id',
            owner_hostname='owner-host',
            peer_worker_id='peer-id',
            peer_hostname='peer-host',
            sample_db_epoch=1041.0,
        ),
        Attempt2NotClaimed,
    )


def test_l18_helpers_metrics_parser_and_trackers(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import asyncio
    import urllib.error
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from faults.tier1.app.config import FAST_TIMING
    from faults.tier1.harness.docker_ctl import ProcStatSample
    from faults.tier1.harness.metrics import parse_recovery_tasks
    from faults.tier1.harness.report import BaselineReporter
    from faults.tier1.harness.verdicts import HttpProbeOutcome, HttpProbeResult
    from faults.tier1.tests import test_l18_peer_threshold_claim_lost as l18_mod

    # parse_recovery_tasks parses Prometheus labels cleanly.
    prom_text = (
        '# HELP horsies_recovery_tasks_total Total recovered tasks\n'
        '# TYPE horsies_recovery_tasks_total counter\n'
        'horsies_recovery_tasks_total{action="running_failed"} 2\n'
        'horsies_recovery_tasks_total{action="running_retried",role="peer"} 1\n'
        'horsies_other_metric{action="running_failed"} 99\n'
    )
    assert parse_recovery_tasks(prom_text, action='running_failed') == 2
    assert parse_recovery_tasks(prom_text, action='running_retried') == 1

    # _scrape_peer_recovery_tasks calls WorkerMetricsClient.get_metrics_text().
    from faults.tier1.harness.metrics import WorkerMetricsClient

    metrics_cli = WorkerMetricsClient('http://worker-l18-peer:9100')
    monkeypatch.setattr(metrics_cli, 'get_metrics_text', lambda: prom_text)
    ok_scrape, counts = l18_mod._scrape_peer_recovery_tasks(metrics_cli)
    assert ok_scrape is True and counts == {'running_failed': 2, 'running_retried': 1}

    # _probe_http_endpoint maps 200 -> OK, HTTPError -> NOT_OK_STATUS, URLError -> PROBE_FAILED.
    class _FakeResp:
        def __init__(self, status: int) -> None:
            self.status = status

        def __enter__(self) -> _FakeResp:
            return self

        def __exit__(self, *_: object) -> None:
            return None

    monkeypatch.setattr(l18_mod.urllib.request, 'urlopen', lambda url, timeout=2.0: _FakeResp(200))
    assert l18_mod._probe_http_endpoint('http://x/livez').outcome is HttpProbeOutcome.OK

    def _raise_http(url: str, timeout: float = 2.0) -> Any:
        raise urllib.error.HTTPError(url, 503, 'Service Unavailable', hdrs=None, fp=None)  # type: ignore[arg-type]

    monkeypatch.setattr(l18_mod.urllib.request, 'urlopen', _raise_http)
    r_503 = l18_mod._probe_http_endpoint('http://x/livez')
    assert r_503.outcome is HttpProbeOutcome.NOT_OK_STATUS and r_503.status_code == 503

    def _raise_url(url: str, timeout: float = 2.0) -> Any:
        raise urllib.error.URLError('refused')

    monkeypatch.setattr(l18_mod.urllib.request, 'urlopen', _raise_url)
    assert l18_mod._probe_http_endpoint('http://x/livez').outcome is HttpProbeOutcome.PROBE_FAILED

    # _attempt1_snapshot / _attempt_worker_hostname / _attempt1_finished_epoch.
    t_fin = datetime.fromtimestamp(1040.5, tz=timezone.utc)
    det = SimpleNamespace(
        attempts=[
            SimpleNamespace(
                attempt=1, outcome='FAILED', will_retry=False, error_code='WORKER_CRASHED',
                error_message='stale', failed_reason='BEAT_AGE', worker_hostname='owner-h',
                started_at=None, finished_at=t_fin, phases=[],
            ),
        ],
        task_row=SimpleNamespace(
            status='FAILED', error_code='WORKER_CRASHED', failed_reason='BEAT_AGE',
            retry_count=0, completed_at=None, failed_at=t_fin,
        ),
    )
    assert l18_mod._attempt1_snapshot(det) is not None
    assert l18_mod._attempt_worker_hostname(det, attempt=1) == 'owner-h'
    assert l18_mod._attempt_worker_hostname(det, attempt=2) is None
    assert l18_mod._attempt1_finished_epoch(det) == 1040.5

    # _L18LivezCounter tracks head, tail, non-200, and owner_running_throughout.
    probe_seq = iter([
        HttpProbeResult(outcome=HttpProbeOutcome.OK, status_code=200),
        HttpProbeResult(outcome=HttpProbeOutcome.NOT_OK_STATUS, status_code=503),
        HttpProbeResult(outcome=HttpProbeOutcome.PROBE_FAILED),
    ])
    running_seq = iter([True, True, False])
    fake_env = SimpleNamespace(
        docker=SimpleNamespace(
            inspect=lambda svc: SimpleNamespace(running=next(running_seq)),
            sample_proc_stat=None,
        ),
        direct_db_url='postgresql://unused',
        timing=FAST_TIMING,
        reporter=BaselineReporter(out_dir=tmp_path / 'out', profile='fast'),
        capture_logs=lambda row: None,
    )
    monkeypatch.setattr(l18_mod, '_probe_http_endpoint', lambda url: next(probe_seq))
    counter = l18_mod._L18LivezCounter()
    asyncio.run(counter.sample(fake_env, mark_head=True))
    asyncio.run(counter.sample(fake_env))
    asyncio.run(counter.sample(fake_env, mark_tail=True))
    assert counter.ok_count == 1
    assert counter.non_200_count == 1
    assert counter.probe_failed_count == 1
    assert counter.head_ok is True
    assert counter.tail_ok is False
    assert counter.owner_running_throughout is False

    # _L18ChildTracker never maps STOPPED_OR_ZOMBIE to GONE and preserves earliest GONE.
    proc_seq = iter([
        ProcStatSample(state=ChildProcState.RUNNING, raw_code='S', exit_code=None),
        ProcStatSample(state=ChildProcState.STOPPED_OR_ZOMBIE, raw_code='T', exit_code=None),
        ProcStatSample(state=ChildProcState.GONE, raw_code=None, exit_code=None),
        ProcStatSample(state=ChildProcState.PROBE_FAILED, raw_code=None, exit_code=None),
    ])
    fake_env.docker.sample_proc_stat = lambda svc, pid: next(proc_seq)
    monkeypatch.setattr(l18_mod, 'fetch_pg_clock_epoch', lambda url: 2001.25)
    tracker = l18_mod._L18ChildTracker(pid=42)
    assert asyncio.run(tracker.sample(fake_env)) is ChildProcState.RUNNING
    assert tracker.first_gone_db_epoch is None
    assert asyncio.run(tracker.sample(fake_env)) is ChildProcState.STOPPED_OR_ZOMBIE
    assert tracker.first_gone_db_epoch is None
    assert asyncio.run(tracker.sample(fake_env)) is ChildProcState.GONE
    assert tracker.first_gone_db_epoch == 2001.25
    # Once GONE, later calls stay GONE without overwriting earliest timestamp.
    assert asyncio.run(tracker.sample(fake_env)) is ChildProcState.GONE
    assert tracker.first_gone_db_epoch == 2001.25

    # _record_l18_setup_failed and _record_l18_post_fault_inconclusive emit both rows.
    l18_mod._record_l18_setup_failed(fake_env, reason='boom', started=0.0, cleanup_errors=['c1'])
    setup_rows = fake_env.reporter.ordered_rows()
    assert [(r.row, r.verdict) for r in setup_rows] == [
        ('L18-grace', Verdict.SETUP_FAILED),
        ('L18-immediate', Verdict.SETUP_FAILED),
    ]
    assert 'c1' in setup_rows[0].summary
    l18_mod._record_l18_post_fault_inconclusive(fake_env, reason='post', started=0.0, cleanup_errors=[])
    post_rows = fake_env.reporter.ordered_rows()
    assert [(r.row, r.verdict) for r in post_rows] == [
        ('L18-grace', Verdict.INCONCLUSIVE),
        ('L18-immediate', Verdict.INCONCLUSIVE),
    ]


def test_l18_manifest_and_compose_registered() -> None:
    import tomllib

    from faults.runner.resolve import _extract_fault_row_markers

    manifest_path = Path(__file__).resolve().parents[2] / 'manifest.toml'
    entries = tomllib.loads(manifest_path.read_text(encoding='utf-8')).get('entry', [])
    by_cell_id = {(str(e['cell']), str(e['id'])): e for e in entries}
    assert ('no-overlapping-attempts/peer-threshold', 'L18') not in by_cell_id
    for row_id in ('L18-immediate', 'L18-grace'):
        entry = by_cell_id[('no-overlapping-attempts/peer-threshold', row_id)]
        assert entry['runner'] == 'harness-row'
        assert entry['client'] == 'python'
        assert entry['kind'] == 'ROW'
        assert entry['requires'] == ['docker-toxiproxy']
    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L18-immediate' in markers
    assert 'L18-grace' in markers

    compose_text = (TIER1_DIR / 'compose.yaml').read_text(encoding='utf-8')
    assert 'worker-l18-owner:' in compose_text
    assert 'worker-l18-peer:' in compose_text
    assert 'FAULT_L18_ROLE: owner' in compose_text
    assert 'FAULT_L18_ROLE: peer' in compose_text
    assert not any(line.lstrip().startswith('ports:') for line in compose_text.splitlines())


_SEND_IN_DRIVERS = ('psycopg', 'sqlalchemy', 'sqlx', 'tokio-postgres', 'pg', 'postgres-js')


def _clean_l47_obs(driver: str = 'psycopg') -> Any:
    from faults.tier1.harness.verdicts import L47Observation

    return L47Observation(
        driver=driver,
        send_in_queued=True,
        open_tx_command_not_recorded=True,
        open_tx_order_count=0,
        open_backend_proven=True,
        upstream_reset_toxic_active=True,
        commit_connection_error=True,
        backend_gone_after_drop=True,
        command_id_parsed=True,
        post_drop_order_count=0,
        post_drop_command_not_recorded=True,
        post_drop_task_count=0,
        retry_send_in_queued=True,
        retry_committed=True,
        retry_operational_error=None,
        retry_order_count=1,
        retry_command_enqueued=True,
        retry_task_count=1,
        retry_task_completed=True,
        retry_task_result_exact=True,
        retry_task_attempts=1,
        replay_operational_error=None,
        replay_returned_same_id=True,
        setup_failed=False,
        post_fault_error=None,
    )


def _clean_l48_send_in_obs(driver: str = 'psycopg') -> Any:
    from faults.tier1.harness.verdicts import L48SendInObservation

    return L48SendInObservation(
        driver=driver,
        send_in_queued=True,
        open_backend_proven=True,
        downstream_reset_toxic_active=True,
        commit_connection_error=True,
        backend_gone_after_rst=True,
        command_id_parsed=True,
        pre_retry_order_count=1,
        post_rst_command_enqueued=True,
        retry_send_in_queued=True,
        retry_committed=True,
        retry_operational_error=None,
        retry_command_replayed_same_id=True,
        final_task_count=1,
        task_completed=True,
        task_result_exact=True,
        task_attempts=1,
        control_send_in_queued=True,
        control_open_backend_proven=True,
        control_upstream_reset_toxic_active=True,
        control_commit_connection_error=True,
        control_backend_gone=True,
        control_command_id_parsed=True,
        control_order_count=0,
        control_command_not_recorded=True,
        control_task_count=0,
        setup_failed=False,
        post_fault_error=None,
        control_error=None,
    )


def _clean_l48_rerun_in_obs(driver: str = 'psycopg') -> Any:
    from faults.tier1.harness.verdicts import L48RerunInObservation

    return L48RerunInObservation(
        driver=driver,
        source_failed_with_seed_error=True,
        rerun_in_queued=True,
        open_backend_proven=True,
        downstream_reset_toxic_active=True,
        commit_connection_error=True,
        backend_gone_after_rst=True,
        command_id_parsed=True,
        pre_retry_order_count=1,
        post_rst_rerun_enqueued=True,
        retry_rerun_in_queued=True,
        retry_committed=True,
        retry_operational_error=None,
        retry_command_replayed_same_id=True,
        final_task_count_delta=2,
        rerun_task_completed=True,
        rerun_task_result_exact=True,
        rerun_task_attempts=1,
        control_source_failed_with_seed_error=True,
        control_rerun_in_queued=True,
        control_open_backend_proven=True,
        control_upstream_reset_toxic_active=True,
        control_commit_connection_error=True,
        control_backend_gone=True,
        control_command_id_parsed=True,
        control_order_count=0,
        control_command_not_recorded=True,
        control_unexpected_task_count=0,
        setup_failed=False,
        post_fault_error=None,
        control_error=None,
    )


def test_l47_l48_observation_dataclasses_have_zero_defaults() -> None:
    from dataclasses import MISSING, fields

    from faults.tier1.harness.verdicts import (
        L47Observation,
        L48RerunInObservation,
        L48SendInObservation,
    )

    for obs_cls in (L47Observation, L48SendInObservation, L48RerunInObservation):
        for f in fields(obs_cls):
            assert f.default is MISSING and f.default_factory is MISSING, (
                f'{obs_cls.__name__}.{f.name} must not have a passing default'
            )


def test_decide_l47_verdict_green_and_setup_failed() -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l47_verdict

    for driver in _SEND_IN_DRIVERS:
        clean = _clean_l47_obs(driver)
        dec = decide_l47_verdict(clean)
        assert dec.verdict is Verdict.GREEN
        assert dec.reason == SendInVerdictReason.ALL_CHECKS_PASSED.value
        assert dec.fault_proof is not None
        assert dec.fault_proof.startswith(f'{driver}(open_backend=proven,upstream_rst=True,commit_conn_err=True,')
        assert 'sanity(done=True,exact=True,att=1)' in dec.fault_proof

        sf = decide_l47_verdict(replace(clean, setup_failed=True))
        assert sf.verdict is Verdict.SETUP_FAILED
        assert sf.reason == SendInVerdictReason.SETUP_FAILED.value
        assert sf.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'RuntimeError: boom'}, 'post_fault_harness_error'),
        ('send_in_not_queued', {'send_in_queued': False}, 'precondition_not_met'),
        ('open_tx_recorded', {'open_tx_command_not_recorded': False}, 'precondition_not_met'),
        ('open_tx_orders_nonzero', {'open_tx_order_count': 1}, 'precondition_not_met'),
        ('open_tx_orders_none', {'open_tx_order_count': None}, 'precondition_not_met'),
        ('open_backend_not_proven', {'open_backend_proven': False}, 'open_backend_not_proven'),
        ('upstream_rst_inactive', {'upstream_reset_toxic_active': False}, 'fault_not_proven'),
        ('commit_not_conn_error', {'commit_connection_error': False}, 'fault_not_proven'),
        # A committed order row after a COMMIT that failed on a lost connection: the COMMIT reached
        # the server, so the reset did not cut before it.
        ('post_drop_order_committed', {'post_drop_order_count': 1}, 'fault_not_proven'),
        ('post_drop_order_not_sampled', {'post_drop_order_count': None}, 'fault_not_proven'),
        ('backend_not_gone', {'backend_gone_after_drop': False}, 'backend_not_gone'),
        ('command_id_unparsed', {'command_id_parsed': False}, 'command_id_not_parsed'),
        ('retry_operational_error', {'retry_operational_error': 'commit/connection: reset'}, 'retry_operational_error'),
    ],
)
def test_decide_l47_inconclusive_strictly_precedes_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import decide_l47_verdict

    obs = replace(_clean_l47_obs(), post_drop_task_count=1, replay_returned_same_id=False, **overrides)
    out = decide_l47_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('post_drop_command_recorded', {'post_drop_command_not_recorded': False}),
        ('post_drop_task_count_nonzero', {'post_drop_task_count': 1}),
        ('post_drop_task_count_none', {'post_drop_task_count': None}),
        ('retry_send_in_not_queued', {'retry_send_in_queued': False}),
        ('retry_not_committed', {'retry_committed': False}),
        ('retry_order_count_zero', {'retry_order_count': 0}),
        ('retry_order_count_none', {'retry_order_count': None}),
        ('retry_command_not_enqueued', {'retry_command_enqueued': False}),
        ('retry_task_count_two', {'retry_task_count': 2}),
        ('retry_task_count_none', {'retry_task_count': None}),
        ('retry_task_not_completed', {'retry_task_completed': False}),
        ('retry_task_result_mismatch', {'retry_task_result_exact': False}),
        ('retry_task_attempts_two', {'retry_task_attempts': 2}),
        ('replay_different_id', {'replay_returned_same_id': False}),
    ],
)
def test_decide_l47_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l47_verdict

    out = decide_l47_verdict(replace(_clean_l47_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == SendInVerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof


def test_decide_l47_replay_operational_error_is_inconclusive_for_the_replay_only() -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l47_verdict

    replay_lost = replace(
        _clean_l47_obs(),
        replay_operational_error='commit/connection: reset',
        replay_returned_same_id=False,
    )
    out = decide_l47_verdict(replay_lost)
    assert out.verdict is Verdict.INCONCLUSIVE
    assert out.reason == SendInVerdictReason.REPLAY_OPERATIONAL_ERROR.value

    # A product fact of the main steps stays RED beside an operational error of the replay.
    main_red = replace(replay_lost, retry_task_count=2)
    red = decide_l47_verdict(main_red)
    assert red.verdict is Verdict.RED
    assert red.reason == SendInVerdictReason.PRODUCT_DEFECT.value


def test_decide_l48_send_in_green_and_setup_failed() -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l48_send_in_verdict

    for driver in _SEND_IN_DRIVERS:
        clean = _clean_l48_send_in_obs(driver)
        dec = decide_l48_send_in_verdict(clean)
        assert dec.verdict is Verdict.GREEN
        assert dec.reason == SendInVerdictReason.ALL_CHECKS_PASSED.value
        assert dec.fault_proof is not None
        assert dec.fault_proof.startswith(f'{driver}(open_backend=proven,downstream_rst=True,')
        assert 'uncommitted_ctrl(orders=0,not_rec=True,tasks=0)' in dec.fault_proof

        sf = decide_l48_send_in_verdict(replace(clean, setup_failed=True))
        assert sf.verdict is Verdict.SETUP_FAILED
        assert sf.reason == SendInVerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'err'}, 'post_fault_harness_error'),
        ('send_in_not_queued', {'send_in_queued': False}, 'precondition_not_met'),
        ('open_backend_not_proven', {'open_backend_proven': False}, 'open_backend_not_proven'),
        ('downstream_rst_inactive', {'downstream_reset_toxic_active': False}, 'fault_not_proven'),
        ('commit_not_conn_error', {'commit_connection_error': False}, 'fault_not_proven'),
        ('backend_not_gone', {'backend_gone_after_rst': False}, 'backend_not_gone'),
        ('command_id_unparsed', {'command_id_parsed': False}, 'command_id_not_parsed'),
        ('pre_retry_order_zero', {'pre_retry_order_count': 0}, 'pre_retry_commit_not_proven'),
        ('pre_retry_order_none', {'pre_retry_order_count': None}, 'pre_retry_commit_not_proven'),
        ('retry_operational_error', {'retry_operational_error': 'commit/connection: eof'}, 'retry_operational_error'),
    ],
)
def test_decide_l48_send_in_main_gates_precede_main_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import decide_l48_send_in_verdict

    obs = replace(_clean_l48_send_in_obs(), final_task_count=2, control_task_count=1, **overrides)
    out = decide_l48_send_in_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('ctrl_error', {'control_error': 'RuntimeError: ctl'}, 'control_harness_error'),
        ('ctrl_not_queued', {'control_send_in_queued': False}, 'control_precondition_failed'),
        ('ctrl_open_backend', {'control_open_backend_proven': False}, 'control_precondition_failed'),
        ('ctrl_rst_inactive', {'control_upstream_reset_toxic_active': False}, 'control_precondition_failed'),
        ('ctrl_not_conn_err', {'control_commit_connection_error': False}, 'control_precondition_failed'),
        ('ctrl_backend_not_gone', {'control_backend_gone': False}, 'control_precondition_failed'),
        ('ctrl_cmd_unparsed', {'control_command_id_parsed': False}, 'control_precondition_failed'),
        # The control's order row committed: its COMMIT reached the server, its fault did not hold.
        ('ctrl_order_committed', {'control_order_count': 1}, 'control_precondition_failed'),
        ('ctrl_order_not_sampled', {'control_order_count': None}, 'control_precondition_failed'),
    ],
)
def test_decide_l48_send_in_control_gates_precede_control_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import decide_l48_send_in_verdict

    obs = replace(_clean_l48_send_in_obs(), control_task_count=1, **overrides)
    out = decide_l48_send_in_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    'control_overrides',
    [
        {'control_error': 'RuntimeError: ctl'},
        {'control_send_in_queued': False},
        {'control_order_count': 1},
    ],
)
def test_decide_l48_send_in_control_failure_never_hides_a_main_red(control_overrides: dict[str, Any]) -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l48_send_in_verdict

    out = decide_l48_send_in_verdict(replace(_clean_l48_send_in_obs(), final_task_count=2, **control_overrides))
    assert out.verdict is Verdict.RED
    assert out.reason == SendInVerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof is not None and 'uncommitted_ctrl' not in out.fault_proof


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('post_rst_not_enqueued', {'post_rst_command_enqueued': False}),
        ('retry_not_queued', {'retry_send_in_queued': False}),
        ('retry_not_committed', {'retry_committed': False}),
        ('retry_not_replayed', {'retry_command_replayed_same_id': False}),
        ('final_task_count_two', {'final_task_count': 2}),
        ('final_task_count_none', {'final_task_count': None}),
        ('task_not_completed', {'task_completed': False}),
        ('task_result_mismatch', {'task_result_exact': False}),
        ('task_attempts_two', {'task_attempts': 2}),
        ('ctrl_command_recorded', {'control_command_not_recorded': False}),
        ('ctrl_task_count_one', {'control_task_count': 1}),
        ('ctrl_task_count_none', {'control_task_count': None}),
    ],
)
def test_decide_l48_send_in_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l48_send_in_verdict

    out = decide_l48_send_in_verdict(replace(_clean_l48_send_in_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == SendInVerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof


def test_decide_l48_rerun_in_green_and_setup_failed() -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l48_rerun_in_verdict

    for driver in _SEND_IN_DRIVERS:
        clean = _clean_l48_rerun_in_obs(driver)
        dec = decide_l48_rerun_in_verdict(clean)
        assert dec.verdict is Verdict.GREEN
        assert dec.reason == SendInVerdictReason.ALL_CHECKS_PASSED.value
        assert dec.fault_proof is not None and 'unexpected_tasks=0' in dec.fault_proof

        sf = decide_l48_rerun_in_verdict(replace(clean, setup_failed=True))
        assert sf.verdict is Verdict.SETUP_FAILED
        assert sf.reason == SendInVerdictReason.SETUP_FAILED.value


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('post_fault_error', {'post_fault_error': 'err'}, 'post_fault_harness_error'),
        ('source_not_failed', {'source_failed_with_seed_error': False}, 'precondition_not_met'),
        ('rerun_not_queued', {'rerun_in_queued': False}, 'precondition_not_met'),
        ('open_backend_not_proven', {'open_backend_proven': False}, 'open_backend_not_proven'),
        ('downstream_rst_inactive', {'downstream_reset_toxic_active': False}, 'fault_not_proven'),
        ('commit_not_conn_error', {'commit_connection_error': False}, 'fault_not_proven'),
        ('backend_not_gone', {'backend_gone_after_rst': False}, 'backend_not_gone'),
        ('command_id_unparsed', {'command_id_parsed': False}, 'command_id_not_parsed'),
        ('pre_retry_order_zero', {'pre_retry_order_count': 0}, 'pre_retry_commit_not_proven'),
        ('pre_retry_order_none', {'pre_retry_order_count': None}, 'pre_retry_commit_not_proven'),
        ('retry_operational_error', {'retry_operational_error': 'send_in/connection: eof'}, 'retry_operational_error'),
    ],
)
def test_decide_l48_rerun_in_main_gates_precede_main_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import decide_l48_rerun_in_verdict

    obs = replace(
        _clean_l48_rerun_in_obs(),
        final_task_count_delta=3,
        control_unexpected_task_count=1,
        **overrides,
    )
    out = decide_l48_rerun_in_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason, case_name
    assert out.fault_proof is None


@pytest.mark.parametrize(
    ('case_name', 'overrides', 'expected_reason'),
    [
        ('ctrl_error', {'control_error': 'TimeoutError: marker'}, 'control_harness_error'),
        ('ctrl_source_not_failed', {'control_source_failed_with_seed_error': False}, 'control_precondition_failed'),
        ('ctrl_rerun_not_queued', {'control_rerun_in_queued': False}, 'control_precondition_failed'),
        ('ctrl_open_backend', {'control_open_backend_proven': False}, 'control_precondition_failed'),
        ('ctrl_rst_inactive', {'control_upstream_reset_toxic_active': False}, 'control_precondition_failed'),
        ('ctrl_not_conn_err', {'control_commit_connection_error': False}, 'control_precondition_failed'),
        ('ctrl_backend_not_gone', {'control_backend_gone': False}, 'control_precondition_failed'),
        ('ctrl_cmd_unparsed', {'control_command_id_parsed': False}, 'control_precondition_failed'),
        ('ctrl_order_committed', {'control_order_count': 1}, 'control_precondition_failed'),
        ('ctrl_order_not_sampled', {'control_order_count': None}, 'control_precondition_failed'),
    ],
)
def test_decide_l48_rerun_in_control_gates_precede_control_red(
    case_name: str,
    overrides: dict[str, Any],
    expected_reason: str,
) -> None:
    from faults.tier1.harness.verdicts import decide_l48_rerun_in_verdict

    obs = replace(_clean_l48_rerun_in_obs(), control_unexpected_task_count=1, **overrides)
    out = decide_l48_rerun_in_verdict(obs)
    assert out.verdict is Verdict.INCONCLUSIVE, case_name
    assert out.reason == expected_reason, case_name
    assert out.fault_proof is None


def test_decide_l48_rerun_in_control_failure_never_hides_a_main_red() -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l48_rerun_in_verdict

    out = decide_l48_rerun_in_verdict(
        replace(_clean_l48_rerun_in_obs(), final_task_count_delta=3, control_error='RuntimeError: ctl'),
    )
    assert out.verdict is Verdict.RED
    assert out.reason == SendInVerdictReason.PRODUCT_DEFECT.value


@pytest.mark.parametrize(
    ('case_name', 'overrides'),
    [
        ('post_rst_not_enqueued', {'post_rst_rerun_enqueued': False}),
        ('retry_not_queued', {'retry_rerun_in_queued': False}),
        ('retry_not_committed', {'retry_committed': False}),
        ('retry_not_replayed', {'retry_command_replayed_same_id': False}),
        ('final_task_delta_three', {'final_task_count_delta': 3}),
        ('final_task_delta_none', {'final_task_count_delta': None}),
        ('rerun_not_completed', {'rerun_task_completed': False}),
        ('rerun_result_mismatch', {'rerun_task_result_exact': False}),
        ('rerun_attempts_two', {'rerun_task_attempts': 2}),
        ('ctrl_command_recorded', {'control_command_not_recorded': False}),
        ('ctrl_unexpected_task_one', {'control_unexpected_task_count': 1}),
        ('ctrl_unexpected_task_none', {'control_unexpected_task_count': None}),
    ],
)
def test_decide_l48_rerun_in_red_paths(case_name: str, overrides: dict[str, Any]) -> None:
    from faults.tier1.harness.verdicts import SendInVerdictReason, decide_l48_rerun_in_verdict

    out = decide_l48_rerun_in_verdict(replace(_clean_l48_rerun_in_obs(), **overrides))
    assert out.verdict is Verdict.RED, case_name
    assert out.reason == SendInVerdictReason.PRODUCT_DEFECT.value
    assert out.fault_proof


def test_l47_l48_manifest_markers_and_helpers() -> None:
    from types import SimpleNamespace

    from faults.runner.manifest import load_manifest
    from faults.runner.model import ClientKind, Requirement, RunnerKind
    from faults.runner.model import Ok as RunnerOk
    from faults.runner.resolve import _extract_fault_row_markers
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import (
        _install_reset_peer_proven,
        _restore_producer_proxy_checked,
        _to_sqlalchemy_psycopg_url,
        _with_application_name,
    )

    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, RunnerOk), loaded
    target_cells = {
        'send-in/conn-lost-before-commit',
        'send-in/lost-commit-reply',
        'rerun-in-caller-tx/lost-commit-reply',
    }
    by_id = {e.id: e for e in loaded.value.entries if e.cell in target_cells}

    expected_python_ids = {
        'L47-python-psycopg',
        'L47-python-sqlalchemy',
        'L48-send-in-python-psycopg',
        'L48-send-in-python-sqlalchemy',
        'L48-rerun-in-python-psycopg',
        'L48-rerun-in-python-sqlalchemy',
    }
    expected_rust_ids = {
        'L47-rust-sqlx',
        'L47-rust-tokio-postgres',
        'L48-send-in-rust-sqlx',
        'L48-send-in-rust-tokio-postgres',
        'L48-rerun-in-rust-sqlx',
        'L48-rerun-in-rust-tokio-postgres',
    }
    expected_ts_ids = {
        'L47-ts-pg',
        'L47-ts-postgres-js',
        'L48-send-in-ts-pg',
        'L48-send-in-ts-postgres-js',
        'L48-rerun-in-ts-pg',
        'L48-rerun-in-ts-postgres-js',
    }
    assert set(by_id.keys()) == expected_python_ids | expected_rust_ids | expected_ts_ids

    markers = _extract_fault_row_markers(REPO_ROOT)
    for client_kind, row_ids in (
        (ClientKind.PYTHON, expected_python_ids),
        (ClientKind.RUST, expected_rust_ids),
        (ClientKind.TYPESCRIPT, expected_ts_ids),
    ):
        for row_id in row_ids:
            entry = by_id[row_id]
            assert entry.runner is RunnerKind.HARNESS_ROW, row_id
            assert entry.client is client_kind, row_id
            assert entry.requires == (Requirement.DOCKER_TOXIPROXY,), row_id
            assert row_id in markers, f'missing @pytest.mark.fault_row({row_id!r})'

    # URL helpers
    assert _with_application_name(
        'postgresql://u:p@toxiproxy:15433/db?application_name=old&connect_timeout=5',
        'fault_l47_test',
    ) == 'postgresql://u:p@toxiproxy:15433/db?connect_timeout=5&application_name=fault_l47_test'
    assert _to_sqlalchemy_psycopg_url('postgresql://u:p@h:5432/db') == 'postgresql+psycopg://u:p@h:5432/db'
    assert _to_sqlalchemy_psycopg_url('postgres://u:p@h:5432/db') == 'postgresql+psycopg://u:p@h:5432/db'
    assert (
        _to_sqlalchemy_psycopg_url('postgresql+psycopg://u:p@h:5432/db')
        == 'postgresql+psycopg://u:p@h:5432/db'
    )
    with pytest.raises(ValueError, match='Unsupported PostgreSQL URL scheme'):
        _to_sqlalchemy_psycopg_url('mysql://u:p@h:3306/db')

    # Reset-peer installer read-back verification (upstream & downstream)
    added: list[dict[str, Any]] = []
    fake_toxiproxy = SimpleNamespace(
        add_reset_peer=lambda proxy, *, timeout_ms, stream, name, toxicity: added.append(
            {'proxy': proxy, 'timeout_ms': timeout_ms, 'stream': stream, 'name': name, 'toxicity': toxicity},
        ),
        get_proxy=lambda _name: {
            'enabled': True,
            'toxics': [{'name': 'rst_up', 'type': 'reset_peer', 'stream': 'upstream'}],
        },
        clear_toxics=lambda _name: None,
        set_enabled=lambda _name, _en: None,
    )
    fake_env = SimpleNamespace(toxiproxy=fake_toxiproxy)
    assert _install_reset_peer_proven(fake_env, toxic_name='rst_up', stream='upstream') is True  # type: ignore[arg-type]
    assert _install_reset_peer_proven(fake_env, toxic_name='rst_up', stream='downstream') is False  # type: ignore[arg-type]
    assert added[0]['timeout_ms'] == 0 and added[0]['stream'] == 'upstream'

    # Restore proxy read-back reports non-clean state instead of swallowing
    errs: list[str] = []
    _restore_producer_proxy_checked(fake_env, errs, label='l47')  # type: ignore[arg-type]
    assert len(errs) == 1 and 'not clean' in errs[0]

    clean_env = SimpleNamespace(
        toxiproxy=SimpleNamespace(
            clear_toxics=lambda _n: None,
            set_enabled=lambda _n, _e: None,
            get_proxy=lambda _n: {'enabled': True, 'toxics': []},
        ),
    )
    ok_errs: list[str] = []
    _restore_producer_proxy_checked(clean_env, ok_errs, label='l47')  # type: ignore[arg-type]
    assert ok_errs == []


_CRASH_FIELDS = Attempt1RecordFields(
    outcome='FAILED',
    error_code='WORKER_CRASHED',
    phases_kind='captured',
    recorded_by_kind='recovery',
)


@pytest.mark.parametrize(
    ('case_id', 'fields', 'expected'),
    [
        ('by_recovery', _CRASH_FIELDS, Attempt1EndRecord.CRASH_BY_RECOVERY),
        ('by_worker', replace(_CRASH_FIELDS, recorded_by_kind='worker'), Attempt1EndRecord.CRASH_BY_WORKER),
        ('other_error_code', replace(_CRASH_FIELDS, error_code='TASK_TIMEOUT'), Attempt1EndRecord.OTHER),
        ('other_outcome', replace(_CRASH_FIELDS, outcome='CANCELLED'), Attempt1EndRecord.OTHER),
        ('other_phases_kind', replace(_CRASH_FIELDS, phases_kind='absent'), Attempt1EndRecord.OTHER),
        ('other_writer_cancel', replace(_CRASH_FIELDS, recorded_by_kind='cancel'), Attempt1EndRecord.OTHER),
        ('no_writer', replace(_CRASH_FIELDS, recorded_by_kind=None), Attempt1EndRecord.OTHER),
        ('missing_row', None, Attempt1EndRecord.MISSING),
    ],
    ids=lambda val: val if isinstance(val, str) else '',
)
def test_classify_attempt1_end_record(
    case_id: str,
    fields: Attempt1RecordFields | None,
    expected: Attempt1EndRecord,
) -> None:
    assert classify_attempt1_end_record(fields) is expected


def test_attempt1_record_fields_reads_the_public_attributes() -> None:
    class _Writer:
        kind = 'worker'

    class _Phases:
        kind = 'captured'
        recorded_by = _Writer()

    class _Attempt:
        outcome = 'FAILED'
        error_code = 'WORKER_CRASHED'
        phases = _Phases()

    fields = attempt1_record_fields(_Attempt())
    assert fields == Attempt1RecordFields('FAILED', 'WORKER_CRASHED', 'captured', 'worker')
    assert attempt1_record_fields(None) is None


def test_l44_accepts_only_the_recovery_record() -> None:
    from faults.tier1.harness.verdicts import L44_ACCEPTED_ATTEMPT1_RECORDS

    assert L44_ACCEPTED_ATTEMPT1_RECORDS == frozenset({Attempt1EndRecord.CRASH_BY_RECOVERY})


class _FakeProbeClient:
    """Scripted /livez and /readyz answers. The last readyz answer repeats."""

    def __init__(self, readyz_answers: list[Any], livez_status: int = 200) -> None:
        self._readyz_answers = readyz_answers
        self._livez_status = livez_status
        self.readyz_calls = 0

    def get_livez(self) -> Any:
        from faults.tier1.harness.metrics import WorkerProbeResponse

        return WorkerProbeResponse(status=self._livez_status, body='ok\n')

    def get_readyz(self) -> Any:
        index = min(self.readyz_calls, len(self._readyz_answers) - 1)
        self.readyz_calls += 1
        return self._readyz_answers[index]


class _FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def _readyz(status: int, body: str) -> Any:
    from faults.tier1.harness.metrics import WorkerProbeResponse

    return WorkerProbeResponse(status=status, body=body)


_L6_STARTS = _readyz(503, 'not ready: the worker starts\n')


def _run_l6_poll(
    client: _FakeProbeClient,
    *,
    timeout_s: float = 2.0,
    post_oom: bool = False,
) -> tuple[Any, _FakeClock]:
    from faults.tier1.tests.test_l06_child_oom import (
        L6_POST_OOM_WAIT_BODIES,
        L6_STARTUP_WAIT_BODIES,
        _poll_livez_and_readyz,
    )

    clock = _FakeClock()
    result = _poll_livez_and_readyz(
        client,  # type: ignore[arg-type]
        timeout_s=timeout_s,
        wait_bodies=L6_POST_OOM_WAIT_BODIES if post_oom else L6_STARTUP_WAIT_BODIES,
        poll_s=0.5,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
    )
    return result, clock


def test_l6_poll_ready_after_two_starting_answers() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    client = _FakeProbeClient([_L6_STARTS, _L6_STARTS, _readyz(200, 'ready\n')])
    result, _ = _run_l6_poll(client)
    assert result.outcome is ReadyPollOutcome.READY
    assert client.readyz_calls == 3


def test_l6_poll_starting_until_bound_is_a_bound_outcome() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    client = _FakeProbeClient([_L6_STARTS])
    result, clock = _run_l6_poll(client, timeout_s=2.0)
    assert result.outcome is ReadyPollOutcome.WAITING_AT_BOUND
    assert result.body == 'not ready: the worker starts\n'
    assert clock.now >= 2.0


def test_l6_poll_other_503_body_fails_at_once() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    client = _FakeProbeClient([_readyz(503, 'not ready: no child serves\n')])
    result, clock = _run_l6_poll(client)
    assert result.outcome is ReadyPollOutcome.NOT_READY
    assert result.body == 'not ready: no child serves\n'
    assert client.readyz_calls == 1
    assert clock.now == 0.0


_L6_NO_CHILD = _readyz(503, 'not ready: no child serves\n')


def test_l6_post_oom_poll_waits_through_no_child_serves_then_ready() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    client = _FakeProbeClient([_L6_NO_CHILD, _L6_NO_CHILD, _readyz(200, 'ready\n')])
    result, _ = _run_l6_poll(client, post_oom=True)
    assert result.outcome is ReadyPollOutcome.READY
    assert client.readyz_calls == 3


def test_l6_post_oom_poll_no_child_serves_until_the_bound() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    result, clock = _run_l6_poll(_FakeProbeClient([_L6_NO_CHILD]), post_oom=True)
    assert result.outcome is ReadyPollOutcome.WAITING_AT_BOUND
    assert result.body == 'not ready: no child serves\n'
    assert clock.now >= 2.0


def test_l6_post_oom_poll_other_503_body_fails_at_once() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    client = _FakeProbeClient([_readyz(503, 'not ready: the pools of the worker failed\n')])
    result, _ = _run_l6_poll(client, post_oom=True)
    assert result.outcome is ReadyPollOutcome.NOT_READY
    assert client.readyz_calls == 1


def test_l6_startup_poll_does_not_wait_through_no_child_serves() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    result, _ = _run_l6_poll(_FakeProbeClient([_L6_NO_CHILD]))
    assert result.outcome is ReadyPollOutcome.NOT_READY


def test_l6_poll_livez_not_ok_fails_at_once() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    client = _FakeProbeClient([_L6_STARTS], livez_status=503)
    result, _ = _run_l6_poll(client)
    assert result.outcome is ReadyPollOutcome.LIVEZ_NOT_OK
    assert client.readyz_calls == 0


def test_l6_poll_transport_error_is_probe_failed() -> None:
    from faults.tier1.tests.test_l06_child_oom import ReadyPollOutcome

    class _Broken(_FakeProbeClient):
        def get_readyz(self) -> Any:
            raise OSError('refused')

    result, _ = _run_l6_poll(_Broken([_L6_STARTS]))
    assert result.outcome is ReadyPollOutcome.PROBE_FAILED
    assert 'refused' in (result.error or '')


@pytest.mark.parametrize(
    ('outcome_name', 'expected'),
    [
        ('READY', 'OK'),
        ('WAITING_AT_BOUND', 'NOT_OK_STATUS'),
        ('NOT_READY', 'NOT_OK_STATUS'),
        ('LIVEZ_NOT_OK', 'NOT_OK_STATUS'),
        ('PROBE_FAILED', 'PROBE_FAILED'),
    ],
)
def test_l6_ready_poll_maps_to_probe_outcome(outcome_name: str, expected: str) -> None:
    from faults.tier1.tests.test_l06_child_oom import (
        ReadyPollOutcome,
        ReadyPollResult,
        _ready_poll_as_probe_result,
    )

    result = _ready_poll_as_probe_result(ReadyPollResult(ReadyPollOutcome[outcome_name]))
    assert result.outcome.value == expected
def test_l39b_main_pool_wait_covers_claimer_heartbeat() -> None:
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING, FAST_TIMING
    from faults.tier1.harness.verdicts import L39B_RECONNECT_MARGIN_S, l39b_main_pool_wait_s

    for timing in (FAST_TIMING, DEFAULT_BOUNDS_TIMING):
        heartbeat_s = timing.claimer_heartbeat_interval_ms / 1000.0
        wait_s = l39b_main_pool_wait_s(timing)
        assert wait_s > heartbeat_s
        assert wait_s == heartbeat_s + timing.effective_connect_timeout_s + L39B_RECONNECT_MARGIN_S
    # The former 15 s literal was shorter than the default-bounds claimer heartbeat.
    assert l39b_main_pool_wait_s(DEFAULT_BOUNDS_TIMING) > 30.0


def test_l39b_probe_start_names_the_gate() -> None:
    from faults.tier1.harness.verdicts import L39BProbeStart, l39b_probe_start_summary

    started = l39b_probe_start_summary(
        L39BProbeStart.STARTED,
        main_pool_wait_s=45.0,
        worker_exit_code=None,
    )
    assert started == 'probe_start=STARTED'
    not_seen = l39b_probe_start_summary(
        L39BProbeStart.MAIN_POOL_NOT_SEEN,
        main_pool_wait_s=45.0,
        worker_exit_code=None,
    )
    assert 'MAIN_POOL_NOT_SEEN' in not_seen and '45s' in not_seen and 'livez' not in not_seen
    exited = l39b_probe_start_summary(
        L39BProbeStart.WORKER_EXITED,
        main_pool_wait_s=45.0,
        worker_exit_code=79,
    )
    assert 'WORKER_EXITED' in exited and 'exit=79' in exited


def test_end_send_wait_pinned_to_core() -> None:
    import re
    from pathlib import Path

    from faults.tier1.app import config as cfg

    repo_root = Path(__file__).resolve().parents[3]
    rs = (repo_root / 'core' / 'src' / 'worker' / 'end_write_span.rs').read_text(encoding='utf-8')
    assert (
        f'pub(crate) const END_SEND_FIRST_WAIT: Duration = '
        f'Duration::from_millis({cfg.END_SEND_FIRST_WAIT_MS});'
    ) in rs
    assert 'pub(crate) const END_SEND_LONGEST_WAIT: Duration = LIVENESS_PROBE_INTERVAL;' in rs
    liveness_rs = (repo_root / 'core' / 'src' / 'worker' / 'liveness.rs').read_text(encoding='utf-8')
    probe = re.search(
        r'pub const LIVENESS_PROBE_INTERVAL: Duration = Duration::from_secs\((\d+)\);',
        liveness_rs,
    )
    assert probe is not None
    assert int(probe.group(1)) * 1_000 == cfg.END_SEND_LONGEST_WAIT_MS
    assert tuple(cfg.end_send_wait_s(n) for n in range(1, 7)) == (0.5, 1.0, 2.0, 4.0, 5.0, 5.0)

    exec_rs = (repo_root / 'core' / 'src' / 'worker' / 'execution.rs').read_text(encoding='utf-8')
    assert f'const PHASE_RETRY_BASE_DELAY_S: f64 = {cfg.PHASE2_RETRY_BASE_DELAY_S};' in exec_rs
    assert f'const PHASE_RETRY_MAX_DELAY_S: f64 = {cfg.PHASE2_RETRY_MAX_DELAY_S};' in exec_rs
    assert tuple(cfg.phase2_retry_delay_s(n) for n in range(1, 4)) == (0.5, 1.0, 2.0)


def test_l36_reset_bound_holds_a_fourth_send() -> None:
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING, FAST_TIMING, end_send_wait_s
    from faults.tier1.harness.l36_helpers import (
        WorkflowResetBoundError,
        l36_workflow_reset_bound_s,
    )

    three_sends_s = sum(end_send_wait_s(n) for n in (1, 2, 3))
    assert three_sends_s == 3.5
    for timing in (FAST_TIMING, DEFAULT_BOUNDS_TIMING):
        bound_s = l36_workflow_reset_bound_s(timing)
        assert bound_s > three_sends_s
        assert bound_s < min(timing.held_span_s, timing.fail_closed_window_s)

    too_short = replace(FAST_TIMING, running_stale_threshold_ms=20_000)
    with pytest.raises(WorkflowResetBoundError, match='fast'):
        l36_workflow_reset_bound_s(too_short)


def test_count_iso_workflows_overlapped_fourth_send() -> None:
    from types import SimpleNamespace

    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING
    from faults.tier1.harness.l36_helpers import (
        count_iso_workflows_overlapped,
        l36_workflow_reset_bound_s,
    )

    inject = 1_000.0
    wf = SimpleNamespace(
        nodes=[
            SimpleNamespace(
                node_id='step_b',
                node_index=1,
                completed_at=datetime.fromtimestamp(inject + 3.6, tz=timezone.utc),
            ),
        ],
    )
    bound_s = l36_workflow_reset_bound_s(DEFAULT_BOUNDS_TIMING)
    assert count_iso_workflows_overlapped([wf], start_wall=inject, end_wall=inject + bound_s) == 1  # type: ignore[arg-type]
    assert count_iso_workflows_overlapped([wf], start_wall=inject, end_wall=inject + 3.5) == 0  # type: ignore[arg-type]


@pytest.mark.parametrize('kind', ['isolated', 'shared_async'])
def test_l06_stopped_container_without_kill_proof_names_the_oom_gate(kind: str) -> None:
    from faults.tier1.harness.verdicts import (
        L6IsolatedRowObservation,
        L6SharedAsyncRowObservation,
        decide_l06_isolated_verdict,
        decide_l06_shared_async_verdict,
    )

    iso, sa = _sample_l6_base()
    stopped = {
        'worker_running_throughout': False,
        'worker_exit_code': 137,
        'oom_kill': OomKillCounterNotReadAfterStop(),
        'worker_docker_oom_killed': False,
    }
    if kind == 'isolated':
        dec = decide_l06_isolated_verdict(L6IsolatedRowObservation(
            cgroup_safety_proven=True, sole_worker_proven=True, memory_max_bytes=1 << 30,
            swap_max_bytes=0, oom_group=0, case=replace(iso, **stopped),
        ))
    else:
        dec = decide_l06_shared_async_verdict(L6SharedAsyncRowObservation(
            cgroup_safety_proven=True, sole_worker_proven=True, memory_max_bytes=1 << 30,
            swap_max_bytes=0, oom_group=0, case=replace(sa, **stopped),
        ))
    assert dec.verdict is Verdict.INCONCLUSIVE
    assert dec.reason is not None
    assert 'oom_kill=not_read_after_stop' in dec.reason
    assert 'docker_oom_killed=False' in dec.reason


def test_l06_counter_type_after_container_stop() -> None:
    from faults.tier1.tests.test_l06_child_oom import _oom_kill_counter

    assert _oom_kill_counter(0, container_stopped=True) == OomKillCounterNotReadAfterStop()
    assert _oom_kill_counter(2, container_stopped=True) == OomKillCounterRead(delta=2)
    assert _oom_kill_counter(0, container_stopped=False) == OomKillCounterRead(delta=0)


# --------------------------------------------------------------------------- #
# Verdict reasons that the fault judge reads (metrics.verdict_reason)
# --------------------------------------------------------------------------- #


def _l1_refuse_failed(outage_s: float) -> L1SubcaseObservation:
    return _l1_case(
        f'refuse_{outage_s:g}s',
        L1FaultMode.REFUSE,
        TaskExecutionKind.ISOLATED,
        1,
        outage_s,
        completed_count=0,
        status='FAILED',
        error_code='WORKER_CRASHED',
    )


def _l1_blackhole_failed_closed(*, worker_exit_code: int) -> L1SubcaseObservation:
    return replace(
        _l1_case(
            'blackhole_30s',
            L1FaultMode.BLACKHOLE,
            TaskExecutionKind.ISOLATED,
            1,
            30.0,
            completed_count=0,
            status='FAILED',
            error_code='WORKER_CRASHED',
        ),
        blackhole_backends_present_before_restore=False,
        worker_running_after=False,
        worker_exit_code=worker_exit_code,
    )


@pytest.mark.parametrize(
    ('observation', 'verdict', 'reason'),
    [
        (L1Observation(True, 150.0, ()), Verdict.NOT_EXERCISED, 'no_subcases'),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), setup_failed=True),)),
            Verdict.SETUP_FAILED,
            'setup_failed',
        ),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), outage_proven_initial=False),)),
            Verdict.INCONCLUSIVE,
            'outage_not_proven',
        ),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), refuse_backends_dropped_to_zero=False),)),
            Verdict.INCONCLUSIVE,
            'outage_not_proven',
        ),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), mode_proven=False),)),
            Verdict.INCONCLUSIVE,
            'mode_not_proven',
        ),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), started_before_fault_proven=False),)),
            Verdict.INCONCLUSIVE,
            'task_window_not_proven',
        ),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), metrics_scraped=False),)),
            Verdict.INCONCLUSIVE,
            'held_end_not_observed',
        ),
        (
            L1Observation(
                True, 150.0, (replace(_l1_refuse_failed(5.0), effective_outage_after_last_return_s=None),),
            ),
            Verdict.INCONCLUSIVE,
            'outage_length_out_of_bounds',
        ),
        (
            L1Observation(False, 25.0, (_l1_refuse_failed(30.0),), outage_tolerance_s=8.0),
            Verdict.INCONCLUSIVE,
            'outage_exceeds_profile_tolerance',
        ),
        (
            L1Observation(True, 150.0, (replace(_l1_refuse_failed(5.0), completed_during_outage=True),)),
            Verdict.INCONCLUSIVE,
            'task_window_not_proven',
        ),
        (
            L1Observation(
                True,
                150.0,
                (replace(_l1_refuse_failed(5.0), worker_running_after=False, worker_exit_code=137),),
            ),
            Verdict.INCONCLUSIVE,
            'worker_killed_externally',
        ),
        (
            L1Observation(False, 4.0, (_l1_refuse_failed(5.0),)),
            Verdict.INCONCLUSIVE,
            'outage_reaches_profile_fail_closed_window',
        ),
        (L1Observation(True, 150.0, (_l1_refuse_failed(5.0),)), Verdict.RED, 'product_defect'),
        # A fast blackhole past the tolerance: the worker exits 79 and closes its own backends.
        (
            L1Observation(False, 25.0, (_l1_blackhole_failed_closed(worker_exit_code=79),), outage_tolerance_s=8.0),
            Verdict.INCONCLUSIVE,
            'outage_exceeds_profile_tolerance',
        ),
        (
            L1Observation(
                False,
                25.0,
                (replace(_l1_blackhole_failed_closed(worker_exit_code=79), worker_running_after=True),),
                outage_tolerance_s=8.0,
            ),
            Verdict.INCONCLUSIVE,
            'outage_not_proven',
        ),
        (
            L1Observation(False, 25.0, (_l1_blackhole_failed_closed(worker_exit_code=137),), outage_tolerance_s=8.0),
            Verdict.INCONCLUSIVE,
            'outage_not_proven',
        ),
        (
            L1Observation(True, 150.0, (_l1_blackhole_failed_closed(worker_exit_code=79),), outage_tolerance_s=60.0),
            Verdict.INCONCLUSIVE,
            'outage_not_proven',
        ),
        (
            L1Observation(
                True,
                150.0,
                (_l1_case('refuse_5s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 1, 5.0),),
                outage_tolerance_s=60.0,
            ),
            Verdict.GREEN,
            'all_subcases_passed',
        ),
        # An operational reason of one sub-case comes before the profile limit of another.
        (
            L1Observation(
                False,
                25.0,
                (_l1_refuse_failed(30.0), replace(_l1_refuse_failed(5.0), mode_proven=False)),
                outage_tolerance_s=8.0,
            ),
            Verdict.INCONCLUSIVE,
            'mode_not_proven',
        ),
    ],
)
def test_l01_verdict_reasons(observation: L1Observation, verdict: Verdict, reason: str) -> None:
    decision = decide_l01_verdict(observation)
    assert (decision.verdict, decision.reason) == (verdict, reason)


def test_l01_refuse_long_outage_is_scaled_per_profile_and_proves_on_fast() -> None:
    from faults.tier1.app.config import DEFAULT_BOUNDS_TIMING, FAST_TIMING
    from faults.tier1.tests.test_l01_db_outage_at_finalize import (
        OLD_RETRY_SPAN_S,
        OUTAGE_TOLERANCE_MARGIN_S,
        REFUSE_PAST_OLD_SPAN_OUTAGE_S,
        l1_refuse_subcases,
        refuse_long_outage_s,
    )

    assert refuse_long_outage_s(DEFAULT_BOUNDS_TIMING) == 30.0
    assert refuse_long_outage_s(FAST_TIMING) == 6.0
    assert [s.case_id for s in l1_refuse_subcases(DEFAULT_BOUNDS_TIMING)] == [
        'refuse_2s', 'refuse_5s', 'refuse_30s',
    ]
    assert [s.case_id for s in l1_refuse_subcases(FAST_TIMING)] == ['refuse_2s', 'refuse_5s', 'refuse_6s']
    for timing in (FAST_TIMING, DEFAULT_BOUNDS_TIMING):
        long_s = refuse_long_outage_s(timing)
        assert long_s > max(OLD_RETRY_SPAN_S, REFUSE_PAST_OLD_SPAN_OUTAGE_S)
        assert long_s + OUTAGE_TOLERANCE_MARGIN_S < timing.outage_tolerance_s
        assert long_s < timing.fail_closed_window_s
    # The fast long sub-case with its observed poll overshoot is inside the fast tolerance: GREEN.
    fast_long = replace(
        _l1_case('refuse_6s', L1FaultMode.REFUSE, TaskExecutionKind.ISOLATED, 1, 6.0),
        effective_outage_after_last_return_s=6.1,
    )
    decision = decide_l01_verdict(
        L1Observation(
            False,
            FAST_TIMING.fail_closed_window_s,
            (fast_long,),
            outage_tolerance_s=FAST_TIMING.outage_tolerance_s,
        ),
    )
    assert (decision.verdict, decision.reason) == (Verdict.GREEN, 'all_subcases_passed')


@pytest.mark.parametrize(
    ('lock_patch', 'pause_patch', 'lock_error', 'verdict', 'reason'),
    [
        ({}, {}, None, Verdict.GREEN, 'all_subcases_passed'),
        (None, {}, 'boom', Verdict.INCONCLUSIVE, 'post_fault_harness_error'),
        (None, {}, None, Verdict.SETUP_FAILED, 'setup_failed'),
        ({'lock_granted_proven': False}, {}, None, Verdict.INCONCLUSIVE, 'fault_not_proven'),
        ({'actual_lock_s': 59.5}, {}, None, Verdict.INCONCLUSIVE, 'fault_window_out_of_bounds'),
        (
            {'worker_running_throughout': False, 'worker_exit_code': 137},
            {},
            None,
            Verdict.INCONCLUSIVE,
            'worker_killed_externally',
        ),
        ({'reaper_restart_count': 1}, {}, None, Verdict.INCONCLUSIVE, 'reaper_not_running'),
        ({'task_status': 'FAILED'}, {}, None, Verdict.RED, 'product_defect'),
        (
            {'no_tolerance_regain_bound_s': 50.0},
            {},
            None,
            Verdict.INCONCLUSIVE,
            'profile_cannot_separate_tolerance_from_overhead',
        ),
        # An operational reason of one sub-case comes before the profile limit of the other.
        (
            {'no_tolerance_regain_bound_s': 50.0},
            {'paused_initial': False},
            None,
            Verdict.INCONCLUSIVE,
            'fault_not_proven',
        ),
    ],
)
def test_l22_verdict_reasons(
    lock_patch: dict[str, Any] | None,
    pause_patch: dict[str, Any],
    lock_error: str | None,
    verdict: Verdict,
    reason: str,
) -> None:
    from faults.tier1.harness.verdicts import L22Observation, decide_l22_verdict

    lock_ok, pause_ok = _sample_l22_base()
    decision = decide_l22_verdict(
        L22Observation(
            lock_case=None if lock_patch is None else replace(lock_ok, **lock_patch),
            pause_case=replace(pause_ok, **pause_patch),
            lock_post_fault_error=lock_error,
        ),
    )
    assert (decision.verdict, decision.reason) == (verdict, reason)


_L44Mutator = Callable[[Any, Any], tuple[Any, ...]]
_L44_REASON_CASES: list[tuple[_L44Mutator, bool, Verdict, str]] = [
        (lambda off, on: (), True, Verdict.NOT_EXERCISED, 'no_subcases'),
        (lambda off, on: (replace(off, setup_failed=True), on), True, Verdict.SETUP_FAILED, 'setup_failed'),
        (lambda off, on: (off,), True, Verdict.INCONCLUSIVE, 'subcases_not_paired'),
        (
            lambda off, on: (replace(off, network_disconnected_proven=False), on),
            True,
            Verdict.INCONCLUSIVE,
            'fault_not_proven',
        ),
        (
            lambda off, on: (replace(off, server_lock_released_before_recovery=True), on),
            True,
            Verdict.INCONCLUSIVE,
            'lock_released_without_keepalive',
        ),
        (
            lambda off, on: (off, replace(on, server_lock_released_before_recovery=False)),
            True,
            Verdict.INCONCLUSIVE,
            'lock_not_released_with_keepalive',
        ),
        (lambda off, on: (replace(off, recovered=False), on), True, Verdict.RED, 'product_defect'),
        (lambda off, on: (off, on), False, Verdict.INCONCLUSIVE, 'profile_cannot_compare_keepalive_recovery'),
        (
            lambda off, on: (
                replace(off, time_to_recovery_s=305.0, doc_recovery_lower_bound_s=270.0, doc_recovery_upper_bound_s=330.0),
                replace(on, time_to_recovery_s=140.0, doc_recovery_lower_bound_s=110.0, doc_recovery_upper_bound_s=139.0),
            ),
            True,
            Verdict.AMBER,
            'recovery_in_documented_slack',
        ),
        (
            lambda off, on: (
                replace(off, time_to_recovery_s=305.0, doc_recovery_lower_bound_s=270.0, doc_recovery_upper_bound_s=330.0),
                replace(on, time_to_recovery_s=140.0, doc_recovery_lower_bound_s=110.0, doc_recovery_upper_bound_s=191.0),
            ),
            True,
            Verdict.GREEN,
            'all_subcases_passed',
        ),
]


@pytest.mark.parametrize(('mutator', 'expect_faster', 'verdict', 'reason'), _L44_REASON_CASES)
def test_l44_silent_peer_verdict_reasons(
    mutator: _L44Mutator, expect_faster: bool, verdict: Verdict, reason: str,
) -> None:
    from faults.tier1.harness.verdicts import L44Observation, decide_l44_silent_peer_verdict

    off_ok, on_ok = _make_l44_base_subcases()
    decision = decide_l44_silent_peer_verdict(
        L44Observation(subcases=mutator(off_ok, on_ok), expect_keepalive_on_faster_recovery=expect_faster),
    )
    assert (decision.verdict, decision.reason) == (verdict, reason)


def _manifest_entries() -> list[dict[str, Any]]:
    import tomllib

    document = tomllib.loads((REPO_ROOT / 'faults' / 'manifest.toml').read_text(encoding='utf-8'))
    return [e for e in document['entry'] if e['runner'] == 'harness-row']


def test_manifest_fast_inconclusive_reasons_are_profile_limits_of_the_tier1_verdicts() -> None:
    from faults.tier1.harness.release_line_verdicts import L33Exit79Reason
    from faults.tier1.harness.verdicts import (
        L1_PROFILE_LIMIT_REASONS,
        L1VerdictReason,
        L22VerdictReason,
        L44SilentPeerVerdictReason,
    )

    assert L1VerdictReason.OUTAGE_EXCEEDS_PROFILE_TOLERANCE in L1_PROFILE_LIMIT_REASONS
    expected = {
        'L1-blackhole': {L1VerdictReason.OUTAGE_EXCEEDS_PROFILE_TOLERANCE.value},
        'L1-pause': {L1VerdictReason.OUTAGE_EXCEEDS_PROFILE_TOLERANCE.value},
        'L7': {L7VerdictReason.PROFILE_DOES_NOT_ISOLATE_EXIT_79.value},
        'L22': {L22VerdictReason.PROFILE_CANNOT_SEPARATE_TOLERANCE_FROM_OVERHEAD.value},
        'L33-exit-79': {L33Exit79Reason.DRAIN_TIMEOUT_ENDS_DRAIN_BEFORE_REGAIN_BOUND.value},
        'L44-silent-peer': {L44SilentPeerVerdictReason.PROFILE_CANNOT_COMPARE_KEEPALIVE_RECOVERY.value},
    }
    declared: dict[str, set[str]] = {}
    for entry in _manifest_entries():
        # Tier 2 rows (docker-tier2) declare their reasons against their own verdicts and are
        # checked in faults/tier2/tests_unit.
        if 'fast_inconclusive_reasons' in entry and 'docker-tier2' not in entry.get('requires', []):
            declared.setdefault(entry['id'], set()).update(entry['fast_inconclusive_reasons'])
    assert declared == expected


def test_manifest_amber_rows_cite_the_l2_limit_and_no_other_row_allows_amber() -> None:
    amber = {
        e['id']: e['doc_limit_ref'] for e in _manifest_entries() if e.get('amber_allowed') is True
    }
    assert amber == {'L2': L2_DOC_LIMIT_REF, 'L37-rust-L2': L2_DOC_LIMIT_REF, 'L37-ts-L2': L2_DOC_LIMIT_REF}
    anchors = markdown_heading_anchors(
        (REPO_ROOT / L2_DOC_LIMIT_REF.split('#', 1)[0]).read_text(encoding='utf-8'),
    )
    assert anchors.get(L2_DOC_LIMIT_REF.split('#', 1)[1]) is True


def test_l1_refuse_and_l17_prove_on_every_profile() -> None:
    for entry in _manifest_entries():
        if entry['id'] in ('L1-refuse', 'L17'):
            assert 'profile=default-bounds' not in entry['requires'], entry['id']


def test_finalizing_marker_bound_pinned_to_core() -> None:
    """Pin FINALIZING_MARKER_BOUND_MS / FINALIZING_MARKER_END_MS against core/src/broker/child_writes.rs."""
    from faults.tier1.app.config import (
        FINALIZING_MARKER_BOUND_MS,
        FINALIZING_MARKER_END_MS,
        FINALIZING_MARKER_END_S,
        WORST_END_AFTER_DEADLINE_MS,
    )

    child_writes_rs = (
        Path(__file__).resolve().parents[3] / 'core' / 'src' / 'broker' / 'child_writes.rs'
    ).read_text(encoding='utf-8')
    marker_match = re.search(
        r'pub const FINALIZING_MARKER_BOUND:\s*Duration\s*=\s*Duration::from_secs\((\d+)\)',
        child_writes_rs,
    )
    assert marker_match is not None, 'FINALIZING_MARKER_BOUND not found in core/src/broker/child_writes.rs'
    assert int(marker_match.group(1)) * 1_000 == FINALIZING_MARKER_BOUND_MS
    assert FINALIZING_MARKER_END_MS == FINALIZING_MARKER_BOUND_MS + WORST_END_AFTER_DEADLINE_MS
    assert FINALIZING_MARKER_END_S == FINALIZING_MARKER_END_MS / 1_000.0
