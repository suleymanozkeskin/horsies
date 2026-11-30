"""Unit tests for the verdict rubric, pure row decisions, hooks, invariants, and black-box guards."""

from __future__ import annotations

import asyncio
import json
import re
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
    evaluate_inv4_workflows,
    evaluate_inv6_keyed_and_schedules,
)
from faults.tier1.harness.report import (
    BaselineReporter,
    RowRecord,
    Verdict,
    validate_row_record,
)
from faults.tier1.harness.verdicts import (
    L2_DOC_LIMIT_REF,
    L4_FAIL_CLOSED_DOC_REF,
    L5_DOC_LIMIT_REF,
    L1Observation,
    L1SubcaseObservation,
    L2Observation,
    L3Observation,
    L4Observation,
    L5Observation,
    L7Observation,
    L9Observation,
    L10Observation,
    L16Observation,
    L17Observation,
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
)

REPO_ROOT = Path(__file__).resolve().parents[3]
TIER1_DIR = REPO_ROOT / 'faults' / 'tier1'
TESTS_DIR = TIER1_DIR / 'tests'
HARNESS_DIR = TIER1_DIR / 'harness'

DOC_REF_PARSE_RE = re.compile(r'^(?P<path>[^\s:]+):(?P<start>\d+)(?:-(?P<end>\d+))?$')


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

    # AMBER requires BOTH fault_proof and path:line doc_limit_ref.
    with pytest.raises(ValueError, match='fault_proof'):
        validate_row_record(_make_record(Verdict.AMBER, fault_proof=None, doc_limit_ref=L5_DOC_LIMIT_REF))
    with pytest.raises(ValueError, match='doc_limit_ref'):
        validate_row_record(_make_record(Verdict.AMBER, doc_limit_ref=None))
    with pytest.raises(ValueError, match='doc_limit_ref'):
        validate_row_record(_make_record(Verdict.AMBER, doc_limit_ref='no-line-number.md'))
    validate_row_record(_make_record(Verdict.AMBER, doc_limit_ref=L2_DOC_LIMIT_REF))

    # INCONCLUSIVE / SETUP_FAILED / NOT_EXERCISED need no fault_proof.
    for no_proof_verdict in (Verdict.INCONCLUSIVE, Verdict.SETUP_FAILED, Verdict.NOT_EXERCISED):
        validate_row_record(_make_record(no_proof_verdict, fault_proof=None))


def test_amber_doc_limit_refs_point_to_real_doc_files_and_valid_lines() -> None:
    refs = {L2_DOC_LIMIT_REF, L4_FAIL_CLOSED_DOC_REF, L5_DOC_LIMIT_REF}
    for py_path in [*sorted(TESTS_DIR.glob('test_*.py')), HARNESS_DIR / 'verdicts.py']:
        text = py_path.read_text(encoding='utf-8')
        for match in re.finditer(r"'(website/src/content/docs/[^']+:\d+(?:-\d+)?)'", text):
            refs.add(match.group(1))

    assert len(refs) >= 3
    for ref in sorted(refs):
        m = DOC_REF_PARSE_RE.fullmatch(ref)
        assert m is not None, f'Malformed doc_limit_ref: {ref!r}'
        doc_path = REPO_ROOT / m.group('path')
        assert doc_path.is_file(), f'doc_limit_ref file does not exist: {doc_path}'
        lines = doc_path.read_text(encoding='utf-8').splitlines()
        start = int(m.group('start'))
        end = int(m.group('end')) if m.group('end') is not None else start
        assert 1 <= start <= end <= len(lines), (
            f'doc_limit_ref {ref!r} out of range (file has {len(lines)} lines)'
        )
        assert any(lines[i - 1].strip() for i in range(start, end + 1)), (
            f'doc_limit_ref {ref!r} points only to blank line(s)'
        )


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


# --------------------------------------------------------------------------- #
# Pure per-row decide_verdict tests (every outcome per row)
# --------------------------------------------------------------------------- #


def test_decide_l01_verdict_all_outcomes() -> None:
    assert decide_l01_verdict(L1Observation(True, 150.0, ())).verdict is Verdict.NOT_EXERCISED

    refuse_ok = L1SubcaseObservation('refuse_2s', 'refuse', 2.0, True, False, 'COMPLETED', None)
    bh_ok = L1SubcaseObservation('blackhole_5s', 'blackhole', 5.0, True, False, 'COMPLETED', None)
    bh_fail = L1SubcaseObservation('blackhole_5s', 'blackhole', 5.0, True, False, 'FAILED', 'WORKER_CRASHED')
    refuse_fail = L1SubcaseObservation('refuse_5s', 'refuse', 5.0, True, False, 'FAILED', 'WORKER_CRASHED')

    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, bh_ok))).verdict is Verdict.GREEN
    assert decide_l01_verdict(L1Observation(True, 150.0, (refuse_ok, bh_fail))).verdict is Verdict.RED
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_ok, bh_fail))).verdict is Verdict.INCONCLUSIVE
    assert decide_l01_verdict(L1Observation(False, 4.0, (refuse_fail, bh_fail))).verdict is Verdict.RED

    unproven = L1SubcaseObservation('refuse_2s', 'refuse', 2.0, False, False, 'COMPLETED', None)
    assert decide_l01_verdict(L1Observation(True, 150.0, (unproven,))).verdict is Verdict.INCONCLUSIVE

    missed = L1SubcaseObservation('refuse_2s', 'refuse', 2.0, True, True, 'COMPLETED', None)
    assert decide_l01_verdict(L1Observation(True, 150.0, (missed,))).verdict is Verdict.INCONCLUSIVE


def test_decide_l02_verdict_all_outcomes() -> None:
    amber = decide_l02_verdict(
        L2Observation(True, True, 137, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 1),
    )
    assert amber.verdict is Verdict.AMBER and amber.doc_limit_ref == L2_DOC_LIMIT_REF
    assert decide_l02_verdict(
        L2Observation(False, True, 137, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l02_verdict(
        L2Observation(True, True, 0, 137, 'FAILED', 'WORKER_CRASHED', 'COMPLETED', (1, 2), 1),
    ).verdict is Verdict.RED


def test_decide_l03_verdict_all_outcomes() -> None:
    assert decide_l03_verdict(L3Observation(20, 20, True, False, 0, 0, None, 3.5, 0)).verdict is Verdict.NOT_EXERCISED
    assert decide_l03_verdict(L3Observation(20, 20, True, True, 0, 0, None, 3.5, 0)).verdict is Verdict.NOT_EXERCISED
    assert decide_l03_verdict(L3Observation(20, 20, True, True, 1, 0, None, 3.5, 0)).verdict is Verdict.INCONCLUSIVE
    assert decide_l03_verdict(L3Observation(20, 20, True, True, 1, 1, 4.0, 3.5, 0)).verdict is Verdict.GREEN
    assert decide_l03_verdict(L3Observation(20, 19, True, True, 1, 0, None, 3.5, 1)).verdict is Verdict.RED
    assert decide_l03_verdict(L3Observation(20, 20, False, True, 1, 1, 4.0, 3.5, 0)).verdict is Verdict.RED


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
    assert decide_l05_verdict(
        L5Observation(False, True, 'COMPLETED', (1, 2), (2,), (2, 1), True, True, False, 1),
    ).verdict is Verdict.INCONCLUSIVE
    amber = decide_l05_verdict(
        L5Observation(True, True, 'COMPLETED', (1, 2), (2,), (2, 1), True, True, False, 1),
    )
    assert amber.verdict is Verdict.AMBER and amber.doc_limit_ref == L5_DOC_LIMIT_REF
    assert decide_l05_verdict(
        L5Observation(True, True, 'COMPLETED', (1, 2), (2,), (2,), False, False, True, None),
    ).verdict is Verdict.GREEN
    # Unexpected post-SIGCONT exit code -> RED
    assert decide_l05_verdict(
        L5Observation(True, True, 'COMPLETED', (1, 2), (2,), (2, 1), True, True, False, 139),
    ).verdict is Verdict.RED


def test_decide_l07_verdict_all_outcomes() -> None:
    assert decide_l07_verdict(
        L7Observation(False, True, True, 79, 61.0, 90.0, True, False, 60.5, 75.0, 'COMPLETED', (1, 2), True),
    ).verdict is Verdict.INCONCLUSIVE
    assert decide_l07_verdict(
        L7Observation(True, True, True, 79, 61.0, 90.0, True, False, 60.5, 75.0, 'COMPLETED', (1, 2), True),
    ).verdict is Verdict.GREEN
    # Fast profile cannot reach 60s bound -> INCONCLUSIVE
    assert decide_l07_verdict(
        L7Observation(True, False, False, 1, None, 90.0, True, False, 5.0, 19.0, 'COMPLETED', (1, 2), True),
    ).verdict is Verdict.INCONCLUSIVE
    # Exit 79 exceeded upper bound -> RED
    assert decide_l07_verdict(
        L7Observation(True, True, True, 79, 95.0, 90.0, True, False, 60.5, 75.0, 'COMPLETED', (1, 2), True),
    ).verdict is Verdict.RED
    # Child kill exceeded upper bound -> RED
    assert decide_l07_verdict(
        L7Observation(True, True, True, 79, 61.0, 90.0, True, False, 80.0, 75.0, 'COMPLETED', (1, 2), True),
    ).verdict is Verdict.RED


def test_decide_l09_verdict_all_outcomes() -> None:
    assert decide_l09_verdict(L9Observation(True, True, True, 1, True, 1, 2)).verdict is Verdict.GREEN
    assert decide_l09_verdict(L9Observation(False, True, True, 1, True, 1, 2)).verdict is Verdict.INCONCLUSIVE
    assert decide_l09_verdict(L9Observation(True, True, True, 2, True, 1, 2)).verdict is Verdict.RED


def test_decide_l10_verdict_all_outcomes() -> None:
    dense = tuple(range(1, 22))
    assert decide_l10_verdict(L10Observation(21, 21, 'FAILED', 'WORKER_CRASHED', dense, True, True)).verdict is Verdict.GREEN
    assert decide_l10_verdict(L10Observation(21, 0, 'FAILED', 'WORKER_CRASHED', dense, True, True)).verdict is Verdict.INCONCLUSIVE
    assert decide_l10_verdict(L10Observation(21, 21, 'FAILED', 'WORKER_CRASHED', dense, False, True)).verdict is Verdict.RED


def test_decide_l16_verdict_all_outcomes() -> None:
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
    )
    assert decide_l16_verdict(base).verdict is Verdict.GREEN
    assert decide_l16_verdict(replace(base, found_listen_backend_a=False)).verdict is Verdict.NOT_EXERCISED
    # 16A listener already reconnected before cancel_task -> INCONCLUSIVE
    assert decide_l16_verdict(replace(base, listen_backends_before_cancel_a=1)).verdict is Verdict.INCONCLUSIVE
    assert decide_l16_verdict(replace(base, latency_b_s=9.0)).verdict is Verdict.RED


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
        running_wfs_with_all_terminal_nodes=[],
        expected_workflow_ids=['w1'],
        seen_workflow_statuses={'w1': 'COMPLETED'},
        unresolved_phase2_rows=[],
        recovery_failure_rows=[],
    ) == []
    violations = evaluate_inv4_workflows(
        non_terminal_nodes_of_terminal_wfs=[('w1', 'CANCELLED', 'n1', 0, 'RUNNING')],
        running_wfs_with_all_terminal_nodes=['w2'],
        expected_workflow_ids=['w3', 'w4'],
        seen_workflow_statuses={'w3': 'RUNNING'},
        unresolved_phase2_rows=[('w3', 't9', 2)],
        recovery_failure_rows=[('w3', 'err', 3)],
    )
    assert len(violations) == 6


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
            if token in ('horsies_key_reservations', 'horsies_schedule_state') and path.name == 'db.py':
                # Allowed only inside TRUNCATE list of db.py
                non_truncate = text.split('def fetch_live_finalizing_at_set', 1)[-1]
                assert token not in non_truncate, f'{path.name} must not query {token!r}'
                continue
            assert token not in text, f'{path.relative_to(REPO_ROOT)} must not use {token!r}'

    # diagnostic_logs is allowed ONLY in docker_ctl.py and conftest.py (artifact capture / error msg)
    for path in targets:
        if path.name in ('docker_ctl.py', 'conftest.py'):
            continue
        assert 'diagnostic_logs' not in path.read_text(encoding='utf-8'), (
            f'{path.relative_to(REPO_ROOT)} must not read container logs'
        )
