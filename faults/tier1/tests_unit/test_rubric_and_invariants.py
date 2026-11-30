"""Pure unit tests for the fault harness rubric, invariant 5, and black-box guards."""

from __future__ import annotations

from pathlib import Path

import pytest

from faults.tier1.harness.invariants import (
    DOCUMENTED_WORKER_EXIT_CODES,
    ExitExpectation,
    WorkerExitObservation,
    check_worker_exits,
)
from faults.tier1.harness.report import BaselineReporter, RowRecord, Verdict, validate_row_record

REPO_ROOT = Path(__file__).resolve().parents[3]
TIER1_DIR = REPO_ROOT / 'faults' / 'tier1'
TESTS_DIR = TIER1_DIR / 'tests'


def _make_record(
    *,
    verdict: Verdict,
    doc_limit_ref: str | None = None,
) -> RowRecord:
    return RowRecord(
        row='L99',
        fault='synthetic fault',
        invariant='synthetic invariant',
        clients='Python',
        precondition='none',
        verdict=verdict,
        calibrated=False,
        summary='summary',
        duration_s=0.1,
        invariants_ok=True,
        doc_limit_ref=doc_limit_ref,
    )


def test_verdict_enum_covers_all_six_rubric_states() -> None:
    expected = {'GREEN', 'AMBER', 'RED', 'INCONCLUSIVE', 'SETUP_FAILED', 'NOT_EXERCISED'}
    assert {v.value for v in Verdict} == expected


def test_amber_requires_cited_doc_limit_ref(tmp_path: Path) -> None:
    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')

    with pytest.raises(ValueError, match='doc_limit_ref'):
        reporter.record(_make_record(verdict=Verdict.AMBER, doc_limit_ref=None))

    with pytest.raises(ValueError, match='doc_limit_ref'):
        reporter.record(_make_record(verdict=Verdict.AMBER, doc_limit_ref='   '))

    valid_amber = _make_record(
        verdict=Verdict.AMBER,
        doc_limit_ref='website/src/content/docs/workers/heartbeats-recovery.md:78',
    )
    reporter.record(valid_amber)
    report_md = (tmp_path / 'report.md').read_text(encoding='utf-8')
    assert '**AMBER**' in report_md
    assert 'website/src/content/docs/workers/heartbeats-recovery.md:78' in report_md


def test_not_exercised_records_cleanly(tmp_path: Path) -> None:
    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    rec = _make_record(verdict=Verdict.NOT_EXERCISED)
    validate_row_record(rec)
    reporter.record(rec)
    assert '**NOT_EXERCISED**' in (tmp_path / 'report.md').read_text(encoding='utf-8')
    assert '"verdict": "NOT_EXERCISED"' in (tmp_path / 'report.json').read_text(encoding='utf-8')


def test_invariant_5_documented_exit_code_set_and_injected_sigkill() -> None:
    assert DOCUMENTED_WORKER_EXIT_CODES == frozenset({0, 1, 2, 77, 79, 82})

    valid = [
        WorkerExitObservation('worker', code, ExitExpectation.DOCUMENTED)
        for code in sorted(DOCUMENTED_WORKER_EXIT_CODES)
    ] + [
        WorkerExitObservation('worker', 137, ExitExpectation.INJECTED_SIGKILL),
    ]
    assert check_worker_exits(valid) == []

    for bad_code in (3, 42, 134, 137, 139):
        violations = check_worker_exits(
            [WorkerExitObservation('worker', bad_code, ExitExpectation.DOCUMENTED)],
        )
        assert len(violations) == 1
        assert 'INV-5' in violations[0]

    bad_kill = check_worker_exits(
        [WorkerExitObservation('worker', 1, ExitExpectation.INJECTED_SIGKILL)],
    )
    assert len(bad_kill) == 1
    assert '137' in bad_kill[0]


def test_no_log_string_verdicts_or_custom_snapshot_decoders_in_tier1() -> None:
    for test_file in sorted(TESTS_DIR.glob('test_l*.py')):
        text = test_file.read_text(encoding='utf-8')
        assert '.logs(' not in text, (
            f'{test_file.name} reads container logs; verdicts must use external observables only'
        )

    for py_file in sorted(TIER1_DIR.rglob('*.py')):
        if py_file.name == Path(__file__).name:
            continue
        text = py_file.read_text(encoding='utf-8')
        assert 'decode_attempt_snapshot' not in text, (
            f'{py_file} defines or imports custom decode_attempt_snapshot; use horsies.monitoring'
        )
        assert 'wait_for_tasks_terminal' not in text, (
            f'{py_file} references wait_for_tasks_terminal; use public handle/monitoring APIs'
        )
        assert 'wait_for_workflows_terminal' not in text, (
            f'{py_file} references wait_for_workflows_terminal; use public handle/monitoring APIs'
        )
