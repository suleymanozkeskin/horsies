"""The evidence of the guarantees page: which results prove a claim, and what the program refuses."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Final

import pytest

from faults.evidence.claims import Claim, Claims, ClaimsUnreadable, FaultClaim, load_claims
from faults.evidence.cli import CLAIMS, MANIFEST, main
from faults.evidence.judge import NoResult, NotInManifest, NotPassed, Problem, WrongClient, problem_text, problems
from faults.evidence.page import BlocksDiffer, write_page
from faults.evidence.results import (
    CommitsDiffer,
    CommitUnknown,
    NoReport,
    ReportUnreadable,
    Results,
    RunFacts,
    collect,
    load_results,
    results_text,
)
from faults.runner.manifest import load_manifest
from faults.runner.model import CellKind, ClientKind, Err, Manifest, ManifestEntry, Ok, RunnerKind, Verdict

COMMIT: Final = 'a1' * 20
TEST: Final = 'a.py::test_a'
RUN: Final = RunFacts(source='https://ci/runs/7', profile='default-bounds', date='2026-12-29')
PAGE: Final = '\n'.join(
    f'## {name}\n\n<!-- evidence: {name} -->\nold\n<!-- evidence end -->\n\nby hand'
    for name in ('run', 'claims Tasks', 'proofs', 'faults Outage', 'manifest')
)


def _entry(proof: str, runner: RunnerKind, client: ClientKind = ClientKind.PYTHON, *, amber_allowed: bool = False) -> ManifestEntry:
    return ManifestEntry(
        cell='L2/a', guarantee='L2', client=client, runner=runner, id=proof, requires=(), kind=CellKind.LINK, amber_allowed=amber_allowed,
    )


def _manifest(*, amber_allowed: bool = False) -> Manifest:
    entries = (
        _entry(TEST, RunnerKind.PYTEST),
        _entry('core --exact a', RunnerKind.CARGO, ClientKind.CORE),
        _entry('rust --exact a', RunnerKind.CARGO, ClientKind.RUST),
        _entry('L1-refuse', RunnerKind.HARNESS_ROW, amber_allowed=amber_allowed),
    )
    return Manifest(version=1, guarantees=('L2',), entries=entries)


def _claims(proof: str = TEST, row: str = 'L1-refuse', not_covered: str = '') -> Claims:
    claim = Claim('kept', 'Tasks', ('L2',), 'It is kept.', 'None.', not_covered, {ClientKind.PYTHON: (proof,)})
    return Claims(claims=(claim,), faults=(FaultClaim('Outage', 'The database stops', 'Stored once', (row,)),))


def _results(test: Verdict = Verdict.GREEN, **row: Verdict) -> Results:
    by_profile = {name.replace('_', '-'): verdict for name, verdict in row.items()} or {'default-bounds': Verdict.GREEN}
    return Results(COMMIT, (RUN,), {TEST: {'fast': test}, 'L1-refuse': by_profile})


def _report(path: Path, commit: str, verdict: str = 'GREEN', profile: str = 'fast') -> Path:
    entries = [{'id': TEST, 'verdict': verdict}]
    path.write_text(json.dumps({'run_id': path.stem, 'git_sha': commit, 'profile': profile, 'started_at': '2026-12-29T01', 'entries': entries}))
    return path


@pytest.mark.parametrize(
    ('results', 'expected'),
    [
        (_results(), ()),
        (_results(Verdict.RED), (NotPassed('kept', TEST, 'fast', Verdict.RED),)),
        (_results(Verdict.SETUP_FAILED), (NotPassed('kept', TEST, 'fast', Verdict.SETUP_FAILED),)),
        (_results(Verdict.NOT_EXERCISED), (NoResult('kept', TEST),)),
        (_results(Verdict.INCONCLUSIVE), (NoResult('kept', TEST),)),
        (_results(fast=Verdict.GREEN), (NoResult('Outage', 'L1-refuse'),)),
        (_results(default_bounds=Verdict.GREEN, fast=Verdict.INCONCLUSIVE), ()),
        (_results(default_bounds=Verdict.GREEN, fast=Verdict.RED), (NotPassed('Outage', 'L1-refuse', 'fast', Verdict.RED),)),
        (_results(default_bounds=Verdict.AMBER), (NotPassed('Outage', 'L1-refuse', 'default-bounds', Verdict.AMBER),)),
        (Results(COMMIT, (RUN,), {}), (NoResult('kept', TEST), NoResult('Outage', 'L1-refuse'))),
    ],
)
def test_only_a_passed_proof_proves_a_claim(results: Results, expected: tuple[Problem, ...]) -> None:
    assert problems(_claims(), _manifest(), results) == expected


def test_amber_passes_only_where_the_manifest_allows_it_and_the_page_says_amber() -> None:
    manifest, results = _manifest(amber_allowed=True), _results(default_bounds=Verdict.AMBER)
    assert problems(_claims(), manifest, results) == ()
    written = write_page(PAGE, _claims(), manifest, results)
    assert isinstance(written, Ok) and '`L1-refuse` (`AMBER`)' in written.value


def test_a_claim_names_an_entry_of_its_client_or_of_the_core() -> None:
    green = Results(COMMIT, (RUN,), {name: {'default-bounds': Verdict.GREEN} for name in ('core --exact a', 'rust --exact a', 'L1-refuse')})
    assert problems(_claims('core --exact a'), _manifest(), green) == ()
    assert problems(_claims('rust --exact a'), _manifest(), green) == (WrongClient('kept', 'rust --exact a', 'python'),)
    assert problems(_claims('gone.py::test_a', 'L9'), _manifest(), green) == (
        NotInManifest('kept', 'gone.py::test_a'),
        NotInManifest('Outage', 'L9'),
    )


@pytest.mark.parametrize('problem', [NotInManifest('c', 'p'), WrongClient('c', 'p', 'rust'), NoResult('c', 'p'), NotPassed('c', 'p', 'fast', Verdict.RED)])
def test_each_problem_names_the_claim_and_the_proof(problem: Problem) -> None:
    assert problem_text(problem).startswith('c: p ')


def test_reports_of_one_commit_join_and_the_worse_result_stays(tmp_path: Path) -> None:
    green, red = _report(tmp_path / 'green.json', COMMIT[:12]), _report(tmp_path / 'red.json', COMMIT, 'RED')
    joined = collect([green, red])
    assert isinstance(joined, Ok)
    assert joined.value.commit == COMMIT
    assert joined.value.verdicts == {TEST: {'fast': Verdict.RED}}
    assert len(joined.value.runs) == 2
    stored = tmp_path / 'results.json'
    stored.write_text(results_text(joined.value))
    assert load_results(stored) == joined


def test_collect_reads_the_report_of_the_fault_jobs(tmp_path: Path) -> None:
    path = tmp_path / 'report.json'
    rows = [{'row': 'L4', 'verdict': 'GREEN'}]
    path.write_text(json.dumps({'git_sha': COMMIT, 'ci_run_url': RUN.source, 'profile': RUN.profile, 'started_at': '2026-12-29T01', 'rows': rows}))
    assert collect([path]) == Ok(Results(COMMIT, (RUN,), {'L4': {'default-bounds': Verdict.GREEN}}))


def test_collect_refuses_what_is_not_one_commit(tmp_path: Path) -> None:
    first, other = _report(tmp_path / 'first.json', COMMIT), _report(tmp_path / 'other.json', 'b2' * 6)
    unknown, bad = _report(tmp_path / 'unknown.json', 'unknown'), tmp_path / 'bad.json'
    bad.write_text('{"rows": 1}')
    assert collect([]) == Err(NoReport())
    assert collect([first, other]) == Err(CommitsDiffer(str(first), COMMIT, str(other), 'b2' * 6))
    assert collect([first, unknown]) == Err(CommitUnknown(str(unknown), 'unknown'))
    for path in (bad, tmp_path / 'missing.json'):
        refused = collect([path])
        assert isinstance(refused, Err) and isinstance(refused.error, ReportUnreadable)


def test_the_results_file_of_another_version_is_refused(tmp_path: Path) -> None:
    path = tmp_path / 'results.json'
    path.write_text('{"version": 2}')
    refused = load_results(path)
    assert isinstance(refused, Err) and 'version 2' in refused.error.cause


def test_the_page_keeps_the_text_by_hand_and_a_second_write_changes_nothing() -> None:
    written = write_page(PAGE, _claims(not_covered='A power cut.'), _manifest(), _results())
    assert isinstance(written, Ok)
    page = written.value
    assert 'old' not in page and page.count('by hand') == 5
    assert COMMIT in page and '[7](https://ci/runs/7)' in page and f'- `{TEST}`: passed' in page
    assert 'Partly proven. Tests: Python 1 ([index](#proof-kept)). No proof: TypeScript, Rust. | A power cut. |' in page
    assert write_page(page, _claims(not_covered='A power cut.'), _manifest(), _results()) == written


def test_the_page_and_the_claims_have_the_same_blocks() -> None:
    page = PAGE.replace('claims Tasks -->', 'claims Other -->')
    assert write_page(page, _claims(), _manifest(), _results()) == Err(BlocksDiffer(('claims Tasks',), ('claims Other',)))


@pytest.mark.parametrize(
    'text',
    [
        'fault = []',
        'fault = []\n[[claim]]\nid = "a"\narea = "b"\npromises = []\nguarantee = "c"\nprecondition = "d"\nnot_covered = ""\nproofs.python = []\n',
        'fault = []\n[[claim]]\nid = "a"\nstatus = "Proven"\n',
        'claim = []\n[[fault]]\nsection = "a"\nfault = "b"\nresult = "c"\nrows = []\n',
    ],
)
def test_a_claims_file_with_a_missing_or_unknown_part_is_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / 'claims.toml'
    path.write_text(text)
    refused = load_claims(path)
    assert isinstance(refused, Err) and isinstance(refused.error, ClaimsUnreadable)


def test_the_claims_of_the_page_name_entries_of_the_manifest_and_active_promises() -> None:
    claims, manifest = load_claims(CLAIMS), load_manifest(MANIFEST)
    assert isinstance(claims, Ok) and isinstance(manifest, Ok)
    green = {entry.id: {'default-bounds': Verdict.GREEN} for entry in manifest.value.entries}
    assert problems(claims.value, manifest.value, Results(COMMIT, (RUN,), green)) == ()
    promises = tomllib.loads((CLAIMS.parent / 'promises.toml').read_text(encoding='utf-8'))['promises']
    active = {promise['id'] for promise in promises if promise['status'] != 'retired'}
    assert {name for claim in claims.value.claims for name in claim.promises} <= active


def test_a_refused_write_leaves_the_page_as_it_was(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    page, results = tmp_path / 'page.md', tmp_path / 'results.json'
    page.write_text(PAGE)
    results.write_text(results_text(Results(COMMIT, (RUN,), {})))
    assert main(['write', '--page', str(page), '--results', str(results)]) == 1
    assert page.read_text() == PAGE
    assert 'has no result' in capsys.readouterr().err
