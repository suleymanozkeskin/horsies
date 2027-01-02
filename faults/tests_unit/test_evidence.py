"""The evidence of the guarantees page: which results prove a claim, and what the program refuses."""

from __future__ import annotations

import json
import subprocess
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Final

import pytest

from faults.evidence.claims import Claim, Claims, ClaimsUnreadable, ClientProof, FaultClaim, RowId, TestId, load_claims
from faults.evidence.cli import CLAIMS, DOCS, MANIFEST, PROMISES, UNPROVEN, main
from faults.evidence.cli import PAGE as REAL_PAGE
from faults.evidence.commit_source import GitFailed, SourceDiffers, compare_source
from faults.evidence.judge import NoResult, NotInManifest, NotPassed, Problem, WrongClient, problem_text, problems
from faults.evidence.page import BlocksDiffer, write_page
from faults.evidence.traceability import (
    AllowlistUnreadable,
    BrokenGuaranteeLink,
    ClaimWithoutPromises,
    DocsUnreadable,
    Promise,
    ReleasedPromiseUnclaimed,
    StaleAllowlistEntry,
    TraceProblem,
    UnknownClaimPromise,
    UnprovenEntry,
    doc_guarantee_links,
    load_promises,
    load_unproven,
    trace_problem_text,
    trace_problems,
)
from faults.evidence.results import (
    CommitsDiffer,
    CommitUnknown,
    NoReport,
    NotOfItsCommit,
    ReportUnreadable,
    Results,
    RunFacts,
    collect,
    load_results,
    results_text,
)
from faults.runner.manifest import load_manifest
from faults.runner.source import read_source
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
    claim = Claim('kept', 'Tasks', ('L2',), 'It is kept.', 'None.', {ClientKind.PYTHON: ClientProof((TestId(proof),), not_covered=not_covered)})
    return Claims(claims=(claim,), faults=(FaultClaim('Outage', 'The database stops', 'Stored once', (RowId(row),)),))


def _results(test: Verdict = Verdict.GREEN, **row: Verdict) -> Results:
    by_profile = {name.replace('_', '-'): verdict for name, verdict in row.items()} or {'default-bounds': Verdict.GREEN}
    return Results(COMMIT, (RUN,), {TEST: {'fast': test}, 'L1-refuse': by_profile})


def _report(path: Path, commit: str, verdict: str = 'GREEN', profile: str = 'fast', source: Mapping[str, str] | None = None) -> Path:
    entries = [{'id': TEST, 'verdict': verdict}]
    facts = {'run_id': path.stem, 'git_sha': commit, 'profile': profile, 'started_at': '2026-12-29T01', 'source': source or {}}
    path.write_text(json.dumps({**facts, 'entries': entries}))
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


@pytest.fixture
def repository(tmp_path: Path) -> tuple[Path, str]:
    """A repository with one commit, and the id of the commit."""
    root = tmp_path / 'repository'
    (root / 'core').mkdir(parents=True)
    (root / 'core' / 'a.rs').write_text('fn a() {}')
    (root / 'core' / 'link.rs').symlink_to('a.rs')
    (root / 'Cargo.lock').write_text('locked')
    (root / '.gitignore').write_text('*.so\n')
    _git(root, 'init', '-q')
    _git(root, 'add', '.')
    _git(root, '-c', 'user.name=t', '-c', 'user.email=t@t', '-c', 'commit.gpgsign=false', 'commit', '-q', '-m', 'first')
    return root, _git(root, 'rev-parse', 'HEAD').strip()


def _git(root: Path, *arguments: str) -> str:
    return subprocess.run(['git', *arguments], cwd=root, check=True, capture_output=True, text=True).stdout


def test_reports_of_one_commit_join_and_the_worse_result_stays(tmp_path: Path, repository: tuple[Path, str]) -> None:
    root, commit = repository
    source = read_source(root)
    green = _report(tmp_path / 'green.json', commit[:12], source=source)
    red = _report(tmp_path / 'red.json', commit, 'RED', source=source)
    joined = collect([green, red], root)
    assert isinstance(joined, Ok)
    assert joined.value.commit == commit
    assert joined.value.verdicts == {TEST: {'fast': Verdict.RED}}
    assert len(joined.value.runs) == 2
    stored = tmp_path / 'results.json'
    stored.write_text(results_text(joined.value))
    assert load_results(stored) == joined


def test_the_recorded_source_is_the_tree_of_the_commit_beside_ignored_build_outputs(repository: tuple[Path, str]) -> None:
    root, commit = repository
    (root / 'core' / '_core.so').write_text('built')
    (root / 'core' / 'target').mkdir()
    (root / 'core' / 'target' / 'b.rs').write_text('built')
    (root / 'faults' / 'tier2' / 'out' / 'run').mkdir(parents=True)
    (root / 'faults' / 'tier2' / 'out' / 'run' / 'report.json').write_text('a run writes its report here')
    assert set(read_source(root)) == {'Cargo.lock', 'core/a.rs', 'core/link.rs', 'core/_core.so'}
    assert compare_source(root, commit, read_source(root)) == Ok(None)


def test_a_run_of_another_source_is_refused_with_its_files(tmp_path: Path, repository: tuple[Path, str]) -> None:
    root, commit = repository
    (root / 'core' / 'a.rs').write_text('fn b() {}')
    (root / 'Cargo.lock').write_text('other')
    (root / 'core' / 'link.rs').unlink()
    (root / 'core' / 'new.rs').write_text('')
    report = _report(tmp_path / 'report.json', commit, source=read_source(root))
    differs = SourceDiffers(changed=('Cargo.lock', 'core/a.rs'), missing=('core/link.rs',), added=('core/new.rs',))
    assert collect([report], root) == Err(NotOfItsCommit(str(report), commit, differs))


def test_a_commit_that_the_repository_does_not_have_is_refused(tmp_path: Path, repository: tuple[Path, str]) -> None:
    report = _report(tmp_path / 'report.json', COMMIT)
    refused = collect([report], repository[0])
    assert isinstance(refused, Err) and isinstance(refused.error, NotOfItsCommit) and isinstance(refused.error.cause, GitFailed)


def test_collect_reads_the_report_of_the_fault_jobs(tmp_path: Path) -> None:
    path = tmp_path / 'report.json'
    rows = [{'row': 'L4', 'verdict': 'GREEN'}]
    path.write_text(json.dumps({'git_sha': COMMIT, 'ci_run_url': RUN.source, 'profile': RUN.profile, 'started_at': '2026-12-29T01', 'rows': rows}))
    assert collect([path], tmp_path) == Ok(Results(COMMIT, (RUN,), {'L4': {'default-bounds': Verdict.GREEN}}))


def test_collect_refuses_what_is_not_one_commit(tmp_path: Path, repository: tuple[Path, str]) -> None:
    root, commit = repository
    first, other = _report(tmp_path / 'first.json', commit, source=read_source(root)), _report(tmp_path / 'other.json', 'b2' * 6)
    unknown, bad = _report(tmp_path / 'unknown.json', 'unknown'), tmp_path / 'bad.json'
    bad.write_text('{"rows": 1}')
    assert collect([], root) == Err(NoReport())
    assert collect([first, other], root) == Err(CommitsDiffer(str(first), commit, str(other), 'b2' * 6))
    assert collect([first, unknown], root) == Err(CommitUnknown(str(unknown), 'unknown'))
    for path in (bad, tmp_path / 'missing.json'):
        refused = collect([path], root)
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
    assert 'Python: partly proven, 1 test. TypeScript: no proof. Rust: no proof. [Index](#proof-kept) | A power cut. |' in page
    assert write_page(page, _claims(not_covered='A power cut.'), _manifest(), _results()) == written


def test_a_proof_of_the_engine_counts_for_each_client() -> None:
    engine = ClientProof((TestId('core --exact a'),), not_covered='')
    kept = Claim('kept', 'Tasks', ('L2',), 'It is kept.', 'None.', {ClientKind.CORE: engine, ClientKind.PYTHON: ClientProof((TestId(TEST),), not_covered='A power cut.')})
    claims = Claims(claims=(kept,), faults=_claims().faults)
    results = Results(COMMIT, (RUN,), {**_results().verdicts, 'core --exact a': {'fast': Verdict.GREEN}})
    assert problems(claims, _manifest(), results) == ()
    written = write_page(PAGE, claims, _manifest(), results)
    assert isinstance(written, Ok)
    assert 'Engine (all clients): proven, 1 test. Python: partly proven, 1 test. [Index](#proof-kept) | Python: A power cut. |' in written.value


def test_a_claim_of_the_engine_names_only_tests_of_the_core() -> None:
    kept = Claim('kept', 'Tasks', ('L2',), 'It is kept.', 'None.', {ClientKind.CORE: ClientProof((TestId(TEST),), not_covered='')})
    assert problems(Claims(claims=(kept,), faults=()), _manifest(), _results()) == (WrongClient('kept', TEST, 'core'),)


def test_the_page_and_the_claims_have_the_same_blocks() -> None:
    page = PAGE.replace('claims Tasks -->', 'claims Other -->')
    assert write_page(page, _claims(), _manifest(), _results()) == Err(BlocksDiffer(('claims Tasks',), ('claims Other',)))


@pytest.mark.parametrize(
    'text',
    [
        'fault = []',
        'fault = []\n[[claim]]\nid = "a"\narea = "b"\npromises = []\nguarantee = "c"\nprecondition = "d"\npython.tests = []\npython.not_covered = ""\n',
        'fault = []\n[[claim]]\nid = "a"\narea = "b"\npromises = []\nguarantee = "c"\nprecondition = "d"\npython.rows = []\npython.not_covered = ""\n',
        'fault = []\n[[claim]]\nid = "a"\narea = "b"\npromises = []\nguarantee = "c"\nprecondition = "d"\npython.not_covered = ""\n',
        'fault = []\n[[claim]]\nid = "a"\nstatus = "Proven"\n',
        'claim = []\n[[fault]]\nsection = "a"\nfault = "b"\nresult = "c"\nrows = []\n',
    ],
)
def test_a_claims_file_with_a_missing_or_unknown_part_is_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / 'claims.toml'
    path.write_text(text)
    refused = load_claims(path, _manifest())
    assert isinstance(refused, Err) and isinstance(refused.error, ClaimsUnreadable)


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        (
            'fault = []\n[[claim]]\nid = "kept"\narea = "Tasks"\npromises = ["L2"]\nguarantee = "g"\nprecondition = "None."\npython.tests = ["L1-refuse"]\npython.not_covered = ""\n',
            'kept: python.tests holds fault row L1-refuse',
        ),
        (
            f'fault = []\n[[claim]]\nid = "kept"\narea = "Tasks"\npromises = ["L2"]\nguarantee = "g"\nprecondition = "None."\npython.rows = ["{TEST}"]\npython.not_covered = ""\n',
            f'kept: python.rows holds test {TEST}',
        ),
        (
            f'claim = []\n[[fault]]\nsection = "Outage"\nfault = "f"\nresult = "r"\nrows = ["{TEST}"]\n',
            f'Outage: rows holds test {TEST}',
        ),
    ],
)
def test_a_proof_in_a_list_of_the_other_kind_is_refused(tmp_path: Path, text: str, expected: str) -> None:
    path = tmp_path / 'claims.toml'
    path.write_text(text)
    refused = load_claims(path, _manifest())
    assert isinstance(refused, Err) and isinstance(refused.error, ClaimsUnreadable)
    assert expected in refused.error.cause


def test_a_claim_with_only_a_fault_row_passes_and_writes_to_the_page() -> None:
    claim = Claim('kept', 'Tasks', ('L2',), 'It is kept.', 'None.', {ClientKind.PYTHON: ClientProof(rows=(RowId('L1-refuse'),), not_covered='')})
    claims = Claims(claims=(claim,), faults=(FaultClaim('Outage', 'The database stops', 'Stored once', (RowId('L1-refuse'),)),))
    assert problems(claims, _manifest(), _results()) == ()
    written = write_page(PAGE, claims, _manifest(), _results())
    assert isinstance(written, Ok)
    assert 'Python: proven, 1 test.' in written.value
    assert '- `L1-refuse`: passed' in written.value


def test_the_claims_of_the_page_name_entries_of_the_manifest_and_active_promises() -> None:
    manifest = load_manifest(MANIFEST)
    assert isinstance(manifest, Ok)
    claims = load_claims(CLAIMS, manifest.value)
    assert isinstance(claims, Ok)
    tests = {proof for claim in claims.value.claims for of_client in claim.proofs.values() for proof in of_client.tests}
    rows = {proof for claim in claims.value.claims for of_client in claim.proofs.values() for proof in of_client.rows} | {
        row for fault in claims.value.faults for row in fault.rows
    }
    assert (len(tests), len(rows), len(tests | rows)) == (246, 32, 278)
    green = {entry.id: {'default-bounds': Verdict.GREEN} for entry in manifest.value.entries}
    assert problems(claims.value, manifest.value, Results(COMMIT, (RUN,), green)) == ()
    promises = tomllib.loads((CLAIMS.parent / 'promises.toml').read_text(encoding='utf-8'))['promises']
    active = {promise['id'] for promise in promises if promise['status'] != 'retired'}
    assert {name for claim in claims.value.claims for name in claim.promises} <= active


def test_the_guarantees_page_has_the_blocks_of_its_claims() -> None:
    manifest = load_manifest(MANIFEST)
    assert isinstance(manifest, Ok)
    claims = load_claims(CLAIMS, manifest.value)
    assert isinstance(claims, Ok)
    green = {entry.id: {'default-bounds': Verdict.GREEN} for entry in manifest.value.entries}
    results = Results(COMMIT, (RUN,), green)
    written = write_page(REAL_PAGE.read_text(encoding='utf-8'), claims.value, manifest.value, results)
    assert isinstance(written, Ok), written
    assert write_page(written.value, claims.value, manifest.value, results) == written


def test_a_refused_write_leaves_the_page_as_it_was(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    page, results = tmp_path / 'page.md', tmp_path / 'results.json'
    page.write_text(PAGE)
    results.write_text(results_text(Results(COMMIT, (RUN,), {})))
    assert main(['write', '--page', str(page), '--results', str(results)]) == 1
    assert page.read_text() == PAGE
    assert 'has no result' in capsys.readouterr().err


def test_a_claim_with_no_promise_is_refused_by_load_claims_and_trace_problems(tmp_path: Path) -> None:
    path = tmp_path / 'claims.toml'
    path.write_text(
        'fault = []\n[[claim]]\nid = "a"\narea = "b"\npromises = []\nguarantee = "c"\nprecondition = "d"\n'
        'python.tests = ["t"]\npython.not_covered = ""\n',
    )
    refused = load_claims(path, _manifest())
    assert isinstance(refused, Err) and isinstance(refused.error, ClaimsUnreadable)
    empty = Claim('a', 'b', (), 'c', 'd', {ClientKind.PYTHON: ClientProof((TestId(TEST),), not_covered='')})
    assert trace_problems((), Claims((empty,), ()), (), (), _manifest()) == (ClaimWithoutPromises('a'),)


def test_duplicate_promise_ids_in_one_claim_are_refused(tmp_path: Path) -> None:
    path = tmp_path / 'claims.toml'
    path.write_text(
        'fault = []\n[[claim]]\nid = "a"\narea = "b"\npromises = ["L2", "L2"]\nguarantee = "c"\nprecondition = "d"\n'
        'python.tests = ["t"]\npython.not_covered = ""\n',
    )
    refused = load_claims(path, _manifest())
    assert isinstance(refused, Err) and isinstance(refused.error, ClaimsUnreadable)


def test_a_released_promise_needs_a_claim_or_allowlist_entry_while_a_planned_one_does_not() -> None:
    claims = _claims()
    planned = (Promise('L2', 'released'), Promise('D01p', 'planned'))
    assert trace_problems(planned, claims, (), (), _manifest()) == ()
    newly_released = (Promise('L2', 'released'), Promise('D01p', 'released'))
    assert trace_problems(newly_released, claims, (), (), _manifest()) == (ReleasedPromiseUnclaimed('D01p'),)
    listed = (UnprovenEntry('D01p', 'Not yet on the page.', 'no issue yet'),)
    assert trace_problems(newly_released, claims, listed, (), _manifest()) == ()


def test_stale_allowlist_entries_are_refused() -> None:
    claims = _claims()
    manifest = Manifest(
        version=1,
        guarantees=('L2', 'L10', 'P13'),
        entries=(
            _entry(TEST, RunnerKind.PYTEST),
            ManifestEntry(
                cell='L10/gil', guarantee='L10', client=ClientKind.PYTHON, runner=RunnerKind.PYTEST, id=TEST, requires=(), kind=CellKind.LINK,
            ),
            ManifestEntry(
                cell='P13/row',
                guarantee='P13',
                client=ClientKind.PYTHON,
                runner=RunnerKind.HARNESS_ROW,
                id='L1-refuse',
                requires=(),
                kind=CellKind.ROW,
            ),
        ),
    )
    promises = (Promise('L2', 'released'), Promise('L10', 'released'), Promise('P13', 'released'), Promise('D01p', 'planned'), Promise('R9', 'retired'))
    stale = (
        UnprovenEntry('L2', 'Already claimed.', 'no issue yet'),
        UnprovenEntry('L10', 'Evidenced by a claim test.', 'no issue yet'),
        UnprovenEntry('P13', 'Evidenced by a fault row.', 'no issue yet'),
        UnprovenEntry('D01p', 'Still planned.', 'no issue yet'),
        UnprovenEntry('R9', 'Already retired.', 'no issue yet'),
        UnprovenEntry('Z9', 'Does not exist.', 'no issue yet'),
    )
    assert trace_problems(promises, claims, stale, (), manifest) == (
        StaleAllowlistEntry('L2', 'already claimed in guarantees.toml'),
        StaleAllowlistEntry('L10', 'already evidenced via manifest.toml in guarantees.toml'),
        StaleAllowlistEntry('P13', 'already evidenced via manifest.toml in guarantees.toml'),
        StaleAllowlistEntry('D01p', 'status is planned, not released'),
        StaleAllowlistEntry('R9', 'status is retired, not released'),
        StaleAllowlistEntry('Z9', 'not in promises.toml'),
    )


def test_unknown_or_retired_claim_promise_is_refused_without_requiring_a_manifest_entry_of_its_own() -> None:
    promises = (Promise('L2', 'released'), Promise('R9', 'retired'))
    ok_claim = Claim('kept', 'Tasks', ('L2',), 'g', 'p', {ClientKind.PYTHON: ClientProof((TestId(TEST),), not_covered='')})
    assert trace_problems(promises, Claims((ok_claim,), ()), (), (), _manifest()) == ()
    bad_claim = Claim('bad', 'Tasks', ('Z9', 'R9'), 'g', 'p', {ClientKind.PYTHON: ClientProof((TestId(TEST),), not_covered='')})
    assert trace_problems(promises, Claims((ok_claim, bad_claim), ()), (), (), _manifest()) == (
        UnknownClaimPromise('bad', 'Z9'),
        UnknownClaimPromise('bad', 'R9'),
    )


@pytest.mark.parametrize(
    'text',
    [
        '[[unproven]]\nid = "S1"\nreason = "missing issue"\n',
        '[[unproven]]\nid = "S1"\nissue = "no issue yet"\n',
        '[[unproven]]\nid = "S1"\nreason = "   "\nissue = "no issue yet"\n',
        '[[unproven]]\nid = "S1"\nreason = "why"\nissue = ""\n',
        '[[unproven]]\nid = "S1"\nreason = "why"\nissue = "no issue yet"\nextra = "no"\n',
        '[[unproven]]\nid = "S1"\nreason = "why"\nissue = "no issue yet"\n[[unproven]]\nid = "S1"\nreason = "again"\nissue = "no issue yet"\n',
    ],
)
def test_an_allowlist_entry_without_reason_and_issue_or_with_bad_shape_is_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / 'unproven.toml'
    path.write_text(text)
    refused = load_unproven(path)
    assert isinstance(refused, Err) and isinstance(refused.error, AllowlistUnreadable)


def test_a_broken_guarantee_doc_link_is_refused_and_changelog_is_skipped(tmp_path: Path) -> None:
    (tmp_path / 'changelog.md').write_text('[old](#guarantee-gone)')
    (tmp_path / 'guide.md').write_text(
        '[good](#guarantee-kept) [suffix](#guarantee-kept_v2) [camel](#guarantee-keptV2) '
        '[upper](#guarantee-Kept) [cap](#Guarantee-kept) [under](#guarantee-_kept) [empty](#guarantee-)',
    )
    links = doc_guarantee_links(tmp_path)
    assert isinstance(links, Ok)
    assert links.value == (
        ('guide.md', 'guarantee-kept'),
        ('guide.md', 'guarantee-kept_v2'),
        ('guide.md', 'guarantee-keptV2'),
        ('guide.md', 'guarantee-Kept'),
        ('guide.md', 'Guarantee-kept'),
        ('guide.md', 'guarantee-_kept'),
        ('guide.md', 'guarantee-'),
    )
    assert trace_problems((Promise('L2', 'released'),), _claims(), (), links.value, _manifest()) == (
        BrokenGuaranteeLink('guide.md', 'guarantee-kept_v2'),
        BrokenGuaranteeLink('guide.md', 'guarantee-keptV2'),
        BrokenGuaranteeLink('guide.md', 'guarantee-Kept'),
        BrokenGuaranteeLink('guide.md', 'Guarantee-kept'),
        BrokenGuaranteeLink('guide.md', 'guarantee-_kept'),
        BrokenGuaranteeLink('guide.md', 'guarantee-'),
    )


def test_missing_empty_and_unreadable_docs_directories_are_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    missing = tmp_path / 'no-such-docs'
    refused = doc_guarantee_links(missing)
    assert isinstance(refused, Err) and isinstance(refused.error, DocsUnreadable)
    assert main(['write', '--check', '--docs', str(missing)]) == 1
    assert 'directory does not exist' in capsys.readouterr().err

    empty = tmp_path / 'empty-docs'
    empty.mkdir()
    refused_empty = doc_guarantee_links(empty)
    assert isinstance(refused_empty, Err) and isinstance(refused_empty.error, DocsUnreadable)
    assert 'no markdown files found' in refused_empty.error.cause

    changelog_only = tmp_path / 'changelog-only-docs'
    changelog_only.mkdir()
    (changelog_only / 'changelog.md').write_text('[old](#guarantee-gone)')
    refused_changelog = doc_guarantee_links(changelog_only)
    assert isinstance(refused_changelog, Err) and isinstance(refused_changelog.error, DocsUnreadable)
    assert 'no markdown files found' in refused_changelog.error.cause


def test_unreadable_docs_subdir_and_parent_are_refused(tmp_path: Path) -> None:
    import os

    if os.geteuid() == 0:
        pytest.skip('root ignores directory mode bits')
    root = tmp_path / 'docs'
    sub = root / 'concepts'
    sub.mkdir(parents=True)
    (root / 'index.md').write_text('[ok](#guarantee-kept)')
    (sub / 'bad.md').write_text('[bad](#guarantee-gone)')
    sub.chmod(0)
    try:
        refused = doc_guarantee_links(root)
        assert isinstance(refused, Err) and isinstance(refused.error, DocsUnreadable)
    finally:
        sub.chmod(0o755)
    parent = tmp_path / 'locked'
    nested = parent / 'docs'
    nested.mkdir(parents=True)
    (nested / 'index.md').write_text('[ok](#guarantee-kept)')
    parent.chmod(0)
    try:
        refused_parent = doc_guarantee_links(nested)
        assert isinstance(refused_parent, Err) and isinstance(refused_parent.error, DocsUnreadable)
    finally:
        parent.chmod(0o755)


def test_cli_refuses_a_broken_guarantee_link(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    docs = tmp_path / 'docs'
    docs.mkdir()
    (docs / 'guide.md').write_text('[bad](#guarantee-does-not-exist)')
    assert main(['write', '--check', '--docs', str(docs)]) == 1
    assert 'promise traceability problems' in capsys.readouterr().err


@pytest.mark.parametrize(
    'problem',
    [
        ReleasedPromiseUnclaimed('S1'),
        StaleAllowlistEntry('S1', 'why'),
        UnknownClaimPromise('c', 'Z9'),
        ClaimWithoutPromises('c'),
        BrokenGuaranteeLink('a.md', 'gone'),
    ],
)
def test_each_trace_problem_formats_a_non_empty_message(problem: TraceProblem) -> None:
    assert trace_problem_text(problem)


def test_the_repository_promises_and_doc_links_trace_cleanly() -> None:
    manifest = load_manifest(MANIFEST)
    assert isinstance(manifest, Ok)
    promises, claims, unproven, links = (
        load_promises(PROMISES),
        load_claims(CLAIMS, manifest.value),
        load_unproven(UNPROVEN),
        doc_guarantee_links(DOCS),
    )
    assert isinstance(promises, Ok) and isinstance(claims, Ok) and isinstance(unproven, Ok) and isinstance(links, Ok)
    assert trace_problems(promises.value, claims.value, unproven.value, links.value, manifest.value) == ()
