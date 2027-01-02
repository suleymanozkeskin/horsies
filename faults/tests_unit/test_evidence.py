"""The evidence of the guarantees page: which results prove a claim, and what the program refuses."""

from __future__ import annotations

import json
import subprocess
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Final

import pytest

from faults.evidence.claims import Claim, Claims, ClaimsUnreadable, ClientProof, FaultClaim, RowId, TestId, load_claims
from faults.evidence.cli import CLAIMS, MANIFEST, main
from faults.evidence.cli import PAGE as REAL_PAGE
from faults.evidence.commit_source import GitFailed, SourceDiffers, compare_source
from faults.evidence.judge import NoResult, NotInManifest, NotPassed, Problem, WrongClient, problem_text, problems
from faults.evidence.page import BlocksDiffer, write_page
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


def _report(
    path: Path,
    commit: str,
    verdict: str = 'GREEN',
    profile: str = 'fast',
    source: Mapping[str, str] | None = None,
    *,
    started_at: str = '2026-12-29T01',
    entries: Sequence[Mapping[str, str]] | None = None,
    extra: Mapping[str, object] | None = None,
) -> Path:
    facts: dict[str, object] = {
        'run_id': path.stem,
        'git_sha': commit,
        'profile': profile,
        'started_at': started_at,
        'source': source or {},
    }
    if extra:
        facts.update(extra)
    path.write_text(json.dumps({**facts, 'entries': list(entries) if entries is not None else [{'id': TEST, 'verdict': verdict}]}))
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


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        (
            'fault = []\n[[claim]]\nid = "kept"\narea = "Tasks"\npromises = ["L2"]\nguarantee = "g"\nprecondition = "None."\npython.tests = ["B4"]\npython.not_covered = ""\n',
            'kept: python.tests holds unbuilt entry B4',
        ),
        (
            'fault = []\n[[claim]]\nid = "kept"\narea = "Tasks"\npromises = ["L2"]\nguarantee = "g"\nprecondition = "None."\npython.rows = ["B4"]\npython.not_covered = ""\n',
            'kept: python.rows holds unbuilt entry B4',
        ),
        (
            'claim = []\n[[fault]]\nsection = "Outage"\nfault = "f"\nresult = "r"\nrows = ["B4"]\n',
            'Outage: rows holds unbuilt entry B4',
        ),
    ],
)
def test_a_missing_manifest_entry_is_refused_in_claims_and_faults(tmp_path: Path, text: str, expected: str) -> None:
    manifest = Manifest(
        version=1,
        guarantees=('L2',),
        entries=(*_manifest().entries, _entry('B4', RunnerKind.MISSING)),
    )
    path = tmp_path / 'claims.toml'
    path.write_text(text)
    refused = load_claims(path, manifest)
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
    green = {entry.id: {'default-bounds': Verdict.GREEN} for entry in manifest.value.entries if entry.runner is not RunnerKind.MISSING}
    assert problems(claims.value, manifest.value, Results(COMMIT, (RUN,), green)) == ()
    promises = tomllib.loads((CLAIMS.parent / 'promises.toml').read_text(encoding='utf-8'))['promises']
    active = {promise['id'] for promise in promises if promise['status'] != 'retired'}
    assert {name for claim in claims.value.claims for name in claim.promises} <= active


def test_the_guarantees_page_has_the_blocks_of_its_claims() -> None:
    manifest = load_manifest(MANIFEST)
    assert isinstance(manifest, Ok)
    claims = load_claims(CLAIMS, manifest.value)
    assert isinstance(claims, Ok)
    green = {entry.id: {'default-bounds': Verdict.GREEN} for entry in manifest.value.entries if entry.runner is not RunnerKind.MISSING}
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


def test_two_jobs_of_one_github_run_give_one_line_with_one_link(tmp_path: Path, repository: tuple[Path, str]) -> None:
    root, commit = repository
    source = read_source(root)
    url = 'https://github.com/suleymanozkeskin/perennial/actions/runs/42'
    first = _report(
        tmp_path / 'job_python.json',
        commit,
        profile='default-bounds',
        source=source,
        started_at='2027-01-02T23:55:00+00:00',
        extra={'ci_run_url': url, 'runner_image': 'ubuntu24 20261201', 'postgres_version': '18.1', 'build_kind': 'release'},
    )
    second = _report(
        tmp_path / 'job_rust.json',
        commit,
        profile='default-bounds',
        source=source,
        started_at='2027-01-03T00:05:00+00:00',
        entries=[{'id': 'L1-refuse', 'verdict': 'GREEN'}],
        extra={'ci_run_url': url, 'runner_image': 'ubuntu24 20261201', 'postgres_version': '18.1', 'build_kind': 'test'},
    )
    joined = collect([first, second], root)
    assert isinstance(joined, Ok)
    expected_run = RunFacts(
        source=url,
        profile='default-bounds',
        date='2027-01-02',
        runner_image='ubuntu24 20261201',
        postgres_version='18.1',
        build_kind='release, test',
    )
    assert joined.value.runs == (expected_run,)
    stored = tmp_path / 'results.json'
    stored.write_text(results_text(joined.value))
    assert load_results(stored) == joined

    written = write_page(PAGE, _claims(), _manifest(), joined.value)
    assert isinstance(written, Ok)
    run_block = written.value.split('<!-- evidence: run -->', 1)[1].split('<!-- evidence end -->', 1)[0]
    assert run_block.count(f'[42]({url})') == 1
    assert 'faults/run' not in run_block
    assert '| Runner | PostgreSQL | Build |' in run_block
    assert '| ubuntu24 20261201 | 18.1 | release, test |' in run_block


def test_a_report_with_no_ci_facts_still_gives_its_run_id(tmp_path: Path, repository: tuple[Path, str]) -> None:
    root, commit = repository
    report = _report(
        tmp_path / 'local0123456.json',
        commit,
        profile='default-bounds',
        source=read_source(root),
        entries=[{'id': TEST, 'verdict': 'GREEN'}, {'id': 'L1-refuse', 'verdict': 'GREEN'}],
    )
    joined = collect([report], root)
    assert isinstance(joined, Ok)
    assert joined.value.runs == (RunFacts(source='faults/run local0123456', profile='default-bounds', date='2026-12-29'),)
    written = write_page(PAGE, _claims(), _manifest(), joined.value)
    assert isinstance(written, Ok)
    run_block = written.value.split('<!-- evidence: run -->', 1)[1].split('<!-- evidence end -->', 1)[0]
    assert '| `faults/run local0123456` | `default-bounds` | 2026-12-29 |' in run_block
    assert '| Runner |' not in run_block


def test_a_report_with_non_text_run_metadata_is_refused(tmp_path: Path, repository: tuple[Path, str]) -> None:
    root, commit = repository
    bad = _report(tmp_path / 'bad.json', commit, source=read_source(root), extra={'runner_image': 123})
    refused = collect([bad], root)
    assert isinstance(refused, Err) and isinstance(refused.error, ReportUnreadable)


@pytest.mark.parametrize(
    ('extra', 'expected'),
    [
        ({'runner_image': 'ubuntu24\ninjected'}, 'runner_image holds a newline or table pipe'),
        ({'postgres_version': '18.1 | evil'}, 'postgres_version holds a newline or table pipe'),
        ({'build_kind': 'release\r\nline'}, 'build_kind holds a newline or table pipe'),
        ({'ci_run_url': 'https://github.com/o/r/actions/runs/'}, 'source has no final path part'),
        ({'ci_run_url': 'https://github.com/o/r/actions/runs/42 extra'}, 'source is not a clean URL'),
        ({'ci_run_url': 'https://github.com/o/r/actions/runs/42|pipe'}, 'source holds a newline or table pipe'),
    ],
)
def test_bad_run_facts_are_refused_by_collect_and_write_check(
    tmp_path: Path, repository: tuple[Path, str], capsys: pytest.CaptureFixture[str], extra: Mapping[str, object], expected: str,
) -> None:
    root, commit = repository
    bad = _report(tmp_path / 'bad.json', commit, profile='default-bounds', source=read_source(root), extra=extra)
    refused = collect([bad], root)
    assert isinstance(refused, Err) and isinstance(refused.error, ReportUnreadable)

    run = RunFacts(
        source=str(extra.get('ci_run_url', 'https://ci/runs/7')),
        profile='default-bounds',
        date='2027-01-02',
        runner_image=str(extra.get('runner_image', '')),
        postgres_version=str(extra.get('postgres_version', '')),
        build_kind=str(extra.get('build_kind', '')),
    )
    results_path = tmp_path / 'results.json'
    results_path.write_text(results_text(Results(commit, (run,), {TEST: {'fast': Verdict.GREEN}, 'L1-refuse': {'default-bounds': Verdict.GREEN}})))
    loaded = load_results(results_path)
    assert isinstance(loaded, Err) and expected in loaded.error.cause
    page_path = tmp_path / 'page.md'
    page_path.write_text(PAGE)
    assert main(['write', '--check', '--page', str(page_path), '--results', str(results_path)]) == 1
    assert capsys.readouterr().err == f'refused: {loaded.error}\n'
