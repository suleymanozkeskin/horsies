"""The check before a release tag: the evidence of a proven commit holds for a later commit only when no input of a proof changed."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / '.github/scripts'
sys.path[:0] = [str(ROOT / 'scripts'), str(SCRIPTS)]

import evidence_still_holds as rule  # noqa: E402
import repository_graph  # noqa: E402

GRAPH = repository_graph.read_graph(ROOT)
DECLARED = """
every_package_uses = []
[parts]
program = { files = [".github/", "scripts/", "faults/", "spec/", "Cargo.toml", "Cargo.lock"] }
pages = { files = ["website/"], read_by_no_proof = "Pages for a reader." }
readme = { files = ["engine/README.md"], read_by_no_proof = "The page of the package." }
mounted-page = { files = ["website/src/content/docs/mounted.md"] }
[packages]
[targets."all"]
reads = ["program", "pages", "mounted-page", "readme", "engine"]
"""
# It stands for the program of the page: the block of the page must be the verdicts of the results file.
PAGE_PROGRAM = """
import json, pathlib, sys
root = pathlib.Path(__file__).resolve().parents[1]
block = '<!-- verdicts -->' + json.dumps(json.loads((root / 'faults/evidence/results.json').read_text())['verdicts']) + '<!-- end -->'
if block not in (root / 'website/src/content/docs/concepts/guarantees.md').read_text():
    sys.exit('the page is not what the results give')
"""
GH = f"""#!{sys.executable}
import json, os, pathlib, shutil, sys
run = json.loads(pathlib.Path(os.environ['FAKE_RUN']).read_text())
match sys.argv[1:3]:
    case ['run', 'view']: print(json.dumps({{key: run[key] for key in ('headSha', 'conclusion', 'status')}}))
    case ['api', _]: print(run['path'])
    case ['run', 'download']:
        folder = pathlib.Path(sys.argv[sys.argv.index('--dir') + 1]); folder.mkdir()
        (folder / 'results.json').write_text(run['results'])
"""


@dataclass(frozen=True, slots=True)
class Release:
    repository: Path
    proven: str
    gh: Path

    def write(self, name: str, text: str) -> None:
        (self.repository / name).parent.mkdir(parents=True, exist_ok=True)
        (self.repository / name).write_text(text, encoding='utf-8')

    def commit(self) -> str:
        git(self.repository, 'add', '-A')
        git(self.repository, 'commit', '-q', '--allow-empty', '-m', 'test')
        return git(self.repository, 'rev-parse', 'HEAD')

    def answer(self, tagged: str | None = None, proven: str | None = None, **facts: str) -> subprocess.CompletedProcess[str]:
        """The program of the proven commit on its standard input, as in a release. `facts` change what GitHub says."""
        proven, tagged = proven or self.proven, tagged or self.commit()
        about = {'headSha': proven, 'conclusion': 'success', 'status': 'completed', 'path': '.github/workflows/group-verify.yml', 'results': results_of(proven)} | facts
        run = self.gh / 'run.json'
        run.write_text(json.dumps(about), encoding='utf-8')
        program = git(self.repository, 'show', f'{proven}:{rule.PROGRAM}')
        environment = os.environ | {'PATH': f'{self.gh}:{os.environ["PATH"]}', 'FAKE_RUN': str(run)}
        return subprocess.run([sys.executable, '-I', '-', proven, tagged, '--run', '7'], input=program, cwd=self.repository, env=environment, capture_output=True, text=True, check=False)


def git(repository: Path, *arguments: str) -> str:
    identity = ('-c', 'user.name=test', '-c', 'user.email=test@example.invalid', '-c', 'commit.gpgsign=false')
    return subprocess.run(['git', *identity, *arguments], cwd=repository, capture_output=True, text=True, check=True).stdout.strip()


def results_of(commit: str, verdict: str = 'GREEN') -> str:
    return json.dumps({'version': 1, 'commit': commit[:12], 'verdicts': {'A1': verdict}})


def page(verdict: str = 'GREEN', text: str = 'A text.') -> str:
    return f'{text}\n<!-- verdicts -->{json.dumps({"A1": verdict})}<!-- end -->\n'


@pytest.fixture
def release(tmp_path: Path) -> Release:
    """A proven commit, and after it, not committed, the page and the results of its evidence."""
    repository, gh = tmp_path / 'repository', tmp_path / 'bin'
    repository.mkdir()
    gh.mkdir()
    (gh / 'gh').write_text(GH, encoding='utf-8')
    (gh / 'gh').chmod(0o755)
    git(repository, 'init', '-q')
    made = Release(repository, '', gh)
    for name in (rule.PROGRAM, rule.GRAPH):
        made.write(name, (ROOT / name).read_text(encoding='utf-8'))
    for name, text in {
        'scripts/repository_graph.toml': DECLARED, 'faults/evidence_page': PAGE_PROGRAM, 'spec/model/claims.toml': '', rule.RESULTS: results_of('0' * 40), rule.PAGE: page('RED'),
        'Cargo.toml': '[workspace]\nmembers = ["engine"]\nresolver = "3"\n', 'engine/Cargo.toml': '[package]\nname = "engine"\nversion = "0.1.0"\nedition = "2024"\n',
        'engine/src/lib.rs': '//! A crate with a text that no other file has, so git sees when it moves.\n', 'engine/README.md': 'one\n', 'website/one.md': 'one\n', 'website/src/content/docs/mounted.md': 'one\n', 'Cargo.lock': 'version = 4\n',
    }.items():
        made.write(name, text)
    made = Release(repository, made.commit(), gh)
    made.write(rule.RESULTS, results_of(made.proven))
    made.write(rule.PAGE, page())
    return made


def holds(answer: subprocess.CompletedProcess[str]) -> bool:
    assert answer.returncode in (0, 1), answer.stderr
    return answer.returncode == 0


def test_the_page_and_its_results_come_after_the_proof(release: Release) -> None:
    answer = release.answer()
    assert holds(answer), answer.stdout
    assert rule.PAGE in answer.stdout and rule.RESULTS in answer.stdout


@pytest.mark.parametrize('name', ['engine/README.md', 'website/one.md', 'website/a new page.md'])
def test_a_text_that_no_proof_reads_may_differ_and_is_named_with_its_reason(release: Release, name: str) -> None:
    release.write(name, 'two\n')
    answer = release.answer()
    assert holds(answer) and f'    {name}: ' in answer.stdout, answer.stdout


def test_the_text_of_the_page_around_its_blocks_may_differ(release: Release) -> None:
    release.write(rule.PAGE, page(text='Another text.'))
    assert holds(release.answer())


@pytest.mark.parametrize('name', [
    'engine/src/lib.rs', 'engine/new.rs', 'engine/tests/fixture.json', 'Cargo.lock', 'website/src/content/docs/mounted.md', 'faults/evidence_page', 'spec/model/claims.toml',
    '.github/workflows/group-verify.yml', 'a new folder/file', '.gitattributes',
])
def test_any_other_file_is_an_input(release: Release, name: str) -> None:
    release.write(name, 'changed\n')
    answer = release.answer()
    assert not holds(answer) and f'    {name}: ' in answer.stdout, answer.stdout


def test_a_deleted_a_moved_and_a_file_with_another_mode_are_changes(release: Release) -> None:
    (release.repository / 'Cargo.lock').unlink()
    shutil.move(release.repository / 'website/src/content/docs/mounted.md', release.repository / 'website/moved.md')
    (release.repository / 'engine/src/lib.rs').chmod(0o755)
    answer = release.answer()
    assert not holds(answer)
    assert all(f'    {name}: ' in answer.stdout for name in ('Cargo.lock', 'website/src/content/docs/mounted.md', 'engine/src/lib.rs')), answer.stdout
    assert 'website/moved.md' not in answer.stdout


def test_a_moved_file_hides_no_change_after_it(release: Release) -> None:
    shutil.move(release.repository / 'engine/src/lib.rs', release.repository / 'website/a.md')
    release.write('website/src/content/docs/mounted.md', 'changed\n')
    answer = release.answer()
    assert not holds(answer) and '    website/src/content/docs/mounted.md: ' in answer.stdout, answer.stdout


def test_a_change_of_the_graph_does_not_approve_itself(release: Release) -> None:
    release.write('scripts/repository_graph.toml', DECLARED.replace('[packages]', 'code = { files = ["engine/src/"], read_by_no_proof = "None." }\n[packages]'))
    release.write('engine/src/lib.rs', 'changed')
    answer = release.answer()
    assert not holds(answer) and '    engine/src/lib.rs: ' in answer.stdout and '    scripts/repository_graph.toml: ' in answer.stdout, answer.stdout


def test_a_change_of_the_program_does_not_approve_itself(release: Release) -> None:
    release.write(rule.PROGRAM, 'print("YES")\n')
    release.write('engine/src/lib.rs', 'changed')
    assert not holds(release.answer())
    called = subprocess.run([sys.executable, '-I', str(SCRIPTS / 'evidence_still_holds.py'), 'HEAD', 'HEAD', '--run', '7'], cwd=release.repository, capture_output=True, text=True, check=False)
    assert (called.returncode, called.stdout) == (2, '') and 'not the program of the proven commit' in called.stderr


def test_a_proven_commit_that_is_not_below_the_tag_is_refused(release: Release) -> None:
    later = release.commit()
    answer = release.answer(tagged=release.proven, proven=later, results=results_of('0' * 40))
    assert not holds(answer) and 'not in the history' in answer.stdout, answer.stdout


@pytest.mark.parametrize(('facts', 'cause'), [
    ({'headSha': 'f' * 40}, 'is of the commit ' + 'f' * 40), ({'conclusion': 'failure'}, 'not green'), ({'status': 'in_progress', 'conclusion': ''}, 'not green'),
    ({'path': '.github/workflows/tests.yml'}, 'not of .github/workflows/group-verify.yml'), ({'results': results_of('0' * 40)}, 'is not the file that the run'),
])
def test_the_run_must_be_a_green_evidence_run_of_the_commit_with_these_results(release: Release, facts: dict[str, str], cause: str) -> None:
    answer = release.answer(**facts)
    assert not holds(answer) and cause in answer.stdout, answer.stdout


def test_a_changed_verdict_is_refused_in_the_results_and_in_the_page(release: Release) -> None:
    release.write(rule.RESULTS, results_of(release.proven, 'AMBER'))
    assert 'is not the file that the run' in release.answer().stdout
    release.write(rule.RESULTS, results_of(release.proven))
    release.write(rule.PAGE, page('AMBER'))
    answer = release.answer()
    assert not holds(answer) and 'the page is not what the results give' in answer.stdout, answer.stdout


def test_a_wrong_call_gives_no_answer(release: Release) -> None:
    for arguments in (['nothing', 'HEAD', '--run', '7'], ['HEAD', 'HEAD', '--run', 'seven'], ['HEAD', 'HEAD']):
        called = subprocess.run([sys.executable, '-I', str(SCRIPTS / 'evidence_still_holds.py'), *arguments], cwd=release.repository, capture_output=True, text=True, check=False)
        assert (called.returncode, called.stdout) == (2, ''), arguments


# --- The marks of this repository ------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize('path', [
    'clients/rust/perennial/README.md', 'clients/python/perennial/.agents/skills/perennial/SKILL.md', 'CHANGELOG.md', 'README.md', 'website/public/llms.txt',
    'website/src/content/docs/troubleshooting/pgbouncer.md', 'website/src/content/docs/changelog.md', 'website/src/content/docs/rust/quick-start/getting-started.md', '.github/workflows/tests.yml',
])
def test_these_files_may_differ_after_the_proof(path: str) -> None:
    kept, refused = rule.sort_paths(GRAPH, [path])
    assert ([one.path for one in kept], refused) == ([path], [])


@pytest.mark.parametrize('path', [
    *(file + 'x' if file.endswith('/') else file for file in repository_graph.MAKES_THE_EVIDENCE),
    'core/worker/src/worker/claim_pass.rs', 'core/README.md', 'clients/rust/perennial/.agents/skills/perennial/tasks.md', 'clients/python/tests/unit/test_run_deadline.py',
    'core/tests/fixtures/stored_forms/README.md', 'Cargo.lock', 'rust-toolchain.toml', 'clients/python/uv.lock', 'clients/typescript/bun.lock',
    'website/src/content/docs/workers/heartbeats-recovery.md', 'core/' + 'a_new_file.rs', 'a_new_folder/x',
])
def test_these_files_are_inputs_of_the_proofs(path: str) -> None:
    kept, refused = rule.sort_paths(GRAPH, [path])
    assert (kept, [one.path for one in refused]) == ([], [path])


@pytest.mark.parametrize(('part', 'files', 'cause'), [
    ('a part', ['faults/runner/'], 'which makes the evidence'), ('a part', ['.github/workflows/evidence.yml'], 'which makes the evidence'), ('a part', ['scripts/repository_graph*'], 'which makes the evidence'),
    ('build', ['Cargo.toml'], 'compiles or reads it'), ('a part', ['core/README.md'], 'compiles or reads it'),
])
def test_a_mark_that_cannot_be_true_is_refused(part: str, files: list[str], cause: str) -> None:
    declared = tomllib.loads(repository_graph.DECLARED.read_text(encoding='utf-8'))
    declared['parts'][part] = {'files': files, 'read_by_no_proof': 'Somebody said so.'}
    graph = repository_graph.Graph(ROOT, GRAPH.packages.values(), declared)
    with pytest.raises(repository_graph.GraphRefused, match=cause):
        _ = graph.read_by_no_proof


def test_a_mark_needs_a_reason() -> None:
    declared = tomllib.loads(repository_graph.DECLARED.read_text(encoding='utf-8'))
    declared['parts']['changelog']['read_by_no_proof'] = ' '
    with pytest.raises(repository_graph.GraphRefused, match='gives no reason'):
        _ = repository_graph.Graph(ROOT, GRAPH.packages.values(), declared).read_by_no_proof
