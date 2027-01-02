"""The check before a release tag: only the guarantees page and its evidence may differ from the release commit."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parent
CHECK = SCRIPTS / 'release-evidence-diff.sh'
LIST = '.github/scripts/release-evidence-files.txt'
WORKFLOW = '.github/workflows/tests.yml'
PAGE = 'website/src/content/docs/concepts/guarantees.md'
RESULTS = 'faults/evidence/results.json'
CHANGELOGS = ('CHANGELOG.md', 'website/src/content/docs/changelog.md')
CHANGES = '## [Unreleased]\n\n## [2.0.0] - 2030-01-01\n\n- A bullet.\n\n## [1.0.0] - 2029-01-01\n\n- An old bullet.\n'


def git(repo: Path, *arguments: str) -> str:
    identity = ('-c', 'user.name=test', '-c', 'user.email=test@example.invalid', '-c', 'commit.gpgsign=false')
    done = subprocess.run(['git', *identity, *arguments], cwd=repo, capture_output=True, text=True, check=True)
    return done.stdout.strip()


def write(repo: Path, name: str, text: str) -> None:
    (repo / name).parent.mkdir(parents=True, exist_ok=True)
    (repo / name).write_text(text, encoding='utf-8')


def commit(repo: Path) -> str:
    git(repo, 'add', '-A')
    git(repo, 'commit', '-q', '--allow-empty', '-m', 'test')
    return git(repo, 'rev-parse', 'HEAD')


def write_results(repo: Path, tested: str) -> None:
    write(repo, RESULTS, json.dumps({'version': 1, 'commit': tested, 'runs': [], 'verdicts': {}}))


def check(repo: Path, release: str, tagged: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([str(CHECK), release, tagged], cwd=repo, capture_output=True, text=True, check=False)


@pytest.fixture
def released(tmp_path: Path) -> tuple[Path, str, str]:
    """A repository with the release commit, the tested commit with the page after it, and the planned changes on top,
    not committed."""
    git(tmp_path, 'init', '-q')
    write(tmp_path, 'README.md', 'the page of the package\n')
    before = commit(tmp_path)
    write(tmp_path, LIST, (SCRIPTS / 'release-evidence-files.txt').read_text(encoding='utf-8'))
    write(tmp_path, WORKFLOW, 'one\ntwo\n')
    write(tmp_path, 'engine/lib.rs', 'code\n')
    for name in CHANGELOGS:
        write(tmp_path, name, CHANGES)
    release = commit(tmp_path)
    write(tmp_path, PAGE, 'texts\n')
    tested = commit(tmp_path)
    write(tmp_path, PAGE, 'texts and tables\n')
    write(tmp_path, WORKFLOW, 'one\nthe check of the page\ntwo\n')
    write_results(tmp_path, tested)
    return tmp_path, release, before


def test_the_page_and_its_evidence_may_differ(released: tuple[Path, str, str]) -> None:
    repo, release, _ = released
    answer = check(repo, release, commit(repo))
    assert answer.returncode == 0, answer.stdout + answer.stderr
    assert PAGE in answer.stdout and RESULTS in answer.stdout


@pytest.mark.parametrize('name', ['engine/lib.rs', 'README.md', 'deploy/new.yaml', 'clients/python/a name with spaces.py', f'{PAGE}.txt'])
def test_any_other_file_of_the_tree_is_refused_by_its_name(released: tuple[Path, str, str], name: str) -> None:
    repo, release, _ = released
    write(repo, name, 'changed\n')
    answer = check(repo, release, commit(repo))
    assert (answer.returncode, f'    {name}\n' in answer.stdout) == (1, True), answer.stdout


def test_a_deleted_and_a_moved_file_are_refused(released: tuple[Path, str, str]) -> None:
    repo, release, _ = released
    (repo / 'README.md').unlink()
    shutil.move(repo / 'engine/lib.rs', repo / 'engine/moved.rs')
    answer = check(repo, release, commit(repo))
    assert answer.returncode == 1
    assert all(f'    {name}\n' in answer.stdout for name in ('README.md', 'engine/lib.rs', 'engine/moved.rs')), answer.stdout


def test_a_later_commit_does_not_widen_the_list(released: tuple[Path, str, str]) -> None:
    repo, release, _ = released
    write(repo, LIST, (repo / LIST).read_text(encoding='utf-8') + f'engine/lib.rs\n{LIST}\n')
    write(repo, 'engine/lib.rs', 'changed\n')
    answer = check(repo, release, commit(repo))
    assert answer.returncode == 1 and '    engine/lib.rs\n' in answer.stdout, answer.stdout


def test_the_workflow_may_only_gain_lines(released: tuple[Path, str, str]) -> None:
    repo, release, _ = released
    write(repo, WORKFLOW, 'one\n')
    answer = check(repo, release, commit(repo))
    assert answer.returncode == 1 and 'may only gain lines' in answer.stdout, answer.stdout


def test_the_date_of_the_newest_release_may_change(released: tuple[Path, str, str]) -> None:
    repo, release, _ = released
    for name in CHANGELOGS:
        write(repo, name, CHANGES.replace('2030-01-01', '2030-01-03'))
    answer = check(repo, release, commit(repo))
    assert answer.returncode == 0, answer.stdout + answer.stderr


@pytest.mark.parametrize('name', CHANGELOGS)
@pytest.mark.parametrize(
    ('before', 'after'),
    [
        pytest.param('- A bullet.', '- Another bullet.', id='a bullet changed'),
        pytest.param('- A bullet.\n', '- A bullet.\n- One more.\n', id='a bullet added'),
        pytest.param('- A bullet.\n', '', id='a bullet removed'),
        pytest.param('2030-01-01\n\n- A bullet.', '2030-01-03\n\n- Another bullet.', id='the date and a bullet changed'),
        pytest.param('2030-01-01\n', '2030-01-03\n- One more.\n', id='the date changed and a line added after it'),
        pytest.param('2029-01-01', '2029-01-03', id='the date of an older release changed'),
        pytest.param('[2.0.0]', '[2.0.1]', id='the version changed'),
        pytest.param('2030-01-01', 'soon', id='no date'),
    ],
)
def test_any_other_change_of_a_changelog_is_refused(released: tuple[Path, str, str], name: str, before: str, after: str) -> None:
    repo, release, _ = released
    assert before in CHANGES
    write(repo, name, CHANGES.replace(before, after))
    answer = check(repo, release, commit(repo))
    assert answer.returncode == 1 and f'{name} differs in more than the date' in answer.stdout, answer.stdout + answer.stderr


def test_the_evidence_is_of_a_commit_between_the_two(released: tuple[Path, str, str]) -> None:
    repo, release, before = released
    write_results(repo, before)
    older = check(repo, release, commit(repo))
    assert older.returncode == 1 and 'does not lie between' in older.stdout, older.stdout
    (repo / RESULTS).unlink()
    none = check(repo, release, commit(repo))
    assert none.returncode == 1 and 'no readable' in none.stdout, none.stdout


def test_a_wrong_call_is_no_answer(released: tuple[Path, str, str]) -> None:
    repo, release, before = released
    assert [check(repo, *call).returncode for call in ((release, 'nothing'), (before, release))] == [2, 2]


def test_checks_still_refuse_workflow_and_changelog_changes_from_a_subdirectory(released: tuple[Path, str, str]) -> None:
    repo, release, _ = released
    subdir = repo / 'engine'
    write(repo, WORKFLOW, 'one\n')
    write(repo, CHANGELOGS[0], CHANGES.replace('- A bullet.', '- Another bullet.'))
    tagged = commit(repo)
    answer = subprocess.run([str(CHECK), release, tagged], cwd=subdir, capture_output=True, text=True, check=False)
    assert answer.returncode == 1, answer.stdout + answer.stderr
    assert 'may only gain lines' in answer.stdout, answer.stdout
    assert f'{CHANGELOGS[0]} differs in more than the date' in answer.stdout, answer.stdout
