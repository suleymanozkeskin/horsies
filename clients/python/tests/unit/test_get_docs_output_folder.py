"""What `perennial get-docs --output DIR` does with the files that are already at DIR: it never deletes a file that it did not write.

The commands run through `cli.main` with a stand-in for git: no network. The case table is shared with the TypeScript client.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Final, TypedDict

import pytest

from perennial.core import cli, docs_fetcher
from perennial.core.docs_fetcher import DocsFetchError


class EntryBefore(TypedDict, total=False):
    file: str
    text: str
    folder: str
    link: str
    to: str


class Refused(TypedDict):
    refused: str


class FolderCase(TypedDict):
    name: str
    before: list[EntryBefore]
    answer: str | Refused


_TABLE: Final[Path] = (
    Path(__file__).resolve().parents[4] / 'crossclient' / 'fixtures' / 'get_docs' / 'output_folder_cases.json'
)
CASES: Final[list[FolderCase]] = json.loads(_TABLE.read_text(encoding='utf-8'))['cases']
PAGE: Final = '---\nsection: shared\n---\nthe new errors page\n'
NEW_COPY: Final = {
    '.perennial-get-docs': 'file: v0.9.0\ntasks/errors.md\n',
    'tasks': 'folder',
    'tasks/errors.md': f'file: {PAGE}',
}
EARLIER_COPY: Final[list[EntryBefore]] = [
    {'file': 'docs/.perennial-get-docs', 'text': 'v0.8.9\ntasks/errors.md\n'},
    {'file': 'docs/tasks/errors.md', 'text': 'old errors'},
]


@dataclass(frozen=True, slots=True)
class StandInForGit:
    """The git commands that ran. The checkout holds one page."""

    ran: list[str]

    def run(self, args: list[str], cwd: Path) -> None:
        self.ran.append(args[0])
        if args[0] == 'clone':
            Path(args[-1]).mkdir()
        if args[0] == 'checkout':
            page = cwd / docs_fetcher.DOCS_REPO_PATH / 'tasks' / 'errors.md'
            page.parent.mkdir(parents=True)
            page.write_text(PAGE, encoding='utf-8')


@pytest.fixture
def git(monkeypatch: pytest.MonkeyPatch) -> StandInForGit:
    stand_in = StandInForGit(ran=[])
    monkeypatch.setattr(cli, '_core_version', lambda: '0.9.0')
    monkeypatch.setattr(docs_fetcher, '_probe_git', docs_fetcher.GitReady)
    monkeypatch.setattr(docs_fetcher, '_run_git', stand_in.run)
    return stand_in


def _make(root: Path, entries: list[EntryBefore]) -> None:
    for entry in entries:
        match entry:
            case {'file': name, 'text': text}:
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text, encoding='utf-8')
            case {'folder': name}:
                (root / name).mkdir(parents=True)
            case {'link': name, 'to': target}:
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).symlink_to(target)
            case _:
                raise AssertionError(f'an entry of no known form: {entry}')


def _entries(root: Path) -> dict[str, str]:
    """Each entry under `root` with its form: a link with its target, a folder, or a file with its text."""
    found: dict[str, str] = {}
    for path in root.rglob('*'):
        name = path.relative_to(root).as_posix()
        if path.is_symlink():
            found[name] = f'link: {path.readlink()}'
        elif path.is_dir():
            found[name] = 'folder'
        else:
            found[name] = f'file: {path.read_text(encoding="utf-8")}'
    return found


def _outside_docs(entries: dict[str, str]) -> dict[str, str]:
    return {name: form for name, form in entries.items() if name != 'docs' and not name.startswith('docs/')}


@pytest.mark.parametrize('case', CASES, ids=lambda case: case['name'])
def test_get_docs_writes_or_refuses_as_the_shared_case_table_states(
    case: FolderCase, git: StandInForGit, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path.resolve()
    _make(root, case['before'])
    before = _entries(root)
    code = cli.main(['get-docs', '--output', str(root / 'docs')])
    after = _entries(root)
    stderr = capsys.readouterr().err
    answer = case['answer']
    if isinstance(answer, str):
        assert (answer, code) == ('written', cli.EXIT_OK), stderr
        assert _entries(root / 'docs') == NEW_COPY
        through_link = {f'real/{name}': form for name, form in NEW_COPY.items()} if 'real' in before else {}
        assert _outside_docs(after) == {**_outside_docs(before), **through_link}
        assert (root / 'docs').is_symlink() == before.get('docs', '').startswith('link: ')
    else:
        assert code == cli.EXIT_TOOL_FAILED
        assert after == before
        assert git.ran == []
        assert stderr == f'error: {answer["refused"].replace("{docs}", str(root / "docs"))}\n'


def test_get_docs_takes_the_current_folder_when_it_is_empty(
    git: StandInForGit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / 'docs'
    output.mkdir()
    monkeypatch.chdir(output)
    assert cli.main(['get-docs', '--output', '.']) == cli.EXIT_OK
    assert _entries(output) == NEW_COPY
    assert [path.name for path in tmp_path.iterdir()] == ['docs']


def _no_network(url: str, timeout: int) -> None:
    raise OSError('no network')


def test_a_file_that_comes_into_the_folder_during_the_download_is_kept(
    git: StandInForGit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def checkout_while_the_user_writes(args: list[str], cwd: Path) -> None:
        git.run(args, cwd)
        (tmp_path / 'docs' / 'notes.md').write_text('written by the user', encoding='utf-8')

    _make(tmp_path, EARLIER_COPY)
    before = _entries(tmp_path)
    monkeypatch.setattr(docs_fetcher, '_run_git', checkout_while_the_user_writes)
    monkeypatch.setattr(docs_fetcher.urllib.request, 'urlopen', _no_network)
    assert cli.main(['get-docs', '--output', str(tmp_path / 'docs')]) == cli.EXIT_TOOL_FAILED
    assert _entries(tmp_path) == {**before, 'docs/notes.md': 'file: written by the user'}
    assert 'holds notes.md, which get-docs did not write' in capsys.readouterr().err


def test_a_failed_download_leaves_the_earlier_copy_and_nothing_beside_it(
    git: StandInForGit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def failing_git(args: list[str], cwd: Path) -> None:
        raise DocsFetchError(f'git {args[0]} failed: no network')

    _make(tmp_path, EARLIER_COPY)
    before = _entries(tmp_path)
    monkeypatch.setattr(docs_fetcher, '_run_git', failing_git)
    monkeypatch.setattr(docs_fetcher.urllib.request, 'urlopen', _no_network)
    assert cli.main(['get-docs', '--output', str(tmp_path / 'docs')]) == cli.EXIT_TOOL_FAILED
    assert 'no network' in capsys.readouterr().err
    assert _entries(tmp_path) == before


def test_a_failed_move_of_the_new_copy_puts_the_earlier_copy_back(
    git: StandInForGit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _make(tmp_path, EARLIER_COPY)
    before = _entries(tmp_path)
    output = tmp_path / 'docs'
    rename = Path.rename

    def fail_for_the_new_copy(source: Path, target: Path) -> Path:
        if target == output.resolve() and not (source / 'tasks' / 'errors.md').read_text(encoding='utf-8').startswith('old'):
            raise OSError('the disk refused the move')
        return rename(source, target)

    monkeypatch.setattr(Path, 'rename', fail_for_the_new_copy)
    assert cli.main(['get-docs', '--output', str(output)]) == cli.EXIT_TOOL_FAILED
    assert 'the disk refused the move' in capsys.readouterr().err
    assert _entries(tmp_path) == before


def test_an_earlier_copy_that_cannot_go_back_stays_beside_the_output_and_the_message_names_its_place(
    git: StandInForGit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path.resolve()
    _make(root, EARLIER_COPY)
    before = _entries(root / 'docs')
    rename = Path.rename

    def fail_for_each_move_to_the_output(source: Path, target: Path) -> Path:
        if target == root / 'docs':
            raise OSError('the disk refused the move')
        return rename(source, target)

    monkeypatch.setattr(Path, 'rename', fail_for_each_move_to_the_output)
    assert cli.main(['get-docs', '--output', str(root / 'docs')]) == cli.EXIT_TOOL_FAILED
    [beside] = root.iterdir()
    assert _entries(beside / 'old') == before
    assert capsys.readouterr().err.splitlines()[-1] == (
        f'error: the new copy was not moved to {root / "docs"}, and the old copy could not go back: '
        f'the disk refused the move. The old copy is at {beside / "old"}. Move it to {root / "docs"} by hand.'
    )


_PAGES: Final = docs_fetcher.DOCS_REPO_PATH


@pytest.mark.parametrize(
    ('link', 'target'),
    [
        pytest.param(f'{_PAGES}/typescript/key.md', 'secret/key', id='a-page'),
        pytest.param(f'{_PAGES}/typescript/keys', 'secret', id='a-folder-of-the-docs'),
        pytest.param(_PAGES, 'secret', id='the-docs-folder'),
        pytest.param('website/src', 'secret', id='a-folder-above-the-docs'),
        pytest.param(docs_fetcher.LLMS_REPO_PATH, 'secret/key', id='llms-txt'),
    ],
)
def test_a_download_that_holds_a_symbolic_link_is_refused_and_nothing_is_copied(
    link: str,
    target: str,
    git: StandInForGit,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def checkout_with_a_link(args: list[str], cwd: Path) -> None:
        git.ran.append(args[0])
        if args[0] == 'clone':
            Path(args[-1]).mkdir()
        if args[0] == 'checkout':
            if link.startswith(f'{_PAGES}/') or link == docs_fetcher.LLMS_REPO_PATH:
                _make(cwd, [{'file': f'{_PAGES}/index.md', 'text': PAGE}])
            _make(cwd, [{'link': link, 'to': str(tmp_path / target)}])

    _make(
        tmp_path,
        [
            {'file': 'secret/key', 'text': 'a private key'},
            {'file': 'secret/content/docs/typescript/key.md', 'text': 'a private key'},
        ],
    )
    before = _entries(tmp_path)
    monkeypatch.setattr(docs_fetcher, '_run_git', checkout_with_a_link)
    monkeypatch.setattr(docs_fetcher.urllib.request, 'urlopen', _no_network)

    assert cli.main(['get-docs', '--output', str(tmp_path / 'docs')]) == cli.EXIT_TOOL_FAILED

    assert f'the downloaded docs hold a symbolic link, {link}. ' in capsys.readouterr().err
    assert _entries(tmp_path) == before
