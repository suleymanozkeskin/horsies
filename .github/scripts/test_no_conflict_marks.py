"""No tracked text file holds the marks that git leaves at a merge conflict.

`git commit --all` takes a file with such marks, and in Markdown nothing else fails on them.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Final

import pytest

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
# Built here, so that no line of this file begins with a mark.
OPENS: Final[str] = '<' * 7 + ' '
BASE: Final[str] = '|' * 7 + ' '
DIVIDES: Final[str] = '=' * 7
CLOSES: Final[str] = '>' * 7 + ' '


def _files_with_a_mark(repository: Path) -> list[Path]:
    """The tracked text files, as they stand in the folder, with a line that opens, bases, or closes a conflict."""
    found = subprocess.run(
        ['git', 'grep', '-z', '-l', '-I', '-e', f'^{OPENS}', '-e', f'^{BASE}', '-e', f'^{CLOSES}'],
        cwd=repository,
        capture_output=True,
        text=True,
        check=False,
    )
    # git grep: 0 a line matches, 1 none does, more: it did not search.
    if found.returncode > 1:
        raise RuntimeError(f'git grep in {repository} ended with {found.returncode}: {found.stderr}')
    return [repository / name for name in found.stdout.split('\0') if name]


def _marks_of(text: str) -> list[int]:
    """The lines with a mark, counted from 1. A dividing line is a mark only after an opening one: it can underline a title."""
    marks: list[int] = []
    in_a_conflict = False
    for number, line in enumerate(text.splitlines(), start=1):
        if line.startswith(OPENS):
            in_a_conflict = True
            marks.append(number)
        elif line.startswith(BASE):
            in_a_conflict = True
            marks.append(number)
        elif line.startswith(CLOSES):
            in_a_conflict = False
            marks.append(number)
        elif in_a_conflict and line == DIVIDES:
            marks.append(number)
    return marks


def _places(repository: Path) -> list[str]:
    return [
        f'{path.relative_to(repository)}:{number}'
        for path in _files_with_a_mark(repository)
        for number in _marks_of(path.read_text(encoding='utf-8', errors='replace'))
    ]


def test_no_tracked_file_holds_a_conflict_mark() -> None:
    places = _places(REPOSITORY)
    assert places == [], 'a merge conflict was committed; resolve it at: ' + ', '.join(places)


CONFLICT: Final[str] = f'before\n{OPENS}HEAD\nours\n{DIVIDES}\ntheirs\n{CLOSES}origin/main\nafter\n'


@pytest.mark.parametrize(
    ('text', 'places'),
    [
        pytest.param(CONFLICT, ['notes.md:2', 'notes.md:4', 'notes.md:6'], id='a whole conflict'),
        pytest.param(f'{OPENS}HEAD\nours\n', ['notes.md:1'], id='only the opening mark is left'),
        pytest.param(f'theirs\n{CLOSES}main\n', ['notes.md:2'], id='only the closing mark is left'),
        pytest.param(f'before\n{BASE}base\nbase text\n{DIVIDES}\ntheirs\n', ['notes.md:2', 'notes.md:4'], id='a diff3 base mark is left'),
        pytest.param(f'Title\n{DIVIDES}\ntext\n', [], id='a line under a title'),
        pytest.param(f'a {OPENS}b\n', [], id='a mark that does not begin its line'),
    ],
)
def test_the_marks_of_a_tracked_file_are_found(tmp_path: Path, text: str, places: list[str]) -> None:
    subprocess.run(['git', 'init', '-q'], cwd=tmp_path, check=True)
    (tmp_path / 'notes.md').write_text(text, encoding='utf-8')
    (tmp_path / 'not-tracked.md').write_text(CONFLICT, encoding='utf-8')
    subprocess.run(['git', 'add', 'notes.md'], cwd=tmp_path, check=True)
    assert _places(tmp_path) == places
