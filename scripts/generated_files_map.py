"""Which parts of scripts/write_generated_files.sh a change needs, from scripts/generated_files.toml, and what each part changed.

The script calls it, in this order, with a folder of its own for the state:

    generated_files_map.py begin <state> [<file with one changed path in each line>]
    generated_files_map.py asks <state> <part>     prints `run <cause>` or `skip <cause>`
    generated_files_map.py ran <state>             after a part: the files that it changed count for the next ones
    generated_files_map.py end <state>             after the last part: each file that no part changed has its old time

After a part, a file that it wrote with the content that was there gets its old time back. Cargo compares times: else it
compiles the core again for each such file that a crate includes.

It reads the repository in the working folder. It writes into `<state>`, and changes no content of the repository. Needs no
git and no package.
Exit status: 0, or 1 with the cause for a part with no row, a row with a wrong form, a wrong call, or a file that has a new
time and its old content at the end.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

MAP = Path(__file__).resolve().parent / 'generated_files.toml'
# Folders with what a build or an install leaves. No part reads them as an input.
LEFT_OUT = frozenset({'.git', 'target', 'node_modules', '.venv', '__pycache__', '.astro'})


class MapError(Exception):
    """A row or a call that the program refuses. The text names the subject and the cause."""


@dataclass(frozen=True, slots=True)
class Always:
    """The part runs for every change."""


@dataclass(frozen=True, slots=True)
class Reads:
    """The part runs when a changed path matches one of `globs`."""

    globs: tuple[str, ...]


type Row = Always | Reads


def rows_of(text: str) -> dict[str, Row]:
    """The row of each part. Pure.

    Raises MapError for a part with two rows, an unknown set, or a part that reads nothing.
    """
    table = tomllib.loads(text)
    sets: dict[str, list[str]] = table['sets']
    every_part: list[str] = table['every_part']['paths']
    rows: dict[str, Row] = {}
    for part in table['always']['parts']:
        if part in rows:
            raise MapError(f'the part {part!r} stands twice under [always]')
        rows[part] = Always()
    for part, names in table['reads'].items():
        if part in rows:
            raise MapError(f'the part {part!r} has a row under [always] and one under [reads]')
        globs: list[str] = []
        for name in names:
            if not name.startswith('@'):
                globs.append(name)
            elif name[1:] in sets:
                globs += sets[name[1:]]
            else:
                raise MapError(f'the part {part!r} names the set {name!r}, which [sets] does not have')
        if not globs:
            raise MapError(f'the part {part!r} reads nothing: it would never run')
        rows[part] = Reads((*globs, *every_part))
    return rows


def pattern_of(glob: str) -> re.Pattern[str]:
    """`**` takes any part of a path, also none; `*` takes a part of one name. Pure."""
    pieces = re.split(r'(\*\*/|\*\*|\*)', glob)
    forms = {'**/': '(?:.*/)?', '**': '.*', '*': '[^/]*'}
    return re.compile(''.join(forms.get(piece) or re.escape(piece) for piece in pieces))


def verdict(row: Row, changed: list[str]) -> str:
    """`run <cause>` or `skip <cause>` for a part with `row`, when `changed` are the changed paths. Pure."""
    match row:
        case Always():
            return 'run it compiles nothing'
        case Reads(globs):
            for glob in globs:
                pattern = pattern_of(glob)
                for path in changed:
                    if pattern.fullmatch(path):
                        return f'run {path} matches {glob}'
            return f'skip no changed file matches {" ".join(globs)}'


def files() -> dict[str, tuple[int, int]]:
    """The time and the size of each file of the working folder, without the folders of LEFT_OUT."""
    found: dict[str, tuple[int, int]] = {}
    for folder, names, here in os.walk('.'):
        names[:] = [name for name in names if name not in LEFT_OUT]
        for name in here:
            path = os.path.join(folder, name)
            if not os.path.islink(path):
                facts = os.stat(path)
                found[path.removeprefix('./')] = (facts.st_mtime_ns, facts.st_size)
    return found


def digest(path: str) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def begin(state: Path, changed: list[str]) -> None:
    known = {path: [*facts, digest(path)] for path, facts in files().items()}
    (state / 'state.json').write_text(json.dumps({'changed': changed, 'files': known}))
    (state / 'times.json').write_text(json.dumps({path: facts[0] for path, facts in known.items()}))


def ran(state: Path) -> None:
    """Adds the files whose content is new since the last look, and those that are gone. Gives the others their old time back."""
    facts = json.loads((state / 'state.json').read_text())
    known, changed, now = facts['files'], facts['changed'], files()
    for path, (time, size) in now.items():
        before = known.get(path)
        if before is not None and before[:2] == [time, size]:
            continue
        content = digest(path)
        if before is not None and before[2] == content:
            os.utime(path, ns=(before[0], before[0]))
            continue
        changed.append(path)
        known[path] = [time, size, content]
    for path in known.keys() - now.keys():
        changed.append(path)
        del known[path]
    (state / 'state.json').write_text(json.dumps(facts))


def end(state: Path) -> None:
    """Raises MapError when a file that no part changed has another time than at the begin."""
    changed = set(json.loads((state / 'state.json').read_text())['changed'])
    times: dict[str, int] = json.loads((state / 'times.json').read_text())
    moved = [path for path, (time, _size) in files().items() if path not in changed and times.get(path) != time]
    if moved:
        raise MapError(f'{len(moved)} files have a new time and their old content, so cargo compiles for them: {" ".join(sorted(moved)[:5])}')


def asks(state: Path, part: str) -> str:
    rows = rows_of(MAP.read_text())
    if part not in rows:
        raise MapError(f'the part {part!r} has no row in {MAP.name}')
    return verdict(rows[part], json.loads((state / 'state.json').read_text())['changed'])


def main(arguments: list[str]) -> int:
    try:
        match arguments:
            case ['begin', state]:
                begin(Path(state), [])
            case ['begin', state, named]:
                begin(Path(state), [line for line in Path(named).read_text().splitlines() if line])
            case ['asks', state, part]:
                print(asks(Path(state), part))
            case ['ran', state]:
                ran(Path(state))
            case ['end', state]:
                end(Path(state))
            case _:
                print(__doc__, file=sys.stderr)
                return 1
    except MapError as error:
        print(f'generated_files_map: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
