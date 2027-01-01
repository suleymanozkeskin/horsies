"""Which parts of scripts/write_generated_files.sh a change needs, from scripts/generated_files.toml and the dependency graph, and what each part changed.

The script calls it, in this order, with a folder of its own for the state:

    generated_files_map.py begin <state> [<file with one changed path in each line>]
    generated_files_map.py asks <state> <part>     prints `run <cause>` or `skip <cause>`
    generated_files_map.py ran <state> <part>      after a part: the files that it changed count for the next ones
    generated_files_map.py end <state>             after the last part: each file that no part changed has its old time

After a part, a file that it wrote with the content that was there gets its old time back. Cargo compares times: else it
compiles the core again for each such file that a crate includes.

It reads the repository in the working folder. It writes into `<state>`, and changes no content of the repository. Needs cargo for
the names of the packages, no git, and it compiles nothing.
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
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from repository_graph import DECLARED, GraphRefused, Run, read_graph

MAP = Path(__file__).resolve().parent / 'generated_files.toml'
# Folders with what a build or an install leaves. No part reads them as an input.
LEFT_OUT = frozenset({'.git', 'target', 'node_modules', '.venv', '__pycache__', '.astro'})


class MapError(Exception):
    """A row or a call that the program refuses. The text names the subject and the cause."""


@dataclass(frozen=True, slots=True)
class Table:
    always: frozenset[str]
    every_part: frozenset[str]


def table_of(text: str) -> Table:
    """Raises MapError for a part that stands twice. Pure."""
    table = tomllib.loads(text)
    parts: list[str] = table['always']['parts']
    twice = sorted({part for part in parts if parts.count(part) > 1})
    if twice:
        raise MapError(f'these parts stand twice under [always]: {twice}')
    return Table(frozenset(parts), frozenset(table['every_part']['paths']))


@dataclass(frozen=True, slots=True)
class Reach:
    """What the graph of the tree said at the begin: the owner of each file, and the nodes that start each generator."""

    owners: dict[str, str | None]
    nodes: dict[str, frozenset[str]]


def reach_of(tree: Path, paths: Iterable[str]) -> Reach:
    graph = read_graph(tree)
    generators = [name for name, target in graph.targets.items() if target.get('generator')]
    wide = {name for name, part in graph.parts.items() if 'starts_everything' in part}
    nodes = {name: graph.nodes_of(name, Run.LANDING) | wide for name in generators}
    return Reach({path: graph.owner_of(path) for path in paths}, nodes)


def verdict(part: str, table: Table, reach: Reach, changed: list[str]) -> str:
    """`run <cause>` or `skip <cause>` for a part, when `changed` are the changed paths. A path with no owner starts each part. Pure.

    Raises MapError for a part that is neither in the table nor a generator of the graph."""
    if part in table.always:
        return 'run it compiles nothing'
    if part not in reach.nodes:
        raise MapError(f'the part {part!r} is not under [always] of {MAP.name}, and no target with generator = true in {DECLARED.name}')
    for path in changed:
        if path in table.every_part:
            return f'run {path} can change what any part writes'
        owner = reach.owners.get(path)
        if owner is None:
            return f'run no rule of {DECLARED.name} owns {path}'
        if owner in reach.nodes[part]:
            return f'run {path} is in {owner}'
    return f'skip no changed file is in what it reads ({DECLARED.name})'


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
    reach = reach_of(Path.cwd(), {*known, *changed})
    (state / 'reach.json').write_text(json.dumps({'owners': reach.owners, 'nodes': {name: sorted(nodes) for name, nodes in reach.nodes.items()}}))
    (state / 'times.json').write_text(json.dumps({path: facts[0] for path, facts in known.items()}))


def kept_reach(state: Path) -> Reach:
    facts = json.loads((state / 'reach.json').read_text())
    return Reach(facts['owners'], {name: frozenset(nodes) for name, nodes in facts['nodes'].items()})


def ran(state: Path, part: str) -> None:
    """After `part`: adds the files whose content is new since the last look, and those that are gone. Gives the others their old time back.

    Raises MapError when a generator of the graph wrote a file that does not start it: a hand edit of that file would not meet its program."""
    facts = json.loads((state / 'state.json').read_text())
    known, changed, now = facts['files'], facts['changed'], files()
    before_it = len(changed)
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
    reach = kept_reach(state)
    wrote = changed[before_it:]
    fresh = [path for path in wrote if path not in reach.owners]
    if fresh:
        reach = Reach({**reach.owners, **reach_of(Path.cwd(), fresh).owners}, reach.nodes)
        (state / 'reach.json').write_text(json.dumps({'owners': reach.owners, 'nodes': {name: sorted(nodes) for name, nodes in reach.nodes.items()}}))
    strange = [path for path in wrote if part in reach.nodes and reach.owners[path] not in reach.nodes[part]]
    if strange:
        raise MapError(f'the part {part!r} wrote {strange[0]}, which does not start it: name its part of {DECLARED.name} in the target')


def end(state: Path) -> None:
    """Raises MapError when a file that no part changed has another time than at the begin."""
    changed = set(json.loads((state / 'state.json').read_text())['changed'])
    times: dict[str, int] = json.loads((state / 'times.json').read_text())
    moved = [path for path, (time, _size) in files().items() if path not in changed and times.get(path) != time]
    if moved:
        raise MapError(f'{len(moved)} files have a new time and their old content, so cargo compiles for them: {" ".join(sorted(moved)[:5])}')


def asks(state: Path, part: str) -> str:
    facts = json.loads((state / 'state.json').read_text())
    return verdict(part, table_of(MAP.read_text()), kept_reach(state), facts['changed'])


def main(arguments: list[str]) -> int:
    try:
        match arguments:
            case ['begin', state]:
                begin(Path(state), [])
            case ['begin', state, named]:
                begin(Path(state), [line for line in Path(named).read_text().splitlines() if line])
            case ['asks', state, part]:
                print(asks(Path(state), part))
            case ['ran', state, part]:
                ran(Path(state), part)
            case ['end', state]:
                end(Path(state))
            case _:
                print(__doc__, file=sys.stderr)
                return 1
    except (MapError, GraphRefused) as error:
        print(f'generated_files_map: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
