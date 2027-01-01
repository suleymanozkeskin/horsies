#!/usr/bin/env python3
"""The dependency graph of the repository: changed files give the test targets that they can turn red.

    python3 -I scripts/repository_graph.py --base <ref> [--head <ref>]

Each tracked file has one owner: the production code of a Rust package, the tests of one (`<package>:tests`), or a part of
scripts/repository_graph.toml. The edges between packages come from `cargo metadata`, and so do the unit tests of each package: they
are targets with no entry in that file. A file with no owner starts every target, and so does a file that reaches none, unless its part
says why (`reaches_no_target`).
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[1]
DECLARED: Final[Path] = Path(__file__).with_suffix('.toml')
# Stands for every file of each crate in core/, its tests too, for a target that reads source text and compiles none of it.
SOURCE_OF_THE_CORE: Final[str] = '@source of the core'
MODULE: Final[re.Pattern[str]] = re.compile(
    r'(?P<attributes>(?:#\[[^\]]*\]\s*)*)(?:pub(?:\([^)]*\))?\s+)?mod\s+(?P<name>\w+)\s*;'
)
PATH_OF_A_MODULE: Final[re.Pattern[str]] = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')


@dataclass(frozen=True, slots=True)
class Package:
    name: str
    folder: str
    # The packages that its production code uses, and those that only its tests use.
    uses: frozenset[str]
    tests_use: frozenset[str]


@dataclass(frozen=True, slots=True)
class Selection:
    targets: tuple[str, ...]
    # The changed files that start every target: no part owns them, or they reach no target and their part gives no reason.
    start_everything: tuple[str, ...]


def packages_of(metadata: Mapping[str, object], root: Path) -> tuple[Package, ...]:
    found: list[Package] = []
    members = {package['name'] for package in metadata['packages']}
    for package in metadata['packages']:
        used = [dependency for dependency in package['dependencies'] if dependency['name'] in members and dependency.get('path')]
        found.append(Package(
            package['name'], Path(package['manifest_path']).parent.resolve().relative_to(root.resolve()).as_posix(),
            frozenset(one['name'] for one in used if one['kind'] != 'dev'), frozenset(one['name'] for one in used if one['kind'] == 'dev'),
        ))
    return tuple(found)


def files_of_the_tests(source: Path) -> frozenset[Path]:
    """The files below `source` that stand in the tree only behind `#[cfg(test)]`. What the walk does not find is production code."""
    production: set[Path] = set()
    tests: set[Path] = set()
    waiting = [(source / root, False) for root in ('lib.rs', 'main.rs') if (source / root).is_file()]
    while waiting:
        file, is_test = waiting.pop()
        seen = tests if is_test else production
        if file in seen:
            continue
        seen.add(file)
        folder = file.parent if file.name in ('lib.rs', 'main.rs', 'mod.rs') else file.with_suffix('')
        for module in MODULE.finditer(file.read_text(encoding='utf-8')):
            behind = is_test or re.search(r'#\[cfg\(test\)\]', module['attributes']) is not None
            named = PATH_OF_A_MODULE.search(module['attributes'])
            places = [file.parent / named[1]] if named else [folder / f'{module["name"]}.rs', folder / module['name'] / 'mod.rs']
            waiting += [(place.resolve(), behind) for place in places if place.is_file()]
    return frozenset(tests - production)


class Graph:
    def __init__(self, root: Path, packages: Iterable[Package], declared: Mapping[str, Mapping[str, Mapping[str, list[str]]]]) -> None:
        self.root = root
        self.packages = {package.name: package for package in packages}
        self.parts = declared['parts']
        own = {f'{name}: unit tests': {'reads': [f'{name}:tests']} for name in self.packages}
        self.targets = {**own, **declared['targets']}

    @cached_property
    def places(self) -> list[tuple[str, str]]:
        """Each pattern with its owner, the longest first."""
        declared = [(pattern, name) for name, part in self.parts.items() for pattern in part['files']]
        owned = [(f'{package.folder}/', package.name) for package in self.packages.values()]
        return sorted([*declared, *owned], key=lambda one: -len(one[0]))

    @cached_property
    def test_files(self) -> frozenset[str]:
        found = (files_of_the_tests((self.root / package.folder / 'src').resolve()) for package in self.packages.values())
        return frozenset(file.relative_to(self.root.resolve()).as_posix() for files in found for file in files)

    def owner_of(self, path: str) -> str | None:
        owner = next((name for pattern, name in self.places if (path.startswith(pattern) if pattern.endswith('/') else path == pattern)), None)
        return f'{owner}:tests' if owner in self.packages and path in self.test_files else owner

    def used_by(self, node: str) -> frozenset[str]:
        """`node` and everything that it uses, over all steps."""
        found: set[str] = set()
        waiting = [node]
        while waiting:
            one = waiting.pop()
            if one in found:
                continue
            found.add(one)
            name, _, kind = one.partition(':')
            if one == SOURCE_OF_THE_CORE:
                found |= {name + kind for name, package in self.packages.items() if package.folder.split('/')[0] == 'core' for kind in ('', ':tests')}
            elif name in self.packages:
                package = self.packages[name]
                waiting += [name, *package.tests_use] if kind == 'tests' else [*package.uses, 'build']
            else:
                waiting += self.parts[one].get('uses', [])
        return frozenset(found)

    @cached_property
    def targets_of_node(self) -> dict[str, frozenset[str]]:
        found: dict[str, set[str]] = {}
        for target, facts in self.targets.items():
            for node in {node for read in facts['reads'] for node in self.used_by(read)}:
                found.setdefault(node, set()).add(target)
        return {node: frozenset(targets) for node, targets in found.items()}

    def select(self, changed: Iterable[str]) -> Selection:
        chosen: set[str] = set()
        everything: list[str] = []
        for path in changed:
            owner = self.owner_of(path)
            reached = self.targets_of_node.get(owner, frozenset()) if owner is not None else frozenset()
            if not reached and not (owner in self.parts and self.parts[owner].get('reaches_no_target')):
                everything.append(path)
            chosen |= reached
        return Selection(tuple(name for name in self.targets if everything or name in chosen), tuple(everything))


def read_graph(root: Path) -> Graph:
    listed = subprocess.run(['cargo', 'metadata', '--offline', '--no-deps', '--format-version', '1'], cwd=root, capture_output=True, text=True, check=True)
    return Graph(root, packages_of(json.loads(listed.stdout), root), tomllib.loads(DECLARED.read_text(encoding='utf-8')))


def main() -> int:
    parser = argparse.ArgumentParser(description='The test targets that the changed files can turn red.')
    parser.add_argument('--base', required=True)
    parser.add_argument('--head', default='HEAD')
    given = parser.parse_args()
    changed = subprocess.run(
        ['git', 'diff', '--name-only', '--no-renames', f'{given.base}...{given.head}'], cwd=REPOSITORY, capture_output=True, text=True, check=True
    ).stdout.splitlines()
    chosen = read_graph(REPOSITORY).select(changed)
    for path in chosen.start_everything:
        print(f'no owner or no target, so every target: {path}', file=sys.stderr)
    print('\n'.join(chosen.targets))
    return 0


if __name__ == '__main__':
    sys.exit(main())
